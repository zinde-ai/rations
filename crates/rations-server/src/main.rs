//! The `rations-server` binary: parses flags and environment, opens the database and
//! serves gRPC until Ctrl-C.

mod tasks;

use std::sync::Arc;

use clap::Parser;
use rations::db::Database;
use rations_server::config::{ElectionMode, ServerConfig};
use rations_server::memory::memory_limit;
use rations_server::metrics::Metrics;
use rations_server::scrape::ScrapePort;
use rations_server::{
    follow_master, follow_table, join_cluster, join_saved_cluster, load, run_election, run_restore,
    run_sink, run_splits, s3_store, shutdown_master, shutdown_signal, stop_writes, Holder,
    KubeElector, KubeSlotStore, Node, Router, SlotStore, SystemMemory, TableArchive, DRAIN_MAX,
};

use tasks::{end_election, serve_watched, Tasks};

/// The longest that a stopping server waits for its last metrics to be sent.
const METRICS_FLUSH_MAX: std::time::Duration = std::time::Duration::from_secs(2);

/// The allocator of the process, chosen because it can say how many bytes are live: resident
/// memory does not fall when records are deleted. The Unix cache default is in `allocator_config.c`.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The bytes the allocator has given out and not got back; 0 if it cannot tell. What
/// [threads keep](kept_by_threads) is among them.
#[cfg(not(target_env = "msvc"))]
fn allocated_bytes() -> u64 {
    use tikv_jemalloc_ctl::{epoch, stats};
    // The statistics are a copy that is renewed when the epoch advances.
    epoch::advance()
        .and_then(|_| stats::allocated::read())
        .map_or(0, |bytes| u64::try_from(bytes).unwrap_or(u64::MAX))
}

/// The bytes that threads have freed and keep for their next allocations; 0 if the allocator does not
/// say. With the many threads that serve calls that can be half of what a small partition holds, and
/// after many deletes it falls only slowly.
#[cfg(not(target_env = "msvc"))]
fn kept_by_threads() -> u64 {
    use tikv_jemalloc_ctl::stats_print::{stats_print, Options};
    // Only this text has the number without `unsafe`. It takes about half a millisecond.
    let mut options = Options::default();
    options.skip_constants = true;
    options.skip_per_arena = true;
    options.skip_bin_size_classes = true;
    options.skip_large_size_classes = true;
    options.skip_mutex_statistics = true;
    let mut text = Vec::with_capacity(16 << 10);
    if stats_print(&mut text, options).is_err() {
        return 0;
    }
    let text = String::from_utf8_lossy(&text);
    let kept = text
        .lines()
        .find_map(|line| line.strip_prefix("tcache_bytes:"));
    kept.and_then(|kept| kept.trim().parse().ok()).unwrap_or(0)
}

/// There is no jemalloc for MSVC: unknown.
#[cfg(target_env = "msvc")]
fn allocated_bytes() -> u64 {
    0
}

/// There is no jemalloc for MSVC: nothing is known to be kept.
#[cfg(target_env = "msvc")]
fn kept_by_threads() -> u64 {
    0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Before any TLS client (S3, the Kubernetes API) is built: rustls cannot choose a provider
    // itself when the dependency tree enables both `ring` and `aws-lc-rs`.
    rations_server::install_crypto_provider();
    let config = ServerConfig::parse();
    for warning in config.deprecation_warnings() {
        eprintln!("{warning}");
    }
    // First of all: a mistyped URL must not wait for the cluster to be found out.
    let metrics_exporter = config.metrics_exporter()?;
    // So must a port that is in use. It answers 503 until the node is there.
    let scrape_port = match config.metrics_address()? {
        Some(address) => Some(ScrapePort::open(address).await?),
        None => None,
    };
    let elected = config.election == ElectionMode::Kubernetes;
    // The Kubernetes API and the namespace of this pod's cluster.
    let kubernetes = if elected || config.slot_table_name.is_some() {
        let client = kube::Client::try_default().await?;
        let namespace = config
            .lease_namespace
            .clone()
            .unwrap_or_else(|| client.default_namespace().to_owned());
        Some((client, namespace))
    } else {
        None
    };
    // One wait for the whole run: a signal that comes while the data loads is not lost.
    let mut stop = Box::pin(shutdown_signal());
    let store = match &config.s3_bucket {
        Some(bucket) => Some(s3_store(
            bucket,
            config.s3_region.as_deref(),
            config.s3_endpoint.as_deref(),
        )?),
        None => None,
    };
    // With peers, or a slot table in Kubernetes, this node routes requests across the partitions.
    let mut slot_store = None;
    let layout = match (&config.slot_table_name, config.layout()?, &kubernetes) {
        (Some(name), Some(pods), Some((client, namespace))) => {
            let tables: Arc<dyn SlotStore> =
                Arc::new(KubeSlotStore::new(client.clone(), namespace, name.clone()));
            // After the loss of the whole cluster the S3 store says where the keys are.
            let archive = match &store {
                Some(store) => Some(TableArchive::new(Arc::clone(store), &config.sink_config()?)),
                None => None,
            };
            let join = async {
                match &archive {
                    Some(archive) => {
                        join_saved_cluster(tables.as_ref(), archive, config.partition, &pods).await
                    }
                    None => join_cluster(tables.as_ref(), config.partition, &pods).await,
                }
            };
            // It waits for as long as the API or S3 is away, so a stop must end it too.
            let table = tokio::select! {
                table = join => table?,
                () = &mut stop => return Ok(()),
            };
            slot_store = Some(tables);
            Some(config.table_config(&table))
        }
        _ => config.router_config()?,
    };
    let router = match layout {
        Some(layout) => {
            let router = Router::new(layout)?;
            Some(Arc::new(match &slot_store {
                Some(store) => router.with_store(Arc::clone(store)),
                None => router,
            }))
        }
        None => None,
    };
    let mut tasks = Tasks::default();
    let mut has_table = false;
    if let (Some(router), Some(store)) = (&router, slot_store) {
        has_table = true;
        tasks.spawn(
            "slot table follower",
            follow_table(Arc::clone(router), store),
        );
    }
    let mut db_config = config.database_config();
    // Every snapshot says which history its data belongs to, so a restarted pod can resume
    // from it as a replica instead of syncing everything again (T067).
    let history = rations_server::History::default();
    db_config.snapshot_tag = Some(history.tag());
    let snapshot_failures = rations_server::SnapshotFailures::default();
    db_config.snapshot_failed = Some(snapshot_failures.report());
    // What is due in the snapshot stays until the node knows whose clock counts.
    db_config.keep_due = true;
    // Read once: `open` finds them again.
    let usable = db_config.usable();
    for (dictionary, version) in usable.dictionaries() {
        let name = dictionary.name();
        match version {
            Ok(version) => {
                eprintln!("rations-server: the analyzer {name} uses the dictionary of {version}");
            }
            Err(why) => eprintln!("rations-server: the analyzer {name} {why}"),
        }
    }
    // Before the load, which takes as long as the data needs: the probes are answered meanwhile.
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let has_snapshots = db_config.snapshot_dir.is_some();
    let open = {
        let (router, name) = (router.clone(), config.node_name.clone());
        let replica_of = config.replica_of.clone();
        move || -> rations::Result<Node> {
            // Loads the newest snapshot if there is a snapshot directory; without one it is an
            // empty in-memory database.
            let db = match Database::open(db_config) {
                Ok(db) => db,
                Err(why @ rations::Error::MissingAnalyzer { .. }) => {
                    eprintln!("rations-server: refusing to start: {why}");
                    std::process::exit(1);
                }
                Err(e) => return Err(e),
            };
            let node = match replica_of {
                Some(master) => Node::replica(db, name, master),
                None if elected => Node::elected(db, name),
                None => Node::new(db, name),
            };
            // Before the keys are checked: it drops the data of an incomplete snapshot.
            let node = node.with_history(history);
            // Part of the load, because it reads every key.
            if let Some(router) = &router {
                if let Err(why) = router
                    .table()
                    .check_keys(node.database(), router.partition())
                {
                    eprintln!("rations-server: refusing to start: {why}");
                    // Not a return: dropping the database would write its data as a new snapshot.
                    std::process::exit(1);
                }
            }
            Ok(node)
        }
    };
    let node = if has_snapshots {
        // Pinned here, so that a stop does not drop it and with it a database that is loaded.
        let mut loading = std::pin::pin!(load(&listener, open));
        tokio::select! {
            biased;
            () = &mut stop => {
                eprintln!("rations-server: stopped while loading the snapshot");
                // Not a return: that would wait for the load, and dropping its database would
                // write a new snapshot.
                std::process::exit(0);
            }
            node = &mut loading => node??,
        }
    } else {
        open()?
    };
    let node = node
        .with_memory_probe(
            SystemMemory::new(allocated_bytes, memory_limit(config.memory_limit_bytes))
                .with_cached(kept_by_threads),
        )
        .with_memory_guard(config.memory_guard_percent)
        .with_memory_warning(config.memory_warn_percent)
        .with_snapshot_failures(snapshot_failures)
        .with_handover_pause(std::time::Duration::from_millis(
            config.handover_pause_max_ms,
        ));
    eprintln!("rations-server: {}", node.memory_guard_note());
    // With elections and a bucket, a master that holds no data restores the partition from
    // S3 before it serves.
    let node = if elected && store.is_some() {
        node.with_restore()
    } else {
        node
    };
    let node = match router {
        Some(router) => node.with_router(router),
        None => node.with_partition(config.partition),
    };
    let node = if elected
        && store.is_some()
        && std::env::var("RATIONS_PLAYGROUND_ISOLATION").as_deref() == Ok("1")
    {
        node.with_playground_isolation()
    } else {
        node
    };
    let node = Arc::new(
        node.with_ack_config(config.ack_config())
            .with_max_calls(config.max_calls)
            .with_max_reply_bytes(config.max_reply_bytes)
            .with_max_cursor_bytes(config.cursor_bytes()),
    );
    // A replica follows its master in the background (with elections that is whoever holds
    // the lease); a fixed master has nothing to follow.
    if node.is_replica() || elected {
        tasks.spawn("replication follower", follow_master(Arc::clone(&node)));
    }
    // Partitions that are added get their slots. Without a slot table there is nothing to split
    // and `run_splits` returns at once, which would count as a lost task.
    if has_table {
        tasks.spawn("splits", run_splits(Arc::clone(&node)));
    }
    // With elections the lease decides who is the master.
    let election_on = kubernetes.filter(|_| elected);
    let handover = if let Some((client, namespace)) = election_on {
        let timing = config.election_config()?;
        let elector = Arc::new(KubeElector::new(
            client,
            &namespace,
            config.lease_name.clone(),
            timing.lease_duration,
        ));
        let me = Holder::new(config.node_name.clone(), config.advertise_addr());
        if let Some(store) = &store {
            let restore = run_restore(
                Arc::clone(&node),
                Arc::clone(store),
                config.sink_config()?,
                Arc::clone(&elector) as _,
                me.clone(),
            );
            tasks.spawn("restore", restore);
        }
        let election = run_election(
            Arc::clone(&node),
            Arc::clone(&elector) as _,
            me.clone(),
            timing,
        );
        Some((tasks.spawn("election", election), elector, me))
    } else {
        None
    };
    // With a bucket, the master ships its log and snapshots to S3; the task idles
    // while the node is not the master.
    if let Some(store) = &store {
        let sink = run_sink(Arc::clone(&node), Arc::clone(store), config.sink_config()?);
        tasks.spawn("S3 sink", sink);
    }
    // Before `serve`, which asks once where calls are measured.
    if let Some(port) = &scrape_port {
        port.offer(&node);
        eprintln!(
            "rations-server: metrics for Prometheus at http://{}/metrics",
            port.address()
        );
    }
    let metrics = metrics_exporter.map(|exporter| {
        let interval = std::time::Duration::from_secs(config.metrics_interval_secs);
        Metrics::start(&node, exporter, interval)
    });
    eprintln!("rations-server listening on {}", listener.local_addr()?);
    // On SIGTERM, or when a background task is lost, a master first hands the lease over (T044), so
    // a replica takes over within a renew interval instead of a lease duration; then the server
    // stops. Without elections it only stops its writes.
    let stopping = Arc::clone(&node);
    let hand_over = async move {
        if let Some((election, elector, me)) = handover {
            end_election(election).await;
            if shutdown_master(&stopping, elector.as_ref(), &me, DRAIN_MAX).await {
                eprintln!("rations-server: lease released");
            }
        } else {
            stop_writes(&stopping, DRAIN_MAX).await;
        }
    };
    let result = serve_watched(Arc::clone(&node), listener, tasks, stop, hand_over).await;
    // Takes the final snapshot when a snapshot directory is set, also if serving failed.
    let closing = std::time::Instant::now();
    node.close();
    eprintln!(
        "rations-server: closing the database took {:.3} s",
        closing.elapsed().as_secs_f64()
    );
    // Last, so that a collector that is gone holds up neither the lease nor the snapshot.
    if let Some(metrics) = metrics {
        metrics.stop(METRICS_FLUSH_MAX).await;
    }
    // Not a return: dropping the database would write the final snapshot a second time, and the
    // runtime would wait for a thread that hangs, both while the grace period runs out.
    let code = match result {
        Ok(()) => 0,
        Err(why) => {
            eprintln!("Error: {why:?}");
            1
        }
    };
    std::process::exit(code)
}

#[cfg(all(test, not(target_env = "msvc")))]
mod tests {
    use std::sync::{Barrier, Mutex, PoisonError};

    use super::*;

    /// What the controller makes of the two numbers.
    fn live_bytes() -> u64 {
        let kept = kept_by_threads();
        allocated_bytes().saturating_sub(kept)
    }

    /// The count is of the whole process: the tests that compare it run one after the other.
    static COUNTING: Mutex<()> = Mutex::new(());

    #[test]
    fn only_what_is_in_use_is_live() {
        const THREADS: usize = 64;
        let _alone = COUNTING.lock().unwrap_or_else(PoisonError::into_inner);
        // Each thread frees what it had, and goes on without another allocation.
        let (freed, end) = (Barrier::new(THREADS + 1), Barrier::new(THREADS + 1));
        let before = live_bytes();
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    let had: Vec<_> = (0..2000).map(|i| vec![1_u8; 100 + i]).collect();
                    drop(had);
                    freed.wait();
                    end.wait();
                });
            }
            freed.wait();
            let (kept, live) = (kept_by_threads(), live_bytes());
            end.wait();
            assert!(kept > 10 << 20, "the threads keep only {kept} bytes");
            let more = live.saturating_sub(before);
            assert!(
                more < kept / 4,
                "{more} bytes more are live, {kept} are kept"
            );
        });

        // What is in use counts, and no longer once it is freed. Other tests take little meanwhile.
        const DATA: usize = 32 << 20;
        let before = live_bytes();
        let data = vec![1_u8; DATA];
        let live = live_bytes();
        let more = live.saturating_sub(before);
        assert!(more > DATA as u64 * 3 / 4, "{before}, then {live}");
        drop(data);
        let after = live_bytes();
        assert!(after < live - DATA as u64 * 3 / 4, "{live}, then {after}");
    }

    /// The statistics are read while threads allocate and free: what stays in use is never missed
    /// by much, and never reads as 0, which would mean unknown and open the guard.
    #[test]
    fn what_stays_in_use_is_counted_while_many_threads_churn() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::mpsc;

        const THREADS: usize = 32;
        const HELD: usize = 64 << 20;
        let _alone = COUNTING.lock().unwrap_or_else(PoisonError::into_inner);
        let held = vec![1_u8; HELD];
        let stop = AtomicBool::new(false);
        let (mut low, mut high) = (u64::MAX, 0);
        std::thread::scope(|scope| {
            // In a ring, so that a thread also frees what another one allocated.
            let (senders, receivers): (Vec<_>, Vec<_>) =
                (0..THREADS).map(|_| mpsc::sync_channel(4)).unzip();
            for (i, from) in receivers.into_iter().enumerate() {
                let to = senders[(i + 1) % THREADS].clone();
                let stop = &stop;
                scope.spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let had: Vec<_> = (0..200)
                            .map(|n| Vec::<u8>::with_capacity(8 + (n * 167 + i) % 20_000))
                            .collect();
                        // A full neighbour is not waited for: then this thread frees them.
                        let _ = to.try_send(had);
                        let _ = from.try_recv();
                    }
                });
            }
            for _ in 0..100 {
                let live = live_bytes();
                (low, high) = (low.min(live), high.max(live));
            }
            stop.store(true, Ordering::Relaxed);
        });
        drop(held);
        assert!(low > (HELD / 10 * 9) as u64, "as little as {low} bytes");
        // The threads hold at most 1,600 buffers of 20,000 bytes each, their own and waiting ones.
        let most = (HELD + THREADS * 1200 * 20_000) as u64;
        assert!(high < most, "as much as {high} bytes");
    }
}
