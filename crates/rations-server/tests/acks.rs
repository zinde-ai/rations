//! Write acks: `NONE`, `LEADER` and `ALL` with in-sync replicas, over real
//! masters and replicas in one process.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::{self, Acks};
use rations_server::{follow_master, serve, AckConfig, AckLevel, Node};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::Code;

/// A running server node (master or replica).
struct Running {
    node: Arc<Node>,
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
    follower: Option<JoinHandle<()>>,
}

impl Running {
    async fn data(&self) -> DataClient<Channel> {
        DataClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    async fn admin(&self) -> AdminClient<Channel> {
        AdminClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    /// Stops a replica from following (and reporting), like a paused process.
    fn pause(&mut self) {
        if let Some(follower) = self.follower.take() {
            follower.abort();
        }
    }

    /// Lets a paused replica follow again; it resumes from what it has applied.
    fn resume(&mut self) {
        self.follower = Some(tokio::spawn(follow_master(Arc::clone(&self.node))));
    }

    async fn stop(mut self) {
        self.pause();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = self.server.await;
    }

    /// Whether this node's database holds `key` in collection `a`.
    fn has(&self, key: &str) -> bool {
        self.node
            .database()
            .collection("a")
            .is_ok_and(|c| c.get(key).is_some())
    }
}

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        ..Config::default()
    })
}

async fn start(node: Node) -> Running {
    let node = Arc::new(node);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&node);
    let server = tokio::spawn(async move {
        serve(serving, listener, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    let follower = node
        .is_replica()
        .then(|| tokio::spawn(follow_master(Arc::clone(&node))));
    Running {
        node,
        addr,
        stop: Some(stop),
        server,
        follower,
    }
}

fn config(min_insync_replicas: usize, lag_max_ms: u64, timeout_ms: u64) -> AckConfig {
    AckConfig {
        default_acks: AckLevel::Leader,
        min_insync_replicas,
        replica_lag_max: Duration::from_millis(lag_max_ms),
        ack_timeout: Duration::from_millis(timeout_ms),
    }
}

/// A master with collection `a` (text `color`, numeric `price`).
async fn start_master(acks: AckConfig) -> Running {
    let db = database();
    db.create_collection("a", Schema::new().text("color").numeric("price"))
        .unwrap();
    start(Node::new(db, "master").with_ack_config(acks)).await
}

async fn start_replica(name: &str, master: SocketAddr) -> Running {
    start(Node::replica(database(), name, master.to_string())).await
}

fn insert(key: &str, acks: Acks) -> pb::InsertRequest {
    pb::InsertRequest {
        collection: "a".into(),
        key: key.into(),
        fields: vec![
            pb::Field {
                name: "color".into(),
                value: b"red".to_vec(),
            },
            pb::Field {
                name: "price".into(),
                value: b"12.5".to_vec(),
            },
        ],
        acks: acks as i32,
        ..Default::default()
    }
}

/// The master's view of its replicas: `(node, lsn, lag_ms, in_sync)`.
async fn replicas_of(master: &Running) -> Vec<(String, u64, u64, bool)> {
    let status = master
        .admin()
        .await
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner();
    let partition = &status.partitions[0];
    assert_eq!(partition.master_lsn, master.node.database().latest_lsn());
    partition
        .replicas
        .iter()
        .map(|r| (r.node.clone(), r.lsn, r.lag_ms, r.in_sync))
        .collect()
}

/// Waits until the master reports exactly these replicas as in sync.
async fn wait_in_sync(master: &Running, names: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let replicas = replicas_of(master).await;
        let mut in_sync: Vec<&str> = replicas
            .iter()
            .filter(|r| r.3)
            .map(|r| r.0.as_str())
            .collect();
        in_sync.sort_unstable();
        if in_sync == names {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "wanted {names:?} in sync, got {replicas:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_all_writes_complete_at_their_own_log_positions() {
    const WRITES: usize = 64;
    let master = start_master(config(1, 30_000, 30_000)).await;
    let base = master.node.database().latest_lsn();
    let mut reporter = ReplicationClient::connect(format!("http://{}", master.addr))
        .await
        .unwrap();
    let report = |lsn| pb::AppliedReport {
        node: "controlled".into(),
        instance: 1,
        applied_lsn: lsn,
        term: master.node.term(),
        ..Default::default()
    };
    reporter.report_applied(report(base)).await.unwrap();

    let data = master.data().await;
    let (completed, mut results) = tokio::sync::mpsc::channel(WRITES);
    for i in 0..WRITES {
        let mut client = data.clone();
        let completed = completed.clone();
        tokio::spawn(async move {
            let key = format!("k{i}");
            let result = client.insert(insert(&key, Acks::All)).await;
            completed.send((key, result)).await.unwrap();
        });
    }
    drop(completed);
    wait_until("all inserts to enter the master's log", || {
        master.node.database().latest_lsn() == base + WRITES as u64
    })
    .await;
    for entry in master.node.database().log_from(base + 1).unwrap() {
        let rations::log::LogOp::Put { key, .. } = entry.op else {
            panic!("expected insert");
        };
        reporter.report_applied(report(entry.lsn)).await.unwrap();
        let (returned, result) = tokio::time::timeout(Duration::from_secs(3), results.recv())
            .await
            .expect("each report must release its write")
            .expect("write result");
        result.unwrap();
        assert_eq!(returned, key, "wrong write released at LSN {}", entry.lsn);
    }
    master.stop().await;
}

#[tokio::test]
async fn all_without_a_log_entry_does_not_wait_for_an_unrelated_write() {
    let master = start_master(config(1, 10_000, 500)).await;
    let mut replica = start_replica("r", master.addr).await;
    wait_in_sync(&master, &["r"]).await;
    replica.pause();
    let mut data = master.data().await;
    data.insert(insert("unrelated", Acks::Leader))
        .await
        .unwrap();
    let response = data
        .delete(pb::KeyRequest {
            collection: "a".into(),
            key: "absent".into(),
            acks: Acks::All as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!response.deleted);
    let batch = pb::WriteBatchRequest {
        collection: "a".into(),
        acks: Acks::All as i32,
        records: vec![pb::BatchRecord {
            key: "invalid".into(),
            fields: vec![pb::Field {
                name: "price".into(),
                value: b"invalid".to_vec(),
            }],
            ttl_ms: None,
        }],
    };
    let reply = data
        .write_batch(tokio_stream::iter([batch]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.written, 0);
    assert_eq!(reply.rejected.len(), 1);
    replica.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn an_all_write_returns_only_after_every_in_sync_replica_has_the_entry() {
    let master = start_master(config(1, 10_000, 10_000)).await;
    let r1 = start_replica("r1", master.addr).await;
    let r2 = start_replica("r2", master.addr).await;
    wait_in_sync(&master, &["r1", "r2"]).await;

    let mut data = master.data().await;
    for i in 0..50 {
        let key = format!("k{i}");
        data.insert(insert(&key, Acks::All)).await.unwrap();
        // No polling: the entry is already on both replicas when the call returns.
        assert!(r1.has(&key), "r1 lacks {key}");
        assert!(r2.has(&key), "r2 lacks {key}");
    }

    // Other write calls honour ALL too: batch, expire, set, remove, persist, delete.
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(pb::WriteBatchRequest {
        collection: "a".into(),
        records: (0..20)
            .map(|i| pb::BatchRecord {
                key: format!("b{i}"),
                fields: vec![pb::Field {
                    name: "color".into(),
                    value: b"blue".to_vec(),
                }],
                ttl_ms: None,
            })
            .collect(),
        acks: Acks::All as i32,
    })
    .await
    .unwrap();
    drop(tx);
    let batch = data
        .write_batch(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(batch.written, 20);
    assert!(r1.has("b19") && r2.has("b19"));

    data.expire(pb::ExpireRequest {
        collection: "a".into(),
        key: "k1".into(),
        ttl_ms: 3_600_000,
        acks: Acks::All as i32,
    })
    .await
    .unwrap();
    for replica in [&r1, &r2] {
        let ttl = replica.node.database().collection("a").unwrap().ttl("k1");
        assert!(matches!(ttl, Some(Some(_))), "{ttl:?}");
    }
    data.delete(pb::KeyRequest {
        collection: "a".into(),
        key: "k2".into(),
        acks: Acks::All as i32,
    })
    .await
    .unwrap();
    assert!(!r1.has("k2") && !r2.has("k2"));

    // Status shows both replicas at the master's LSN, in sync, with no lag.
    let latest = master.node.database().latest_lsn();
    let replicas = replicas_of(&master).await;
    assert_eq!(replicas.len(), 2);
    for (name, lsn, lag_ms, in_sync) in replicas {
        assert_eq!((lsn, lag_ms, in_sync), (latest, 0, true), "{name}");
    }

    for node in [r1, r2, master] {
        node.stop().await;
    }
}

#[tokio::test]
async fn a_paused_replica_drops_out_and_all_writes_continue() {
    let master = start_master(config(1, 500, 10_000)).await;
    let r1 = start_replica("r1", master.addr).await;
    let mut r2 = start_replica("r2", master.addr).await;
    wait_in_sync(&master, &["r1", "r2"]).await;
    let mut data = master.data().await;
    // A write whose entry r2 has reported: its last report then reached the master after
    // `before`. (On a busy machine r2 may have dropped out already and the write returned
    // without it; then try again.)
    let before = loop {
        let before = Instant::now();
        data.insert(insert("before", Acks::All)).await.unwrap();
        let latest = master.node.database().latest_lsn();
        let replicas = replicas_of(&master).await;
        if replicas.iter().any(|r| r.0 == "r2" && r.1 >= latest) {
            break before;
        }
        wait_in_sync(&master, &["r1", "r2"]).await;
    };

    r2.pause();
    // The first ALL write waits for r2 until it counts as out of sync, then succeeds
    // on r1 alone. A replica drops out once its lag or the age of its last report passes
    // `replica_lag_max`: its last report is not older than `before`, and its
    // lag counts from a time no earlier than `before` (this write's, or that of a write
    // less than the master's sample resolution before it), so the master cannot count it
    // out before
    // `before + 500 ms`. How much of that the write itself waits depends on how long
    // the machine took to get here.
    let started = Instant::now();
    data.insert(insert("while-paused", Acks::All))
        .await
        .unwrap();
    let returned = Instant::now();
    let waited = returned - started;
    let earliest = Duration::from_millis(500).saturating_sub(started - before);
    assert!(
        waited >= earliest,
        "returned after {waited:?}, before r2 could have dropped out ({earliest:?})"
    );
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
    assert!(r1.has("while-paused"));
    assert!(!r2.has("while-paused"));

    // r2 is now out of sync, behind the master, with a lag counted from its first
    // missing entry, the `while-paused` write, which was made before `returned`; it may
    // have dropped out on the age of its last report with a lag still under 500 ms. The
    // next writes do not wait for it.
    let asked = Instant::now();
    let replicas = replicas_of(&master).await;
    let r2_status = replicas.iter().find(|r| r.0 == "r2").unwrap();
    assert!(!r2_status.3, "{replicas:?}");
    assert!(
        r2_status.1 < master.node.database().latest_lsn(),
        "{replicas:?}"
    );
    let least = (asked - returned).as_millis();
    assert!(
        u128::from(r2_status.2) >= least,
        "lag {} under the {least} ms since the write",
        r2_status.2
    );
    assert!(replicas.iter().find(|r| r.0 == "r1").unwrap().3);
    let started = Instant::now();
    for i in 0..10 {
        data.insert(insert(&format!("fast{i}"), Acks::All))
            .await
            .unwrap();
    }
    assert!(started.elapsed() < Duration::from_millis(400));
    assert!(r1.has("fast9"));

    // Resumed, r2 catches up and rejoins the in-sync set.
    r2.resume();
    wait_in_sync(&master, &["r1", "r2"]).await;
    assert!(r2.has("fast9") && r2.has("while-paused"));
    data.insert(insert("after", Acks::All)).await.unwrap();
    assert!(r2.has("after"));

    for node in [r1, r2, master] {
        node.stop().await;
    }
}

#[tokio::test]
async fn too_few_in_sync_replicas_fail_without_changing_anything() {
    // Two replicas required: one paused replica is enough to fail.
    let master = start_master(config(2, 400, 10_000)).await;
    let r1 = start_replica("r1", master.addr).await;
    let mut r2 = start_replica("r2", master.addr).await;
    wait_in_sync(&master, &["r1", "r2"]).await;
    let mut data = master.data().await;
    data.insert(insert("ok", Acks::All)).await.unwrap();

    // Reports stop; after the lag limit the master counts r2 out.
    r2.pause();
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_in_sync(&master, &["r1"]).await;

    let lsn = master.node.database().latest_lsn();
    let err = data.insert(insert("nope", Acks::All)).await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(err.message().starts_with("NOT_ENOUGH_REPLICAS"), "{err}");
    // Nothing was applied: not on the master, not in its log, not on r1.
    assert!(!master.has("nope"));
    assert_eq!(master.node.database().latest_lsn(), lsn);
    assert!(!r1.has("nope"));
    // Every ALL call kind fails the same way and changes nothing.
    let err = data
        .delete(pb::KeyRequest {
            collection: "a".into(),
            key: "ok".into(),
            acks: Acks::All as i32,
        })
        .await
        .unwrap_err();
    assert!(err.message().starts_with("NOT_ENOUGH_REPLICAS"), "{err}");
    assert!(master.has("ok"));
    assert_eq!(master.node.database().latest_lsn(), lsn);

    // LEADER and NONE do not care how many replicas are in sync.
    data.insert(insert("leader", Acks::Leader)).await.unwrap();
    assert!(master.has("leader"));

    for node in [r1, r2, master] {
        node.stop().await;
    }
}

#[tokio::test]
async fn a_master_without_replicas_needs_min_insync_zero_for_all() {
    let master = start_master(config(0, 10_000, 10_000)).await;
    let mut data = master.data().await;
    data.insert(insert("k", Acks::All)).await.unwrap();
    assert!(master.has("k"));
    master.stop().await;
}

#[tokio::test]
async fn an_all_write_that_gets_no_acks_in_time_is_deadline_exceeded_but_applied() {
    // The silent replica counts as in sync for 10 s, longer than the 300 ms ack timeout.
    let master = start_master(config(1, 10_000, 300)).await;
    let mut r1 = start_replica("r1", master.addr).await;
    wait_in_sync(&master, &["r1"]).await;
    r1.pause();

    let mut data = master.data().await;
    let started = Instant::now();
    let err = data.insert(insert("late", Acks::All)).await.unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded, "{err}");
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(250), "{waited:?}");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
    // The write may still have been applied: here it was, on the master.
    assert!(master.has("late"));

    // A client deadline shorter than the server's wins.
    let mut request = tonic::Request::new(insert("late2", Acks::All));
    request.set_timeout(Duration::from_millis(400));
    let started = Instant::now();
    let err = data.insert(request).await.unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded, "{err}");
    assert!(started.elapsed() < Duration::from_millis(600));

    // The replica resumes and gets both entries.
    r1.resume();
    wait_until("r1 to get both writes", || {
        r1.has("late") && r1.has("late2")
    })
    .await;

    for node in [r1, master] {
        node.stop().await;
    }
}

#[tokio::test]
async fn the_server_default_acks_apply_when_a_request_names_none() {
    let mut acks = config(1, 10_000, 10_000);
    acks.default_acks = AckLevel::All;
    let master = start_master(acks).await;
    let mut data = master.data().await;

    // Unspecified means ALL here, and a lone master has no replica in sync.
    let err = data
        .insert(insert("k", Acks::Unspecified))
        .await
        .unwrap_err();
    assert!(err.message().starts_with("NOT_ENOUGH_REPLICAS"), "{err}");
    // An explicit level overrides the default.
    data.insert(insert("k", Acks::Leader)).await.unwrap();
    assert!(master.has("k"));
    master.stop().await;
}

#[tokio::test]
async fn leader_reports_errors_and_none_does_not() {
    let master = start_master(config(1, 10_000, 10_000)).await;
    let mut data = master.data().await;
    let unknown = |acks| pb::InsertRequest {
        collection: "nope".into(),
        key: "k".into(),
        acks: acks as i32,
        ..Default::default()
    };
    let bad_number = |acks| pb::InsertRequest {
        fields: vec![pb::Field {
            name: "price".into(),
            value: b"not a number".to_vec(),
        }],
        ..insert("k", acks)
    };

    let err = data.insert(unknown(Acks::Leader)).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = data.insert(bad_number(Acks::Leader)).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // NONE accepts the same requests silently and applies nothing.
    data.insert(unknown(Acks::None)).await.unwrap();
    data.insert(bad_number(Acks::None)).await.unwrap();
    // A valid NONE write is applied soon after.
    data.insert(insert("fire", Acks::None)).await.unwrap();
    wait_until("the NONE write", || master.has("fire")).await;
    assert!(!master.has("k"));

    // NONE writes are applied in the order they were sent.
    for i in 0..200 {
        let mut request = insert("ordered", Acks::None);
        request.fields[1].value = i.to_string().into_bytes();
        data.insert(request).await.unwrap();
    }
    wait_until("the last NONE write", || {
        let record = master
            .node
            .database()
            .collection("a")
            .unwrap()
            .get("ordered");
        record.is_some_and(|fields| {
            fields
                .iter()
                .any(|(name, value)| &**name == "price" && value.as_slice() == b"199")
        })
    })
    .await;

    // A NONE batch reports the records it accepted and rejects none.
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tx.send(pb::WriteBatchRequest {
        collection: "nope".into(),
        records: vec![pb::BatchRecord {
            key: "x".into(),
            ..Default::default()
        }],
        acks: Acks::None as i32,
    })
    .await
    .unwrap();
    drop(tx);
    let batch = data
        .write_batch(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((batch.written, batch.rejected.len()), (1, 0));
    master.stop().await;
}

/// `NONE` returns before the write is applied: with the blocking pool held by a test
/// task, the call returns while the write cannot have run yet.
#[test]
fn none_returns_before_the_write_is_applied() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let master = start_master(config(1, 10_000, 10_000)).await;
        let mut data = master.data().await;

        // Take the only blocking thread; every library call waits behind this.
        let (release, hold) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = hold.recv();
        });
        tokio::time::sleep(Duration::from_millis(100)).await;

        data.insert(insert("early", Acks::None)).await.unwrap();
        assert!(
            !master.has("early"),
            "the NONE write was applied before the call returned"
        );

        release.send(()).unwrap();
        blocker.await.unwrap();
        wait_until("the queued write", || master.has("early")).await;
        master.stop().await;
    });
}

#[tokio::test]
async fn replicas_do_not_take_writes_at_any_acks_and_masters_only_take_reports() {
    let master = start_master(config(1, 10_000, 10_000)).await;
    let r1 = start_replica("r1", master.addr).await;
    wait_in_sync(&master, &["r1"]).await;

    let mut data = r1.data().await;
    for acks in [Acks::None, Acks::Leader, Acks::All] {
        let err = data.insert(insert("k", acks)).await.unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "{acks:?}");
    }

    let report = pb::AppliedReport {
        node: "x".into(),
        applied_lsn: 1,
        instance: 1,
        term: 0,
        ..Default::default()
    };
    let mut to_replica = ReplicationClient::connect(format!("http://{}", r1.addr))
        .await
        .unwrap();
    let err = to_replica.report_applied(report.clone()).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let mut to_master = ReplicationClient::connect(format!("http://{}", master.addr))
        .await
        .unwrap();
    let err = to_master
        .report_applied(pb::AppliedReport::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    to_master.report_applied(report).await.unwrap();
    // A reporter that is not following is listed, and out of sync as soon as it is behind.
    let names: Vec<String> = replicas_of(&master)
        .await
        .into_iter()
        .map(|r| r.0)
        .collect();
    assert_eq!(names, ["r1", "x"]);

    r1.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn replicas_that_share_a_name_are_counted_separately() {
    // Both are started with the same name, as happens when `--node-name` is left at its
    // default.
    let master = start_master(config(2, 500, 10_000)).await;
    let r1 = start_replica("node-0", master.addr).await;
    let mut r2 = start_replica("node-0", master.addr).await;
    wait_in_sync(&master, &["node-0", "node-0"]).await;
    assert_eq!(replicas_of(&master).await.len(), 2);

    let mut data = master.data().await;
    data.insert(insert("both", Acks::All)).await.unwrap();
    assert!(r1.has("both") && r2.has("both"));

    // With two required, one silent replica fails the write, as two distinct ones would.
    r2.pause();
    tokio::time::sleep(Duration::from_millis(700)).await;
    let err = data.insert(insert("one", Acks::All)).await.unwrap_err();
    assert!(err.message().starts_with("NOT_ENOUGH_REPLICAS"), "{err}");

    for node in [r1, r2, master] {
        node.stop().await;
    }
}

#[tokio::test]
async fn the_ack_timeout_counts_per_message_of_a_write_batch() {
    // The stream lasts longer than the 400 ms timeout; each message is acked at once.
    let master = start_master(config(1, 10_000, 400)).await;
    let r1 = start_replica("r1", master.addr).await;
    wait_in_sync(&master, &["r1"]).await;

    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let sender = tokio::spawn(async move {
        for i in 0..8 {
            tx.send(pb::WriteBatchRequest {
                collection: "a".into(),
                records: vec![pb::BatchRecord {
                    key: format!("m{i}"),
                    ..Default::default()
                }],
                acks: Acks::All as i32,
            })
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let batch = master
        .data()
        .await
        .write_batch(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    sender.await.unwrap();
    assert_eq!(batch.written, 8);
    assert!(r1.has("m7"));

    r1.stop().await;
    master.stop().await;
}
