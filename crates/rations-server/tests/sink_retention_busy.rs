//! Retention of the S3 sink on a partition whose writes never pause.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{ObjectMeta, ObjectStore};
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::sink::Layout;
use rations_server::{run_sink, Node, SinkConfig};

const KEPT: usize = 3;

/// The LSNs of the snapshots and the `(first, last)` of the segments, all at one moment.
async fn stored(store: &InMemory) -> (BTreeSet<u64>, BTreeSet<(u64, u64)>) {
    let all: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    let paths = || all.iter().map(|meta| &meta.location);
    (
        paths().filter_map(Layout::parse_snapshot).collect(),
        paths().filter_map(Layout::parse_segment).collect(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_partition_is_cleaned_up_while_it_takes_writes() {
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let items = db
        .create_collection("items", Schema::new().numeric("n"))
        .unwrap();
    let node = Arc::new(Node::new(db, "m"));
    let store = Arc::new(InMemory::new());
    let config = SinkConfig {
        cluster: "c".into(),
        partition: 0,
        segment_interval: Duration::from_millis(30),
        segment_bytes: 2048,
        snapshot_interval: Duration::from_millis(250),
        snapshots_kept: KEPT,
        ..SinkConfig::default()
    };
    tokio::spawn(run_sink(
        Arc::clone(&node),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        config,
    ));

    // Every snapshot that was ever in the store, also the ones that are deleted by now.
    let mut seen = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut written = 0u32;
    let (snapshots, segments) = loop {
        for _ in 0..3 {
            let n = written.to_string();
            items
                .insert(&format!("k{}", written % 500), &[("n", n.as_bytes())])
                .unwrap();
            written += 1;
        }
        let (snapshots, segments) = stored(&store).await;
        seen.extend(&snapshots);
        // Retention deletes the old snapshots first and their segments after.
        let oldest = snapshots.first().copied().unwrap_or(0);
        let cleaned = snapshots.len() == KEPT && segments.iter().all(|&(_, last)| last > oldest);
        if seen.len() >= 2 * KEPT && cleaned {
            break (snapshots, segments);
        }
        assert!(
            Instant::now() < deadline,
            "never cleaned up while busy: {snapshots:?} {segments:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };

    let newest: BTreeSet<u64> = seen.iter().rev().take(KEPT).copied().collect();
    assert_eq!(snapshots, newest, "the newest snapshots stay");
    let segments: Vec<_> = segments.into_iter().collect();
    for pair in segments.windows(2) {
        assert_eq!(pair[0].1 + 1, pair[1].0, "gap between {pair:?}");
    }
    let (oldest, last) = (snapshots.first().unwrap(), snapshots.last().unwrap());
    assert!(segments.first().unwrap().0 <= oldest + 1, "{segments:?}");
    assert!(segments.last().unwrap().1 >= *last, "{segments:?}");
}
