//! How long a partition takes to restore from S3: the time from "a master with an
//! empty database starts restoring" to "its database holds everything", at 100 K and 1 M
//! records. The store is the in-memory object store, so the numbers leave out the network:
//! add the time to download the objects (size over the link's throughput; the snapshot size
//! is printed).
//!
//! The partition is a snapshot of N records (2 fields) plus a log tail of `TAIL` later writes
//! in segments, as a master leaves it a few seconds after its last snapshot.
//!
//! ```sh
//! cargo bench -p rations-server --bench restore
//! RATIONS_BENCH_RECORDS=100000,1000000 RATIONS_BENCH_TAIL=10000 cargo bench -p rations-server --bench restore
//! ```

use std::sync::Arc;
use std::time::Instant;

use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::sink::{encode_segment, Layout};
use rations_server::{restore_database, Node, SinkConfig};

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        ..Config::default()
    })
}

fn env_list(name: &str, default: &[u64]) -> Vec<u64> {
    match std::env::var(name) {
        Ok(value) => value
            .split(',')
            .filter_map(|part| part.trim().parse().ok())
            .collect(),
        Err(_) => default.to_vec(),
    }
}

/// Fills `store` with a snapshot of `records` records and a tail of `tail` writes after it.
/// Returns the snapshot's size in bytes and the segments' total size.
async fn prepare(
    store: &dyn ObjectStore,
    layout: &Layout,
    records: u64,
    tail: u64,
) -> (usize, usize) {
    // The default log buffer (256 MiB) holds the whole log of the run, so `log_from` has it.
    let source = database();
    let items = source
        .create_collection("items", Schema::new().text("color").numeric("n"))
        .expect("collection");
    let colors: [&[u8]; 4] = [b"red", b"green", b"blue", b"black"];
    for i in 0..records {
        let n = i.to_string();
        items
            .insert(
                &format!("key{i}"),
                &[("color", colors[(i % 4) as usize]), ("n", n.as_bytes())],
            )
            .expect("insert");
    }
    let lsn = source.latest_lsn();
    let mut snapshot = Vec::new();
    source.snapshot_to(&mut snapshot).expect("snapshot");
    let snapshot_bytes = snapshot.len();
    store
        .put(&layout.snapshot(lsn), PutPayload::from(snapshot))
        .await
        .expect("put snapshot");
    // The tail: updates of existing records, in segments of 5000 entries.
    for i in 0..tail {
        let n = (i * 7).to_string();
        items
            .set_fields(
                &format!("key{}", i % records.max(1)),
                &[("n", n.as_bytes())],
            )
            .expect("update");
    }
    let mut segment_bytes = 0;
    if let Some(entries) = source.log_from(lsn + 1) {
        for chunk in entries.chunks(5000) {
            let bytes = encode_segment(chunk);
            segment_bytes += bytes.len();
            store
                .put(
                    &layout.segment(chunk[0].lsn, chunk[chunk.len() - 1].lsn),
                    PutPayload::from(bytes),
                )
                .await
                .expect("put segment");
        }
    }
    (snapshot_bytes, segment_bytes)
}

#[tokio::main]
async fn main() {
    let sizes = env_list("RATIONS_BENCH_RECORDS", &[100_000, 1_000_000]);
    let tail = env_list("RATIONS_BENCH_TAIL", &[10_000])[0];
    let layout = Layout::new(&SinkConfig::default());
    println!(
        "restore from the in-memory object store (no network), snapshot + {tail} tail entries"
    );
    println!(
        "{:>10} {:>14} {:>14} {:>14} {:>12}",
        "records", "snapshot MiB", "segments MiB", "restore", "records/s"
    );
    for records in sizes {
        let store = Arc::new(InMemory::new());
        let (snapshot_bytes, segment_bytes) = prepare(store.as_ref(), &layout, records, tail).await;
        // Three restores into fresh nodes; the first one warms the allocator, report all.
        let mut times = Vec::new();
        for _ in 0..3 {
            let node = Arc::new(Node::new(database(), "restoring"));
            let started = Instant::now();
            let report = restore_database(&node, store.as_ref(), &layout)
                .await
                .expect("restore");
            let took = started.elapsed();
            assert!(report.restored);
            assert_eq!(
                node.database().collection("items").expect("items").len() as u64,
                records
            );
            times.push(took);
        }
        let best = times.iter().min().copied().unwrap_or_default();
        let listed: Vec<String> = times.iter().map(|t| format!("{:.2?}", t)).collect();
        println!(
            "{:>10} {:>14.1} {:>14.1} {:>14} {:>12.0}   (runs: {})",
            records,
            snapshot_bytes as f64 / (1 << 20) as f64,
            segment_bytes as f64 / (1 << 20) as f64,
            format!("{best:.2?}"),
            records as f64 / best.as_secs_f64(),
            listed.join(", ")
        );
    }
}
