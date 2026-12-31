//! `Database::apply_run` as a replica uses it: by itself where it applies nothing.

use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations::log::{LogEntry, LogOp};
use rations::schema::Schema;

/// The entries of one message of the replication stream.
const BATCH: usize = 1000;

fn database() -> Database {
    let db = Database::new(Config {
        log_enabled: true,
        shards_per_collection: std::num::NonZeroUsize::MIN.saturating_add(7),
        ..Config::default()
    });
    db.create_collection("items", Schema::new().numeric("n"))
        .unwrap();
    db
}

/// How long a fresh database takes for `entries`, in batches, with or without runs.
fn replay(entries: &[LogEntry], runs: bool) -> Duration {
    let db = database();
    let started = Instant::now();
    for batch in entries.chunks(BATCH) {
        let mut rest = batch;
        while let Some(entry) = rest.first() {
            let (count, result) = if runs {
                db.apply_run(rest)
            } else {
                (0, Ok(()))
            };
            result.unwrap();
            if count == 0 {
                db.apply(entry).unwrap();
            }
            rest = &rest[count.max(1)..];
        }
    }
    let took = started.elapsed();
    assert_eq!(db.latest_lsn(), entries.len() as u64 + 1);
    took
}

/// A master that writes one key over and over (a counter): no run pays, so each entry is applied by
/// itself, and looking for a run must not read the whole batch again for each of them.
#[test]
fn a_batch_for_one_shard_costs_no_more_than_one_by_one() {
    let entries: Vec<LogEntry> = (0..20_000_u64)
        .map(|i| LogEntry {
            // Entry 1 created the collection.
            lsn: i + 2,
            op: LogOp::Put {
                collection: "items".into(),
                key: "counter".into(),
                fields: vec![("n".into(), i.to_string().into_bytes())],
                expires_at: None,
            },
        })
        .collect();
    let best = |runs| (0..3).map(|_| replay(&entries, runs)).min().unwrap();
    let (one_by_one, with_runs) = (best(false), best(true));
    assert!(
        with_runs < one_by_one * 4,
        "one by one {one_by_one:?}, looking for runs {with_runs:?}"
    );
}
