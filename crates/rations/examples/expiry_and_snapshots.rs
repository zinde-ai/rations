//! Expiry (exact, with a manual clock) and snapshots (recovery after a restart).
//!
//! Run with `cargo run --example expiry_and_snapshots`.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::query::filter::Filter;
use rations::query::Query;
use rations::schema::Schema;

/// Runs the example. `pub` so `tests/examples.rs` can run it under `cargo test`.
pub fn main() -> rations::Result<()> {
    // A manual clock makes expiry deterministic; production code uses the default clock.
    let clock = Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ));
    let dir = std::env::temp_dir().join(format!("rations-example-{}", std::process::id()));
    let config = Config {
        clock: clock.clone(),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None, // no timer: we snapshot on demand and on close
        ..Config::default()
    };

    let _ = std::fs::remove_dir_all(&dir); // start clean if an earlier run was interrupted
    let db = Database::open(config.clone())?;
    let sessions = db.create_collection("sessions", Schema::new().text("user").text("plan"))?;
    sessions.insert_with_ttl(
        "s1",
        &[("user", b"ann"), ("plan", b"free")],
        Duration::from_secs(60),
    )?;
    sessions.insert_with_ttl(
        "s2",
        &[("user", b"bob"), ("plan", b"free")],
        Duration::from_secs(3600),
    )?;
    sessions.insert("s3", &[("user", b"cy"), ("plan", b"pro")])?; // never expires
    println!("s1 ttl: {:?}", sessions.ttl("s1"));
    println!("s3 ttl: {:?}", sessions.ttl("s3")); // Some(None): live, no expiry

    // Change expiry later.
    assert!(sessions.expire("s3", Duration::from_secs(7200)));
    assert!(sessions.persist("s3"));

    // Exact expiry: once the clock passes the expiry time the record is gone for
    // `get`, `exists`, `len` and every query, even before it has been physically removed.
    clock.advance(Duration::from_secs(61));
    assert!(!sessions.exists("s1"));
    assert!(sessions.get("s1").is_none());
    assert_eq!(sessions.len(), 2);
    let free = sessions.query(&Query::new().filter(Filter::eq("plan", "free")).count_only())?;
    assert_eq!(free.total, 1);
    println!("free sessions after 61 s: {}", free.total);

    // Snapshot to disk. A crash would lose writes made after the last snapshot.
    db.snapshot()?;
    sessions.insert("late", &[("user", b"dee"), ("plan", b"free")])?;
    // A clean close() writes another snapshot (best effort, silent on failure), so "late" is
    // saved too. Only a crash before the next snapshot loses it.
    db.close();
    drop(db);

    // "Restart": open the same directory again.
    let db = Database::open(config)?;
    let sessions = db.collection("sessions")?;
    println!("after restart: {} records", sessions.len());
    assert!(!sessions.exists("s1")); // expired before the snapshot
    assert!(sessions.exists("s2") && sessions.exists("s3") && sessions.exists("late"));
    // The indexes were rebuilt: queries work.
    let pros = sessions.query(&Query::new().filter(Filter::eq("plan", "pro")).keys_only())?;
    assert_eq!(pros.total, 1);
    // Expiry survived as an absolute time: s2 has 3600 - 61 s left.
    assert_eq!(sessions.ttl("s2"), Some(Some(Duration::from_secs(3539))));

    db.close();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
