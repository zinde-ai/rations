//! Exact per-record expiry: expired records are invisible to every read
//! and query, before and after the expiry thread removes them.

use std::num::NonZeroUsize;
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::log::{LogEntry, LogOp};
use rations::query::filter::Filter;
use rations::query::{Order, Query};
use rations::schema::Schema;
use rations::{Number, Result};

const SECOND: Duration = Duration::from_secs(1);

fn setup(tick: Duration) -> (Database, Arc<ManualClock>, Collection) {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000)));
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
        clock: clock.clone(),
        expiry_tick: tick,
        ..Config::default()
    });
    let items = db
        .create_collection("items", Schema::new().text("tag").numeric("price"))
        .expect("valid schema");
    (db, clock, items)
}

/// A tick long enough that the thread never runs during a test.
const NEVER: Duration = Duration::from_secs(3600);

fn live_keys(items: &Collection) -> Result<Vec<String>> {
    let mut keys: Vec<String> = items
        .query(&Query::new().keys_only())?
        .rows
        .iter()
        .map(|row| row.key.to_string())
        .collect();
    keys.sort();
    Ok(keys)
}

/// Every read and query agrees that exactly the records `0..keep` are alive.
fn assert_only_first(items: &Collection, keep: usize) -> Result<()> {
    let expected: Vec<String> = (0..keep).map(|i| format!("k{i:02}")).collect();
    assert_eq!(live_keys(items)?, expected);
    assert_eq!(items.len(), keep);
    assert_eq!(items.is_empty(), keep == 0);
    for i in 0..20 {
        let key = format!("k{i:02}");
        assert_eq!(items.exists(&key), i < keep, "{key}");
        assert_eq!(items.get(&key).is_some(), i < keep, "{key}");
    }
    let tagged = items.query(&Query::new().filter(Filter::Eq("tag".into(), b"t".to_vec())))?;
    assert_eq!(tagged.total, keep as u64);
    let priced = items.query(&Query::new().filter(Filter::Range {
        field: "price".into(),
        min: Included(Number::parse(b"0")?),
        max: Unbounded,
    }))?;
    assert_eq!(priced.total, keep as u64);
    let paged = items.query(&Query::new().offset(1).limit(5))?;
    assert_eq!(paged.total, keep as u64);
    assert_eq!(paged.rows.len(), keep.saturating_sub(1).min(5));
    Ok(())
}

fn fill(items: &Collection, expiring: Duration) -> Result<()> {
    for i in 0..20 {
        let fields: &[(&str, &[u8])] = &[("tag", b"t"), ("price", b"1")];
        let key = format!("k{i:02}");
        if i < 10 {
            items.insert(&key, fields)?;
        } else {
            items.insert_with_ttl(&key, fields, expiring)?;
        }
    }
    Ok(())
}

#[test]
fn expired_records_are_invisible_before_the_thread_removes_them() -> Result<()> {
    let (_db, clock, items) = setup(NEVER);
    fill(&items, 5 * SECOND)?;
    assert_only_first(&items, 20)?;
    clock.advance(5 * SECOND - Duration::from_millis(1));
    assert_only_first(&items, 20)?;
    clock.advance(Duration::from_millis(1)); // now == expires_at: expired
    assert_only_first(&items, 10)?;
    // A write to every shard removes the due records; nothing changes for readers.
    for i in 0..40 {
        items.insert(&format!("w{i}"), &[])?;
        items.delete(&format!("w{i}"));
    }
    assert_only_first(&items, 10)?;
    Ok(())
}

#[test]
fn overwrite_and_persist_clear_expiry() -> Result<()> {
    let (_db, clock, items) = setup(NEVER);
    items.insert_with_ttl("a", &[("tag", b"t")], 10 * SECOND)?;
    items.insert_with_ttl("b", &[("tag", b"t")], 10 * SECOND)?;
    items.insert_with_ttl("c", &[("tag", b"t")], 10 * SECOND)?;
    assert_eq!(items.ttl("a"), Some(Some(10 * SECOND)));
    items.insert("a", &[("tag", b"u")])?; // overwrite clears it
    assert_eq!(items.ttl("a"), Some(None));
    items.set_fields("b", &[("tag", b"u")])?; // merge keeps it
    assert_eq!(items.ttl("b"), Some(Some(10 * SECOND)));
    assert_eq!(items.remove_fields("b", &["tag"]), 1);
    assert_eq!(items.ttl("b"), Some(Some(10 * SECOND)));
    assert!(items.persist("c"));
    assert!(!items.persist("c"));
    assert!(!items.persist("missing"));
    assert!(!items.expire("missing", SECOND));
    assert_eq!(items.ttl("missing"), None);
    clock.advance(11 * SECOND);
    assert_eq!(live_keys(&items)?, vec!["a", "c"]);
    assert_eq!(items.ttl("b"), None);
    Ok(())
}

#[test]
fn absolute_expiry_times_are_stored_as_given() -> Result<()> {
    let (_db, clock, items) = setup(NEVER);
    let at = UNIX_EPOCH + Duration::from_millis(1_005_500);
    items.insert_expiring_at("a", &[("tag", b"x")], at)?;
    items.insert("b", &[("tag", b"x")])?;
    assert!(items.expire_at("b", at));
    // Exactly the time given, whatever the collection's clock reads.
    assert_eq!(items.ttl("a"), Some(Some(Duration::from_millis(5_500))));
    assert_eq!(items.ttl("b"), Some(Some(Duration::from_millis(5_500))));
    clock.set(at - Duration::from_millis(1));
    assert!(items.exists("a") && items.exists("b"));
    clock.set(at);
    assert!(!items.exists("a") && !items.exists("b"));
    assert!(!items.expire_at("b", at + SECOND)); // missing record

    // Past times expire at once; far-future times are capped at the year 9999.
    clock.set(UNIX_EPOCH + Duration::from_secs(1_000));
    items.insert_expiring_at("past", &[], UNIX_EPOCH + SECOND)?;
    assert!(!items.exists("past"));
    items.insert("c", &[])?;
    assert!(items.expire_at("c", UNIX_EPOCH));
    assert!(!items.exists("c"));
    items.insert_expiring_at("far", &[], UNIX_EPOCH + Duration::from_secs(u64::MAX / 2))?;
    let end = Duration::from_millis(253_402_300_799_999);
    assert_eq!(
        items.ttl("far"),
        Some(Some(end - Duration::from_secs(1_000)))
    );
    Ok(())
}

#[test]
fn zero_and_huge_ttls_and_writes_to_a_due_key() -> Result<()> {
    let (_db, clock, items) = setup(NEVER);
    items.insert_with_ttl("zero", &[], Duration::ZERO)?;
    assert!(!items.exists("zero"));
    items.insert("x", &[("tag", b"t")])?;
    assert!(items.expire("x", Duration::ZERO));
    assert!(!items.exists("x"));
    assert!(!items.expire("x", SECOND)); // due: acts on a missing record
    items.set_fields("x", &[("price", b"2")])?; // recreates it, without expiry
    assert_eq!(items.ttl("x"), Some(None));
    assert_eq!(items.get("x").map(|f| f.len()), Some(1));
    items.insert_with_ttl("forever", &[], Duration::MAX)?;
    clock.advance(Duration::from_secs(100 * 365 * 24 * 3600));
    assert!(items.exists("forever"));
    assert_eq!(items.len(), 2);
    assert_eq!(items.delete_many(&["zero", "x"]), vec![false, true]);
    Ok(())
}

#[test]
fn batch_ttls_and_repeated_keys() -> Result<()> {
    let (_db, clock, items) = setup(NEVER);
    let records = vec![
        ("a", vec![("tag", "t")], Some(5 * SECOND)),
        ("b", vec![("tag", "t")], None),
        ("c", vec![("tag", "t")], Some(5 * SECOND)),
        ("c", vec![("tag", "u")], None), // the last accepted record wins
        ("d", vec![("tag", "t")], Some(5 * SECOND)),
        ("d", vec![("tag", "u")], Some(20 * SECOND)),
    ];
    let report = items.insert_batch(records, BatchOptions::default());
    assert_eq!(report.loaded, 6);
    assert_eq!(items.ttl("a"), Some(Some(5 * SECOND)));
    assert_eq!(items.ttl("b"), Some(None));
    assert_eq!(items.ttl("c"), Some(None));
    assert_eq!(items.ttl("d"), Some(Some(20 * SECOND)));
    clock.advance(6 * SECOND);
    assert_eq!(live_keys(&items)?, vec!["b", "c", "d"]);
    Ok(())
}

#[test]
fn close_is_idempotent_and_reads_stay_exact() -> Result<()> {
    let (db, clock, items) = setup(Duration::from_millis(1));
    items.insert_with_ttl("a", &[], SECOND)?;
    db.close();
    db.close();
    clock.advance(2 * SECOND);
    assert!(!items.exists("a"));
    items.insert("b", &[])?;
    assert_eq!(items.len(), 1);
    drop(db); // drop after close is fine, and so is a drop without close
    let (db, _clock, _items) = setup(Duration::ZERO);
    drop(db);
    Ok(())
}

#[test]
fn sorted_queries_and_totals_skip_expired_records() -> Result<()> {
    let (_db, clock, items) = setup(NEVER);
    for i in 0..20u32 {
        let price = i.to_string();
        let fields: &[(&str, &[u8])] = &[("tag", b"t"), ("price", price.as_bytes())];
        // The five cheapest records expire.
        if i < 5 {
            items.insert_with_ttl(&format!("k{i:02}"), fields, SECOND)?;
        } else {
            items.insert(&format!("k{i:02}"), fields)?;
        }
    }
    clock.advance(SECOND);
    let result = items.query(
        &Query::new()
            .sort_by("price", Order::Asc)
            .limit(3)
            .keys_only(),
    )?;
    assert_eq!(result.total, 15);
    let keys: Vec<_> = result.rows.iter().map(|r| r.key.to_string()).collect();
    assert_eq!(keys, vec!["k05", "k06", "k07"]);
    Ok(())
}

#[test]
fn groups_and_reducers_skip_expired_records() -> Result<()> {
    use rations::query::group::{Aggregate, Reducer};
    let (_db, clock, items) = setup(NEVER);
    for i in 0..6u32 {
        let price = (i + 1).to_string();
        // `u` records (prices 4..=6) expire; so does the whole `u` group.
        let tag: &[u8] = if i < 3 { b"t" } else { b"u" };
        let fields: &[(&str, &[u8])] = &[("tag", tag), ("price", price.as_bytes())];
        if i < 3 {
            items.insert(&format!("k{i}"), fields)?;
        } else {
            items.insert_with_ttl(&format!("k{i}"), fields, SECOND)?;
        }
    }
    let grouped = || {
        items.query(&Query::new().group_by(["tag"]).reduce([
            Reducer::count(),
            Reducer::sum("price"),
            Reducer::min("price"),
            Reducer::max("price"),
            Reducer::avg("price"),
        ]))
    };
    assert_eq!(grouped()?.total, 2);
    clock.advance(SECOND);
    let result = grouped()?;
    assert_eq!(result.total, 1);
    assert_eq!(result.groups.len(), 1);
    assert_eq!(
        result.groups[0].reduced,
        vec![
            Aggregate::Count(3),
            Aggregate::Number(6.0),
            Aggregate::Number(1.0),
            Aggregate::Number(3.0),
            Aggregate::Number(2.0),
        ]
    );
    Ok(())
}

#[test]
fn due_records_are_kept_for_the_log_and_gone_for_every_other_call() -> Result<()> {
    let start = UNIX_EPOCH + Duration::from_secs(1000);
    let clock = Arc::new(ManualClock::new(start));
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::MIN,
        clock: clock.clone(),
        expiry_tick: Duration::from_millis(1),
        ..Config::default()
    });
    let items = db.create_collection("items", Schema::new().text("t"))?;
    let extend = |db: &Database, key: &str| {
        db.apply(&LogEntry {
            lsn: 1,
            op: LogOp::Persist {
                collection: "items".into(),
                key: key.into(),
            },
        })
    };
    db.keep_due(true);
    for key in ["a", "b", "c"] {
        items.insert_with_ttl(key, &[("t", b"x")], Duration::from_secs(1))?;
    }
    clock.advance(Duration::from_secs(2));
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!((items.len(), items.get("a")), (0, None));
    extend(&db, "a")?;
    assert_eq!((items.len(), items.exists("a")), (1, true));

    // A snapshot has them, and a database that keeps them too loads them.
    let mut snapshot = Vec::new();
    db.snapshot_to(&mut snapshot)?;
    for keeps in [true, false] {
        let copy = Database::new(Config {
            clock: clock.clone(),
            ..Config::default()
        });
        copy.keep_due(keeps);
        copy.restore(snapshot.as_slice(), &[])?;
        extend(&copy, "b")?;
        assert_eq!(copy.collection("items")?.exists("b"), keeps);
    }

    // Any other write finds none, and removes them.
    assert!(!items.persist("b"));
    extend(&db, "c")?;
    assert!(!items.exists("c"));

    items.insert_with_ttl("d", &[], Duration::ZERO)?;
    db.keep_due(false);
    extend(&db, "d")?;
    assert!(!items.exists("d"));
    Ok(())
}
