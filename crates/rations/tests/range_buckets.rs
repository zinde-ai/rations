//! Range buckets on high-cardinality numeric fields stay exact: range
//! queries on a field with thousands of distinct values per shard match a brute-force
//! model after inserts, overwrites, deletes, expiry, bulk loads and a snapshot load.

use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::query::filter::Filter;
use rations::query::Query;
use rations::schema::Schema;
use rations::{Number, Result};

/// The records of the model: key to price.
type Model = BTreeMap<String, f64>;

/// One bulk input: key, fields, no TTL.
type Input = (String, Vec<(&'static str, String)>, Option<Duration>);

struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    /// Mostly distinct prices of different signs and magnitudes, some repeats.
    fn price(&mut self) -> f64 {
        let whole = self.next(2_000_000) as f64 / 8.0;
        match self.next(4) {
            0 => -whole,
            1 => whole / 1e4,
            2 => 1e9 + whole,
            _ => whole,
        }
    }
}

fn num(v: f64) -> Number {
    Number::new(v).expect("finite")
}

fn bounds() -> Vec<(Bound<f64>, Bound<f64>)> {
    use Bound::{Excluded, Included, Unbounded};
    vec![
        (Unbounded, Unbounded),
        (Included(0.0), Unbounded),
        (Unbounded, Excluded(0.0)),
        (Included(-1000.0), Excluded(1000.0)),
        (Excluded(-1e5), Included(1e5)),
        (Included(10.0), Included(10.0)),
        (Included(1e9), Excluded(1e9 + 100_000.0)),
        (Included(0.5), Excluded(200_000.0)),
        (Excluded(5.0), Excluded(5.0)),
        (Included(9.0), Included(1.0)),
    ]
}

fn bound(b: Bound<f64>) -> Bound<Number> {
    match b {
        Bound::Included(v) => Bound::Included(num(v)),
        Bound::Excluded(v) => Bound::Excluded(num(v)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn within(v: f64, lo: Bound<f64>, hi: Bound<f64>) -> bool {
    let above = match lo {
        Bound::Included(b) => v >= b,
        Bound::Excluded(b) => v > b,
        Bound::Unbounded => true,
    };
    let below = match hi {
        Bound::Included(b) => v <= b,
        Bound::Excluded(b) => v < b,
        Bound::Unbounded => true,
    };
    above && below
}

/// Every range gives the records of the model, as a count and as the exact key set.
fn check(items: &Collection, model: &Model) -> Result<()> {
    for (lo, hi) in bounds() {
        let filter = Filter::range("price", bound(lo), bound(hi));
        let mut want: Vec<&String> = model
            .iter()
            .filter(|(_, v)| within(**v, lo, hi))
            .map(|(k, _)| k)
            .collect();
        want.sort();
        let got = items.query(&Query::new().filter(filter.clone()).keys_only())?;
        let mut keys: Vec<&str> = got.rows.iter().map(|r| &*r.key).collect();
        keys.sort_unstable();
        let want: Vec<&str> = want.into_iter().map(String::as_str).collect();
        assert_eq!(
            (keys.len(), keys == want),
            (want.len(), true),
            "range {lo:?}..{hi:?}"
        );
        assert_eq!(got.total, want.len() as u64);
    }
    Ok(())
}

fn config(dir: &std::path::Path, shards: usize, clock: &Arc<ManualClock>) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        snapshot_dir: Some(dir.to_owned()),
        snapshot_interval: None,
        clock: clock.clone(),
        ..Config::default()
    }
}

/// A scratch directory that is removed when dropped (also when a check fails).
struct Dir(std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn ranges_stay_exact_through_every_kind_of_write() -> Result<()> {
    let dir = Dir(std::env::temp_dir().join(format!("rations-t018-{}", std::process::id())));
    let _ = fs::remove_dir_all(&dir.0);
    let dir = &dir;
    let clock = Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ));
    let db = Database::open(config(&dir.0, 2, &clock))?;
    let schema = || Schema::new().numeric("price");
    let single = db.create_collection("single", schema())?;
    let bulk = db.create_collection("bulk", schema())?;
    let mut rng = Lcg(18);
    let mut model = Model::new();

    // Single inserts: well over 4 096 distinct prices per shard, so buckets exist.
    for i in 0..12_000 {
        let (key, price) = (format!("k{i}"), rng.price());
        let text = price.to_string();
        if i % 10 == 0 {
            single.insert_with_ttl(&key, &[("price", text.as_bytes())], Duration::from_secs(60))?;
        } else {
            single.insert(&key, &[("price", text.as_bytes())])?;
        }
        model.insert(key, price);
    }
    check(&single, &model)?;

    // Overwrites (the old value must leave its bucket) and deletes.
    for i in 0..12_000 {
        match rng.next(4) {
            0 => {
                let (key, price) = (format!("k{i}"), rng.price());
                single.insert(&key, &[("price", price.to_string().as_bytes())])?;
                model.insert(key, price);
            }
            1 => {
                let key = format!("k{i}");
                assert_eq!(single.delete(&key), model.remove(&key).is_some());
            }
            _ => {}
        }
    }
    check(&single, &model)?;

    // Expiry: records written with a 60 s TTL are gone after the clock moves.
    clock.advance(Duration::from_secs(61));
    model.retain(|key, _| {
        let n: usize = key[1..].parse().expect("number");
        !n.is_multiple_of(10) || single.get(key).is_some()
    });
    check(&single, &model)?;

    // Bulk load builds the dictionaries in one pass.
    let mut bulk_model = Model::new();
    let batch: Vec<Input> = (0..12_000)
        .map(|i| {
            let price = rng.price();
            bulk_model.insert(format!("b{i}"), price);
            (format!("b{i}"), vec![("price", price.to_string())], None)
        })
        .collect();
    let report = bulk.insert_batch(batch, BatchOptions::default());
    assert!(report.rejected.is_empty());
    check(&bulk, &bulk_model)?;
    // Writes after a bulk load keep the buckets exact as well.
    for i in 0..3_000 {
        let key = format!("b{i}");
        if i % 2 == 0 {
            assert!(bulk.delete(&key));
            bulk_model.remove(&key);
        } else {
            let price = rng.price();
            bulk.insert(&key, &[("price", price.to_string().as_bytes())])?;
            bulk_model.insert(key, price);
        }
    }
    check(&bulk, &bulk_model)?;

    // Snapshot load rebuilds the buckets (into a different number of shards).
    db.snapshot()?;
    let loaded = Database::open(config(&dir.0, 3, &clock))?;
    check(&loaded.collection("single")?, &model)?;
    check(&loaded.collection("bulk")?, &bulk_model)?;
    Ok(())
}
