//! Shared helpers for the benchmark binaries: a seeded synthetic data generator and
//! collection builders. Included with `mod support;` from each bench.
#![allow(dead_code)] // each bench binary uses a different subset

use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::schema::Schema;

/// A tiny deterministic hash (splitmix64), so data is reproducible without a `rand` dependency.
pub fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Describes a synthetic data set. Record `i` is a pure function of `(seed, i)`.
#[derive(Clone, Copy, Debug)]
pub struct Generator {
    /// Seed for every pseudo-random choice.
    pub seed: u64,
    /// Number of records.
    pub records: usize,
    /// Number of text fields `t0..` (all indexed).
    pub text_fields: usize,
    /// Number of numeric fields `n0..` (all indexed).
    pub numeric_fields: usize,
    /// Distinct values of every text field except the last (which is high-cardinality).
    pub text_cardinality: u64,
    /// Distinct values of the first numeric field `n0`; `n1..` and the last field are
    /// described in [`Generator::numeric`].
    pub numeric_cardinality: u64,
    /// Length in bytes of each text value (padded), to model short vs long values.
    pub value_len: usize,
    /// Whether the last text and numeric fields hold one distinct value per record.
    /// When false, every field is low cardinality.
    pub unique_last: bool,
}

impl Generator {
    /// The default shape: 3 text + 3 numeric fields, 100 distinct text values,
    /// 100 distinct values for `n0`.
    ///
    /// * `t0, t1` – low cardinality text; `t2` – one distinct value per record.
    /// * `n0` – low cardinality numeric (`numeric_cardinality`); `n1` – 100 000 distinct
    ///   values; `n2` – unique per record (a timestamp-like **high-cardinality** field).
    pub fn new(records: usize) -> Self {
        Self {
            seed: 42,
            records,
            text_fields: 3,
            numeric_fields: 3,
            text_cardinality: 100,
            numeric_cardinality: 100,
            value_len: 12,
            unique_last: true,
        }
    }

    /// Same shape but each low-cardinality text field has only `cardinality` values.
    pub fn with_text_cardinality(mut self, cardinality: u64) -> Self {
        self.text_cardinality = cardinality;
        self
    }

    /// Same shape but every low-cardinality text and numeric field has `cardinality` values.
    pub fn with_cardinality(mut self, cardinality: u64) -> Self {
        self.text_cardinality = cardinality;
        self.numeric_cardinality = cardinality;
        self
    }

    /// Same shape but with no unique-per-record field: every field repeats its values.
    pub fn repeating(mut self) -> Self {
        self.unique_last = false;
        self
    }

    /// The schema matching this generator.
    pub fn schema(&self) -> Schema {
        let mut schema = Schema::new();
        for f in 0..self.text_fields {
            schema = schema.text(&format!("t{f}"));
        }
        for f in 0..self.numeric_fields {
            schema = schema.numeric(&format!("n{f}"));
        }
        schema
    }

    /// Key of record `i`.
    pub fn key(&self, i: usize) -> String {
        format!("rec:{i:09}")
    }

    fn text(&self, i: usize, field: usize) -> String {
        let last = self.unique_last && field + 1 == self.text_fields;
        let v = if last {
            i as u64 // unique per record
        } else {
            mix(self.seed ^ ((field as u64) << 48) ^ i as u64) % self.text_cardinality
        };
        format!("{v:0>width$}", width = self.value_len)
    }

    fn numeric(&self, i: usize, field: usize) -> String {
        let last = self.unique_last && field + 1 == self.numeric_fields;
        let h = mix(self.seed ^ 0xABCD ^ ((field as u64) << 40) ^ i as u64);
        let v = if last {
            i as u64 * 7 + h % 7 // unique, spread out
        } else if field == 0 || !self.unique_last {
            h % self.numeric_cardinality
        } else {
            h % 100_000
        };
        v.to_string()
    }

    /// The fields of record `i` as owned `(name, value)` pairs.
    pub fn record(&self, i: usize) -> Vec<(String, String)> {
        let mut out = Vec::with_capacity(self.text_fields + self.numeric_fields);
        for f in 0..self.text_fields {
            out.push((format!("t{f}"), self.text(i, f)));
        }
        for f in 0..self.numeric_fields {
            out.push((format!("n{f}"), self.numeric(i, f)));
        }
        out
    }

    /// Iterator over all `(key, fields)` pairs.
    pub fn pairs(&self) -> impl Iterator<Item = (String, Vec<(String, String)>)> + '_ {
        (0..self.records).map(|i| (self.key(i), self.record(i)))
    }

    /// Iterator over all `(key, fields, no ttl)` items, ready for `insert_batch`.
    pub fn iter(
        &self,
    ) -> impl Iterator<Item = (String, Vec<(String, String)>, Option<Duration>)> + '_ {
        self.pairs().map(|(key, fields)| (key, fields, None))
    }
}

/// A fresh database whose collection `items` follows `gen`'s schema.
pub fn empty(gen: &Generator) -> (Database, Collection) {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(16).expect("nonzero"),
        ..Config::default()
    });
    let items = db
        .create_collection("items", gen.schema())
        .expect("create collection");
    (db, items)
}

/// A database loaded with every record of `gen` through `insert_batch`.
pub fn loaded(gen: &Generator) -> (Database, Collection) {
    let (db, items) = empty(gen);
    let report = items.insert_batch(gen.iter(), BatchOptions::default());
    assert_eq!(report.loaded, gen.records);
    assert!(report.rejected.is_empty());
    (db, items)
}

/// The configuration of a database that loads and writes snapshots in `dir`, with no timer.
pub fn in_dir(dir: &Path) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(16).expect("nonzero"),
        snapshot_dir: Some(dir.to_owned()),
        snapshot_interval: None,
        ..Config::default()
    }
}

/// Writes a snapshot file of `db` into `dir` (emptied first).
pub fn snapshot_into(db: &Database, dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).expect("snapshot directory");
    let file = std::fs::File::create(dir.join("snapshot-00000000000000000001.rsnap"));
    db.snapshot_to(file.expect("snapshot file"))
        .expect("snapshot");
}

/// Sets its flag when dropped, also while a panic unwinds.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Runs `work` and returns its result with the highest value `live` had meanwhile. A second
/// thread reads `live` without a pause, so only a peak of about a microsecond can be missed.
pub fn peak_while<T>(live: fn() -> isize, work: impl FnOnce() -> T) -> (T, isize) {
    let (started, done) = (AtomicBool::new(false), AtomicBool::new(false));
    thread::scope(|scope| {
        // The scope waits for the sampler, so a panic in `work` has to stop it too.
        let stop = SetOnDrop(&done);
        let sampler = scope.spawn(|| {
            let mut peak = live();
            started.store(true, Ordering::Release);
            while !done.load(Ordering::Acquire) {
                peak = peak.max(live());
                std::hint::spin_loop();
            }
            peak.max(live())
        });
        while !started.load(Ordering::Acquire) {
            thread::yield_now();
        }
        let result = work();
        drop(stop);
        (result, sampler.join().expect("sampler"))
    })
}

/// The record counts to benchmark: 100 K and 1 M, plus 10 M when `RATIONS_BENCH_10M=1`.
/// `RATIONS_BENCH_SIZES=1000,5000` overrides the list (used for quick smoke runs).
pub fn sizes() -> Vec<usize> {
    if let Ok(list) = std::env::var("RATIONS_BENCH_SIZES") {
        return list
            .split(',')
            .filter_map(|s| s.trim().parse().ok())
            .collect();
    }
    let mut sizes = vec![100_000, 1_000_000];
    if std::env::var("RATIONS_BENCH_10M").is_ok_and(|v| v == "1") {
        sizes.push(10_000_000);
    }
    sizes
}

/// Human label for a size: `100K`, `1M`, `10M`.
pub fn label(n: usize) -> String {
    if n >= 1_000_000 && n.is_multiple_of(1_000_000) {
        format!("{}M", n / 1_000_000)
    } else if n >= 1_000 && n.is_multiple_of(1_000) {
        format!("{}K", n / 1_000)
    } else {
        n.to_string()
    }
}
