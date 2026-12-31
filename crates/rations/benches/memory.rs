//! Memory per record. A counting global allocator (the `stats_alloc`
//! dev-dependency, which holds the `unsafe` so this workspace stays `unsafe`-free) measures
//! the live heap after a bulk load, for low- and high-repetition data, so the saving from
//! value sharing shows up, what expiry times and single inserts add, and the time and peak of loading a snapshot. Prints a markdown table; run with
//! `cargo bench -p rations --bench memory`. Sizes as in `queries` (`RATIONS_BENCH_10M=1`).

// Each bench binary includes the same helpers; this one has no criterion group.
#![allow(missing_docs)]

mod support;

use std::alloc::System;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::bulk::BatchOptions;
use rations::db::{Config, Database};
use rations::schema::{FieldNames, Schema};
use rations::shard::Shard;
use roaring::RoaringBitmap;
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::{empty, in_dir, label, loaded, peak_while, sizes, snapshot_into, Generator};

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// Bytes currently allocated and not yet freed.
fn live_bytes() -> isize {
    let s = ALLOC.stats();
    // `realloc` already adds its size change to `bytes_allocated` / `bytes_deallocated`.
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

/// A field name and value as the shard takes them.
type Pair<'a> = (&'a str, &'a [u8]);

/// Bytes per item that building `f` keeps allocated (the result is dropped afterwards).
fn per_item<T>(items: usize, f: impl FnOnce() -> T) -> f64 {
    let before = live_bytes();
    let built = f();
    let bytes = live_bytes() - before;
    drop(built);
    bytes as f64 / items as f64
}

/// The breakdown for T020: the building blocks of a shard measured alone, then whole
/// shards that differ by one field, so the difference is that field's cost per record.
fn breakdown() {
    const N: usize = 300_000;
    println!("\nBuilding blocks ({N} items each), bytes per item:\n");
    println!("| block | bytes |");
    println!("|---|---|");
    let keys: Vec<String> = (0..N).map(|i| format!("rec:{i:09}")).collect();
    let arcs: Vec<Arc<str>> = keys.iter().map(|k| Arc::from(k.as_str())).collect();
    let values: Vec<Arc<[u8]>> = keys.iter().map(|k| Arc::from(k.as_bytes())).collect();
    let mut rows: Vec<(&str, f64)> = vec![
        (
            "`Arc<str>` of a 12-byte key",
            per_item(N, || {
                keys.iter()
                    .map(|k| Arc::<str>::from(k.as_str()))
                    .collect::<Vec<_>>()
            }),
        ),
        (
            "`HashMap<Arc<str>, u32>` entry (key shared)",
            per_item(N, || {
                let mut map = HashMap::new();
                for (i, key) in arcs.iter().enumerate() {
                    map.insert(Arc::clone(key), i as u32);
                }
                map
            }),
        ),
        (
            "`Vec<Option<Record>>` slot (40 bytes) grown by push",
            per_item(N, || {
                let mut slots = Vec::new();
                for key in &arcs {
                    slots.push(Some((Arc::clone(key), Vec::<(u32, u32)>::new())));
                }
                slots
            }),
        ),
        (
            "`Vec<(u32, u32)>` of 1 / 4 / 6 fields: 1 field",
            per_item(N, || {
                (0..N).map(|i| vec![(i as u32, 1u32)]).collect::<Vec<_>>()
            }),
        ),
        (
            "`Vec<(u32, u32)>` of 1 / 4 / 6 fields: 4 fields",
            per_item(N, || {
                (0..N)
                    .map(|i| vec![(i as u32, 1u32); 4])
                    .collect::<Vec<_>>()
            }),
        ),
        (
            "`Vec<(u32, u32)>` of 1 / 4 / 6 fields: 6 fields",
            per_item(N, || {
                (0..N)
                    .map(|i| vec![(i as u32, 1u32); 6])
                    .collect::<Vec<_>>()
            }),
        ),
        (
            "`RoaringBitmap` holding one id",
            per_item(N, || {
                (0..N)
                    .map(|i| {
                        let mut bitmap = RoaringBitmap::new();
                        bitmap.insert(i as u32);
                        bitmap
                    })
                    .collect::<Vec<_>>()
            }),
        ),
        (
            "`Arc<[u8]>` of a 12-byte value",
            per_item(N, || {
                keys.iter()
                    .map(|k| Arc::<[u8]>::from(k.as_bytes()))
                    .collect::<Vec<_>>()
            }),
        ),
        (
            "`BTreeMap<Arc<[u8]>, u32>` entry, ascending inserts",
            per_item(N, || {
                let mut map = BTreeMap::new();
                for (i, value) in values.iter().enumerate() {
                    map.insert(Arc::clone(value), i as u32);
                }
                map
            }),
        ),
        (
            "`BTreeMap<u64, u32>` entry, ascending inserts",
            per_item(N, || {
                let mut map = BTreeMap::new();
                for i in 0..N {
                    map.insert(i as u64, i as u32);
                }
                map
            }),
        ),
    ];
    for (name, bytes) in rows.drain(..) {
        println!("| {name} | {bytes:.0} |");
    }

    println!("\nOne shard of {N} records, bytes per record:\n");
    println!("| records hold | bytes/record |");
    println!("|---|---|");
    let mix = |i: usize| -> u64 {
        let mut x = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (x ^ (x >> 31)) % 100
    };
    type Gen = Box<dyn Fn(usize) -> String>;
    let one: Gen = Box::new(|_| "000000000000".into());
    let text100: Gen = Box::new(move |i| format!("{:0>12}", mix(i)));
    let text_unique: Gen = Box::new(|i| format!("{i:0>12}"));
    let num100: Gen = Box::new(move |i| mix(i).to_string());
    let num_unique: Gen = Box::new(move |i| (i * 7 + (mix(i) % 7) as usize).to_string());
    let cases: Vec<(&str, Vec<(&str, &Gen)>)> = vec![
        ("a key only, no fields", vec![]),
        ("+ 1 text field, one value for all", vec![("t0", &one)]),
        ("+ 1 text field, 100 values", vec![("t0", &text100)]),
        (
            "+ 1 text field, a different value each",
            vec![("t0", &text_unique)],
        ),
        ("+ 1 numeric field, 100 values", vec![("n0", &num100)]),
        (
            "+ 1 numeric field, a different value each",
            vec![("n0", &num_unique)],
        ),
        (
            "+ 1 field not in the schema, 100 values",
            vec![("zz", &text100)],
        ),
        (
            "+ 2 text and 2 numeric fields, 100 values each",
            vec![
                ("t0", &text100),
                ("t1", &text100),
                ("n0", &num100),
                ("n1", &num100),
            ],
        ),
    ];
    for (name, fields) in cases {
        let records: Vec<(String, Vec<(&str, String)>)> = (0..N)
            .map(|i| {
                (
                    keys[i].clone(),
                    fields.iter().map(|(f, g)| (*f, g(i))).collect(),
                )
            })
            .collect();
        let bytes: Vec<(&str, Vec<Pair>)> = records
            .iter()
            .map(|(k, f)| {
                (
                    k.as_str(),
                    f.iter().map(|(a, b)| (*a, b.as_bytes())).collect(),
                )
            })
            .collect();
        let input: Vec<(&str, &[Pair])> = bytes.iter().map(|(k, f)| (*k, f.as_slice())).collect();
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .text("t0")
            .text("t1")
            .numeric("n0")
            .numeric("n1")
            .resolve(&names)
            .expect("schema");
        let mut shard = Shard::new(schema, names);
        let before = live_bytes();
        let outcomes = shard.insert_batch(&input);
        let bytes_used = live_bytes() - before;
        assert!(outcomes.iter().all(Result::is_ok));
        println!("| {name} | {:.0} |", bytes_used as f64 / N as f64);
    }
    println!();
}

/// Which records of [`expiry_and_growth`] expire, and how they are written.
#[derive(Clone, Copy)]
enum Fill {
    /// `insert_batch`, the record of every `n`th index with an expiry, none for 0.
    Bulk(usize),
    /// One `insert` after another.
    OneByOne,
}

/// The live heap of a database whose records expire, or were inserted one at a time, beside that of
/// the same records loaded in bulk without an expiry.
fn expiry_and_growth() {
    const MIB: f64 = 1024.0 * 1024.0;
    println!("\n| records | written | live heap (MiB) | bytes/record |");
    println!("|---|---|---|---|");
    for n in sizes() {
        let gen = Generator::new(n);
        for (name, fill) in [
            ("bulk load, no expiry", Fill::Bulk(0)),
            ("bulk load, every record expires", Fill::Bulk(1)),
            ("bulk load, one record in 100 expires", Fill::Bulk(100)),
            ("single inserts, no expiry", Fill::OneByOne),
        ] {
            let before = live_bytes();
            let (db, items) = empty(&gen);
            match fill {
                Fill::Bulk(every) => {
                    let hour = Duration::from_secs(3600);
                    let records = gen.pairs().enumerate().map(|(i, (key, fields))| {
                        let expires = every != 0 && i % every == 0;
                        (key, fields, expires.then_some(hour))
                    });
                    let report = items.insert_batch(records, BatchOptions::default());
                    assert_eq!(report.loaded, n);
                }
                Fill::OneByOne => {
                    for (key, fields) in gen.pairs() {
                        let fields: Vec<(&str, &[u8])> = fields
                            .iter()
                            .map(|(name, value)| (name.as_str(), value.as_bytes()))
                            .collect();
                        items.insert(&key, &fields).expect("insert");
                    }
                }
            }
            let bytes = (live_bytes() - before) as f64;
            println!(
                "| {} | {name} | {:.2} | {:.2} |",
                label(n),
                bytes / MIB,
                bytes / n as f64
            );
            assert_eq!(items.len(), n);
            drop((db, items));
        }
    }
    println!();
}

/// Restores a snapshot held in memory: the one place that says how.
fn restore(bytes: &[u8]) -> Database {
    let db = Database::new(Config {
        snapshot_dir: None,
        ..in_dir(Path::new(""))
    });
    db.restore_bytes(bytes, &[]).expect("restore");
    db
}

/// `Database::open` of a snapshot file, its time (the best of 3) and its peak of live bytes, and
/// the peak of a restore from the same snapshot in memory, whose own bytes are left out; both
/// beside the bytes of the loaded database.
fn snapshot_load() {
    const MIB: f64 = 1024.0 * 1024.0;
    println!(
        "\n| records | snapshot file (MiB) | loaded (MiB) | open (ms) | peak of open (MiB) | over \
         | peak of a restore from bytes (MiB) | over |"
    );
    println!("|---|---|---|---|---|---|---|---|");
    let dir = std::env::temp_dir().join(format!("rations-bench-memory-{}", std::process::id()));
    for n in sizes() {
        let (db, items) = loaded(&Generator::new(n));
        snapshot_into(&db, &dir);
        drop((db, items));
        let file = std::fs::read_dir(&dir).expect("snapshot directory").next();
        let bytes = std::fs::read(file.expect("a file").expect("entry").path()).expect("read");
        // Another database writes its own snapshot when it is dropped: start from the same file.
        let again = || {
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("snapshot directory");
            std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), &bytes).expect("write");
        };
        let mut open_ms = f64::INFINITY;
        for _ in 0..3 {
            again();
            let start = Instant::now();
            let db = Database::open(in_dir(&dir)).expect("open");
            open_ms = open_ms.min(start.elapsed().as_secs_f64() * 1e3);
            drop(db);
        }
        again();
        let before = live_bytes();
        let (db, peak) = peak_while(live_bytes, || Database::open(in_dir(&dir)).expect("open"));
        let (held, peak) = ((live_bytes() - before) as f64, (peak - before) as f64);
        drop(db);
        let before = live_bytes();
        let (db, restored) = peak_while(live_bytes, || restore(&bytes));
        let restored = (restored - before) as f64;
        println!(
            "| {} | {:.1} | {:.1} | {:.0} | {:.1} | {:.0} % | {:.1} | {:.0} % |",
            label(n),
            bytes.len() as f64 / MIB,
            held / MIB,
            open_ms,
            peak / MIB,
            (peak / held - 1.0) * 100.0,
            restored / MIB,
            (restored / held - 1.0) * 100.0
        );
        drop(db);
    }
    let _ = std::fs::remove_dir_all(&dir);
    println!();
}

fn main() {
    breakdown();
    expiry_and_growth();
    snapshot_load();
    println!("| records | data | live heap (MiB) | bytes/record | raw input bytes/record |");
    println!("|---|---|---|---|---|");
    for n in sizes() {
        let datasets = [
            (
                "2 unique fields, other text values nearly all distinct",
                Generator::new(n).with_text_cardinality(n as u64),
            ),
            (
                "2 unique fields, 100 values in other text fields",
                Generator::new(n),
            ),
            (
                "no unique field, 100 values per field",
                Generator::new(n).repeating(),
            ),
            (
                "no unique field, 5 values per field",
                Generator::new(n).repeating().with_cardinality(5),
            ),
        ];
        for (name, gen) in datasets {
            let sample = 1000.min(n);
            let raw = gen
                .pairs()
                .take(sample)
                .map(|(k, f)| k.len() + f.iter().map(|(a, b)| a.len() + b.len()).sum::<usize>())
                .sum::<usize>()
                / sample;
            let before = live_bytes();
            let (db, items) = loaded(&gen);
            let bytes = (live_bytes() - before).max(0) as usize;
            println!(
                "| {} | {} | {:.1} | {:.0} | {} |",
                label(n),
                name,
                bytes as f64 / (1024.0 * 1024.0),
                bytes as f64 / n as f64,
                raw
            );
            assert_eq!(items.len(), n);
            drop(items);
            drop(db);
        }
    }
}
