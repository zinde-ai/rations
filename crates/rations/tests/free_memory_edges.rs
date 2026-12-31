//! `Database::free_unused_memory` at awkward moments: beside index changes, snapshots, cursors,
//! page tokens, write sessions, drops, bulk loads and other callers.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::engine::{
    AggregateOptions, IndexDefinition, IndexField, Rations, Reduce, SearchOptions,
};
use rations::expiry::ManualClock;
use rations::lock::write_session;
use rations::query::{Order, Query};
use rations::schema::Schema;

fn config(shards: usize, clock: &Arc<ManualClock>) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("shards"),
        clock: Arc::clone(clock) as _,
        ..Config::default()
    }
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1000)))
}

/// Ends the threads of a scope also when an assertion fails.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A small generator, so that a failure comes again.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn shop() -> IndexDefinition {
    IndexDefinition::new("shop")
        .prefix("item:")
        .field(IndexField::text("title").sortable())
        .field(IndexField::numeric("n").sortable())
}

/// What `engine` answers about everything the test writes, but for the order of rows that a
/// rebuild may change.
fn answers(engine: &Rations) -> Vec<String> {
    let mut answers = Vec::new();
    let mut keys = engine.list_keys("*").expect("keys");
    keys.sort();
    for key in &keys {
        let mut fields = engine.hash_get_all(key).expect("hash");
        fields.sort();
        answers.push(format!("{key} {fields:?} {:?}", engine.ttl(key)));
    }
    answers.push(format!("{:?}", engine.suggest_len("words")));
    if engine.definition("shop").is_ok() {
        let info = engine.index_info("shop").expect("info");
        answers.push(format!("{} docs", info.num_docs));
        for query in ["*", "fox", "red -dog", "@n:[3 40]", "re*", "%foxx%"] {
            let scored = SearchOptions::new().with_scores().limit(0, 1000);
            let result = engine.search("shop", query, &scored).expect(query);
            let mut rows: Vec<_> = result
                .documents
                .iter()
                .map(|row| format!("{row:?}"))
                .collect();
            rows.sort();
            answers.push(format!("{query} {} {rows:?}", result.total));
        }
    }
    answers
}

/// One thread writes the same to two engines, index changes included, while two others free the
/// memory of one of them again and again: both answer alike.
#[test]
fn index_changes_and_hash_writes_during_rebuilds_answer_the_same() {
    let clock = clock();
    let [freed, kept] = [0, 1].map(|_| Rations::new(config(2, &clock)));
    let stop = AtomicBool::new(false);
    let rebuilds = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        for _ in 0..2 {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let done = freed.db().free_unused_memory();
                    rebuilds.fetch_add(done.into(), Ordering::Relaxed);
                }
            });
        }
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        let words = [
            "red fox",
            "fox fox dog",
            "a lazy dog",
            "\u{e9}t\u{e9} fox",
            "",
        ];
        let mut round = 0;
        while round < 400 || rebuilds.load(Ordering::Relaxed) < 40 {
            assert!(round < 20_000, "too few rebuilds: {rebuilds:?}");
            let (what, i, n) = (random.below(16), random.below(60), random.below(50));
            for engine in [&freed, &kept] {
                let key = if i % 3 == 0 {
                    format!("other:{i}")
                } else {
                    format!("item:{i}")
                };
                let n = n.to_string();
                let fields = [
                    ("title", words[i % words.len()].as_bytes()),
                    ("n", n.as_bytes()),
                    ("note", n.as_bytes()),
                ];
                match what {
                    0 => drop(engine.create_index(&shop())),
                    1 => drop(engine.drop_index("shop", false)),
                    2 => drop(engine.alter_index("shop", &[IndexField::tag("note")])),
                    3 => {
                        engine.delete(&key);
                    }
                    4 => {
                        engine.expire(&key, Duration::from_secs(1 + i as u64 % 9));
                    }
                    5 => {
                        engine.persist(&key);
                    }
                    6 => {
                        engine
                            .hash_remove(&key, &["note", "title"])
                            .expect("remove");
                    }
                    7 => {
                        engine.hash_increment(&key, "n", 1).expect("increment");
                    }
                    8 => {
                        engine
                            .suggest_add("words", &key, 1.0, true, None)
                            .expect("suggest");
                    }
                    9 => {
                        engine.suggest_delete("words", &key).expect("suggest");
                    }
                    10 | 11 => {
                        let keys: Vec<String> = (0..600)
                            .map(|j| format!("{}:gone{j}", ["item", "other"][j % 2]))
                            .collect();
                        let gone: Vec<_> = keys.iter().map(|k| (k.as_str(), &fields[..])).collect();
                        engine.hash_set_many(&gone).expect("many");
                        for key in &keys {
                            assert!(engine.delete(key), "{key}");
                        }
                    }
                    _ => {
                        engine.hash_set(&key, &fields).expect("set");
                    }
                }
            }
            if round % 7 == 0 {
                clock.advance(Duration::from_secs(1));
            }
            if round % 5 == 0 {
                assert_eq!(answers(&freed), answers(&kept), "round {round}");
            }
            round += 1;
        }
    });
    assert_eq!(answers(&freed), answers(&kept), "at the end");
}

/// Hashes of an index, most of them deleted.
fn engine_with_room() -> Rations {
    let engine = Rations::new(config(3, &clock()));
    engine.create_index(&shop()).expect("index");
    for i in 0..4000 {
        let n = i.to_string();
        let fields = [("title", &b"red fox"[..]), ("n", n.as_bytes())];
        engine
            .hash_set(&format!("item:{i:04}"), &fields)
            .expect("set");
    }
    for i in (0..4000).filter(|i| i % 10 != 0) {
        engine.delete(&format!("item:{i:04}"));
    }
    engine
}

/// Every token and cursor batch comes from before a rebuild and is used after it.
#[test]
fn page_tokens_and_cursors_from_before_a_rebuild_go_on() {
    for options in [
        SearchOptions::new().sort_by("n", Order::Desc),
        SearchOptions::new().with_scores(),
        SearchOptions::new(),
    ] {
        let engine = engine_with_room();
        let options = options.limit(0, 37).with_page_token();
        let mut page = engine.search("shop", "fox", &options).expect("search");
        let mut keys = Vec::new();
        loop {
            keys.extend(page.documents.iter().map(|row| row.key.to_string()));
            let Some(token) = page.page_token.take() else {
                break;
            };
            let churn = keys.len() + 10_000;
            for i in 0..3000 {
                engine
                    .hash_set(&format!("item:x{churn}:{i}"), &[("title", b"dog")])
                    .expect("set");
            }
            for i in 0..3000 {
                engine.delete(&format!("item:x{churn}:{i}"));
            }
            assert!(engine.db().free_unused_memory());
            while engine.db().free_unused_memory() {}
            page = engine
                .search("shop", "fox", &options.clone().after(&token))
                .expect("next page");
        }
        assert_eq!(keys.len(), 400);
        let distinct: BTreeSet<_> = keys.iter().collect();
        assert_eq!(distinct.len(), 400);
    }

    let engine = engine_with_room();
    let options = AggregateOptions::new()
        .load(&["n"])
        .group_by(&["n"], &[Reduce::count().alias("c")]);
    let mut batch = engine
        .aggregate_cursor("shop", "*", &options, Some(33), None)
        .expect("cursor");
    while engine.db().free_unused_memory() {}
    let mut rows = batch.rows.len();
    while batch.id != 0 {
        batch = engine.cursor_read("shop", batch.id, None).expect("read");
        rows += batch.rows.len();
    }
    assert_eq!(rows, 400);
}

fn fill(items: &Collection, name: &str, records: usize) {
    let records = (0..records).map(|i| (format!("{name}{i}"), [("n", i.to_string())], None));
    let report = items.insert_batch(records, BatchOptions::default());
    assert!(report.rejected.is_empty());
}

fn empty(items: &Collection, name: &str, records: usize) {
    for i in 0..records {
        items.delete(&format!("{name}{i}"));
    }
}

/// Snapshots, loads of them and two callers at once: nobody waits for ever, every snapshot has
/// the records that stay, and the log does not see the rebuilds.
#[test]
fn snapshots_and_restores_begin_during_rebuilds() {
    let db = Database::new(Config {
        log_enabled: true,
        ..config(2, &clock())
    });
    let items = db
        .create_collection("items", Schema::new().numeric("n"))
        .expect("collection");
    fill(&items, "still", 5000);
    let stop = AtomicBool::new(false);
    let freed = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        for _ in 0..2 {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    freed.fetch_add(db.free_unused_memory().into(), Ordering::Relaxed);
                }
            });
        }
        let mut round = 0;
        while round < 15 || freed.load(Ordering::Relaxed) < 10 {
            assert!(round < 1000, "{freed:?}");
            // A restore makes a new one.
            let items = db.collection("items").expect("items");
            fill(&items, "gone", 6000);
            empty(&items, "gone", 6000);
            let mut snapshot = Vec::new();
            db.snapshot_to(&mut snapshot).expect("snapshot");
            let copy = Database::new(config(3, &clock()));
            copy.restore(&snapshot[..], &[]).expect("restore");
            let copied = copy.collection("items").expect("items");
            assert_eq!(copied.len(), 5000, "round {round}");
            assert_eq!(copied.get("still4999"), items.get("still4999"));
            if round % 3 == 0 {
                db.drop_collection("items").expect("drop");
                db.restore(&snapshot[..], &[]).expect("restore");
                assert_eq!(db.collection("items").expect("items").len(), 5000);
            }
            std::thread::sleep(Duration::from_millis(5));
            round += 1;
        }
    });
    let lsn = db.latest_lsn();
    let items = db.collection("items").expect("items");
    fill(&items, "gone", 6000);
    empty(&items, "gone", 6000);
    let written = db.latest_lsn();
    assert!(written >= lsn + 12_000);
    while db.free_unused_memory() {}
    assert_eq!(db.latest_lsn(), written);
}

/// The collection, then the database, goes while its shards are copied.
#[test]
fn a_collection_and_a_database_go_during_a_rebuild() {
    for close in [false, true] {
        for wait in [0, 200, 1000, 3000] {
            let db = Database::new(config(1, &clock()));
            let items = db
                .create_collection("items", Schema::new().numeric("n"))
                .expect("collection");
            fill(&items, "k", 16_000);
            empty(&items, "k", 8_000);
            std::thread::scope(|scope| {
                let freeing = scope.spawn(|| db.free_unused_memory());
                std::thread::sleep(Duration::from_micros(wait));
                if close {
                    db.close();
                } else {
                    db.drop_collection("items").expect("drop");
                    let new = db
                        .create_collection("items", Schema::new().numeric("n"))
                        .expect("again");
                    assert!(new.is_empty());
                }
                freeing.join().expect("no panic");
            });
            assert_eq!(items.len(), 8_000);
            items.insert("later", &[("n", b"1")]).expect("insert");
            assert_eq!(
                items
                    .query(&Query::new().count_only())
                    .expect("query")
                    .total,
                8_001
            );
            assert!(!db.free_unused_memory());
        }
    }
}

/// No collection, empty ones, one shard, all records deleted, and keys and values of odd sizes.
#[test]
fn empty_and_emptied_shards_and_odd_records() {
    let db = Database::new(config(1, &clock()));
    assert!(!db.has_unused_memory() && !db.free_unused_memory());
    let items = db
        .create_collection("items", Schema::new().text("t").numeric("n"))
        .expect("collection");
    assert!(!db.has_unused_memory() && !db.free_unused_memory());
    fill(&items, "k", 5000);
    empty(&items, "k", 5000);
    assert!(db.free_unused_memory() && !db.free_unused_memory() && !db.has_unused_memory());
    assert!(items.is_empty());

    let huge = "\u{1f98a}".repeat(300_000);
    let odd = ["", "\u{0}", " ", "k\u{e9}y", huge.as_str()];
    fill(&items, "k", 5000);
    for key in odd {
        let fields = [
            ("t", huge.as_bytes()),
            ("n", b"-0.0"),
            ("\u{1f98a}", &[0xff, 0x00][..]),
            ("", b""),
        ];
        items.insert(key, &fields).expect("insert");
    }
    empty(&items, "k", 5000);
    let before: Vec<_> = odd.iter().map(|key| items.get(key)).collect();
    assert!(before.iter().all(Option::is_some));
    assert!(db.free_unused_memory());
    let after: Vec<_> = odd.iter().map(|key| items.get(key)).collect();
    assert!(before == after, "a record changed");
}

/// A session reads and writes the shard that is copied, and frees memory itself.
#[test]
fn write_sessions_and_rebuilds_do_not_wait_for_each_other_for_ever() {
    let db = Database::new(config(2, &clock()));
    let items = db
        .create_collection("items", Schema::new().numeric("n"))
        .expect("collection");
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                db.free_unused_memory();
            }
        });
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                db.snapshot_to(std::io::sink()).expect("snapshot");
                std::thread::sleep(Duration::from_millis(3));
            }
        });
        for round in 0..40 {
            fill(&items, "gone", 3000);
            empty(&items, "gone", 3000);
            write_session(|| {
                for i in 0..200 {
                    let key = format!("n{i}");
                    let stored = items.get(&key).map(|fields| fields[0].1.clone());
                    let wanted = (round > 0).then(|| (round - 1).to_string().into_bytes());
                    assert_eq!(stored, wanted, "{key}");
                    let value = round.to_string();
                    items
                        .insert(&key, &[("n", value.as_bytes())])
                        .expect("insert");
                }
                db.free_unused_memory();
            });
        }
    });
    assert_eq!(items.len(), 200);
}

/// Fails unless `db`, which has room to free, frees a shard within 20 s while `writers` threads call
/// `load` with their number and the round, without a pause.
fn ends_during(db: &Database, writers: usize, load: impl Fn(usize, usize) + Sync) {
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        for writer in 0..writers {
            let (load, stop) = (&load, &stop);
            scope.spawn(move || {
                for round in (0..).take_while(|_| !stop.load(Ordering::Relaxed)) {
                    load(writer, round);
                }
            });
        }
        let (done, end) = std::sync::mpsc::channel();
        scope.spawn(move || {
            let started = Instant::now();
            let freed = db.free_unused_memory();
            let _ = done.send((freed, started.elapsed()));
        });
        let ended = end.recv_timeout(Duration::from_secs(20));
        // The rebuild ends with the writes, and so does the test.
        stop.store(true, Ordering::Relaxed);
        assert!(
            matches!(ended, Ok((true, _))),
            "no end after 20 s: {ended:?}"
        );
    });
}

/// The records of one batch, and how many different ones each writer has.
const BATCH: usize = 1000;
const RANGE: usize = 60_000;

/// Clients that write batches without a pause do not keep a rebuild from its end.
#[test]
fn a_rebuild_ends_while_batches_are_loaded() {
    let db = Database::new(config(2, &clock()));
    let items = db
        .create_collection("items", Schema::new().numeric("n").text("name"))
        .expect("collection");
    for writer in 0..2 {
        fill(&items, &format!("w{writer}-"), RANGE);
    }
    fill(&items, "gone", RANGE);
    empty(&items, "gone", RANGE);
    ends_during(&db, 2, |writer, round| {
        let records = (0..BATCH).map(|i| {
            let i = (round * BATCH + i) % RANGE;
            let fields = [
                ("n", (round + i).to_string()),
                ("name", format!("v{round}-{i}")),
            ];
            (format!("w{writer}-{i}"), fields, None)
        });
        items.insert_batch(records, BatchOptions::default());
    });
}

/// The same for the call that a server runs for `HashSetMany`.
#[test]
fn a_rebuild_ends_while_many_hashes_are_set() {
    let engine = Rations::new(config(2, &clock()));
    let set = |name: &str, from: usize, count: usize, round: usize| {
        let records: Vec<_> = (from..from + count)
            .map(|i| (format!("{name}{}", i % RANGE), format!("{round}-{i}")))
            .collect();
        let fields: Vec<_> = records
            .iter()
            .map(|(key, value)| {
                (
                    key.as_str(),
                    [("n", value.as_bytes()), ("name", key.as_bytes())],
                )
            })
            .collect();
        let entries: Vec<_> = fields.iter().map(|(key, f)| (*key, &f[..])).collect();
        let report = engine.hash_set_many(&entries).expect("set");
        assert!(report.rejected.is_empty());
    };
    for writer in 0..4 {
        set(&format!("w{writer}-"), 0, RANGE, 0);
    }
    let gone = ["gone", "gone too"];
    gone.iter().for_each(|name| set(name, 0, RANGE, 0));
    for i in 0..RANGE {
        for name in gone {
            assert!(engine.delete(&format!("{name}{i}")));
        }
    }
    assert!(engine.db().has_unused_memory());
    ends_during(engine.db(), 4, |writer, round| {
        set(&format!("w{writer}-"), round * BATCH, BATCH, round);
    });
}
