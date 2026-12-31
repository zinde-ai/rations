//! The write log (T024): entries and LSNs, deterministic apply on a second database,
//! the encoded form, failed and no-op writes, the buffer bound, and concurrent writers.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use proptest::prelude::*;
use rations::bulk::BatchOptions;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::log::{LogEntry, LogOp};
use rations::query::filter::Filter;
use rations::query::{Order, Query};
use rations::schema::Schema;
use rations::{Error, Result};

fn config(shards: usize, clock: &Arc<ManualClock>, log: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        clock: clock.clone(),
        log_enabled: log,
        ..Config::default()
    }
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ))
}

fn schema() -> Schema {
    Schema::new().text("t").numeric("n")
}

fn logged(shards: usize) -> Database {
    Database::new(config(shards, &clock(), true))
}

fn pairs<'a>(fields: &'a [(&'a str, &'a str)]) -> Vec<(&'a str, &'a [u8])> {
    fields.iter().map(|&(n, v)| (n, v.as_bytes())).collect()
}

fn all(db: &Database) -> Vec<LogEntry> {
    db.log_from(1).expect("buffered")
}

#[test]
fn bounded_log_slices_join_without_gaps() {
    let db = logged(1);
    let items = db.create_collection("items", schema()).unwrap();
    for i in 0..20 {
        items
            .insert(&format!("key{i}"), &[("t", b"value")])
            .unwrap();
    }
    let expected = all(&db);
    let exact = expected[0].encode().len() + expected[1].encode().len();
    assert_eq!(db.log_range(0, exact).unwrap(), expected[..2]);
    for budget in [0, exact - 1, exact, 200] {
        let mut joined = Vec::new();
        let mut next = 0;
        loop {
            let slice = db.log_range(next, budget).unwrap();
            let Some(last) = slice.last() else {
                break;
            };
            next = last.lsn + 1;
            let size: usize = slice.iter().map(|e| e.encode().len()).sum();
            assert!(size <= budget || slice.len() == 1);
            joined.extend(slice);
        }
        assert_eq!(joined, expected);
    }
}

// ---- the property: apply in LSN order reproduces the database ----

const KEYS: [&str; 5] = ["k0", "k1", "k2", "k3", "k4"];
const COLLECTIONS: [&str; 2] = ["a", "b"];

type Fields = Vec<(&'static str, &'static str)>;

#[derive(Clone, Debug)]
enum Op {
    Create(usize),
    Drop(usize),
    Insert(usize, usize, Fields),
    InsertTtl(usize, usize, Fields, u64),
    Set(usize, usize, Fields),
    RemoveFields(usize, usize, Vec<&'static str>),
    Delete(usize, usize),
    Expire(usize, usize, u64),
    Persist(usize, usize),
    InsertMany(usize, Vec<(usize, Fields)>),
    InsertBatch(usize, Vec<(usize, Fields, Option<u64>)>),
    DeleteMany(usize, Vec<usize>),
    Advance(u64),
}

fn field() -> impl Strategy<Value = (&'static str, &'static str)> {
    prop_oneof![
        prop::sample::select(vec!["red", "blue", "", "x y"]).prop_map(|v| ("t", v)),
        prop::sample::select(vec!["1", "10.50", "2e1", "-0", ".5", "abc", "1e999", " 3"])
            .prop_map(|v| ("n", v)),
        prop::sample::select(vec!["p", "q"]).prop_map(|v| ("u", v)),
        prop::sample::select(vec!["p", "q"]).prop_map(|v| ("v", v)),
    ]
}

fn fields() -> impl Strategy<Value = Fields> {
    prop::collection::vec(field(), 0..4)
}

fn op() -> impl Strategy<Value = Op> {
    let c = 0..COLLECTIONS.len();
    let k = 0..KEYS.len();
    let secs = 0u64..6;
    prop_oneof![
        2 => c.clone().prop_map(Op::Create),
        1 => c.clone().prop_map(Op::Drop),
        6 => (c.clone(), k.clone(), fields()).prop_map(|(c, k, f)| Op::Insert(c, k, f)),
        3 => (c.clone(), k.clone(), fields(), secs.clone())
            .prop_map(|(c, k, f, s)| Op::InsertTtl(c, k, f, s)),
        4 => (c.clone(), k.clone(), fields()).prop_map(|(c, k, f)| Op::Set(c, k, f)),
        2 => (c.clone(), k.clone(), prop::collection::vec(prop::sample::select(vec!["t", "n", "u", "v", "zz"]), 0..3))
            .prop_map(|(c, k, n)| Op::RemoveFields(c, k, n)),
        3 => (c.clone(), k.clone()).prop_map(|(c, k)| Op::Delete(c, k)),
        2 => (c.clone(), k.clone(), secs.clone()).prop_map(|(c, k, s)| Op::Expire(c, k, s)),
        2 => (c.clone(), k.clone()).prop_map(|(c, k)| Op::Persist(c, k)),
        2 => (c.clone(), prop::collection::vec((k.clone(), fields()), 0..4))
            .prop_map(|(c, r)| Op::InsertMany(c, r)),
        2 => (c.clone(), prop::collection::vec((k.clone(), fields(), prop::option::of(secs.clone())), 0..4))
            .prop_map(|(c, r)| Op::InsertBatch(c, r)),
        1 => (c, prop::collection::vec(k, 0..4)).prop_map(|(c, k)| Op::DeleteMany(c, k)),
        2 => (0u64..4).prop_map(Op::Advance),
    ]
}

/// Runs `op` on `db`. Errors are expected (unknown collection, bad numbers) and ignored.
fn run(db: &Database, clock: &ManualClock, op: &Op) {
    let get = |c: usize| db.collection(COLLECTIONS[c]);
    let secs = Duration::from_secs;
    match op {
        Op::Create(c) => drop(db.create_collection(COLLECTIONS[*c], schema())),
        Op::Drop(c) => drop(db.drop_collection(COLLECTIONS[*c])),
        Op::Insert(c, k, f) => {
            if let Ok(coll) = get(*c) {
                drop(coll.insert(KEYS[*k], &pairs(f)));
            }
        }
        Op::InsertTtl(c, k, f, s) => {
            if let Ok(coll) = get(*c) {
                drop(coll.insert_with_ttl(KEYS[*k], &pairs(f), secs(*s)));
            }
        }
        Op::Set(c, k, f) => {
            if let Ok(coll) = get(*c) {
                drop(coll.set_fields(KEYS[*k], &pairs(f)));
            }
        }
        Op::RemoveFields(c, k, names) => {
            if let Ok(coll) = get(*c) {
                coll.remove_fields(KEYS[*k], names);
            }
        }
        Op::Delete(c, k) => {
            if let Ok(coll) = get(*c) {
                coll.delete(KEYS[*k]);
            }
        }
        Op::Expire(c, k, s) => {
            if let Ok(coll) = get(*c) {
                coll.expire(KEYS[*k], secs(*s));
            }
        }
        Op::Persist(c, k) => {
            if let Ok(coll) = get(*c) {
                coll.persist(KEYS[*k]);
            }
        }
        Op::InsertMany(c, records) => {
            if let Ok(coll) = get(*c) {
                let owned: Vec<_> = records.iter().map(|(k, f)| (KEYS[*k], pairs(f))).collect();
                let borrowed: Vec<_> = owned.iter().map(|(k, f)| (*k, f.as_slice())).collect();
                coll.insert_many(&borrowed);
            }
        }
        Op::InsertBatch(c, records) => {
            if let Ok(coll) = get(*c) {
                let input = records
                    .iter()
                    .map(|(k, f, ttl)| (KEYS[*k], f.clone(), ttl.map(secs)));
                coll.insert_batch(input, BatchOptions::default());
            }
        }
        Op::DeleteMany(c, keys) => {
            if let Ok(coll) = get(*c) {
                let keys: Vec<&str> = keys.iter().map(|&k| KEYS[k]).collect();
                coll.delete_many(&keys);
            }
        }
        Op::Advance(s) => clock.advance(secs(*s)),
    }
}

/// What a database holds, in a form that does not depend on how field ids were handed
/// out: fields sorted by name.
type Dump = BTreeMap<String, BTreeMap<String, (Vec<(String, Vec<u8>)>, Option<Option<Duration>>)>>;

fn dump(db: &Database) -> Dump {
    let mut out = Dump::new();
    for name in db.list_collections() {
        let coll = db.collection(&name).expect("listed");
        let mut records = BTreeMap::new();
        for key in KEYS {
            if let Some(fields) = coll.get(key) {
                let mut fields: Vec<_> = fields
                    .into_iter()
                    .map(|(n, v)| (n.to_string(), v))
                    .collect();
                fields.sort();
                records.insert(key.to_owned(), (fields, coll.ttl(key)));
            } else {
                assert_eq!(coll.ttl(key), None);
            }
        }
        assert_eq!(coll.len(), records.len(), "records outside the key set");
        out.insert(name, records);
    }
    out
}

fn query_results(db: &Database) -> Vec<String> {
    let mut out = Vec::new();
    for name in db.list_collections() {
        let coll = db.collection(&name).expect("listed");
        let queries = [
            Query::new().sort_by("n", Order::Asc).fields(["t", "n"]),
            Query::new()
                .filter(Filter::eq("t", "red"))
                .sort_by("n", Order::Desc)
                .fields(["t", "n"]),
            Query::new()
                .filter(Filter::missing("n"))
                .sort_by("n", Order::Asc)
                .keys_only(),
            Query::new().filter(Filter::exists("t")).count_only(),
        ];
        for query in &queries {
            out.push(format!("{name} {:?}", coll.query(query).expect("valid")));
        }
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn applying_the_log_reproduces_the_database(ops in prop::collection::vec(op(), 0..40)) {
        let (clock_a, clock_b) = (clock(), clock());
        let a = Database::new(config(4, &clock_a, true));
        let b = Database::new(config(4, &clock_b, false));
        let mut applied = 0;
        for op in &ops {
            run(&a, &clock_a, op);
            // Ship the new entries before time moves, as a replica streaming from the
            // primary would see them.
            for entry in a.log_from(applied + 1).expect("buffered") {
                prop_assert_eq!(entry.lsn, applied + 1);
                applied = entry.lsn;
                // Every entry survives its encoded form.
                let decoded = LogEntry::decode(&entry.encode()).expect("round trip");
                prop_assert_eq!(&decoded, &entry);
                b.apply(&decoded).expect("an entry of a primary applies");
            }
            if let Op::Advance(s) = op {
                clock_b.advance(Duration::from_secs(*s));
            }
            prop_assert_eq!(applied, a.latest_lsn());
        }
        prop_assert_eq!(dump(&a), dump(&b));
        prop_assert_eq!(query_results(&a), query_results(&b));
    }
}

// ---- entries ----

#[test]
fn the_log_is_off_by_default() -> Result<()> {
    let db = Database::new(Config::default());
    assert!(!Config::default().log_enabled);
    assert_eq!(Config::default().log_buffer_bytes, 256 << 20);
    db.create_collection("c", schema())?.insert("k", &[])?;
    assert_eq!(db.latest_lsn(), 0);
    assert!(db.log_from(1).is_none());
    Ok(())
}

#[test]
fn entries_are_logical_with_canonical_numbers_and_absolute_expiry() -> Result<()> {
    let clock = clock();
    let db = Database::new(config(2, &clock, true));
    let coll = db.create_collection("c", schema())?;
    coll.insert("a", &[("n", b"10.50"), ("t", b"007"), ("u", b"1.50")])?;
    coll.insert_with_ttl("b", &[("n", b"2e1")], Duration::from_secs(5))?;
    coll.set_fields("a", &[("n", b"-0")])?;
    assert!(coll.expire("a", Duration::from_secs(9)));
    assert!(coll.persist("a"));
    assert_eq!(coll.remove_fields("a", &["u", "zz"]), 1);
    assert!(coll.delete("a"));
    db.drop_collection("c")?;

    let now = 1_000_000_000u64; // the test clock, in milliseconds
    let text = |s: &str| s.as_bytes().to_vec();
    let c = || "c".to_owned();
    let expected = vec![
        LogOp::CreateCollection {
            name: c(),
            fields: vec![
                ("t".into(), rations::schema::FieldType::Text),
                ("n".into(), rations::schema::FieldType::Numeric),
            ],
        },
        LogOp::Put {
            collection: c(),
            key: "a".into(),
            fields: vec![
                ("n".into(), text("10.5")),
                ("t".into(), text("007")),
                ("u".into(), text("1.50")), // not indexed: stored as given
            ],
            expires_at: None,
        },
        LogOp::Put {
            collection: c(),
            key: "b".into(),
            fields: vec![("n".into(), text("20"))],
            expires_at: Some(now + 5_000),
        },
        LogOp::SetFields {
            collection: c(),
            key: "a".into(),
            fields: vec![("n".into(), text("0"))],
        },
        LogOp::Expire {
            collection: c(),
            key: "a".into(),
            expires_at: now + 9_000,
        },
        LogOp::Persist {
            collection: c(),
            key: "a".into(),
        },
        LogOp::RemoveFields {
            collection: c(),
            key: "a".into(),
            names: vec!["u".into(), "zz".into()],
        },
        LogOp::Delete {
            collection: c(),
            key: "a".into(),
        },
        LogOp::DropCollection { name: c() },
    ];
    let entries = all(&db);
    assert_eq!(
        entries.iter().map(|e| e.lsn).collect::<Vec<_>>(),
        (1..=9).collect::<Vec<_>>()
    );
    let ops: Vec<_> = entries.into_iter().map(|e| e.op).collect();
    // The schema's field order is the field-id order: the order of the builder.
    assert_eq!(ops, expected);
    Ok(())
}

#[test]
fn a_merge_that_finds_no_record_is_logged_as_a_new_one() -> Result<()> {
    let db = logged(1);
    let c = db.create_collection("c", schema())?;
    c.insert_with_ttl("k", &[("t", b"old")], Duration::ZERO)?;
    c.set_fields("k", &[("n", b"1.0")])?;
    let entries = all(&db);
    let put = LogOp::Put {
        collection: "c".into(),
        key: "k".into(),
        fields: vec![("n".into(), b"1".to_vec())],
        expires_at: None,
    };
    assert_eq!(entries.last().map(|entry| &entry.op), Some(&put));

    // So it replaces a record that is due and kept.
    let replica = Database::new(Config::default());
    replica.keep_due(true);
    for entry in &entries {
        replica.apply(entry)?;
    }
    let got = replica.collection("c")?;
    assert_eq!((got.get("k"), got.ttl("k")), (c.get("k"), Some(None)));
    Ok(())
}

#[test]
fn batches_are_split_per_record_and_failed_or_empty_writes_log_nothing() -> Result<()> {
    let db = logged(2);
    let coll = db.create_collection("c", schema())?;
    assert_eq!(db.latest_lsn(), 1);

    // Failed writes.
    assert!(coll.insert("bad", &[("n", b"abc")]).is_err());
    assert!(coll.set_fields("bad", &[("n", b"1e999")]).is_err());
    assert!(coll
        .insert_with_ttl("bad", &[("n", b"x")], Duration::from_secs(1))
        .is_err());
    assert!(db
        .create_collection("c", schema())
        .is_err_and(|e| matches!(e, Error::CollectionExists(_))));
    assert!(db.drop_collection("missing").is_err());
    // Writes that change nothing.
    assert!(!coll.delete("missing"));
    assert_eq!(coll.remove_fields("missing", &["t"]), 0);
    assert!(!coll.expire("missing", Duration::from_secs(1)));
    assert!(!coll.persist("missing"));
    coll.insert("plain", &[])?; // 2
    assert!(!coll.persist("plain")); // has no expiry
    assert_eq!(coll.remove_fields("plain", &["t"]), 0);
    assert_eq!(db.latest_lsn(), 2);

    // A batch is one entry per accepted record.
    let outcomes = coll.insert_many(&[
        ("m1", &[("t", b"x")]),
        ("m2", &[("n", b"nope")]),
        ("m3", &[("n", b"3")]),
    ]);
    assert_eq!(outcomes.iter().filter(|o| o.is_ok()).count(), 2);
    assert_eq!(db.latest_lsn(), 4);
    let report = coll.insert_batch(
        (0..50).map(|i| {
            (
                format!("b{i}"),
                [(
                    "n",
                    if i == 7 {
                        "bad".to_owned()
                    } else {
                        i.to_string()
                    },
                )],
                None,
            )
        }),
        BatchOptions::default(),
    );
    assert_eq!((report.loaded, report.rejected.len()), (49, 1));
    assert_eq!(db.latest_lsn(), 4 + 49);
    assert_eq!(
        coll.delete_many(&["m1", "m1", "nope"]),
        vec![true, false, false]
    );
    assert_eq!(db.latest_lsn(), 4 + 49 + 1);
    let puts = all(&db)
        .into_iter()
        .filter(|e| matches!(e.op, LogOp::Put { .. }))
        .count();
    assert_eq!(puts, 1 + 2 + 49);
    Ok(())
}

#[test]
fn a_dropped_collections_old_handles_log_nothing_and_a_recreated_one_logs_again() -> Result<()> {
    let db = logged(2);
    let old = db.create_collection("c", schema())?;
    old.insert("k", &[("t", b"1")])?;
    db.drop_collection("c")?;
    let after_drop = db.latest_lsn();
    old.insert("late", &[])?;
    assert!(old.delete("k"));
    assert_eq!(db.latest_lsn(), after_drop);
    let new = db.create_collection("c", schema())?;
    old.insert("late2", &[])?;
    new.insert("k", &[("t", b"2")])?;
    let replica = Database::new(Config::default());
    for entry in all(&db) {
        replica.apply(&entry)?;
    }
    let got = replica.collection("c")?;
    assert_eq!(got.len(), 1);
    assert_eq!(got.get("k"), new.get("k"));
    Ok(())
}

#[test]
fn apply_reports_errors_like_the_direct_calls() -> Result<()> {
    let db = logged(1);
    let coll = db.create_collection("c", schema())?;
    coll.insert("k", &[])?;
    let entries = all(&db);
    let replica = Database::new(Config::default());
    assert!(matches!(
        replica.apply(&entries[1]),
        Err(Error::UnknownCollection(_))
    ));
    replica.apply(&entries[0])?;
    assert!(matches!(
        replica.apply(&entries[0]),
        Err(Error::CollectionExists(_))
    ));
    replica.apply(&entries[1])?;
    Ok(())
}

// ---- the encoded form ----

#[test]
fn a_corrupted_entry_fails_with_an_error() -> Result<()> {
    let db = logged(2);
    let coll = db.create_collection("c", schema())?;
    coll.insert_with_ttl("k", &[("t", b"v"), ("n", b"1")], Duration::from_secs(3))?;
    coll.remove_fields("k", &["t"]);
    for entry in all(&db) {
        let bytes = entry.encode();
        assert_eq!(LogEntry::decode(&bytes)?, entry);
        for len in 0..bytes.len() {
            assert!(matches!(
                LogEntry::decode(&bytes[..len]),
                Err(Error::CorruptLog(_))
            ));
        }
        for at in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x40;
            assert!(matches!(
                LogEntry::decode(&damaged),
                Err(Error::CorruptLog(_))
            ));
        }
    }
    Ok(())
}

proptest! {
    #[test]
    fn arbitrary_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
        // Almost always an error; the point is that it returns.
        let _ = LogEntry::decode(&bytes);
    }
}

// ---- the buffer ----

#[test]
fn the_buffer_is_bounded_by_log_buffer_bytes() -> Result<()> {
    let probe = logged(1);
    probe
        .create_collection("c", schema())?
        .insert("k", &[("t", b"value")])?;
    // Two entries, the shorter one first, and the list that holds them.
    let two = probe.log_memory_bytes();

    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::MIN,
        log_enabled: true,
        log_buffer_bytes: two * 5,
        ..Config::default()
    });
    let coll = db.create_collection("c", schema())?;
    for i in 0..100 {
        coll.insert(&format!("k{i:02}"), &[("t", b"value")])?;
    }
    assert_eq!(db.latest_lsn(), 101);
    assert!(db.log_memory_bytes() <= db.log_buffer_bytes());
    assert!(db.log_from(1).is_none());
    assert!(db.log_from(91).is_none());
    let tail = db.log_from(95).expect("recent entries are buffered");
    assert_eq!(tail.first().map(|e| e.lsn), Some(95));
    assert_eq!(tail.last().map(|e| e.lsn), Some(101));
    assert_eq!(db.log_from(102).map(|e| e.len()), Some(0));
    Ok(())
}

#[test]
fn write_methods_return_the_assigned_lsn_only_when_an_entry_is_appended() -> Result<()> {
    let db = logged(2);
    let c = db.create_collection("c", schema())?;
    let ttl = Duration::from_secs(60);
    assert_eq!(c.insert_lsn("k", &[("n", b"1")])?, Some(2));
    assert!(c.set_fields_lsn("k", &[("n", b"invalid")]).is_err());
    assert_eq!(c.set_fields_lsn("k", &[("t", b"a")])?, Some(3));
    assert_eq!(c.remove_fields_lsn("k", &["absent"]), (0, None));
    assert_eq!(c.remove_fields_lsn("k", &["t"]), (1, Some(4)));
    assert_eq!(c.expire_lsn("absent", ttl), (false, None));
    assert_eq!(c.expire_lsn("k", ttl), (true, Some(5)));
    assert_eq!(c.persist_lsn("k"), (true, Some(6)));
    assert_eq!(c.persist_lsn("k"), (false, None));
    assert_eq!(c.insert_with_ttl_lsn("k", &[], ttl)?, Some(7));
    assert_eq!(c.delete_lsn("k"), (true, Some(8)));
    assert_eq!(c.delete_lsn("k"), (false, None));
    db.drop_collection("c")?;
    assert_eq!(c.insert_lsn("detached", &[])?, None);

    let unlogged = Database::new(Config::default());
    let c = unlogged.create_collection("c", schema())?;
    assert_eq!(c.insert_lsn("k", &[])?, None);
    assert_eq!(c.delete_lsn("k"), (true, None));
    Ok(())
}

// ---- concurrency ----

#[test]
fn interleaved_batch_and_write_can_replay_with_a_different_field_order() -> Result<()> {
    let primary = logged(2);
    let items = primary.create_collection("items", Schema::new())?;
    let first = ("first", vec![("batch_name", "a")], None);
    let records = std::iter::once(first).chain(std::iter::once_with(|| {
        // The batch has interned its first name. Log another writer's name before
        // the batch emits its records, so replay sees the two names in reverse.
        std::thread::scope(|scope| {
            scope.spawn(|| items.insert("writer", &[("writer_name", b"b")]).unwrap());
        });
        (
            "both",
            vec![("batch_name", "a"), ("writer_name", "b")],
            None,
        )
    }));
    assert_eq!(
        items.insert_batch(records, BatchOptions::default()).loaded,
        2
    );
    let replica = Database::new(Config::default());
    for entry in all(&primary) {
        replica.apply(&entry)?;
    }

    let replayed = replica.collection("items")?;
    assert_ne!(items.get("both"), replayed.get("both"));
    let projected = Query::new().fields(["writer_name", "batch_name"]);
    let expected = vec![
        (Arc::from("writer_name"), b"b".to_vec()),
        (Arc::from("batch_name"), b"a".to_vec()),
    ];
    let expected_by_name: BTreeMap<_, _> = expected.iter().cloned().collect();
    for collection in [items, replayed] {
        let query_fields = |query: &Query| {
            collection
                .query(query)
                .unwrap()
                .rows
                .into_iter()
                .find(|row| row.key.as_ref() == "both")
                .expect("batched record")
                .fields
        };
        for fields in [collection.get("both").unwrap(), query_fields(&Query::new())] {
            assert_eq!(
                fields.into_iter().collect::<BTreeMap<_, _>>(),
                expected_by_name
            );
        }
        assert_eq!(query_fields(&projected), expected);
    }
    Ok(())
}

#[test]
fn concurrent_writers_get_unique_gapless_per_key_ordered_lsns() -> Result<()> {
    const THREADS: usize = 8;
    const ROUNDS: usize = 300;
    let clock = clock();
    let a = Database::new(config(4, &clock, true));
    let coll = a.create_collection("c", schema())?;
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let coll = coll.clone();
            scope.spawn(move || {
                for round in 0..ROUNDS {
                    // Threads share keys, so entries for one key interleave.
                    let key = format!("k{}", (thread + round) % 6);
                    let n = (thread * ROUNDS + round).to_string();
                    match round % 5 {
                        0 | 1 => drop(coll.insert(&key, &[("n", n.as_bytes())])),
                        2 => drop(coll.set_fields(&key, &[("t", n.as_bytes())])),
                        3 => drop(coll.insert_many(&[(&key, &[("n", n.as_bytes())])])),
                        _ => drop(coll.delete(&key)),
                    }
                }
            });
        }
    });
    let entries = all(&a);
    let lsns: Vec<u64> = entries.iter().map(|e| e.lsn).collect();
    let n = lsns.len() as u64;
    assert_eq!(
        lsns,
        (1..=n).collect::<Vec<_>>(),
        "unique, ascending, gapless"
    );
    assert_eq!(a.latest_lsn(), n);
    assert!(n > 1);

    // Per key, the entries in LSN order are in the order the writes happened: applying
    // them gives the state the primary ended in. Shared keys make a swap show up.
    let b = Database::new(config(1, &clock, false));
    for entry in &entries {
        b.apply(entry)?;
    }
    let keys: BTreeSet<String> = (0..6).map(|i| format!("k{i}")).collect();
    let acoll = a.collection("c")?;
    let bcoll = b.collection("c")?;
    assert_eq!(acoll.len(), bcoll.len());
    for key in &keys {
        let sorted = |c: &rations::collection::Collection| {
            c.get(key).map(|mut f| {
                f.sort();
                f
            })
        };
        assert_eq!(sorted(&acoll), sorted(&bcoll), "key {key}");
    }
    Ok(())
}

#[test]
fn concurrent_creates_and_writes_replay_in_a_valid_order() -> Result<()> {
    let clock = clock();
    let a = Database::new(config(2, &clock, true));
    std::thread::scope(|scope| {
        for thread in 0..4 {
            let a = &a;
            scope.spawn(move || {
                for round in 0..100 {
                    let name = format!("c{}", round % 3);
                    if let Ok(coll) = a.create_collection(&name, schema()) {
                        drop(coll.insert("k", &[("n", b"1")]));
                    } else if thread == 0 && round % 7 == 0 {
                        drop(a.drop_collection(&name));
                    } else if let Ok(coll) = a.collection(&name) {
                        drop(coll.insert(&format!("k{thread}"), &[("t", b"v")]));
                    }
                }
            });
        }
    });
    // Every entry applies: no write is logged after the drop of its collection, or
    // before its creation.
    let b = Database::new(config(2, &clock, false));
    for entry in all(&a) {
        b.apply(&entry)?;
    }
    assert_eq!(a.list_collections(), b.list_collections());
    for name in a.list_collections() {
        assert_eq!(a.collection(&name)?.len(), b.collection(&name)?.len());
    }
    Ok(())
}
