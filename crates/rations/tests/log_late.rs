//! Readers of the write log that are late: whatever the engine did (hashes in several indexes,
//! counters, batches, suggestions, moved and removed expiries), a database that applies the log at
//! any later time, by a clock of its own, on nothing or on an old snapshot, ends as its source if it
//! removes only what is due by the clock of its source.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use proptest::prelude::*;
use rations::collection::RecordInput;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::expiry::{Clock, ManualClock};
use rations::log::{LogEntry, LogOp};
use rations::schema::Schema;
use rations::Error;

const KEYS: [&str; 4] = ["i:1", "i:2", "f:1", "p:1"];

fn start() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_000_000)
}

fn millis(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn config(clock: Arc<dyn Clock>) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(3).unwrap(),
        clock,
        log_enabled: true,
        expiry_tick: millis(1),
        ..Config::default()
    }
}

fn database(clock: Arc<dyn Clock>) -> Database {
    Database::new(config(clock))
}

/// A database that is to read the log of another one.
fn reader(clock: Arc<dyn Clock>) -> Database {
    Database::new(Config {
        keep_due: true,
        ..config(clock)
    })
}

/// `i:` is in both indexes (in `low` only while `n` is below 10), `f:` in `low` or plain, `p:` in
/// none.
fn low() -> IndexDefinition {
    IndexDefinition::new("low")
        .prefix("i:")
        .prefix("f:")
        .filter("@n < 10")
        .field(IndexField::tag("n"))
}

fn engine(clock: Arc<dyn Clock>) -> Rations {
    let engine = Rations::over(database(clock));
    let all = IndexDefinition::new("all")
        .prefix("i:")
        .field(IndexField::numeric("n"))
        .field(IndexField::text("t"));
    engine.create_index(&all).unwrap();
    engine.create_index(&low()).unwrap();
    engine
}

type Record = (Vec<(String, Vec<u8>)>, Option<Duration>);

/// Every record of every collection with its fields by name and the time it has left.
fn state(db: &Database) -> BTreeMap<(String, String), Record> {
    let mut state = BTreeMap::new();
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        let mut found = 0;
        for shard in 0..collection.shard_count() {
            for key in collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap()
                .0
            {
                let mut fields: Vec<_> = collection
                    .get(&key)
                    .unwrap()
                    .into_iter()
                    .map(|(field, value)| (field.to_string(), value))
                    .collect();
                fields.sort();
                let left = collection.ttl(&key).unwrap();
                state.insert((name.clone(), key), (fields, left));
                found += 1;
            }
        }
        assert_eq!(collection.len(), found, "{name}");
    }
    state
}

#[derive(Clone, Debug)]
enum Op {
    Set(usize, usize, u8),
    SetMany(Vec<(usize, usize, u8)>),
    Remove(usize, usize),
    Count(usize, i64),
    Delete(usize),
    Expire(usize, u64),
    Persist(usize),
    Suggest(u8, bool),
    DropLow,
    CreateLow,
    Advance(u64),
}

const NAMES: [&str; 3] = ["n", "t", "other"];

fn op() -> impl Strategy<Value = Op> {
    let k = || 0..KEYS.len();
    let f = || 0..NAMES.len();
    prop_oneof![
        4 => (k(), f(), 0u8..20).prop_map(|(k, f, v)| Op::Set(k, f, v)),
        2 => prop::collection::vec((k(), f(), 0u8..20), 1..5).prop_map(Op::SetMany),
        3 => (k(), f()).prop_map(|(k, f)| Op::Remove(k, f)),
        3 => (k(), -9i64..10).prop_map(|(k, by)| Op::Count(k, by)),
        1 => k().prop_map(Op::Delete),
        6 => (k(), 0u64..60).prop_map(|(k, t)| Op::Expire(k, t)),
        3 => k().prop_map(Op::Persist),
        1 => (0u8..3, any::<bool>()).prop_map(|(t, incr)| Op::Suggest(t, incr)),
        1 => Just(Op::DropLow),
        1 => Just(Op::CreateLow),
        5 => (1u64..30).prop_map(Op::Advance),
    ]
}

/// Does `op`; one that does not fit what is there is refused and changes nothing.
fn run(engine: &Rations, clock: &ManualClock, op: &Op) {
    match op {
        Op::Set(k, f, v) => {
            let value = v.to_string();
            let _ = engine.hash_set(KEYS[*k], &[(NAMES[*f], value.as_bytes())]);
        }
        Op::SetMany(rows) => {
            let values: Vec<String> = rows.iter().map(|(_, _, v)| v.to_string()).collect();
            let fields: Vec<[(&str, &[u8]); 1]> = rows
                .iter()
                .zip(&values)
                .map(|((_, f, _), value)| [(NAMES[*f], value.as_bytes())])
                .collect();
            let entries: Vec<RecordInput<'_>> = rows
                .iter()
                .zip(&fields)
                .map(|((k, _, _), fields)| (KEYS[*k], fields.as_slice()))
                .collect();
            engine.hash_set_many(&entries).unwrap();
        }
        Op::Remove(k, f) => {
            let _ = engine.hash_remove(KEYS[*k], &[NAMES[*f]]);
        }
        Op::Count(k, by) => {
            let _ = engine.hash_increment(KEYS[*k], "n", *by);
        }
        Op::Delete(k) => {
            engine.delete(KEYS[*k]);
        }
        Op::Expire(k, t) => {
            engine.expire(KEYS[*k], millis(*t));
        }
        Op::Persist(k) => {
            engine.persist(KEYS[*k]);
        }
        Op::Suggest(t, incr) => {
            let text = format!("text {t}");
            engine.suggest_add("dict", &text, 1.0, *incr, None).unwrap();
        }
        Op::DropLow => {
            let _ = engine.drop_index("low", false);
        }
        Op::CreateLow => {
            let _ = engine.create_index(&low());
        }
        Op::Advance(t) => clock.advance(millis(*t)),
    }
}

/// Reads the log up to `upto` as a replica does: its own log gets the numbers of the source's.
fn follow(reader: &Database, entries: &[LogEntry], applied: &mut u64, upto: u64) {
    for entry in entries {
        if entry.lsn > *applied && entry.lsn <= upto {
            assert_eq!(entry.lsn, *applied + 1);
            reader.align_log(*applied);
            reader.apply(entry).unwrap();
            *applied = entry.lsn;
        }
    }
}

/// Reads all there is in the log of `source`, and then goes by its clock.
fn catch_up(reader: &Database, source: &Database, applied: &mut u64) {
    let (lsn, time) = source.log_time();
    let entries = source.log_from(*applied + 1).unwrap();
    follow(reader, &entries, applied, u64::MAX);
    assert!(*applied >= lsn);
    reader.keep_due_after(time);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    /// One reader starts with nothing and one with a snapshot; both read now and then, by clocks
    /// that are ahead of the source's or behind it. Then the first is made master, and a third
    /// that is even later goes on with what it finds in the log of the first.
    #[test]
    fn late_readers_end_as_the_source(
        ops in prop::collection::vec((op(), any::<bool>(), any::<bool>()), 1..50),
        after in prop::collection::vec(op(), 0..10),
        snapshot_at in 0usize..50,
        third_until in 0u64..100,
        ahead in 0u64..40,
        behind in 0u64..40,
    ) {
        let clocks = [40, 40 + ahead, 40 - behind].map(|at| {
            Arc::new(ManualClock::new(start() + millis(at)))
        });
        let [clock, fast, slow] = &clocks;
        let source = engine(clock.clone());
        let first = reader(fast.clone());
        let mut first_at = 0;
        let mut from_snapshot = None;
        for (n, (op, read_first, read_second)) in ops.iter().enumerate() {
            if n == snapshot_at {
                let mut bytes = Vec::new();
                source.db().snapshot_to(&mut bytes).unwrap();
                let at = source.db().latest_lsn();
                let reader = reader(slow.clone());
                reader.restore(&bytes[..], &[]).unwrap();
                from_snapshot = Some((reader, at));
            }
            run(&source, clock, op);
            if let Op::Advance(t) = op {
                fast.advance(millis(*t));
                slow.advance(millis(*t));
            }
            if *read_first {
                catch_up(&first, source.db(), &mut first_at);
            }
            if let (true, Some((reader, at))) = (*read_second, &mut from_snapshot) {
                catch_up(reader, source.db(), at);
            }
        }
        // What is left is read when the clocks agree again.
        clock.advance(millis(ahead));
        slow.advance(millis(ahead + behind));
        let entries = source.db().log_from(1).unwrap();
        catch_up(&first, source.db(), &mut first_at);
        let want = state(source.db());
        prop_assert_eq!(&state(&first), &want);
        if let Some((reader, at)) = &mut from_snapshot {
            catch_up(reader, source.db(), at);
            prop_assert_eq!(&state(reader), &want);
        }

        let third = reader(clock.clone());
        let mut third_at = 0;
        follow(&third, &entries, &mut third_at, third_until);
        first.align_log(first_at);
        first.keep_due(false);
        let first = Rations::over(first);
        for op in &after {
            run(&first, fast, op);
            if let Op::Advance(t) = op {
                clock.advance(millis(*t));
            }
        }
        // Without all it needs in that log it would get a full sync.
        if first.db().log_from(third_at + 1).is_some() {
            catch_up(&third, first.db(), &mut third_at);
            prop_assert_eq!(state(&third), state(first.db()));
        }
    }
}

/// Fields that go away between two renewals do not come back with the record, and one without any
/// field is still a record.
#[test]
fn a_renewed_record_comes_back_without_its_removed_fields() {
    let clock = Arc::new(ManualClock::new(start()));
    let source = database(clock.clone());
    let items = source.create_collection("items", Schema::new()).unwrap();
    for key in ["some", "none", "again"] {
        items.insert(key, &[("a", b"1"), ("b", b"2")]).unwrap();
        assert!(items.expire(key, millis(10)));
    }
    assert_eq!(items.remove_fields("some", &["a"]), 1);
    assert_eq!(items.remove_fields("none", &["a", "b"]), 2);
    assert!(items.expire("some", millis(1000)));
    assert_eq!(items.remove_fields("some", &["b"]), 1);
    assert!(items.persist("none"));
    assert!(items.delete("again"));
    items.set_fields("again", &[("c", b"3")]).unwrap();
    assert!(items.expire("again", millis(20)));
    items.set_fields("again", &[("d", b"4")]).unwrap();
    assert!(items.expire("again", millis(1000)));
    clock.advance(millis(100));

    let late = reader(clock);
    catch_up(&late, &source, &mut 0);
    assert_eq!(state(&late), state(&source));
    assert_eq!(state(&late).len(), 3);
}

/// A record with text of any kind and a large value that was extended is there whole; one with the
/// name of a field that only the source knows, too.
#[test]
fn a_large_and_a_strange_record_are_there_whole() {
    let clock = Arc::new(ManualClock::new(start()));
    let source = database(clock.clone());
    let schema = || Schema::new().numeric("n").text("\u{1F600}");
    let items = source.create_collection("items", schema()).unwrap();
    let large = vec![0xffu8; 1 << 20];
    let names: Vec<String> = (0..500).map(|i| format!("f\u{e9}{i}")).collect();
    let mut fields: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), &b"\0"[..])).collect();
    fields.push(("n", b"-0.10"));
    fields.push(("\u{1F600}", &large));
    for key in ["", "k\u{1F600}\0"] {
        items.insert_with_ttl(key, &fields, millis(5)).unwrap();
        assert!(items.expire(key, millis(1000)));
    }
    // The largest expiry there is, and one that has passed.
    items.insert_with_ttl("far", &[], millis(5)).unwrap();
    assert!(items.expire("far", Duration::MAX));
    items.insert_with_ttl("past", &[], millis(5)).unwrap();
    assert!(items.expire_at("past", UNIX_EPOCH));
    clock.advance(millis(10));
    let late = reader(clock);
    for entry in source.log_from(1).unwrap() {
        late.apply(&LogEntry::decode(&entry.encode()).unwrap())
            .unwrap();
    }
    late.keep_due(false);
    assert_eq!(state(&late).len(), 3);
    assert!(state(&late) == state(&source));
}

/// Threads renew, end and change the same few records while the clock runs: the log has the
/// changes of each record in the order they were made, and a snapshot taken meanwhile goes
/// on with them.
#[test]
fn concurrent_renewals_of_one_key_are_logged_in_order() {
    let clock = Arc::new(ManualClock::new(start()));
    let source = engine(clock.clone());
    let done = AtomicBool::new(false);
    let mut snapshots = Vec::new();
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4u64)
            .map(|id| {
                let source = &source;
                scope.spawn(move || {
                    for i in 0..1500u64 {
                        let key = KEYS[(i % 2) as usize];
                        match (i / 2 + id) % 6 {
                            0 | 1 => drop(source.expire(key, millis(1 + i % 7))),
                            2 => drop(source.persist(key)),
                            3 => drop(source.hash_increment(key, "n", 1)),
                            4 => {
                                let value = format!("{id} {i}");
                                source.hash_set(key, &[("t", value.as_bytes())]).unwrap();
                            }
                            _ => drop(source.hash_remove(key, &["n"])),
                        }
                    }
                })
            })
            .collect();
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                clock.advance(millis(1));
                std::thread::sleep(Duration::from_micros(50));
            }
        });
        while !writers.iter().all(|writer| writer.is_finished()) {
            let mut bytes = Vec::new();
            source.db().snapshot_to(&mut bytes).unwrap();
            snapshots.push(bytes);
            std::thread::sleep(millis(5));
        }
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
    let entries = source.db().log_from(1).unwrap();
    let moved = |e: &&LogEntry| matches!(e.op, LogOp::Expire { .. } | LogOp::Persist { .. });
    assert!(entries.iter().filter(moved).count() > 100);
    assert!(!snapshots.is_empty());
    for bytes in &snapshots {
        let restored = database(clock.clone());
        restored.restore(&bytes[..], &entries).unwrap();
        assert_eq!(state(&restored), state(source.db()));
    }
    let late = reader(clock);
    catch_up(&late, source.db(), &mut 0);
    assert_eq!(state(&late), state(source.db()));
}

/// The real clock, an hour ahead.
#[derive(Debug)]
struct Ahead;

impl Clock for Ahead {
    fn now(&self) -> SystemTime {
        SystemTime::now() + Duration::from_secs(3600)
    }
}

/// Records are extended just before they are due while a reader whose clock is far ahead follows
/// the clock of the source: it never removes one whose extension is about to be logged.
#[test]
fn a_clock_told_while_writes_run_is_never_too_late() {
    let source = database(Arc::new(rations::expiry::SystemClock));
    let items = source.create_collection("items", Schema::new()).unwrap();
    let copy = reader(Arc::new(Ahead));
    let mut applied = 0;
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|id| {
                let items = &items;
                scope.spawn(move || {
                    for i in 0..4000 {
                        let key = format!("{id} {i}");
                        items.insert_with_ttl(&key, &[], millis(1)).unwrap();
                        while items.exists(&key) {
                            // Lost or won by a hair: the log says which.
                            if items
                                .ttl(&key)
                                .flatten()
                                .is_none_or(|left| left <= millis(1))
                            {
                                items.persist(&key);
                                break;
                            }
                        }
                    }
                })
            })
            .collect();
        let copy = &copy;
        let (source, done, applied) = (&source, &done, &mut applied);
        scope.spawn(move || {
            while !done.load(Ordering::Acquire) {
                catch_up(copy, source, applied);
            }
        });
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Release);
    });
    catch_up(&copy, &source, &mut applied);
    assert!(!items.is_empty());
    // Not printed: there are thousands.
    assert!(state(&copy) == state(&source));
}

fn applied(db: &Database, lsn: u64, op: LogOp) {
    db.apply_resuming(&LogEntry { lsn, op }).unwrap();
}

/// A database that is opened from a snapshot keeps what is due if it is told to, until it is told
/// the time or to go by its own clock; then no change makes a part of a record of what is gone.
#[test]
fn a_snapshot_that_is_opened_late_can_keep_what_is_due() {
    let dir = std::env::temp_dir().join(format!("rations-late-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let clock = Arc::new(ManualClock::new(start()));
    let open = |keep_due| {
        Database::open(Config {
            keep_due,
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..config(clock.clone())
        })
        .unwrap()
    };
    let db = open(false);
    let items = db.create_collection("items", Schema::new()).unwrap();
    for key in ["a", "b", "c", "d"] {
        items
            .insert_with_ttl(key, &[("n", b"1")], millis(10))
            .unwrap();
    }
    let lsn = db.latest_lsn();
    db.close();
    drop(db);
    clock.advance(millis(20));

    let (collection, key) = (|| "items".to_owned(), |key: &str| key.to_owned());
    let persist = |k| LogOp::Persist {
        collection: collection(),
        key: key(k),
    };
    let set = |k| LogOp::SetFields {
        collection: collection(),
        key: key(k),
        fields: vec![("m".to_owned(), b"2".to_vec())],
    };
    let db = open(true);
    let items = db.collection("items").unwrap();
    assert_eq!(items.len(), 0);
    applied(&db, lsn + 1, persist("a"));
    applied(&db, lsn + 2, set("a"));
    assert_eq!(items.get("a").unwrap().len(), 2);
    let at = |ms: u64| 1_000_000_000 + ms;
    db.keep_due_after(at(9));
    std::thread::sleep(millis(30));
    applied(&db, lsn + 3, persist("b"));
    assert!(items.exists("b"));
    db.keep_due_after(at(10));
    applied(&db, lsn + 4, persist("c"));
    assert!(!items.exists("c"));
    drop(db);

    // The final snapshot has only what was left; here "d" is gone too.
    let db = open(true);
    let items = db.collection("items").unwrap();
    assert_eq!(items.len(), 2);
    assert!(!items.exists("d"));
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Without a clock to go by, a change of what was due when it was loaded is left out, as if it had
/// not been kept; one that was extended before that is an ordinary record.
#[test]
fn what_is_kept_no_longer_leaves_no_part_of_a_record() {
    let clock = Arc::new(ManualClock::new(start()));
    let source = database(clock.clone());
    let items = source.create_collection("items", Schema::new()).unwrap();
    for key in ["extended", "due"] {
        items
            .insert_with_ttl(key, &[("n", b"1")], millis(10))
            .unwrap();
    }
    let mut bytes = Vec::new();
    source.snapshot_to(&mut bytes).unwrap();
    let from = source.latest_lsn() + 1;
    assert!(items.persist("extended"));
    for key in ["extended", "due"] {
        items.set_fields(key, &[("m", b"2")]).unwrap();
    }
    let entries = source.log_from(from).unwrap();
    clock.advance(millis(10));

    let copy = reader(clock.clone());
    let mut restored = copy.restore_by_shard(&bytes[..]).unwrap();
    copy.apply_restored(&mut restored, &entries[0]).unwrap();
    copy.keep_due(false);
    for entry in &entries[1..] {
        copy.apply_restored(&mut restored, entry).unwrap();
    }
    assert_eq!(state(&copy), state(&source));
    assert_eq!(state(&copy).len(), 1);

    // `restore` has all the entries, so it needs no switch.
    let whole = database(clock);
    whole.restore(&bytes[..], &entries).unwrap();
    assert_eq!(state(&whole), state(&source));
}

/// The clock of the source steps back (as time synchronisation does) after it was told, before the
/// next removal of what is due: the source must not extend what its reader has removed by that time.
#[test]
fn a_clock_that_steps_back_after_it_was_told_loses_nothing() {
    let clock = Arc::new(ManualClock::new(start()));
    let source = Database::new(Config {
        // The next removal is far away.
        expiry_tick: Duration::from_secs(3600),
        ..config(clock.clone())
    });
    let items = source.create_collection("items", Schema::new()).unwrap();
    for key in ["persisted", "changed"] {
        items
            .insert_with_ttl(key, &[("n", b"1")], millis(10))
            .unwrap();
    }
    let copy = reader(clock.clone());
    let mut applied = 0;
    clock.advance(millis(10));
    catch_up(&copy, &source, &mut applied);
    // Time for the reader to remove what is due.
    std::thread::sleep(millis(50));

    clock.set(start() + millis(5));
    // Told means gone, on the source too: the reader has removed it by now.
    assert!(!items.persist("persisted"));
    items.set_fields("changed", &[("m", b"2")]).unwrap();
    catch_up(&copy, &source, &mut applied);
    assert_eq!(state(&copy), state(&source));
}

/// The clock of the source jumps ahead, which removes records there, and comes back.
#[test]
fn a_clock_that_jumps_ahead_and_back_leaves_the_same_records() {
    let clock = Arc::new(ManualClock::new(start()));
    let source = database(clock.clone());
    let items = source.create_collection("items", Schema::new()).unwrap();
    for key in ["renewed", "again", "long"] {
        items.insert(key, &[("n", b"1")]).unwrap();
        assert!(items.expire(key, millis(10)));
    }
    assert!(items.expire("long", Duration::from_secs(7200)));
    // The clock of the reader stays right.
    let copy = reader(Arc::new(ManualClock::new(start())));
    let mut applied = 0;
    catch_up(&copy, &source, &mut applied);
    clock.advance(Duration::from_secs(3600));
    items.set_fields("again", &[("m", b"2")]).unwrap();
    assert!(!items.persist("renewed"));
    catch_up(&copy, &source, &mut applied);
    clock.set(start() + millis(1));
    items.set_fields("renewed", &[("m", b"3")]).unwrap();
    assert!(items.expire("again", millis(5)));
    catch_up(&copy, &source, &mut applied);
    for key in ["renewed", "again", "long"] {
        assert_eq!(
            copy.collection("items").unwrap().get(key),
            items.get(key),
            "{key}"
        );
    }
    assert!(copy.collection("items").unwrap().ttl("again").flatten() <= Some(millis(6)));
}

/// At a failover the clock of the new master is a little behind that of the old one. It still has a
/// record that was due by the old clock, and extends it. The other replica has removed it: it refuses
/// the change, without a part of the record, and has it after a full sync.
#[test]
fn a_next_master_whose_clock_is_behind_extends_for_every_replica() {
    let clock = Arc::new(ManualClock::new(start()));
    let behind = Arc::new(ManualClock::new(start()));
    let old = database(clock.clone());
    let items = old.create_collection("items", Schema::new()).unwrap();
    items
        .insert_with_ttl("k", &[("n", b"1")], millis(10))
        .unwrap();
    let (next, other) = (reader(behind.clone()), reader(clock.clone()));
    let (mut next_at, mut other_at) = (0, 0);
    clock.advance(millis(12));
    behind.advance(millis(8));
    catch_up(&next, &old, &mut next_at);
    catch_up(&other, &old, &mut other_at);
    std::thread::sleep(millis(50));

    next.align_log(next_at);
    next.keep_due(false);
    let of_next = next.collection("items").unwrap();
    assert!(of_next.persist("k"));
    of_next.set_fields("k", &[("m", b"2")]).unwrap();
    assert_eq!(of_next.remove_fields("k", &["n"]), 1);
    assert!(of_next.expire("k", Duration::from_secs(60)));
    // As at the begin of a session with another master.
    other.keep_due_after(0);
    let changes = next.log_from(other_at + 1).unwrap();
    assert_eq!(changes.len(), 4);
    let refusing = other.refuse_missing();
    for change in &changes {
        let refused = other.apply(change);
        assert!(matches!(refused, Err(Error::MissingRecord(key)) if key == "k"));
        assert!(state(&other).is_empty());
    }
    let from = next.latest_lsn() + 1;
    let mut snapshot = Vec::new();
    next.snapshot_to(&mut snapshot).unwrap();
    other.drop_collection("items").unwrap();
    other.restore(&snapshot[..], &[]).unwrap();
    other.keep_due_after(0);
    // Changes of a record that is there are taken, and so is a new one.
    assert!(of_next.persist("k"));
    of_next.set_fields("new", &[("m", b"3")]).unwrap();
    for change in next.log_from(from).unwrap() {
        other.apply(&change).unwrap();
    }
    drop(refusing);
    assert_eq!(state(&other).len(), 2);
    let fields = |db: &Database| state(db).into_values().map(|r| r.0).collect::<Vec<_>>();
    assert_eq!(fields(&other), fields(&next));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    /// `restore` with its entries, whether due records were kept before or not, and
    /// `restore_by_shard` with `apply_restored` while they are kept, all give what the source has.
    #[test]
    fn every_way_to_restore_late_gives_the_source(
        ops in prop::collection::vec(op(), 1..50),
        snapshot_at in 0usize..50,
        entries_from in 0u64..100,
    ) {
        let clock = Arc::new(ManualClock::new(start()));
        let source = engine(clock.clone());
        let mut snapshot = None;
        for (n, op) in ops.iter().enumerate() {
            if n == snapshot_at.min(ops.len() - 1) {
                let from = source.db().latest_lsn() + 1;
                let mut bytes = Vec::new();
                source.db().snapshot_to(&mut bytes).unwrap();
                snapshot = Some((bytes, from));
            }
            run(&source, &clock, op);
        }
        let (bytes, from) = snapshot.unwrap();
        // Entries that the snapshot holds already are skipped.
        let entries = source.db().log_from(entries_from.clamp(1, from)).unwrap();
        let want = state(source.db());
        for kept in [false, true] {
            let whole = database(clock.clone());
            whole.keep_due(kept);
            whole.restore(&bytes[..], &entries).unwrap();
            prop_assert_eq!(&state(&whole), &want, "restore, kept: {}", kept);
            whole.keep_due(false);
            prop_assert_eq!(&state(&whole), &want);
        }
        let parts = reader(clock.clone());
        let mut restored = parts.restore_by_shard(&bytes[..]).unwrap();
        for entry in &entries {
            parts.apply_restored(&mut restored, entry).unwrap();
        }
        prop_assert_eq!(&state(&parts), &want);
        parts.keep_due(false);
        prop_assert_eq!(&state(&parts), &want);
    }
}
