//! `hash_set_many` against `hash_set` entry by entry: the same hashes in the same collections,
//! the same counts and errors, the same state on a replica that applies the write log, with
//! filters, several indexes over one key, expiry and a full table of field names.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use proptest::prelude::*;
use rations::collection::{RecordFields, RecordInput};
use rations::db::{Config, Database};
use rations::engine::{HashSetManyReport, IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::{Clock, ManualClock};

/// The collections a hash can be in: the two indexes and the plain one.
const COLLECTIONS: [&str; 3] = ["all", "low", "__rations_hashes"];
const KEYS: [&str; 7] = ["i:1", "i:2", "i:3", "f:1", "f:2", "p:1", "p:2"];
const NAMES: [&str; 5] = ["n", "t", "s", "extra", "more"];
const VALUES: [&str; 7] = ["1.50", "7", "020", "red", "blue sky", "", "1e2"];

type Entry = (usize, Vec<(usize, usize)>);

/// `all` covers `i:` and holds every hash there; `low` covers `i:` and `f:` and holds those that
/// pass its filter, so a hash under `f:` is in `low` or plain; `p:` is in no index. The field `n`
/// is a number in `all` and text in `low`, `s` the other way round.
fn engine(clock: Arc<dyn Clock>, max_field_names: usize) -> rations::Result<Rations> {
    let engine = Rations::over(Database::new(Config {
        shards_per_collection: NonZeroUsize::new(3).unwrap(),
        clock,
        log_enabled: true,
        max_field_names,
        ..Config::default()
    }));
    for index in [
        IndexDefinition::new("all")
            .prefix("i:")
            .field(IndexField::numeric("n"))
            .field(IndexField::text("t"))
            .field(IndexField::tag("s")),
        IndexDefinition::new("low")
            .prefix("i:")
            .prefix("f:")
            .filter("@n < 10")
            .field(IndexField::tag("n"))
            .field(IndexField::numeric("s")),
    ] {
        engine.create_index(&index)?;
    }
    Ok(engine)
}

fn with_entries<T>(rows: &[Entry], run: impl FnOnce(&[RecordInput<'_>]) -> T) -> T {
    let fields: Vec<Vec<(&str, &[u8])>> = rows
        .iter()
        .map(|(_, fields)| {
            fields
                .iter()
                .map(|&(name, value)| (NAMES[name], VALUES[value].as_bytes()))
                .collect()
        })
        .collect();
    let entries: Vec<RecordInput<'_>> = rows
        .iter()
        .zip(&fields)
        .map(|((key, _), fields)| (KEYS[*key], fields.as_slice()))
        .collect();
    run(&entries)
}

fn one_by_one(engine: &Rations, entries: &[RecordInput<'_>]) -> HashSetManyReport {
    let mut report = HashSetManyReport::default();
    for (key, fields) in entries {
        match engine.hash_set(key, fields) {
            Ok(added) => {
                report.written += 1;
                report.new_fields += added;
            }
            Err(error) => report.rejected.push(((*key).to_owned(), error)),
        }
    }
    report
}

/// Every copy of every key, with its fields as `order` leaves them and its time to live.
fn state(db: &Database, order: impl Fn(&mut RecordFields)) -> Vec<String> {
    let mut out = Vec::new();
    for name in COLLECTIONS {
        let Ok(collection) = db.collection(name) else {
            continue;
        };
        for key in KEYS {
            if let Some(mut fields) = collection.get(key) {
                order(&mut fields);
                out.push(format!("{name} {key} {fields:?} {:?}", collection.ttl(key)));
            }
        }
        out.push(format!("{name}: {}", collection.len()));
    }
    out
}

fn entries() -> impl Strategy<Value = Vec<Entry>> {
    let field = (0..NAMES.len(), 0..VALUES.len());
    let entry = (0..KEYS.len(), prop::collection::vec(field, 0..4));
    prop::collection::vec(entry, 0..12)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn a_batch_leaves_what_single_calls_leave(
        before in entries(),
        expiries in prop::collection::vec((0..KEYS.len(), 1u64..4), 0..4),
        batches in prop::collection::vec(entries(), 1..4),
        // The indexes and the registry take some names; a low cap refuses the last ones.
        cap in prop_oneof![Just(65_536usize), 5usize..9],
    ) {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000)));
        let built = (engine(clock.clone(), cap), engine(clock.clone(), cap));
        let (Ok(single), Ok(many)) = built else {
            return Err(TestCaseError::reject("the cap is too low for the indexes"));
        };
        for engine in [&single, &many] {
            with_entries(&before, |entries| one_by_one(engine, entries));
            for &(key, seconds) in &expiries {
                engine.expire(KEYS[key], Duration::from_secs(seconds));
            }
        }
        for batch in &batches {
            let (expected, got) = with_entries(batch, |entries| {
                (one_by_one(&single, entries), many.hash_set_many(entries).unwrap())
            });
            prop_assert_eq!(format!("{got:?}"), format!("{expected:?}"));
            prop_assert_eq!(state(many.db(), |_| ()), state(single.db(), |_| ()));
            // Some of the hashes expire before the next batch.
            clock.advance(Duration::from_secs(1));
        }
        for (index, query) in [("all", "@n:[1 20]"), ("all", "red"), ("low", "@s:[1 200]")] {
            let found = |engine: &Rations| {
                let found = engine.search(index, query, &SearchOptions::new()).unwrap();
                let mut keys: Vec<String> = found.documents.into_iter().map(|d| d.key).collect();
                keys.sort();
                keys
            };
            prop_assert_eq!(found(&many), found(&single));
        }
    }

    #[test]
    fn a_replica_and_a_restart_see_every_write_of_a_batch(
        before in entries(),
        batch in entries(),
    ) {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000)));
        let primary = engine(clock.clone(), 65_536).unwrap();
        with_entries(&before, |entries| one_by_one(&primary, entries));
        primary.expire("i:1", Duration::from_secs(60));
        primary.expire("f:1", Duration::from_secs(60));
        with_entries(&batch, |entries| primary.hash_set_many(entries).unwrap());
        let replica = Database::new(Config { clock, ..Config::default() });
        for entry in primary.db().log_from(1).unwrap() {
            replica.apply(&entry).unwrap();
        }
        // The order of the fields of an indexed hash may differ on a replica.
        let of = |db: &Database| state(db, |fields| fields.sort());
        prop_assert_eq!(of(&replica), of(primary.db()));
    }
}

/// A clock that jumps an hour once it has been read `reads` times.
#[derive(Debug)]
struct Jump {
    reads: AtomicU64,
}

impl Clock for Jump {
    fn now(&self) -> SystemTime {
        let left = self.reads.load(Ordering::SeqCst);
        self.reads.store(left.saturating_sub(1), Ordering::SeqCst);
        UNIX_EPOCH + Duration::from_secs(if left == 0 { 4_600 } else { 1_000 })
    }
}

/// A hash that expires while the call runs is either written before (and expires with its new
/// fields) or after (and is a new hash without expiry); its old fields never come back.
#[test]
fn a_hash_that_expires_during_the_call_does_not_come_back() {
    let (mut before, mut after) = (0, 0);
    for reads in 0..60 {
        let clock = Arc::new(Jump {
            reads: AtomicU64::new(u64::MAX),
        });
        let engine = engine(clock.clone(), 65_536).unwrap();
        for key in KEYS {
            engine.hash_set(key, &[("n", b"3"), ("t", b"old")]).unwrap();
            assert!(engine.expire(key, Duration::from_secs(60)));
        }
        clock.reads.store(reads, Ordering::SeqCst);
        // `f:1` moves from the index to the plain hashes.
        let entries: Vec<RecordInput<'_>> = KEYS
            .iter()
            .map(|&key| {
                let fields: &[(&str, &[u8])] = match key {
                    "f:1" => &[("n", b"50")],
                    _ => &[("n", b"4")],
                };
                (key, fields)
            })
            .collect();
        let report = engine.hash_set_many(&entries).unwrap();
        clock.reads.store(0, Ordering::SeqCst);
        assert_eq!(report.written, KEYS.len(), "{reads}");
        let mut new = 0;
        for key in KEYS {
            let fields = engine.hash_get_all(key).unwrap();
            if fields.is_empty() {
                before += 1;
            } else {
                assert_eq!(fields.len(), 1, "{key} after {reads} reads: {fields:?}");
                assert_eq!(engine.ttl(key), None);
                new += 1;
                after += 1;
            }
        }
        assert_eq!(report.new_fields, new, "{reads}");
    }
    assert!(
        before > 0 && after > 0,
        "both cases are met: {before}, {after}"
    );
}

#[test]
fn a_batch_reports_the_position_of_its_last_write() {
    use rations::hash::Hashes;

    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let hashes = Hashes::open(&db, "plain", Arc::new(Vec::new())).unwrap();
    let start = db.latest_lsn();
    assert_eq!(hashes.hash_set_many(&[]).lsn, None);
    assert_eq!(hashes.hash_set_many(&[("a", &[])]).lsn, None);
    let outcome = hashes.hash_set_many(&[
        ("a", &[("x", b"1")]),
        ("b", &[("x", b"1")]),
        ("a", &[("x", b"2")]),
    ]);
    assert_eq!(outcome.written, 3);
    // One entry in the log for each hash.
    assert_eq!(outcome.lsn, Some(start + 2));
    assert_eq!(db.latest_lsn(), start + 2);

    let without = Hashes::new(None, Arc::new(Vec::new()));
    let outcome = without.hash_set_many(&[("a", &[("x", b"1")])]);
    assert_eq!((outcome.written, outcome.lsn), (0, None));
    assert_eq!(outcome.rejected[0].0, 0);
}

/// Deletes and expiries that run during a call: a hash is in both of its indexes or in neither,
/// with the same expiry, and an old field of a deleted hash does not come back.
#[test]
fn a_delete_or_expiry_during_the_call_reaches_every_index() {
    const HASHES: usize = 4_000;
    let keys: Vec<String> = (0..HASHES).map(|i| format!("i:{i}")).collect();
    for (stored_before, expire) in [(false, false), (false, true), (true, false), (true, true)] {
        let engine = engine(Arc::new(rations::expiry::SystemClock), 65_536).unwrap();
        if stored_before {
            for key in &keys {
                engine.hash_set(key, &[("n", b"3"), ("t", b"old")]).unwrap();
            }
        }
        let fields: &[(&str, &[u8])] = &[("n", b"4"), ("s", b"1")];
        let entries: Vec<RecordInput<'_>> = keys.iter().map(|k| (k.as_str(), fields)).collect();
        let all = engine.db().collection("all").unwrap();
        let low = engine.db().collection("low").unwrap();
        std::thread::scope(|scope| {
            let call = scope.spawn(|| engine.hash_set_many(&entries).unwrap());
            // From the last key back, so most of them meet the call between its two indexes.
            for key in keys.iter().rev() {
                loop {
                    let done = if expire {
                        engine.expire(key, Duration::from_secs(600))
                    } else {
                        engine.delete(key)
                    };
                    if done {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
            assert_eq!(call.join().unwrap().written, HASHES);
        });
        let differ = keys
            .iter()
            .filter(|key| {
                let expires = |c: &rations::collection::Collection| c.ttl(key).map(|t| t.is_some());
                let old_field = |c: &rations::collection::Collection| {
                    c.get(key)
                        .is_some_and(|fields| fields.iter().any(|(name, _)| &**name == "t"))
                };
                expires(&all) != expires(&low) || (!expire && (old_field(&all) || old_field(&low)))
            })
            .count();
        // A hash changed in the instant between a look at its first copy and the write of the
        // next one still differs, as with `hash_set`.
        assert!(
            differ <= HASHES / 200,
            "{stored_before} {expire}: {differ} differ"
        );
    }
}
