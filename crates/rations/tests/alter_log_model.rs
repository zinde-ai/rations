//! Whoever applies a log that holds alters gets every confirmed record once, wherever the log is
//! cut and wherever a snapshot was taken.
//!
//! A master does random operations on three indexes and remembers what it had after each. Other
//! databases apply a part of its log, from the start or on top of a snapshot taken between any
//! two entries with more entries between its shards, are promoted or restarted, and are compared
//! with what the master had.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use proptest::prelude::*;
use rations::db::{Config, Database, SnapshotPart};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::expiry::{Clock, ManualClock};
use rations::log::LogEntry;
use rations::query::filter::Filter;
use rations::query::Query;
use rations::registry::{definitions, undo_unfinished_alters};

#[derive(Clone, Debug)]
enum Op {
    Set(u8, u8, u8),
    Remove(u8, u8),
    Delete(u8),
    Expire(u8, u8),
    Persist(u8),
    Advance(u8),
    Create(u8),
    Alter(u8, u8),
    /// An alter that needs more field names than the database takes: it fails half way.
    AlterTooMany(u8),
    Drop(u8, bool),
}

fn op() -> impl Strategy<Value = Op> {
    let n = any::<u8>;
    prop_oneof![
        8 => (n(), n(), n()).prop_map(|(k, f, v)| Op::Set(k, f, v)),
        2 => (n(), n()).prop_map(|(k, f)| Op::Remove(k, f)),
        2 => n().prop_map(Op::Delete),
        2 => (n(), n()).prop_map(|(k, s)| Op::Expire(k, s)),
        1 => n().prop_map(Op::Persist),
        1 => n().prop_map(Op::Advance),
        3 => n().prop_map(Op::Create),
        5 => (n(), n()).prop_map(|(i, f)| Op::Alter(i, f)),
        1 => n().prop_map(Op::AlterTooMany),
        1 => (n(), any::<bool>()).prop_map(|(i, d)| Op::Drop(i, d)),
    ]
}

const FIELDS: [&str; 4] = ["a", "b", "c", "d"];

fn key(n: u8) -> String {
    format!("{}:{}", ["x", "y"][usize::from(n % 2)], n % 14)
}

fn index(n: u8) -> String {
    format!("ix{}", n % 3)
}

fn config(clock: &Arc<ManualClock>, shards: usize) -> Config {
    Config {
        log_enabled: true,
        clock: clock.clone(),
        max_field_names: 24,
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    }
}

fn run(engine: &Rations, clock: &ManualClock, op: &Op) {
    match *op {
        Op::Set(k, f, v) => {
            let field = FIELDS[usize::from(f % 4)];
            let value = v.to_string();
            engine
                .hash_set(&key(k), &[(field, value.as_bytes())])
                .unwrap();
        }
        Op::Remove(k, f) => {
            engine
                .hash_remove(&key(k), &[FIELDS[usize::from(f % 4)]])
                .unwrap();
        }
        Op::Delete(k) => {
            engine.delete(&key(k));
        }
        Op::Expire(k, s) => {
            engine.expire(&key(k), Duration::from_secs(u64::from(s % 5) * 10 + 5));
        }
        Op::Persist(k) => {
            engine.persist(&key(k));
        }
        Op::Advance(s) => clock.advance(Duration::from_secs(u64::from(s % 12))),
        Op::Create(i) => {
            let prefix = ["x:", "y:", "x:"][usize::from(i % 3)];
            let definition = IndexDefinition::new(&index(i))
                .prefix(prefix)
                .field(IndexField::tag("a"));
            let _ = engine.create_index(&definition);
        }
        Op::Alter(i, f) => {
            let field = FIELDS[usize::from(f % 4)];
            let _ = engine.alter_index(&index(i), &[IndexField::tag(field)]);
        }
        Op::AlterTooMany(i) => {
            let many: Vec<_> = (0..30)
                .map(|n| IndexField::tag(&format!("many{n}")))
                .collect();
            let _ = engine.alter_index(&index(i), &many);
        }
        Op::Drop(i, documents) => {
            let _ = engine.drop_index(&index(i), documents);
        }
    }
}

/// Of a database that follows another one: what is due stays until it takes over.
fn following(clock: &Arc<ManualClock>, shards: usize) -> Config {
    Config {
        keep_due: true,
        ..config(clock, shards)
    }
}

/// The fields of a record, and when it expires.
type Record = (BTreeMap<String, Vec<u8>>, Option<SystemTime>);

/// The records of every collection that is not about indexes, and the indexes with their number
/// of fields.
#[derive(Clone, Debug, Default, PartialEq)]
struct State {
    records: BTreeMap<(String, String), Record>,
    indexes: BTreeMap<String, usize>,
}

fn state(db: &Database, clock: &ManualClock) -> State {
    let mut state = State::default();
    for def in definitions(db).unwrap() {
        let collection = db.collection(&def.name).unwrap_or_else(|e| {
            panic!("index {} has no collection: {e}", def.name);
        });
        assert_eq!(
            collection.schema().len(),
            def.attributes.len(),
            "fields of {}",
            def.name
        );
        state.indexes.insert(def.name.clone(), def.attributes.len());
    }
    for name in db.list_collections() {
        if name == rations::registry::INDEXES || name == rations::registry::ALIASES {
            continue;
        }
        let collection = db.collection(&name).unwrap();
        let rows = collection
            .query(&Query::new().filter(Filter::All).keys_only().limit(10_000))
            .unwrap()
            .rows;
        for row in rows {
            let key = row.key.to_string();
            let Some((ttl, fields)) = collection.ttl(&key).zip(collection.get(&key)) else {
                continue;
            };
            let fields = fields
                .into_iter()
                .map(|(n, v)| (n.to_string(), v))
                .collect();
            let at = ttl.map(|left| clock.now() + left);
            state.records.insert((name.clone(), key), (fields, at));
        }
    }
    state
}

/// Without what has expired meanwhile.
fn due(mut state: State, now: SystemTime) -> State {
    state
        .records
        .retain(|_, (_, at)| at.is_none_or(|at| at > now));
    state
}

struct Step {
    alter: bool,
    start: usize,
    end: usize,
    state: State,
}

struct Master {
    log: Vec<LogEntry>,
    steps: Vec<Step>,
    clock: Arc<ManualClock>,
}

impl Master {
    fn run(ops: &[Op]) -> Master {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let engine = Rations::over(Database::new(config(&clock, 3)));
        let mut steps = Vec::new();
        for op in ops {
            let before = state(engine.db(), &clock);
            let start = engine.db().latest_lsn() as usize;
            run(&engine, &clock, op);
            let after = state(engine.db(), &clock);
            let alter = matches!(op, Op::Alter(..) | Op::AlterTooMany(..));
            if alter {
                // On the master itself an alter keeps every record, once.
                assert_eq!(
                    due(before.clone(), clock.now()).records,
                    after.records,
                    "{op:?}"
                );
                assert_eq!(engine.db().snapshot_lsn(), engine.db().latest_lsn());
            }
            steps.push(Step {
                alter,
                start,
                end: engine.db().latest_lsn() as usize,
                state: after,
            });
        }
        let log = engine.db().log_from(1).unwrap();
        Master { log, steps, clock }
    }

    /// What a database that has the first `cut` entries and takes over must have, if the cut is
    /// between two operations or in an alter. Other calls are not one step.
    fn expected(&self, cut: usize) -> Option<State> {
        let mut before = State::default();
        for step in &self.steps {
            if cut == step.end {
                return Some(step.state.clone());
            }
            if cut > step.start && cut < step.end {
                return step.alter.then(|| before.clone());
            }
            before = step.state.clone();
        }
        (cut == 0).then(State::default)
    }

    fn check(&self, db: &Database, cut: usize, what: &str) {
        let Some(expected) = self.expected(cut) else {
            return;
        };
        let now = self.clock.now();
        assert_eq!(
            due(state(db, &self.clock), now),
            due(expected, now),
            "{what}, cut at {cut}"
        );
    }

    /// Promotes `db`, which has the first `cut` entries, and checks it, then what it gives on.
    fn take_over(&self, db: Database, cut: usize, what: &str) {
        // In the middle of a call that is not one step there is nothing to compare with.
        if self.expected(cut).is_none() {
            return;
        }
        undo_unfinished_alters(&db);
        db.keep_due(false);
        self.check(&db, cut, what);
        assert_eq!(db.snapshot_lsn(), db.latest_lsn(), "{what}: held at {cut}");
        assert!(!undo_unfinished_alters(&db), "{what}: twice at {cut}");
        // A new history: who follows gets a snapshot, and then the log from there.
        let from = db.latest_lsn() + 1;
        let mut bytes = Vec::new();
        db.snapshot_to(&mut bytes).unwrap();
        let engine = Rations::over(db);
        let _ = engine.alter_index("ix0", &[IndexField::tag("d")]);
        engine.hash_set("x:1", &[("a", b"last")]).unwrap();
        let follower = Database::new(following(&self.clock, 2));
        follower
            .restore_bytes(&bytes, &engine.db().log_from(from).unwrap())
            .unwrap();
        follower.keep_due(false);
        let now = self.clock.now();
        assert_eq!(
            due(state(&follower, &self.clock), now),
            due(state(engine.db(), &self.clock), now),
            "{what}: a follower of the one that took over at {cut}"
        );
    }

    /// Every cut of the log, applied from the start.
    fn every_cut(&self) {
        for cut in 0..=self.log.len() {
            if self.expected(cut).is_none() {
                continue;
            }
            let db = Database::new(following(&self.clock, 3));
            for entry in &self.log[..cut] {
                db.apply(entry).unwrap();
            }
            self.take_over(db, cut, "replica");
        }
    }

    /// A full sync that begins when the source has `begin` entries, with `by` more of them after
    /// each shard, and then goes on to `cut`. Also a restart from what the follower saves then.
    fn full_sync(&self, begin: usize, by: usize, more: usize) {
        let begin = begin % (self.log.len() + 1);
        let source = Database::new(following(&self.clock, 3));
        let mut rest = self.log.iter();
        for entry in rest.by_ref().take(begin) {
            source.apply(entry).unwrap();
        }
        let mut next = source.snapshot_lsn() + 1;
        let (mut bytes, mut parts, mut shards) = (Vec::new(), Vec::new(), Vec::new());
        source
            .snapshot_between_shards(&mut bytes, |bytes, lsn| {
                let mut entries = source.log_from(next).unwrap();
                entries.retain(|entry| entry.lsn <= lsn);
                next = next.max(lsn + 1);
                shards.extend_from_slice(bytes);
                parts.push(SnapshotPart::Bytes(std::mem::take(bytes)));
                parts.push(SnapshotPart::Entries(entries));
                for entry in rest.by_ref().take(by) {
                    source.apply(entry).map_err(std::io::Error::other)?;
                }
                Ok(())
            })
            .unwrap();
        shards.extend_from_slice(&bytes);
        parts.push(SnapshotPart::Bytes(bytes));
        let end = source.latest_lsn() as usize;
        let cut = end + more % (self.log.len() - end + 1);
        let what = format!("full sync from {begin} to {end} by {by}");

        let replica = Database::new(following(&self.clock, 2));
        let mut restored = replica
            .restore_with_entries(parts.into_iter().map(Ok))
            .unwrap();
        for entry in &self.log[next as usize - 1..end] {
            replica.apply_restored(&mut restored, entry).unwrap();
        }
        replica.reset_log(end as u64);
        for entry in &self.log[end..cut] {
            replica.apply(entry).unwrap();
        }
        // It restarts from a snapshot of its own, and resumes to the end.
        let mut saved = Vec::new();
        replica.snapshot_to(&mut saved).unwrap();
        let again = Database::new(following(&self.clock, 3));
        again.restore_bytes(&saved, &self.log[..cut]).unwrap();
        self.take_over(again, cut, &format!("{what}, restarted"));
        self.take_over(replica, cut, &what);
    }

    /// A pod that starts from its snapshot directory, written when it had `saved` entries, resumes
    /// the log to `cut`.
    fn restart(&self, saved: usize, more: usize) {
        static DIRS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = DIRS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("rations-alter-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let saved = saved % (self.log.len() + 1);
        let cut = saved + more % (self.log.len() - saved + 1);
        let config = || Config {
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..following(&self.clock, 3)
        };
        let pod = Database::open(config()).unwrap();
        for entry in &self.log[..saved] {
            pod.apply(entry).unwrap();
        }
        pod.snapshot().unwrap();
        drop(pod);
        let pod = Database::open(config()).unwrap();
        let from = pod.recovered().map_or(1, |r| r.base_lsn + 1) as usize;
        for entry in &self.log[from - 1..cut] {
            pod.apply_resuming(entry).unwrap();
        }
        pod.stop_resuming();
        self.take_over(
            pod,
            cut,
            &format!("restart from {saved}, resumed from {from}"),
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Ops after some that make sure there are indexes with records.
fn with_start(ops: Vec<Op>) -> Vec<Op> {
    let mut all: Vec<Op> = (0..8).map(|k| Op::Set(k, k % 3, k)).collect();
    all.extend([
        Op::Create(0),
        Op::Expire(2, 1),
        Op::Create(1),
        Op::Create(2),
    ]);
    all.extend(ops);
    all
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, max_shrink_iters: 2000, ..ProptestConfig::default() })]

    #[test]
    fn a_log_cut_anywhere_has_every_record_once(ops in prop::collection::vec(op(), 1..24)) {
        Master::run(&with_start(ops)).every_cut();
    }

    #[test]
    fn a_full_sync_from_anywhere_has_every_record_once(
        ops in prop::collection::vec(op(), 1..30),
        syncs in prop::collection::vec((any::<usize>(), 0..9_usize, any::<usize>()), 1..24),
    ) {
        let master = Master::run(&with_start(ops));
        for (begin, by, more) in syncs {
            master.full_sync(begin, by, more);
        }
    }

    #[test]
    fn a_restart_from_a_local_snapshot_has_every_record_once(
        ops in prop::collection::vec(op(), 1..30),
        restarts in prop::collection::vec((any::<usize>(), any::<usize>()), 1..8),
    ) {
        let master = Master::run(&with_start(ops));
        for (saved, more) in restarts {
            master.restart(saved, more);
        }
    }
}

#[test]
fn a_failed_alter_is_in_the_log_and_leaves_nothing_aside() {
    let ops = with_start(vec![
        Op::AlterTooMany(0),
        Op::Alter(0, 1),
        Op::AlterTooMany(1),
    ]);
    let master = Master::run(&ops);
    let dropped = master
        .log
        .iter()
        .any(|e| matches!(e.op, rations::log::LogOp::DropCollection { .. }));
    assert!(dropped);
    let failed = &master.steps[ops.len() - 1];
    assert!(failed.end > failed.start + 2, "it did not fail half way");
    master.every_cut();
}
