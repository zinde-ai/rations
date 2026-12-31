//! Records left out by a rule on the key: a collection with a rule answers like one that never
//! had those records, while they are stored, while they are removed and while others are written.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use proptest::prelude::*;
use rations::bulk::BatchOptions;
use rations::collection::{Collection, KeyPosition};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::expiry::ManualClock;
use rations::hash::Hashes;
use rations::log::{LogEntry, LogOp};
use rations::query::filter::{Filter, Pattern};
use rations::query::group::{GroupKey, Reducer};
use rations::query::{Order, Query, ScoreSpec};
use rations::schema::{Schema, TagOptions};
use rations::suggest::{candidates, DICTS, SUGGESTIONS};
use rations::{Error, Number};

/// The collection of the hashes that no index holds.
const PLAIN: &str = "__rations_hashes";
const KEYS: usize = 24;
const WORDS: [&str; 6] = [
    "fox",
    "foxes",
    "dog",
    "red fox fox",
    "a lazy dog",
    "running",
];
const TAGS: [&str; 5] = ["red", "Red,blue", "blue", "green, red", "Green"];

fn config(shards: usize, clock: &Arc<ManualClock>) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("shards"),
        clock: Arc::clone(clock) as _,
        ..Config::default()
    }
}

fn schema() -> Schema {
    let words = |stem| TagOptions {
        words: true,
        stem,
        ..TagOptions::default()
    };
    let folded = TagOptions {
        fold_sort: true,
        ..TagOptions::default()
    };
    Schema::new()
        .text("name")
        .numeric("n")
        .tag("tags", folded)
        .tag("body", words(true))
        .tag("title", words(false))
}

fn items(shards: usize, clock: &Arc<ManualClock>) -> Collection {
    Database::new(config(shards, clock))
        .create_collection("items", schema())
        .expect("collection")
}

fn key(i: usize) -> String {
    format!("k{i:02}")
}

/// A write to one key, in a form that can be applied to several collections.
#[derive(Clone, Debug)]
enum Op {
    Insert(usize, Vec<(&'static str, String)>),
    Merge(usize, Vec<(&'static str, String)>),
    InsertTtl(usize, Vec<(&'static str, String)>, u64),
    RemoveField(usize, &'static str),
    Delete(usize),
    Expire(usize, u64),
    Persist(usize),
    /// A bulk load of several keys.
    Batch(Vec<(usize, Vec<(&'static str, String)>)>),
    Advance(u64),
}

/// Applies `op` to `target`, without the keys that `skip` names.
fn apply(target: &Collection, op: &Op, skip: &dyn Fn(&str) -> bool) {
    let bytes = |fields: &[(&'static str, String)]| -> Vec<(&'static str, Vec<u8>)> {
        fields
            .iter()
            .map(|(name, value)| (*name, value.clone().into_bytes()))
            .collect()
    };
    let write = |i: usize, run: &dyn Fn(&str)| {
        if !skip(&key(i)) {
            run(&key(i));
        }
    };
    match op {
        Op::Insert(i, fields) => write(*i, &|key| {
            let fields = bytes(fields);
            let fields: Vec<_> = fields.iter().map(|(n, v)| (*n, v.as_slice())).collect();
            target.insert(key, &fields).expect("insert");
        }),
        Op::Merge(i, fields) => write(*i, &|key| {
            let fields = bytes(fields);
            let fields: Vec<_> = fields.iter().map(|(n, v)| (*n, v.as_slice())).collect();
            target.set_fields(key, &fields).expect("set_fields");
        }),
        Op::InsertTtl(i, fields, secs) => write(*i, &|key| {
            let fields = bytes(fields);
            let fields: Vec<_> = fields.iter().map(|(n, v)| (*n, v.as_slice())).collect();
            target
                .insert_with_ttl(key, &fields, Duration::from_secs(*secs))
                .expect("insert_with_ttl");
        }),
        Op::RemoveField(i, name) => write(*i, &|key| {
            target.remove_fields(key, &[name]);
        }),
        Op::Delete(i) => write(*i, &|key| {
            target.delete(key);
        }),
        Op::Expire(i, secs) => write(*i, &|key| {
            target.expire(key, Duration::from_secs(*secs));
        }),
        Op::Persist(i) => write(*i, &|key| {
            target.persist(key);
        }),
        Op::Batch(records) => {
            let records: Vec<_> = records
                .iter()
                .map(|(i, fields)| (key(*i), bytes(fields), None))
                .filter(|(key, _, _)| !skip(key))
                .collect();
            let report = target.insert_batch(records, BatchOptions::default());
            assert!(report.rejected.is_empty());
        }
        Op::Advance(_) => {}
    }
}

fn fields() -> impl Strategy<Value = Vec<(&'static str, String)>> {
    let maybe = proptest::option::of::<BoxedStrategy<usize>>;
    (
        maybe((0..4usize).boxed()),
        maybe((0..6usize).boxed()),
        maybe((0..TAGS.len()).boxed()),
        maybe((0..WORDS.len()).boxed()),
        maybe((0..WORDS.len()).boxed()),
        maybe((0..3usize).boxed()),
    )
        .prop_map(|(name, n, tags, body, title, plain)| {
            let mut fields = Vec::new();
            fields.extend(name.map(|v| ("name", format!("name{v}"))));
            fields.extend(n.map(|v| ("n", v.to_string())));
            fields.extend(tags.map(|v| ("tags", TAGS[v].to_owned())));
            fields.extend(body.map(|v| ("body", WORDS[v].to_owned())));
            fields.extend(title.map(|v| ("title", WORDS[v].to_owned())));
            fields.extend(plain.map(|v| ("plain", v.to_string())));
            fields
        })
}

fn op() -> impl Strategy<Value = Op> {
    let names = prop::sample::select(vec!["name", "n", "tags", "body", "title", "plain"]);
    prop_oneof![
        6 => (0..KEYS, fields()).prop_map(|(i, f)| Op::Insert(i, f)),
        3 => (0..KEYS, fields()).prop_map(|(i, f)| Op::Merge(i, f)),
        2 => (0..KEYS, fields(), 1..20u64).prop_map(|(i, f, t)| Op::InsertTtl(i, f, t)),
        2 => (0..KEYS, names).prop_map(|(i, n)| Op::RemoveField(i, n)),
        2 => (0..KEYS).prop_map(Op::Delete),
        2 => (0..KEYS, 1..20u64).prop_map(|(i, t)| Op::Expire(i, t)),
        1 => (0..KEYS).prop_map(Op::Persist),
        1 => prop::collection::vec((0..KEYS, fields()), 1..12).prop_map(Op::Batch),
        1 => (1..6u64).prop_map(Op::Advance),
    ]
}

fn filters() -> Vec<Filter> {
    let number = |n: f64| Number::new(n).expect("finite");
    vec![
        Filter::All,
        Filter::eq("name", "name1"),
        Filter::one_of("tags", ["red", "green"]),
        Filter::range(
            "n",
            std::ops::Bound::Included(number(1.0)),
            std::ops::Bound::Excluded(number(4.0)),
        ),
        Filter::exists("body"),
        Filter::missing("tags"),
        Filter::eq("tags", "red").negated(),
        Filter::Keys((0..KEYS).step_by(2).map(key).collect()),
        Filter::Pattern("body".into(), Pattern::Prefix(b"fo".to_vec())),
        Filter::or([Filter::eq("body", "fox"), Filter::eq("title", "dog")]),
        Filter::and([Filter::exists("n"), Filter::eq("body", "dog")]),
    ]
}

/// The queries run over each filter, each with one possible answer.
fn queries(filter: &Filter) -> Vec<Query> {
    let query = || Query::new().filter(filter.clone());
    let spec = || ScoreSpec::new([("body", 1.0), ("title", 2.0)]);
    vec![
        query().count_only(),
        query().sort_by_key(),
        query().sort_by_key().offset(2).limit(3).keys_only(),
        query()
            .sort_by("n", Order::Desc)
            .sort_by("name", Order::Asc),
        query().sort_by("tags", Order::Asc).limit(4),
        query().scored(spec().explain()),
        query().scored(spec()).offset(1).limit(3),
        query().scored(spec()).sort_by("n", Order::Asc).limit(5),
        query()
            .group_by(["name"])
            .reduce([Reducer::count()])
            .sort_groups_by(GroupKey::Field("name".into()), Order::Asc),
        query()
            .group_by(["tags", "name"])
            .reduce([
                Reducer::count(),
                Reducer::sum("n"),
                Reducer::avg("n"),
                Reducer::min("n"),
                Reducer::max("n"),
                Reducer::count_distinct("name"),
            ])
            .sort_groups_by(GroupKey::Field("tags".into()), Order::Asc)
            .sort_groups_by(GroupKey::Field("name".into()), Order::Asc),
        query()
            .group_by(Vec::<String>::new())
            .reduce([Reducer::count(), Reducer::sum("n")]),
    ]
}

/// Fails unless every read of `got` answers like the same read of `want`.
fn assert_same(got: &Collection, want: &Collection, when: &str) {
    assert_eq!(got.len(), want.len(), "len {when}");
    assert_eq!(got.is_empty(), want.is_empty(), "is_empty {when}");
    let sorted = |fields: Option<Vec<(Arc<str>, Vec<u8>)>>| {
        fields.map(|mut fields| {
            fields.sort();
            fields
        })
    };
    let names: Vec<String> = (0..KEYS).map(key).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let scored = [("body", 1.0), ("title", 2.0)];
    for (key, many) in refs.iter().zip(got.get_many(&refs)) {
        let stored = sorted(want.get(key));
        assert_eq!(sorted(got.get(key)), stored, "get {key} {when}");
        assert_eq!(sorted(many), stored, "get_many {key} {when}");
        assert_eq!(got.exists(key), want.exists(key), "exists {key} {when}");
        assert_eq!(got.ttl(key), want.ttl(key), "ttl {key} {when}");
        let terms = |c: &Collection| format!("{:?}", c.doc_terms(key, &scored));
        assert_eq!(terms(got), terms(want), "doc_terms {key} {when}");
    }
    let scan = |c: &Collection| {
        let mut keys = Vec::new();
        for shard in 0..c.shard_count() {
            let mut from = Some(Default::default());
            while let Some(at) = from {
                let (page, next) = c.scan_keys(shard, at, 3).expect("page");
                keys.extend(page);
                from = next;
            }
        }
        keys.sort();
        keys
    };
    assert_eq!(scan(got), scan(want), "scan_keys {when}");
    for field in ["tags", "body"] {
        assert_eq!(
            got.tag_tokens(field).expect("tokens"),
            want.tag_tokens(field).expect("tokens"),
            "tag_tokens {field} {when}"
        );
    }
    let tokens = [&b"fox"[..], b"+fox", b"dog", b"running"].map(<[u8]>::to_vec);
    assert_eq!(
        got.score_stats(&scored, &tokens),
        want.score_stats(&scored, &tokens),
        "score_stats {when}"
    );
    for filter in filters() {
        for query in queries(&filter) {
            let run = |c: &Collection, query: &Query| {
                let mut result = c.query(query).expect("query");
                // The order of a record's fields is unspecified.
                for row in &mut result.rows {
                    row.fields.sort();
                }
                ((result.total, result.rows, result.groups), result.position)
            };
            let (page, position) = run(got, &query);
            let (wanted, wanted_position) = run(want, &query);
            assert_eq!(page, wanted, "{query:?} {when}");
            assert_eq!(position.is_some(), wanted_position.is_some(), "{query:?}");
            // Positions are compared by the page that follows them: the statistics in one may
            // also name words that no visible record holds, with a count of 0.
            if let (Some(position), Some(wanted_position)) = (position, wanted_position) {
                let next = |at| query.clone().offset(0).limit(2).after(at);
                assert_eq!(
                    run(got, &next(position)).0,
                    run(want, &next(wanted_position)).0,
                    "{query:?} continued {when}"
                );
            }
        }
        // Without an order the rows are the same set.
        let rows = |c: &Collection, query: Query| {
            let result = c.query(&query.keys_only()).expect("query");
            let mut keys: Vec<_> = result.rows.into_iter().map(|row| row.key).collect();
            keys.sort();
            (result.total, keys)
        };
        let all = || Query::new().filter(filter.clone());
        assert_eq!(rows(got, all()), rows(want, all()), "{filter:?} {when}");
        assert_eq!(
            rows(got, all().limit(KEYS)),
            rows(want, all().limit(KEYS)),
            "{filter:?} with a limit {when}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// One collection gets every write and a rule at a random moment; a second one never gets
    /// the records of the rule, a third gets all and no rule.
    #[test]
    fn reads_answer_as_if_the_records_were_never_there(
        ops in prop::collection::vec(op(), 1..70),
        rule_at in 0..70usize,
        leaving in prop::collection::hash_set(0..KEYS, 0..KEYS),
        shards in 1..4usize,
        budget in 1..6usize,
    ) {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
        let (ruled, without, full) = (items(shards, &clock), items(2, &clock), items(2, &clock));
        let leaving: std::collections::HashSet<String> = leaving.into_iter().map(key).collect();
        let rule = {
            let leaving = leaving.clone();
            move |key: &str| leaving.contains(key)
        };
        let nothing = |_: &str| false;
        let rule_at = rule_at.min(ops.len() - 1);
        for (at, op) in ops.iter().enumerate() {
            if at == rule_at {
                assert_same(&ruled, &full, "before the rule");
                ruled.set_leaving(rule.clone());
            }
            if let Op::Advance(secs) = op {
                clock.advance(Duration::from_secs(*secs));
            }
            apply(&ruled, op, &nothing);
            apply(&without, op, &rule);
            apply(&full, op, &nothing);
        }
        assert_same(&ruled, &without, "after the writes");
        assert_same(&ruled.with_leaving(), &full, "seeing the leaving records");

        // Forgetting the rule brings them back; setting it again leaves them out again.
        ruled.clear_leaving();
        assert_same(&ruled, &full, "without the rule");
        ruled.set_leaving(rule.clone());

        loop {
            let removed = ruled.remove_leaving(budget);
            prop_assert!(removed <= budget);
            assert_same(&ruled, &without, "while they are removed");
            if removed < budget {
                break;
            }
        }
        prop_assert_eq!(ruled.remove_leaving(budget), 0);
        assert_same(&ruled.with_leaving(), &without, "once they are removed");
        ruled.clear_leaving();
        assert_same(&ruled, &without, "removed and without the rule");
    }
}

/// While threads write and delete leaving records, rewrite a visible one and remove leaving
/// ones, every read answers like a collection that gets the visible writes only.
#[test]
fn reads_stay_exact_during_removal() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
    let (ruled, without) = (items(3, &clock), items(2, &clock));
    let leaving = |key: &str| key.starts_with("old") || key.ends_with(['1', '4', '7']);
    let nothing = |_: &str| false;
    let record = |i: usize| {
        vec![
            ("name", format!("name{}", i % 4)),
            ("n", (i % 6).to_string()),
            ("tags", TAGS[i % TAGS.len()].to_owned()),
            ("body", WORDS[i % WORDS.len()].to_owned()),
            ("title", WORDS[(i / 2) % WORDS.len()].to_owned()),
        ]
    };
    for i in 0..KEYS {
        for (target, skip) in [
            (&ruled, &nothing as &dyn Fn(&str) -> bool),
            (&without, &leaving),
        ] {
            apply(target, &Op::Insert(i, record(i)), skip);
        }
    }
    ruled.set_leaving(leaving);

    let stop = AtomicBool::new(false);
    let removed = AtomicU64::new(0);
    // Ends the threads also when a comparison panics, so the failure is reported.
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        for thread in 0..2usize {
            let (ruled, stop) = (&ruled, &stop);
            scope.spawn(move || {
                for i in (0..).take_while(|_| !stop.load(Ordering::Relaxed)) {
                    let fields = record(i + thread);
                    let fields: Vec<_> = fields.iter().map(|(n, v)| (*n, v.as_bytes())).collect();
                    let key = format!("old{thread}:{}", i % 200);
                    ruled.insert(&key, &fields).expect("insert");
                    if i % 3 == 0 {
                        ruled.delete(&format!("old{thread}:{}", i % 77));
                    }
                }
            });
        }
        scope.spawn(|| {
            // The same record again: no read may see it gone or twice.
            while !stop.load(Ordering::Relaxed) {
                apply(&ruled, &Op::Insert(0, record(0)), &nothing);
            }
        });
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let done = ruled.remove_leaving(5);
                removed.fetch_add(done as u64, Ordering::Relaxed);
            }
        });
        let mut round = 0;
        while round < 25 || removed.load(Ordering::Relaxed) < 100 {
            let i = 1 + round % (KEYS - 1);
            let op = match round % 4 {
                0 => Op::Delete(i),
                1 => Op::Expire(i, 1000),
                _ => Op::Insert(i, record(round)),
            };
            apply(&ruled, &op, &leaving);
            apply(&without, &op, &leaving);
            assert_same(&ruled, &without, &format!("in round {round}"));
            round += 1;
        }
    });

    while ruled.remove_leaving(64) > 0 {}
    assert_same(&ruled.with_leaving(), &without, "at the end");
}

/// `remove_leaving` is an ordinary delete to whoever follows the write log.
#[test]
fn removal_reaches_the_write_log_and_a_snapshot_keeps_what_is_stored() {
    let config = || Config {
        log_enabled: true,
        log_buffer_bytes: 1 << 20,
        ..Config::default()
    };
    let (source, copy) = (Database::new(config()), Database::new(config()));
    let items = source
        .create_collection("items", Schema::new().numeric("n"))
        .expect("collection");
    for i in 0..10 {
        items.insert(&key(i), &[("n", b"1")]).expect("insert");
    }
    items.set_leaving(|key| key < "k05");
    let mut snapshot = Vec::new();
    source.snapshot_to(&mut snapshot).expect("snapshot");
    copy.restore(&snapshot[..], &[]).expect("restore");
    assert_eq!(copy.collection("items").expect("items").len(), 10);

    let from = source.latest_lsn() + 1;
    assert_eq!(items.remove_leaving(3), 3);
    assert_eq!(items.remove_leaving(3), 2);
    for entry in source.log_from(from).expect("log") {
        copy.apply(&entry).expect("apply");
    }
    let copied = copy.collection("items").expect("items");
    assert_eq!((copied.len(), items.with_leaving().len()), (5, 5));
    assert!(!copied.exists(&key(4)) && copied.exists(&key(5)));
}

/// The hash `key`, its fields sorted.
fn sorted_hash(hashes: &Hashes, key: &str) -> Vec<(String, String)> {
    let text = |bytes| String::from_utf8(bytes).expect("text");
    let mut fields: Vec<_> = hashes
        .hash_get_all(key)
        .expect("hash_get_all")
        .into_iter()
        .map(|(name, value)| (text(name), text(value)))
        .collect();
    fields.sort();
    fields
}

fn pairs(fields: &[(&str, &str)]) -> Vec<(String, String)> {
    fields
        .iter()
        .map(|&(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

/// A write to a hash that is leaving changes the stored hash: it keeps the fields the write does
/// not name and the expiry, in an index and in the plain collection.
#[test]
fn hash_writes_keep_what_a_leaving_hash_holds() {
    let engine = Rations::new(Config::default());
    let shop = IndexDefinition::new("shop")
        .prefix("old:item:")
        .field(IndexField::numeric("n"));
    engine.create_index(&shop).expect("index");
    let def = engine.definition("shop").expect("definition");

    let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
    let ttl = Duration::from_secs(100);
    for many in [false, true] {
        let db = Database::new(config(2, &clock));
        let indexed = db.create_collection("shop", def.schema()).expect("shop");
        let indexes = Arc::new(vec![(def.clone(), indexed.clone())]);
        let hashes = Hashes::open(&db, "plain", indexes).expect("hashes");
        let plain = db.collection("plain").expect("plain");
        let keys = ["old:item:1", "old:other"];
        for key in keys {
            hashes
                .hash_set(key, &[("a", b"1"), ("n", b"5")])
                .expect("hash_set");
        }
        assert!(hashes.expire(keys[0], ttl));
        assert!(indexed.exists(keys[0]) && plain.exists(keys[1]));
        for collection in [&indexed, &plain] {
            collection.set_leaving(|key| key.starts_with("old:"));
        }

        let hidden = |when: &str| {
            for key in keys {
                assert_eq!(sorted_hash(&hashes, key), [], "{key} {when}");
                assert!(!hashes.exists(key), "{key} {when}");
                assert_eq!(hashes.ttl(key), None, "{key} {when}");
            }
        };
        hidden("before the writes");
        if many {
            let pair = [("b", &b"2"[..])];
            let outcome = hashes.hash_set_many(&keys.map(|key| (key, &pair[..])));
            assert_eq!((outcome.written, outcome.new_fields), (2, 2));
            assert!(outcome.rejected.is_empty());
        } else {
            for key in keys {
                assert_eq!(hashes.hash_set(key, &[("b", b"2")]).expect("hash_set"), 1);
            }
        }
        hidden("after the set");
        for key in keys {
            assert_eq!(hashes.hash_increment(key, "n", 1).expect("increment"), 6);
            assert_eq!(hashes.hash_remove(key, &["a"]).expect("remove"), 1);
            assert!(!hashes.hash_set_if_absent(key, "b", b"9").expect("absent"));
            let float = hashes.hash_increment_float(key, "b", 0.5).expect("float");
            assert_eq!(float, "2.5");
            hashes.hash_set(key, &[("b", b"2")]).expect("hash_set");
        }
        hidden("after every write");

        for collection in [&indexed, &plain] {
            collection.clear_leaving();
        }
        for key in keys {
            let want = pairs(&[("b", "2"), ("n", "6")]);
            assert_eq!(sorted_hash(&hashes, key), want, "{key}, many: {many}");
        }
        assert_eq!(hashes.ttl(keys[0]), Some(ttl), "many: {many}");
        assert_eq!(hashes.ttl(keys[1]), None, "many: {many}");

        // A change of the expiry reaches a leaving hash like any other write.
        indexed.set_leaving(|_| true);
        assert!(hashes.persist(keys[0]));
        assert!(hashes.expire(keys[0], ttl * 2));
        indexed.clear_leaving();
        assert_eq!(hashes.ttl(keys[0]), Some(ttl * 2));
    }
}

/// Altering, dropping and creating an index write its hashes again: the leaving ones too.
#[test]
fn index_changes_keep_the_leaving_hashes() {
    let engine = Rations::new(Config::default());
    let shop = IndexDefinition::new("shop")
        .prefix("item:")
        .field(IndexField::numeric("n"));
    engine.create_index(&shop).expect("index");
    let key = "item:old";
    engine
        .hash_set(key, &[("n", b"5"), ("a", b"1")])
        .expect("hash_set");
    let ttl = Duration::from_secs(1000);
    assert!(engine.expire(key, ttl));
    let shop_records = || engine.db().collection("shop").expect("shop");
    shop_records().set_leaving(|key| key.ends_with("old"));

    // The rule stays with the index that is altered.
    engine
        .alter_index("shop", &[IndexField::tag("a")])
        .expect("alter");
    assert!(!engine.exists(key));
    assert_eq!(engine.index_info("shop").expect("info").num_docs, 0);
    assert!(shop_records().with_leaving().exists(key));

    let stored = || {
        let mut fields = engine.hash_get_all(key).expect("hash_get_all");
        fields.sort();
        assert!(engine.ttl(key).is_some_and(|left| left <= ttl));
        fields
    };
    let want = [
        (b"a".to_vec(), b"1".to_vec()),
        (b"n".to_vec(), b"5".to_vec()),
    ];
    // The collection a hash moves to has no rule, so the hash is seen there.
    engine.drop_index("shop", false).expect("drop");
    assert_eq!(stored(), want);

    let plain = engine.db().collection(PLAIN).expect("plain hashes");
    plain.set_leaving(|key| key.ends_with("old"));
    assert!(!engine.exists(key));
    engine.create_index(&shop).expect("index");
    assert_eq!(stored(), want);
    assert!(shop_records().exists(key));
}

/// A leaving hash that two indexes hold stays the same in both, and stays in the one that is left
/// when the other is dropped.
#[test]
fn a_leaving_hash_in_two_indexes_keeps_both_copies() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
    let engine = Rations::new(config(2, &clock));
    let names = ["shop", "stock"];
    for name in names {
        let index = IndexDefinition::new(name)
            .prefix("old:item:")
            .field(IndexField::numeric("n"));
        engine.create_index(&index).expect("index");
    }
    let key = "old:item:1";
    engine
        .hash_set(key, &[("a", b"1"), ("n", b"5")])
        .expect("hash_set");
    let ttl = Duration::from_secs(100);
    assert!(engine.expire(key, ttl));

    let copies = names.map(|name| engine.db().collection(name).expect(name));
    let leave = || {
        for copy in &copies {
            copy.set_leaving(|key| key.starts_with("old:"));
        }
    };
    let assert_stored = |copy: &Collection, when: &str| {
        let mut fields: Vec<_> = copy
            .get(key)
            .expect(when)
            .into_iter()
            .map(|(name, value)| (name.to_string(), String::from_utf8(value).expect("text")))
            .collect();
        fields.sort();
        assert_eq!(
            fields,
            pairs(&[("a", "1"), ("b", "2"), ("n", "5")]),
            "{when}"
        );
        assert_eq!(copy.ttl(key), Some(Some(ttl)), "{when}");
    };

    leave();
    let report = engine
        .hash_set_many(&[(key, &[("b", b"2")])])
        .expect("hash_set_many");
    assert!(report.rejected.is_empty());
    for (name, copy) in names.iter().zip(&copies) {
        assert!(!copy.exists(key), "{name}");
        copy.clear_leaving();
        assert_stored(copy, name);
    }

    leave();
    engine.drop_index(names[0], false).expect("drop");
    let plain = engine.db().collection(PLAIN);
    assert!(!plain.is_ok_and(|plain| plain.with_leaving().exists(key)));
    copies[1].clear_leaving();
    assert_stored(&copies[1], "after the drop");
}

/// Adding to a suggestion that is leaving adds to the score it has.
#[test]
fn a_leaving_suggestion_keeps_its_score_and_payload() {
    let engine = Rations::new(Config::default());
    let add = |text, score, payload| {
        engine
            .suggest_add("cities", text, score, true, payload)
            .expect("suggest_add")
    };
    add("paris", 2.0, Some(&b"fr"[..]));
    add("parma", 1.0, None);
    let collections = [SUGGESTIONS, DICTS].map(|name| engine.db().collection(name).expect(name));
    collections.iter().for_each(|c| c.set_leaving(|_| true));
    assert_eq!(engine.suggest_len("cities").expect("len"), 0);
    add("paris", 3.0, None);
    collections.iter().for_each(|c| c.clear_leaving());

    assert_eq!(engine.suggest_len("cities").expect("len"), 2);
    let found = candidates(Some(&collections[0]), "cities", Some("paris")).expect("candidates");
    assert_eq!(found.len(), 1);
    assert_eq!(
        (found[0].score, found[0].payload.as_deref()),
        (5.0, Some(&b"fr"[..]))
    );
}

/// A rule of the database is on every collection that appears later, however it comes to be.
#[test]
fn the_rule_of_a_database_is_on_every_collection_made_later() {
    let engine = Rations::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let db = engine.db();
    for key in ["a:old", "a:new"] {
        engine.hash_set(key, &[("n", b"1")]).expect("hash_set");
    }
    db.set_leaving(|collection, key| !collection.contains("indexes") && key.ends_with("old"));
    let sees = |name: &str| {
        let collection = db.collection(name).expect(name);
        (collection.len(), collection.with_leaving().len())
    };
    assert_eq!(sees(PLAIN), (1, 2));
    let def = IndexDefinition::new("ix").prefix("a:");
    let def = def.field(IndexField::numeric("n"));
    engine.create_index(&def).expect("create");
    assert_eq!((sees("ix"), sees(PLAIN)), ((1, 2), (0, 0)));
    engine
        .alter_index("ix", &[IndexField::numeric("m")])
        .expect("alter");
    assert_eq!(sees("ix"), (1, 2));
    engine.drop_index("ix", false).expect("drop");
    assert_eq!(sees(PLAIN), (1, 2));

    // Loaded from a snapshot, and from the log.
    let mut snapshot = Vec::new();
    db.snapshot_to(&mut snapshot).expect("snapshot");
    let entries = db.log_from(1).expect("log");
    for from_log in [false, true] {
        let copy = Database::new(Config::default());
        copy.set_leaving(|_, key| key.ends_with("old"));
        if from_log {
            entries.iter().for_each(|e| copy.apply(e).expect("apply"));
        } else {
            copy.restore(snapshot.as_slice(), &[]).expect("restore");
        }
        let plain = copy.collection(PLAIN).expect(PLAIN);
        assert_eq!((plain.len(), plain.with_leaving().len()), (1, 2));
        assert_eq!(copy.remove_leaving(10), 1);
        copy.clear_leaving();
        assert_eq!((plain.len(), copy.leaving_key()), (1, None));
    }
}

// ------------------------------------------------------------------ records that are due but kept

/// A database that keeps its due records and logs.
fn keeper(shards: usize, clock: &Arc<ManualClock>) -> Database {
    let db = Database::new(Config {
        log_enabled: true,
        log_buffer_bytes: 16 << 20,
        expiry_tick: Duration::from_millis(1),
        ..config(shards, clock)
    });
    db.keep_due(true);
    db
}

fn persist(db: &Database, key: &str) {
    let op = LogOp::Persist {
        collection: "items".into(),
        key: key.into(),
    };
    db.apply(&LogEntry { lsn: 1, op }).expect("apply");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// A follower whose clock is ahead starts from a snapshot and gets the log in lumps, another
    /// one follows its log: in the end every read of both answers like the source, although they
    /// still store what is due.
    #[test]
    fn followers_that_keep_what_is_due_answer_like_their_source(
        ops in prop::collection::vec(op(), 1..90),
        begin in 0..90usize,
        lump in 1..25usize,
        ahead in 0..30u64,
        ruled in any::<bool>(),
        shards in 1..4usize,
    ) {
        let clocks = [0; 3].map(|_| Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1000))));
        let source = keeper(2, &clocks[0]);
        source.keep_due(false);
        let (first, second) = (keeper(shards, &clocks[1]), keeper(2, &clocks[2]));
        if ruled {
            for db in [&source, &first, &second] {
                db.set_leaving(|_, key| key.ends_with('3'));
            }
        }
        for (i, clock) in clocks.iter().enumerate() {
            clock.advance(Duration::from_secs(ahead * i as u64));
        }
        let items = source.create_collection("items", schema()).expect("collection");
        let begin = begin.min(ops.len() - 1);
        let mut restored = None;
        let (mut sent, mut passed) = (0, 0);
        let last = ops.len() - 1;
        for (at, op) in ops.into_iter().enumerate() {
            match op {
                Op::Advance(secs) => {
                    clocks.iter().for_each(|c| c.advance(Duration::from_secs(secs)));
                }
                // A name that comes twice, and the calls for many records.
                Op::Merge(i, mut fields) if at % 3 == 0 => {
                    fields.insert(0, ("n", "5.0".into()));
                    fields.push(("n", "3.50".into()));
                    apply(&items, &Op::Merge(i, fields), &|_| false);
                }
                Op::Delete(i) if at % 2 == 0 => {
                    items.delete_many(&[&key(i), &key(i + 1), &key(i)]);
                }
                Op::Batch(records) if at % 2 == 0 => {
                    let records: Vec<_> = records
                        .iter()
                        .map(|(i, f)| (key(*i), f.iter().map(|(n, v)| (*n, v.as_bytes())).collect::<Vec<_>>()))
                        .collect();
                    let records: Vec<_> = records.iter().map(|(k, f)| (k.as_str(), f.as_slice())).collect();
                    prop_assert!(items.insert_many(&records).iter().all(Result::is_ok));
                }
                op => apply(&items, &op, &|_| false),
            }
            if at == begin {
                let mut snapshot = Vec::new();
                source.snapshot_to(&mut snapshot).expect("snapshot");
                restored = Some(first.restore_by_shard(&snapshot[..]).expect("restore"));
            }
            let Some(restored) = restored.as_mut().filter(|_| at % lump == 0 || at == last) else {
                continue;
            };
            // Those that the snapshot has come again.
            for entry in source.log_from(sent + 1).expect("log") {
                first.apply_restored(restored, &entry).expect("apply");
                sent = entry.lsn;
            }
            for entry in first.log_from(passed + 1).expect("log") {
                second.apply(&entry).expect("apply");
                passed = entry.lsn;
            }
        }
        let now = rations::expiry::Clock::now(&*clocks[0]);
        clocks[1].set(now);
        clocks[2].set(now);
        for (db, name) in [(&first, "the first"), (&second, "the second")] {
            let got = db.collection("items").expect("items");
            assert_same(&got, &items, name);
            assert_same(&got.with_leaving(), &items.with_leaving(), name);
            for keeps in [true, false] {
                let mut snapshot = Vec::new();
                db.snapshot_to(&mut snapshot).expect("snapshot");
                let copy = keeper(3, &clocks[0]);
                copy.keep_due(keeps);
                copy.restore(&snapshot[..], &[]).expect("restore");
                assert_same(&copy.collection("items").expect("items"), &items.with_leaving(), "a restored one");
            }
            db.keep_due(false);
            assert_same(&got, &items, "without the switch");
            for i in 0..KEYS {
                got.remove_fields(&key(i), &["no such field"]);
            }
            assert_same(&got, &items, "once the due records are removed");
        }
    }
}

/// Many due records at the front of every order, among them odd keys: no page, count or list has
/// one, and once the switch is off all of them go.
#[test]
fn many_due_records_that_are_kept_do_not_show_and_go_in_the_end() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
    let db = keeper(3, &clock);
    let got = db.create_collection("items", schema()).expect("collection");
    let want = items(2, &clock);
    let old = |i: usize| format!("due:{i}");
    let odd = ["", "\u{0}", "k\u{e9}y \u{1f98a}", " "];
    let fields = [
        ("n", b"0".as_slice()),
        ("tags", b"red"),
        ("body", b"fox"),
        ("title", b"dog"),
    ];
    let ttl = Some(Duration::from_secs(1));
    let records = (0..20_000).map(old).chain(odd.map(String::from));
    let report = got.insert_batch(
        records.map(|key| (key, fields, ttl)),
        BatchOptions::default(),
    );
    assert_eq!(report.loaded, 20_000 + odd.len());
    for (i, tags) in TAGS.iter().enumerate() {
        let n = (i + 1).to_string();
        let fields = [
            ("n", n.as_bytes()),
            ("tags", tags.as_bytes()),
            ("body", WORDS[i].as_bytes()),
        ];
        got.insert(&key(i), &fields).expect("insert");
        want.insert(&key(i), &fields).expect("insert");
    }
    clock.advance(Duration::from_secs(1));
    std::thread::sleep(Duration::from_millis(50));
    assert_same(&got, &want, "while they are kept");
    for key in odd {
        assert!(!got.exists(key) && got.ttl(key).is_none());
        persist(&db, key);
        assert_eq!(got.ttl(key), Some(None), "{key:?}");
    }
    // Any other write removes what is due in its shard, which must not show either.
    for key in odd {
        assert!(got.delete(key));
    }
    assert_same(&got, &want, "after a write to some shards");

    let report = got.insert_batch(
        (0..20_000).map(|i| (old(i), fields, ttl)),
        BatchOptions::default(),
    );
    assert_eq!(report.loaded, 20_000);
    clock.advance(Duration::from_secs(1));
    db.keep_due(false);
    std::thread::sleep(Duration::from_secs(2));
    db.keep_due(true);
    for i in 0..20_000 {
        persist(&db, &old(i));
    }
    assert_same(&got, &want, "once the switch was off");
}

/// Changes of the expiry arrive while reads and snapshots run and the expiry thread looks: none is
/// lost, and a read sees no record before its change.
#[test]
fn due_records_wait_for_their_change_while_others_read_and_save() {
    const MANY: usize = 3000;
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
    let db = keeper(3, &clock);
    let items = db.create_collection("items", schema()).expect("collection");
    let ttl = Some(Duration::from_secs(1));
    let records = (0..MANY).map(|i| (key(i), [("n", i.to_string())], ttl));
    items.insert_batch(records, BatchOptions::default());
    clock.advance(Duration::from_secs(2));
    let changed = AtomicU64::new(0);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..MANY {
                changed.fetch_add(1, Ordering::SeqCst);
                persist(&db, &key(i));
            }
        });
        scope.spawn(|| {
            let sorted = Query::new().sort_by("n", Order::Desc).limit(5);
            loop {
                let before = items.len() as u64;
                let result = items.query(&sorted).expect("query");
                let after = changed.load(Ordering::SeqCst);
                assert!(
                    (before..=after).contains(&result.total),
                    "{before} {} {after}",
                    result.total
                );
                if before == MANY as u64 {
                    break;
                }
            }
        });
        for _ in 0..5 {
            let mut snapshot = Vec::new();
            db.snapshot_to(&mut snapshot).expect("snapshot");
            let copy = keeper(2, &clock);
            copy.restore(&snapshot[..], &[]).expect("restore");
            for i in 0..MANY {
                persist(&copy, &key(i));
            }
            assert_eq!(copy.collection("items").expect("items").len(), MANY);
        }
    });
    assert_eq!(items.len(), MANY);
}

/// Records that come and go, so that there is room to free in every shard.
fn churn(db: &Database, items: &Collection) {
    let records = 0..200 * items.shard_count();
    for i in records.clone() {
        let fields = [("name", format!("gone{i}")), ("plain", format!("gone{i}"))];
        let fields = fields.each_ref().map(|(name, v)| (*name, v.as_bytes()));
        items.insert(&format!("gone{i}"), &fields).expect("insert");
    }
    for i in records {
        assert!(items.delete(&format!("gone{i}")));
    }
    assert!(db.has_unused_memory());
}

/// A key and its fields.
type Row = (Arc<str>, Vec<(Arc<str>, Vec<u8>)>);

/// The rows of a query without an order, as they come.
fn unsorted(items: &Collection) -> Vec<Row> {
    let rows = items.query(&Query::new()).expect("query").rows;
    rows.into_iter().map(|row| (row.key, row.fields)).collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Two databases get the same writes and the same rule; the memory of one is freed in between.
    #[test]
    fn rebuilt_shards_answer_the_same(
        ops in prop::collection::vec((op(), prop::bool::weighted(0.1)), 1..60),
        rule_at in 0..60usize,
        leaving in prop::collection::hash_set(0..KEYS, 0..KEYS),
        shards in 1..4usize,
        keeps_due in any::<bool>(),
    ) {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
        let [rebuilt, kept] = [0, 1].map(|_| {
            let db = Database::new(config(shards, &clock));
            db.keep_due(keeps_due);
            let items = db.create_collection("items", schema()).expect("collection");
            (db, items)
        });
        let leaving: std::collections::HashSet<String> = leaving.into_iter().map(key).collect();
        let last = ops.len() - 1;
        for (at, (op, rebuild)) in ops.iter().enumerate() {
            if at == rule_at {
                for (_, items) in [&rebuilt, &kept] {
                    let leaving = leaving.clone();
                    items.set_leaving(move |key| leaving.contains(key));
                }
            }
            if let Op::Advance(secs) = op {
                clock.advance(Duration::from_secs(*secs));
            }
            for (_, items) in [&rebuilt, &kept] {
                apply(items, op, &|_| false);
            }
            if *rebuild || at == last {
                let (db, items) = &rebuilt;
                churn(db, items);
                churn(&kept.0, &kept.1);
                let before = unsorted(items);
                let freed = (0..).take_while(|_| db.free_unused_memory()).count();
                prop_assert_eq!(freed, shards);
                prop_assert_eq!(unsorted(items), before, "another order");
                let when = format!("after a rebuild, write {at}");
                assert_same(items, &kept.1, &when);
                assert_same(&items.with_leaving(), &kept.1.with_leaving(), &when);
            }
        }
        // A snapshot has the records that are due but kept, and no read sees them.
        let count = |db: &Database| {
            let mut snapshot = Vec::new();
            db.snapshot_to(&mut snapshot).expect("snapshot");
            let earlier = Database::new(config(2, &Arc::new(ManualClock::new(UNIX_EPOCH))));
            earlier.restore(snapshot.as_slice(), &[]).expect("restore");
            earlier.collection("items").expect("items").len()
        };
        prop_assert_eq!(count(&rebuilt.0), count(&kept.0));
    }
}

/// While shards are rebuilt again and again, writers find every record as they left it, and
/// readers find the records that nobody touches, each of them once.
#[test]
fn reads_and_writes_go_on_during_a_rebuild() {
    const STILL: usize = 3000;
    const REBUILDS: usize = 12;
    let db = Database::new(config(2, &Arc::new(ManualClock::new(UNIX_EPOCH))));
    let items = db.create_collection("items", schema()).expect("collection");
    for i in 0..STILL {
        let n = i.to_string();
        let fields = [("name", &b"still"[..]), ("n", n.as_bytes())];
        items
            .insert(&format!("still{i:04}"), &fields)
            .expect("insert");
    }
    let still: Vec<String> = (0..STILL).map(|i| format!("still{i:04}")).collect();
    let stop = AtomicBool::new(false);
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let running = || !stop.load(Ordering::Relaxed);
    std::thread::scope(|s| {
        for writer in 0..2 {
            let (items, running, stop) = (&items, &running, &stop);
            s.spawn(move || {
                let _stop = Stop(stop);
                let mut stored = std::collections::HashMap::new();
                for round in 0u64.. {
                    if !running() {
                        break;
                    }
                    let i = round.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 54;
                    let key = format!("w{writer}-{i}");
                    let read = items.get(&key).map(|fields| fields[0].1.clone());
                    assert_eq!(read.as_ref(), stored.get(&key), "{key}");
                    if round % 3 == 0 {
                        assert_eq!(items.delete(&key), stored.remove(&key).is_some());
                    } else {
                        let value = round.to_string().into_bytes();
                        items.insert(&key, &[("name", &value)]).expect("insert");
                        stored.insert(key, value);
                    }
                }
                let all = (0..1024).map(|i| format!("w{writer}-{i}"));
                for key in all {
                    let read = items.get(&key).map(|fields| fields[0].1.clone());
                    assert_eq!(read.as_ref(), stored.get(&key), "{key} at the end");
                }
            });
        }
        for reader in 0..2 {
            let (items, running, stop, still) = (&items, &running, &stop, &still);
            s.spawn(move || {
                let _stop = Stop(stop);
                let query = || Query::new().filter(Filter::eq("name", "still"));
                while running() {
                    let mut found = match reader {
                        0 => (0..2)
                            .flat_map(|shard| {
                                items.matching_keys(shard, |k| k.starts_with("still"))
                            })
                            .collect::<Vec<_>>(),
                        _ => {
                            let sorted = query().sort_by("n", Order::Asc).limit(500);
                            let rows = items.query(&sorted).expect("query").rows;
                            for (i, row) in rows.iter().enumerate() {
                                assert_eq!(*row.key, *still[i]);
                                assert_eq!(row.fields.len(), 2, "{row:?}");
                            }
                            let rows = items.query(&query().limit(STILL * 2)).expect("query").rows;
                            rows.into_iter().map(|row| row.key.to_string()).collect()
                        }
                    };
                    found.sort();
                    assert!(found == *still, "{} of {STILL}", found.len());
                }
            });
        }
        let _stop = Stop(&stop);
        let mut rebuilds = 0;
        while rebuilds < REBUILDS && running() {
            for i in 0..4000 {
                let name = format!("gone{i}");
                let fields = [("name", name.as_bytes())];
                items.insert(&name, &fields).expect("insert");
            }
            for i in 0..4000 {
                items.delete(&format!("gone{i}"));
            }
            while db.free_unused_memory() {
                rebuilds += 1;
            }
        }
        assert!(rebuilds >= REBUILDS, "a thread failed");
    });
}

/// Keys listed in pages of every size, with memory freed between any two of them.
#[test]
fn pages_of_keys_miss_none_when_memory_is_freed() {
    const GONE: usize = 300;
    let stay: Vec<String> = (0..KEYS).map(key).collect();
    for limit in [1, 2, 3, 7, KEYS - 1, KEYS, usize::MAX] {
        // Frees once, after page `cut`.
        for cut in 1.. {
            let db = Database::new(config(1, &Arc::default()));
            let items = db
                .create_collection("items", Schema::new())
                .expect("collection");
            let gone = (0..GONE).map(|i| format!("gone{i}"));
            for key in gone.clone().chain(stay.iter().cloned()) {
                items.insert(&key, &[("f", b"1")]).expect("insert");
            }
            for key in gone {
                assert!(items.delete(&key));
            }
            let (mut keys, mut pages) = (Vec::new(), 0);
            let mut from = Some(KeyPosition::default());
            while let Some(at) = from {
                match items.scan_keys(0, at, limit) {
                    Ok((page, next)) => {
                        keys.extend(page);
                        from = next;
                        pages += 1;
                        if pages == cut {
                            assert!(db.free_unused_memory());
                        }
                    }
                    Err(Error::OutdatedPosition) => {
                        keys.clear();
                        from = Some(KeyPosition::default());
                    }
                    Err(other) => panic!("{other}"),
                }
            }
            keys.sort();
            assert_eq!(keys, stay, "limit {limit}, freed after page {cut}");
            if cut > pages {
                break;
            }
        }
    }
}
