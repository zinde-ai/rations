//! Edges of the searches that skip scoring and read the index definitions from memory: odd scores,
//! ties over shards, expiry and writers between pages, index changes while others look, restarts.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use common::{engine, keys, put};
use proptest::prelude::*;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::ManualClock;
use rations::query::filter::Filter;
use rations::query::{Order, Query, QueryResult, ScoreSpec};
use rations::schema::{Schema, TagOptions};

const TAGS: [&str; 4] = ["red", "blue", "", "red,blue"];
const BODIES: [&str; 4] = ["", "fox", "fox fox dog", "a long body about a dog"];
/// Keys whose byte order is not that of their letters, one empty, some prefixes of others.
const KEYS: [&str; 10] = [
    "", "a", "aa", "A", "é", "e\u{301}", "\u{0}", "z", "日本", "🦊",
];

fn collection(shards: usize) -> Collection {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    });
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new()
        .tag("body", words)
        .tag("cat", TagOptions::default())
        .numeric("n");
    db.create_collection("items", schema).unwrap()
}

/// The keys, score bits and explanations of a result.
fn scored(result: &QueryResult) -> Vec<(String, Option<u64>, String)> {
    let row = |row: &rations::query::Row| {
        (
            row.key.to_string(),
            row.score.map(f64::to_bits),
            format!("{:?}", row.explain),
        )
    };
    result.rows.iter().map(row).collect()
}

proptest! {
    /// A search by score gives each record the score and explanation that a sorted search, which
    /// scores record by record, gives it, in the order of those scores, whole and in pages.
    #[test]
    fn a_ranked_search_scores_as_a_sorted_one(
        records in prop::collection::btree_map(0..KEYS.len(), (0usize..4, 0usize..4), 0..10),
        shards in 1usize..5,
        default_score in prop::sample::select(vec![
            1.0, 0.0, -0.0, -1.0, 1e-320, f64::MAX, f64::INFINITY, f64::NEG_INFINITY,
        ]),
        page in 1usize..5,
    ) {
        let items = collection(shards);
        for (&key, &(tag, body)) in &records {
            let fields = [("cat", TAGS[tag].as_bytes()), ("body", BODIES[body].as_bytes()), ("n", b"1")];
            items.insert(KEYS[key], &fields).unwrap();
        }
        let red = || Filter::eq("cat", "red");
        let fox = || Filter::eq("body", "fox");
        for filter in [
            red(),
            red().negated(),
            fox().negated(),
            Filter::eq("cat", "none"),
            Filter::or([]),
            Filter::and([]),
            Filter::or([red(), Filter::and([])]),
            Filter::exists("body"),
            Filter::and([red(), fox().negated()]),
            Filter::or([red(), fox()]),
            Filter::All,
        ] {
            let spec = ScoreSpec::new([("body", 1.0)]).default_score(default_score).explain();
            let base = Query::new().filter(filter.clone()).scored(spec);
            let sorted = items.query(&base.clone().sort_by("n", Order::Asc).limit(100)).unwrap();
            let mut expected = scored(&sorted);
            expected.sort_by(|a, b| {
                let score = |bits: Option<u64>| f64::from_bits(bits.unwrap());
                score(b.1).total_cmp(&score(a.1)).then_with(|| a.0.cmp(&b.0))
            });
            let ranked = items.query(&base.clone().limit(100)).unwrap();
            prop_assert_eq!(ranked.total, sorted.total);
            prop_assert_eq!(scored(&ranked), expected.clone(), "{:?}", filter);
            let mut paged = Vec::new();
            for at in (0..=expected.len()).step_by(page) {
                let part = items.query(&base.clone().offset(at).limit(page)).unwrap();
                paged.extend(scored(&part));
            }
            prop_assert_eq!(paged, expected, "{:?} in pages", filter);
        }
    }
}

fn tagged(name: &str) -> IndexDefinition {
    IndexDefinition::new(name)
        .prefix("d:")
        .field(IndexField::text("title"))
        .field(IndexField::tag("cat"))
}

#[test]
fn pages_beyond_the_end_and_huge_limits_are_harmless() {
    let engine = engine();
    engine.create_index(&tagged("i")).unwrap();
    let options = SearchOptions::new().with_scores();
    let empty = engine.search("i", "@cat:{a}", &options).unwrap();
    assert_eq!((empty.total, empty.documents.len()), (0, 0));
    for i in 0..30 {
        put(
            &engine,
            &format!("d:{i:02}"),
            &[("title", "x"), ("cat", "a")],
        );
    }
    let at = |offset, count| {
        let page = options.clone().limit(offset, count);
        let found = engine.search("i", "@cat:{a}", &page).unwrap();
        assert_eq!(found.total, 30, "{offset} {count}");
        keys(&found)
    };
    assert!(at(0, 0).is_empty());
    assert!(at(30, 5).is_empty());
    assert_eq!(at(29, 5), ["d:29"]);
    assert_eq!(at(0, 1_000_000).len(), 30);
    assert_eq!(at(0, 30), at(0, 31));
}

#[test]
fn records_that_expire_between_pages_leave_the_rest_in_order() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
    let engine = Rations::new(Config {
        clock: clock.clone(),
        ..Config::default()
    });
    engine.create_index(&tagged("i")).unwrap();
    for i in 0..40 {
        let key = format!("d:{i:02}");
        put(&engine, &key, &[("title", "red shoe"), ("cat", "a")]);
        if i % 2 == 1 {
            assert!(engine.expire(&key, Duration::from_secs(5)));
        }
    }
    let options = SearchOptions::new().with_scores().limit(0, 6);
    let first = engine
        .search("i", "@cat:{a}", &options.clone().with_page_token())
        .unwrap();
    assert_eq!(first.total, 40);
    assert_eq!(keys(&first).last().unwrap(), "d:05");
    // The record the token names is gone too.
    clock.advance(Duration::from_secs(6));
    let mut seen = Vec::new();
    let mut token = first.page_token;
    while let Some(at) = &token {
        let page = engine
            .search("i", "@cat:{a}", &options.clone().after(at))
            .unwrap();
        assert_eq!(page.total, 20);
        seen.extend(keys(&page));
        token = page.page_token;
    }
    let expected: Vec<String> = (6..40).step_by(2).map(|i| format!("d:{i:02}")).collect();
    assert_eq!(seen, expected);
}

#[test]
fn pages_neither_miss_nor_repeat_a_record_while_others_are_written() {
    let engine = engine();
    engine.create_index(&tagged("i")).unwrap();
    let stable: BTreeSet<String> = (0..60).map(|i| format!("d:{i:03}")).collect();
    for key in &stable {
        put(&engine, key, &[("title", "red shoe"), ("cat", "a")]);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for writer in 0..2 {
            let (engine, done) = (&engine, &done);
            scope.spawn(move || {
                let mut i = 0;
                while !done.load(Ordering::Acquire) {
                    let key = format!("d:{:03}x{writer}", i % 60);
                    let title = ["one", "two words", "fox fox fox"][i % 3];
                    put(engine, &key, &[("title", title), ("cat", "a")]);
                    if i % 2 == 0 {
                        engine.delete(&key);
                    }
                    i += 1;
                }
            });
        }
        let run = || {
            for _ in 0..40 {
                let options = SearchOptions::new().with_scores().limit(0, 7);
                let mut seen = Vec::new();
                let mut next = options.clone().with_page_token();
                loop {
                    let page = engine.search("i", "@cat:{a}", &next).ok()?;
                    seen.extend(keys(&page));
                    match &page.page_token {
                        Some(token) => next = options.clone().after(token),
                        None => break,
                    }
                }
                let ordered = seen.windows(2).all(|pair| pair[0] < pair[1]);
                let whole = stable.iter().all(|key| seen.contains(key));
                if !(ordered && whole) {
                    return None;
                }
            }
            Some(())
        };
        let result = run();
        done.store(true, Ordering::Release);
        assert!(
            result.is_some(),
            "a page failed, missed or repeated a record"
        );
    });
}

/// While an index is created, whoever sees it in `list_indexes` can read its definition.
#[test]
fn a_listed_index_has_a_definition_while_it_is_created() {
    let engine = engine();
    // Many hashes to move, so that the creation takes a while after the index is stored.
    for i in 0..20_000 {
        put(&engine, &format!("d:{i}"), &[("title", "x"), ("cat", "a")]);
    }
    let missing = std::thread::scope(|scope| {
        let creator = scope.spawn(|| engine.create_index(&tagged("i")).unwrap());
        while !engine.list_indexes().unwrap().contains(&"i".to_owned()) {
            std::hint::spin_loop();
        }
        let missing = engine.definition("i").err().map(|e| e.to_string());
        creator.join().unwrap();
        missing
    });
    assert_eq!(missing, None, "listed, but it has no definition");
}

#[test]
fn searches_during_drop_and_create_see_the_index_whole_or_not_at_all() {
    let engine = engine();
    for i in 0..50 {
        put(&engine, &format!("d:{i}"), &[("title", "x"), ("cat", "a")]);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut readers = Vec::new();
        for _ in 0..3 {
            readers.push(scope.spawn(|| {
                let load = AggregateOptions::new().load(&["cat"]).limit(0, 100);
                let mut bad = Vec::new();
                while !done.load(Ordering::Acquire) {
                    let options = SearchOptions::new();
                    let counts = [
                        engine.search("i", "@cat:{a}", &options).map(|r| r.total),
                        engine
                            .search_prefix("d:", "@cat:{a}", &options)
                            .map(|r| r.total),
                        engine
                            .aggregate("i", "@cat:{a}", &load)
                            .map(|r| r.rows.len() as u64),
                        engine.index_info("i").map(|info| info.num_docs),
                    ];
                    for (call, count) in counts.into_iter().enumerate() {
                        match count {
                            Ok(50) => {}
                            Ok(other) => bad.push(format!("call {call}: {other}")),
                            Err(e) => {
                                let e = e.to_string();
                                if !e.contains("no such index") && !e.contains("d:") {
                                    bad.push(format!("call {call}: {e}"));
                                }
                            }
                        }
                    }
                }
                bad
            }));
        }
        let changed = (0..60).try_for_each(|_| {
            engine.create_index(&tagged("i"))?;
            engine.drop_index("i", false)
        });
        // Also after a change that failed: the readers have to end.
        done.store(true, Ordering::Release);
        changed.unwrap();
        for reader in readers {
            assert_eq!(reader.join().unwrap(), Vec::<String>::new());
        }
    });
}

#[test]
fn a_failed_index_change_leaves_the_searches_as_they_were() {
    let engine = engine();
    put(
        &engine,
        "d:1",
        &[("title", "x"), ("cat", "a"), ("n", "word")],
    );
    engine.create_index(&tagged("i")).unwrap();
    let before = engine.definition("i").unwrap();
    assert!(engine.create_index(&tagged("i")).is_err());
    assert!(engine
        .alter_index("i", &[IndexField::numeric("n")])
        .is_err());
    assert!(engine.alter_index("no", &[IndexField::tag("t")]).is_err());
    assert!(engine.drop_index("no", false).is_err());
    assert_eq!(engine.definition("i").unwrap(), before);
    let options = SearchOptions::new();
    assert_eq!(engine.search("i", "@cat:{a}", &options).unwrap().total, 1);
    let prefix = engine.search_prefix("d:", "@cat:{a}", &options).unwrap();
    assert_eq!(prefix.total, 1);
    // The field that was refused finds nothing.
    let refused = engine.search("i", "@n:[0 1]", &options);
    assert!(refused.map_or(0, |found| found.total) == 0);
}

#[test]
fn unicode_and_near_equal_index_names_are_told_apart() {
    let engine = engine();
    let names = ["i", "I", "i ", "ı", "é", "e\u{301}", "日本", "ii"];
    let mut expected = BTreeMap::new();
    for (n, name) in names.iter().enumerate() {
        let field = format!("f{n}");
        let index = IndexDefinition::new(name)
            .prefix(&format!("p{n}:"))
            .field(IndexField::tag(&field));
        engine.create_index(&index).unwrap();
        put(&engine, &format!("p{n}:1"), &[(field.as_str(), "x")]);
        engine.add_alias(&format!("🦊{n}"), name).unwrap();
        expected.insert(n, field);
    }
    for (n, field) in expected {
        let query = format!("@{field}:{{x}}");
        for name in [names[n].to_owned(), format!("🦊{n}")] {
            let found = engine.search(&name, &query, &SearchOptions::new()).unwrap();
            assert_eq!(found.index, names[n]);
            assert_eq!(keys(&found), [format!("p{n}:1")]);
            assert_eq!(engine.definition(&name).unwrap().name, names[n]);
        }
    }
    assert!(engine.search("", "*", &SearchOptions::new()).is_err());
}

#[test]
fn an_engine_restarted_from_a_snapshot_searches_at_once() {
    let first = engine();
    first.create_index(&tagged("i")).unwrap();
    first.alter_index("i", &[IndexField::numeric("n")]).unwrap();
    first.add_alias("live", "i").unwrap();
    for i in 0..20 {
        let n = i.to_string();
        let fields = [("title", "x"), ("cat", "a"), ("n", n.as_str())];
        put(&first, &format!("d:{i:02}"), &fields);
    }
    let options = SearchOptions::new().with_scores().limit(0, 8);
    let page = first
        .search("live", "@cat:{a}", &options.clone().with_page_token())
        .unwrap();
    let mut bytes = Vec::new();
    first.db().snapshot_to(&mut bytes).unwrap();
    let db = Database::new(Config::default());
    db.restore(&bytes[..], &[]).unwrap();
    let again = Rations::over(db);
    assert_eq!(
        again.definition("live").unwrap(),
        first.definition("i").unwrap()
    );
    let prefix = again.search_prefix("d:", "@n:[0 9]", &options).unwrap();
    assert_eq!(prefix.total, 10);
    // A page token of the engine before the restart goes on in the new one.
    let token = page.page_token.unwrap();
    let next = again
        .search("live", "@cat:{a}", &options.after(&token))
        .unwrap();
    let expected: Vec<String> = (8..16).map(|i| format!("d:{i:02}")).collect();
    assert_eq!(keys(&next), expected);
}
