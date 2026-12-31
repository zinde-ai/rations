//! A query part and a key listing above a limit in bytes fail; below it they are as without one.

use std::num::NonZeroUsize;
use std::ops::Bound;

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::{filter::Filter, Order, Query, ScoreSpec};
use rations::schema::{Schema, TagOptions};
use rations::{Error, Number};

/// The bytes of encoded parts before their rows: magic, kind, total and count.
const HEAD: usize = 21;

fn items() -> Collection {
    items_in(Config::default())
}

fn items_in(config: Config) -> Collection {
    let db = Database::new(config);
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new().numeric("n").tag("body", words);
    let c = db.create_collection("items", schema).expect("create");
    for i in 0..300 {
        let body = "fox ".repeat(1 + i % 11);
        let n = (i % 7).to_string();
        c.insert(
            &format!("k{i:03}"),
            &[("n", n.as_bytes()), ("body", body.as_bytes())],
        )
        .expect("insert");
    }
    c
}

#[test]
fn a_query_stops_at_its_bytes() {
    let c = items();
    // One shard that copies more than one chunk of rows.
    let one = items_in(Config {
        shards_per_collection: NonZeroUsize::MIN,
        ..Config::default()
    });
    let scored = || {
        Query::new()
            .filter(Filter::eq("body", "fox"))
            .scored(ScoreSpec::new([("body", 1.0)]))
    };
    let explained = Query::new()
        .filter(Filter::eq("body", "fox"))
        .scored(ScoreSpec::new([("body", 1.0)]).explain());
    // The should part matches only some of the records.
    let [zero, three] = [0.0, 3.0].map(|n| Bound::Included(Number::new(n).expect("finite")));
    let low = Filter::range("n", zero, three);
    let should = Filter::and([Filter::eq("body", "fox"), low]).optional();
    let should = Filter::and([Filter::eq("body", "fox"), should]);
    let optional = |spec| Query::new().filter(should.clone()).scored(spec);
    let spec = || ScoreSpec::new([("body", 1.0)]);
    for query in [
        Query::new(),
        Query::new().limit(40),
        Query::new().offset(20).limit(40).keys_only(),
        Query::new().sort_by("n", Order::Asc),
        Query::new().sort_by("n", Order::Desc).limit(40),
        Query::new()
            .sort_by("body", Order::Asc)
            .limit(40)
            .keys_only(),
        Query::new().sort_by_key().limit(40).fields(["n"]),
        scored(),
        scored().limit(40),
        scored().offset(3).limit(40).keys_only(),
        scored().sort_by("n", Order::Asc).limit(40),
        explained.clone(),
        explained.limit(40).fields(["body"]),
        optional(spec()),
        optional(spec().explain()),
        optional(spec().explain()).sort_by("n", Order::Asc),
    ] {
        for c in [&c, &one] {
            let whole = c.query_parts(&query).expect("parts").encode();
            // Every row of these takes bytes, and nothing else does.
            let bytes = whole.len() - HEAD;
            let fits = c.query_parts_within(&query, bytes).expect("fits");
            assert_eq!(fits.encode(), whole, "{query:?}");
            let over = c.query_parts_within(&query, bytes - 1);
            assert!(
                matches!(over, Err(Error::ReplyTooLarge(n)) if n == bytes - 1),
                "{query:?}: {over:?}"
            );
        }
    }
    // Nothing to return fits in any limit.
    assert!(c.query_parts_within(&Query::new().count_only(), 0).is_ok());
}

/// A record the score tree does not recognise has no explanation: none is counted for it before
/// the rows are copied.
#[test]
fn a_large_page_without_explanations_is_not_refused() {
    let db = Database::new(Config::default());
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new().tag("title", words.clone()).tag("body", words);
    let c = db.create_collection("c", schema).expect("create");
    for i in 0..1500 {
        c.insert(&format!("k{i:04}"), &[("title", b"dog"), ("body", b"fox")])
            .expect("insert");
    }
    let ranked = Query::new()
        .filter(Filter::eq("body", "fox"))
        .scored(ScoreSpec::new([("title", 1.0)]).explain());
    for query in [ranked.clone(), ranked.sort_by("title", Order::Asc)] {
        let whole = c.query_parts(&query).expect("parts").encode();
        let within = c.query_parts_within(&query, whole.len() - HEAD);
        assert_eq!(within.expect("fits").encode(), whole, "{query:?}");
    }
}
