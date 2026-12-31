//! Edges of the limit of a reply: below it, a query gives exactly what it gives without one, and
//! a key listing counts bytes of the keys that live.

use std::thread::sleep;
use std::time::Duration;

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::parts::QueryParts;
use rations::query::{filter::Filter, Order, Query, ScoreSpec};
use rations::schema::{Schema, TagOptions};
use rations::Error;

fn items() -> Collection {
    let db = Database::new(Config::default());
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new().numeric("n").tag("body", words);
    let c = db.create_collection("items", schema).expect("create");
    for i in 0..150 {
        let body = "fox ".repeat(1 + i % 5);
        let n = (i % 7).to_string();
        let mut fields: Vec<(&str, &[u8])> = vec![("body", body.as_bytes())];
        // Some records have no sort value.
        if i % 4 != 0 {
            fields.push(("n", n.as_bytes()));
        }
        c.insert(&format!("ключ-🦊-{i:03}"), &fields)
            .expect("insert");
    }
    c.insert("", &[("body", b"fox")]).expect("empty key");
    c
}

/// `Data.Query` on one pod takes the way through a part and a merge when a limit is set.
#[test]
fn a_part_merged_within_the_limit_equals_the_query() {
    let c = items();
    let scored = || {
        Query::new()
            .filter(Filter::eq("body", "fox"))
            .scored(ScoreSpec::new([("body", 1.0)]))
    };
    for query in [
        Query::new(),
        Query::new().offset(7),
        Query::new().offset(7).limit(9),
        Query::new().offset(500).limit(9),
        Query::new().offset(usize::MAX).limit(usize::MAX),
        Query::new().limit(0),
        Query::new().count_only(),
        Query::new().keys_only().offset(3).limit(10),
        Query::new().fields(["n", "no such field"]).limit(10),
        Query::new().sort_by("n", Order::Asc),
        Query::new().sort_by("n", Order::Desc).offset(100).limit(30),
        Query::new().sort_by("n", Order::Desc).offset(usize::MAX),
        Query::new().sort_by_key().offset(2).limit(5),
        scored(),
        scored().offset(3).limit(11).fields(["n"]),
        scored().sort_by("n", Order::Asc).limit(30),
    ] {
        let expected = c.query(&query).expect("query");
        let part = c.query_parts_within(&query, usize::MAX - 1).expect("part");
        let merged = QueryParts::merge_within([part], &query, usize::MAX - 1).expect("merge");
        // What `Data.Query` answers with: not the position.
        assert_eq!(merged.total, expected.total, "{query:?}");
        assert!(merged.rows == expected.rows, "rows differ for {query:?}");
    }
}

#[test]
fn a_page_after_a_position_stops_at_its_bytes_too() {
    let c = items();
    let first = Query::new().sort_by("n", Order::Asc).limit(20);
    let position = c.query(&first).expect("query").position.expect("position");
    let next = first.after(position);
    let whole = c.query_parts(&next).expect("part").encode();
    let bytes = whole.len() - 21;
    let fits = c.query_parts_within(&next, bytes).expect("fits");
    assert_eq!(fits.encode(), whole);
    assert!(matches!(
        c.query_parts_within(&next, bytes - 1),
        Err(Error::ReplyTooLarge(_))
    ));
}

#[test]
fn keys_are_counted_by_their_bytes_and_only_while_they_live() {
    let db = Database::new(Config {
        shards_per_collection: 1.try_into().expect("one"),
        ..Config::default()
    });
    let c = db.create_collection("c", Schema::new()).expect("create");
    c.insert("", &[]).expect("insert");
    c.insert("é🦊", &[]).expect("insert");
    c.insert_with_ttl(&"x".repeat(1000), &[], Duration::from_millis(1))
        .expect("insert");
    sleep(Duration::from_millis(20));
    let found = c.matching_keys_within(0, |_| true, 6).expect("fits");
    assert_eq!(found.len(), 2);
    assert!(c.matching_keys_within(0, |_| true, 5).is_err());
    assert!(c.matching_keys_within(0, |_| false, 0).is_ok());
    assert!(c.matching_keys_within(99, |_| true, 0).is_ok());
}
