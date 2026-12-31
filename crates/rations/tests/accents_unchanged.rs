//! Search and value boundaries for accent folding.

mod common;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Reduce, SearchOptions};
use rations::expr::Val;
use rations::query::Order;

#[test]
fn other_languages_keep_their_accents() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .analyzer(
                    "lower_only",
                    AnalyzerDef {
                        tokenizer: Tokenizer::Standard,
                        filters: vec![Filter::Lowercase],
                    },
                )
                .field(IndexField::text("es").analyzer("spanish"))
                .field(IndexField::text("tr").analyzer("turkish"))
                .field(IndexField::text("custom").analyzer("lower_only")),
        )
        .unwrap();
    put(
        &engine,
        "a",
        &[("es", "año"), ("tr", "şişli"), ("custom", "CAFÉ")],
    );
    let search = |query| keys(&engine.search("i", query, &SearchOptions::new()).unwrap());
    for (plain, accented) in [
        ("@es:ano", "@es:año"),
        ("@tr:sisli", "@tr:şişli"),
        ("@custom:cafe", "@custom:café"),
    ] {
        assert!(search(plain).is_empty(), "{plain}");
        assert_eq!(search(accented), ["a"], "{accented}");
    }
}

#[test]
fn accents_stay_in_values() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("title").sortable())
                .field(IndexField::tag("kind"))
                .field(IndexField::text("code").analyzer("keyword")),
        )
        .unwrap();
    for (key, text) in [("a", "café"), ("z", "cafe")] {
        put(
            &engine,
            key,
            &[("title", text), ("kind", text), ("code", text)],
        );
        assert_eq!(
            engine.hash_get(key, "title").unwrap().unwrap(),
            text.as_bytes()
        );
    }
    let search = |q| keys(&engine.search("i", q, &SearchOptions::new()).unwrap());
    for query in ["@kind:{café}", "@code:café"] {
        assert_eq!(search(query), ["a"]);
    }
    for query in ["@kind:{cafe}", "@code:cafe"] {
        assert_eq!(search(query), ["z"]);
    }
    let sorted = engine
        .search("i", "*", &SearchOptions::new().sort_by("title", Order::Asc))
        .unwrap();
    assert_eq!(keys(&sorted), ["z", "a"]);
    let groups = AggregateOptions::new().group_by(&["@title"], &[Reduce::count()]);
    assert_eq!(engine.aggregate("i", "*", &groups).unwrap().rows.len(), 2);

    let terms = AggregateOptions::new().apply("matched_terms()", "terms");
    let matched = |query| {
        let rows = engine.aggregate("i", query, &terms).unwrap().rows;
        rows.into_iter()
            .map(|row| row.into_iter().find(|(name, _)| name == "terms").unwrap().1)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        matched("@title:{café} @kind:{café}"),
        [Val::List(vec!["café".as_bytes().to_vec()])]
    );
    let text_only = matched("@title:{café}");
    assert!(!text_only.is_empty());
    assert!(text_only.iter().all(|value| matches!(value, Val::Nil)));
}
