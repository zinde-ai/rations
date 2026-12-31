//! Accent folding across query forms and in the original bytes shown by highlights.

mod common;

use common::{engine, keys, put};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};

fn found(engine: &Rations, query: &str, options: &SearchOptions) -> Vec<String> {
    let page = engine
        .search("i", query, options)
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut keys = keys(&page);
    keys.sort();
    keys
}

#[test]
fn every_kind_of_term_folds_accents() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("title"))
                .field(IndexField::text("plain").no_stem()),
        )
        .unwrap();
    put(
        &engine,
        "a",
        &[("title", "café noir"), ("plain", "café noir")],
    );
    put(
        &engine,
        "b",
        &[("title", "cafe noir"), ("plain", "cafe noir")],
    );
    put(&engine, "c", &[("title", "bistro"), ("plain", "bistro")]);
    put(
        &engine,
        "d",
        &[("title", "noir café"), ("plain", "noir café")],
    );
    put(&engine, "e", &[("title", "CÆSAR"), ("plain", "CÆSAR")]);
    put(&engine, "f", &[("title", "hot æ"), ("plain", "hot ae")]);
    let options = SearchOptions::new();
    for field in ["title", "plain"] {
        for phrase in [r#""cafe noir""#, r#""café noir""#] {
            assert_eq!(
                found(&engine, &format!("@{field}:{phrase}"), &options),
                ["a", "b"]
            );
        }
        for query in ["caf*", "*fé", "*afé*", "%cofé%", "{café}"] {
            let scoped = format!("@{field}:{query}");
            assert_eq!(
                found(&engine, &scoped, &options),
                ["a", "b", "d"],
                "{scoped}"
            );
        }
        // A single ligature expands to the two characters required for a pattern.
        assert_eq!(
            found(&engine, &format!("@{field}:*æ*"), &options),
            ["e", "f"]
        );
        // A decomposed single letter is still too short after its mark is removed.
        assert!(engine
            .search("i", &format!("@{field}:*e\u{301}"), &options)
            .is_err());
        // Folding leaves one edit here, and two in the control.
        assert_eq!(
            found(&engine, &format!("@{field}:%caesor%"), &options),
            ["e"]
        );
        assert!(found(&engine, &format!("@{field}:%caezor%"), &options).is_empty());
        let typed = options.clone().text(TextQuery {
            words: "CAFÉ".to_owned(),
            fields: vec![field.to_owned()],
            ..TextQuery::default()
        });
        assert_eq!(found(&engine, "", &typed), ["a", "b", "d"]);
    }
    engine
        .set_synonym_group("i", "coffee", &["café", "bistro"])
        .unwrap();
    assert_eq!(found(&engine, "cafe", &options), ["a", "b", "c", "d"]);
    assert_eq!(found(&engine, "bistro", &options), ["a", "b", "c", "d"]);
}

#[test]
fn a_highlight_marks_the_word_with_its_accent() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("title")))
        .unwrap();
    for spelling in ["café", "cafe\u{301}"] {
        let value = format!("“{spelling}” noir");
        put(&engine, "coffee", &[("title", &value)]);
        for query in ["cafe", "caf*", "*fe", "*afe*", "%cofe%"] {
            let page = engine
                .search("i", query, &SearchOptions::new().highlight())
                .unwrap();
            assert_eq!(page.total, 1, "{query}: {spelling}");
            let expected = format!("“<b>{spelling}</b>” noir");
            assert_eq!(
                page.documents[0].fields,
                [(b"title".to_vec(), expected.into_bytes())],
                "{query}"
            );
        }
        assert_eq!(
            engine.hash_get("coffee", "title").unwrap().unwrap(),
            value.as_bytes()
        );
    }
}
