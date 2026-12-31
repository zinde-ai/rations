//! Edges of accent folding: changed data, case, other scripts, filter order and custom fields.

mod common;

use std::time::Duration;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Language, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

fn found(engine: &Rations, query: &str) -> Vec<String> {
    let page = engine
        .search("i", query, &SearchOptions::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut keys = keys(&page);
    keys.sort();
    keys
}

fn titles() -> Rations {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("title")))
        .unwrap();
    engine
}

#[test]
fn a_changed_deleted_or_expired_value_leaves_no_folded_word_behind() {
    let engine = titles();
    for key in ["changed", "deleted", "expired"] {
        put(&engine, key, &[("title", "résumés café")]);
    }
    assert_eq!(found(&engine, "resume"), ["changed", "deleted", "expired"]);
    put(&engine, "changed", &[("title", "bistro")]);
    assert!(engine.delete("deleted"));
    assert!(engine.expire("expired", Duration::ZERO));
    for query in ["resume", "résumé", "cafe", "café", "caf*", "%cafe%"] {
        assert!(found(&engine, query).is_empty(), "{query}");
    }
}

#[test]
fn an_index_made_after_the_values_folds_them_too() {
    let engine = engine();
    put(&engine, "a", &[("title", "café")]);
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("title")))
        .unwrap();
    put(&engine, "a", &[("later", "crème")]);
    engine
        .alter_index("i", &[IndexField::text("later")])
        .unwrap();
    assert_eq!(found(&engine, "cafe"), ["a"]);
    assert_eq!(found(&engine, "@later:creme"), ["a"]);
}

#[test]
fn one_query_keeps_the_accents_of_a_spanish_field_and_folds_an_english_one() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("english"))
                .field(IndexField::text("spanish").analyzer("spanish")),
        )
        .unwrap();
    put(&engine, "en", &[("english", "año")]);
    put(&engine, "es", &[("spanish", "año")]);
    assert_eq!(found(&engine, "ano"), ["en"]);
    assert_eq!(found(&engine, "año"), ["en", "es"]);
}

#[test]
fn an_unscoped_query_agrees_across_fields_with_and_without_stems() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("stemmed"))
                .field(IndexField::text("plain").no_stem()),
        )
        .unwrap();
    put(&engine, "s", &[("stemmed", "résumés")]);
    put(&engine, "p", &[("plain", "résumés")]);
    for query in ["resumes", "résumés", "resum*", "*umés"] {
        assert_eq!(found(&engine, query), ["p", "s"], "{query}");
    }
    // Only the field with stems knows the singular.
    assert_eq!(found(&engine, "resume"), ["s"]);
}

#[test]
fn an_unscoped_pattern_counts_characters_after_folding() {
    let engine = titles();
    put(&engine, "a", &[("title", "æ")]);
    assert_eq!(found(&engine, "*æ*"), ["a"]);
    for query in ["*é", "*e\u{301}", "e\u{301}*"] {
        assert!(
            engine.search("i", query, &SearchOptions::new()).is_err(),
            "{query}"
        );
    }
}

#[test]
fn a_word_that_folds_to_a_stopword_is_kept_and_has_its_synonyms() {
    let engine = titles();
    put(&engine, "thé", &[("title", "thé")]);
    put(&engine, "tea", &[("title", "tea")]);
    engine
        .set_synonym_group("i", "tea", &["thé", "tea"])
        .unwrap();
    assert_eq!(found(&engine, "tea"), ["tea", "thé"]);
    assert_eq!(found(&engine, "thé"), ["tea", "thé"]);
}

#[test]
fn other_scripts_stay_distinct_and_invalid_bytes_are_stored() {
    let engine = titles();
    put(&engine, "cyrillic", &[("title", "йод")]);
    put(&engine, "japanese", &[("title", "が")]);
    let value: &[u8] = b"caf\xc3\xa9 \xff";
    engine.hash_set("broken", &[("title", value)]).unwrap();
    assert_eq!(found(&engine, "йод"), ["cyrillic"]);
    assert!(found(&engine, "иод").is_empty());
    assert_eq!(found(&engine, "が"), ["japanese"]);
    assert!(found(&engine, "か").is_empty());
    assert_eq!(engine.hash_get("broken", "title").unwrap().unwrap(), value);
}

#[test]
fn a_very_long_accented_value_is_found_and_every_word_is_marked() {
    let engine = titles();
    let value = "café ".repeat(20_000);
    put(&engine, "long", &[("title", &value)]);
    let page = engine
        .search("i", "cafe", &SearchOptions::new().highlight())
        .unwrap();
    assert_eq!(page.total, 1);
    let expected = "<b>café</b> ".repeat(20_000);
    assert_eq!(
        page.documents[0].fields,
        [(b"title".to_vec(), expected.into_bytes())]
    );
}

#[test]
fn the_place_of_the_filter_decides_whether_an_accented_stopword_is_dropped() {
    let terms = |filters: Vec<Filter>| {
        AnalyzerDef {
            tokenizer: Tokenizer::Standard,
            filters,
        }
        .analyze("THÉ".as_bytes())
        .unwrap()
        .into_iter()
        .map(|term| term.text)
        .collect::<Vec<_>>()
    };
    let stopwords = Filter::Stopwords(Language::English);
    let kept = terms(vec![Filter::Lowercase, stopwords, Filter::FoldAccents]);
    assert_eq!(kept, [b"the"]);
    let dropped = terms(vec![Filter::Lowercase, Filter::FoldAccents, stopwords]);
    assert!(dropped.is_empty());
}

#[test]
fn custom_fields_match_and_mark_the_original_spelling() {
    let engine = engine();
    let words = AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![Filter::Lowercase, Filter::FoldAccents],
    };
    engine
        .create_index(
            &IndexDefinition::new("i")
                .analyzer("folded", words)
                .field(IndexField::text("title").analyzer("folded")),
        )
        .unwrap();
    put(&engine, "a", &[("title", "Œuvre Straße")]);
    for query in [
        "oeuvre strasse",
        "œuvre straße",
        "oeu*",
        "*asse",
        "%strase%",
    ] {
        let page = engine
            .search("i", query, &SearchOptions::new().highlight())
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(page.total, 1, "{query}");
        let shown = String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap();
        assert!(
            shown.contains("<b>Œuvre</b>") || shown.contains("<b>Straße</b>"),
            "{query}: {shown}"
        );
    }
}
