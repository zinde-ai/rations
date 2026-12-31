//! Folded grams through search, including the fallback when the largest grams are ambiguous.

mod common;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, SearchOptions};

#[test]
fn folded_letters_in_grams() {
    let engine = engine();
    let prefixes = AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 1, max: 3 },
        filters: vec![Filter::FoldAccents],
    };
    // The word is cut after its letters are folded: it has the prefixes of `ssx`.
    let shorter = prefixes.analyze("ßx".as_bytes()).unwrap();
    assert!(shorter.iter().any(|term| term.text == b"ssx"));
    assert!(shorter.iter().any(|term| term.text == b"s"));
    let index = IndexDefinition::new("i")
        .analyzer(
            "letters",
            AnalyzerDef {
                tokenizer: Tokenizer::Ngram { min: 1, max: 1 },
                filters: vec![Filter::FoldAccents],
            },
        )
        .analyzer("prefixes", prefixes)
        .field(IndexField::text("street").analyzer("letters"))
        .field(IndexField::text("prefix").analyzer("prefixes"));
    engine.create_index(&index).unwrap();
    put(&engine, "street", &[("street", "straße")]);
    put(&engine, "false", &[("prefix", "ßx")]);
    put(&engine, "exact", &[("prefix", "ssxy")]);
    let find = |query| {
        let mut found = keys(&engine.search("i", query, &SearchOptions::new()).unwrap());
        found.sort();
        found
    };
    assert_eq!(find("@street:strasse"), ["street"]);
    assert_eq!(find("@street:straße"), ["street"]);
    // `ßx` is `ssx`, which is as far as the prefixes of the query go.
    assert_eq!(find("@prefix:ssxy"), ["exact", "false"]);
}
