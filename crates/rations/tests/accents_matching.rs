//! Accent-insensitive matching and filter order for the built-in analyzers.

mod common;

use common::{engine, keys, put};
use rations::analyzer::Analyzer;
use rations::engine::{IndexDefinition, IndexField, SearchOptions};

#[test]
fn accents_make_no_difference_in_english() {
    let spellings = ["cafe", "café", "CAFÉ", "cafe\u{301}"];
    for analyzer in ["english", "standard"] {
        let engine = engine();
        engine
            .create_index(
                &IndexDefinition::new("i").field(IndexField::text("title").analyzer(analyzer)),
            )
            .unwrap();
        for (key, spelling) in ["a", "b", "c", "d"].into_iter().zip(spellings) {
            put(&engine, key, &[("title", spelling)]);
        }
        put(&engine, "other", &[("title", "cafeteria")]);
        for query in spellings {
            let page = engine.search("i", query, &SearchOptions::new()).unwrap();
            let mut found = keys(&page);
            found.sort();
            assert_eq!(found, ["a", "b", "c", "d"], "{analyzer}: {query}");
        }
        if analyzer == "english" {
            put(&engine, "cv", &[("title", "résumés")]);
            put(&engine, "tea", &[("title", "thé")]);
            put(&engine, "article", &[("title", "the")]);
            for (query, expected) in [("resume", "cv"), ("thé", "tea")] {
                let page = engine.search("i", query, &SearchOptions::new()).unwrap();
                assert_eq!(keys(&page), [expected], "{query}");
            }
        }
    }
}

#[test]
fn accents_are_folded_after_the_stopwords() {
    let terms = Analyzer::English.analyze("THE thé RÉSUMÉS".as_bytes());
    let words: Vec<_> = terms.iter().map(|term| term.text.as_slice()).collect();
    // `the` has no stem: English stems words of four bytes and more, after folding.
    assert_eq!(words, [b"the".as_slice(), b"resumes", b"+resum"]);
    assert_eq!((terms[0].position, terms[0].start, terms[0].end), (0, 4, 8));
}
