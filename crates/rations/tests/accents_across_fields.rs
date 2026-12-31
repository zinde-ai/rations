//! Accent folding where it meets scores over several fields and grams of more than one letter.

mod common;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, SearchOptions};

#[test]
fn a_word_in_fields_with_and_without_accents_counts_once_in_a_score() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("en"))
        .field(IndexField::text("es").analyzer("spanish"));
    engine.create_index(&index).unwrap();
    put(&engine, "both", &[("en", "café"), ("es", "café")]);
    put(&engine, "other", &[("en", "tea"), ("es", "té")]);
    let score = |query| {
        let options = SearchOptions::new().with_scores();
        let page = engine.search("i", query, &options).unwrap();
        assert_eq!(keys(&page), ["both"], "{query}");
        page.documents[0].score
    };
    // Written without the accent, both fields look for the same word.
    assert_eq!(score("café"), score("cafe"));
    for pattern in ["café*", "caf*"] {
        assert_eq!(score(pattern), score("cafe*"), "{pattern}");
    }
}

#[test]
fn grams_of_any_size_find_a_letter_written_as_two() {
    for tokenizer in [
        Tokenizer::Ngram { min: 2, max: 3 },
        Tokenizer::EdgeNgram { min: 2, max: 6 },
    ] {
        for filters in [
            vec![Filter::FoldAccents],
            vec![
                Filter::Lowercase,
                Filter::EnglishStopwords,
                Filter::FoldAccents,
            ],
        ] {
            let engine = engine();
            let definition = AnalyzerDef {
                tokenizer: tokenizer.clone(),
                filters,
            };
            let index = IndexDefinition::new("i")
                .analyzer("parts", definition)
                .field(IndexField::text("street").analyzer("parts"));
            engine.create_index(&index).unwrap();
            put(&engine, "sharp", &[("street", "straße")]);
            put(&engine, "plain", &[("street", "strasse")]);
            for query in ["strasse", "straße"] {
                let page = engine.search("i", query, &SearchOptions::new()).unwrap();
                let mut found = keys(&page);
                found.sort();
                assert_eq!(found, ["plain", "sharp"], "{tokenizer:?}: {query}");
            }
        }
    }
}

/// Which of `values` a query finds in a gram field with the usual order of the filters.
fn found_in_grams(tokenizer: &Tokenizer, values: &[&str], query: &str) -> Vec<String> {
    let engine = engine();
    let definition = AnalyzerDef {
        tokenizer: tokenizer.clone(),
        filters: vec![
            Filter::Lowercase,
            Filter::EnglishStopwords,
            Filter::FoldAccents,
        ],
    };
    let index = IndexDefinition::new("i")
        .analyzer("parts", definition)
        .field(IndexField::text("name").analyzer("parts"));
    engine.create_index(&index).unwrap();
    for value in values {
        put(&engine, value, &[("name", value)]);
    }
    let page = engine.search("i", query, &SearchOptions::new()).unwrap();
    let mut found: Vec<String> = keys(&page).iter().map(ToString::to_string).collect();
    found.sort();
    found
}

#[test]
fn grams_are_checked_against_the_stopwords_before_they_are_folded() {
    for tokenizer in [
        Tokenizer::Ngram { min: 2, max: 3 },
        Tokenizer::Ngram { min: 3, max: 3 },
        Tokenizer::EdgeNgram { min: 2, max: 6 },
        Tokenizer::EdgeNgram { min: 3, max: 5 },
    ] {
        let values = ["thé", "the", "other", "think"];
        for query in ["thé", "THÉ", "the\u{301}"] {
            let found = found_in_grams(&tokenizer, &values, query);
            assert_eq!(found, ["thé"], "{tokenizer:?}: {query}");
        }
    }
}

#[test]
fn a_stopword_inside_a_longer_word_does_not_part_its_spellings() {
    for tokenizer in [
        Tokenizer::Ngram { min: 2, max: 3 },
        Tokenizer::Ngram { min: 3, max: 3 },
        Tokenizer::EdgeNgram { min: 2, max: 4 },
        Tokenizer::EdgeNgram { min: 3, max: 5 },
    ] {
        for query in ["théatre", "theatre", "the\u{301}atre"] {
            let found = found_in_grams(&tokenizer, &["théatre", "theatre", "other"], query);
            assert_eq!(found, ["theatre", "théatre"], "{tokenizer:?}: {query}");
        }
    }
    // The only gram of the word is one that its accent kept.
    let only = Tokenizer::EdgeNgram { min: 3, max: 3 };
    assert_eq!(
        found_in_grams(&only, &["théatre", "tea"], "théatre"),
        ["théatre"]
    );
}
