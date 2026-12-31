//! How many terms a very long word makes on a gram field: those of its first 256 characters, in
//! a stored value and in a query word. The tests count terms and measure no time.

mod common;

use common::{engine, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::score::Explain;

/// The characters of a word that are cut into grams.
const LIMIT: usize = 256;
/// The shortest lengths come first, so that a missing limit fails before 1 MB is cut.
const LENGTHS: [usize; 3] = [LIMIT + 1, 10_000, 1_000_000];

const NGRAM: Tokenizer = Tokenizer::Ngram { min: 1, max: 15 };
const EDGE: Tokenizer = Tokenizer::EdgeNgram { min: 1, max: 15 };

fn def(tokenizer: Tokenizer, filters: &[Filter]) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    }
}

/// 256 characters: `walked`, which has a stem, and 250 that are all different. No gram comes
/// twice.
fn head() -> String {
    let different = (0..250).map(|n| char::from_u32(0x4e00 + n).unwrap());
    let head: String = "walked".chars().chain(different).collect();
    assert_eq!(head.chars().count(), LIMIT);
    head
}

/// `head` and as many `z` as make it `chars` characters long.
fn long(head: &str, chars: usize) -> String {
    format!("{head}{}", "z".repeat(chars - head.chars().count()))
}

fn texts(definition: &AnalyzerDef, value: &str) -> Vec<Vec<u8>> {
    let terms = definition.analyze(value.as_bytes()).unwrap();
    terms.into_iter().map(|term| term.text).collect()
}

fn own(definition: AnalyzerDef) -> Rations {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .analyzer("own", definition)
        .field(IndexField::text("t").analyzer("own"));
    engine.create_index(&index).unwrap();
    engine
}

fn leaves(explain: &Explain, out: &mut Vec<String>) {
    if explain.children.is_empty() {
        out.push(explain.text.clone());
    }
    for child in &explain.children {
        leaves(child, out);
    }
}

/// The terms that `query` looks for in the record `d`, one line for each, as the explanation of
/// its score lists them.
fn asked(engine: &Rations, query: &str, options: &SearchOptions) -> Vec<String> {
    let page = engine
        .search("i", query, &options.clone().explain_score())
        .unwrap();
    let chars = query.chars().count();
    assert_eq!(
        page.documents.len(),
        1,
        "a query word of {chars} characters"
    );
    let mut lines = Vec::new();
    leaves(page.documents[0].explanation.as_ref().unwrap(), &mut lines);
    lines
}

#[test]
fn a_stored_word_makes_the_terms_of_its_first_256_characters() {
    let ascii = "a".repeat(LIMIT);
    for (tokenizer, count) in [(NGRAM, 3_735), (EDGE, 15)] {
        let plain = def(tokenizer.clone(), &[]);
        assert_eq!(texts(&plain, &ascii).len(), count, "{tokenizer:?}");
        for chars in LENGTHS {
            let made = texts(&plain, &"a".repeat(chars)).len();
            assert_eq!(made, count, "{tokenizer:?} of {chars} characters");
        }
        // The same terms, and not only as many; with filters too.
        for filters in [
            vec![],
            vec![Filter::Lowercase, Filter::EnglishStem],
            vec![Filter::EnglishStopwords],
        ] {
            let definition = def(tokenizer.clone(), &filters);
            let short = texts(&definition, &head());
            for chars in LENGTHS {
                assert!(
                    texts(&definition, &long(&head(), chars)) == short,
                    "{definition:?} of {chars} characters"
                );
            }
        }
    }
}

#[test]
fn a_query_word_looks_for_the_terms_of_its_first_256_characters() {
    let plain = SearchOptions::new();
    let verbatim = SearchOptions::new().verbatim();
    let stem = [Filter::Lowercase, Filter::EnglishStem];
    let stop = [Filter::EnglishStopwords, Filter::EnglishStem];
    for (tokenizer, filters, options, least) in [
        // Only the grams of the largest size.
        (NGRAM, &[][..], &plain, 242),
        (NGRAM, &stem, &verbatim, 242),
        // Every gram, for its stem.
        (NGRAM, &stem, &plain, 3_735),
        (NGRAM, &stop, &plain, 3_700),
        (EDGE, &[], &plain, 1),
        (EDGE, &stem, &plain, 15),
    ] {
        let engine = own(def(tokenizer.clone(), filters));
        put(&engine, "d", &[("t", &head())]);
        let short = asked(&engine, &head(), options);
        assert!(
            short.len() >= least,
            "{tokenizer:?} {filters:?}: {} terms",
            short.len()
        );
        for chars in LENGTHS {
            // The record has only the first 256 characters: one more term, and it is not found.
            assert!(
                asked(&engine, &long(&head(), chars), options) == short,
                "{tokenizer:?} {filters:?} of {chars} characters"
            );
        }
    }
}
