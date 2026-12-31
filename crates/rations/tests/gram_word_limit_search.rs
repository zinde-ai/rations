//! What is found of a word around the limit of 256 characters on a gram field.

mod common;

use std::collections::BTreeSet;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

const LIMIT: usize = 256;
const NONE: [&str; 0] = [];

fn ngram(min: u32, max: u32) -> Tokenizer {
    Tokenizer::Ngram { min, max }
}

fn own(tokenizer: Tokenizer, filters: &[Filter]) -> Rations {
    let engine = engine();
    let definition = AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    };
    let index = IndexDefinition::new("i")
        .analyzer("own", definition)
        .field(IndexField::text("t").analyzer("own"));
    engine.create_index(&index).unwrap();
    engine
}

fn found(engine: &Rations, query: &str) -> Vec<String> {
    let page = engine
        .search("i", query, &SearchOptions::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut keys = keys(&page);
    keys.sort();
    keys
}

/// `count` characters that are all different, from `first` on.
fn different(first: u32, count: usize) -> String {
    let chars: String = (first..).filter_map(char::from_u32).take(count).collect();
    assert_eq!(chars.chars().count(), count);
    chars
}

/// 256 different characters of three bytes each.
fn head() -> String {
    different(0x4e00, LIMIT)
}

fn slice(word: &str, from: usize, size: usize) -> String {
    word.chars().skip(from).take(size).collect()
}

#[test]
fn a_word_of_256_characters_is_found_by_all_its_grams() {
    let engine = own(ngram(1, 15), &[]);
    put(&engine, "at", &[("t", &head())]);
    put(&engine, "other", &[("t", "sea")]);
    for size in 1..=15 {
        for from in 0..=LIMIT - size {
            let gram = slice(&head(), from, size);
            assert_eq!(found(&engine, &gram), ["at"], "{size} from {from}");
        }
    }
    assert_eq!(found(&engine, &head()), ["at"]);
}

#[test]
fn a_longer_word_is_found_by_the_grams_of_its_first_256_characters_only() {
    // One character over the limit, and many.
    for over in [1, 2, 20_000] {
        let engine = own(ngram(1, 15), &[Filter::Lowercase]);
        let word = head() + &different(0x10000, over);
        put(&engine, "over", &[("t", &word)]);
        for size in 1..=15 {
            for from in [0, 1, 100, LIMIT - size] {
                let gram = slice(&word, from, size);
                assert_eq!(
                    found(&engine, &gram),
                    ["over"],
                    "{over}: {size} from {from}"
                );
            }
            // The last character of the gram is the first one over the limit.
            let gram = slice(&word, LIMIT + 1 - size, size);
            assert_eq!(found(&engine, &gram), NONE, "{over}: {size} at the limit");
        }
        let end = slice(&word, LIMIT + over - 1, 1);
        assert_eq!(found(&engine, &end), NONE, "{over}: the last character");
    }
}

#[test]
fn a_longer_query_word_asks_for_its_first_256_characters_only() {
    // With a stem filter every gram is looked for, and not only the largest.
    for filters in [&[][..], &[Filter::Lowercase, Filter::EnglishStem]] {
        let engine = own(ngram(1, 15), filters);
        let head = "walked".to_owned() + &different(0x4e00, LIMIT - 6);
        put(&engine, "at", &[("t", &head)]);
        put(&engine, "rest", &[("t", &format!("{head}rest"))]);
        put(
            &engine,
            "long",
            &[("t", &(head.clone() + &"y".repeat(20_000)))],
        );
        // One gram of the first 256 characters is missing: the last, the first, one inside.
        let last = slice(&head, 0, LIMIT - 1);
        put(&engine, "last", &[("t", &last)]);
        put(&engine, "changed", &[("t", &format!("{last}\u{e9}rest"))]);
        put(
            &engine,
            "first",
            &[("t", &format!("{}rest", slice(&head, 1, LIMIT)))],
        );
        let inside = format!("{}q{}", slice(&head, 0, 99), slice(&head, 100, LIMIT));
        put(&engine, "inside", &[("t", &inside)]);
        for rest in ["x", "other", &"z".repeat(20_000)] {
            let query = format!("{head}{rest}");
            let chars = rest.len();
            assert_eq!(
                found(&engine, &query),
                ["at", "long", "rest"],
                "{chars} more"
            );
            assert_eq!(
                found(&engine, &format!("-{query}")),
                ["changed", "first", "inside", "last"],
                "not, {chars} more"
            );
        }
        assert_eq!(found(&engine, &head), ["at", "long", "rest"]);
    }
}

/// `edge_ngram` with the largest size: the last character that can be asked for is far below the
/// limit, so a long word is found as before.
#[test]
fn the_start_of_a_long_word_is_found_with_edge_ngram() {
    let engine = own(Tokenizer::EdgeNgram { min: 1, max: 15 }, &[]);
    put(&engine, "d", &[("t", &(head() + "rest"))]);
    for size in 1..=15 {
        assert_eq!(found(&engine, &slice(&head(), 0, size)), ["d"]);
    }
    assert_eq!(found(&engine, &(head() + "other")), ["d"]);
    assert_eq!(found(&engine, "rest"), NONE);
}

#[test]
fn the_limit_counts_characters_and_not_bytes() {
    // Two, three and four bytes for each character.
    for (first, bytes) in [(0x400, 2), (0x4e00, 3), (0x10000, 4)] {
        let engine = own(ngram(1, 3), &[]);
        let at = different(first, LIMIT);
        assert_eq!(at.len(), LIMIT * bytes);
        put(&engine, "at", &[("t", &at)]);
        put(&engine, "over", &[("t", &format!("{at}xyz"))]);
        let end = slice(&at, LIMIT - 3, 3);
        assert_eq!(found(&engine, &end), ["at", "over"], "{bytes} bytes");
        assert_eq!(found(&engine, "x"), NONE, "{bytes} bytes");
        let across = format!("{}x", slice(&at, LIMIT - 2, 2));
        assert_eq!(found(&engine, &across), NONE, "{bytes} bytes");
    }
}

/// The characters are counted before lower case makes two of `İ`, and after an escape is undone.
#[test]
fn the_characters_of_the_word_itself_are_counted() {
    let engine = own(ngram(1, 1), &[Filter::Lowercase]);
    let dotted = "\u{130}".repeat(LIMIT - 1);
    put(&engine, "dotted", &[("t", &format!("{dotted}yz"))]);
    let escaped = format!("a\\-{}", "b".repeat(LIMIT - 3));
    put(&engine, "escaped", &[("t", &format!("{escaped}yz"))]);
    assert_eq!(found(&engine, "y"), ["dotted", "escaped"]);
    assert_eq!(found(&engine, "z"), NONE);
}

#[test]
fn each_word_of_a_value_has_its_own_limit() {
    let engine = own(ngram(1, 15), &[Filter::Lowercase]);
    let long = head() + &"z".repeat(20_000);
    let value = format!("before {long} harbour {long}, {}end", different(0x400, 253));
    put(&engine, "d", &[("t", &value)]);
    // Read back whole.
    let stored = engine.hash_get("d", "t").unwrap().unwrap();
    assert!(stored == value.as_bytes(), "{} bytes", stored.len());
    for word in ["before", "harbour", "end", &slice(&head(), 250, 6)] {
        assert_eq!(found(&engine, word), ["d"], "{word}");
    }
    assert_eq!(found(&engine, "z"), NONE);
    // Each word of a query as well.
    let other = head() + &"q".repeat(300);
    assert_eq!(found(&engine, &format!("{other} harbour")), ["d"]);
    assert_eq!(found(&engine, &format!("{other} missing")), NONE);
    // Nothing of the long word stays when the value is replaced.
    put(&engine, "d", &[("t", "short")]);
    assert_eq!(found(&engine, &slice(&head(), 0, 3)), NONE);
    assert_eq!(found(&engine, "short"), ["d"]);
}

/// The terms of a cut word keep the place of the whole word, and a highlight marks all of it.
#[test]
fn a_cut_word_keeps_its_place_and_is_marked_whole() {
    let definition = AnalyzerDef {
        tokenizer: ngram(1, 15),
        filters: vec![],
    };
    let word = "a".repeat(1_000);
    let terms = definition.analyze(format!("{word} b").as_bytes()).unwrap();
    let places: BTreeSet<_> = terms.iter().map(|t| (t.position, t.start, t.end)).collect();
    assert_eq!(Vec::from_iter(places), [(0, 0, 1_000), (1, 1_001, 1_002)]);
    assert_eq!(terms.len(), 3_735 + 1);

    let engine = own(ngram(1, 15), &[]);
    let word = head() + "rest";
    put(&engine, "d", &[("t", &format!("a {word} b"))]);
    let marked = |query: &str| {
        let options = SearchOptions::new().highlight();
        let page = engine.search("i", query, &options).unwrap();
        assert_eq!(page.documents.len(), 1);
        let fields = &page.documents[0].fields;
        let (_, text) = fields.iter().find(|(name, _)| name == b"t").unwrap();
        String::from_utf8(text.clone()).unwrap()
    };
    let whole = format!("a <b>{word}</b> b");
    assert_eq!(marked(&slice(&word, 250, 6)), whole);
    assert_eq!(marked(&(head() + "other")), whole);
}

/// A bad byte anywhere in a word leaves it without grams, also after the limit.
#[test]
fn a_word_with_a_bad_byte_after_the_limit_has_no_grams() {
    let engine = own(ngram(1, 15), &[]);
    let mut value = head().into_bytes();
    value.extend_from_slice(b"rest\xff sea");
    engine.hash_set("d", &[("t", &value)]).unwrap();
    assert_eq!(found(&engine, &slice(&head(), 0, 3)), NONE);
    assert_eq!(found(&engine, "sea"), ["d"]);
    assert_eq!(engine.hash_get("d", "t").unwrap().unwrap(), value);
}
