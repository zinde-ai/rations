//! `Rations::analyze` where `features_analyze` does not look: its terms are those an index
//! stores, also after an added field, a snapshot and the write log; the ranges and the limit
//! count the bytes of the given text; and a name follows its index.

mod common;

use std::fs;
use std::num::NonZeroUsize;

use common::engine;
use rations::analyzer::{
    Analyzer, AnalyzerDef, AnalyzerRef, Filter, Term, Tokenizer, BUILTIN_NAMES, MAX_ANALYZE_LEN,
};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};

fn def(tokenizer: Tokenizer, filters: &[Filter]) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    }
}

/// One custom analyzer for each tokenizer.
fn custom() -> Vec<(&'static str, AnalyzerDef)> {
    let every = [
        Filter::Lowercase,
        Filter::EnglishStopwords,
        Filter::EnglishStem,
    ];
    let split = Tokenizer::RegexSplit {
        pattern: "[-_ ]+".to_owned(),
    };
    let capture = Tokenizer::RegexCapture {
        pattern: r"(\w+)@(\w+)".to_owned(),
        group: 2,
    };
    vec![
        // Unlike the built-in one it keeps the case, so it drops and stems other words.
        ("words", def(Tokenizer::Standard, &every[1..])),
        ("whole", def(Tokenizer::Keyword, &every)),
        ("grams", def(Tokenizer::Ngram { min: 2, max: 3 }, &every)),
        (
            "starts",
            def(Tokenizer::EdgeNgram { min: 1, max: 4 }, &every[..1]),
        ),
        ("pieces", def(split, &every)),
        ("domains", def(capture, &[])),
    ]
}

fn builtin(name: &str) -> AnalyzerRef {
    AnalyzerRef::Builtin(name.to_owned())
}

fn of_index(index: &str, name: &str) -> AnalyzerRef {
    AnalyzerRef::Index {
        index: index.to_owned(),
        name: name.to_owned(),
    }
}

fn texts(terms: &[Term]) -> Vec<&[u8]> {
    terms.iter().map(|term| term.text.as_slice()).collect()
}

fn config(dir: Option<std::path::PathBuf>, log_enabled: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: dir,
        snapshot_interval: None,
        log_enabled,
        ..Config::default()
    }
}

/// Every form gives the terms of the definition itself, and they are the ones the index holds for
/// a field with that analyzer: in the engine that made the index, in one that loaded its
/// snapshot, and in one that followed its write log.
#[test]
fn every_form_gives_the_terms_the_index_stores() {
    // Stopwords, stems, an escaped separator, invalid UTF-8, and capitals whose lower case has
    // another length or depends on what follows.
    let text = [
        "The Running caf\u{e9}s of \u{130}x \u{391}\u{3a3} a\\-b AB-12_x ".as_bytes(),
        b"\xff\xfeBad joe@Shops.com ",
        "\u{6771}\u{4eac}".as_bytes(),
    ]
    .concat();
    let mut named = custom();
    for &name in BUILTIN_NAMES {
        // Without its Cargo feature a name is refused.
        if let Ok(analyzer) = Analyzer::from_name(name) {
            named.push((name, analyzer.definition()));
        }
    }

    let dir = std::env::temp_dir().join(format!("rations-analyze-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let made = Rations::over(Database::open(config(Some(dir.clone()), true)).unwrap());
    // Every second field is there from the start, the others are added to the index later.
    let mut index = IndexDefinition::new("docs").prefix("d:");
    let mut added = Vec::new();
    for (name, definition) in custom() {
        index = index.analyzer(name, definition);
    }
    for (n, (name, _)) in named.iter().enumerate() {
        let field = IndexField::text(&format!("f_{name}")).analyzer(name);
        if n % 2 == 0 {
            index = index.field(field);
        } else {
            added.push(field);
        }
    }
    made.create_index(&index).unwrap();
    let fields: Vec<String> = named.iter().map(|(name, _)| format!("f_{name}")).collect();
    let pairs: Vec<(&str, &[u8])> = fields.iter().map(|f| (f.as_str(), &text[..])).collect();
    made.hash_set("d:1", &pairs).unwrap();
    made.alter_index("docs", &added).unwrap();
    made.db().snapshot().unwrap();

    let replica = Database::new(config(None, false));
    for entry in made.db().log_from(1).unwrap() {
        replica.apply(&entry).unwrap();
    }
    let replica = Rations::over(replica);
    let loaded = Rations::over(Database::open(config(Some(dir.clone()), false)).unwrap());

    for (engine, place) in [(&made, "made"), (&loaded, "loaded"), (&replica, "replica")] {
        let stored = engine.db().collection("docs").unwrap();
        for (name, definition) in &named {
            let expected = definition.analyze(&text).unwrap();
            assert!(!expected.is_empty(), "{name}");
            let mut forms = vec![
                of_index("docs", name),
                AnalyzerRef::Inline(definition.clone()),
            ];
            if BUILTIN_NAMES.contains(name) {
                forms.push(builtin(name));
            }
            for form in forms {
                let terms = engine.analyze(form.clone(), &text).unwrap();
                assert_eq!(terms, expected, "{place}: {form:?}");
            }
            let mut distinct = texts(&expected);
            distinct.sort_unstable();
            distinct.dedup();
            let held = stored.tag_tokens(&format!("f_{name}")).unwrap();
            assert_eq!(held, distinct, "{place}: {name}");
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

/// A range is where the word stands in the text as given, in bytes, also when the term is longer
/// or shorter than the word and after bytes that are not UTF-8.
#[test]
fn ranges_point_into_the_given_text() {
    // Lower case makes three bytes of U+0130 (two), one of the Kelvin sign (three) and two of
    // U+1E9E (three).
    let text = "\u{130}Q \u{212a}g \u{1e9e}\u{c9}".as_bytes();
    let text = [b"\xffA ", text].concat();
    let words = [
        (&b"\xffA"[..], &b"\xffa"[..]),
        ("\u{130}Q".as_bytes(), "i\u{307}q".as_bytes()),
        ("\u{212a}g".as_bytes(), b"kg"),
        ("\u{1e9e}\u{c9}".as_bytes(), "\u{df}\u{e9}".as_bytes()),
    ];
    // `standard` also folds the accents: ss is two bytes, i and e one each.
    let mut folded = words;
    folded[1].1 = b"iq";
    folded[3].1 = b"sse";
    let engine = engine();
    let pieces = Tokenizer::RegexSplit {
        pattern: " ".to_owned(),
    };
    for (analyzer, words) in [
        (builtin("standard"), folded),
        (
            AnalyzerRef::Inline(def(pieces, &[Filter::Lowercase])),
            words,
        ),
    ] {
        let terms = engine.analyze(analyzer.clone(), &text).unwrap();
        let shown: Vec<(&[u8], &[u8])> = terms
            .iter()
            .map(|term| (&text[term.start..term.end], term.text.as_slice()))
            .collect();
        assert_eq!(shown, words, "{analyzer:?}");
        let positions: Vec<u32> = terms.iter().map(|term| term.position).collect();
        assert_eq!(positions, [0, 1, 2, 3], "{analyzer:?}");
    }
}

/// The limit counts bytes, not characters, and the last character of a text at the limit is whole.
#[test]
fn the_limit_counts_bytes_of_multi_byte_text() {
    let engine = engine();
    // Words of three characters of two bytes and a space: seven bytes each.
    let mut longest = "\u{e9}\u{e9}\u{e9} ".repeat(MAX_ANALYZE_LEN / 7);
    longest.push_str(&"\u{e9}".repeat((MAX_ANALYZE_LEN - longest.len()) / 2));
    assert_eq!(longest.len(), MAX_ANALYZE_LEN);
    let grams = AnalyzerRef::Inline(def(Tokenizer::EdgeNgram { min: 1, max: 1 }, &[]));
    for analyzer in [builtin("english"), builtin("keyword"), grams] {
        let terms = engine
            .analyze(analyzer.clone(), longest.as_bytes())
            .unwrap();
        let last = terms.last().unwrap();
        assert_eq!(last.end, MAX_ANALYZE_LEN, "{analyzer:?}");
        assert!(std::str::from_utf8(&last.text).is_ok(), "{analyzer:?}");
    }

    // Far fewer characters than the limit, two bytes over it.
    let longer = "\u{20ac}".repeat(MAX_ANALYZE_LEN / 3 + 1);
    assert_eq!(longer.len(), MAX_ANALYZE_LEN + 2);
    let error = engine
        .analyze(builtin("keyword"), longer.as_bytes())
        .unwrap_err()
        .to_string();
    assert!(error.contains("65538 bytes"), "{error}");
}

/// A name means what the index defines now: another index, a moved alias and an index made again
/// under the same name each give their own analyzer, also one that no field uses.
#[test]
fn a_name_follows_its_index() {
    let engine = engine();
    let starts = |max| def(Tokenizer::EdgeNgram { min: 1, max }, &[]);
    let create = |index: &str, max| {
        let index = IndexDefinition::new(index)
            .prefix(&format!("{index}:"))
            .analyzer("caf\u{e9} \"x\"", starts(max))
            .field(IndexField::text("t"));
        engine.create_index(&index).unwrap();
    };
    let count = |index: &str| {
        let analyzer = of_index(index, "caf\u{e9} \"x\"");
        engine.analyze(analyzer, b"search").map(|terms| terms.len())
    };
    create("one", 1);
    create("two", 2);
    engine.add_alias("now", "one").unwrap();
    assert_eq!(["one", "two", "now"].map(|i| count(i).unwrap()), [1, 2, 1]);
    engine.update_alias("now", "two").unwrap();
    assert_eq!(count("now").unwrap(), 2);

    engine.drop_index("one", false).unwrap();
    assert!(count("one").is_err());
    create("one", 3);
    assert_eq!(count("one").unwrap(), 3);
}
