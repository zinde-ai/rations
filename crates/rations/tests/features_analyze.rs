//! What an analyzer makes of a text (`docs/FEATURES.md`): `Rations::analyze` with a built-in
//! analyzer, an analyzer of an index and a definition given in place.

mod common;

use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Term, Tokenizer, MAX_ANALYZE_LEN};
use rations::engine::{IndexDefinition, IndexField, Rations};

use common::engine;

/// The starts of a word, in lower case: `se`, `sea` for `Search`.
fn prefixes() -> AnalyzerDef {
    AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 2, max: 3 },
        filters: vec![Filter::Lowercase],
    }
}

/// An engine with the index `docs`, which defines the analyzer `prefixes`, and `plain`, which
/// defines none.
fn docs() -> Rations {
    let engine = engine();
    let title = IndexField::text("title");
    for index in [
        IndexDefinition::new("docs")
            .prefix("doc:")
            .analyzer("prefixes", prefixes())
            .field(title.clone().analyzer("prefixes")),
        IndexDefinition::new("plain").prefix("plain:").field(title),
    ] {
        engine.create_index(&index).unwrap();
    }
    engine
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

fn term(text: &str, position: u32, start: usize, end: usize) -> Term {
    Term {
        text: text.as_bytes().to_vec(),
        position,
        start,
        end,
    }
}

/// The message of the error the call fails with.
fn refused(engine: &Rations, analyzer: AnalyzerRef, text: &[u8]) -> String {
    engine.analyze(analyzer, text).unwrap_err().to_string()
}

#[test]
fn a_builtin_an_index_name_and_an_inline_definition_work() {
    let engine = docs();
    let english = [
        term("running", 0, 4, 11),
        term("+run", 0, 4, 11),
        term("shoes", 1, 12, 17),
        term("+shoe", 1, 12, 17),
    ];
    let text = b"The Running Shoes";
    assert_eq!(engine.analyze(builtin("english"), text).unwrap(), english);
    assert_eq!(
        engine.analyze(builtin("standard"), text).unwrap(),
        [term("running", 0, 4, 11), term("shoes", 1, 12, 17)]
    );
    assert_eq!(
        engine.analyze(builtin("keyword"), text).unwrap(),
        [term("The Running Shoes", 0, 0, 17)]
    );

    // The name an index gives an analyzer, by the name or the alias of the index.
    let starts = [
        term("re", 0, 0, 3),
        term("red", 0, 0, 3),
        term("ha", 1, 4, 7),
        term("hat", 1, 4, 7),
    ];
    engine.add_alias("current", "docs").unwrap();
    for index in ["docs", "current"] {
        let terms = engine.analyze(of_index(index, "prefixes"), b"Red Hat");
        assert_eq!(terms.unwrap(), starts, "{index}");
    }
    // An index knows the built-in names too, also one that defines no analyzer.
    for index in ["docs", "plain"] {
        let terms = engine.analyze(of_index(index, "english"), text);
        assert_eq!(terms.unwrap(), english, "{index}");
    }

    // A definition in place needs no index.
    let inline = AnalyzerRef::Inline(prefixes());
    assert_eq!(
        common::engine().analyze(inline, b"Red Hat").unwrap(),
        starts
    );

    // A text without words has no terms.
    assert!(engine.analyze(builtin("english"), b"").unwrap().is_empty());
}

#[test]
fn unknown_names_are_refused() {
    let engine = docs();
    // A custom analyzer is known to its index only.
    for name in ["klingon", "prefixes", "English", ""] {
        let error = refused(&engine, builtin(name), b"red");
        assert!(
            error.contains(&format!("unknown analyzer {name:?}")),
            "{error}"
        );
        assert!(error.contains("english, standard, keyword"), "{error}");
    }

    let error = refused(&engine, of_index("docs", "klingon"), b"red");
    for part in [
        "\"klingon\"",
        "\"docs\"",
        "english, standard, keyword",
        "prefixes",
    ] {
        assert!(error.contains(part), "{part} is not in: {error}");
    }
    let error = refused(&engine, of_index("plain", "prefixes"), b"red");
    for part in ["\"prefixes\"", "\"plain\"", "no custom analyzers"] {
        assert!(error.contains(part), "{part} is not in: {error}");
    }

    // An unknown index is refused as in every other call, also for a built-in name.
    let expected = engine.index_info("nowhere").unwrap_err().to_string();
    for name in ["english", "prefixes"] {
        let error = refused(&engine, of_index("nowhere", name), b"red");
        assert!(error.contains("nowhere"), "{error}");
        assert_eq!(error, expected);
    }
    engine.drop_index("docs", false).unwrap();
    let error = refused(&engine, of_index("docs", "prefixes"), b"red");
    assert!(error.contains("no such index"), "{error}");
}

#[test]
fn a_definition_in_place_that_is_not_valid_is_refused() {
    let engine = engine();
    for (tokenizer, expected) in [
        (Tokenizer::Ngram { min: 1, max: 16 }, "limit of 15"),
        (
            Tokenizer::RegexSplit {
                pattern: "a*".to_owned(),
            },
            "empty string",
        ),
    ] {
        let definition = AnalyzerDef {
            tokenizer,
            filters: vec![],
        };
        let error = refused(&engine, AnalyzerRef::Inline(definition), b"red");
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn text_over_the_limit_is_refused() {
    assert_eq!(MAX_ANALYZE_LEN, 65_536);
    let engine = docs();
    let longest = vec![b'a'; MAX_ANALYZE_LEN];
    let longer = vec![b'a'; MAX_ANALYZE_LEN + 1];
    for analyzer in [
        builtin("keyword"),
        of_index("docs", "prefixes"),
        AnalyzerRef::Inline(prefixes()),
    ] {
        assert!(!engine
            .analyze(analyzer.clone(), &longest)
            .unwrap()
            .is_empty());
        let error = refused(&engine, analyzer, &longer);
        for part in ["65537 bytes", "65536", "64 KiB"] {
            assert!(error.contains(part), "{part} is not in: {error}");
        }
    }
}
