//! Index definitions with custom analyzers and an analyzer per `TEXT` field: the pod-to-pod
//! words (`ANALYZERS n ...`, `ANALYZER name`), the bytes a snapshot or the write log keeps
//! (`encode`/`decode`), `FT.ALTER`, drop and re-create, snapshots, old bytes, and damaged
//! bytes. The criteria themselves are proved in `features_index.rs` and `features_snapshot.rs`.

mod common;

use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use proptest::prelude::*;
use rations::analyzer::{
    Analyzer, AnalyzerDef, Filter, Language, Tokenizer, BUILTIN_NAMES, MAX_PATTERN_LEN,
};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::ManualClock;
use rations::index::{decode, encode, IndexDef};
use rations::wire::{parse_alter, parse_create};

use common::{engine, keys, put};

// ---------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------

fn words(parts: &[&str]) -> Vec<Vec<u8>> {
    std::iter::once("FT.CREATE")
        .chain(parts.iter().copied())
        .map(|p| p.as_bytes().to_vec())
        .collect()
}

/// The definition `FT.CREATE parts...` makes, or the error text.
fn create(parts: &[&str]) -> Result<IndexDef, String> {
    parse_create(&words(parts)).map_err(|e| e.to_string())
}

fn same_after_bytes(def: &IndexDef) {
    assert_eq!(
        decode(&def.name, &encode(def)).as_ref(),
        Some(def),
        "{def:?}"
    );
}

fn custom(tokenizer: Tokenizer, filters: &[Filter]) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    }
}

fn names_of(def: &IndexDef) -> Vec<Option<String>> {
    def.attributes
        .iter()
        .map(|a| a.analyzer_name().map(str::to_owned))
        .collect()
}

static DIRS: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rations-t276-{label}-{}-{}",
        std::process::id(),
        DIRS.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn open(dir: &Path) -> Rations {
    Rations::over(
        Database::open(Config {
            shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
            snapshot_dir: Some(dir.to_path_buf()),
            snapshot_interval: None,
            clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
            ..Config::default()
        })
        .expect("open"),
    )
}

// ---------------------------------------------------------------------------------------
// Words: spaces, quotes, non-ASCII, empty strings
// ---------------------------------------------------------------------------------------

const ODD_NAME: &str = "my \"quoted\" ana'lyzer \u{65E5}\u{672C} \u{e9}";
const SPACE_NAME: &str = " ";
const SPLIT_PATTERN: &str = "[ ,]+ \u{e9}\"'";
const CAPTURE_PATTERN: &str = "(\\w+) \"(\\w+)\"";

fn odd_parts() -> Vec<&'static str> {
    vec![
        "x",
        "ANALYZERS",
        "2",
        ODD_NAME,
        "regex_split",
        SPLIT_PATTERN,
        "1",
        "lowercase",
        SPACE_NAME,
        "regex_capture",
        CAPTURE_PATTERN,
        "2",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
        "ANALYZER",
        ODD_NAME,
        "b",
        "TEXT",
        "ANALYZER",
        SPACE_NAME,
        "c",
        "TEXT",
    ]
}

#[test]
fn names_and_patterns_with_spaces_quotes_and_unicode_survive_the_words_and_the_bytes() {
    let def = create(&odd_parts()).expect("parses");
    assert_eq!(
        def.analyzers,
        [
            (
                ODD_NAME.to_owned(),
                custom(
                    Tokenizer::RegexSplit {
                        pattern: SPLIT_PATTERN.to_owned()
                    },
                    &[Filter::Lowercase]
                )
            ),
            (
                SPACE_NAME.to_owned(),
                custom(
                    Tokenizer::RegexCapture {
                        pattern: CAPTURE_PATTERN.to_owned(),
                        group: 2
                    },
                    &[]
                )
            ),
        ]
    );
    assert_eq!(
        names_of(&def),
        [
            Some(ODD_NAME.to_owned()),
            Some(SPACE_NAME.to_owned()),
            Some("english".to_owned())
        ]
    );
    same_after_bytes(&def);

    // The same through the engine and the typed builder.
    let engine = engine();
    let same = IndexDefinition::new("x")
        .analyzer(ODD_NAME, def.analyzers[0].1.clone())
        .analyzer(SPACE_NAME, def.analyzers[1].1.clone())
        .field(IndexField::text("a").analyzer(ODD_NAME))
        .field(IndexField::text("b").analyzer(SPACE_NAME))
        .field(IndexField::text("c"));
    engine.create_index(&same).expect("typed");
    let kept = engine.index_info("x").expect("info").definition;
    assert_eq!(kept, def);

    // And under another name with two of the fields.
    let typed = IndexDefinition::new("y")
        .analyzer(ODD_NAME, def.analyzers[0].1.clone())
        .analyzer(SPACE_NAME, def.analyzers[1].1.clone())
        .field(IndexField::text("a").analyzer(ODD_NAME))
        .field(IndexField::text("b").analyzer(SPACE_NAME));
    engine.create_index(&typed).expect("typed");
    let kept = engine.index_info("y").expect("info").definition;
    assert_eq!(kept.analyzers, def.analyzers);
    same_after_bytes(&kept);
}

#[test]
fn an_analyzer_name_may_hold_any_char_a_word_may() {
    for name in [
        "\u{0}",
        "\n",
        "\t tab",
        "emoji \u{1F600}",
        "english ",
        " english",
        "ENGLISH",
        "a,b",
        "SCHEMA",
        "ANALYZERS",
        "0",
        "standard",
    ] {
        if BUILTIN_NAMES.contains(&name) {
            // A built-in name may not be a custom one.
            let error = create(&[
                "x",
                "ANALYZERS",
                "1",
                name,
                "keyword",
                "0",
                "SCHEMA",
                "a",
                "TEXT",
            ])
            .unwrap_err();
            assert!(error.contains("built-in"), "{error}");
            continue;
        }
        let def = create(&[
            "x",
            "ANALYZERS",
            "1",
            name,
            "keyword",
            "1",
            "lowercase",
            "SCHEMA",
            "a",
            "TEXT",
            "ANALYZER",
            name,
        ])
        .unwrap_or_else(|e| panic!("{name:?}: {e}"));
        assert_eq!(def.analyzers[0].0, name);
        assert_eq!(def.attributes[0].analyzer_name(), Some(name));
        same_after_bytes(&def);
    }
}

#[test]
fn empty_strings_are_refused_not_kept() {
    // An empty analyzer name.
    let error = create(&[
        "x",
        "ANALYZERS",
        "1",
        "",
        "standard",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
    ])
    .unwrap_err();
    assert!(error.contains("name"), "{error}");
    // An empty pattern matches the empty string.
    for tokenizer in [
        vec!["regex_split", ""],
        vec!["regex_capture", "", "0"],
        vec!["regex_capture", "(a)", "7"],
    ] {
        let mut parts = vec!["x", "ANALYZERS", "1", "k"];
        parts.extend(tokenizer.iter());
        parts.extend(["0", "SCHEMA", "a", "TEXT"]);
        assert!(create(&parts).is_err(), "{tokenizer:?}");
    }
    // A field naming the analyzer ``.
    let error = create(&["x", "SCHEMA", "a", "TEXT", "ANALYZER", ""]).unwrap_err();
    assert!(error.contains("unknown analyzer"), "{error}");
    // ... and one that gives no name at all.
    let error = create(&["x", "SCHEMA", "a", "TEXT", "ANALYZER"]).unwrap_err();
    assert!(error.contains("ANALYZER"), "{error}");
    // A filter that is the empty word.
    assert!(create(&[
        "x",
        "ANALYZERS",
        "1",
        "k",
        "standard",
        "1",
        "",
        "SCHEMA",
        "a",
        "TEXT"
    ])
    .is_err());
    // An empty tokenizer.
    assert!(create(&["x", "ANALYZERS", "1", "k", "", "0", "SCHEMA", "a", "TEXT"]).is_err());
    // The typed builder refuses them the same.
    let engine = engine();
    assert!(engine
        .create_index(
            &IndexDefinition::new("t")
                .analyzer("", custom(Tokenizer::Standard, &[]))
                .field(IndexField::text("a"))
        )
        .is_err());
    assert!(engine
        .create_index(&IndexDefinition::new("t").field(IndexField::text("a").analyzer("")))
        .is_err());
    assert!(engine.list_indexes().unwrap().is_empty());
}

#[test]
fn analyzers_zero_is_an_index_without_analyzers_with_the_old_bytes() {
    let plain = create(&["x", "SCHEMA", "a", "TEXT", "b", "TEXT", "NOSTEM"]).unwrap();
    let zero = create(&[
        "x",
        "ANALYZERS",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
        "b",
        "TEXT",
        "NOSTEM",
    ])
    .unwrap();
    assert_eq!(zero, plain);
    assert_eq!(encode(&zero), encode(&plain));
    // It does not make a name known.
    let error = create(&[
        "x",
        "ANALYZERS",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
        "ANALYZER",
        "k",
    ])
    .unwrap_err();
    assert!(error.contains("no custom analyzers"), "{error}");
    // Built-ins still work next to it.
    let d = create(&[
        "x",
        "ANALYZERS",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
        "ANALYZER",
        "keyword",
    ])
    .unwrap();
    assert_eq!(d.attributes[0].analyzer_name(), Some("keyword"));
    // ANALYZERS 0 with the other options before it.
    let d = create(&[
        "x",
        "PREFIX",
        "1",
        "p:",
        "SCORE",
        "0.5",
        "ANALYZERS",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
    ])
    .unwrap();
    assert!(d.analyzers.is_empty());
    same_after_bytes(&d);
    // A typed definition with no analyzers adds no word.
    let typed = IndexDefinition::new("t").field(IndexField::text("a"));
    let engine = engine();
    engine.create_index(&typed).unwrap();
    assert!(engine.definition("t").unwrap().analyzers.is_empty());
}

#[test]
fn a_count_larger_than_the_arguments_left_is_an_error_not_a_panic_or_a_hang() {
    for count in [
        "2",
        "5",
        "4294967295",
        "4294967296",
        "-1",
        "1.5",
        "",
        "x",
        "+1",
    ] {
        let result = create(&[
            "x",
            "ANALYZERS",
            count,
            "k",
            "standard",
            "0",
            "SCHEMA",
            "a",
            "TEXT",
        ]);
        if count == "1" || count == "+1" {
            // `+1` parses as 1 in Rust: it is a valid count.
            assert!(result.is_ok(), "{count}: {result:?}");
        } else {
            assert!(result.is_err(), "{count:?} accepted: {result:?}");
        }
    }
    // The filter count too.
    for filters in ["2", "4294967295", "-1", ""] {
        let result = create(&[
            "x",
            "ANALYZERS",
            "1",
            "k",
            "standard",
            filters,
            "lowercase",
            "SCHEMA",
            "a",
            "TEXT",
        ]);
        assert!(result.is_err(), "{filters:?} accepted: {result:?}");
    }
    // Words that stop in the middle of a clause.
    for cut in 1..=9 {
        let all = [
            "x",
            "ANALYZERS",
            "1",
            "k",
            "ngram",
            "2",
            "3",
            "1",
            "lowercase",
            "SCHEMA",
            "a",
            "TEXT",
            "ANALYZER",
            "k",
        ];
        let result = create(&all[..all.len() - cut]);
        // Only the cuts that leave a whole definition may succeed.
        if let Ok(def) = result {
            same_after_bytes(&def);
        }
    }
    // A count of more analyzers than there are left in a lot of words.
    let mut parts = vec!["x", "ANALYZERS", "100000"];
    for _ in 0..50 {
        parts.extend(["k", "standard", "0"]);
    }
    assert!(create(&parts).is_err());
}

#[test]
fn a_count_smaller_than_the_analyzers_given_is_an_error() {
    let error = create(&[
        "x",
        "ANALYZERS",
        "1",
        "a",
        "standard",
        "0",
        "b",
        "standard",
        "0",
        "SCHEMA",
        "c",
        "TEXT",
    ])
    .unwrap_err();
    assert!(!error.is_empty());
}

#[test]
fn every_prefix_of_a_definition_in_words_is_parsed_without_a_panic() {
    let parts = odd_parts();
    for cut in 0..parts.len() {
        let _ = create(&parts[..cut]);
    }
    // Every word replaced by every other one (the rest kept).
    for at in 0..parts.len() {
        for other in [
            "",
            "0",
            "-1",
            "standard",
            "ngram",
            "SCHEMA",
            "ANALYZERS",
            "\u{0}",
        ] {
            let mut changed = parts.clone();
            changed[at] = other;
            if let Ok(def) = create(&changed) {
                same_after_bytes(&def);
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// Before or after the definition
// ---------------------------------------------------------------------------------------

#[test]
fn a_field_may_name_an_analyzer_the_words_define_before_it_only() {
    let defined_first = create(&[
        "x",
        "ANALYZERS",
        "1",
        "k",
        "keyword",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
        "ANALYZER",
        "k",
    ])
    .unwrap();
    assert_eq!(defined_first.attributes[0].analyzer_name(), Some("k"));
    // `SCHEMA` ends the options: an `ANALYZERS` after it is not a clause, so the field
    // names an analyzer nothing defined (or the words do not parse).
    assert!(create(&[
        "x",
        "SCHEMA",
        "a",
        "TEXT",
        "ANALYZER",
        "k",
        "ANALYZERS",
        "1",
        "k",
        "keyword",
        "0",
    ])
    .is_err());
    // One analyzer clause only.
    assert!(create(&[
        "x",
        "ANALYZERS",
        "1",
        "k",
        "keyword",
        "0",
        "ANALYZERS",
        "1",
        "j",
        "keyword",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
    ])
    .is_err());
    // A field may name an analyzer defined after it in the typed builder: the order of the
    // calls is not the order of the words.
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("late")
                .field(IndexField::text("a").analyzer("k"))
                .analyzer("k", custom(Tokenizer::Keyword, &[]))
                .field(IndexField::text("b").analyzer("k")),
        )
        .unwrap();
    let kept = engine.definition("late").unwrap();
    assert_eq!(
        names_of(&kept),
        [Some("k".to_owned()), Some("k".to_owned())]
    );
    // The clause may come before or after the other options.
    for parts in [
        vec![
            "x",
            "PREFIX",
            "1",
            "d:",
            "ANALYZERS",
            "1",
            "k",
            "keyword",
            "0",
            "SCORE",
            "0.5",
            "SCHEMA",
            "a",
            "TEXT",
            "ANALYZER",
            "k",
        ],
        vec![
            "x",
            "ANALYZERS",
            "1",
            "k",
            "keyword",
            "0",
            "PREFIX",
            "1",
            "d:",
            "SCORE",
            "0.5",
            "NOOFFSETS",
            "SCHEMA",
            "a",
            "TEXT",
            "ANALYZER",
            "k",
        ],
        vec![
            "x",
            "ON",
            "HASH",
            "ANALYZERS",
            "1",
            "k",
            "keyword",
            "0",
            "FILTER",
            "@a=='x'",
            "SCHEMA",
            "a",
            "TEXT",
            "ANALYZER",
            "k",
        ],
    ] {
        let def = create(&parts).unwrap_or_else(|e| panic!("{parts:?}: {e}"));
        same_after_bytes(&def);
    }
}

// ---------------------------------------------------------------------------------------
// NOSTEM, ANALYZER on other types, duplicates
// ---------------------------------------------------------------------------------------

#[test]
fn nostem_with_analyzer_is_refused_in_either_order_and_for_every_analyzer() {
    for analyzer in ["english", "standard", "keyword", "k"] {
        for order in [
            ["NOSTEM", "ANALYZER", analyzer],
            ["ANALYZER", analyzer, "NOSTEM"],
        ] {
            let mut parts = vec![
                "x",
                "ANALYZERS",
                "1",
                "k",
                "keyword",
                "0",
                "SCHEMA",
                "a",
                "TEXT",
            ];
            parts.extend(order);
            let error = create(&parts).unwrap_err();
            assert!(error.contains("`no_stem`"), "{order:?}: {error}");
        }
    }
    // The typed builder, through the engine, leaves nothing behind.
    let engine = engine();
    assert!(engine
        .create_index(
            &IndexDefinition::new("t").field(IndexField::text("a").analyzer("keyword").no_stem())
        )
        .is_err());
    assert!(engine.list_indexes().unwrap().is_empty());
    // NOSTEM on one field and ANALYZER on another is fine.
    let ok = create(&[
        "x", "SCHEMA", "a", "TEXT", "NOSTEM", "b", "TEXT", "ANALYZER", "keyword",
    ])
    .unwrap();
    assert_eq!(
        names_of(&ok),
        [Some("standard".to_owned()), Some("keyword".to_owned())]
    );
}

#[test]
fn analyzer_on_tag_and_numeric_is_refused() {
    for kind in ["TAG", "NUMERIC"] {
        for name in ["english", "keyword", "missing"] {
            let result = create(&["x", "SCHEMA", "a", kind, "ANALYZER", name]);
            let error = result.expect_err(kind);
            let names_it = error.to_lowercase().contains("`analyzer`");
            assert!(names_it, "{kind} {name}: {error}");
        }
        // Also with other options around it.
        assert!(create(&["x", "SCHEMA", "a", kind, "SORTABLE", "ANALYZER", "english"]).is_err());
    }
    // The typed builder.
    let engine = engine();
    for field in [
        IndexField::tag("a").analyzer("english"),
        IndexField::numeric("a").analyzer("english"),
    ] {
        assert!(engine
            .create_index(&IndexDefinition::new("t").field(field))
            .is_err());
    }
    assert!(engine.list_indexes().unwrap().is_empty());
    // And on FT.ALTER.
    engine
        .create_index(&IndexDefinition::new("t").field(IndexField::text("a")))
        .unwrap();
    assert!(engine
        .alter_index("t", &[IndexField::tag("b").analyzer("english")])
        .is_err());
    assert!(engine
        .alter_index("t", &[IndexField::numeric("b").analyzer("english")])
        .is_err());
    assert_eq!(engine.definition("t").unwrap().attributes.len(), 1);
}

#[test]
fn a_field_naming_two_analyzers_is_one_definite_thing() {
    // It is refused, also when both are the same, on create and on alter.
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("t").field(IndexField::text("a")))
        .unwrap();
    for (first, second) in [("keyword", "standard"), ("keyword", "keyword")] {
        let field = ["b", "TEXT", "ANALYZER", first, "ANALYZER", second];
        let error = create(&[&["x", "SCHEMA"], &field[..]].concat())
            .expect_err("a field with two analyzers");
        assert!(
            error.contains("more than one ANALYZER on field `b`"),
            "{error}"
        );
        let alter = [&["FT.ALTER", "t", "SCHEMA", "ADD"], &field[..]].concat();
        let alter: Vec<Vec<u8>> = alter.iter().map(|w| w.as_bytes().to_vec()).collect();
        let error = parse_alter(&alter)
            .expect_err("a field with two analyzers")
            .to_string();
        assert!(
            error.contains("more than one ANALYZER on field `b`"),
            "{error}"
        );
        assert_eq!(engine.definition("t").unwrap().attributes.len(), 1);
    }
}

#[test]
fn analyzer_options_and_names_are_cased_as_documented() {
    // The option word is case-insensitive like every other FT.CREATE option.
    let d = create(&["x", "schema", "a", "text", "analyzer", "keyword"]).unwrap();
    assert_eq!(d.attributes[0].analyzer_name(), Some("keyword"));
    // The name is not: `Keyword` is not the built-in.
    assert!(create(&["x", "SCHEMA", "a", "TEXT", "ANALYZER", "Keyword"]).is_err());
}

#[test]
fn a_noindex_text_with_an_analyzer_keeps_the_name() {
    let d = create(&["x", "SCHEMA", "a", "TEXT", "NOINDEX", "ANALYZER", "keyword"]).unwrap();
    assert_eq!(d.attributes[0].analyzer_name(), Some("keyword"));
    same_after_bytes(&d);
}

#[test]
fn many_big_analyzers_round_trip() {
    let mut analyzers = Vec::new();
    for i in 0..1500 {
        analyzers.push((
            format!("{}-{i}", "n\u{e9}".repeat(200)),
            custom(
                Tokenizer::RegexSplit {
                    pattern: format!("[{}]+", "-_/".repeat(100)),
                },
                &[Filter::Lowercase; 50],
            ),
        ));
    }
    let mut definition = IndexDefinition::new("big");
    for (name, analyzer) in &analyzers {
        definition = definition.analyzer(name, analyzer.clone());
    }
    let last = &analyzers[analyzers.len() - 1].0;
    definition = definition.field(IndexField::text("a").analyzer(last));
    let engine = engine();
    engine.create_index(&definition).unwrap();
    let def = engine.definition("big").unwrap();
    assert_eq!(def.analyzers, analyzers);
    same_after_bytes(&def);

    // A pattern at the limit is fine, one byte over is refused.
    let at_limit = format!("{}{}", "a".repeat(MAX_PATTERN_LEN - 1), "b");
    let over = format!("{at_limit}b");
    let line = |pattern: &str| {
        create(&[
            "x",
            "ANALYZERS",
            "1",
            "k",
            "regex_split",
            pattern,
            "0",
            "SCHEMA",
            "a",
            "TEXT",
        ])
    };
    assert!(line(&at_limit).is_ok());
    assert!(line(&over).is_err());
}

// ---------------------------------------------------------------------------------------
// FT.ALTER, drop and re-create
// ---------------------------------------------------------------------------------------

fn prefixes() -> AnalyzerDef {
    custom(
        Tokenizer::EdgeNgram { min: 2, max: 5 },
        &[Filter::Lowercase],
    )
}

#[test]
fn alter_adds_a_field_with_a_custom_analyzer_and_refuses_an_unknown_one() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("d")
                .prefix("d:")
                .analyzer("prefixes", prefixes())
                .field(IndexField::text("t")),
        )
        .unwrap();
    put(&engine, "d:1", &[("t", "hello"), ("u", "world")]);
    let before = engine.definition("d").unwrap();

    // Unknown (also with a hash stored, which makes the rebuild path run), a built-in's
    // spelling, and one that is a custom name of another index.
    for name in ["klingon", "Prefixes", "", " prefixes"] {
        let error = engine
            .alter_index("d", &[IndexField::text("u").analyzer(name)])
            .unwrap_err()
            .to_string();
        assert!(error.contains("prefixes"), "{name:?}: {error}");
        assert_eq!(engine.definition("d").unwrap(), before, "{name:?}");
    }
    // Two fields added at once, the second one unknown: neither is added.
    assert!(engine
        .alter_index(
            "d",
            &[
                IndexField::text("u").analyzer("prefixes"),
                IndexField::text("v").analyzer("nope"),
            ]
        )
        .is_err());
    assert_eq!(engine.definition("d").unwrap(), before);

    // A custom analyzer, a built-in one, and the same name as a word of the index.
    engine
        .alter_index(
            "d",
            &[
                IndexField::text("u").analyzer("prefixes"),
                IndexField::text("v").analyzer("keyword"),
                IndexField::text("w").no_stem(),
            ],
        )
        .unwrap();
    let after = engine.definition("d").unwrap();
    assert_eq!(after.analyzers, before.analyzers);
    assert_eq!(
        names_of(&after),
        [
            Some("english".to_owned()),
            Some("prefixes".to_owned()),
            Some("keyword".to_owned()),
            Some("standard".to_owned()),
        ]
    );
    same_after_bytes(&after);
    // The hash is still there.
    assert_eq!(engine.index_info("d").unwrap().num_docs, 1);

    // One field more, then an unknown analyzer and one next to `no_stem`.
    engine
        .alter_index("d", &[IndexField::text("x").analyzer("prefixes")])
        .unwrap();
    assert!(engine
        .alter_index("d", &[IndexField::text("y").analyzer("nope")])
        .is_err());
    assert!(engine
        .alter_index("d", &[IndexField::text("y").no_stem().analyzer("keyword")])
        .is_err());
    assert_eq!(engine.definition("d").unwrap().attributes.len(), 5);
}

#[test]
fn alter_cannot_add_analyzers_so_an_index_without_any_refuses_every_custom_name() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("p").field(IndexField::text("t")))
        .unwrap();
    let error = engine
        .alter_index("p", &[IndexField::text("u").analyzer("prefixes")])
        .unwrap_err()
        .to_string();
    assert!(error.contains("no custom analyzers"), "{error}");
    // A built-in is fine.
    engine
        .alter_index("p", &[IndexField::text("u").analyzer("standard")])
        .unwrap();
}

#[test]
fn drop_and_create_again_starts_with_no_analyzers_of_the_old_index() {
    for delete_docs in [false, true] {
        let engine = engine();
        let with = IndexDefinition::new("i")
            .prefix("i:")
            .analyzer("prefixes", prefixes())
            .field(IndexField::text("t").analyzer("prefixes"));
        engine.create_index(&with).unwrap();
        put(&engine, "i:1", &[("t", "hello")]);
        engine.drop_index("i", delete_docs).unwrap();
        assert!(engine.definition("i").is_err());

        // The name `prefixes` is gone with the index.
        let error = engine
            .create_index(
                &IndexDefinition::new("i")
                    .prefix("i:")
                    .field(IndexField::text("t").analyzer("prefixes")),
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("no custom analyzers"), "{error}");
        assert!(engine.definition("i").is_err());

        // Created without, then with another definition under the same name.
        engine
            .create_index(
                &IndexDefinition::new("i")
                    .prefix("i:")
                    .field(IndexField::text("t")),
            )
            .unwrap();
        assert!(engine.definition("i").unwrap().analyzers.is_empty());
        engine.drop_index("i", false).unwrap();
        let other = custom(Tokenizer::Ngram { min: 3, max: 4 }, &[]);
        engine
            .create_index(
                &IndexDefinition::new("i")
                    .prefix("i:")
                    .analyzer("prefixes", other.clone())
                    .field(IndexField::text("t").analyzer("prefixes")),
            )
            .unwrap();
        let def = engine.definition("i").unwrap();
        assert_eq!(def.analyzers, [("prefixes".to_owned(), other)]);
        same_after_bytes(&def);
        // Another index with the same analyzer name is independent.
        engine
            .create_index(
                &IndexDefinition::new("j")
                    .prefix("j:")
                    .analyzer("prefixes", prefixes())
                    .field(IndexField::text("t").analyzer("prefixes")),
            )
            .unwrap();
        assert_ne!(
            engine.definition("i").unwrap().analyzers,
            engine.definition("j").unwrap().analyzers
        );
    }
}

#[test]
fn a_refused_definition_leaves_no_index_and_no_partial_state() {
    let engine = engine();
    put(&engine, "item:1", &[("t", "hello")]);
    let bad = IndexDefinition::new("i")
        .prefix("item:")
        .analyzer("w", custom(Tokenizer::Ngram { min: 1, max: 99 }, &[]))
        .field(IndexField::text("t").analyzer("w"));
    assert!(engine.create_index(&bad).is_err());
    assert!(engine.list_indexes().unwrap().is_empty());
    // The name is free and the hash is a plain hash still.
    engine
        .create_index(
            &IndexDefinition::new("i")
                .prefix("item:")
                .field(IndexField::text("t")),
        )
        .unwrap();
    assert_eq!(engine.index_info("i").unwrap().num_docs, 1);
    let result = engine
        .search("i", "hello", &SearchOptions::new().no_content())
        .unwrap();
    assert_eq!(keys(&result), ["item:1"]);
}

// ---------------------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------------------

#[test]
fn concurrent_creates_and_alters_with_analyzers_keep_whole_definitions() {
    let engine = engine();
    std::thread::scope(|scope| {
        for n in 0..8 {
            let engine = &engine;
            scope.spawn(move || {
                engine
                    .create_index(
                        &IndexDefinition::new(&format!("i{n}"))
                            .prefix(&format!("p{n}:"))
                            .analyzer(&format!("a{n}"), prefixes())
                            .field(IndexField::text("t").analyzer(&format!("a{n}"))),
                    )
                    .expect("create");
            });
        }
    });
    let mut listed = engine.list_indexes().unwrap();
    listed.sort();
    assert_eq!(listed.len(), 8);
    for n in 0..8 {
        let def = engine.definition(&format!("i{n}")).unwrap();
        assert_eq!(def.analyzers, [(format!("a{n}"), prefixes())]);
        assert_eq!(
            def.attributes[0].analyzer_name(),
            Some(format!("a{n}").as_str())
        );
    }
    // Eight writers add the same field: one wins, the others are refused, the index is whole.
    let wins = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                if engine
                    .alter_index("i3", &[IndexField::text("extra").analyzer("a3")])
                    .is_ok()
                {
                    wins.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });
    assert_eq!(wins.load(Ordering::SeqCst), 1);
    let def = engine.definition("i3").unwrap();
    assert_eq!(def.attributes.len(), 2);
    same_after_bytes(&def);
}

// ---------------------------------------------------------------------------------------
// Snapshots and old bytes
// ---------------------------------------------------------------------------------------

#[test]
fn a_snapshot_keeps_the_analyzers_through_a_reopen_and_another_snapshot() {
    let dir = temp_dir("keep");
    let codes = custom(
        Tokenizer::RegexCapture {
            pattern: CAPTURE_PATTERN.to_owned(),
            group: 2,
        },
        &[Filter::Lowercase, Filter::EnglishStem],
    );
    let grams = custom(Tokenizer::Ngram { min: 2, max: 3 }, &[]);
    let whole = custom(Tokenizer::Keyword, &[Filter::EnglishStopwords]);
    let split = custom(
        Tokenizer::RegexSplit {
            pattern: SPLIT_PATTERN.to_owned(),
        },
        &[],
    );
    let engine = open(&dir);
    engine
        .create_index(
            &IndexDefinition::new("docs")
                .prefix("d:")
                .filter("@n > 0")
                .default_score(0.5)
                .analyzer(ODD_NAME, codes.clone())
                .analyzer("grams", grams.clone())
                .analyzer("whole", whole.clone())
                .analyzer("split", split.clone())
                .field(IndexField::text("a").analyzer(ODD_NAME))
                .field(IndexField::text("b").analyzer("grams").weight(3.0))
                .field(IndexField::text("c").no_stem())
                .field(IndexField::text("d").analyzer("english"))
                .field(IndexField::tag("t"))
                .field(IndexField::numeric("n")),
        )
        .unwrap();
    // Added after, and a second index without analyzers beside it.
    engine
        .alter_index("docs", &[IndexField::text("e").analyzer("whole")])
        .unwrap();
    engine
        .create_index(
            &IndexDefinition::new("plain")
                .prefix("q:")
                .field(IndexField::text("a")),
        )
        .unwrap();
    put(&engine, "d:1", &[("a", "x"), ("n", "1")]);
    let defined = engine.definition("docs").unwrap();
    let plain = engine.definition("plain").unwrap();
    engine.db().snapshot().expect("snapshot");
    drop(engine);

    let again = open(&dir);
    assert_eq!(again.definition("docs").unwrap(), defined);
    assert_eq!(again.definition("plain").unwrap(), plain);
    assert_eq!(
        again.definition("docs").unwrap().analyzers,
        [
            (ODD_NAME.to_owned(), codes),
            ("grams".to_owned(), grams),
            ("whole".to_owned(), whole),
            ("split".to_owned(), split),
        ]
    );
    assert_eq!(again.index_info("docs").unwrap().num_docs, 1);
    // Writing after the reload, and snapshotting again, keeps all of it.
    again
        .alter_index("docs", &[IndexField::text("f").analyzer("grams")])
        .unwrap();
    let altered = again.definition("docs").unwrap();
    again.db().snapshot().expect("snapshot");
    drop(again);
    let third = open(&dir);
    assert_eq!(third.definition("docs").unwrap(), altered);
    assert_eq!(altered.attributes.len(), 8);
    drop(third);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_dropped_index_is_gone_from_the_snapshot_with_its_analyzers() {
    let dir = temp_dir("drop");
    let engine = open(&dir);
    engine
        .create_index(
            &IndexDefinition::new("i")
                .analyzer("prefixes", prefixes())
                .field(IndexField::text("t").analyzer("prefixes")),
        )
        .unwrap();
    engine.db().snapshot().unwrap();
    engine.drop_index("i", false).unwrap();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("t")))
        .unwrap();
    engine.db().snapshot().unwrap();
    drop(engine);
    let again = open(&dir);
    assert!(again.definition("i").unwrap().analyzers.is_empty());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_bytes_of_a_definition_without_analyzers_are_the_bytes_the_old_code_wrote() {
    let dir = temp_dir("old");
    fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/before-t276.rsnap"
        ),
        dir.join("snapshot-00000001797979475122.rsnap"),
    )
    .unwrap();
    let engine = open(&dir);
    let def = engine.definition("shop").unwrap();
    assert!(def.analyzers.is_empty());
    let fixture = fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/before-t276.rsnap"
    ))
    .unwrap();
    let bytes = encode(&def);
    assert!(
        fixture.windows(bytes.len()).any(|w| w == bytes),
        "the definition is not encoded as the old code wrote it"
    );
    // And what the old code wrote decodes to what it means: the bytes in the fixture start
    // at the part `1` (one prefix), and are the whole blob (its length is stored before it).
    let at = fixture
        .windows(bytes.len())
        .position(|w| w == bytes)
        .unwrap();
    let stored = u32::from_le_bytes(fixture[at - 4..at].try_into().unwrap()) as usize;
    assert_eq!(stored, bytes.len(), "the stored blob is as long as ours");
    assert_eq!(decode("shop", &fixture[at..at + stored]), Some(def));
    drop(engine);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn definitions_without_analyzers_encode_to_their_old_layout_for_every_option_mix() {
    // The layout before this change: parts of (u32 length, bytes), then the score, the
    // storage options and the filter, each only when an older writer would have written it.
    for line in [
        vec!["x", "PREFIX", "1", "d:", "SCHEMA", "a", "TEXT"],
        vec![
            "x", "PREFIX", "1", "d:", "SCORE", "0.5", "SCHEMA", "a", "TEXT",
        ],
        vec!["x", "PREFIX", "1", "d:", "NOOFFSETS", "SCHEMA", "a", "TEXT"],
        vec![
            "x", "PREFIX", "1", "d:", "FILTER", "@a=='x'", "SCHEMA", "a", "TEXT",
        ],
        vec![
            "x", "PREFIX", "1", "d:", "SCORE", "0.5", "NOHL", "FILTER", "@a=='x'", "SCHEMA", "a",
            "TEXT", "WEIGHT", "2",
        ],
    ] {
        let def = create(&line).unwrap();
        let bytes = encode(&def);
        // Nothing of the new layout: no part is the empty one, and the bytes end where the
        // old layout ended (after the last option that was given).
        let mut parts = Vec::new();
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            parts.push(String::from_utf8(rest[4..4 + len].to_vec()).unwrap());
            rest = &rest[4 + len..];
        }
        let expected_tail = {
            let mut tail = Vec::new();
            if def.default_score != 1.0 || def.options != 0 || def.filter.is_some() {
                tail.push(def.default_score.to_bits().to_string());
            }
            if def.options != 0 || def.filter.is_some() {
                tail.push(def.options.to_string());
            }
            if let Some(f) = &def.filter {
                tail.push(f.source().to_owned());
            }
            tail
        };
        assert!(
            parts.ends_with(&expected_tail),
            "{line:?}: {parts:?} does not end with {expected_tail:?}"
        );
        // No empty-filter placeholder and no analyzer count.
        assert!(!parts.iter().any(String::is_empty), "{line:?}: {parts:?}");
    }
}

// ---------------------------------------------------------------------------------------
// Generated definitions: words -> definition -> bytes -> definition
// ---------------------------------------------------------------------------------------

/// The pod words of a custom analyzer, written here from the format `analyzer_words`
/// documents, not by calling it.
fn wire_of(name: &str, analyzer: &AnalyzerDef, out: &mut Vec<String>) {
    out.push(name.to_owned());
    match &analyzer.tokenizer {
        Tokenizer::Standard => out.push("standard".into()),
        Tokenizer::Keyword => out.push("keyword".into()),
        Tokenizer::Ngram { min, max } => {
            out.extend(["ngram".into(), min.to_string(), max.to_string()]);
        }
        Tokenizer::EdgeNgram { min, max } => {
            out.extend(["edge_ngram".into(), min.to_string(), max.to_string()]);
        }
        Tokenizer::RegexSplit { pattern } => out.extend(["regex_split".into(), pattern.clone()]),
        Tokenizer::RegexCapture { pattern, group } => {
            out.extend(["regex_capture".into(), pattern.clone(), group.to_string()]);
        }
        Tokenizer::Dictionary(_) => panic!("no custom analyzer here has a dictionary"),
    }
    out.push(analyzer.filters.len().to_string());
    for filter in &analyzer.filters {
        out.push(
            match *filter {
                Filter::Lowercase => "lowercase",
                Filter::FoldAccents => "fold_accents",
                Filter::EnglishStopwords => "english_stopwords",
                Filter::EnglishStem => "english_stem",
                Filter::Stopwords(Language::Spanish) => "spanish_stopwords",
                Filter::Stem(Language::Spanish) => "spanish_stem",
                Filter::Stopwords(Language::Turkish) => "turkish_stopwords",
                Filter::Stem(Language::Turkish) => "turkish_stem",
                Filter::Stopwords(_) | Filter::Stem(_) => panic!("no word for {filter:?}"),
            }
            .into(),
        );
    }
}

fn any_tokenizer() -> impl Strategy<Value = Tokenizer> {
    let sizes = (1u32..=15).prop_flat_map(|min| (Just(min), min..=15));
    prop_oneof![
        Just(Tokenizer::Standard),
        Just(Tokenizer::Keyword),
        sizes
            .clone()
            .prop_map(|(min, max)| Tokenizer::Ngram { min, max }),
        sizes.prop_map(|(min, max)| Tokenizer::EdgeNgram { min, max }),
        // A literal of any chars (no newline), escaped: never matches the empty string.
        ".{1,12}".prop_map(|s| Tokenizer::RegexSplit {
            pattern: regex::escape(&s)
        }),
        (".{1,12}", 0u32..2).prop_map(|(s, group)| Tokenizer::RegexCapture {
            pattern: format!("({})", regex::escape(&s)),
            group
        }),
        Just(Tokenizer::RegexSplit {
            pattern: "[-_/ ]+\u{e9}".into()
        }),
        Just(Tokenizer::RegexCapture {
            pattern: "(\\w+)@(\\w+)".into(),
            group: 2
        }),
    ]
}

fn any_filter() -> impl Strategy<Value = Filter> {
    prop_oneof![
        Just(Filter::Lowercase),
        Just(Filter::EnglishStopwords),
        Just(Filter::EnglishStem),
        Just(Filter::Stopwords(Language::Spanish)),
        Just(Filter::Stem(Language::Spanish)),
        Just(Filter::Stopwords(Language::Turkish)),
        Just(Filter::Stem(Language::Turkish)),
    ]
}

fn any_analyzer() -> impl Strategy<Value = AnalyzerDef> {
    (
        any_tokenizer(),
        proptest::collection::vec(any_filter(), 0..6),
    )
        .prop_map(|(tokenizer, filters)| AnalyzerDef { tokenizer, filters })
}

/// A name: any chars, plus a counter so no two are alike.
fn any_base() -> impl Strategy<Value = String> {
    prop_oneof![
        ".{0,10}",
        Just("my \"quoted\" name".to_owned()),
        Just("\u{65E5}\u{672C}\u{8A9E}".to_owned()),
        Just(" ".to_owned()),
        Just("'".to_owned()),
    ]
}

#[derive(Clone, Debug)]
struct Spec {
    analyzers: Vec<(String, AnalyzerDef)>,
    /// For each field: 0 tag, 1 numeric, 2 text; the analyzer choice (an index into the
    /// built-in names then the custom ones, past the end for none); nostem; noindex.
    fields: Vec<(u8, usize, bool, bool)>,
    prefix: Option<String>,
    score: Option<u8>,
    filter: bool,
}

fn any_spec() -> impl Strategy<Value = Spec> {
    (
        proptest::collection::vec((any_base(), any_analyzer()), 0..6),
        proptest::collection::vec((0u8..3, 0usize..12, any::<bool>(), any::<bool>()), 1..8),
        proptest::option::of("[a-z:]{0,4}"),
        proptest::option::of(0u8..=10),
        any::<bool>(),
    )
        .prop_map(|(analyzers, fields, prefix, score, filter)| Spec {
            analyzers: analyzers
                .into_iter()
                .enumerate()
                .map(|(i, (base, a))| (format!("{base}#{i}"), a))
                .collect(),
            fields,
            prefix,
            score,
            filter,
        })
}

impl Spec {
    /// The analyzer a field names, if it does.
    fn chosen(&self, pick: usize) -> Option<String> {
        let all: Vec<&str> = BUILTIN_NAMES
            .iter()
            .copied()
            // Without its Cargo feature a name is refused.
            .filter(|name| Analyzer::from_name(name).is_ok())
            .chain(self.analyzers.iter().map(|(n, _)| n.as_str()))
            .collect();
        all.get(pick).map(|n| (*n).to_owned())
    }

    /// The words of `FT.CREATE spec`, with the analyzers written by `wire_of`.
    fn words(&self) -> Vec<Vec<u8>> {
        let mut out: Vec<String> = vec!["FT.CREATE".into(), "spec".into()];
        if let Some(prefix) = &self.prefix {
            out.extend(["PREFIX".into(), "1".into(), prefix.clone()]);
        }
        if let Some(score) = self.score {
            out.extend(["SCORE".into(), format!("{}", f64::from(score) / 10.0)]);
        }
        if self.filter {
            out.extend(["FILTER".into(), "@f0 != 'x'".into()]);
        }
        if !self.analyzers.is_empty() {
            out.extend(["ANALYZERS".into(), self.analyzers.len().to_string()]);
            for (name, analyzer) in &self.analyzers {
                wire_of(name, analyzer, &mut out);
            }
        }
        out.push("SCHEMA".into());
        for (i, (kind, pick, nostem, noindex)) in self.fields.iter().enumerate() {
            out.push(format!("f{i}"));
            out.push(["TAG", "NUMERIC", "TEXT"][*kind as usize].into());
            if *kind == 2 {
                match self.chosen(*pick) {
                    Some(name) if !nostem => out.extend(["ANALYZER".into(), name]),
                    _ if *nostem => out.push("NOSTEM".into()),
                    _ => {}
                }
                if *noindex {
                    out.push("NOINDEX".into());
                }
            }
        }
        out.into_iter().map(String::into_bytes).collect()
    }

    /// What every field's analyzer should read back as.
    fn expected_names(&self) -> Vec<Option<String>> {
        self.fields
            .iter()
            .map(|(kind, pick, nostem, noindex)| {
                if *kind != 2 {
                    return None;
                }
                if *nostem {
                    return if *noindex {
                        None
                    } else {
                        Some("standard".into())
                    };
                }
                match self.chosen(*pick) {
                    Some(name) => Some(name),
                    None if *noindex => None,
                    None => Some("english".into()),
                }
            })
            .collect()
    }
}

proptest! {
    /// A generated definition in words parses to the analyzers and field analyzers it says,
    /// and the bytes of the log and the snapshot read back to the same definition, again and
    /// again.
    #[test]
    fn a_definition_in_words_round_trips_through_its_bytes(spec in any_spec()) {
        let def = parse_create(&spec.words()).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(&def.analyzers, &spec.analyzers);
        prop_assert_eq!(names_of(&def), spec.expected_names());
        let bytes = encode(&def);
        let back = decode("spec", &bytes);
        prop_assert_eq!(back.as_ref(), Some(&def));
        // The bytes are a function of the definition.
        prop_assert_eq!(encode(&back.unwrap()), bytes);
        // No analyzer: the bytes are those of a definition with none.
        if spec.analyzers.is_empty() {
            let mut bare = def.clone();
            for a in &mut bare.attributes {
                a.analyzer = None;
            }
            prop_assert!(encode(&bare).len() <= encode(&def).len());
        }
    }

    /// Whatever the definition is, every strict prefix of its bytes is either refused or a
    /// definition that is valid (no field names an analyzer nobody defined).
    #[test]
    fn a_cut_definition_is_refused_or_still_valid(spec in any_spec(), cut in 0usize..4000) {
        let def = parse_create(&spec.words()).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let bytes = encode(&def);
        // Cut where a part ends or in the middle of one: both are damage.
        let mut ends = vec![0usize];
        let mut at = 0;
        while at < bytes.len() {
            let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
            at += 4 + len;
            ends.push(at);
        }
        let cut = if cut % 2 == 0 {
            ends[(cut / 2) % ends.len()]
        } else {
            cut % (bytes.len() + 1)
        };
        if cut == bytes.len() {
            return Ok(());
        }
        if let Some(found) = decode("spec", &bytes[..cut]) {
            prop_assert!(
                found.check_analyzers().is_ok(),
                "cut {cut} of {}: {found:?}",
                bytes.len()
            );
        }
    }

    /// Damaged bytes never panic: random ones, and a good definition with a byte changed,
    /// removed, inserted, a length made huge, or the tail cut or doubled.
    #[test]
    fn damaged_bytes_never_panic(
        spec in any_spec(),
        noise in proptest::collection::vec(any::<u8>(), 0..400),
        at in 0usize..4000,
        value in any::<u8>(),
        op in 0u8..7,
    ) {
        let _ = decode("x", &noise);
        let def = parse_create(&spec.words()).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let mut bytes = encode(&def);
        let at = at % bytes.len();
        match op {
            0 => bytes[at] = value,
            1 => { bytes.remove(at); }
            2 => bytes.insert(at, value),
            3 => bytes.truncate(at),
            4 => {
                // A huge length where a part starts.
                let end = (at + 4).min(bytes.len());
                bytes[at..end].fill(0xFF);
            }
            5 => {
                let tail = bytes[at..].to_vec();
                bytes.extend(tail);
            }
            _ => bytes.extend(&noise),
        }
        if let Some(found) = decode("x", &bytes) {
            // Whatever it reads, it can be written, checked and read again without a panic.
            let _ = found.check_analyzers();
            let again = encode(&found);
            let _ = decode("x", &again);
        }
    }

    /// Typed definitions made of generated analyzers are kept by the engine as they were
    /// given, in order, and shown by the index info call.
    #[test]
    fn the_engine_keeps_generated_analyzers(spec in any_spec()) {
        let mut definition = IndexDefinition::new("spec");
        if let Some(prefix) = &spec.prefix {
            definition = definition.prefix(prefix);
        }
        for (name, analyzer) in &spec.analyzers {
            definition = definition.analyzer(name, analyzer.clone());
        }
        for (i, (kind, pick, nostem, noindex)) in spec.fields.iter().enumerate() {
            let alias = format!("f{i}");
            definition = definition.field(match kind {
                0 => IndexField::tag(&alias),
                1 => IndexField::numeric(&alias),
                _ => {
                    let mut field = IndexField::text(&alias);
                    match spec.chosen(*pick) {
                        Some(name) if !nostem => field = field.analyzer(&name),
                        _ if *nostem => field = field.no_stem(),
                        _ => {}
                    }
                    if *noindex { field = field.no_index(); }
                    field
                }
            });
        }
        let engine = engine();
        engine.create_index(&definition).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let info = engine.index_info("spec").unwrap().definition;
        prop_assert_eq!(&info.analyzers, &spec.analyzers);
        prop_assert_eq!(names_of(&info), spec.expected_names());
        prop_assert_eq!(decode("spec", &encode(&info)), Some(info));
    }
}

#[test]
fn fuzz_regressions_for_decode() {
    // Counts and lengths that would allocate or loop a lot if trusted.
    let part = |p: &str| {
        let mut out = (p.len() as u32).to_le_bytes().to_vec();
        out.extend_from_slice(p.as_bytes());
        out
    };
    let mut cases: Vec<Vec<u8>> = vec![
        vec![],
        vec![0xFF; 4],
        vec![0xFF; 64],
        part("4294967295"),
        part("99999999999999999999"),
        [part("0"), part("4294967295")].concat(),
    ];
    // A good head, then analyzers whose counts lie.
    let head = [
        part("0"),
        part("0"),
        part("0"),
        part("0"),
        part("0"),
        part(""),
    ]
    .concat();
    for tail in [
        vec!["4294967295"],
        vec!["1"],
        vec!["1", "k"],
        vec!["1", "k", "standard"],
        vec!["1", "k", "standard", "4294967295"],
        vec!["1", "k", "ngram", "1"],
        vec!["1", "k", "ngram", "x", "y", "0"],
        vec!["1", "k", "regex_split", "a*", "0"],
        vec!["0", "extra"],
        vec!["0"],
        vec!["2", "k", "standard", "0"],
        vec!["1", "english", "standard", "0"],
        vec!["1", "k", "standard", "0", "extra"],
        vec!["-1"],
        vec![""],
    ] {
        let mut blob = head.clone();
        for p in tail {
            blob.extend(part(p));
        }
        cases.push(blob);
    }
    for case in cases {
        // Reading is allowed to say no; it is not allowed to panic.
        if let Some(def) = decode("x", &case) {
            let _ = def.check_analyzers();
        }
    }
}

#[test]
fn a_definition_from_bytes_that_names_an_undefined_analyzer_is_not_returned() {
    // A field whose flag says it names `ghost`, and no analyzer follows: the same as the
    // bytes of a good definition cut after its fields.
    let good = create(&[
        "x",
        "ANALYZERS",
        "1",
        "ghost",
        "keyword",
        "0",
        "SCHEMA",
        "a",
        "TEXT",
        "ANALYZER",
        "ghost",
    ])
    .unwrap();
    let bytes = encode(&good);
    // A cut that ends after the fields (where the score would start) is a definition from
    // before the score existed; it must not name an analyzer nobody defined.
    for cut in 0..bytes.len() {
        if let Some(found) = decode("x", &bytes[..cut]) {
            assert!(
                found.check_analyzers().is_ok(),
                "{cut} of {} bytes read as {found:?}",
                bytes.len()
            );
        }
    }
}
