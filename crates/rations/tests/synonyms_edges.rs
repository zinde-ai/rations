//! Edges of the synonym groups of an index (T410): a search with groups against the same search
//! with the words typed as `(a|b)` on an index without them, and groups that change while other
//! things happen.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};

use common::{engine, keys, put};
use proptest::prelude::*;
use proptest::test_runner::{TestCaseError, TestRunner};
use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{
    AggregateOptions, FieldFilter, IndexDefinition, IndexField, Rations, SearchOptions, TextQuery,
};

/// The words of an analyzer's documents and groups, and which words meet which.
struct Words {
    analyzer: &'static str,
    words: &'static [&'static str],
    /// Words the field reads as one another by a stem.
    alike: &'static [(&'static str, &'static str)],
}

/// An index `i` with the field `t` of `analyzer` (`gram` is a custom one) and the field `o`.
fn index(engine: Rations, analyzer: &str, docs: &[(String, String)]) -> Rations {
    let gram = AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 2, max: 3 },
        filters: vec![Filter::Lowercase],
    };
    let mut index = IndexDefinition::new("i");
    if analyzer == "gram" {
        index = index.analyzer("gram", gram);
    }
    let index = index
        .field(IndexField::text("t").analyzer(analyzer).weight(2.0))
        .field(IndexField::text("o").analyzer(analyzer));
    engine.create_index(&index).unwrap();
    for (n, (t, o)) in docs.iter().enumerate() {
        put(&engine, &format!("d:{n:02}"), &[("t", t), ("o", o)]);
    }
    engine
}

/// `word` with the members of the groups it meets, typed out.
fn typed(of: &Words, groups: &[Vec<&str>], word: &str) -> String {
    let meets =
        |a: &str, b: &str| a == b || of.alike.contains(&(a, b)) || of.alike.contains(&(b, a));
    let mut items = vec![word.to_owned()];
    // `the` is a stopword of `english` and `standard`: typed, it is no word and gets nothing.
    let dropped = word == "the" && ["english", "standard"].contains(&of.analyzer);
    if !dropped {
        let mut seen = Vec::new();
        for group in groups.iter().filter(|g| g.iter().any(|m| meets(word, m))) {
            for &member in group {
                if member != word && !seen.contains(&member) {
                    seen.push(member);
                    items.push(if member == "wi-fi" {
                        "(wi fi)".to_owned()
                    } else {
                        member.to_owned()
                    });
                }
            }
        }
    }
    if items.len() == 1 {
        word.to_owned()
    } else {
        format!("({})", items.join("|"))
    }
}

/// The query of `shape` over two words.
fn query(shape: usize, a: &str, b: &str) -> String {
    match shape {
        0 => a.to_owned(),
        1 => format!("{a} {b}"),
        2 => format!("{a} | {b}"),
        3 => format!("-{a}"),
        4 => format!("{b} -{a}"),
        5 => format!("@t:{a}"),
        6 => format!("@t|o:({a} {b})"),
        _ => format!("@o:{a} | -@t:{b}"),
    }
}

fn check(of: &'static Words, cases: u32) {
    let n = of.words.len();
    let doc = prop::collection::vec(0..n, 0..5);
    let strategy = (
        prop::collection::vec((doc.clone(), doc), 1..8),
        prop::collection::vec(prop::collection::vec(0..n, 1..5), 0..5),
        (0..n, 0..n, 0..8usize, 1..3u8),
    );
    let mut runner = TestRunner::new(ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let engine_of = || {
        #[cfg(any(feature = "japanese", feature = "korean"))]
        if ["japanese", "korean"].contains(&of.analyzer) {
            return common::engine_with_dictionaries();
        }
        engine()
    };
    let result = runner.run(&strategy, |(docs, groups, (a, b, shape, dialect))| {
        let text = |ids: &[usize]| {
            let words: Vec<&str> = ids.iter().map(|&i| of.words[i]).collect();
            words.join(" ")
        };
        let docs: Vec<(String, String)> = docs.iter().map(|(t, o)| (text(t), text(o))).collect();
        let groups: Vec<Vec<&str>> = groups
            .iter()
            .map(|g| g.iter().map(|&i| of.words[i]).collect())
            .collect();
        let grouped = index(engine_of(), of.analyzer, &docs);
        for (i, group) in groups.iter().enumerate() {
            grouped
                .set_synonym_group("i", &format!("g{i}"), group)
                .unwrap();
        }
        let plain = index(engine_of(), of.analyzer, &docs);

        // `wi-fi` is only a member: typed in a query string it is a negation.
        let pick = |i: usize| match of.words[i] {
            "wi-fi" => "wlan",
            word => word,
        };
        let (a, b) = (pick(a), pick(b));
        let given = query(shape, a, b);
        let out = query(shape, &typed(of, &groups, a), &typed(of, &groups, b));
        let options = SearchOptions::new()
            .dialect(dialect)
            .with_scores()
            .explain_score()
            .summarize()
            .highlight()
            .limit(0, 100);
        let run = |engine: &Rations, q: &str| {
            let page = engine.search("i", q, &options);
            page.map(|p| format!("{} {:?}", p.total, p.documents))
                .map_err(|e| e.to_string())
        };
        prop_assert_eq!(
            run(&grouped, &given),
            run(&plain, &out),
            "{} {} as {} with {:?} over {:?}",
            of.analyzer,
            given,
            out,
            groups,
            docs
        );
        let aggregated = |engine: &Rations, q: &str| {
            let options = AggregateOptions::new().load(&["t", "o"]);
            let found = engine.aggregate("i", q, &options);
            found
                .map(|f| {
                    let mut rows: Vec<String> = f.rows.iter().map(|r| format!("{r:?}")).collect();
                    rows.sort();
                    rows
                })
                .map_err(|e| e.to_string())
        };
        prop_assert_eq!(aggregated(&grouped, &given), aggregated(&plain, &out));

        // The option `text` finds what the words of a query string find.
        let words = format!("{a} {b}");
        let by_text = TextQuery {
            words: words.clone(),
            ..TextQuery::default()
        };
        let options = SearchOptions::new().no_content().limit(0, 100);
        let sorted = |page: rations::search::SearchResult| {
            let mut found = keys(&page);
            found.sort();
            found
        };
        let text = grouped.search("i", "", &options.clone().text(by_text));
        let string = grouped.search("i", &words, &options);
        prop_assert_eq!(
            sorted(text.map_err(|e| TestCaseError::fail(e.to_string()))?),
            sorted(string.map_err(|e| TestCaseError::fail(e.to_string()))?),
            "text `{}` with {:?} over {:?}",
            words,
            groups,
            docs
        );
        Ok(())
    });
    result.unwrap();
}

static ENGLISH: Words = Words {
    analyzer: "english",
    words: &[
        "car", "cars", "auto", "boat", "ship", "red", "the", "wlan", "wi", "fi", "wi-fi",
    ],
    alike: &[("car", "cars")],
};
static STANDARD: Words = Words {
    analyzer: "standard",
    alike: &[],
    ..ENGLISH
};
static GERMAN: Words = Words {
    analyzer: "german",
    words: &["auto", "wagen", "boot", "rot", "wlan", "wi", "fi", "wi-fi"],
    alike: &[],
};
static GRAM: Words = Words {
    analyzer: "gram",
    words: &["car", "cart", "auto", "boat", "coat", "ship"],
    alike: &[],
};

#[test]
fn an_english_search_with_groups_equals_the_typed_alternatives() {
    check(&ENGLISH, 300);
}

#[test]
fn a_standard_search_with_groups_equals_the_typed_alternatives() {
    check(&STANDARD, 150);
}

#[test]
fn a_german_search_with_groups_equals_the_typed_alternatives() {
    check(&GERMAN, 150);
}

#[test]
fn a_gram_search_with_groups_equals_the_typed_alternatives() {
    check(&GRAM, 150);
}

#[cfg(feature = "chinese")]
#[test]
fn a_chinese_search_with_groups_equals_the_typed_alternatives() {
    static CHINESE: Words = Words {
        analyzer: "chinese",
        words: &["汽车", "轿车", "大学", "清华大学", "苹果", "car", "auto"],
        alike: &[],
    };
    check(&CHINESE, 100);
}

#[cfg(feature = "japanese")]
#[test]
fn a_japanese_search_with_groups_equals_the_typed_alternatives() {
    static JAPANESE: Words = Words {
        analyzer: "japanese",
        words: &["車", "自動車", "パン", "猫", "学校"],
        alike: &[],
    };
    check(&JAPANESE, 10);
}

#[cfg(feature = "korean")]
#[test]
fn a_korean_search_with_groups_equals_the_typed_alternatives() {
    static KOREAN: Words = Words {
        analyzer: "korean",
        words: &["친구", "자동차", "학교", "고양이", "나무"],
        alike: &[],
    };
    check(&KOREAN, 10);
}

/// An `english` index with these values of `t` and these groups.
fn small(docs: &[&str], groups: &[&[&str]]) -> Rations {
    with_analyzer("english", docs, groups)
}

fn with_analyzer(analyzer: &str, docs: &[&str], groups: &[&[&str]]) -> Rations {
    let engine = engine();
    let index = IndexDefinition::new("i").field(IndexField::text("t").analyzer(analyzer));
    engine.create_index(&index).unwrap();
    for (n, value) in docs.iter().enumerate() {
        put(&engine, &format!("d:{n}"), &[("t", value)]);
    }
    for (n, words) in groups.iter().enumerate() {
        engine
            .set_synonym_group("i", &n.to_string(), words)
            .unwrap();
    }
    engine
}

fn matched(engine: &Rations, query: &str, options: &SearchOptions) -> Vec<String> {
    let mut found = keys(&engine.search("i", query, options).unwrap());
    found.sort();
    found
}

fn found(engine: &Rations, query: &str) -> Vec<String> {
    matched(engine, query, &SearchOptions::new())
}

fn by_text(engine: &Rations, words: &str, analyzer: Option<&str>) -> Vec<String> {
    let text = TextQuery {
        words: words.to_owned(),
        analyzer: analyzer.map(|a| AnalyzerRef::Builtin(a.to_owned())),
        ..TextQuery::default()
    };
    matched(engine, "", &SearchOptions::new().text(text))
}

#[test]
fn odd_members_are_stored_listed_and_searched_without_a_panic() {
    let long = "x".repeat(200_000);
    let odd = [
        "!!!",
        "…",
        "«»",
        "🚗",
        "e\u{301}",
        "\u{0}",
        "a|b",
        "(",
        "@t:x",
        "-car",
        "car*",
        "%car%",
        "\"q\"",
        "$p",
        "\\",
        "İ",
        "ß",
        "the",
        "of",
        long.as_str(),
    ];
    for analyzer in ["english", "standard", "keyword", "turkish"] {
        let engine = with_analyzer(analyzer, &["car", "🚗", "x y"], &[&odd]);
        engine
            .set_synonym_group("i", "with car", &["car", "🚗", "the", "!!!", &long])
            .unwrap();
        engine.set_synonym_group("i", "", &["of", "the"]).unwrap();
        for query in ["car", "🚗", "the", "of the", "ß", "İ", "-car", "@t:(car|y)"] {
            engine.search("i", query, &SearchOptions::new()).unwrap();
        }
        for words in ["car", "!!!", "…", "«car»", "car,", "e\u{301}", "\u{0}", "("] {
            by_text(&engine, words, None);
            by_text(&engine, words, Some("keyword"));
            by_text(&engine, words, Some("standard"));
        }
        assert_eq!(found(&engine, "car"), ["d:0", "d:1"], "{analyzer}");
        assert_eq!(engine.synonym_groups("i").unwrap().len(), 3);

        let mut bytes = Vec::new();
        engine.db().snapshot_to(&mut bytes).unwrap();
        let restored = Database::new(Config::default());
        restored.restore(&bytes[..], &[]).unwrap();
        let restored = Rations::over(restored);
        assert_eq!(
            restored.synonym_groups("i").unwrap(),
            engine.synonym_groups("i").unwrap()
        );
        assert_eq!(found(&restored, "car"), ["d:0", "d:1"], "{analyzer}");
    }
}

#[test]
fn stopword_only_queries_and_groups_find_nothing_new() {
    let engine = small(&["the of", "car"], &[&["the", "of"], &["car", "the"]]);
    for query in ["the", "of", "the of"] {
        assert!(found(&engine, query).is_empty(), "{query}");
        assert!(by_text(&engine, query, None).is_empty(), "text {query}");
    }
    assert_eq!(found(&engine, "car"), ["d:1"]);
}

#[test]
fn typed_filters_and_patterns_stay_as_typed_and_in_fields_narrows() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("t"))
        .field(IndexField::text("o"));
    engine.create_index(&index).unwrap();
    put(&engine, "d:0", &[("t", "car"), ("o", "x")]);
    put(&engine, "d:1", &[("t", "auto"), ("o", "x")]);
    put(&engine, "d:2", &[("t", "x"), ("o", "auto")]);
    engine
        .set_synonym_group("i", "g", &["car", "auto"])
        .unwrap();

    let tags = SearchOptions::new().filters(vec![FieldFilter::Tag {
        field: "t".to_owned(),
        values: vec!["car".to_owned()],
    }]);
    assert_eq!(matched(&engine, "*", &tags), ["d:0"]);
    let t_only = SearchOptions::new().in_fields(&["t"]);
    assert_eq!(matched(&engine, "car", &t_only), ["d:0", "d:1"]);
    assert_eq!(found(&engine, "-@t:car"), ["d:2"]);
    assert_eq!(found(&engine, "-car"), Vec::<String>::new());
    assert_eq!(found(&engine, "@o:(car -x)"), ["d:2"]);
    // A phrase of one word and a wildcard add nothing.
    assert_eq!(found(&engine, "\"car\" | \"zz\""), ["d:0"]);
    let dialect = SearchOptions::new().dialect(2);
    // A should word finds every record, and those with a synonym have a score.
    let raised = engine.search("i", "~car", &dialect.with_scores()).unwrap();
    assert_eq!(raised.total, 3);
    assert!(raised.documents.iter().all(|d| d.score > Some(0.0)));
    for options in [
        SearchOptions::new().slop(1),
        SearchOptions::new().in_order(),
    ] {
        let narrowed = options.clone().in_fields(&["o"]);
        assert!(engine.search("i", "car x", &options).is_err());
        assert!(engine.search("i", "car x", &narrowed).is_err());
        assert!(engine.search("i", "x car", &options.verbatim()).is_ok());
    }
}

#[test]
fn a_change_of_the_groups_ends_page_tokens() {
    let engine = small(&["car", "car", "car"], &[]);
    let first = SearchOptions::new().limit(0, 1).with_page_token();
    let token = engine
        .search("i", "car", &first)
        .unwrap()
        .page_token
        .unwrap();
    let next = SearchOptions::new().limit(0, 1).after(&token);
    assert!(engine.search("i", "car", &next).is_ok());
    engine
        .set_synonym_group("i", "g", &["car", "auto"])
        .unwrap();
    assert!(engine.search("i", "car", &next).is_err());
}

#[test]
fn a_replayed_log_has_the_groups() {
    let source = Rations::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let index = IndexDefinition::new("i").field(IndexField::text("t"));
    source.create_index(&index).unwrap();
    put(&source, "d:0", &[("t", "auto")]);
    source
        .set_synonym_group("i", "g", &["car", "auto"])
        .unwrap();
    source.set_synonym_group("i", "h", &["x", "y"]).unwrap();
    source.delete_synonym_group("i", "h").unwrap();
    source.alter_index("i", &[IndexField::tag("c")]).unwrap();
    // A refused change writes nothing.
    let before = source.db().latest_lsn();
    assert!(source.set_synonym_group("i", "g", &["a b"]).is_err());
    assert!(source.delete_synonym_group("i", "nope").is_err());
    assert_eq!(source.db().latest_lsn(), before);

    let target = Database::new(Config::default());
    for entry in source.db().log_from(1).unwrap() {
        target.apply(&entry).unwrap();
    }
    let target = Rations::over(target);
    assert_eq!(
        target.synonym_groups("i").unwrap(),
        source.synonym_groups("i").unwrap()
    );
    assert_eq!(found(&target, "car"), ["d:0"]);
}

#[test]
fn groups_change_while_searches_snapshots_and_alters_run() {
    let engine = small(&["car", "auto", "boat"], &[]);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|w| {
                let engine = &engine;
                scope.spawn(move || {
                    for i in 0..30 {
                        let name = format!("{w}-{i}");
                        engine
                            .set_synonym_group("i", &name, &["car", "auto"])
                            .unwrap();
                        if i % 2 == 1 {
                            engine.delete_synonym_group("i", &name).unwrap();
                        }
                    }
                })
            })
            .collect();
        let alters = scope.spawn(|| {
            for i in 0..10 {
                let field = IndexField::tag(&format!("f{i}"));
                engine.alter_index("i", &[field]).unwrap();
            }
        });
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                let hits = found(&engine, "car");
                assert!(hits == ["d:0"] || hits == ["d:0", "d:1"], "{hits:?}");
                let mut bytes = Vec::new();
                engine.db().snapshot_to(&mut bytes).unwrap();
                engine.synonym_groups("i").unwrap();
            }
        });
        for writer in writers {
            writer.join().unwrap();
        }
        alters.join().unwrap();
        done.store(true, Ordering::Relaxed);
    });
    assert_eq!(engine.synonym_groups("i").unwrap().len(), 60);
    let info = engine.index_info("i").unwrap();
    assert_eq!(info.definition.attributes.len(), 11);
    assert_eq!(found(&engine, "car"), ["d:0", "d:1"]);
}

#[test]
fn versions_of_a_field_score_as_the_typed_alternatives() {
    let make = |groups: bool| {
        let engine = engine();
        let field = IndexField::text("t").languages(&[("de", "german"), ("es", "spanish")]);
        engine
            .create_index(&IndexDefinition::new("i").field(field))
            .unwrap();
        put(&engine, "d:0", &[("t.de", "Wagen Boot")]);
        put(&engine, "d:1", &[("t.es", "coches barco")]);
        put(&engine, "d:2", &[("t.es", "wagen"), ("t.de", "coche")]);
        if groups {
            engine
                .set_synonym_group("i", "g", &["wagen", "coche"])
                .unwrap();
        }
        engine
    };
    let (grouped, plain) = (make(true), make(false));
    let options = SearchOptions::new().with_scores().highlight();
    for (word, typed) in [
        ("wagen", "(wagen|coche)"),
        ("@t.es:wagen", "@t.es:(wagen|coche)"),
        ("@t.de:coche", "@t.de:(coche|wagen)"),
        ("-wagen barco", "-(wagen|coche) barco"),
    ] {
        let a = grouped.search("i", word, &options).unwrap();
        let b = plain.search("i", typed, &options).unwrap();
        assert_eq!(
            format!("{:?}", a.documents),
            format!("{:?}", b.documents),
            "{word}"
        );
    }
}

/// Rows, scores and marks of `word` with the groups, and of `typed` without them.
fn assert_as_typed(analyzer: &str, docs: &[&str], group: &[&str], word: &str, typed: &str) {
    let options = SearchOptions::new().with_scores().highlight();
    let run = |engine: Rations, query: &str| {
        let page = engine.search("i", query, &options).unwrap();
        format!("{:?}", page.documents)
    };
    assert_eq!(
        run(with_analyzer(analyzer, docs, &[group]), word),
        run(with_analyzer(analyzer, docs, &[]), typed),
        "{word} as {typed}"
    );
}

/// `runs` has the stem of `running`; the typed alternative scores it all the same.
#[test]
fn a_member_with_the_stem_of_the_query_word_scores_as_typed() {
    let docs = ["running", "runs fast", "jog"];
    let group = ["running", "runs", "jog"];
    assert_as_typed("english", &docs, &group, "running", "(running|runs|jog)");
}

/// In Turkish `ILIK` is `ılık` (warm), not `ilik` (marrow).
#[test]
fn a_turkish_word_does_not_meet_a_member_by_another_languages_lower_case() {
    let engine = with_analyzer("turkish", &["ılık", "ilik", "kemik"], &[&["ilik", "kemik"]]);
    assert_eq!(found(&engine, "ILIK"), ["d:0"]);
}

/// The words of a text are data: a comma after `wi-fi` changes nothing for the field, so nothing
/// for the group.
#[test]
fn a_split_member_is_met_by_a_word_of_a_text_with_punctuation() {
    for analyzer in ["english", "standard"] {
        let engine = with_analyzer(analyzer, &["wlan", "wi fi"], &[&["wi-fi", "wlan"]]);
        assert_eq!(by_text(&engine, "wi-fi", None), ["d:0", "d:1"]);
        for words in ["wi-fi,", "(wi-fi)", "wi-fi."] {
            assert_eq!(
                by_text(&engine, words, None),
                ["d:0", "d:1"],
                "{analyzer} {words}"
            );
        }
    }
}

#[test]
fn a_should_word_uses_synonyms() {
    let docs = ["red car", "red auto", "red boat", "red vehicle old", "car"];
    let grouped = small(&docs, &[&["car", "auto", "old-vehicle"]]);
    let plain = small(&docs, &[]);
    for dialect in [1, 2] {
        let options = SearchOptions::new()
            .dialect(dialect)
            .explain_score()
            .highlight();
        for (query, typed) in [
            ("red ~car", "red ~(car|auto|(old vehicle))"),
            ("~car", "~(car|auto|(old vehicle))"),
            (
                "red ~(car | boat)",
                "red ~((car|auto|(old vehicle)) | boat)",
            ),
            ("red ~\"car\"", "red ~\"car\""),
            ("red ~ca*", "red ~ca*"),
        ] {
            let found = grouped.search("i", query, &options).unwrap();
            let expected = plain.search("i", typed, &options).unwrap();
            let shown = format!("{:?}", found.documents);
            assert_eq!(shown, format!("{:?}", expected.documents), "{query}");
        }
        let found = grouped.search("i", "red ~car", &options).unwrap();
        assert_eq!(found.total, 4);
        assert_eq!(keys(&found).last().unwrap(), "d:2");
    }
}
