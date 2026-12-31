//! The analyzer `chinese` where its own tests do not look: texts of mixed scripts, long ones and
//! random ones, records that change, and data that arrives where the analyzer is missing.
#![cfg(feature = "chinese")]

mod common;

use std::collections::BTreeSet;
use std::io;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use common::{engine, keys, put};
use proptest::prelude::*;
use rations::analyzer::{Analyzer, Dictionary, Features, Term};
use rations::db::{Config, Database, SnapshotPart};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, Summarize, TextQuery};
use rations::log::LogEntry;
use rations::Error;

const CHINESE: Analyzer = Analyzer::Dictionary(Dictionary::Chinese);

/// Pieces that random texts are made of: words that overlap, particles, marks and other scripts.
const PIECES: &[&str] = &[
    "清华大学",
    "清华",
    "大学",
    "大学生",
    "图书馆",
    "图书",
    "北京",
    "南京市长江大桥",
    "中华人民共和国",
    "研究生命起源",
    "李小福",
    "臺灣大學",
    "的",
    "了",
    "吗",
    "地",
    "我",
    "，",
    "。",
    "！",
    "“",
    "　",
    " ",
    "\n",
    "\0",
    "iPhone",
    "Wi-Fi",
    "C++",
    "15",
    "3.14",
    "50%",
    "ＡＢｃ",
    "１２",
    "é",
    "e\u{301}",
    "İ",
    "ß",
    "Ж",
    "カタカナ",
    "한국",
    "😀",
    "👨\u{200d}👩\u{200d}👧",
    "𠮷",
    "𠀀𠀁",
    "\u{feff}",
    "a_b",
    "\\",
    "+",
    "#",
];

fn text() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        6 => prop::sample::select(PIECES).prop_map(str::to_owned),
        1 => any::<char>().prop_map(String::from),
        1 => (0x4e00u32..0x9fff).prop_map(|c| char::from_u32(c).unwrap().to_string()),
    ];
    prop::collection::vec(piece, 0..24).prop_map(|pieces| pieces.concat())
}

/// Words of a query that need no escape.
fn words() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(&PIECES[..17]), 1..4).prop_map(|p| p.concat())
}

/// An index `i` with one Chinese field `t` over `values`.
fn index(values: &[String]) -> Rations {
    let engine = engine();
    let field = IndexField::text("t").analyzer("chinese");
    let index = IndexDefinition::new("i").prefix("d:").field(field);
    engine.create_index(&index).unwrap();
    for (n, value) in values.iter().enumerate() {
        put(&engine, &format!("d:{n}"), &[("t", value)]);
    }
    engine
}

fn found(engine: &Rations, query: &str) -> Vec<String> {
    let options = SearchOptions::new().no_content().limit(0, 100);
    let page = engine
        .search("i", query, &options)
        .unwrap_or_else(|e| panic!("{query:?}: {e}"));
    let mut keys = keys(&page);
    keys.sort();
    keys
}

/// The words of a text that are not inside a longer one, in order.
fn long_words(terms: &[Term]) -> Vec<&Term> {
    terms
        .chunk_by(|a, b| a.position == b.position)
        .map(|place| place.iter().max_by_key(|term| term.end - term.start))
        .map(|long| long.expect("a place has a term"))
        .collect()
}

/// What holds for the terms of any bytes.
fn check_places(bytes: &[u8], terms: &[Term]) -> Result<(), TestCaseError> {
    let long = long_words(terms);
    for (n, word) in long.iter().enumerate() {
        prop_assert_eq!(word.position as usize, n, "a position is left out");
    }
    for pair in long.windows(2) {
        prop_assert!(pair[0].end <= pair[1].start, "{:?}", pair);
    }
    for term in terms {
        let word = long[term.position as usize];
        prop_assert!(word.start <= term.start && term.end <= word.end);
        let covered = std::str::from_utf8(&bytes[term.start..term.end]);
        prop_assert!(covered.is_ok(), "{:?} cuts a character", term);
        let covered = covered.unwrap().to_lowercase();
        prop_assert_eq!(covered.as_bytes(), &term.text[..]);
        prop_assert!(covered.contains(char::is_alphanumeric));
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn every_span_gives_back_its_word(text in text()) {
        let terms = CHINESE.analyze(text.as_bytes());
        for term in &terms {
            prop_assert!(text.is_char_boundary(term.start) && text.is_char_boundary(term.end));
        }
        check_places(text.as_bytes(), &terms)?;
    }

    #[test]
    fn every_span_of_odd_bytes_gives_back_its_word(
        text in text(),
        odd in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..6),
        cut in any::<prop::sample::Index>(),
    ) {
        let mut bytes = text.into_bytes();
        for (at, byte) in odd {
            bytes.insert(at.index(bytes.len() + 1), byte);
        }
        bytes.truncate(cut.index(bytes.len() + 1));
        check_places(&bytes, &CHINESE.analyze(&bytes))?;
    }

    /// The index agrees with the analyzer: a text finds the documents with all its long words, and a
    /// phrase those with them side by side.
    #[test]
    fn a_search_agrees_with_the_analyzer(
        values in prop::collection::vec(text(), 1..6),
        asked in words(),
    ) {
        let engine = index(&values);
        let query = CHINESE.analyze(asked.as_bytes());
        let query: Vec<&[u8]> = long_words(&query).iter().map(|t| &t.text[..]).collect();
        prop_assume!(!query.is_empty());
        let (mut all, mut side_by_side) = (Vec::new(), Vec::new());
        for (n, value) in values.iter().enumerate() {
            let terms = CHINESE.analyze(value.as_bytes());
            let has = |word: &[u8], at: Option<u32>| {
                terms.iter().any(|t| t.text == word && at.is_none_or(|at| t.position == at))
            };
            if query.iter().all(|word| has(word, None)) {
                all.push(format!("d:{n}"));
            }
            let count = terms.last().map_or(0, |t| t.position + 1);
            if (0..count).any(|at| query.iter().zip(at..).all(|(word, at)| has(word, Some(at)))) {
                side_by_side.push(format!("d:{n}"));
            }
        }
        prop_assert_eq!(found(&engine, &asked), all.clone(), "{}", &asked);
        prop_assert_eq!(found(&engine, &format!("\"{asked}\"")), side_by_side, "{}", &asked);
        let options = SearchOptions::new().no_content().limit(0, 100).text(TextQuery {
            words: asked.clone(),
            ..TextQuery::default()
        });
        let mut by_text = keys(&engine.search("i", "", &options).unwrap());
        by_text.sort();
        prop_assert_eq!(by_text, all);
    }

    /// Without its tags a highlight is the text, and what is marked is a word of it; a summary holds
    /// whole characters of the text.
    #[test]
    fn a_highlight_changes_no_character(value in text(), asked in words(), len in 0u32..12, frags in 1u32..4) {
        prop_assume!(!value.contains(['<', '>']));
        let engine = index(std::slice::from_ref(&value));
        let first = |options: SearchOptions| {
            let page = engine.search("i", &asked, &options).unwrap();
            let bytes = page.documents.first().map(|d| d.fields[0].1.clone());
            bytes.map(|bytes| String::from_utf8(bytes).expect("a character is cut"))
        };
        let Some(marked) = first(SearchOptions::new().highlight()) else {
            return Ok(());
        };
        prop_assert_eq!(marked.replace("<b>", "").replace("</b>", ""), &value[..]);
        let terms = CHINESE.analyze(value.as_bytes());
        let (mut at, mut from) = (0, None);
        let mut rest = marked.as_str();
        while let Some(tag) = rest.find('<') {
            at += tag;
            if rest[tag..].starts_with("<b>") {
                from = Some(at);
                prop_assert!(terms.iter().any(|t| t.start == at), "{}", &marked);
                rest = &rest[tag + 3..];
            } else {
                prop_assert!(from.take().is_some_and(|from| from < at));
                prop_assert!(terms.iter().any(|t| t.end == at), "{}", &marked);
                rest = &rest[tag + 4..];
            }
        }
        let summary = Summarize {
            len: Some(len),
            frags: Some(frags),
            separator: Some("|".to_owned()),
            ..Summarize::default()
        };
        let cut = first(SearchOptions::new().summarize_with(summary)).unwrap();
        prop_assume!(!value.contains('|'));
        let flat = |text: &str| text.split_whitespace().collect::<String>();
        for piece in cut.split('|') {
            prop_assert!(flat(&value).contains(&flat(piece)), "{:?} of {:?}", piece, &value);
        }
    }

    /// After changes and deletes the index finds what one made afresh finds, and nothing of before.
    #[test]
    fn a_changed_record_leaves_no_word_behind(
        before in prop::collection::vec(text(), 1..5),
        after in prop::collection::vec(prop::option::of(text()), 5),
    ) {
        let engine = index(&before);
        let mut left = Vec::new();
        for (n, old) in before.iter().enumerate() {
            let key = format!("d:{n}");
            match &after[n] {
                Some(value) => {
                    put(&engine, &key, &[("t", value)]);
                    left.push((key, value.clone()));
                }
                None if n % 2 == 0 => {
                    assert!(engine.delete(&key));
                }
                None => {
                    // The value goes, the record stays.
                    put(&engine, &key, &[("other", old)]);
                    engine.hash_remove(&key, &["t"]).unwrap();
                }
            }
        }
        let terms = |text: &str| -> BTreeSet<Vec<u8>> {
            CHINESE.analyze(text.as_bytes()).into_iter().map(|t| t.text).collect()
        };
        for word in before.iter().flat_map(|old| terms(old)) {
            let word = String::from_utf8(word).unwrap();
            if !word.chars().all(char::is_alphanumeric) || word.chars().count() < 2 {
                continue;
            }
            // As a pattern a word is not cut again, so this asks for the stored terms.
            let expected: Vec<String> = left
                .iter()
                .filter(|(_, text)| {
                    terms(text).iter().any(|t| t.starts_with(word.as_bytes()))
                })
                .map(|(key, _)| key.clone())
                .collect();
            prop_assert_eq!(found(&engine, &format!("{word}*")), expected, "{}", word);
        }
    }
}

/// A long text without a break takes time in proportion to its length.
#[test]
fn a_long_text_without_a_break_is_cut_in_time() {
    let start = Instant::now();
    for (piece, words) in [
        ("我来到北京清华大学图书馆", true),
        ("龘", true),
        ("a", true),
        ("7", true),
        ("a1", true),
        ("Ａ", true),
        ("𠮷", true),
        ("😀", false),
        ("。", false),
        ("的", false),
        ("-", false),
    ] {
        let text = piece.repeat(300_000 / piece.len());
        let terms = CHINESE.analyze(text.as_bytes());
        assert_eq!(!terms.is_empty(), words, "{piece}");
        assert!(terms.iter().all(|t| text.is_char_boundary(t.start)));
        assert!(terms.iter().all(|t| text.is_char_boundary(t.end)));
    }
    let text = "我来到北京清华大学图书馆，".repeat(3000);
    let engine = index(&[text]);
    let summary = Summarize {
        frags: Some(50),
        ..Summarize::default()
    };
    let options = SearchOptions::new().highlight().summarize_with(summary);
    let page = engine.search("i", "图书馆", &options).unwrap();
    assert_eq!(page.total, 1);
    let taken = start.elapsed();
    assert!(taken < Duration::from_secs(60), "{taken:?}");
}

/// Words that the dictionary holds with a capital letter are found in either case, as other words
/// with Latin letters are.
#[test]
fn a_word_with_a_latin_letter_is_found_in_either_case() {
    let values = [
        "一件T恤",
        "一件t恤",
        "买了U盘",
        "买了u盘",
        "卡拉OK",
        "卡拉ok",
    ];
    let engine = index(&values.map(str::to_owned));
    let mut wrong = Vec::new();
    for (upper, lower, expected) in [
        ("T恤", "t恤", ["d:0", "d:1"]),
        ("U盘", "u盘", ["d:2", "d:3"]),
        ("卡拉OK", "卡拉ok", ["d:4", "d:5"]),
    ] {
        for query in [upper, lower] {
            let got = found(&engine, query);
            if got != expected {
                wrong.push(format!("{query}: {got:?}, not {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Patterns, fuzzy terms and distances next to other scripts.
#[test]
fn patterns_fuzzy_and_slop_among_other_scripts() {
    let values = [
        "用iPhone拍照",
        "清华大学😀图书馆",
        "清华大学，３层，图书馆",
        "北京amazon大厦",
        "𠮷野家餐厅",
    ];
    let engine = index(&values.map(str::to_owned));
    for (query, expected) in [
        ("ipho*", vec!["d:0"]),
        ("IPHO*", vec!["d:0"]),
        ("*mazo*", vec!["d:3"]),
        ("%iphona%", vec!["d:0"]),
        ("%清华大雪%", vec!["d:1", "d:2"]),
        ("%%清华小雪%%", vec!["d:1", "d:2"]),
        ("“清华大*", vec!["d:1", "d:2"]),
        // An emoji takes no place, a number does.
        ("\"清华大学 图书馆\"", vec!["d:1"]),
        ("\"清华大学 ３ 层 图书馆\"", vec!["d:2"]),
        ("北京 -amazon", vec![]),
        ("北京 | 清华", vec!["d:1", "d:2", "d:3"]),
    ] {
        assert_eq!(found(&engine, query), expected, "{query}");
    }
    let near = |slop| {
        let options = SearchOptions::new().no_content().slop(slop).in_order();
        let mut keys = keys(&engine.search("i", "清华大学 图书馆", &options).unwrap());
        keys.sort();
        keys
    };
    assert_eq!(near(0), ["d:1"]);
    assert_eq!(near(1), ["d:1"]);
    assert_eq!(near(2), ["d:1", "d:2"]);
}

// ---- data that arrives where the analyzer is missing ----

fn database(features: Features) -> Database {
    Database::new(Config {
        log_enabled: true,
        features,
        ..Config::default()
    })
}

/// One step of the life of the indexes; a plain one stands beside the Chinese one.
type Step = (&'static str, fn(&Rations) -> rations::Result<()>);

fn chinese() -> IndexField {
    IndexField::text("t").analyzer("chinese")
}

const STEPS: &[Step] = &[
    ("plain a", |e| {
        let index = IndexDefinition::new("a").prefix("a:");
        e.create_index(&index.field(IndexField::text("x")))
    }),
    ("chinese m", |e| {
        let index = IndexDefinition::new("m").prefix("m:");
        e.create_index(&index.field(chinese()))
    }),
    ("hidden m", |e| {
        let index = IndexDefinition::new("m").prefix("m:");
        e.create_index(&index.field(chinese().no_index()))
    }),
    ("plain z", |e| {
        let index = IndexDefinition::new("z").prefix("z:");
        e.create_index(&index.field(IndexField::text("x")))
    }),
    ("alter a", |e| e.alter_index("a", &[chinese()])),
    ("alter z", |e| {
        e.alter_index("z", &[IndexField::text("v").analyzer("spanish")])
    }),
    ("drop a", |e| e.drop_index("a", false)),
    ("drop m", |e| e.drop_index("m", true)),
];

/// The indexes with the Chinese analyzer now.
fn chinese_indexes(engine: &Rations) -> Vec<String> {
    let names = engine.list_indexes().unwrap();
    names
        .into_iter()
        .filter(|name| {
            let def = engine.definition(name).unwrap();
            def.attributes
                .iter()
                .any(|a| a.analyzer.as_deref() == Some("chinese"))
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(150))]

    /// Whatever the order: a snapshot and the log after it are refused where the analyzer is missing
    /// exactly if one of them has a Chinese index, and the error names one of those. A database with the
    /// analyzer takes all of it, also what another had taken before it stopped.
    #[test]
    fn a_missing_analyzer_is_met_in_every_order(
        steps in prop::collection::vec(prop::sample::select(STEPS), 1..8),
        cut in any::<prop::sample::Index>(),
    ) {
        let master = Rations::over(database(Features::default()));
        let write = |n: usize| {
            for prefix in ["a", "m", "z"] {
                put(&master, &format!("{prefix}:{n}"), &[("t", "清华大学"), ("x", "word")]);
            }
        };
        write(0);
        let cut = cut.index(steps.len() + 1);
        let mut snapshot = Vec::new();
        let mut since = 0;
        let mut met = BTreeSet::new();
        for (n, step) in steps.iter().map(Some).chain([None]).enumerate() {
            if n == cut {
                since = master.db().latest_lsn() + 1;
                master.db().snapshot_to(&mut snapshot).unwrap();
                met = chinese_indexes(&master).into_iter().collect();
            }
            if let Some((_, run)) = step {
                // A step that does not fit where it stands changes nothing.
                let _ = run(&master);
                write(n + 1);
                if n >= cut {
                    met.extend(chinese_indexes(&master));
                }
            }
        }
        let names: Vec<_> = steps.iter().map(|step| step.0).collect();
        let entries = master.db().log_from(since).unwrap();

        let without = database(Features::none());
        let result = without.restore_bytes(&snapshot, &entries);
        match &result {
            Ok(()) => prop_assert!(met.is_empty(), "{:?} at {}: {:?} taken", names, cut, met),
            Err(Error::MissingAnalyzer { index, analyzer, .. }) => {
                prop_assert!(met.contains(index), "{:?} at {}: {}", names, cut, index);
                prop_assert_eq!(analyzer, "chinese");
            }
            Err(other) => prop_assert!(false, "{:?} at {}: {}", names, cut, other),
        }
        let shards = database(Features::none());
        let by_shard = shards.restore_by_shard(&snapshot[..]).and_then(|mut restored| {
            entries.iter().try_for_each(|entry| shards.apply_restored(&mut restored, entry))
        });
        prop_assert_eq!(by_shard.is_ok(), result.is_ok(), "{:?} at {}: {:?}", names, cut, by_shard);

        // The pod restarts with the analyzer, from a snapshot of what it had when it stopped.
        let stopped = database(Features::none());
        let log = master.db().log_from(1).unwrap();
        let applied = log.iter().take_while(|entry| stopped.apply(entry).is_ok()).count();
        let mut held = Vec::new();
        stopped.snapshot_to(&mut held).unwrap();
        let recovered = database(Features::default());
        recovered.restore_bytes(&held, &[]).unwrap();
        for entry in &log[applied..] {
            recovered.apply(entry).unwrap();
        }
        let recovered = Rations::over(recovered);
        prop_assert_eq!(recovered.list_indexes().unwrap(), master.list_indexes().unwrap());
        for name in master.list_indexes().unwrap() {
            for query in ["*", "大学", "word"] {
                let search = |engine: &Rations| {
                    let page = engine.search(&name, query, &SearchOptions::new().no_content());
                    page.map(|page| {
                        let mut keys = keys(&page);
                        keys.sort();
                        keys
                    })
                    .map_err(|e| e.to_string())
                };
                prop_assert_eq!(search(&recovered), search(&master), "{:?}: {}", names, query);
            }
        }
    }
}

const SHARDS: usize = 3;

/// A database that has applied `entries`.
fn following(features: Features, entries: &[LogEntry]) -> Database {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(SHARDS).unwrap(),
        log_enabled: true,
        features,
        ..Config::default()
    });
    for entry in entries {
        db.apply(entry).unwrap();
    }
    db
}

/// A snapshot of `source` with the entries between its shards, and the LSN of the first entry after
/// it. `source` applies `new` right after its shard `at` was read.
fn sent(source: &Database, at: usize, new: &[LogEntry]) -> (Vec<SnapshotPart>, u64) {
    let mut next = source.latest_lsn() + 1;
    let (mut parts, mut bytes, mut shard) = (Vec::new(), Vec::new(), 0);
    let written = source.snapshot_between_shards(&mut bytes, |bytes, lsn| {
        if next <= lsn {
            let mut entries = source.log_from(next).unwrap();
            entries.retain(|entry| entry.lsn <= lsn);
            next = lsn + 1;
            parts.push(SnapshotPart::Bytes(std::mem::take(bytes)));
            parts.push(SnapshotPart::Entries(entries));
        }
        if shard == at {
            new.iter()
                .try_for_each(|entry| source.apply(entry))
                .map_err(io::Error::other)?;
        }
        shard += 1;
        Ok(())
    });
    written.unwrap();
    assert!(at < shard, "the snapshot has only {shard} shards");
    parts.push(SnapshotPart::Bytes(bytes));
    (parts, next)
}

/// The index arrives between any two shards, and the log ends at any of its entries: also right after
/// an alter was announced, when nothing else names the analyzer.
#[test]
fn a_missing_analyzer_is_met_between_the_shards() {
    let missing =
        |result: &rations::Result<()>| matches!(result, Err(Error::MissingAnalyzer { .. }));
    let (mut by_entry, mut by_shard, mut announced) = (0, 0, 0);
    for name in ["chinese m", "hidden m", "alter a", "hidden alter a"] {
        let master = Rations::over(database(Features::default()));
        for index in ["a", "z"] {
            let index = IndexDefinition::new(index).prefix(&format!("{index}:"));
            master
                .create_index(&index.field(IndexField::text("x")))
                .unwrap();
        }
        for n in 0..9 {
            put(
                &master,
                &format!("a:{n}"),
                &[("t", "清华大学"), ("x", "word")],
            );
        }
        let before = usize::try_from(master.db().latest_lsn()).unwrap();
        match STEPS.iter().find(|step| step.0 == name) {
            Some((_, run)) => run(&master).unwrap(),
            None => master.alter_index("a", &[chinese().no_index()]).unwrap(),
        }
        let log = master.db().log_from(1).unwrap();
        let (old, new) = log.split_at(before);
        for upto in 1..=new.len() {
            let new = &new[..upto];
            // What the source has in the end says whether it may be taken.
            let mut whole = Vec::new();
            let source = following(Features::default(), old);
            new.iter().for_each(|entry| source.apply(entry).unwrap());
            source.snapshot_to(&mut whole).unwrap();
            let refused = missing(&database(Features::none()).restore_bytes(&whole, &[]));
            assert!(refused || name.ends_with('m'), "{name}, {upto} entries");

            // The definitions, `a` and `z`; after the last shard they come behind the snapshot.
            for at in 0..3 * SHARDS {
                let source = following(Features::default(), old);
                let (parts, next) = sent(&source, at, new);
                let source = Rations::over(source);
                let load = |features, parts: &[SnapshotPart]| {
                    let db = following(features, &[]);
                    let mut restored = db.restore_with_entries(parts.iter().cloned().map(Ok))?;
                    for entry in source.db().log_from(next).unwrap() {
                        db.apply_restored(&mut restored, &entry)?;
                    }
                    rations::Result::Ok(db)
                };
                let what = format!("{name}, {upto} entries after shard {at}");
                let result = load(Features::none(), &parts).map(drop);
                assert_eq!(missing(&result), refused, "{what}: {result:?}");
                assert_eq!(result.is_ok(), !refused, "{what}: {result:?}");
                let taken = Rations::over(load(Features::default(), &parts).unwrap());
                assert_eq!(
                    taken.list_indexes().unwrap(),
                    source.list_indexes().unwrap(),
                    "{what}"
                );

                // Nothing after the entries has arrived.
                let is_entries = |part: &SnapshotPart| matches!(part, SnapshotPart::Entries(_));
                if let Some(entries) = parts.iter().position(is_entries).filter(|_| refused) {
                    let at_once = missing(&load(Features::none(), &parts[..=entries]).map(drop));
                    *(if at_once {
                        &mut by_entry
                    } else {
                        &mut by_shard
                    }) += 1;
                    announced += usize::from(at_once && upto == 1 && name.contains("alter"));
                }
            }
        }
    }
    // Some entries are of a shard that was still to come, and are met in there.
    assert!(
        by_entry > 20 && by_shard > 0 && announced > 0,
        "{by_entry} {by_shard} {announced}"
    );
}
