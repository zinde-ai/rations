//! The analyzers `japanese` and `korean` where their own tests do not look: texts of mixed scripts, long
//! ones and random ones, an index altered while it is written to, databases with other directories in
//! one process, and folders that are not what their names say.
#![cfg(all(feature = "japanese", feature = "korean"))]

mod common;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use common::{dictionaries, engine_with_dictionaries, keys, put};
use proptest::prelude::*;
use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Term, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, Summarize, TextQuery};
use rations::Error;

const BOTH: [&str; 2] = ["japanese", "korean"];

/// Pieces that random texts are made of: words of both languages, grammar, marks and other scripts.
const PIECES: &[&str] = &[
    "東京都",
    "京都",
    "食べました",
    "読んだ",
    "人々",
    "佐々木",
    "時々",
    "学問のすゝめ",
    "いすゞ",
    "コーヒー",
    "ｺｰﾋｰ",
    "ｶﾞﾗｽ",
    "か\u{3099}っこう",
    "㍿",
    "㌔",
    "は",
    "に",
    "ました",
    "학교에서",
    "도서관은",
    "만났습니다",
    "예쁜",
    "했다",
    "갔어요",
    "오다",
    "왔다",
    "기시다",
    "기시다는",
    "에서",
    "를",
    "\u{1112}\u{1161}\u{11ab}국",
    "ㅋㅋㅋ",
    "漢字",
    "清华大学",
    "、",
    "。",
    "「",
    "」",
    "・",
    "ー",
    "〜",
    "　",
    " ",
    "\n",
    "\0",
    "iPhone",
    "Wi-Fi",
    "C++",
    "15",
    "3.14",
    "ＡＢｃ",
    "１２",
    "Ｔシャツ",
    "é",
    "e\u{301}",
    "İ",
    "ı",
    "ß",
    "ŉ",
    "ﬁ",
    "Ж",
    "😀",
    "👨\u{200d}👩\u{200d}👧",
    "🇯🇵",
    "𠮷野家",
    "\u{feff}",
    "\u{fe0f}",
    "葛\u{e0100}",
    "a_b",
    "\\",
    "/",
    "+",
    "*",
    "½",
    "²",
    "①",
    "々",
    "ท",
    "\u{a0}",
    "\u{301}",
    "\u{345}",
];

fn text() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        6 => prop::sample::select(PIECES).prop_map(str::to_owned),
        1 => any::<char>().prop_map(String::from),
        1 => (0x4e00u32..0x9fff).prop_map(|c| char::from_u32(c).unwrap().to_string()),
        1 => (0x3041u32..0x30ff).prop_map(|c| char::from_u32(c).unwrap().to_string()),
        1 => (0xac00u32..0xd7a3).prop_map(|c| char::from_u32(c).unwrap().to_string()),
    ];
    prop::collection::vec(piece, 0..20).prop_map(|pieces| pieces.concat())
}

/// Words of a query that need no escape.
fn words() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(&PIECES[..34]), 1..4).prop_map(|p| p.concat())
}

/// One engine for the calls that need no index. It keeps both dictionaries open for all the tests.
fn shared() -> &'static Rations {
    static ENGINE: OnceLock<Rations> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let engine = engine_with_dictionaries();
        for analyzer in BOTH {
            let field = IndexField::text("t").analyzer(analyzer);
            let index = IndexDefinition::new(analyzer).prefix("none:").field(field);
            engine.create_index(&index).unwrap();
        }
        engine
    })
}

fn named(analyzer: &str) -> AnalyzerRef {
    AnalyzerRef::Builtin(analyzer.to_owned())
}

fn terms(analyzer: &str, text: &[u8]) -> Vec<Term> {
    shared().analyze(named(analyzer), text).unwrap()
}

/// The words of `terms`, each with all its readings: those at one position.
fn readings(terms: &[Term]) -> Vec<Vec<String>> {
    terms
        .chunk_by(|a, b| a.position == b.position)
        .map(spelled)
        .collect()
}

/// Whether two words have a reading in common.
fn meets(a: &[String], b: &[String]) -> bool {
    a.iter().any(|reading| b.contains(reading))
}

/// The texts of the terms.
fn spelled(terms: &[Term]) -> Vec<String> {
    let text = |term: &Term| String::from_utf8(term.text.clone()).unwrap();
    terms.iter().map(text).collect()
}

/// An index `i` with one field `t` over `values`.
fn index(analyzer: &str, values: &[String]) -> Rations {
    shared();
    let engine = engine_with_dictionaries();
    let field = IndexField::text("t").analyzer(analyzer);
    let index = IndexDefinition::new("i").prefix("d:").field(field);
    engine.create_index(&index).unwrap();
    for (n, value) in values.iter().enumerate() {
        put(&engine, &format!("d:{n}"), &[("t", value)]);
    }
    engine
}

fn sorted(mut keys: Vec<String>) -> Vec<String> {
    keys.sort();
    keys
}

fn found(engine: &Rations, query: &str) -> Vec<String> {
    let options = SearchOptions::new().no_content().limit(0, 100);
    let page = engine
        .search("i", query, &options)
        .unwrap_or_else(|e| panic!("{query:?}: {e}"));
    sorted(keys(&page))
}

fn found_text(engine: &Rations, words: &str, analyzer: Option<AnalyzerRef>) -> Vec<String> {
    let options = SearchOptions::new().no_content().limit(0, 100);
    let options = options.text(TextQuery {
        words: words.to_owned(),
        analyzer,
        ..TextQuery::default()
    });
    let page = engine.search("i", "", &options);
    sorted(keys(&page.unwrap_or_else(|e| panic!("{words:?}: {e}"))))
}

/// What holds for the terms of any bytes.
fn check_places(bytes: &[u8], terms: &[Term]) -> Result<(), TestCaseError> {
    for (n, word) in terms.chunk_by(|a, b| a.position == b.position).enumerate() {
        prop_assert_eq!(word[0].position as usize, n, "a position is left out");
        // Only a noun that may be a verb has two readings: the second is its start.
        prop_assert!(word.len() <= 2);
        if let [noun, stem] = word {
            prop_assert!(noun.text.starts_with(&stem.text) && noun.text.ends_with("다".as_bytes()));
            prop_assert!(noun.start == stem.start && stem.end < noun.end);
        }
    }
    for term in terms {
        prop_assert!(term.start < term.end && term.end <= bytes.len());
        let covered = std::str::from_utf8(&bytes[term.start..term.end]);
        prop_assert!(covered.is_ok(), "{:?} cuts a character", term);
        let written = std::str::from_utf8(&term.text);
        prop_assert!(written.is_ok(), "{:?} is no text", term);
        prop_assert!(written.unwrap().contains(char::is_alphanumeric));
        prop_assert_eq!(written.unwrap().trim(), written.unwrap());
    }
    for pair in terms.windows(2) {
        // Two parts of a Korean word may share its bytes.
        let same = (pair[0].start, pair[0].end) == (pair[1].start, pair[1].end)
            || pair[0].position == pair[1].position;
        prop_assert!(same || pair[0].end <= pair[1].start, "{:?}", pair);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    #[test]
    fn every_range_is_whole_characters(
        analyzer in prop::sample::select(&BOTH[..]),
        text in text(),
        odd in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..6),
        cut in any::<prop::sample::Index>(),
    ) {
        let found = terms(analyzer, text.as_bytes());
        for term in &found {
            prop_assert!(text.is_char_boundary(term.start) && text.is_char_boundary(term.end));
        }
        check_places(text.as_bytes(), &found)?;
        let mut bytes = text.into_bytes();
        for (at, byte) in odd {
            bytes.insert(at.index(bytes.len() + 1), byte);
        }
        bytes.truncate(cut.index(bytes.len() + 1));
        check_places(&bytes, &terms(analyzer, &bytes))?;
    }

    /// The case of a letter makes no difference to the cut or to the terms.
    #[test]
    fn the_case_makes_no_difference(
        analyzer in prop::sample::select(&BOTH[..]),
        pieces in prop::collection::vec(prop::sample::select(&[
            "Ｔシャツ", "ｉＰｏｄ", "iPhone", "Wi-Fi", "CD", "ＣＤ", "é", "ö", "ж", "東京", "は",
            "학교", "에서", " ", "15", "A", "b", "NHK", "ｎｈｋ",
        ][..]), 0..12),
    ) {
        let text = pieces.concat();
        let places = |text: &str| -> Vec<_> {
            terms(analyzer, text.as_bytes()).into_iter().map(|t| (t.text, t.start, t.end)).collect()
        };
        let expected = places(&text);
        prop_assert_eq!(places(&text.to_uppercase()), expected.clone(), "{}", &text);
        prop_assert_eq!(places(&text.to_lowercase()), expected, "{}", &text);
    }

    /// The index agrees with the analyzer: a text finds the documents with all its words, and a
    /// phrase those with them side by side.
    #[test]
    fn a_search_agrees_with_the_analyzer(
        analyzer in prop::sample::select(&BOTH[..]),
        values in prop::collection::vec(text(), 1..6),
        asked in words(),
    ) {
        // The text with the query in it has the best chance to be found.
        let values: Vec<String> =
            values.into_iter().chain([asked.clone(), format!("{asked}{asked}")]).collect();
        let engine = index(analyzer, &values);
        let query = readings(&terms(analyzer, asked.as_bytes()));
        prop_assume!(!query.is_empty());
        let (mut all, mut side_by_side) = (Vec::new(), Vec::new());
        for (n, value) in values.iter().enumerate() {
            let stored = readings(&terms(analyzer, value.as_bytes()));
            if query.iter().all(|word| stored.iter().any(|held| meets(word, held))) {
                all.push(format!("d:{n}"));
            }
            let same = |part: &[Vec<String>]| part.iter().zip(&query).all(|(a, b)| meets(a, b));
            if stored.windows(query.len()).any(same) {
                side_by_side.push(format!("d:{n}"));
            }
        }
        let itself = format!("d:{}", values.len() - 2);
        prop_assert!(side_by_side.contains(&itself));
        prop_assert_eq!(found(&engine, &asked), all.clone(), "{}", &asked);
        prop_assert_eq!(found(&engine, &format!("\"{asked}\"")), side_by_side, "{}", &asked);
        prop_assert_eq!(found_text(&engine, &asked, None), all.clone(), "{}", &asked);
        prop_assert_eq!(found_text(&engine, &asked, Some(named(analyzer))), all, "{}", &asked);
    }

    /// Without its tags a highlight is the text, what is marked starts and ends with a word, and all
    /// words of the query are marked; a summary holds whole characters of the text.
    #[test]
    fn a_highlight_changes_no_character(
        analyzer in prop::sample::select(&BOTH[..]),
        around in (text(), text()),
        asked in words(),
        len in 0u32..12,
        frags in 1u32..4,
    ) {
        let value = format!("{}\u{3000}{asked}\u{3000}{}", around.0, around.1);
        prop_assume!(!value.contains(['<', '>', '|']));
        let engine = index(analyzer, std::slice::from_ref(&value));
        let first = |options: SearchOptions| {
            let page = engine.search("i", &asked, &options).unwrap();
            let bytes = page.documents.first().map(|d| d.fields[0].1.clone());
            bytes.map(|bytes| String::from_utf8(bytes).expect("a character is cut"))
        };
        let Some(marked) = first(SearchOptions::new().highlight()) else {
            return Ok(());
        };
        prop_assert_eq!(marked.replace("<b>", "").replace("</b>", ""), &value[..]);
        let stored = terms(analyzer, value.as_bytes());
        let query: BTreeSet<_> =
            terms(analyzer, asked.as_bytes()).into_iter().map(|t| t.text).collect();
        let hits: Vec<&Term> = stored.iter().filter(|t| query.contains(&t.text)).collect();
        let (mut at, mut from, mut spans) = (0, None, Vec::new());
        let mut rest = marked.as_str();
        while let Some(tag) = rest.find('<') {
            at += tag;
            if rest[tag..].starts_with("<b>") {
                from = Some(at);
                prop_assert!(hits.iter().any(|t| t.start == at), "{}", &marked);
                rest = &rest[tag + 3..];
            } else {
                let from = from.take();
                prop_assert!(from.is_some_and(|from| from < at), "{}", &marked);
                prop_assert!(hits.iter().any(|t| t.end == at), "{}", &marked);
                spans.push((from.unwrap(), at));
                rest = &rest[tag + 4..];
            }
        }
        for hit in &hits {
            let marks = spans.iter().any(|(from, to)| *from <= hit.start && hit.end <= *to);
            prop_assert!(marks, "{:?} is not marked: {}", hit, &marked);
        }
        let summary = Summarize {
            len: Some(len),
            frags: Some(frags),
            separator: Some("|".to_owned()),
            ..Summarize::default()
        };
        let cut = first(SearchOptions::new().summarize_with(summary)).unwrap();
        let flat = |text: &str| text.split_whitespace().collect::<String>();
        for piece in cut.split('|') {
            prop_assert!(flat(&value).contains(&flat(piece)), "{:?} of {:?}", piece, &value);
        }
    }

    /// After changes and deletes the index finds what one made afresh finds, and nothing of before.
    #[test]
    fn a_changed_record_leaves_no_word_behind(
        analyzer in prop::sample::select(&BOTH[..]),
        before in prop::collection::vec(text(), 1..5),
        after in prop::collection::vec(prop::option::of(text()), 5),
    ) {
        let engine = index(analyzer, &before);
        let mut left = Vec::new();
        for (n, old) in before.iter().enumerate() {
            let key = format!("d:{n}");
            match &after[n] {
                Some(value) => {
                    put(&engine, &key, &[("t", value)]);
                    left.push((key, value.clone()));
                }
                None if n % 2 == 0 => prop_assert!(engine.delete(&key)),
                None => {
                    // The value goes, the record stays.
                    put(&engine, &key, &[("other", old)]);
                    engine.hash_remove(&key, &["t"]).unwrap();
                }
            }
        }
        for word in before.iter().flat_map(|old| spelled(&terms(analyzer, old.as_bytes()))) {
            if !word.chars().all(char::is_alphanumeric) || word.chars().count() < 2 {
                continue;
            }
            // A pattern is not cut, so this asks for the stored terms.
            let expected: Vec<String> = left
                .iter()
                .filter(|(_, text)| {
                    let stored = spelled(&terms(analyzer, text.as_bytes()));
                    stored.iter().any(|t| t.starts_with(&word))
                })
                .map(|(key, _)| key.clone())
                .collect();
            prop_assert_eq!(found(&engine, &format!("{word}*")), expected, "{}", word);
        }
    }
}

/// What a text of other scripts and signs gives. Each is found by the word itself.
#[test]
fn words_of_odd_letters_are_found() {
    for (analyzer, text, query) in [
        // Iteration marks and long vowels.
        ("japanese", "多くの人々が集まる", "人々"),
        ("japanese", "佐々木さんに会った", "佐々木"),
        ("japanese", "時々コーヒーを飲む", "コーヒー"),
        ("japanese", "時々コーヒーを飲む", "時々"),
        // Letters in half width, with a sign for the voice of its own.
        ("japanese", "ｶﾞﾗｽのｺｰﾋｰ", "ｺｰﾋｰ"),
        ("japanese", "値段は１２００円です", "円"),
        // A character outside the basic plane, and one with a selector.
        ("japanese", "𠮷野家で食べる", "食べる"),
        ("japanese", "東京😀大阪", "大阪"),
        ("japanese", "👨\u{200d}👩\u{200d}👧家族", "家族"),
        ("japanese", "iPhoneを買った", "iphone"),
        ("korean", "학교😀도서관", "학교"),
        ("korean", "漢字를 배운다", "漢字"),
        ("korean", "iPhone을 샀다", "iPhone"),
        ("korean", "서울特別市", "서울"),
        ("korean", "ＡＢＣ 마트", "마트"),
    ] {
        let engine = index(analyzer, &[text.to_owned(), "犬".to_owned()]);
        assert_eq!(
            found(&engine, query),
            ["d:0"],
            "{analyzer}: {query} in {text}"
        );
    }
}

/// A word finds a text that has it with something else beside it, as people write.
#[test]
fn everyday_words_are_found_in_sentences() {
    for (analyzer, text, words) in [
        (
            "japanese",
            "昨日、新しいノートパソコンを秋葉原で購入しましたが、まだ届いていません。",
            &["昨日", "新しい", "ノート", "パソコン", "購入", "届く"][..],
        ),
        (
            "japanese",
            "お問い合わせは平日の午前9時から午後5時まで受け付けております。",
            &["平日", "午前", "午後", "受け付ける"],
        ),
        (
            "korean",
            "어제 새로운 노트북을 용산에서 구매했지만 아직 도착하지 않았습니다.",
            &["어제", "새롭다", "노트북", "용산", "구매", "도착"],
        ),
        (
            "korean",
            "고객센터는 평일 오전 9시부터 오후 6시까지 운영합니다",
            &["고객", "센터", "평일", "오전", "오후", "운영"],
        ),
    ] {
        let engine = index(analyzer, &[text.to_owned()]);
        for word in words {
            assert_eq!(
                found(&engine, word),
                ["d:0"],
                "{analyzer}: {word} in {text}"
            );
        }
        // What was indexed is found when it is asked for as a whole.
        assert_eq!(found_text(&engine, text, None), ["d:0"], "{text}");
    }
}

/// Patterns, fuzzy terms and distances next to other scripts.
#[test]
fn patterns_fuzzy_and_slop_among_other_scripts() {
    let values = [
        "iPhoneで写真を撮る",
        "東京の大学😀図書館",
        "東京の大学、３階、図書館",
        "京都amazon大阪",
    ];
    let engine = index("japanese", &values.map(str::to_owned));
    for (query, expected) in [
        ("ipho*", vec!["d:0"]),
        ("IPHO*", vec!["d:0"]),
        ("*mazo*", vec!["d:3"]),
        ("%iphona%", vec!["d:0"]),
        ("%図書室%", vec!["d:1", "d:2"]),
        ("%%図鑑室%%", vec!["d:1", "d:2"]),
        ("「図書*", vec!["d:1", "d:2"]),
        // An emoji takes no place and a particle neither.
        ("\"大学 図書館\"", vec!["d:1"]),
        ("\"大学の図書館\"", vec!["d:1"]),
        ("\"東京 大学\"", vec!["d:1", "d:2"]),
        ("京都 -amazon", vec![]),
        ("京都 | 東京", vec!["d:1", "d:2", "d:3"]),
        ("(京都|東京) 図書館", vec!["d:1", "d:2"]),
    ] {
        assert_eq!(found(&engine, query), expected, "{query}");
    }
    let near = |slop| {
        let options = SearchOptions::new().no_content().slop(slop).in_order();
        sorted(keys(&engine.search("i", "大学 図書館", &options).unwrap()))
    };
    assert_eq!(near(0), ["d:1"]);
    assert_eq!(near(1), ["d:1"]);
    assert_eq!(near(2), ["d:1", "d:2"]);

    let values = ["학교에서 만난 친구", "학교 앞 도서관", "Wi-Fi 도서관"];
    let engine = index("korean", &values.map(str::to_owned));
    for (query, expected) in [
        ("학교*", vec!["d:0", "d:1"]),
        ("*친구", vec!["d:0"]),
        ("%학고%", vec!["d:0", "d:1"]),
        ("\"학교 만나다\"", vec!["d:0"]),
        ("\"학교 도서관\"", vec![]),
        ("\"학교 앞 도서관\"", vec!["d:1"]),
        ("도서관 -학교", vec!["d:2"]),
        ("wi\\-fi", vec!["d:2"]),
    ] {
        assert_eq!(found(&engine, query), expected, "{query}");
    }
}

/// A long text without a break is indexed, found and highlighted in time in proportion to its length.
#[test]
fn a_long_text_without_a_break_is_found_in_time() {
    shared();
    let start = Instant::now();
    for (analyzer, piece, query) in [
        ("japanese", "東京都に住んでいます", "住む"),
        ("japanese", "すもももももももものうち", "もも"),
        ("japanese", "々", ""),
        ("japanese", "゙", ""),
        ("japanese", "ｱ", ""),
        ("japanese", "ー", ""),
        ("korean", "학교에서친구를만났습니다", "친구"),
        ("korean", "ㅋ", ""),
        ("korean", "\u{1161}", ""),
        ("korean", "뷁", ""),
    ] {
        let text = piece.repeat(300_000 / piece.len());
        let engine = index(analyzer, &[text]);
        if query.is_empty() {
            continue;
        }
        let summary = Summarize {
            frags: Some(50),
            ..Summarize::default()
        };
        let options = SearchOptions::new().highlight().summarize_with(summary);
        let page = engine.search("i", query, &options).unwrap();
        assert_eq!(page.total, 1, "{query}");
        assert!(String::from_utf8(page.documents[0].fields[0].1.clone()).is_ok());
    }
    let taken = start.elapsed();
    assert!(taken < Duration::from_secs(90), "{taken:?}");
}

/// A custom analyzer over a dictionary, with filters after it, and a field with a version per language.
#[test]
fn a_custom_analyzer_and_languages_use_the_dictionaries() {
    use rations::analyzer::Dictionary;
    shared();
    let engine = engine_with_dictionaries();
    let cut = |dictionary| AnalyzerDef {
        tokenizer: Tokenizer::Dictionary(dictionary),
        filters: vec![Filter::Lowercase],
    };
    let index = IndexDefinition::new("i")
        .prefix("d:")
        .field(IndexField::text("t").analyzer("mine"))
        .field(IndexField::text("k").analyzer("ko"))
        .analyzer("mine", cut(Dictionary::Japanese))
        .analyzer("ko", cut(Dictionary::Korean));
    engine.create_index(&index).unwrap();
    put(
        &engine,
        "d:1",
        &[("t", "寿司を食べました"), ("k", "학교에서")],
    );
    for query in ["食べる", "@t:食べる", "@k:학교", "@t:食べる @k:학교"] {
        assert_eq!(found(&engine, query), ["d:1"], "{query}");
    }
    let mine = AnalyzerRef::Index {
        index: "i".to_owned(),
        name: "mine".to_owned(),
    };
    let made = engine
        .analyze(mine.clone(), "食べました".as_bytes())
        .unwrap();
    assert_eq!(spelled(&made), ["食べる"]);
    assert_eq!(found_text(&engine, "寿司を食べない", Some(mine)), ["d:1"]);
}

// ---- databases, and an index that changes while it is written to ----

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-jk-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn engine_in(dir: Option<&Path>) -> Rations {
    Rations::new(Config {
        dictionary_dir: dir.map(Path::to_owned),
        ..Config::default()
    })
}

/// `alter_index` gives an index a Japanese field while other threads write to it: every write that was
/// answered is there, and is found by its Japanese words.
#[test]
fn an_alter_loses_no_write_in_flight() {
    shared();
    const WRITERS: usize = 3;
    for round in 0..4 {
        let engine = engine_with_dictionaries();
        let index = IndexDefinition::new("i").prefix("d:");
        engine
            .create_index(&index.field(IndexField::text("x")))
            .unwrap();
        for n in 0..200 {
            put(
                &engine,
                &format!("d:old{n}"),
                &[("t", "東京に住む"), ("x", "word")],
            );
        }
        let done = AtomicBool::new(false);
        let written: Vec<usize> = std::thread::scope(|threads| {
            let write = |writer: usize| {
                let (engine, done) = (&engine, &done);
                move || {
                    let mut n = 0;
                    while !done.load(Ordering::Relaxed) || n < 150 {
                        let key = format!("d:{writer}-{n}");
                        put(engine, &key, &[("t", "本を読んだ"), ("x", "word")]);
                        // Records of before are changed too, and some go.
                        if n % 3 == 0 && n < 150 {
                            let old = format!("d:old{}", n + writer);
                            put(engine, &old, &[("t", "寿司を食べた")]);
                        }
                        n += 1;
                    }
                    n
                }
            };
            let writers: Vec<_> = (0..WRITERS).map(|w| threads.spawn(write(w))).collect();
            std::thread::sleep(Duration::from_millis(5 * round));
            let altered = engine.alter_index("i", &[IndexField::text("t").analyzer("japanese")]);
            std::thread::sleep(Duration::from_millis(20));
            done.store(true, Ordering::Relaxed);
            altered.unwrap();
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let total = |query: &str| {
            let options = SearchOptions::new().no_content().limit(0, 0);
            engine.search("i", query, &options).unwrap().total
        };
        assert_eq!(total("読む"), written.iter().sum::<usize>() as u64);
        assert_eq!(total("食べる"), 50 * WRITERS as u64);
        assert_eq!(total("住む"), 200 - 50 * WRITERS as u64);
        assert_eq!(total("word"), 200 + written.iter().sum::<usize>() as u64);
    }
}

/// An alter that cannot have its dictionary changes nothing: the index has its fields and records.
#[test]
fn a_refused_alter_changes_nothing() {
    let empty = scratch("alter");
    for dir in [None, Some(empty.as_path())] {
        let engine = engine_in(dir);
        let index = IndexDefinition::new("i").prefix("d:");
        engine
            .create_index(&index.field(IndexField::text("x")))
            .unwrap();
        put(&engine, "d:1", &[("t", "東京"), ("x", "word")]);
        let before = engine.db().latest_lsn();
        for analyzer in BOTH {
            for field in [IndexField::text("t"), IndexField::text("t").no_index()] {
                let refused = engine.alter_index("i", &[field.analyzer(analyzer)]);
                assert!(refused.is_err(), "{analyzer} in {dir:?}");
            }
        }
        assert_eq!(engine.db().latest_lsn(), before);
        assert_eq!(engine.definition("i").unwrap().attributes.len(), 1);
        assert_eq!(found(&engine, "word"), ["d:1"]);
    }
    fs::remove_dir_all(empty).unwrap();
}

/// Databases with a directory, another one with the same files, and none, opened, used and closed by
/// many threads at once: none lends its dictionary to one that has none.
#[test]
fn databases_with_other_directories_do_not_mix() {
    let (japanese_only, link) = (scratch("one"), scratch("links"));
    copy(
        &dictionaries().join(FOLDERS[0]),
        &japanese_only.join(FOLDERS[0]),
    );
    for folder in FOLDERS {
        #[cfg(unix)]
        std::os::unix::fs::symlink(dictionaries().join(folder), link.join(folder)).unwrap();
        #[cfg(not(unix))]
        copy(&dictionaries().join(folder), &link.join(folder));
    }
    let all = dictionaries();
    let places = [
        (None, [false, false]),
        (Some(all.as_path()), [true, true]),
        (Some(japanese_only.as_path()), [true, false]),
        (Some(link.as_path()), [true, true]),
    ];
    std::thread::scope(|threads| {
        for n in 0..8 {
            let (dir, has) = places[n % places.len()];
            threads.spawn(move || {
                for _ in 0..3 {
                    let engine = engine_in(dir);
                    for (n, analyzer) in BOTH.into_iter().enumerate() {
                        let field = IndexField::text("t").analyzer(analyzer);
                        let index = IndexDefinition::new(analyzer).prefix("d:").field(field);
                        let made = engine.create_index(&index);
                        assert_eq!(made.is_ok(), has[n], "{analyzer} in {dir:?}: {made:?}");
                        if let Err(error) = made {
                            assert!(matches!(error, Error::InvalidArgument(_)), "{error}");
                            continue;
                        }
                        put(&engine, "d:1", &[("t", "東京に住んだ 학교에서")]);
                        let query = ["住む", "학교"][n];
                        let page = engine.search(analyzer, query, &SearchOptions::new());
                        assert_eq!(keys(&page.unwrap()), ["d:1"], "{analyzer} in {dir:?}");
                    }
                }
            });
        }
    });
    for dir in [japanese_only, link] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// A database that found no dictionary keeps the snapshot it could not open, whole: with the folder in
/// place it opens with every record.
#[test]
fn a_snapshot_refused_for_its_dictionary_opens_later_with_all_records() {
    let (dir, words) = (scratch("later"), scratch("later-words"));
    let config = |dictionary_dir: &Path| Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        dictionary_dir: Some(dictionary_dir.to_owned()),
        ..Config::default()
    };
    let engine = Rations::over(Database::open(config(&dictionaries())).unwrap());
    for (n, analyzer) in BOTH.into_iter().enumerate() {
        let field = IndexField::text("t").analyzer(analyzer);
        let index = IndexDefinition::new(analyzer)
            .prefix(&format!("{n}:"))
            .field(field);
        engine.create_index(&index).unwrap();
        for i in 0..300 {
            put(&engine, &format!("{n}:{i}"), &[("t", "東京 학교에서")]);
        }
    }
    drop(engine);
    let files = || -> Vec<(PathBuf, Vec<u8>)> {
        let mut all: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), fs::read(path).unwrap()))
            .collect();
        all.sort();
        all
    };
    let before = files();
    // Each of the two may be the one that is missing, or be the other's.
    for there in [
        [None, None],
        [Some(0), None],
        [None, Some(1)],
        [Some(1), Some(0)],
    ] {
        for (n, of) in there.into_iter().enumerate() {
            let folder = words.join(FOLDERS[n]);
            let _ = fs::remove_dir_all(&folder);
            if let Some(of) = of {
                copy(&dictionaries().join(FOLDERS[of]), &folder);
            }
        }
        let error = Database::open(config(&words)).unwrap_err();
        assert!(
            matches!(error, Error::MissingAnalyzer { .. }),
            "{there:?}: {error}"
        );
        assert!(
            error.to_string().contains(&words.display().to_string()),
            "{error}"
        );
        assert!(files() == before, "{there:?} changed the snapshots");
    }
    for folder in FOLDERS {
        let _ = fs::remove_dir_all(words.join(folder));
        copy(&dictionaries().join(folder), &words.join(folder));
    }
    let engine = Rations::over(Database::open(config(&words)).unwrap());
    for (analyzer, query) in [("japanese", "東京"), ("korean", "학교")] {
        let page = engine
            .search(analyzer, query, &SearchOptions::new())
            .unwrap();
        assert_eq!(page.total, 300, "{analyzer}");
    }
    // Dropping it writes a snapshot.
    drop(engine);
    for dir in [dir, words] {
        fs::remove_dir_all(dir).unwrap();
    }
}

// ---- folders that are not what their names say ----

const FOLDERS: [&str; 2] = ["lindera-ipadic", "lindera-ko-dic"];

/// The files of the dictionary `from` in the new folder `to`, as links where that is possible.
fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let file = to.join(entry.file_name());
        if fs::hard_link(entry.path(), &file).is_err() {
            fs::copy(entry.path(), &file).unwrap();
        }
    }
}

/// Why `analyzer` cannot run with the dictionaries in `dir`; `None` if it can.
fn refusal(dir: &Path, analyzer: &str) -> Option<String> {
    let engine = engine_in(Some(dir));
    let field = IndexField::text("t").analyzer(analyzer);
    let made = engine.create_index(&IndexDefinition::new("i").prefix("d:").field(field));
    if let Err(error) = made {
        assert!(matches!(error, Error::InvalidArgument(_)), "{error}");
        return Some(error.to_string());
    }
    // It was taken, so it must run.
    let text = "東京都に住んでいます。학교에서 만났습니다 iPhone 15 😀 𠮷";
    put(&engine, "d:1", &[("t", text)]);
    let _ = engine.search("i", text, &SearchOptions::new().highlight());
    None
}

#[test]
fn a_folder_that_is_empty_or_no_folder_or_the_other_one_is_named() {
    let dir = scratch("folders");
    for (n, analyzer) in BOTH.into_iter().enumerate() {
        let folder = dir.join(FOLDERS[n]);
        let shown = folder.display().to_string();
        let named = |what: &str| {
            let why = refusal(&dir, analyzer).unwrap_or_else(|| panic!("{analyzer}: {what}"));
            assert!(why.contains(&shown), "{what}: {why}");
        };
        fs::create_dir_all(&folder).unwrap();
        named("an empty folder");
        // The archive was unpacked one level too deep.
        copy(&dictionaries().join(FOLDERS[n]), &folder.join(FOLDERS[n]));
        named("a folder in the folder");
        fs::remove_dir_all(&folder).unwrap();
        fs::write(&folder, b"a file").unwrap();
        named("a file");
        fs::remove_file(&folder).unwrap();
        copy(&dictionaries().join(FOLDERS[1 - n]), &folder);
        named("the other dictionary");
        fs::remove_dir_all(&folder).unwrap();
        // Its files are folders.
        for entry in fs::read_dir(dictionaries().join(FOLDERS[n])).unwrap() {
            fs::create_dir_all(folder.join(entry.unwrap().file_name())).unwrap();
        }
        named("folders for files");
        fs::remove_dir_all(&folder).unwrap();
        copy(&dictionaries().join(FOLDERS[n]), &folder);
        assert_eq!(refusal(&dir, analyzer), None);
    }
    fs::remove_dir_all(dir).unwrap();
}

/// One file of a dictionary is that of the other one: the two do not fit together.
#[test]
fn a_file_of_the_other_dictionary_is_refused() {
    let dir = scratch("mixed");
    let mut taken = Vec::new();
    for (n, analyzer) in BOTH.into_iter().enumerate() {
        let folder = dir.join(FOLDERS[n]);
        for entry in fs::read_dir(dictionaries().join(FOLDERS[n])).unwrap() {
            let name = entry.unwrap().file_name();
            let other = dictionaries().join(FOLDERS[1 - n]).join(&name);
            if name == "NOTICE.txt" || !other.is_file() {
                continue;
            }
            let _ = fs::remove_dir_all(&folder);
            copy(&dictionaries().join(FOLDERS[n]), &folder);
            // The link, not the file it leads to.
            fs::remove_file(folder.join(&name)).unwrap();
            fs::copy(other, folder.join(&name)).unwrap();
            match refusal(&dir, analyzer) {
                Some(why) => assert!(why.contains(&folder.display().to_string()), "{why}"),
                None => taken.push(format!("{analyzer} with the other {}", name.display())),
            }
        }
    }
    fs::remove_dir_all(dir).unwrap();
    assert!(taken.is_empty(), "{taken:#?}");
}

/// Files cut short at many places: an error that names the folder, and no panic.
#[test]
fn a_file_cut_short_anywhere_is_refused() {
    let dir = scratch("short");
    for (n, analyzer) in BOTH.into_iter().enumerate() {
        let folder = dir.join(FOLDERS[n]);
        copy(&dictionaries().join(FOLDERS[n]), &folder);
        for name in [
            "char_def.bin",
            "unk.bin",
            "metadata.json",
            "dict.trie",
            "dict.valsidx",
        ] {
            let file = folder.join(name);
            let good = fs::read(&file).unwrap();
            for len in [
                1,
                3,
                4,
                5,
                8,
                12,
                100,
                good.len() / 3,
                good.len() - 4,
                good.len() - 2,
            ] {
                fs::remove_file(&file).unwrap();
                fs::write(&file, &good[..len.min(good.len() - 1)]).unwrap();
                let why = refusal(&dir, analyzer);
                let why = why.unwrap_or_else(|| panic!("{analyzer}: {name} with {len} bytes"));
                assert!(why.contains(&folder.display().to_string()), "{why}");
            }
            fs::write(&file, good).unwrap();
        }
        assert_eq!(refusal(&dir, analyzer), None);
    }
    fs::remove_dir_all(dir).unwrap();
}

// ---- letters that a dictionary has no kind of letter for ----

/// A letter is a word or part of one, also where the dictionary does not know its script: it calls such
/// letters symbols. Only what has neither a letter nor a digit is left out.
#[test]
fn letters_of_a_script_that_the_dictionary_does_not_know_are_words() {
    let mut lost = Vec::new();
    for (analyzer, text, query) in [
        ("japanese", "학교 한국", "한국"),
        ("japanese", "ภาษาไทย", "ภาษาไทย"),
        ("japanese", "العربية", "العربية"),
        // Chinese characters outside the basic plane, which Japanese names and words have.
        ("japanese", "𩸽を食べる", "𩸽"),
        ("japanese", "𠮷野家", "𠮷"),
        ("korean", "𩸽 구이", "𩸽"),
        ("korean", "ภาษาไทย", "ภาษาไทย"),
        ("korean", "العربية", "العربية"),
    ] {
        let engine = index(analyzer, &[text.to_owned()]);
        if found(&engine, query) != ["d:0"] {
            let stored = spelled(&terms(analyzer, text.as_bytes()));
            lost.push(format!("{analyzer}: {query} in {text}, stored {stored:?}"));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// An index with a Japanese and a Korean field: a Korean word that names no field is found in the Korean
/// one, as a Japanese word is found in the Japanese one.
#[test]
fn a_korean_word_is_found_beside_a_japanese_field() {
    shared();
    let engine = engine_with_dictionaries();
    let index = IndexDefinition::new("i")
        .prefix("d:")
        .field(IndexField::text("ja").analyzer("japanese"))
        .field(IndexField::text("ko").analyzer("korean"));
    engine.create_index(&index).unwrap();
    put(&engine, "d:1", &[("ja", "学校で"), ("ko", "학교에서")]);
    assert_eq!(found(&engine, "学校"), ["d:1"]);
    assert_eq!(found(&engine, "@ko:학교"), ["d:1"]);
    assert_eq!(found(&engine, "학교"), ["d:1"]);
}
