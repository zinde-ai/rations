//! Edges of the search option `should`: random searches against the equal query string with `~`,
//! words read by every kind of analyzer, languages, huge and odd words, writers and expiry.

mod common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::{keys, put};
use proptest::prelude::*;
use proptest::test_runner::{TestCaseError, TestRunner};
use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations::db::Config;
use rations::engine::{
    FieldFilter, IndexDefinition, IndexField, Rations, SearchOptions, TextQuery,
};
use rations::expiry::{Clock, ManualClock};
use rations::query::Order;
use rations::search::SearchResult;

const CASES: u32 = 300;

/// The words of the records and of the searches: stopwords of two languages, a stem, upper case
/// and other letters than ASCII.
const WORDS: [&str; 14] = [
    "red", "shoe", "shoes", "leather", "blue", "the", "der", "Red", "auto", "wifi", "été", "靴",
    "häuser", "haus",
];

const FIELDS: [&str; 4] = ["t", "o", "k", "de"];

fn sharded(shards: usize) -> Rations {
    Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    })
}

fn sentence() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(&WORDS[..]), 0..5).prop_map(|w| w.join(" "))
}

type Doc = (String, String, String, String, bool, u8);

fn docs() -> impl Strategy<Value = Vec<Doc>> {
    let doc = (
        sentence(),
        sentence(),
        sentence(),
        sentence(),
        any::<bool>(),
        0..5u8,
    );
    prop::collection::vec(doc, 1..14)
}

/// The index `i` over `d:`: a field each that is `english`, `standard`, `keyword` and `german`.
fn filled(shards: usize, docs: &[Doc], synonyms: bool) -> Rations {
    let engine = sharded(shards);
    let index = IndexDefinition::new("i")
        .prefix("d:")
        .field(IndexField::text("t").weight(2.0))
        .field(IndexField::text("o").no_stem())
        .field(IndexField::text("k").analyzer("keyword"))
        .field(IndexField::text("de").analyzer("german"))
        .field(IndexField::tag("g"))
        .field(IndexField::numeric("n").sortable());
    engine.create_index(&index).unwrap();
    if synonyms {
        for (name, words) in [("a", ["red", "auto"]), ("b", ["leather", "wi-fi"])] {
            engine.set_synonym_group("i", name, &words).unwrap();
        }
    }
    for (i, (t, o, k, de, g, n)) in docs.iter().enumerate() {
        let n = n.to_string();
        let fields = [
            ("t", &**t),
            ("o", o),
            ("k", k),
            ("de", de),
            ("g", ["x", "y"][usize::from(*g)]),
            ("n", &n),
        ];
        put(&engine, &format!("d:{i:02}"), &fields);
    }
    engine
}

/// Words and the fields they are looked for in.
type Asked = (Vec<&'static str>, Vec<&'static str>);

fn asked() -> impl Strategy<Value = Asked> {
    (
        prop::collection::vec(prop::sample::select(&WORDS[..]), 1..5),
        prop::sample::subsequence(&FIELDS[..], 0..=4),
    )
}

fn text((words, fields): &Asked) -> TextQuery {
    TextQuery {
        words: words.join(" "),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..TextQuery::default()
    }
}

/// The part of a query string that is equal to `asked`, with `sign` before each word.
fn part((words, fields): &Asked, sign: &str) -> String {
    let words = words.iter().map(|word| match fields.as_slice() {
        [] => format!("{sign}{word}"),
        fields => format!("{sign}@{}:({word})", fields.join("|")),
    });
    words.collect::<Vec<_>>().join(" ")
}

fn run<S: Strategy>(strategy: S, test: impl Fn(S::Value) -> Result<(), TestCaseError>) {
    let config = ProptestConfig {
        cases: CASES,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    if let Err(e) = TestRunner::new(config).run(&strategy, test) {
        panic!("{e}");
    }
}

fn find(
    engine: &Rations,
    query: &str,
    options: &SearchOptions,
) -> Result<SearchResult, TestCaseError> {
    let found = engine.search("i", query, options);
    found.map_err(|e| TestCaseError::fail(format!("{query} {options:?}: {e}")))
}

fn rows(found: &SearchResult) -> (u64, String) {
    (found.total, format!("{:?}", found.documents))
}

fn scores(found: &SearchResult) -> BTreeMap<String, f64> {
    let scores = found.documents.iter().map(|d| d.score.unwrap());
    keys(found).into_iter().zip(scores).collect()
}

/// What stands next to the should words: a query string, a text, filters and options.
#[derive(Clone, Debug)]
struct Beside {
    query: &'static str,
    text: Option<Asked>,
    tag: bool,
    range: bool,
    in_fields: Vec<&'static str>,
    verbatim: bool,
    sorted: bool,
    dialect: u8,
}

fn beside() -> impl Strategy<Value = Beside> {
    let queries = ["", "", "", "red | blue", "-red", "the", "~blue", "@t:sho*"];
    (
        prop::sample::select(queries.to_vec()),
        prop::option::weighted(0.7, asked()),
        any::<bool>(),
        any::<bool>(),
        prop_oneof![
            2 => Just(Vec::new()),
            1 => prop::sample::subsequence(&FIELDS[..], 1..=3),
        ],
        any::<bool>(),
        any::<bool>(),
        1..3u8,
    )
        .prop_map(
            |(query, text, tag, range, in_fields, verbatim, sorted, dialect)| Beside {
                query,
                text,
                tag,
                range,
                in_fields,
                verbatim,
                sorted,
                dialect,
            },
        )
}

impl Beside {
    /// The options that a search by words and one by a query string have in common.
    fn common(&self) -> SearchOptions {
        let mut options = SearchOptions::new()
            .dialect(self.dialect)
            .with_scores()
            .highlight()
            .limit(0, 100);
        if !self.in_fields.is_empty() {
            options = options.in_fields(&self.in_fields);
        }
        if self.verbatim {
            options = options.verbatim();
        }
        if self.sorted {
            options = options.sort_by("n", Order::Desc);
        }
        options
    }

    /// The options with the conditions as data.
    fn typed(&self) -> SearchOptions {
        let mut filters = Vec::new();
        if self.tag {
            filters.push(FieldFilter::Tag {
                field: "g".to_owned(),
                values: vec!["x".to_owned()],
            });
        }
        if self.range {
            filters.push(FieldFilter::Range {
                field: "n".to_owned(),
                min: "1".to_owned(),
                max: "3".to_owned(),
            });
        }
        let mut options = self.common();
        if !filters.is_empty() {
            options = options.filters(filters);
        }
        match &self.text {
            Some(asked) => options.text(text(asked)),
            None => options,
        }
    }

    /// The equal query string, in which `should` is given.
    fn written(&self, should: &Asked) -> String {
        let mut parts = Vec::new();
        if !self.query.is_empty() {
            parts.push(format!("({})", self.query));
        }
        if self.tag {
            parts.push("@g:{x}".to_owned());
        }
        if self.range {
            parts.push("@n:[1 3]".to_owned());
        }
        if let Some(asked) = &self.text {
            // The group adds the scores up in the same order, so that they are equal to the bit.
            parts.push(format!("({})", part(asked, "")));
        }
        parts.push(part(should, "~"));
        parts.join(" ")
    }
}

/// `should` finds, counts, scores and highlights what `~` before each word does, next to anything,
/// in one page or in many, in one shard or several, and by a key prefix.
#[test]
fn should_is_the_equal_query_string() {
    let strategy = (docs(), beside(), asked(), any::<bool>(), 1..5usize);
    let raised = Cell::new(0);
    run(strategy, |(docs, beside, should, synonyms, size)| {
        let engine = filled(4, &docs, synonyms);
        let options = beside.typed().should(text(&should));
        let written = beside.written(&should);
        let whole = find(&engine, beside.query, &options)?;
        let equal = find(&engine, &written, &beside.common())?;
        prop_assert_eq!(rows(&whole), rows(&equal), "{}", written);

        let one = find(&filled(1, &docs, synonyms), beside.query, &options)?;
        prop_assert_eq!(rows(&one), rows(&whole), "{}", written);
        let by_prefix = engine.search_prefix("d:", beside.query, &options);
        let by_prefix = by_prefix.map_err(|e| TestCaseError::fail(format!("{written}: {e}")))?;
        prop_assert_eq!(&by_prefix.index, "i");
        prop_assert_eq!(rows(&by_prefix), rows(&whole), "{}", written);

        let mut paged = Vec::new();
        let mut asked = options.clone().limit(0, size).with_page_token();
        loop {
            let page = find(&engine, beside.query, &asked)?;
            prop_assert_eq!(page.total, whole.total);
            paged.extend(page.documents);
            prop_assert!(paged.len() <= whole.documents.len(), "{}", written);
            match page.page_token {
                Some(token) => asked = asked.after(&token),
                None => break,
            }
        }
        prop_assert_eq!(format!("{paged:?}"), rows(&whole).1, "{}", written);
        if whole.documents.iter().any(|d| d.score > Some(0.0)) {
            raised.set(raised.get() + 1);
        }
        Ok(())
    });
    assert!(raised.get() > CASES / 4, "only {} score", raised.get());
}

/// What reads the words of a `should` in the test below.
fn readers() -> impl Strategy<Value = Option<AnalyzerRef>> {
    let custom = |tokenizer, filters| Some(AnalyzerRef::Inline(AnalyzerDef { tokenizer, filters }));
    let builtin = |name: &str| Some(AnalyzerRef::Builtin(name.to_owned()));
    prop::sample::select(vec![
        None,
        builtin("english"),
        builtin("standard"),
        builtin("keyword"),
        builtin("german"),
        builtin("french"),
        builtin("turkish"),
        custom(Tokenizer::Ngram { min: 2, max: 3 }, vec![Filter::Lowercase]),
        custom(
            Tokenizer::RegexSplit {
                pattern: "[-.]".to_owned(),
            },
            vec![],
        ),
    ])
}

/// The words of a `should` with any analyzer: each adds to a record the score that it adds as a
/// `text` to one that it finds, and nothing to any other. This holds for words that are no query
/// syntax as well.
#[test]
fn each_should_word_scores_as_a_text_of_that_word() {
    let words = [
        "red",
        "shoes",
        "the",
        "Red",
        "red-hat",
        "blue.shoe",
        "l'auto",
        "~red",
        "HÄUSER",
        "靴",
        "-",
        "wi-fi",
        "red|blue",
        "*",
    ];
    let strategy = (
        docs(),
        prop::collection::vec(prop::sample::select(words.to_vec()), 1..4),
        prop::sample::subsequence(&FIELDS[..], 0..=4),
        readers(),
        any::<bool>(),
        any::<bool>(),
    );
    let raised = Cell::new(0);
    run(
        strategy,
        |(docs, words, fields, analyzer, verbatim, synonyms)| {
            let engine = filled(3, &docs, synonyms);
            let mut options = SearchOptions::new().with_scores().limit(0, 100);
            if verbatim {
                options = options.verbatim();
            }
            let of = |words: &str| TextQuery {
                analyzer: analyzer.clone(),
                words: words.to_owned(),
                ..text(&(vec![], fields.clone()))
            };
            // A negation finds many records, and scores none itself.
            let query = "-zzz";
            let base = scores(&find(&engine, query, &options)?);
            let should = options.clone().should(of(&words.join(" \t\n ")));
            let found = find(&engine, query, &should)?;
            prop_assert_eq!(found.total, docs.len() as u64);
            let mut wanted = base.clone();
            for word in &words {
                let alone = find(&engine, query, &options.clone().text(of(word)))?;
                for (key, score) in scores(&alone) {
                    *wanted.get_mut(&key).unwrap() += score - base[&key];
                }
            }
            for (key, score) in scores(&found) {
                prop_assert!(
                    (score - wanted[&key]).abs() < 1e-9,
                    "{words:?} {analyzer:?}: {key} has {score}, not {}",
                    wanted[&key]
                );
            }
            if wanted != base {
                raised.set(raised.get() + 1);
            }
            Ok(())
        },
    );
    assert!(raised.get() > CASES / 4, "only {} raise", raised.get());
}

/// A text and a `should` that each name a language, the same or another: as the versions by their
/// full names in a query string.
#[test]
fn should_in_a_language_is_the_version_by_its_name() {
    // No stopwords: next to them the languages of a text and of a query string differ.
    let words = || prop::collection::vec(prop::sample::select(vec!["red", "shoes", "azul"]), 1..4);
    let language = || prop::sample::select(vec!["en", "es"]);
    let value = || prop::option::weighted(0.8, sentence());
    let strategy = (
        prop::collection::vec((value(), value(), sentence()), 1..14),
        (words(), language()),
        (words(), language()),
        any::<bool>(),
    );
    run(strategy, |(docs, must, should, only_should)| {
        let engine = sharded(3);
        let languages = [("en", "english"), ("es", "spanish")];
        let index = IndexDefinition::new("i")
            .field(IndexField::text("d").languages(&languages))
            .field(IndexField::text("t"));
        engine.create_index(&index).unwrap();
        for (i, (en, es, t)) in docs.iter().enumerate() {
            let mut fields = vec![("t", &**t)];
            fields.extend(en.iter().map(|en| ("d.en", &**en)));
            fields.extend(es.iter().map(|es| ("d.es", &**es)));
            put(&engine, &format!("d:{i:02}"), &fields);
        }
        let options = SearchOptions::new()
            .dialect(2)
            .with_scores()
            .highlight()
            .limit(0, 100);
        let of = |(words, language): &(Vec<&str>, &str)| TextQuery {
            words: words.join(" "),
            fields: vec!["d".to_owned()],
            language: Some((*language).to_owned()),
            ..TextQuery::default()
        };
        let written = |(words, language): &(Vec<&str>, &str), sign: &str| {
            let words = words.iter().map(|w| format!("{sign}@d.{language}:({w})"));
            words.collect::<Vec<_>>().join(" ")
        };
        let mut typed = options.clone().should(of(&should));
        let mut equal = written(&should, "~");
        if !only_should {
            typed = typed.text(of(&must));
            equal = format!("{} {equal}", written(&must, ""));
        }
        let (found, wanted) = (find(&engine, "", &typed)?, find(&engine, &equal, &options)?);
        prop_assert_eq!(rows(&found), rows(&wanted), "{}", equal);
        if only_should {
            prop_assert_eq!(found.total, docs.len() as u64);
        }
        Ok(())
    });
}

/// 4 KiB of one-letter words, of one word again and again, and bytes of any kind.
#[test]
fn huge_and_odd_should_words() {
    let docs = ["red a b", "red", "\u{0}nul 靴 🚗", "a a a a"];
    let docs: Vec<Doc> = docs
        .iter()
        .map(|t| {
            (
                (*t).to_owned(),
                String::new(),
                String::new(),
                String::new(),
                true,
                1,
            )
        })
        .collect();
    let engine = filled(2, &docs, false);
    let options = SearchOptions::new().with_scores().limit(0, 100);
    let should = |words: &str| {
        let options = options.clone().should(TextQuery {
            words: words.to_owned(),
            ..TextQuery::default()
        });
        engine.search("i", "", &options)
    };
    let once = scores(&should("red").unwrap());
    let many = scores(&should(&"red ".repeat(1024)).unwrap());
    let equal = engine.search("i", &"~red ".repeat(1024), &options).unwrap();
    assert_eq!(many, scores(&equal));
    assert!(many["d:01"] >= once["d:01"] && many["d:01"].is_finite());
    let letters: String = (0..2048u32)
        .map(|i| {
            [char::from(b'a' + (i % 26) as u8), ' ']
                .iter()
                .collect::<String>()
        })
        .collect();
    assert_eq!(letters.len(), 4096);
    assert_eq!(should(&letters).unwrap().total, 4);
    // The limit is in bytes, not in characters.
    let wide = "靴".repeat(1365);
    assert_eq!(should(&format!("{wide}a")).unwrap().total, 4);
    let error = should(&format!("{wide}ab")).unwrap_err().to_string();
    assert!(error.contains("`should`"), "{error}");
    for words in [
        "",
        " ",
        "\t\r\n",
        "\u{0}",
        "\u{a0}",
        "\u{3000}",
        "🚗",
        "\\",
        "\\ red",
        "'",
        "\"",
        "$p",
        "%%",
        "@t:red",
        "{",
        "SHOULDQUERY",
        "TEXTQUERY",
        "PAGETOKEN",
        "0",
        "-1",
        "=>[KNN 1 @t $p]",
    ] {
        let found = should(words).unwrap_or_else(|e| panic!("{words:?}: {e}"));
        assert_eq!(found.total, 4, "{words:?}");
        assert!(found.documents.iter().all(|d| d.score >= Some(0.0)));
    }
    assert!(scores(&should("靴").unwrap())["d:02"] > 0.0);
}

/// Next to records that expire between two pages the rest keep their places.
#[test]
fn pages_of_should_words_while_records_expire() {
    let clock = Arc::new(ManualClock::new(SystemTime::now()));
    let engine = Rations::new(Config {
        clock: Arc::clone(&clock) as Arc<dyn Clock>,
        shards_per_collection: NonZeroUsize::new(4).unwrap(),
        ..Config::default()
    });
    let index = IndexDefinition::new("i").field(IndexField::text("t"));
    engine.create_index(&index).unwrap();
    for i in 0..40 {
        let key = format!("d:{i:02}");
        put(&engine, &key, &[("t", ["shoes red", "shoes old"][i % 2])]);
        if i % 5 == 0 {
            assert!(engine.expire(&key, Duration::from_secs(1)));
        }
    }
    let asked = SearchOptions::new()
        .should(TextQuery {
            words: "red the".to_owned(),
            ..TextQuery::default()
        })
        .limit(0, 6)
        .with_page_token();
    let first = engine.search("i", "", &asked).unwrap();
    assert_eq!(first.total, 40);
    clock.advance(Duration::from_secs(2));
    let (mut left, mut token) = (Vec::new(), first.page_token.clone());
    while let Some(after) = token {
        let page = engine
            .search("i", "", &asked.clone().after(&after))
            .unwrap();
        assert_eq!(page.total, 32);
        left.extend(keys(&page));
        token = page.page_token;
    }
    let order = (0..40).step_by(2).chain((1..40).step_by(2));
    let expected: Vec<String> = order.map(|i| format!("d:{i:02}")).collect();
    assert_eq!(keys(&first), expected[..6]);
    let alive = |key: &&String| key[2..].parse::<usize>().unwrap() % 5 != 0;
    let expected: Vec<&String> = expected[6..].iter().filter(alive).collect();
    assert_eq!(left.iter().collect::<Vec<_>>(), expected);
}

/// While others write, `should` neither loses nor adds a record that nobody touches.
#[test]
fn should_words_as_data_while_others_write() {
    let engine = sharded(4);
    let index = IndexDefinition::new("i").field(IndexField::text("t"));
    engine.create_index(&index).unwrap();
    for i in 0..50 {
        put(&engine, &format!("a:{i:02}"), &[("t", "shoes red")]);
        put(&engine, &format!("b:{i:02}"), &[("t", "shoes old")]);
    }
    let words = |words: &str| TextQuery {
        words: words.to_owned(),
        ..TextQuery::default()
    };
    let options = SearchOptions::new()
        .text(words("shoes"))
        .should(words("red hat"))
        .limit(0, 200);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for writer in 0..3 {
            let (engine, done) = (&engine, &done);
            scope.spawn(move || {
                let mut i = 0;
                while !done.load(Ordering::Relaxed) {
                    let key = format!("w:{writer}:{}", i % 20);
                    match i % 3 {
                        0 => put(engine, &key, &[("t", "hat red red")]),
                        1 => put(engine, &key, &[("t", "hat")]),
                        _ => {
                            engine.expire(&key, Duration::ZERO);
                        }
                    }
                    i += 1;
                }
            });
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for _ in 0..300 {
                let found = engine.search("i", "", &options).unwrap();
                assert_eq!(found.total, 100);
                let found = keys(&found);
                assert_eq!(found.len(), 100);
                assert!(found[..50].iter().all(|key| key.starts_with("a:")));
            }
        }));
        done.store(true, Ordering::Relaxed);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}
