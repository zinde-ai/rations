//! Edges of the should parts of a query string (`~`): random queries with and without them, over
//! several shards, synonyms, languages, page tokens and records that expire.

mod common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::{engine, keys, put};
use proptest::prelude::*;
use proptest::test_runner::{TestCaseError, TestRunner};
use rations::db::Config;
use rations::engine::{
    AggregateOptions, IndexDefinition, IndexField, Rations, SearchOptions, TextQuery,
};
use rations::expiry::{Clock, ManualClock};
use rations::expr::Val;
use rations::query::Order;
use rations::search::SearchResult;

/// A query. `Should` stands only between the parts of an `And`.
#[derive(Clone, Debug)]
enum Part {
    Term(&'static str),
    And(Vec<Part>),
    Or(Vec<Part>),
    Not(Box<Part>),
    In(&'static str, Box<Part>),
    Should(Box<Part>),
}

impl Part {
    /// The query string, with the should parts or without them.
    fn text(&self, should: bool) -> String {
        let join = |parts: &[Part], sign: &str| {
            let parts = parts.iter();
            let parts = parts.filter(|p| should || !matches!(p, Part::Should(_)));
            let parts: Vec<String> = parts.map(|p| p.text(should)).collect();
            format!("({})", parts.join(sign))
        };
        match self {
            Part::Term(term) => (*term).to_owned(),
            Part::And(parts) => join(parts, " "),
            Part::Or(parts) => join(parts, "|"),
            // `-*ed` is a syntax error, and `-(*ed)` is not.
            Part::Not(part) => format!("(-({}))", part.text(should)),
            Part::In(field, part) => format!("@{field}:({})", part.text(should)),
            Part::Should(part) => format!("~{}", part.text(should)),
        }
    }
}

const WORDS: [&str; 14] = [
    "red",
    "shoe",
    "shoes",
    "leather",
    "blue",
    "the",
    "zebra",
    "re*",
    "*ed",
    "*eathe*",
    "%rad%",
    "\"red shoes\"",
    "\"shoes red\"",
    "\"red the shoes\"",
];

fn word() -> impl Strategy<Value = Part> {
    prop::sample::select(&WORDS[..]).prop_map(Part::Term)
}

/// A part with words alone, so that a field can stand before it.
fn words() -> impl Strategy<Value = Part> {
    word().prop_recursive(2, 6, 3, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 1..3).prop_map(Part::And),
            prop::collection::vec(inner, 1..3).prop_map(Part::Or),
        ]
    })
}

/// A part that decides what is found, with should parts in it if `should`.
fn part(should: bool) -> BoxedStrategy<Part> {
    let leaf = prop_oneof![
        6 => word(),
        2 => (prop::sample::select(&["t", "o", "t|o"][..]), words())
            .prop_map(|(field, words)| Part::In(field, Box::new(words))),
        1 => prop::sample::select(&["@g:{x}", "@n:[1 3]", "@t:{red}"][..]).prop_map(Part::Term),
    ];
    leaf.prop_recursive(3, 12, 3, move |inner| {
        let and = (
            prop::collection::vec(inner.clone(), 1..3),
            prop::collection::vec((raise(), 0..4usize), 0..3),
        )
            .prop_map(move |(mut parts, raises)| {
                for (raise, at) in raises.into_iter().filter(|_| should) {
                    parts.insert(at.min(parts.len()), Part::Should(Box::new(raise)));
                }
                Part::And(parts)
            });
        prop_oneof![
            3 => and,
            2 => prop::collection::vec(inner.clone(), 1..3).prop_map(Part::Or),
            1 => inner.prop_map(|part| Part::Not(Box::new(part))),
        ]
    })
    .boxed()
}

/// What stands behind a `~`: a part with a word.
fn raise() -> impl Strategy<Value = Part> {
    prop_oneof![
        3 => word(),
        1 => (prop::sample::select(&["t", "o"][..]), words())
            .prop_map(|(field, words)| Part::In(field, Box::new(words))),
        1 => (word(), prop::sample::select(&["@g:{x}", "@n:[1 3]", "(-blue)", "~red"][..]))
            .prop_map(|(word, more)| Part::And(vec![word, Part::Term(more)])),
        1 => prop::collection::vec(word(), 2..4).prop_map(Part::Or),
    ]
}

/// Random cases of each test.
const CASES: u32 = 300;

type Docs = Vec<(Vec<usize>, Vec<usize>, bool, u8)>;

const VALUES: [&str; 7] = ["red", "shoes", "leather", "blue", "the", "Red", "auto"];

fn docs() -> impl Strategy<Value = Docs> {
    let text = || prop::collection::vec(0..VALUES.len(), 0..5);
    prop::collection::vec((text(), text(), any::<bool>(), 0..5u8), 1..14)
}

fn sharded(shards: usize) -> Rations {
    Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    })
}

fn filled(shards: usize, docs: &Docs, synonyms: bool) -> Rations {
    let engine = sharded(shards);
    let index = IndexDefinition::new("i")
        .field(IndexField::text("t").weight(2.0))
        .field(IndexField::text("o").no_stem())
        .field(IndexField::tag("g"))
        .field(IndexField::numeric("n").sortable());
    engine.create_index(&index).unwrap();
    if synonyms {
        for (name, words) in [("a", ["red", "auto"]), ("b", ["zebra", "blue"])] {
            engine.set_synonym_group("i", name, &words).unwrap();
        }
    }
    for (i, (t, o, g, n)) in docs.iter().enumerate() {
        let text = |ids: &[usize]| {
            let words: Vec<&str> = ids.iter().map(|&i| VALUES[i]).collect();
            words.join(" ")
        };
        let (t, o, n) = (text(t), text(o), n.to_string());
        let fields = [
            ("t", &*t),
            ("o", &*o),
            ("g", ["x", "y"][usize::from(*g)]),
            ("n", &n),
        ];
        put(&engine, &format!("d:{i:02}"), &fields);
    }
    engine
}

fn options(dialect: u8) -> SearchOptions {
    SearchOptions::new()
        .dialect(dialect)
        .with_scores()
        .limit(0, 100)
}

fn find(
    engine: &Rations,
    query: &str,
    options: &SearchOptions,
) -> Result<SearchResult, TestCaseError> {
    let found = engine.search("i", query, options);
    found.map_err(|e| TestCaseError::fail(format!("{query}: {e}")))
}

fn scores(found: &SearchResult) -> BTreeMap<String, f64> {
    let scores = found.documents.iter().map(|d| d.score.unwrap());
    keys(found).into_iter().zip(scores).collect()
}

fn run<S: Strategy>(cases: u32, strategy: S, test: impl Fn(S::Value) -> Result<(), TestCaseError>) {
    let config = ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    if let Err(e) = TestRunner::new(config).run(&strategy, test) {
        panic!("{e}");
    }
}

/// Should parts anywhere in a query change neither the keys nor the total, and lower no score.
#[test]
fn should_parts_anywhere_keep_the_records_and_lower_no_score() {
    let strategy = (docs(), part(true), 1..3u8, any::<bool>());
    run(CASES, strategy, |(docs, query, dialect, synonyms)| {
        let engine = filled(3, &docs, synonyms);
        let options = options(dialect);
        let (with, without) = (query.text(true), query.text(false));
        let (found, base) = (
            find(&engine, &with, &options)?,
            find(&engine, &without, &options)?,
        );
        prop_assert_eq!(found.total, base.total, "{} / {}", with, without);
        let (found, base) = (scores(&found), scores(&base));
        prop_assert!(found.keys().eq(base.keys()), "{} / {}", with, without);
        for (key, score) in &found {
            prop_assert!(
                *score >= base[key] - 1e-9,
                "{with}: {key} has {score}, and {} by {without}",
                base[key]
            );
        }
        Ok(())
    });
}

/// `M ~A`: a record that `M A` finds has the score it has there, any other the one of `M` to the
/// bit. The same holds with a sort, an explanation, in pages by token, in an aggregation, and in
/// one shard or several.
#[test]
fn a_should_part_scores_as_the_part_that_must_be_there() {
    let strategy = (
        docs(),
        part(false),
        raise(),
        1..3u8,
        any::<bool>(),
        1..5usize,
    );
    let raised = Cell::new(0);
    let test =
        |(docs, must, raise, dialect, synonyms, size): (Docs, Part, Part, u8, bool, usize)| {
            let engine = filled(4, &docs, synonyms);
            let options = options(dialect);
            let (must, raise) = (must.text(false), raise.text(true));
            let query = format!("({must}) ~{raise}");
            let whole = find(&engine, &query, &options)?;
            let found = scores(&whole);
            let base = scores(&find(&engine, &format!("({must})"), &options)?);
            let both = scores(&find(&engine, &format!("({must}) ({raise})"), &options)?);
            prop_assert!(found.keys().eq(base.keys()), "{}", query);
            for (key, score) in &found {
                match both.get(key) {
                    // A part of stopwords alone is left out of `both`, and raises nothing.
                    Some(wanted) => prop_assert!((score - wanted).abs() < 1e-9, "{query}: {key}"),
                    None => prop_assert_eq!(score, &base[key], "{}: {}", query, key),
                }
            }
            let one = find(&filled(1, &docs, synonyms), &query, &options)?;
            prop_assert_eq!(
                format!("{:?}", one.documents),
                format!("{:?}", whole.documents)
            );

            for asked in [
                options.clone().explain_score(),
                options.clone().sort_by("n", Order::Asc),
            ] {
                prop_assert_eq!(&scores(&find(&engine, &query, &asked)?), &found);
            }
            // Few words and short texts give many records of one score.
            let mut paged = Vec::new();
            let mut asked = options.clone().limit(0, size).with_page_token();
            loop {
                let page = find(&engine, &query, &asked)?;
                prop_assert_eq!(page.total, whole.total);
                paged.extend(page.documents);
                prop_assert!(paged.len() <= whole.documents.len(), "{}", query);
                match page.page_token {
                    Some(token) => asked = asked.after(&token),
                    None => break,
                }
            }
            prop_assert_eq!(
                format!("{:?}", paged),
                format!("{:?}", whole.documents),
                "{}",
                query
            );

            let rows = AggregateOptions::new()
                .dialect(dialect)
                .add_scores()
                .load(&["__key"]);
            let rows = engine.aggregate("i", &query, &rows).unwrap();
            let cell = |row: &[(String, Val)], name: &str| {
                let cell = row.iter().find(|(n, _)| n == name);
                cell.unwrap().1.clone()
            };
            let mut scored = BTreeMap::new();
            for row in &rows.rows {
                match (cell(row, "__key"), cell(row, "__score")) {
                    (Val::Text(key), Val::Num(score)) => {
                        scored.insert(String::from_utf8(key).unwrap(), score);
                    }
                    other => prop_assert!(false, "{}: {:?}", query, other),
                }
            }
            prop_assert_eq!(&scored, &found, "{}", query);
            if found.iter().any(|(key, score)| *score > base[key]) {
                raised.set(raised.get() + 1);
            }
            Ok(())
        };
    run(CASES, strategy, test);
    // The queries are not all ones that find or raise nothing.
    assert!(raised.get() > CASES / 10, "only {} raise", raised.get());
}

/// A highlight marks the words of a should part as those of any other part.
#[test]
fn a_should_part_is_highlighted_as_one_of_two_parts() {
    let strategy = (docs(), part(false), raise(), any::<bool>());
    run(CASES, strategy, |(docs, must, raise, synonyms)| {
        let engine = filled(2, &docs, synonyms);
        let options = options(2).highlight();
        let (must, raise) = (must.text(false), raise.text(true));
        let shown = |query: &str| -> Result<BTreeMap<String, String>, TestCaseError> {
            let found = find(&engine, query, &options)?;
            let fields = found.documents.iter().map(|d| format!("{:?}", d.fields));
            Ok(keys(&found).into_iter().zip(fields).collect())
        };
        let found = shown(&format!("({must}) ~{raise}"))?;
        let either = shown(&format!("({must})|({raise})"))?;
        for (key, fields) in &found {
            prop_assert_eq!(fields, &either[key], "({}) ~{}: {}", must, raise, key);
        }
        Ok(())
    });
}

/// With the text in one language, a should part of any version matches whole, and scores by that
/// language alone.
#[test]
fn a_should_part_next_to_a_text_in_one_language() {
    let engine = sharded(3);
    let languages = [("en", "english"), ("es", "standard")];
    let index = IndexDefinition::new("i")
        .field(IndexField::text("d").languages(&languages))
        .field(IndexField::tag("g"));
    engine.create_index(&index).unwrap();
    let values = [
        "red shoes",
        "shoes red",
        "shoes",
        "blue shoes sale",
        "red",
        "",
    ];
    for (i, en) in values.iter().enumerate() {
        for (j, es) in values.iter().enumerate() {
            let g = ["x", "y"][(i + j) % 2];
            let fields = [("d.en", *en), ("d.es", *es), ("g", g)];
            put(&engine, &format!("d:{i}{j}"), &fields);
        }
    }
    let options = options(2).text(TextQuery {
        words: "shoes".to_owned(),
        language: Some("en".to_owned()),
        ..TextQuery::default()
    });
    let score = |query: &str| scores(&engine.search("i", query, &options).unwrap());
    let base = score("");
    assert_eq!(base.len(), 24);
    for part in [
        "@d.en:red",
        "@d.es:red",
        "@d:red",
        "red",
        "@d.es:\"red shoes\"",
        "@d.en:\"red shoes\"",
        "(@d.en:red @d.es:re*)",
        "(@d.en:red @d.es:\"red shoes\")",
        "(@d.en:red -@d.es:red)",
        "(@d.en:red (@d.es:blue|@g:{x}))",
        "(@d.es:red @g:{x})",
        "(@d.en:red ~@d.es:red)",
        "(@d.en:red|@d.es:red)",
        "@d.en:%rad%",
    ] {
        let found = score(&format!("~{part}"));
        let both = score(part);
        assert!(found.keys().eq(base.keys()), "{part}");
        for (key, score) in &found {
            let wanted = both.get(key).unwrap_or(&base[key]);
            assert!(
                (score - wanted).abs() < 1e-9,
                "~{part}: {key} has {score}, not {wanted}"
            );
        }
    }
}

/// `~` as a character of something else, next to signs, in a scope and in a parameter.
#[test]
fn a_tilde_in_odd_places() {
    let engine = filled(2, &Docs::new(), false);
    let texts = [
        "red shoes",
        "blue shoes",
        "red",
        "\u{e9}t\u{e9} \u{9774} shoes",
        "a~b shoes",
    ];
    for (i, text) in texts.iter().enumerate() {
        put(&engine, &format!("d:{i}"), &[("t", text), ("g", "a~b, x")]);
    }
    let huge = format!("shoes{}", " ~red".repeat(500));
    for dialect in [1, 2, 3, 4] {
        let options = options(dialect);
        let found = |query: &str| {
            let found = engine.search("i", query, &options);
            scores(&found.unwrap_or_else(|e| panic!("{query}: {e}")))
        };
        let shoes = found("shoes");
        for query in [
            "@t:(shoes ~red)",
            "@t:(~red shoes)",
            "shoes ~ red",
            "shoes  ~\t(  red )",
            "shoes ~~~red",
            "shoes ~\u{e9}t\u{e9}",
            "shoes ~\u{9774}",
            "shoes ~@t|o:red",
            "shoes ~nowhere",
            &huge,
        ] {
            let raised = found(query);
            assert!(raised.keys().eq(shoes.keys()), "{query:.40}");
            for (key, score) in &raised {
                assert!(score.is_finite() && *score >= shoes[key], "{query:.40}");
            }
        }
        assert_eq!(found("shoes ~nowhere"), shoes);
        assert!(found("shoes ~\u{e9}t\u{e9}")["d:3"] > shoes["d:3"]);
        assert!(found("shoes ~\u{9774}")["d:3"] > shoes["d:3"]);
        // In a tag, a phrase and behind a backslash it is no sign.
        assert_eq!(found("@g:{a\\~b}").len(), texts.len());
        assert_eq!(found("\"~red\"").len(), found("red").len());
        assert!(found("shoes \\~red").len() < shoes.len());
    }
    // A parameter is no word with `~` either, and one in a tag of the part is filled in.
    for (value, raises) in [("x", true), ("y", false)] {
        let asked = options(2).params(&[("p", value)]);
        let found = |query: &str| engine.search("i", query, &asked);
        assert!(found("shoes $p").is_err() && found("shoes ~$p").is_err());
        let base = scores(&found("shoes").unwrap());
        let raised = scores(&found("shoes ~(red @g:{$p})").unwrap());
        assert_eq!(raised["d:0"] > base["d:0"], raises);
        assert_eq!(raised["d:1"], base["d:1"]);
    }
}

/// `search_prefix` picks the index by the fields a should part names too, and its errors are
/// those of the index.
#[test]
fn a_should_part_counts_when_a_prefix_picks_the_index() {
    let engine = engine();
    let words = IndexDefinition::new("words")
        .prefix("p:")
        .field(IndexField::text("t"))
        .field(IndexField::tag("g"));
    let numbers = IndexDefinition::new("numbers")
        .prefix("p:")
        .priority(1)
        .field(IndexField::numeric("n"))
        .field(IndexField::tag("g"));
    engine.create_index(&words).unwrap();
    engine.create_index(&numbers).unwrap();
    put(&engine, "p:1", &[("t", "red"), ("g", "x"), ("n", "1")]);
    let search = |query: &str| engine.search_prefix("p:", query, &options(2));
    for query in ["@g:{x} ~@t:red", "~@t:{red}", "~(@t:red @g:{x})"] {
        let found = search(query).unwrap();
        assert_eq!((&*found.index, found.total), ("words", 1), "{query}");
        assert!(found.documents[0].score > Some(0.0), "{query}");
    }
    for query in [
        "~@g:{x}",
        "~@n:[1 2]",
        "@g:{x} ~@t:red @n:[1 2]",
        "~@no:red",
    ] {
        assert!(search(query).is_err(), "{query}");
    }
}

/// Records that expire between two pages leave the list, and the others keep their place.
#[test]
fn pages_with_should_words_while_records_expire() {
    let clock = Arc::new(ManualClock::new(SystemTime::now()));
    let engine = Rations::new(Config {
        clock: Arc::clone(&clock) as Arc<dyn Clock>,
        shards_per_collection: NonZeroUsize::new(4).unwrap(),
        ..Config::default()
    });
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("t")))
        .unwrap();
    for i in 0..40 {
        let key = format!("d:{i:02}");
        put(&engine, &key, &[("t", ["shoes red", "shoes old"][i % 2])]);
        if i % 5 == 0 {
            assert!(engine.expire(&key, Duration::from_secs(1)));
        }
    }
    let asked = options(2).limit(0, 6).with_page_token();
    let first = engine.search("i", "shoes ~red", &asked).unwrap();
    assert_eq!(first.total, 40);
    clock.advance(Duration::from_secs(2));
    let mut left = Vec::new();
    let mut token = first.page_token.clone();
    while let Some(after) = token {
        let page = engine
            .search("i", "shoes ~red", &asked.clone().after(&after))
            .unwrap();
        assert_eq!(page.total, 32);
        left.extend(keys(&page));
        token = page.page_token;
    }
    // Those with `red` have even numbers and come first; the keys decide between equal scores.
    let order = (0..40).step_by(2).chain((1..40).step_by(2));
    let expected: Vec<String> = order.map(|i| format!("d:{i:02}")).collect();
    assert_eq!(keys(&first), expected[..6]);
    let alive = |key: &&String| key[2..].parse::<usize>().unwrap() % 5 != 0;
    let expected: Vec<&String> = expected[6..].iter().filter(alive).collect();
    assert_eq!(left.iter().collect::<Vec<_>>(), expected);
}

/// While others write, a should part never loses or adds a record that nobody touches.
#[test]
fn should_words_while_others_write() {
    let engine = sharded(4);
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("t")))
        .unwrap();
    for i in 0..50 {
        put(&engine, &format!("a:{i:02}"), &[("t", "shoes red")]);
        put(&engine, &format!("b:{i:02}"), &[("t", "shoes old")]);
    }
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
                let found = engine
                    .search("i", "shoes ~\"shoes red\"", &options(2))
                    .unwrap();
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
