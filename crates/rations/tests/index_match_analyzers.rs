//! Fields matched through their analyzer: what a custom definition of a built-in analyzer gives
//! is what the built-in gives, one query over fields with different analyzers, highlights and
//! scores of grams, and a schema with analyzers in a snapshot and the write log.

mod common;

use std::fs;
use std::num::NonZeroUsize;

use common::{engine, failure, keys, put};
use proptest::prelude::*;
use rations::analyzer::{Analyzer, AnalyzerDef, Filter as Step, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{
    Highlight, IndexDefinition, IndexField, Rations, SearchOptions, StorageOption, Summarize,
};
use rations::log::LogEntry;
use rations::query::filter::{Filter, Pattern};
use rations::query::Query;
use rations::schema::{FieldNames, FieldType, Schema, TagOptions};
use rations::score::DocTerms;
use rations::shard::Shard;

fn def(tokenizer: Tokenizer, filters: &[Step]) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    }
}

fn edge(min: u32, max: u32) -> AnalyzerDef {
    def(Tokenizer::EdgeNgram { min, max }, &[Step::Lowercase])
}

fn split(pattern: &str) -> AnalyzerDef {
    let pattern = pattern.to_owned();
    def(Tokenizer::RegexSplit { pattern }, &[Step::Lowercase])
}

fn index(engine: &Rations, definition: IndexDefinition) {
    engine.create_index(&definition).expect("create");
}

fn found(engine: &Rations, name: &str, query: &str, options: &SearchOptions) -> Vec<String> {
    let page = engine
        .search(name, query, options)
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut keys = keys(&page);
    keys.sort();
    keys
}

/// Whatever a search answers, as text: documents, scores, their explanations, fields, or the
/// error.
fn answer(engine: &Rations, query: &str, options: &SearchOptions) -> String {
    match engine.search("i", query, options) {
        Ok(page) => format!("{page:?}"),
        Err(e) => format!("error: {e}"),
    }
}

/// `english` and `standard` run their own code; their definitions given as custom analyzers run
/// the general one. Both must answer every query the same: documents, scores, explanations,
/// highlights and summaries.
#[test]
fn a_custom_definition_of_a_built_in_answers_like_the_built_in() {
    let docs = [
        ("The quick brown fox", "Running home, he runs"),
        ("quick, very very BROWN foxes", "there and back"),
        ("red\\-ish shoes (it's 2 FAST)", "\\+run walks"),
        ("the, a; IS", "Çay İstanbul ΑΣ caf\u{e9}s"),
        ("", "running running shoes run ran runner quick brown"),
        (
            "runs",
            "one two three four five six seven eight nine ten eleven fox twelve",
        ),
    ];
    let queries = [
        "running",
        "run",
        "RUNS",
        "fox",
        "foxes",
        "the",
        "the fox",
        "@a:the",
        "@a:(the fox)",
        "quick brown",
        "quick | shoes",
        "-running",
        "quick -brown",
        "\"quick brown\"",
        "\"the quick\"",
        "\"the\"",
        "\"running\"",
        "\"red\\-ish shoes\"",
        "red\\-ish",
        "ish",
        "run*",
        "th*",
        "*ing",
        "*run",
        "*ox*",
        "%foxs%",
        "%the%",
        "%run%",
        "@a:{quick}",
        "@a:{running}",
        "@a:{quick | runs}",
        "@a:{the}",
        "@b:running",
        "@a|b:runs",
        "caf\u{e9}",
        "istanbul",
        "ας",
        "\\+run",
        "~fox",
        "zebra",
        "quick zebra",
        "@a:\"\"",
        "s",
        "2",
        "(quick fox) | (-shoes run)",
        "missing*",
    ];
    for builtin in ["english", "standard"] {
        let built = |custom: bool| {
            // One shard: the score of a prefix over two fields depends on the words that share a
            // shard, and each engine spreads its documents in its own way.
            let engine = Rations::new(Config {
                shards_per_collection: NonZeroUsize::MIN,
                ..Config::default()
            });
            let name = if custom { "mine" } else { builtin };
            let mut definition = IndexDefinition::new("i")
                .field(
                    IndexField::text("a")
                        .analyzer(name)
                        .weight(5.0)
                        .index_empty(),
                )
                .field(IndexField::text("b").analyzer(name).sortable());
            if custom {
                let same = Analyzer::from_name(builtin).unwrap().definition();
                definition = definition.analyzer(name, same);
            }
            index(&engine, definition);
            for (n, (a, b)) in docs.iter().enumerate() {
                // A suffix never reads a word that starts with `+` in the built-in `standard`, which
                // has no way to tell it from a stem; a definition without stems does.
                let b = match builtin {
                    "standard" => b.replace("\\+", ""),
                    _ => (*b).to_owned(),
                };
                put(&engine, &format!("d:{n}"), &[("a", a), ("b", &b)]);
            }
            engine
        };
        let (own, custom) = (built(false), built(true));
        let base = || SearchOptions::new().with_scores().limit(0, 50);
        let all = [
            base().explain_score(),
            base().dialect(2),
            base().verbatim(),
            base().highlight(),
            base()
                .highlight_with(Highlight {
                    open: "[".to_owned(),
                    close: "]".to_owned(),
                    ..Highlight::default()
                })
                .summarize_with(Summarize {
                    frags: Some(2),
                    len: Some(4),
                    ..Summarize::default()
                }),
            base().summarize_with(Summarize {
                fields: vec!["b".to_owned()],
                ..Summarize::default()
            }),
            base().slop(1),
            base().in_order().verbatim(),
            base().in_fields(&["b"]),
        ];
        for query in queries {
            for (n, options) in all.iter().enumerate() {
                assert_eq!(
                    answer(&own, query, options),
                    answer(&custom, query, options),
                    "{builtin}: {query} with options {n}"
                );
            }
        }
    }
}

#[test]
fn each_field_of_one_word_uses_its_own_analyzer() {
    let engine = engine();
    index(
        &engine,
        IndexDefinition::new("i")
            .analyzer("prefixes", edge(2, 4))
            .analyzer("codes", split("[-_]+"))
            .field(IndexField::text("title"))
            .field(IndexField::text("name").analyzer("prefixes"))
            .field(IndexField::text("sku").analyzer("keyword"))
            .field(IndexField::text("code").analyzer("codes")),
    );
    put(&engine, "d:1", &[("title", "runs"), ("name", "walk")]);
    put(&engine, "d:2", &[("title", "walk"), ("name", "running")]);
    put(&engine, "d:3", &[("sku", "Running")]);
    put(&engine, "d:4", &[("code", "AB-running_9")]);
    put(&engine, "d:5", &[("title", "the fox"), ("sku", "the")]);
    let plain = SearchOptions::new();
    let find = |query: &str| found(&engine, "i", query, &plain);
    // The stem in `title`, all grams of up to four letters in `name`, the part in `code`; `sku`
    // needs the case.
    assert_eq!(find("running"), ["d:1", "d:2", "d:4"]);
    assert_eq!(find("Running"), ["d:1", "d:2", "d:3", "d:4"]);
    assert_eq!(find("@name|sku:Running"), ["d:2", "d:3"]);
    // VERBATIM leaves out the stem of `title` only.
    let verbatim = SearchOptions::new().verbatim();
    assert_eq!(found(&engine, "i", "running", &verbatim), ["d:2", "d:4"]);
    // Too short for the grams, not for the others.
    assert_eq!(find("9"), ["d:4"]);
    assert_eq!(find("@name:w"), Vec::<String>::new());
    assert_eq!(find("@name:w | @title:walk"), ["d:2"]);
    // `title` drops the stopword, so it asks nothing of a document; `sku` alone holds it.
    assert_eq!(find("the fox"), ["d:5"]);
    assert_eq!(find("@title|sku:the"), Vec::<String>::new());
    assert_eq!(find("@sku:the"), ["d:5"]);
    let infields = SearchOptions::new().in_fields(&["sku"]);
    assert_eq!(found(&engine, "i", "the", &infields), ["d:5"]);
    // Patterns read the stored terms of each field, written as they are there.
    assert_eq!(find("RUNN*"), ["d:2", "d:4"]);
    assert_eq!(find("@sku:Run*"), ["d:3"]);
    assert_eq!(find("@sku:run*"), Vec::<String>::new());
    assert_eq!(find("@name:*unn"), ["d:2"]);
    assert_eq!(find("@code:%runing%"), ["d:4"]);
    assert_eq!(find("@sku:%the%"), ["d:5"], "no stopword there");

    // A phrase and SLOP need words in order: the fields without are named, and can be left out.
    for (query, options) in [
        ("\"walk home\"", SearchOptions::new()),
        ("\"walk\"", SearchOptions::new()),
        ("@title|name:\"walk home\"", SearchOptions::new()),
        ("walk home", SearchOptions::new().slop(1)),
    ] {
        let error = failure(&engine, "i", query, &options);
        assert!(
            error.contains("`name`") && error.contains("`prefixes`"),
            "{query}: {error}"
        );
    }
    assert_eq!(find("@title:\"the fox\""), ["d:5"]);
    assert_eq!(find("@title|code:\"ab-running\""), ["d:4"]);
    let near = SearchOptions::new()
        .in_fields(&["title", "code"])
        .in_order();
    assert_eq!(found(&engine, "i", "ab running_9", &near), ["d:4"]);
    assert_eq!(
        found(&engine, "i", "running_9 ab", &near),
        Vec::<String>::new()
    );
}

/// The rules for the words of a query on a field of grams, against the plain reading of them:
/// a value has the word if it has every gram the analyzer makes of the word.
#[test]
fn a_word_on_a_gram_field_needs_all_its_grams() {
    let values = [
        "search",
        "searches",
        "sea",
        "researching",
        "arch",
        "a",
        "se",
        "sears",
        "banana",
        "aaaa",
        "aaa",
        "the",
        "then",
        "there",
        "\u{e9}t\u{e9}s",
        "x\u{e9}t",
        "ARCHES",
    ];
    let filters: [&[Step]; 3] = [
        &[],
        &[Step::Lowercase],
        &[Step::Lowercase, Step::EnglishStopwords],
    ];
    for steps in filters {
        for (min, max) in [(1, 1), (1, 3), (2, 3), (2, 10), (3, 3)] {
            for tokenizer in [
                Tokenizer::Ngram { min, max },
                Tokenizer::EdgeNgram { min, max },
            ] {
                let definition = def(tokenizer, steps);
                let engine = engine();
                index(
                    &engine,
                    IndexDefinition::new("i")
                        .analyzer("g", definition.clone())
                        .field(IndexField::text("t").analyzer("g")),
                );
                for value in values {
                    put(&engine, &format!("d:{value}"), &[("t", value)]);
                }
                let texts = |text: &str| -> Vec<Vec<u8>> {
                    let terms = definition.analyze(text.as_bytes()).unwrap();
                    terms.into_iter().map(|t| t.text).collect()
                };
                for word in values {
                    let wanted = texts(word);
                    let mut expected: Vec<String> = values
                        .iter()
                        .filter(|value| {
                            let held = texts(value);
                            !wanted.is_empty() && wanted.iter().all(|gram| held.contains(gram))
                        })
                        .map(|value| format!("d:{value}"))
                        .collect();
                    expected.sort();
                    let options = SearchOptions::new().limit(0, 100);
                    assert_eq!(
                        found(&engine, "i", word, &options),
                        expected,
                        "{word} with {definition:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn highlights_and_summaries_mark_the_words_of_the_analyzer() {
    let engine = engine();
    index(
        &engine,
        IndexDefinition::new("i")
            .analyzer("prefixes", edge(2, 4))
            .analyzer("codes", split("[-_]+"))
            .field(IndexField::text("name").analyzer("prefixes"))
            .field(IndexField::text("code").analyzer("codes"))
            .field(IndexField::text("sku").analyzer("keyword"))
            .field(IndexField::text("plain").analyzer("standard"))
            .field(IndexField::text("title")),
    );
    put(
        &engine,
        "d:1",
        &[
            ("name", "Search the second sea"),
            ("code", "AB-search_9-ab"),
            ("sku", "Sea View"),
            ("plain", "search searches"),
            ("title", "sea search searches"),
        ],
    );
    let shown = |query: &str, options: SearchOptions, field: &str| {
        let page = engine.search("i", query, &options).unwrap();
        let fields = &page.documents[0].fields;
        let (_, value) = fields.iter().find(|(n, _)| n == field.as_bytes()).unwrap();
        String::from_utf8(value.clone()).unwrap()
    };
    let marked = |query: &str, field: &str| shown(query, SearchOptions::new().highlight(), field);
    // The whole word around the gram, not a word that shares only a shorter gram (`se`).
    assert_eq!(marked("sea", "name"), "<b>Search</b> the second <b>sea</b>");
    assert_eq!(marked("searching", "name"), "<b>Search</b> the second sea");
    assert_eq!(
        marked("se*", "name"),
        "<b>Search</b> the <b>second</b> <b>sea</b>"
    );
    // A negation marks nothing.
    assert_eq!(
        marked("@name:sea -@name:zz", "name"),
        marked("@name:sea", "name")
    );
    assert_eq!(
        marked("@title:sea -(@name:xx)", "name"),
        "Search the second sea"
    );
    // The parts a pattern cuts; the whole value of a keyword.
    assert_eq!(marked("@code:ab", "code"), "<b>AB</b>-search_9-<b>ab</b>");
    assert_eq!(
        marked("@code:\"ab-search\"", "code"),
        "<b>AB</b>-<b>search</b>_9-<b>ab</b>"
    );
    assert_eq!(marked(r"@sku:Sea\ View", "sku"), "<b>Sea View</b>");
    assert_eq!(marked("@sku:{Sea View}", "sku"), "<b>Sea View</b>");
    // Each field of a built-in word analyzer marks its own words: `plain` not the stem looked for in
    // `title`, and neither the grams of `name`.
    assert_eq!(
        marked("search", "title"),
        "sea <b>search</b> <b>searches</b>"
    );
    assert_eq!(marked("search", "plain"), "<b>search</b> searches");
    assert_eq!(marked("@plain:search", "plain"), "<b>search</b> searches");
    assert_eq!(marked("@name:searching", "title"), "sea search searches");
    // A summary is cut around the marked words.
    let summary = SearchOptions::new().summarize_with(Summarize {
        frags: Some(1),
        len: Some(2),
        ..Summarize::default()
    });
    assert_eq!(shown("second", summary, "name"), "the second ... ");
}

/// Two fields with one analyzer do not share their marks: a word, a phrase and a pattern looked for
/// in the first mark nothing in the second.
#[test]
fn fields_with_the_same_analyzer_mark_their_own_words() {
    let word = "chats";
    for analyzer in ["keyword", "french", "words"] {
        let engine = engine();
        index(
            &engine,
            IndexDefinition::new("i")
                .analyzer("words", split("/"))
                .field(IndexField::text("a").analyzer(analyzer))
                .field(IndexField::text("b").analyzer(analyzer)),
        );
        put(&engine, "d:1", &[("a", word), ("b", word)]);
        let marked = |query: &str| {
            let options = SearchOptions::new().highlight();
            let page = engine.search("i", query, &options).unwrap();
            ["a", "b"].map(|field| {
                let mut fields = page.documents[0].fields.iter();
                let (_, value) = fields.find(|(n, _)| n == field.as_bytes()).unwrap();
                String::from_utf8(value.clone()).unwrap()
            })
        };
        let bold = "<b>chats</b>";
        for query in ["@a:chats", "@a:{chats}", "@a:cha*"] {
            assert_eq!(marked(query), [bold, word], "{analyzer}: {query}");
        }
        assert_eq!(marked("chats"), [bold, bold], "{analyzer}");
        if analyzer != "keyword" {
            assert_eq!(marked("@b:\"chats\""), [word, bold], "{analyzer}");
        }
    }
}

#[test]
fn scores_count_the_terms_of_the_analyzer() {
    let field = TagOptions::analyzed(edge(2, 3)).unwrap();
    let mut doc = DocTerms::new();
    doc.add_field(&field, b"Sea search a", 2.0);
    // Each gram counts the weight of the field each time; the length counts the words that have
    // a gram.
    assert_eq!(
        (doc.freq(b"se"), doc.freq(b"sea"), doc.freq(b"sear")),
        (4, 4, 0)
    );
    assert_eq!(doc.length(), 4);
    let stemmed = TagOptions::analyzed(def(
        Tokenizer::RegexSplit {
            pattern: "/".to_owned(),
        },
        &[Step::Lowercase, Step::EnglishStem],
    ))
    .unwrap();
    let (counts, length) = stemmed.frequencies(b"Running/x", 10.0);
    let text = |s: &str| s.as_bytes().to_vec();
    assert_eq!(
        counts,
        [(text("+run"), 2), (text("running"), 10), (text("x"), 10)]
    );
    assert_eq!(length, 20);

    // Shorter and more frequent first, and the explanation names the gram.
    let engine = engine();
    index(
        &engine,
        IndexDefinition::new("i")
            .analyzer("prefixes", edge(2, 10))
            .field(IndexField::text("t").analyzer("prefixes")),
    );
    for (key, value) in [
        ("d:1", "search among many other words of a long title"),
        ("d:2", "sea search"),
        ("d:3", "nothing"),
    ] {
        put(&engine, key, &[("t", value)]);
    }
    let options = SearchOptions::new().with_scores().explain_score();
    let page = engine.search("i", "sea", &options).unwrap();
    assert_eq!(keys(&page), ["d:2", "d:1"]);
    let explained = format!("{:?}", page.documents[0].explanation);
    assert!(
        explained.contains("sea: (") && !explained.contains("\"se: ("),
        "{explained}"
    );
}

#[test]
fn a_pattern_with_context_is_run_on_the_query_word_too() {
    // The name before a dot: the word `main` alone has no dot, so the analyzer makes nothing of
    // it, and nothing is found. The stored terms are found by a prefix.
    let engine = engine();
    let names = Tokenizer::RegexCapture {
        pattern: r"(\w+)\.rs".to_owned(),
        group: 1,
    };
    index(
        &engine,
        IndexDefinition::new("i")
            .analyzer("names", def(names, &[]))
            .field(IndexField::text("t").analyzer("names")),
    );
    put(&engine, "d:1", &[("t", "src/main.rs")]);
    let options = SearchOptions::new();
    assert_eq!(found(&engine, "i", "main", &options), Vec::<String>::new());
    assert_eq!(found(&engine, "i", r"main\.rs", &options), ["d:1"]);
    assert_eq!(found(&engine, "i", "mai*", &options), ["d:1"]);
}

#[test]
fn terms_that_start_with_a_plus_are_words_where_nothing_is_stemmed() {
    let engine = engine();
    index(
        &engine,
        IndexDefinition::new("i").field(IndexField::text("t").analyzer("keyword").index_empty()),
    );
    put(&engine, "d:1", &[("t", "+4930")]);
    put(&engine, "d:2", &[("t", "")]);
    put(&engine, "d:3", &[("t", " padded ")]);
    let options = SearchOptions::new().dialect(2);
    assert_eq!(found(&engine, "i", "*30", &options), ["d:1"]);
    assert_eq!(found(&engine, "i", r"\+4930", &options), ["d:1"]);
    assert_eq!(found(&engine, "i", "@t:\"\"", &options), ["d:2"]);
    assert_eq!(found(&engine, "i", r"\ padded\ ", &options), ["d:3"]);
}

fn small(dir: Option<std::path::PathBuf>, log_enabled: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: dir,
        snapshot_interval: None,
        log_enabled,
        ..Config::default()
    }
}

#[test]
fn a_schema_with_analyzers_survives_the_log_a_snapshot_and_an_alter() {
    let dir = std::env::temp_dir().join(format!("rations-analyzers-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let analyzers = [
        edge(2, 5),
        split("[-_]+"),
        def(
            Tokenizer::RegexCapture {
                pattern: r"(\w+)@".to_owned(),
                group: 1,
            },
            &[Step::EnglishStem, Step::EnglishStopwords],
        ),
        Analyzer::Keyword.definition(),
    ];
    let db = Database::open(small(Some(dir.clone()), true)).unwrap();
    let mut schema = Schema::new()
        .text("plain")
        .tag("cat", TagOptions::default());
    for (n, definition) in analyzers.iter().enumerate() {
        let options = TagOptions {
            fold_sort: n == 0,
            keep_empty: n == 1,
            ..TagOptions::analyzed(definition.clone()).unwrap()
        };
        schema = schema.tag(&format!("f{n}"), options);
    }
    let items = db.create_collection("items", schema).unwrap();
    items
        .insert(
            "a",
            &[("f0", b"Search"), ("f1", b"AB-12"), ("f3", b"New York")],
        )
        .unwrap();
    db.snapshot().unwrap();

    let replica = Database::new(small(None, false));
    for entry in db.log_from(1).unwrap() {
        let decoded = LogEntry::decode(&entry.encode()).unwrap();
        assert_eq!(decoded, entry);
        replica.apply(&decoded).unwrap();
    }
    let loaded = Database::open(small(Some(dir.clone()), false)).unwrap();
    for copy in [&replica, &loaded] {
        let copy = copy.collection("items").unwrap();
        assert_eq!(copy.schema(), items.schema());
        for (field, value) in [("f0", "sea"), ("f1", "12"), ("f3", "New York")] {
            let query = Query::new().filter(Filter::eq(field, value));
            assert_eq!(copy.query(&query).unwrap().total, 1, "{field}");
        }
    }
    let _ = fs::remove_dir_all(&dir);

    // An index that gets a field with an analyzer later indexes the documents it has.
    let engine = engine();
    index(
        &engine,
        IndexDefinition::new("i")
            .analyzer("p", edge(2, 5))
            .field(IndexField::text("a")),
    );
    put(&engine, "d:1", &[("a", "x"), ("b", "Search")]);
    engine
        .alter_index("i", &[IndexField::text("b").analyzer("p")])
        .unwrap();
    assert_eq!(
        found(&engine, "i", "@b:sea", &SearchOptions::new()),
        ["d:1"]
    );
}

/// A snapshot with analyzers that was cut is refused, and one with a changed byte never panics.
#[test]
fn a_damaged_snapshot_with_analyzers_never_panics() {
    let db = Database::new(small(None, false));
    let schema = Schema::new()
        .tag("a", TagOptions::analyzed(edge(2, 5)).unwrap())
        .tag("b", TagOptions::analyzed(split("[-_]+")).unwrap());
    let items = db.create_collection("items", schema).unwrap();
    items
        .insert("k", &[("a", b"Search"), ("b", b"x-y")])
        .unwrap();
    let mut whole = Vec::new();
    db.snapshot_to(&mut whole).unwrap();
    let load = |bytes: &[u8]| {
        let copy = Database::new(small(None, false));
        copy.restore(bytes, &[]).map(|_| copy)
    };
    let found = |db: &Database| {
        let query = Query::new().filter(Filter::eq("a", "sea"));
        db.collection("items")
            .and_then(|items| items.query(&query))
            .map(|page| page.total)
    };
    assert_eq!(found(&load(&whole).unwrap()).unwrap(), 1);
    for cut in 0..whole.len() {
        assert!(load(&whole[..cut]).is_err(), "cut at {cut}");
    }
    for at in 0..whole.len() {
        for byte in [0, 1, b'(', b'9', 0xff] {
            let mut damaged = whole.clone();
            damaged[at] = byte;
            // An error, or a snapshot of something else.
            if let Ok(copy) = load(&damaged) {
                let _ = found(&copy);
            }
        }
    }
}

/// `no_offsets` refuses a phrase of two words, also when `in_fields` leaves no field to look in, and
/// for the words that a field's own analyzer reads.
#[test]
fn a_phrase_on_an_index_without_offsets_is_refused() {
    let engine = engine();
    index(
        &engine,
        IndexDefinition::new("i")
            .analyzer("codes", split("-"))
            .storage_option(StorageOption::NoOffsets)
            .field(IndexField::text("t"))
            .field(IndexField::text("c").analyzer("codes")),
    );
    put(&engine, "d:1", &[("t", "red fox"), ("c", "ab-12")]);
    let nowhere = SearchOptions::new().in_fields(&["nope"]);
    let plain = SearchOptions::new();
    for (query, options) in [
        ("\"red fox\"", &plain),
        ("\"red fox\"", &nowhere),
        ("@t:\"red fox\"", &plain),
        ("@c:\"ab-12\"", &plain),
    ] {
        let error = failure(&engine, "i", query, options);
        assert!(error.contains("no_offsets"), "{query}: {error}");
    }
    assert_eq!(found(&engine, "i", "@c:\"12\"", &plain), ["d:1"]);
}

#[test]
fn a_phrase_filter_needs_words_in_order() {
    let db = Database::new(small(None, false));
    let schema = Schema::new()
        .tag("grams", TagOptions::analyzed(edge(2, 5)).unwrap())
        .tag("codes", TagOptions::analyzed(split("-")).unwrap());
    let items = db.create_collection("items", schema).unwrap();
    items.insert("a", &[("codes", b"a-b-c")]).unwrap();
    let phrase = |field: &str, words: [&str; 2]| {
        items.query(&Query::new().filter(Filter::phrase(field, words, Some(0), true)))
    };
    assert_eq!(phrase("codes", ["b", "c"]).unwrap().total, 1);
    assert_eq!(phrase("codes", ["a", "c"]).unwrap().total, 0);
    assert!(phrase("grams", ["ab", "cd"]).is_err());
}

fn any_analyzer() -> impl Strategy<Value = AnalyzerDef> {
    let tokenizer = prop_oneof![
        Just(Tokenizer::Standard),
        Just(Tokenizer::Keyword),
        (1u32..4, 0u32..3).prop_map(|(min, more)| Tokenizer::Ngram {
            min,
            max: min + more
        }),
        (1u32..4, 0u32..3).prop_map(|(min, more)| Tokenizer::EdgeNgram {
            min,
            max: min + more
        }),
        Just(Tokenizer::RegexSplit {
            pattern: "[-_ ]+".to_owned()
        }),
        Just(Tokenizer::RegexCapture {
            pattern: r"(\w)(\w+)".to_owned(),
            group: 2
        }),
    ];
    let step = prop_oneof![
        Just(Step::Lowercase),
        Just(Step::EnglishStopwords),
        Just(Step::EnglishStem),
    ];
    (tokenizer, proptest::collection::vec(step, 0..4)).prop_map(|(t, f)| def(t, &f))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Whatever the analyzer, the index of a shard is that of its stored values after any
    /// writes, one by one and in bulk, and a value is found by each of its terms.
    #[test]
    fn the_index_holds_the_terms_of_the_stored_values(
        definition in any_analyzer(),
        writes in proptest::collection::vec(
            (0u8..6, proptest::option::of("[ABab the running_-]{0,14}")), 1..24),
    ) {
        let names = std::sync::Arc::new(FieldNames::new());
        let options = TagOptions::analyzed(definition).unwrap();
        let schema = Schema::new().tag("t", options.clone()).resolve(&names).unwrap();
        prop_assert!(matches!(schema.fields().next(), Some((_, FieldType::Tag(_)))));
        let mut shard = Shard::new(schema.clone(), names.clone());
        let mut last = std::collections::BTreeMap::new();
        for (key, value) in &writes {
            let key = format!("k{key}");
            match value {
                Some(value) => {
                    shard.insert(&key, &[("t", value.as_bytes())]).unwrap();
                    last.insert(key, value.clone());
                }
                None => {
                    shard.delete(&key);
                    last.remove(&key);
                }
            }
            prop_assert_eq!(shard.check_invariants(), Ok(()));
        }
        let mut bulk = Shard::new(schema, names);
        let fields: Vec<_> = last.values().map(|v| [("t", v.as_bytes())]).collect();
        let rows: Vec<_> = last.keys().zip(&fields).map(|(k, f)| (k.as_str(), &f[..])).collect();
        prop_assert!(bulk.insert_batch(&rows).iter().all(Result::is_ok));
        prop_assert_eq!(bulk.check_invariants(), Ok(()));
        for value in last.values() {
            for term in options.tokens(value.as_bytes()) {
                let holders = |s: &Shard, f: Filter| s.evaluate(&f).len();
                let eq = Filter::eq("t", &term);
                let expected = last
                    .values()
                    .filter(|v| options.tokens(v.as_bytes()).contains(&term))
                    .count() as u64;
                prop_assert_eq!(holders(&shard, eq.clone()), expected);
                prop_assert_eq!(holders(&bulk, eq), expected);
                let prefix = Filter::Pattern("t".into(), Pattern::Prefix(term.clone()));
                prop_assert!(holders(&shard, prefix) >= expected);
            }
        }
    }
}
