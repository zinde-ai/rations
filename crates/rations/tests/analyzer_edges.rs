//! Fields matched through their analyzer, where the reference of `analyzer_model` does not look:
//! filters in an unusual order, summaries of regex fields, several indexes over one hash,
//! aggregations, expiry, empty and very long values, and many threads.

mod common;

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, UNIX_EPOCH};

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{
    AggregateOptions, IndexDefinition, IndexField, Rations, Reduce, SearchOptions, Summarize,
};
use rations::expiry::ManualClock;
use rations::expr::Val;
use rations::query::Order;

fn def(tokenizer: Tokenizer, filters: &[Filter]) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    }
}

fn grams(min: u32, max: u32) -> AnalyzerDef {
    def(Tokenizer::Ngram { min, max }, &[Filter::Lowercase])
}

fn capture(pattern: &str) -> AnalyzerDef {
    let pattern = pattern.to_owned();
    def(Tokenizer::RegexCapture { pattern, group: 0 }, &[])
}

/// An engine with the index `i` over the text field `t` with the custom analyzer `own`.
fn own(definition: AnalyzerDef) -> Rations {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .analyzer("own", definition)
        .field(IndexField::text("t").analyzer("own").sortable());
    engine.create_index(&index).unwrap();
    engine
}

fn found(engine: &Rations, index: &str, query: &str, options: &SearchOptions) -> Vec<String> {
    let page = engine
        .search(index, query, options)
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut keys = keys(&page);
    keys.sort();
    keys
}

fn shown(engine: &Rations, query: &str, options: &SearchOptions) -> Vec<u8> {
    let page = engine.search("i", query, options).unwrap();
    let fields = &page.documents[0].fields;
    fields.iter().find(|(n, _)| n == b"t").unwrap().1.clone()
}

/// With `english_stem` before `english_stopwords` a stopword of four letters leaves its stem.
/// `verbatim` looks for no stem, so the word is a stopword of the query, with `slop` as without.
#[test]
fn slop_and_verbatim_leave_out_a_stopword_stemmed_first() {
    let engine = own(def(
        Tokenizer::Standard,
        &[
            Filter::Lowercase,
            Filter::EnglishStem,
            Filter::EnglishStopwords,
        ],
    ));
    put(&engine, "d", &[("t", "red their fox")]);
    let verbatim = SearchOptions::new().verbatim();
    assert_eq!(found(&engine, "i", "red their fox", &verbatim), ["d"]);
    let near = verbatim.slop(5);
    assert_eq!(found(&engine, "i", "red fox", &near), ["d"]);
    assert_eq!(found(&engine, "i", "red their fox", &near), ["d"]);
    // Left out of the query, it is no word between the others in the document either.
    let next = SearchOptions::new().verbatim().slop(0).in_order();
    assert_eq!(found(&engine, "i", "red their fox", &next), ["d"]);
    // Where stems are looked for it is a word: in the query, and between two others.
    let next = SearchOptions::new().slop(0).in_order();
    assert_eq!(found(&engine, "i", "red their fox", &next), ["d"]);
    assert!(found(&engine, "i", "red fox", &next).is_empty());
    assert_eq!(found(&engine, "i", "red fox", &next.slop(1)), ["d"]);
}

/// The text of a document is a phrase of it, whatever the order of the filters.
#[test]
fn a_phrase_with_a_stopword_stemmed_first_finds_its_own_text() {
    let engine = own(def(
        Tokenizer::Standard,
        &[
            Filter::Lowercase,
            Filter::EnglishStem,
            Filter::EnglishStopwords,
        ],
    ));
    put(&engine, "d", &[("t", "red their fox")]);
    let options = SearchOptions::new();
    assert_eq!(found(&engine, "i", "\"red their fox\"", &options), ["d"]);
}

/// The byte after a word that a pattern cuts is no separator: it may start a character.
#[test]
fn a_summary_of_a_regex_field_keeps_characters() {
    let engine = own(capture("[a-z]+"));
    put(&engine, "d", &[("t", "t\u{e9} x")]);
    for len in 1..4 {
        let summary = SearchOptions::new().summarize_with(Summarize {
            len: Some(len),
            ..Summarize::default()
        });
        let text = shown(&engine, "t", &summary);
        assert!(std::str::from_utf8(&text).is_ok(), "{len}: {text:?}");
    }
}

#[test]
fn two_indexes_over_one_hash_keep_their_own_analyzers() {
    let engine = engine();
    for (name, definition) in [("grams", grams(2, 3)), ("codes", capture("[0-9]+"))] {
        let index = IndexDefinition::new(name)
            .prefix("d:")
            // The same name means another analyzer in each index.
            .analyzer("own", definition)
            .field(IndexField::text("t").analyzer("own"));
        engine.create_index(&index).unwrap();
    }
    let plain = IndexDefinition::new("plain")
        .prefix("d:")
        .field(IndexField::text("t"));
    put(&engine, "d:1", &[("t", "Running 123")]);
    // The last index is made over the hashes there are.
    engine.create_index(&plain).unwrap();
    put(&engine, "d:2", &[("t", "runs 23")]);
    let options = SearchOptions::new();
    let all = |query: &str| {
        ["grams", "codes", "plain"].map(|index| found(&engine, index, query, &options).join(" "))
    };
    assert_eq!(all("un"), ["d:1 d:2", "", ""]);
    assert_eq!(all("23"), ["d:1 d:2", "d:2", "d:2"]);
    assert_eq!(all("runs"), ["d:2", "", "d:1 d:2"]);
    put(&engine, "d:1", &[("t", "walks 7")]);
    assert_eq!(all("runs"), ["d:2", "", "d:2"]);
    assert_eq!(all("7"), ["", "d:1", "d:1"]);
    engine.drop_index("grams", false).unwrap();
    assert_eq!(found(&engine, "codes", "7", &options), ["d:1"]);
    assert_eq!(found(&engine, "plain", "walk", &options), ["d:1"]);
}

#[test]
fn an_aggregation_selects_by_the_terms_and_groups_by_the_value() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .analyzer("own", grams(3, 3))
        .field(IndexField::text("t").analyzer("own").sortable())
        .field(IndexField::text("k").analyzer("keyword").sortable())
        .field(IndexField::text("e").analyzer("english"));
    engine.create_index(&index).unwrap();
    for (key, t, k, e) in [
        ("1", "Search", "New York", "running"),
        ("2", "SEARCH", "new york", "runs"),
        ("3", "arch", "Rome", "walks"),
        ("4", "sea", "Rome", "Runs"),
    ] {
        put(&engine, key, &[("t", t), ("k", k), ("e", e)]);
    }
    let groups = |query: &str, field: &str, options: AggregateOptions| {
        let options = options
            .group_by(
                &[field],
                &[
                    Reduce::count().alias("n"),
                    Reduce::new("TOLIST", &["@k"]).alias("all"),
                ],
            )
            .sort_by(&[(field, Order::Asc)], None);
        let result = engine.aggregate("i", query, &options).unwrap();
        let cell = |row: &[(String, Val)], name: &str| {
            let (_, value) = row.iter().find(|(n, _)| n == name).unwrap();
            match value {
                Val::Text(text) => String::from_utf8(text.clone()).unwrap(),
                Val::Num(n) => n.to_string(),
                other => format!("{other:?}"),
            }
        };
        let rows: Vec<String> = result
            .rows
            .iter()
            .map(|row| format!("{}={}", cell(row, field), cell(row, "n")))
            .collect();
        rows.join(" ")
    };
    let plain = AggregateOptions::new;
    // A sortable text groups by its lower-cased whole value, not by its terms.
    assert_eq!(groups("arc", "t", plain()), "arch=1 search=2");
    assert_eq!(groups("@e:running", "k", plain()), "new york=2 rome=1");
    assert_eq!(groups("@e:running", "k", plain().verbatim()), "new york=1");
    assert_eq!(groups("@k:Rome -sea", "k", plain()), "rome=1");
    assert_eq!(groups("@k:rome", "k", plain()), "");
}

fn at(clock: &Arc<ManualClock>, shards: usize) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        clock: clock.clone(),
        snapshot_interval: None,
        ..Config::default()
    }
}

/// A record that expired, was emptied or lost its field leaves no gram behind, nor any trace in
/// the scores of the others.
#[test]
fn what_is_gone_leaves_no_term_and_no_length() {
    let clock = Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ));
    let index = IndexDefinition::new("i")
        .analyzer("own", grams(2, 3))
        .field(IndexField::text("t").analyzer("own").index_empty());
    let options = SearchOptions::new().with_scores().dialect(2);
    let scores = |engine: &Rations| -> Vec<(String, f64)> {
        let page = engine.search("i", "sea", &options).unwrap();
        page.documents
            .iter()
            .map(|d| (d.key.clone(), d.score.unwrap()))
            .collect()
    };
    let clean = Rations::new(at(&clock, 4));
    clean.create_index(&index).unwrap();
    let used = Rations::new(at(&clock, 4));
    used.create_index(&index).unwrap();
    for (key, value) in [
        ("gone", "sea sea sea"),
        ("due", "search sea"),
        ("empty", "a sea view"),
    ] {
        put(&used, key, &[("t", value)]);
    }
    for engine in [&clean, &used] {
        put(engine, "kept", &[("t", "the search")]);
        put(engine, "empty", &[("t", "")]);
        put(engine, "bare", &[("t", "seal"), ("n", "1")]);
        engine.hash_remove("bare", &["t"]).unwrap();
    }
    assert!(used.delete("gone"));
    assert!(used.expire("due", Duration::from_secs(5)));
    assert_eq!(found(&used, "i", "sea", &options), ["due", "kept"]);
    // Due, and not removed yet.
    clock.advance(Duration::from_secs(6));
    assert_eq!(scores(&used), scores(&clean));
    assert_eq!(scores(&used).len(), 1);
    assert_eq!(found(&used, "i", "@t:\"\"", &options), ["empty"]);
    assert_eq!(found(&used, "i", "-se", &options), ["bare", "empty"]);
}

/// A value of many words and one very long word: every gram of the first 256 characters of a
/// word is found, and the writes that replace and delete it leave the index empty.
#[test]
fn long_values_and_long_words_of_grams_are_found() {
    let engine = own(grams(1, 15));
    // `zyxwvu` ends at character 256, the last one that is cut into grams.
    let mut long: String = (0..250u32)
        .map(|n| char::from(b'a' + (n * n % 23) as u8))
        .collect();
    long.push_str("zyxwvu");
    long.extend((0..20_000u32).map(|n| char::from(b'a' + (n * n % 23) as u8)));
    let words: String = (0..5_000).map(|n| format!("w{n} ")).collect();
    put(&engine, "word", &[("t", &long)]);
    put(&engine, "words", &[("t", &words)]);
    let options = SearchOptions::new();
    assert_eq!(found(&engine, "i", "zyxwvu", &options), ["word"]);
    assert_eq!(found(&engine, "i", "w4999", &options), ["words"]);
    // A word of the query as long as the value needs all its grams there.
    assert_eq!(found(&engine, "i", &long, &options), ["word"]);
    assert_eq!(
        found(&engine, "i", &format!("{long}!z"), &options),
        ["word"]
    );
    assert_eq!(
        found(&engine, "i", &format!("{}zz", &long[..254]), &options),
        Vec::<String>::new()
    );
    let marked = shown(&engine, "zyxwvu", &options.clone().highlight());
    assert_eq!(marked.len(), long.len() + "<b></b>".len());
    put(&engine, "word", &[("t", "short")]);
    assert!(engine.delete("words"));
    assert_eq!(found(&engine, "i", "zyx", &options), Vec::<String>::new());
    assert_eq!(found(&engine, "i", "ort", &options), ["word"]);
}

/// 256 characters of three bytes each, all different: every gram stands at one place only.
fn at_the_limit() -> String {
    let head: String = (0x4e00..).filter_map(char::from_u32).take(256).collect();
    assert_eq!((head.chars().count(), head.len()), (256, 768));
    head
}

/// The first 256 characters of a word are cut into grams, in a value and in a query word.
#[test]
fn words_around_the_gram_limit() {
    let engine = own(grams(1, 15));
    let head = at_the_limit();
    let options = SearchOptions::new();
    let find = |query: &str| found(&engine, "i", query, &options);
    let gram = |word: &str, from: usize, size: usize| -> String {
        word.chars().skip(from).take(size).collect()
    };
    let over = format!("{head}xrest");
    let value = format!("{head}{} harbour", "y".repeat(20_000));
    put(&engine, "at", &[("t", &head)]);
    put(&engine, "over", &[("t", &over)]);
    put(&engine, "value", &[("t", &value)]);
    // Without the last gram of the 256 characters.
    let lacks = format!("{}\u{e9}xrest", gram(&head, 0, 255));
    put(&engine, "lacks", &[("t", &lacks)]);
    for size in 1..=15 {
        // The gram that ends at character 256, and the one that ends right after it.
        let last = gram(&over, 256 - size, size);
        assert_eq!(find(&last), ["at", "over", "value"], "{size}");
        let after = gram(&over, 257 - size, size);
        assert_eq!(find(&after), Vec::<String>::new(), "{size}");
    }
    assert_eq!(find(&gram(&head, 0, 15)), ["at", "lacks", "over", "value"]);
    for rest in ["", "z", "another"] {
        let query = format!("{head}{rest}");
        assert_eq!(find(&query), ["at", "over", "value"], "{rest}");
    }
    assert_eq!(find("harbour"), ["value"]);
    let stored = engine.hash_get("value", "t").unwrap().unwrap();
    assert!(stored == value.as_bytes(), "{} bytes", stored.len());
}

/// A cut word counts as one word in scores, a restored engine finds what the first one did, and
/// an expired record leaves none of its grams.
#[test]
fn a_cut_word_in_scores_after_a_restore_and_after_expiry() {
    let clock = Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ));
    let engine = Rations::new(at(&clock, 4));
    let index = IndexDefinition::new("i")
        .analyzer("own", grams(1, 15))
        .field(IndexField::text("t").analyzer("own"));
    engine.create_index(&index).unwrap();
    let head = at_the_limit();
    let value = format!("{head}{}", "z".repeat(5_000));
    put(&engine, "at", &[("t", &format!("{head} sea"))]);
    put(&engine, "long", &[("t", &format!("{value} sea"))]);
    let mut bytes = Vec::new();
    engine.db().snapshot_to(&mut bytes).unwrap();
    let copy = Database::new(at(&clock, 2));
    copy.restore(&bytes[..], &[]).unwrap();
    let copy = Rations::over(copy);
    let last: String = head.chars().skip(241).collect();
    let options = SearchOptions::new().with_scores();
    for engine in [&engine, &copy] {
        for query in ["sea", &last, &value, &format!("{head}other")] {
            let page = engine.search("i", query, &options).unwrap();
            let scores: Vec<f64> = page.documents.iter().map(|d| d.score.unwrap()).collect();
            assert_eq!(scores.len(), 2);
            assert_eq!(scores[0], scores[1]);
        }
        assert!(found(engine, "i", "z", &options).is_empty());
    }
    assert!(engine.expire("long", Duration::from_secs(5)));
    clock.advance(Duration::from_secs(6));
    assert_eq!(found(&engine, "i", &value, &options), ["at"]);
}

/// A synonym group compares whole words, also where their first 256 characters are the same.
#[test]
fn a_synonym_group_compares_whole_words_over_the_gram_limit() {
    let engine = own(grams(1, 15));
    let head = at_the_limit();
    put(&engine, "sea", &[("t", "sea")]);
    put(&engine, "long", &[("t", &format!("{head}rest"))]);
    let member = format!("{head}one");
    engine
        .set_synonym_group("i", "g", &[member.as_str(), "sea"])
        .unwrap();
    let options = SearchOptions::new();
    assert_eq!(found(&engine, "i", &member, &options), ["long", "sea"]);
    assert_eq!(found(&engine, "i", "sea", &options), ["long", "sea"]);
    let other = format!("{head}two");
    assert_eq!(found(&engine, "i", &other, &options), ["long"]);
}

/// Values that are not valid UTF-8: a word that is not cut into grams gives none, the others and
/// the other tokenizers go on.
#[test]
fn invalid_utf_8_is_stored_matched_and_marked() {
    let value = b"ok \xff\xfebad caf\xc3\xa9 \xc3";
    let engine = own(grams(2, 3));
    engine.hash_set("d", &[("t", value)]).unwrap();
    let options = SearchOptions::new().highlight();
    assert_eq!(
        shown(&engine, "ok", &options),
        b"<b>ok</b> \xff\xfebad caf\xc3\xa9 \xc3"
    );
    assert_eq!(
        shown(&engine, "f\u{e9}", &options),
        b"ok \xff\xfebad <b>caf\xc3\xa9</b> \xc3"
    );
    assert_eq!(found(&engine, "i", "bad", &options), Vec::<String>::new());
    let engine = own(capture("[a-z]+"));
    engine.hash_set("d", &[("t", value)]).unwrap();
    assert_eq!(
        shown(&engine, "bad", &options),
        b"ok \xff\xfe<b>bad</b> caf\xc3\xa9 \xc3"
    );
}

/// Writers replace documents whose value is always one of a few while others search, add a
/// field and take snapshots: a search never sees a document that lacks the word it asks for, and
/// afterwards the index is that of the last values.
#[test]
fn many_threads_write_and_search_through_analyzers() {
    let engine = Arc::new(engine());
    let index = IndexDefinition::new("i")
        .prefix("d:")
        .analyzer("grams", grams(2, 4))
        .analyzer("codes", capture("[0-9]+"))
        .field(IndexField::text("t").analyzer("grams"));
    engine.create_index(&index).unwrap();
    let values = ["search 11", "research 22", "seal 33", ""];
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (engine, stop) = (engine.clone(), stop.clone());
            thread::spawn(move || {
                let options = SearchOptions::new().with_scores().limit(0, 1000);
                let mut rounds = 0;
                while !stop.load(Ordering::Relaxed) || rounds == 0 {
                    for word in ["arch", "sea", "33", "search"] {
                        let page = engine.search("i", word, &options).unwrap();
                        for document in &page.documents {
                            let (_, value) =
                                document.fields.iter().find(|(n, _)| n == b"t").unwrap();
                            let value = String::from_utf8(value.clone()).unwrap();
                            // Every gram of up to four letters: `search` is `sear`, `arch`...
                            assert!(value.contains(word), "{word}: {value}");
                            assert!(document.score.unwrap().is_finite());
                        }
                    }
                    rounds += 1;
                }
            })
        })
        .collect();
    let writers: Vec<_> = (0..4usize)
        .map(|writer| {
            let engine = engine.clone();
            thread::spawn(move || {
                for n in 0..600usize {
                    let key = format!("d:{writer}:{}", n % 20);
                    match (n * 7 + writer) % 9 {
                        0 => {
                            engine.delete(&key);
                        }
                        pick => put(&engine, &key, &[("t", values[pick % 4]), ("c", "x-9")]),
                    }
                }
            })
        })
        .collect();
    engine
        .alter_index("i", &[IndexField::text("c").analyzer("codes")])
        .unwrap();
    let mut bytes = Vec::new();
    engine.db().snapshot_to(&mut bytes).unwrap();
    for writer in writers {
        writer.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }

    let last: Vec<(String, String)> = engine
        .list_keys("d:*")
        .unwrap()
        .into_iter()
        .map(|key| {
            let value = engine.hash_get(&key, "t").unwrap().unwrap();
            (key, String::from_utf8(value).unwrap())
        })
        .collect();
    assert!(!last.is_empty());
    let options = SearchOptions::new().limit(0, 1000);
    for word in ["sea", "arch", "11", "33"] {
        let expected: BTreeSet<String> = last
            .iter()
            .filter(|(_, value)| value.contains(word))
            .map(|(key, _)| key.clone())
            .collect();
        let got: BTreeSet<String> = found(&engine, "i", word, &options).into_iter().collect();
        assert_eq!(got, expected, "{word}");
    }
    assert_eq!(found(&engine, "i", "@c:9", &options).len(), last.len());
    // The snapshot taken in the middle is whole, with the analyzers of that moment.
    let copy = Database::new(Config::default());
    copy.restore(&bytes[..], &[]).unwrap();
    let copy = Rations::over(copy);
    for document in copy.search("i", "sea", &options).unwrap().documents {
        assert!(document
            .fields
            .iter()
            .any(|(_, v)| v.windows(3).any(|w| w == b"sea")));
    }
}

/// A field under another name: the query, `in_fields`, a returned name and its highlight all use
/// the analyzer of the hash field.
#[test]
fn an_aliased_field_uses_its_analyzer_under_every_name() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .analyzer("own", grams(2, 4))
        .field(IndexField::text("raw").alias("name").analyzer("own"))
        .field(IndexField::text("sku").alias("code").analyzer("keyword"))
        .field(IndexField::text("off").analyzer("own").no_index());
    engine.create_index(&index).unwrap();
    put(
        &engine,
        "d",
        &[
            ("raw", "Research"),
            ("sku", "New York"),
            ("off", "Research"),
        ],
    );
    let plain = SearchOptions::new().dialect(2);
    assert_eq!(found(&engine, "i", "@name:arch", &plain), ["d"]);
    assert_eq!(
        found(&engine, "i", "arch", &plain.clone().in_fields(&["name"])),
        ["d"]
    );
    assert_eq!(
        found(&engine, "i", "arch", &plain.clone().in_fields(&["code"])),
        Vec::<String>::new()
    );
    let params = plain.clone().params(&[("p", "New York")]);
    assert_eq!(found(&engine, "i", "@code:{Rome | $p}", &params), ["d"]);
    assert_eq!(
        found(&engine, "i", "@code:{Rome | york}", &plain),
        Vec::<String>::new()
    );
    for (field, name, query, expected) in [
        ("name", "shown", "arch", "<b>Research</b>"),
        ("raw", "code", "arch", "<b>Research</b>"),
        ("sku", "raw", "arch", "New York"),
        ("sku", "raw", "@code:{New York}", "<b>New York</b>"),
        // No field that is not indexed is searched, so nothing is marked there.
        ("off", "raw", "arch", "Research"),
    ] {
        let renamed = plain.clone().return_as(field, name).highlight();
        let page = engine.search("i", query, &renamed).unwrap();
        let (shown, value) = &page.documents[0].fields[0];
        assert_eq!(shown, name.as_bytes());
        assert_eq!(value, expected.as_bytes(), "{field} as {name}: {query}");
    }

    // One hash field cannot have two analyzers under two names.
    let twice = IndexDefinition::new("j")
        .field(IndexField::text("t").alias("x").analyzer("keyword"))
        .field(IndexField::text("t").alias("y").analyzer("standard"));
    let error = engine.create_index(&twice).unwrap_err().to_string();
    assert!(error.contains("Duplicate field"), "{error}");
}
