//! Which parts of an OR a score counts as one, and in which order, over fields that keep the case,
//! fold it, stem, or are Turkish: a part joins the first one that is spelled the same in some field,
//! else the first one it can be the same word or pattern as, and else counts by itself.

use rations::analyzer::{self, AnalyzerDef, Language, Tokenizer};
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::{Filter, Pattern};
use rations::query::{Query, ScoreSpec};
use rations::schema::{Schema, TagOptions};
use rations::score::Explain;

/// The fields: one that keeps the case, one that folds it, one that folds it and stems, and a
/// Turkish one.
const FIELDS: [&str; 4] = ["cased", "folds", "stems", "turkish"];

/// For each field a document that has `text` only there, and the document `all` that has it in every
/// field.
fn documents(text: &str) -> Collection {
    let analyzed = |filters: &[analyzer::Filter]| {
        let tokenizer = Tokenizer::Standard;
        let filters = filters.to_vec();
        TagOptions::analyzed(AnalyzerDef { tokenizer, filters }).unwrap()
    };
    let words = |stem| TagOptions {
        words: true,
        stem,
        ..TagOptions::default()
    };
    let lower = analyzer::Filter::Lowercase;
    let turkish = analyzer::Filter::Stopwords(Language::Turkish);
    let schema = Schema::new()
        .tag("cased", analyzed(&[]))
        .tag("folds", words(false))
        .tag("stems", words(true))
        .tag("turkish", analyzed(&[lower, turkish]));
    let database = Database::new(Config::default());
    let items = database.create_collection("items", schema).unwrap();
    for field in FIELDS {
        items.insert(field, &[(field, text.as_bytes())]).unwrap();
    }
    let all = FIELDS.map(|field| (field, text.as_bytes()));
    items.insert("all", &all).unwrap();
    items
}

/// The words of an explanation in order. The parts of a part are in brackets.
fn words_of(explain: &Explain) -> Vec<String> {
    if let Some((word, _)) = explain.text.split_once(": (") {
        return vec![word.to_owned()];
    }
    let parts: Vec<String> = explain.children.iter().flat_map(words_of).collect();
    match parts.len() {
        0 | 1 => parts,
        _ => vec![format!("[{}]", parts.join(" "))],
    }
}

/// Checks what the documents score on with an OR of `parts`: `expected` has a document and its words.
fn check(items: &Collection, parts: &[Filter], expected: &[(&str, &str)]) {
    for (key, words) in expected {
        let found = counted(items, key, parts.to_vec());
        assert_eq!(found, *words, "document {key} with {parts:?}");
    }
}

/// What the document `key` scores on with an OR of `parts`: each word that counts, in order.
fn counted(items: &Collection, key: &str, parts: Vec<Filter>) -> String {
    let spec = ScoreSpec::new(FIELDS.map(|field| (field, 1.0))).explain();
    let query = Query::new().filter(Filter::Or(parts)).scored(spec);
    let rows = items.query(&query).unwrap().rows;
    let row = rows.iter().find(|row| *row.key == *key);
    row.map_or(String::new(), |row| {
        words_of(row.explain.as_ref().unwrap()).join(" ")
    })
}

fn cased(word: &str) -> Filter {
    Filter::eq("cased", word)
}
fn folds(word: &str) -> Filter {
    Filter::eq("folds", word)
}
fn turkish(word: &str) -> Filter {
    Filter::eq("turkish", word)
}
/// A word and its stem.
fn stems(word: &str, stem: &str) -> Filter {
    Filter::or([Filter::eq("stems", word), Filter::eq("stems", stem)])
}
fn stem(stem: &str) -> Filter {
    Filter::eq("stems", stem)
}
fn prefix(field: &str, start: &str) -> Filter {
    Filter::Pattern(field.to_owned(), Pattern::Prefix(start.into()))
}

const TEXT: &str = "FOX Fox fox running run ISPARTA";

#[test]
fn a_word_joins_one_spelled_the_same_before_one_in_another_case() {
    let items = documents(TEXT);
    // Neither is spelled the same: the first.
    check(
        &items,
        &[cased("FOX"), cased("Fox"), folds("fox")],
        &[
            ("all", "[fox Fox]"),
            ("cased", "[FOX Fox]"),
            ("folds", "fox"),
        ],
    );
    // The second is.
    check(
        &items,
        &[cased("FOX"), cased("fox"), folds("fox")],
        &[
            ("all", "[FOX fox]"),
            ("cased", "[FOX fox]"),
            ("folds", "fox"),
        ],
    );
    // The first part looks in both fields by now, and has another word in the field of the third.
    check(
        &items,
        &[cased("FOX"), folds("fox"), cased("Fox")],
        &[
            ("all", "[fox Fox]"),
            ("cased", "[FOX Fox]"),
            ("folds", "fox"),
        ],
    );
    check(
        &items,
        &[cased("Fox"), folds("fox"), cased("fox"), turkish("fox")],
        &[("all", "[fox fox]"), ("cased", "[Fox fox]")],
    );
}

#[test]
fn a_repeated_word_counts_once_where_it_came_first() {
    let items = documents(TEXT);
    let parts = [folds("run"), folds("fox"), folds("run"), folds("fox")];
    check(&items, &parts, &[("all", "[run fox]")]);
}

#[test]
fn a_stem_joins_the_first_word_it_comes_from() {
    let items = documents(TEXT);
    check(
        &items,
        &[folds("running"), stem("+run")],
        &[("all", "+run"), ("folds", "running"), ("stems", "+run")],
    );
    // `run` is too short to have a stem.
    check(
        &items,
        &[folds("run"), stem("+run"), folds("running")],
        &[("all", "[run +run]"), ("folds", "[run running]")],
    );
    // `runs` took the stem, and is another word than `running` in the same field.
    check(
        &items,
        &[stem("+run"), folds("runs"), folds("running")],
        &[("all", "[+run running]"), ("folds", "running")],
    );
    check(
        &items,
        &[stems("running", "+run"), folds("run"), folds("running")],
        &[("all", "[[running +run] run]"), ("folds", "[running run]")],
    );
}

#[test]
fn a_word_joins_its_turkish_spelling() {
    let items = documents(TEXT);
    let (folded, dotless) = ("isparta", "ısparta");
    for parts in [
        [turkish(dotless), cased("ISPARTA"), folds(folded)],
        [folds(folded), cased("ISPARTA"), turkish(dotless)],
        [cased("ISPARTA"), turkish(dotless), folds(folded)],
    ] {
        check(
            &items,
            &parts,
            &[
                ("all", dotless),
                ("cased", "ISPARTA"),
                ("folds", folded),
                ("turkish", dotless),
            ],
        );
    }
    let items = documents("İZMİR");
    // The word field folds the dot that lower case leaves on `İ`.
    let dotted = "i\u{307}zmi\u{307}r";
    check(
        &items,
        &[folds(dotted), turkish("izmir")],
        &[("all", "izmir"), ("folds", "izmir"), ("turkish", "izmir")],
    );
}

#[test]
fn patterns_and_nested_parts_join_by_the_same_rule() {
    let items = documents(TEXT);
    check(
        &items,
        &[
            prefix("cased", "FO"),
            prefix("cased", "Fo"),
            prefix("folds", "fo"),
        ],
        &[
            ("all", "[fox Fox]"),
            ("cased", "[FOX Fox]"),
            ("folds", "fox"),
        ],
    );
    check(
        &items,
        &[
            prefix("cased", "FO"),
            prefix("cased", "fo"),
            prefix("folds", "fo"),
        ],
        &[("all", "[FOX fox]"), ("folds", "fox")],
    );
    // A pattern is not the word spelled like it.
    let parts = [folds("fox"), prefix("folds", "fox"), folds("fox")];
    check(&items, &parts, &[("all", "[fox fox]")]);
    // The parts of a nested part are compared in order.
    let both = |a, b| Filter::and([a, b]);
    check(
        &items,
        &[
            both(cased("Fox"), cased("run")),
            both(folds("fox"), folds("run")),
            both(folds("run"), folds("fox")),
        ],
        &[
            ("all", "[[fox run] [run fox]]"),
            ("cased", "[[Fox run] [run fox]]"),
        ],
    );
    let either = |a, b| Filter::or([a, b]);
    check(
        &items,
        &[
            either(cased("FOX"), cased("run")),
            either(cased("fox"), cased("run")),
            either(folds("fox"), folds("run")),
        ],
        &[
            ("all", "[[FOX run] [fox run]]"),
            ("folds", "[run [fox run]]"),
        ],
    );
}

/// Far more parts than a query usually has: each word counts once, at the place of the first part
/// that asks for it, whichever fields and spellings follow.
#[test]
fn a_word_with_an_accent_counts_once() {
    let items = documents("café CAFÉ");
    // `folds` writes `cafe`, the other two keep the accent.
    check(
        &items,
        &[cased("café"), folds("café"), turkish("café")],
        &[
            ("all", "cafe"),
            ("cased", "café"),
            ("folds", "cafe"),
            ("turkish", "café"),
        ],
    );
    check(
        &items,
        &[
            prefix("cased", "caf"),
            prefix("folds", "caf"),
            prefix("turkish", "caf"),
        ],
        &[
            ("all", "cafe"),
            ("cased", "café"),
            ("folds", "cafe"),
            ("turkish", "café"),
        ],
    );
    check(
        &items,
        &[prefix("cased", "café"), prefix("folds", "café")],
        &[("all", "cafe"), ("cased", "café")],
    );
    // Neither of these fields drops the accent: two words.
    check(
        &documents("café cafe"),
        &[cased("café"), turkish("cafe")],
        &[("all", "[café cafe]")],
    );
}

#[test]
fn many_words_keep_the_order_of_their_first_parts() {
    let words: Vec<String> = (0..300).map(|n| format!("Word{n}x")).collect();
    let items = documents(&words.join(" "));
    let lower = |word: &String| word.to_lowercase();
    // `cased` has them backwards, the other fields forwards, and `folds` twice.
    let mut parts: Vec<Filter> = words.iter().rev().map(|word| cased(word)).collect();
    parts.extend(words.iter().map(|word| folds(&lower(word))));
    parts.extend(words.iter().map(|word| turkish(&lower(word))));
    parts.extend(words.iter().map(|word| folds(&lower(word))));
    let folded: Vec<String> = words.iter().rev().map(lower).collect();
    let kept: Vec<String> = words.iter().rev().cloned().collect();
    check(
        &items,
        &parts,
        &[
            ("all", &format!("[{}]", folded.join(" "))),
            ("cased", &format!("[{}]", kept.join(" "))),
            ("folds", &format!("[{}]", folded.join(" "))),
        ],
    );
}
