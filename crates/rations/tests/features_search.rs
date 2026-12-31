//! Proofs for sections 4 and 5 of `docs/FEATURES.md` (T204): the query syntax and the
//! search options, over [`rations::engine::Rations`].

mod common;

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use common::{engine, failure, found, keys, put, shop};
use proptest::prelude::*;
use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations::db::Config;
use rations::engine::{
    AggregateOptions, FieldFilter, Highlight, IndexDefinition, IndexField, Rations, Reduce,
    SearchOptions, StorageOption, Summarize, TextQuery,
};
use rations::expiry::ManualClock;
use rations::index::Kind;
use rations::query::Order;
use rations::search::{PageToken, SearchResult};
use rations::Error;

// ---- 4. Query syntax ----

#[test]
fn star_matches_every_document() {
    assert_eq!(found(&shop(), "*").len(), 6);
}

#[test]
fn a_tag_query_matches_any_of_its_values() {
    let engine = shop();
    assert_eq!(found(&engine, "@cat:{hats}"), ["item:3", "item:4"]);
    assert_eq!(found(&engine, "@cat:{hats | pants}").len(), 4);
    assert_eq!(
        found(&engine, "@cat:{HATS}"),
        ["item:3", "item:4"],
        "tags fold case"
    );
}

#[test]
fn tag_prefix_suffix_infix_and_wildcard_patterns() {
    let engine = shop();
    assert_eq!(found(&engine, "@cat:{sho*}"), ["item:1", "item:2"]);
    assert_eq!(found(&engine, "@cat:{*ats}"), ["item:3", "item:4"]);
    assert_eq!(found(&engine, "@cat:{*an*}"), ["item:5", "item:6"]);
    let wild = |q: &str| {
        let mut keys = keys(
            &engine
                .search("shop", q, &SearchOptions::new().dialect(2).no_content())
                .unwrap(),
        );
        keys.sort();
        keys
    };
    assert_eq!(wild("@cat:{w'h?ts'}"), ["item:3", "item:4"]);
    assert_eq!(wild("@cat:{w'*oes'}"), ["item:1", "item:2"]);
}

#[test]
fn numeric_ranges_with_exclusive_and_infinite_bounds() {
    let engine = shop();
    assert_eq!(
        found(&engine, "@price:[10 20]"),
        ["item:2", "item:3", "item:4"]
    );
    assert_eq!(found(&engine, "@price:[(10 20]"), ["item:2", "item:4"]);
    assert_eq!(found(&engine, "@price:[10 (20]"), ["item:3", "item:4"]);
    assert_eq!(found(&engine, "@price:[45 +inf]"), ["item:5", "item:6"]);
    assert_eq!(found(&engine, "@price:[-inf 10]"), ["item:3"]);
}

#[test]
fn and_or_not_and_parentheses_combine_terms() {
    let engine = shop();
    assert_eq!(found(&engine, "@cat:{hats} @price:[0 12]"), ["item:3"]);
    assert_eq!(found(&engine, "@cat:{hats} | @cat:{pants}").len(), 4);
    assert_eq!(found(&engine, "-@cat:{hats}").len(), 4);
    assert_eq!(
        found(&engine, "(@cat:{hats} | @cat:{shoes}) -@price:[0 12]").len(),
        3
    );
    // DIALECT 1 reads `a b | c` as `a (b | c)`, DIALECT 2 as `(a b) | c`.
    let dialect = |n: u8| {
        let options = SearchOptions::new()
            .dialect(n)
            .no_content()
            .sort_by("price", Order::Asc);
        keys(
            &engine
                .search("shop", "@cat:{hats} @price:[0 12] | @cat:{pants}", &options)
                .unwrap(),
        )
    };
    assert_eq!(dialect(2), ["item:3", "item:5", "item:6"]);
    assert_eq!(dialect(1), ["item:3"]);
}

#[test]
fn params_fill_a_query_from_dialect_2() {
    let engine = shop();
    let options = SearchOptions::new()
        .params(&[("c", "hats"), ("lo", "12"), ("hi", "20")])
        .dialect(2)
        .no_content();
    let page = engine
        .search("shop", "@cat:{$c} @price:[$lo $hi]", &options)
        .unwrap();
    assert_eq!(keys(&page), ["item:4"]);
    assert!(failure(
        &engine,
        "shop",
        "@cat:{$c}",
        &SearchOptions::new().dialect(2)
    )
    .to_lowercase()
    .contains("param"));
}

#[test]
fn ismissing_and_empty_tags_need_the_index_options() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i").field(IndexField::tag("t").index_empty().index_missing()),
        )
        .unwrap();
    put(&engine, "d:1", &[("t", "")]);
    put(&engine, "d:2", &[("x", "1")]);
    put(&engine, "d:3", &[("t", "a")]);
    let count = |q: &str| {
        engine
            .search("i", q, &SearchOptions::new().dialect(2))
            .unwrap()
            .total
    };
    assert_eq!(count(r#"@t:{""}"#), 1);
    assert_eq!(count("ismissing(@t)"), 1);
    let plain = common::engine();
    plain
        .create_index(&IndexDefinition::new("i").field(IndexField::tag("t")))
        .unwrap();
    assert!(plain
        .search("i", "ismissing(@t)", &SearchOptions::new().dialect(2))
        .is_err());
}

#[test]
fn dialects_3_and_4_answer_like_2() {
    let engine = shop();
    for dialect in [2, 3, 4] {
        let options = SearchOptions::new().dialect(dialect).no_content();
        let page = engine
            .search("shop", "@cat:{hats} -@price:[0 12]", &options)
            .unwrap();
        assert_eq!(keys(&page), ["item:4"], "dialect {dialect}");
    }
    assert!(
        failure(&engine, "shop", "*", &SearchOptions::new().dialect(9))
            .to_lowercase()
            .contains("dialect")
    );
}

#[test]
fn a_tag_query_on_a_text_field_matches_one_word() {
    let engine = shop();
    assert_eq!(found(&engine, "@title:{hat}"), ["item:3", "item:4"]);
}

#[test]
fn bare_words_prefixes_and_field_scopes_read_the_text_fields() {
    let engine = shop();
    assert_eq!(found(&engine, "red"), ["item:1", "item:3", "item:6"]);
    assert_eq!(found(&engine, "red shoes"), ["item:1"]);
    assert_eq!(found(&engine, "red | blue").len(), 5);
    assert_eq!(found(&engine, "red -shoes"), ["item:3", "item:6"]);
    assert_eq!(found(&engine, "jea*"), ["item:5", "item:6"]);
    // Stemming finds "shoes" for "shoe"; `verbatim` turns it off.
    assert_eq!(found(&engine, "shoe"), ["item:1", "item:2"]);
    let verbatim = SearchOptions::new().verbatim().no_content();
    assert_eq!(engine.search("shop", "shoe", &verbatim).unwrap().total, 0);
    assert_eq!(found(&engine, "@title:feather"), ["item:4"]);
    assert_eq!(found(&engine, "@title:(red hat)"), ["item:3"]);
    let two = common::engine();
    two.create_index(
        &IndexDefinition::new("two")
            .field(IndexField::text("a"))
            .field(IndexField::text("b")),
    )
    .unwrap();
    put(&two, "d:1", &[("a", "alpha"), ("b", "beta")]);
    put(&two, "d:2", &[("a", "beta"), ("b", "gamma")]);
    let total = |q: &str| two.search("two", q, &SearchOptions::new()).unwrap().total;
    assert_eq!(total("@a|b:beta"), 2);
    assert_eq!(total("@a:beta"), 1);
}

#[test]
fn an_index_without_a_word_field_refuses_words_by_name() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::tag("t")))
        .unwrap();
    let error = engine
        .search("i", "hello", &SearchOptions::new())
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("full-text search is not supported by Rations"),
        "{error}"
    );
}

#[test]
fn phrases_need_the_words_next_to_each_other_in_one_field() {
    let engine = shop();
    assert_eq!(found(&engine, r#""red running""#), ["item:1"]);
    assert_eq!(found(&engine, r#""running red""#), Vec::<String>::new());
    assert_eq!(found(&engine, r#"@title:"green hat""#), ["item:4"]);
    engine
        .create_index(
            &IndexDefinition::new("fast")
                .storage_option(StorageOption::NoOffsets)
                .field(IndexField::text("t")),
        )
        .unwrap();
    assert!(engine
        .search("fast", r#""red hat""#, &SearchOptions::new())
        .is_err());
}

#[test]
fn fuzzy_suffix_and_infix_terms_read_the_words() {
    let engine = shop();
    assert_eq!(found(&engine, "%shoos%"), ["item:1", "item:2"]);
    assert_eq!(found(&engine, "*ning"), ["item:1", "item:2"]);
    assert_eq!(found(&engine, "*eath*"), ["item:4"]);
    assert!(failure(&engine, "shop", "*a", &SearchOptions::new())
        .to_lowercase()
        .contains("character"));
}

/// An engine with the index `i` over one text field `t` with `analyzer`, custom if it comes with
/// a definition, and the documents `d:1`, `d:2`, ... holding `values`.
fn analyzed(analyzer: &str, custom: Option<AnalyzerDef>, values: &[&str]) -> Rations {
    let mut index = IndexDefinition::new("i").field(IndexField::text("t").analyzer(analyzer));
    if let Some(definition) = custom {
        index = index.analyzer(analyzer, definition);
    }
    let engine = engine();
    engine.create_index(&index).unwrap();
    for (n, value) in values.iter().enumerate() {
        put(&engine, &format!("d:{}", n + 1), &[("t", value)]);
    }
    engine
}

/// [`analyzed`] with an analyzer whose dictionary is a file.
#[cfg(any(feature = "japanese", feature = "korean"))]
fn analyzed_with_files(analyzer: &str, values: &[&str]) -> Rations {
    let engine = common::engine_with_dictionaries();
    let field = IndexField::text("t").analyzer(analyzer);
    engine
        .create_index(&IndexDefinition::new("i").field(field))
        .unwrap();
    for (n, value) in values.iter().enumerate() {
        put(&engine, &format!("d:{}", n + 1), &[("t", value)]);
    }
    engine
}

/// The numbers of the documents of [`analyzed`] that `query` finds.
fn numbers(engine: &Rations, query: &str) -> Vec<usize> {
    let page = engine
        .search("i", query, &SearchOptions::new().no_content().limit(0, 100))
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut found: Vec<usize> = keys(&page)
        .iter()
        .map(|key| key.trim_start_matches("d:").parse().unwrap())
        .collect();
    found.sort_unstable();
    found
}

#[test]
fn edge_ngram_finds_prefixes_and_ngram_finds_the_middle() {
    let custom = |tokenizer| {
        let filters = vec![Filter::Lowercase];
        Some(AnalyzerDef { tokenizer, filters })
    };
    let values = ["Search engines", "research", "a sea of words"];
    let edge = analyzed(
        "edge",
        custom(Tokenizer::EdgeNgram { min: 2, max: 10 }),
        &values,
    );
    assert_eq!(numbers(&edge, "sea"), [1, 3]);
    assert_eq!(numbers(&edge, "SEARCH"), [1]);
    assert_eq!(
        numbers(&edge, "arch"),
        [0usize; 0],
        "only from the start of a word"
    );
    assert_eq!(
        numbers(&edge, "s"),
        [0usize; 0],
        "shorter than the smallest gram"
    );
    assert_eq!(numbers(&edge, "sea eng"), [1]);

    let grams = analyzed(
        "grams",
        custom(Tokenizer::Ngram { min: 3, max: 3 }),
        &values,
    );
    assert_eq!(numbers(&grams, "arc"), [1, 2]);
    assert_eq!(
        numbers(&grams, "ar"),
        [0usize; 0],
        "shorter than the smallest gram"
    );
    // Longer than the largest gram: every gram of the word must be there.
    assert_eq!(numbers(&grams, "sear"), [1, 2]);
    assert_eq!(numbers(&grams, "seat"), [0usize; 0]);
    assert_eq!(numbers(&grams, "arc -engines"), [2]);
}

#[test]
fn a_keyword_field_matches_the_whole_value() {
    let values = ["New York", "new york", "York", "AB-12"];
    let exact = analyzed("keyword", None, &values);
    assert_eq!(numbers(&exact, "York"), [3]);
    assert_eq!(numbers(&exact, "york"), [0usize; 0], "the case counts");
    assert_eq!(numbers(&exact, r"New\ York"), [1]);
    assert_eq!(numbers(&exact, "@t:{New York}"), [1]);
    assert_eq!(
        numbers(&exact, "New York"),
        [0usize; 0],
        "two words, two values"
    );
    assert_eq!(numbers(&exact, "AB*"), [4]);
    let any_case = analyzed(
        "exact",
        Some(AnalyzerDef {
            tokenizer: Tokenizer::Keyword,
            filters: vec![Filter::Lowercase],
        }),
        &values,
    );
    assert_eq!(numbers(&any_case, r"NEW\ york"), [1, 2]);
    assert_eq!(numbers(&any_case, "yorK"), [3]);
    // A phrase needs words in order, which one term for the value is not.
    let error = failure(&any_case, "i", r#""new york""#, &SearchOptions::new());
    for part in ["phrase", "`t`", "`exact`"] {
        assert!(error.contains(part), "{part} is not in: {error}");
    }
}

#[test]
fn standard_does_not_stem_and_english_does() {
    let values = ["he runs", "running late"];
    let standard = analyzed("standard", None, &values);
    assert_eq!(numbers(&standard, "running"), [2]);
    assert_eq!(numbers(&standard, "RUNS"), [1]);
    let english = analyzed("english", None, &values);
    assert_eq!(numbers(&english, "running"), [1, 2]);
    let verbatim = SearchOptions::new().verbatim();
    assert_eq!(
        keys(&english.search("i", "running", &verbatim).unwrap()),
        ["d:2"]
    );
}

#[test]
fn spanish_finds_the_plural() {
    let values = ["Zapatos rojos", "«zapato» azul", "camisa", "tres meses"];
    let spanish = analyzed("spanish", None, &values);
    assert_eq!(numbers(&spanish, "zapato"), [1, 2]);
    assert_eq!(numbers(&spanish, "ZAPATOS"), [1, 2]);
    assert_eq!(numbers(&spanish, "mes"), [4], "a word of 3 letters");
    assert_eq!(numbers(&spanish, "¿zapatos rojos"), [1], "a mark");
    assert_eq!(numbers(&spanish, "¿ zapatos el rojos"), [1], "a mark alone");
    assert_eq!(numbers(&spanish, r#""¿zapatos el rojos""#), [1], "a phrase");
    assert_eq!(numbers(&spanish, "zap*"), [1, 2]);
    assert_eq!(numbers(&spanish, "%zapatas%"), [1]);
    let error = failure(&spanish, "i", "%para%", &SearchOptions::new());
    assert!(error.contains("stopword"), "{error}");
    let verbatim = SearchOptions::new().verbatim();
    assert_eq!(
        keys(&spanish.search("i", "zapato", &verbatim).unwrap()),
        ["d:2"]
    );
}

#[test]
fn each_stemmed_language_finds_an_inflected_form() {
    for (analyzer, stored, base) in [
        ("english", "running shoes", "shoe"),
        ("spanish", "zapatos rojos", "zapato"),
        ("german", "Schöne Häuser", "haus"),
        ("french", "les chaussures rouges", "chaussure"),
        ("italian", "scarpe rosse", "scarpa"),
        ("portuguese", "sapatos vermelhos", "sapato"),
        ("russian", "красные книги", "книга"),
        ("turkish", "yeni evlerde", "evler"),
        ("arabic", "المعلمون", "معلم"),
        ("danish", "røde biler", "bil"),
        ("dutch", "nieuwe boeken", "boek"),
        ("finnish", "uudessa talossa", "talo"),
        ("hungarian", "piros könyvek", "könyv"),
        ("norwegian", "røde biler", "bil"),
        ("romanian", "orașele mari", "oraș"),
        ("swedish", "röda bilarna", "bil"),
        ("tamil", "மரங்கள்", "மரங்களை"),
    ] {
        let engine = analyzed(analyzer, None, &[stored, "x1"]);
        assert_eq!(numbers(&engine, base), [1], "{analyzer}");
        // Only the stem finds it: the word itself is not there.
        let verbatim = SearchOptions::new().verbatim();
        let page = engine.search("i", base, &verbatim).unwrap();
        assert_eq!(page.total, 0, "{analyzer}");
    }
}

/// A word of two letters is found by its longer forms, and finds them.
#[test]
fn a_word_of_two_letters_has_a_stem() {
    for (analyzer, stored, base) in [
        ("turkish", "yeni evler", "ev"),
        ("hungarian", "szép nők", "nő"),
        ("french", "deux ans", "an"),
        ("russian", "два ежа", "еж"),
    ] {
        let engine = analyzed(analyzer, None, &[stored, base]);
        assert_eq!(numbers(&engine, base), [1, 2], "{analyzer}");
        let longer = stored.split(' ').next_back().unwrap();
        assert_eq!(numbers(&engine, longer), [1, 2], "{analyzer}");
    }
}

/// The typographic marks of the languages are no part of a word, in any kind of query, and a
/// highlight and a summary leave them out.
#[test]
fn typographic_marks_separate_words() {
    let values = [
        "„Häuser“ – ‚Gärten‘… Preis\u{a0}heute",
        "Haus—Garten",
        "Fenster",
    ];
    let german = analyzed("german", None, &values);
    for (query, expected) in [
        ("haus", &[1, 2][..]),
        ("“haus”", &[1, 2]),
        ("„häuser“*", &[1]),
        ("„häus*", &[1]),
        ("*user“", &[1]),
        ("*user“*", &[1]),
        ("%„häusar“%", &[1]),
        ("%%haus—garten%%", &[]),
        ("haus—garten", &[1, 2]),
        ("preis\u{202f}heute", &[1]),
        (r#""„häuser“ gärten""#, &[1]),
        // A phrase has its words as they are written.
        (r#""haus—garten""#, &[2]),
        (r#""gärten häuser""#, &[]),
    ] {
        assert_eq!(numbers(&german, query), expected, "{query}");
    }
    let shown = |options: SearchOptions| {
        let page = german.search("i", "häuser heute", &options).unwrap();
        String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap()
    };
    let marked = "„<b>Häuser</b>“ – ‚Gärten‘… Preis\u{a0}<b>heute</b>";
    assert_eq!(shown(SearchOptions::new().highlight()), marked);
    let summary = SearchOptions::new().highlight().summarize_with(Summarize {
        len: Some(2),
        ..Summarize::default()
    });
    let short = shown(summary);
    assert!(short.contains("<b>Häuser</b>“ – ‚"), "{short}");
    assert!(short.contains("\u{a0}<b>heute</b>"), "{short}");

    let arabic = analyzed("arabic", None, &["كتاب، قلم؛ بيت؟"]);
    for query in ["كتاب", "قلم", "بيت", "بيت؟"] {
        assert_eq!(numbers(&arabic, query), [1], "{query}");
    }
    for analyzer in ["english", "standard"] {
        let engine = analyzed(analyzer, None, &["“shoes”", "red—shoes…", "it’s shoes?"]);
        let options = SearchOptions::new().highlight();
        let page = engine.search("i", "shoes", &options).unwrap();
        let shown = page.documents.iter().map(|d| d.fields[0].1.clone());
        let shown: Vec<String> = shown.map(|v| String::from_utf8(v).unwrap()).collect();
        for marked in ["“<b>shoes</b>”", "red—<b>shoes</b>…", "it’s <b>shoes</b>?"] {
            assert!(shown.iter().any(|v| v == marked), "{analyzer}: {shown:?}");
        }
        let long = "one two three four five six “shoes”—red seven eight nine ten";
        let engine = analyzed(analyzer, None, &[long]);
        let summary = SearchOptions::new().highlight().summarize_with(Summarize {
            len: Some(4),
            ..Summarize::default()
        });
        let page = engine.search("i", "shoes", &summary).unwrap();
        let short = String::from_utf8_lossy(&page.documents[0].fields[0].1).into_owned();
        assert!(short.contains("six “<b>shoes</b>”—red"), "{short}");
    }

    // An ending goes up to the next mark, also in a text.
    let turkish = analyzed("turkish", None, &["Ankara'da—kale", "Ankara"]);
    for words in ["Ankara'da—kale", "Ankara’da\u{a0}kale"] {
        let options = SearchOptions::new().text(text(words, &[]));
        assert_eq!(keys(&turkish.search("i", "", &options).unwrap()), ["d:1"]);
    }
}

/// Also in a field that names no analyzer, whose words the schema cuts.
#[test]
fn english_and_standard_cut_at_the_marks() {
    let values = [
        "shoes?",
        "“shoes”",
        "red—shoes",
        "shoes",
        "it’s a hat",
        "shoes red",
    ];
    let named = |analyzer| analyzed(analyzer, None, &values);
    let unnamed = engine();
    let index = IndexDefinition::new("i").field(IndexField::text("t"));
    unnamed.create_index(&index).unwrap();
    for (n, value) in values.iter().enumerate() {
        put(&unnamed, &format!("d:{}", n + 1), &[("t", value)]);
    }
    let shoes = &[1, 2, 3, 4, 6][..];
    for (name, engine) in [
        ("english", named("english")),
        ("standard", named("standard")),
        ("none", unnamed),
    ] {
        for (query, expected) in [
            ("shoes", shoes),
            ("shoes?", shoes),
            (r"shoes\?", shoes),
            ("“SHOES”", shoes),
            ("@t:“shoes”", shoes),
            ("@t:{“shoes”}", shoes),
            // Each part is a word of its own, and a stopword among them is left out.
            ("red—shoes", &[3, 6]),
            ("the—shoes", shoes),
            ("@t:{red—shoes}", &[3, 6]),
            ("it’s", &[5]),
            ("— shoes", shoes),
            ("“the” shoes", shoes),
            // A phrase has its words side by side.
            (r#""red—shoes""#, &[3]),
            (r#""“shoes” red""#, &[6]),
            // The marks at the ends of a pattern are no part of it, and no word has one inside.
            ("“sho*", shoes),
            ("*oes”", shoes),
            ("*hoe”*", shoes),
            ("%“shoas”%", shoes),
            ("red—sh*", &[]),
            ("—*", &[]),
        ] {
            assert_eq!(numbers(&engine, query), expected, "{name}: {query}");
        }
        let found = |words: &str| {
            let options = SearchOptions::new().text(text(words, &[]));
            keys(&engine.search("i", "", &options).unwrap()).len()
        };
        for (words, count) in [("shoes?", 5), ("“shoes” — red", 2), ("it’s", 1), ("—", 0)]
        {
            assert_eq!(found(words), count, "{name}: {words}");
        }
        // The words that the marks cut stand next to each other.
        let near = |query: &str| {
            let options = SearchOptions::new().slop(0).in_order();
            keys(&engine.search("i", query, &options).unwrap())
        };
        assert_eq!(near("red “shoes”"), ["d:3"], "{name}");
        assert_eq!(near("“shoes” red"), ["d:6"], "{name}");
        let highlight = SearchOptions::new().highlight();
        let page = engine.search("i", "shoes", &highlight).unwrap();
        let quoted = page.documents.iter().find(|d| d.key == "d:2").unwrap();
        let shown = String::from_utf8_lossy(&quoted.fields[0].1);
        assert_eq!(shown, "“<b>shoes</b>”", "{name}");
        // An escaped separator stays in its word.
        put(&engine, "d:7", &[("t", r"flip\-flop?")]);
        assert_eq!(numbers(&engine, r"flip\-flop"), [7], "{name}");
        assert_eq!(numbers(&engine, "flop"), [0usize; 0], "{name}");
    }
}

/// A tag and a `keyword` field keep the marks: only words are cut.
#[test]
fn a_tag_and_a_keyword_keep_the_marks() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::tag("tag"))
        .field(IndexField::text("whole").analyzer("keyword"));
    engine.create_index(&index).unwrap();
    for (key, value) in [("d:1", "shoes?"), ("d:2", "shoes"), ("d:3", "“shoes”")] {
        put(&engine, key, &[("tag", value), ("whole", value)]);
    }
    for (query, expected) in [
        ("@tag:{shoes}", &[2][..]),
        (r"@tag:{shoes\?}", &[1]),
        ("@tag:{“shoes”}", &[3]),
        ("@tag:{“sho*}", &[3]),
        ("@whole:shoes", &[2]),
        (r"@whole:shoes\?", &[1]),
        ("@whole:“sho*", &[3]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
    }
    // In a wildcard `?` is one byte.
    let options = SearchOptions::new().dialect(2);
    let page = engine.search("i", "@tag:{w'sho?s?'}", &options).unwrap();
    assert_eq!(keys(&page), ["d:1"]);
}

#[test]
fn turkish_finds_the_plural() {
    let values = [
        "Kitaplar",
        "ISPARTA'nın GÜLÜ",
        "isparta",
        "Ankara’nın kalesi",
        "İZMİR",
    ];
    let turkish = analyzed("turkish", None, &values);
    assert_eq!(numbers(&turkish, "kitap"), [1]);
    assert_eq!(numbers(&turkish, "KİTAP"), [1]);
    // Every kind of term has the lower case of the language.
    for query in [
        "ISPARTA",
        "ISP*",
        "*ISPARTA*",
        "%ISPARTO%",
        r#""ISPARTA gülü""#,
    ] {
        assert_eq!(numbers(&turkish, query), [2], "{query}");
    }
    assert_eq!(numbers(&turkish, "isparta"), [3]);
    assert_eq!(numbers(&turkish, "İZM*"), [5]);
    // An apostrophe ends the word in a query too, whatever stands behind it.
    for query in [
        "ankara",
        "ANKARA’YA",
        r"Ankara\'ya",
        "Ankara’nın kalesi",
        r#""Ankara'nın kalesi""#,
    ] {
        assert_eq!(numbers(&turkish, query), [4], "{query}");
    }
    // Not escaped and outside quotes, the plain one is no character of a query word.
    for engine in [
        &turkish,
        &analyzed("french", None, &["l'homme"]),
        &analyzed("english", None, &[]),
    ] {
        let error = failure(engine, "i", "Ankara'ya", &SearchOptions::new());
        assert!(error.contains("not supported"), "{error}");
    }
    let by_text = |words: &str| {
        let options = SearchOptions::new().text(text(words, &[]));
        keys(&turkish.search("i", "", &options).unwrap())
    };
    assert_eq!(by_text("ANKARA'NIN kalesi"), ["d:4"]);
    assert_eq!(by_text("Ankara’daki"), ["d:4"]);

    let shown = |query: &str| {
        let options = SearchOptions::new().highlight();
        let page = turkish.search("i", query, &options).unwrap();
        String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap()
    };
    assert_eq!(shown("Isparta"), "<b>ISPARTA</b>'nın GÜLÜ");
    assert_eq!(shown("ISP*"), "<b>ISPARTA</b>'nın GÜLÜ");
    assert_eq!(shown("ankara’dan"), "<b>Ankara</b>’nın kalesi");
}

/// A `sortable` text sorts and groups by its lower case, which is the one of its language.
#[test]
fn turkish_sorts_and_groups_in_its_lower_case() {
    let engine = engine();
    let text = |name| IndexField::text(name).sortable();
    let index = IndexDefinition::new("i")
        .field(text("tr").analyzer("turkish"))
        .field(text("en"));
    engine.create_index(&index).unwrap();
    for (key, city) in [
        ("1", "ISPARTA"),
        ("2", "ısparta"),
        ("3", "İZMİR"),
        ("4", "izmir"),
    ] {
        put(&engine, key, &[("tr", city), ("en", city)]);
    }
    let sorted = |field: &str| {
        let options = SearchOptions::new().sort_by(field, Order::Asc);
        keys(&engine.search("i", "*", &options).unwrap())
    };
    assert_eq!(sorted("tr"), ["3", "4", "1", "2"], "`i` is before `ı`");
    assert_eq!(sorted("en"), ["1", "4", "3", "2"]);
    let groups =
        |options: AggregateOptions| engine.aggregate("i", "*", &options).unwrap().rows.len();
    let count = || [Reduce::count()];
    assert_eq!(
        groups(AggregateOptions::new().group_by(&["@tr"], &count())),
        2
    );
    assert_eq!(
        groups(AggregateOptions::new().group_by(&["@en"], &count())),
        4
    );
    // The same after a step that reads the documents.
    let loaded = || AggregateOptions::new().apply("@tr", "x");
    assert_eq!(groups(loaded().group_by(&["@x"], &count())), 2);
}

/// `ISPARTA` is `isparta` in one language and `ısparta` in the other, but one word of the query: a
/// record that has it in both versions scores as one with a word that both write the same.
#[test]
fn one_word_in_two_lower_cases_counts_once() {
    one_word_in_turkish_and_counts_once("english");
    #[cfg(feature = "chinese")]
    one_word_in_turkish_and_counts_once("chinese");
}

fn one_word_in_turkish_and_counts_once(other: &str) {
    let engine = engine();
    let versions = [("en", other), ("tr", "turkish")];
    let field = IndexField::text("city").languages(&versions);
    engine
        .create_index(&IndexDefinition::new("i").field(field))
        .unwrap();
    for (key, city) in [("1", "ISPARTA"), ("2", "ANKARA")] {
        put(&engine, key, &[("city.en", city), ("city.tr", city)]);
    }
    let score = |query: &str| {
        let page = engine
            .search("i", query, &SearchOptions::new().with_scores())
            .unwrap();
        assert_eq!(page.documents.len(), 1, "{query}");
        page.documents[0].score.unwrap()
    };
    // One form counts, found in one of the two texts.
    assert!(score("ANKARA") >= score("ISPARTA"));
    assert_eq!(score("ISPARTA"), score("@city.tr:ISPARTA"));
    for pattern in ["ISP*", "*SPART*", "%ISPARTO%"] {
        let alone = score(&format!("@city.tr:{pattern}"));
        assert_eq!(score(pattern), alone, "{pattern}");
    }
}

/// Only words of different fields are joined: two words of one text count as two.
#[test]
fn two_words_of_one_turkish_text_count_as_two() {
    let engine = engine();
    let versions = [("en", "english"), ("tr", "turkish")];
    let field = IndexField::text("city").languages(&versions);
    engine
        .create_index(&IndexDefinition::new("i").field(field))
        .unwrap();
    let text = "isparta ISPARTA";
    put(&engine, "1", &[("city.en", text), ("city.tr", text)]);
    let score = |query: &str| {
        let options = SearchOptions::new().with_scores();
        let page = engine.search("i", query, &options).unwrap();
        page.documents[0].score.unwrap()
    };
    // The first finds both words of the Turkish text, the second only `ısparta`.
    assert!(score("*SPART*") > score("ISPART*"));
}

/// The marks at the ends of a prefix, suffix, infix or fuzzy term are no part of it.
#[test]
fn a_spanish_pattern_leaves_out_the_marks_at_its_ends() {
    let values = ["Zapatos rojos", "«zapato» azul", "camisa", "tres meses"];
    let spanish = analyzed("spanish", None, &values);
    for (query, expected) in [
        ("¿zap*", &[1, 2][..]),
        ("*patos»*", &[1]),
        ("*patos»", &[1]),
        ("%¿zapatas%", &[1]),
        ("%¿zapato%", &[1, 2]),
        // A mark inside ends a word, so no word has it.
        ("zap¿at*", &[]),
        ("*pa¿to*", &[]),
        ("%zapa¿to%", &[]),
        // Marks only.
        ("¿*", &[]),
        ("¿¡*", &[]),
        ("*»", &[]),
        ("*«»*", &[]),
        ("%¿%", &[]),
        ("%%%«»%%%", &[]),
        ("rojos ¿¡*", &[]),
        ("rojos | ¿¡*", &[1]),
    ] {
        assert_eq!(numbers(&spanish, query), expected, "{query}");
    }
    let refused = |engine: &Rations, query: &str, part: &str| {
        let error = failure(engine, "i", query, &SearchOptions::new());
        assert!(error.contains(part), "{query}: {error}");
    };
    refused(&spanish, "%¿para%", "stopword");
    // Two characters are needed without the marks too.
    refused(&spanish, "¿z*", "two characters");
    refused(&spanish, "*s»", "two characters");

    for analyzer in ["english", "standard"] {
        let engine = analyzed(analyzer, None, &["¿zapatos", "zapatos", "¿"]);
        assert_eq!(numbers(&engine, "¿zap*"), [1, 2], "{analyzer}");
        assert_eq!(numbers(&engine, "zap*"), [1, 2], "{analyzer}");
        assert_eq!(numbers(&engine, "%¿%"), [0usize; 0], "{analyzer}");
        assert_eq!(numbers(&engine, "¿*"), [0usize; 0], "{analyzer}");
        refused(&engine, "¿z*", "two characters");
        refused(&engine, "%¿the%", "stopword");
    }
}

/// Each field reads a pattern as its own analyzer does: `keyword` keeps the marks.
#[test]
fn a_pattern_over_two_languages_is_cut_for_each() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("en").analyzer("english"))
        .field(IndexField::text("es").analyzer("spanish"))
        .field(IndexField::text("whole").analyzer("keyword"));
    engine.create_index(&index).unwrap();
    put(&engine, "d:1", &[("en", "¿zapatos")]);
    put(&engine, "d:2", &[("en", "zapatos")]);
    put(&engine, "d:3", &[("es", "zapatos")]);
    put(&engine, "d:4", &[("whole", "¿zapatos")]);
    put(&engine, "d:5", &[("whole", "zapatos")]);
    assert_eq!(numbers(&engine, "¿zap*"), [1, 2, 3, 4]);
    assert_eq!(numbers(&engine, "zap*"), [1, 2, 3, 5]);
}

#[test]
fn a_highlight_and_a_summary_leave_the_marks_of_spanish_outside() {
    let spanish = analyzed("spanish", None, &["«Zapatos» rojos"]);
    let shown = |query: &str, options: SearchOptions| {
        let page = spanish.search("i", query, &options).unwrap();
        String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap()
    };
    let marked = "«<b>Zapatos</b>» rojos";
    for query in ["zapato", "¿zapatos?", "«zap*", "%¿zapatas%"] {
        assert_eq!(shown(query, SearchOptions::new().highlight()), marked);
    }

    let long = "uno dos tres cuatro cinco seis «Zapatos» rojos siete ocho nueve diez";
    let spanish = analyzed("spanish", None, &[long]);
    let summary = SearchOptions::new().highlight().summarize_with(Summarize {
        len: Some(4),
        ..Summarize::default()
    });
    let page = spanish.search("i", "zapato", &summary).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&page.documents[0].fields[0].1),
        "seis «<b>Zapatos</b>» rojos... "
    );
}

/// The value of the first document that `query` finds in an index of [`analyzed`], as `options` ask.
#[cfg(any(feature = "chinese", feature = "japanese", feature = "korean"))]
fn first_value(engine: &Rations, query: &str, options: SearchOptions) -> String {
    let page = engine.search("i", query, &options).unwrap();
    assert!(!page.documents.is_empty(), "{query}");
    String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap()
}

#[cfg(feature = "chinese")]
#[test]
fn chinese_finds_a_word_inside_a_sentence() {
    let values = [
        "我来到北京清华大学",
        "小明买了红色的连衣裙。",
        "苹果iPhone手机，新款！",
        "北京的图书馆",
    ];
    let engine = analyzed("chinese", None, &values);
    for (query, expected) in [
        ("北京", vec![1, 4]),
        ("清华大学", vec![1]),
        // A short word inside a long one.
        ("大学", vec![1]),
        ("裙", vec![]),
        ("连衣裙", vec![2]),
        ("IPHONE", vec![3]),
        // Two words without a space: both must be there, in any order.
        ("图书馆北京", vec![4]),
        ("手机苹果", vec![3]),
        // Particles and marks are left out of a query, alone and in a word.
        ("北京 的", vec![1, 4]),
        ("红色的连衣裙吗？", vec![2]),
        ("新款！", vec![3]),
        ("北京 -图书馆", vec![1]),
        ("@t:{北京}", vec![1, 4]),
        // Patterns and fuzzy terms run over the stored words, a character being one edit.
        ("清华*", vec![1]),
        ("*大学", vec![1]),
        ("*衣裙*", vec![2]),
        ("连衣*", vec![2]),
        ("“连衣*", vec![2]),
        ("*书馆", vec![4]),
        ("%连衣服%", vec![2]),
        ("%清华中学%", vec![1]),
        ("北，京*", vec![]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
    }
    let error = failure(&engine, "i", "%的%", &SearchOptions::new());
    assert!(error.contains("stopword"), "{error}");
    // As in any language, a pattern needs two characters.
    let error = failure(&engine, "i", "清*", &SearchOptions::new());
    assert!(error.contains("two characters"), "{error}");
    // A text without a query string, with the analyzer of the field and with its own.
    let text = |words: &str| {
        SearchOptions::new().text(TextQuery {
            words: words.to_owned(),
            ..TextQuery::default()
        })
    };
    let found = engine.search("i", "", &text("北京的图书馆")).unwrap();
    assert_eq!(keys(&found), ["d:4"]);
}

#[cfg(feature = "japanese")]
#[test]
fn japanese_finds_a_word_inside_a_sentence() {
    let values = [
        "東京都に住んでいます。",
        "昨日は京都で寿司を食べました",
        "関西国際空港でiPhone 15とＴシャツを買った！？",
        "しかし、東京の空港は広い",
    ];
    let engine = analyzed_with_files("japanese", &values);
    for (query, expected) in [
        ("東京", vec![1, 4]),
        // The dictionary cuts Tokyo-to into its two words, and finds no Kyoto in it.
        ("東京都", vec![1]),
        // A long word is cut by itself into the shorter ones in it.
        ("関西", vec![3]),
        ("京都", vec![2]),
        ("空港", vec![3, 4]),
        ("国際空港", vec![3]),
        ("寿司", vec![2]),
        ("IPHONE", vec![3]),
        // In any case, but full-width letters are not the others.
        ("ｔシャツ", vec![3]),
        ("Ｔシャツ", vec![3]),
        ("Tシャツ", vec![]),
        // Two words without a space: both must be there, in any order.
        ("空港東京", vec![4]),
        // Particles, auxiliary verbs, conjunctions and marks are left out of a query.
        ("東京 は", vec![1, 4]),
        ("東京ですか？", vec![1, 4]),
        ("しかし 寿司", vec![2]),
        ("東京 -空港", vec![1]),
        ("@t:{東京}", vec![1, 4]),
        // Patterns and fuzzy terms run over the stored words.
        ("シャツ*", vec![]),
        ("*シャツ", vec![3]),
        ("“国際*", vec![3]),
        ("%寿命%", vec![2]),
        ("東，京*", vec![]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
    }
    let error = failure(&engine, "i", "%です%", &SearchOptions::new());
    assert!(error.contains("stopword"), "{error}");
    // A phrase counts no word that is left out.
    assert_eq!(numbers(&engine, r#""東京 空港""#), [4]);
    assert_eq!(numbers(&engine, r#""空港 東京""#), [0usize; 0]);
    // A text without a query string, with the analyzer of the field and with one of its own.
    for analyzer in [None, Some(AnalyzerRef::Builtin("japanese".to_owned()))] {
        let options = SearchOptions::new().text(TextQuery {
            words: "寿司を食べる".to_owned(),
            analyzer,
            ..TextQuery::default()
        });
        assert_eq!(keys(&engine.search("i", "", &options).unwrap()), ["d:2"]);
    }
}

#[cfg(feature = "japanese")]
#[test]
fn japanese_finds_the_base_form() {
    let values = [
        "寿司を食べました",
        "本を読んだ",
        "速く走って美しくない花を見た",
        "食べなかった",
    ];
    let engine = analyzed_with_files("japanese", &values);
    for (query, expected) in [
        ("食べる", vec![1, 4]),
        ("食べた", vec![1, 4]),
        ("食べ", vec![1, 4]),
        ("読む", vec![2]),
        ("走る", vec![3]),
        ("美しい", vec![3]),
        ("速い", vec![3]),
        // A stored word is in its base form, and a pattern is compared with that.
        ("食べ*", vec![1, 4]),
        ("食べま*", vec![]),
        ("読ん*", vec![]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
    }
}

#[cfg(feature = "japanese")]
#[test]
fn japanese_highlights_the_word() {
    let text = "昨日は京都の寿司を食べました。とても、うまい！";
    let engine = analyzed_with_files("japanese", &[text]);
    for (query, expected) in [
        (
            "京都",
            "昨日は<b>京都</b>の寿司を食べました。とても、うまい！",
        ),
        // The word as the text has it, without the auxiliary verbs after it.
        (
            "食べる",
            "昨日は京都の寿司を<b>食べ</b>ました。とても、うまい！",
        ),
        (
            r#""京都の寿司""#,
            "昨日は<b>京都</b>の<b>寿司</b>を食べました。とても、うまい！",
        ),
    ] {
        let options = SearchOptions::new().highlight();
        assert_eq!(first_value(&engine, query, options), expected, "{query}");
    }
    let summary = Summarize {
        len: Some(6),
        frags: Some(1),
        ..Summarize::default()
    };
    let options = SearchOptions::new().highlight().summarize_with(summary);
    assert_eq!(
        first_value(&engine, "寿司", options),
        "昨日は京都の<b>寿司</b>を食べ... "
    );
}

#[cfg(feature = "korean")]
#[test]
fn korean_finds_a_noun_with_its_particle() {
    let values = [
        "학교에서 친구를 만났습니다.",
        "나는 도서관에서 책을 읽었다",
        "삼성전자가 iPhone 15를 출시했다!",
        "친구는 예쁜 꽃을 좋아한다",
    ];
    let engine = analyzed_with_files("korean", &values);
    for (query, expected) in [
        ("학교", vec![1]),
        ("학교는", vec![1]),
        ("친구", vec![1, 4]),
        ("도서관", vec![2]),
        // The parts of a word are words.
        ("도서", vec![2]),
        ("전자", vec![3]),
        ("책을", vec![2]),
        // The stem of a verb, whatever its ending is.
        ("만나다", vec![1]),
        ("읽다", vec![2]),
        ("예쁘다", vec![4]),
        ("IPHONE", vec![3]),
        ("친구 -꽃", vec![1]),
        ("도서*", vec![2]),
        ("%친척%", vec![1, 4]),
        ("@t:{학교}", vec![1]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
    }
    assert_eq!(numbers(&engine, r#""학교 친구""#), [1]);
    assert_eq!(numbers(&engine, r#""친구 학교""#), [0usize; 0]);
    let error = failure(&engine, "i", "%에서%", &SearchOptions::new());
    assert!(error.contains("stopword"), "{error}");
}

/// A noun that is written like the dictionary form of a verb is found as both, in every kind of search.
#[cfg(feature = "korean")]
#[test]
fn korean_finds_a_noun_that_may_be_a_verb() {
    let values = [
        "기시다는 총리였다",
        "기시다",
        "총리 기시다 학교",
        "친구가 학교에 왔다",
        "오다",
    ];
    let engine = analyzed_with_files("korean", &values);
    for (query, expected) in [
        ("기시다", vec![1, 2, 3]),
        ("기시다는", vec![1, 2, 3]),
        ("오다", vec![4, 5]),
        ("왔다", vec![4, 5]),
        ("-기시다", vec![4, 5]),
        // It takes one place in a phrase, on either side.
        ("\"기시다\"", vec![1, 2, 3]),
        ("\"기시다 총리\"", vec![1]),
        ("\"총리 기시다 학교\"", vec![3]),
        ("\"총리 학교\"", vec![]),
        ("\"학교 오다\"", vec![4]),
        ("\"친구 학교 오다\"", vec![4]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
        // `verbatim` leaves out stems of the analyzer `english`, not a reading.
        let options = SearchOptions::new().verbatim().no_content();
        let page = engine.search("i", query, &options).unwrap();
        assert_eq!(page.total as usize, expected.len(), "{query}");
    }
    // Words of a text, also when an analyzer is named for them.
    for analyzer in [None, Some(AnalyzerRef::Builtin("korean".to_owned()))] {
        for (words, total) in [("오다", 2), ("기시다", 3)] {
            let options = SearchOptions::new().text(TextQuery {
                words: words.to_owned(),
                analyzer: analyzer.clone(),
                ..TextQuery::default()
            });
            assert_eq!(engine.search("i", "", &options).unwrap().total, total);
        }
    }
    let near = SearchOptions::new().slop(0).in_order();
    let page = engine.search("i", "학교 오다", &near).unwrap();
    assert_eq!(page.total, 1);
    for (value, query, expected) in [
        ("기시다는 총리였다", "기시다", "<b>기시다</b>는 총리였다"),
        (
            "기시다는 총리였다",
            "\"기시다 총리\"",
            "<b>기시다</b>는 <b>총리</b>였다",
        ),
        ("총리 기시다 학교", "기시다", "총리 <b>기시다</b> 학교"),
        ("그가 왔다", "오다", "그가 <b>왔</b>다"),
        ("오다", "오다", "<b>오다</b>"),
        // Only the stem is the word that was asked for.
        ("오다", "왔다", "<b>오</b>다"),
        // Here the dictionary takes the name for the verb, and that alone.
        ("총리 기시다", "기시다", "총리 <b>기시</b>다"),
    ] {
        let engine = analyzed_with_files("korean", &[value]);
        let options = SearchOptions::new().highlight();
        assert_eq!(first_value(&engine, query, options), expected, "{query}");
    }
}

/// Each reading of a word is a term that counts in the score, at the one position they share.
#[cfg(feature = "korean")]
#[test]
fn korean_scores_both_readings_of_a_word() {
    let engine = analyzed_with_files("korean", &["오다", "왔다"]);
    let scores = |query: &str| {
        let options = SearchOptions::new().with_scores();
        let page = engine.search("i", query, &options).unwrap();
        let score = |key: &str| page.documents.iter().find(|d| d.key == key).unwrap().score;
        (score("d:1").unwrap(), score("d:2").unwrap())
    };
    // `오다` is looked for as the noun and as the stem: the first value has both, the second the stem.
    let (both, stem) = scores("오다");
    assert!(both > stem, "{both} {stem}");
    // `왔다` is only the stem, which both values have once.
    let (first, second) = scores("왔다");
    assert_eq!((first, second), (stem, stem));
}

/// Signs and numbers after white space of any kind, which once stopped the process.
#[cfg(feature = "korean")]
#[test]
fn korean_highlights_a_sign_after_a_wide_space() {
    for (space, sign) in [
        ("\u{3000}", "½"),
        ("\u{3000}", "²"),
        ("\u{3000}", "①"),
        ("\u{3000}", "々"),
        ("\u{a0}", "ท"),
        ("\u{a0}", "ا"),
    ] {
        let engine = analyzed_with_files("korean", &[&format!("학교{space}{sign} 도서")]);
        let expected = format!("학교{space}<b>{sign}</b> 도서");
        let options = SearchOptions::new().highlight();
        assert_eq!(first_value(&engine, sign, options), expected);
    }
}

#[cfg(feature = "korean")]
#[test]
fn korean_highlights_the_word() {
    let text = "나는 학교 도서관에서 친구를 만났습니다.";
    let engine = analyzed_with_files("korean", &[text]);
    for (query, expected) in [
        ("학교", "나는 <b>학교</b> 도서관에서 친구를 만났습니다."),
        ("친구는", "나는 학교 도서관에서 <b>친구</b>를 만났습니다."),
        // A part of a word, where its letters are those of the text.
        ("도서", "나는 학교 <b>도서</b>관에서 친구를 만났습니다."),
        (
            "도서관",
            "나는 학교 <b>도서</b><b>관</b>에서 친구를 만났습니다.",
        ),
        // The verb and its ending are one syllable here: what holds them is marked.
        ("만나다", "나는 학교 도서관에서 친구를 <b>만났</b>습니다."),
    ] {
        let options = SearchOptions::new().highlight();
        assert_eq!(first_value(&engine, query, options), expected, "{query}");
    }
    // Several parts of one word that all have its bytes are one match.
    for (word, marked) in [
        // The endings after them are no part of a match.
        ("해야겠다는", "<b>해야</b>겠다는"),
        ("추워졌으니까", "<b>추워졌으니까</b>"),
        ("가까와졌으나", "<b>가까와졌으나</b>"),
        ("빨개졌다가", "<b>빨개졌다가</b>"),
    ] {
        let engine = analyzed_with_files("korean", &[&format!("{word} 말")]);
        let expected = format!("{marked} 말");
        let (start, _) = marked.split_once("</b>").unwrap();
        let highlight = SearchOptions::new().highlight();
        assert_eq!(first_value(&engine, word, highlight.clone()), expected);
        for len in [1, 6] {
            let summary = Summarize {
                len: Some(len),
                ..Summarize::default()
            };
            let found = first_value(&engine, word, highlight.clone().summarize_with(summary));
            assert!(found.starts_with(&format!("{start}</b>")), "{found}");
        }
    }
}

#[cfg(feature = "chinese")]
#[test]
fn chinese_phrase_counts_a_long_word_once() {
    let values = [
        "清华大学图书馆",
        "图书馆在清华大学",
        "清华大学的图书馆",
        "清华大学新图书馆",
    ];
    let engine = analyzed("chinese", None, &values);
    assert_eq!(numbers(&engine, "清华大学图书馆"), [1, 2, 3, 4]);
    // A particle takes no place, and a space changes nothing.
    assert_eq!(numbers(&engine, r#""清华大学图书馆""#), [1, 3]);
    assert_eq!(numbers(&engine, r#""清华大学 图书馆""#), [1, 3]);
    // The last short word of a long one, and the first one of the next.
    assert_eq!(numbers(&engine, r#""大学 图书馆""#), [1, 3]);
    assert_eq!(numbers(&engine, r#""图书馆在清华大学""#), [2]);
    let near = |slop: u32, in_order: bool| {
        let options = SearchOptions::new().slop(slop);
        let options = if in_order {
            options.in_order()
        } else {
            options
        };
        let found = engine.search("i", "清华大学 图书馆", &options).unwrap();
        let mut keys = keys(&found);
        keys.sort_unstable();
        keys
    };
    assert_eq!(near(0, true), ["d:1", "d:3"]);
    assert_eq!(near(1, true), ["d:1", "d:3", "d:4"]);
    assert_eq!(near(1, false), ["d:1", "d:2", "d:3", "d:4"]);
}

#[cfg(feature = "chinese")]
#[test]
fn chinese_highlights_the_word() {
    let text = "我来到北京的清华大学图书馆，看书！";
    let engine = analyzed("chinese", None, &[text]);
    for (query, expected) in [
        ("北京", "我来到<b>北京</b>的清华大学图书馆，看书！"),
        ("清华大学", "我来到北京的<b>清华大学</b>图书馆，看书！"),
        // A short word is marked by itself, two that overlap as one, and one inside a match not again.
        ("大学", "我来到北京的清华<b>大学</b>图书馆，看书！"),
        ("图书 书馆", "我来到北京的清华大学<b>图书馆</b>，看书！"),
        ("清华大学 大学", "我来到北京的<b>清华大学</b>图书馆，看书！"),
        (
            "清华 大学",
            "我来到北京的<b>清华</b><b>大学</b>图书馆，看书！",
        ),
        ("清华*", "我来到北京的<b>清华大学</b>图书馆，看书！"),
        ("%北边%", "我来到<b>北京</b>的清华大学图书馆，看书！"),
        (
            r#""清华大学图书馆""#,
            "我来到北京的<b>清华大学</b><b>图书馆</b>，看书！",
        ),
    ] {
        let options = SearchOptions::new().highlight();
        assert_eq!(first_value(&engine, query, options), expected, "{query}");
    }
}

/// Each version of a field keeps the rules of its language: the lower case, the endings and the words.
#[cfg(feature = "chinese")]
#[test]
fn chinese_and_turkish_on_one_field() {
    let engine = engine();
    let versions = [("tr", "turkish"), ("zh", "chinese")];
    let field = IndexField::text("t").languages(&versions);
    engine
        .create_index(&IndexDefinition::new("i").field(field))
        .unwrap();
    for (key, tr, zh) in [
        ("d:1", "ISPARTA", "ISPARTA"),
        ("d:2", "", "ISPARTA的大学"),
        ("d:3", "ısparta", ""),
        ("d:4", "İZMİR'de", "izmir大学"),
        ("d:5", "", "Ankara"),
        ("d:6", "Ankara", ""),
    ] {
        put(&engine, key, &[("t.tr", tr), ("t.zh", zh)]);
    }
    for (query, expected) in [
        ("ISPARTA", &[1, 2, 3][..]),
        ("isparta", &[1, 2]),
        ("ısparta", &[1, 3]),
        ("ISPAR*", &[1, 2, 3]),
        ("@t.zh:ISPARTA", &[1, 2]),
        ("izmir", &[4]),
        ("大学", &[2, 4]),
        (r"“大学”\?", &[2, 4]),
        (r"izmir\?*", &[4]),
        (r"@t.zh:iz\?mir*", &[]),
        (r"@t.zh:\?izm*", &[4]),
    ] {
        assert_eq!(numbers(&engine, query), expected, "{query}");
    }
    // The Turkish version leaves the ending out, the Chinese one reads the word as it is written.
    let by_text = SearchOptions::new().text(text("Ankara'da", &[]));
    assert_eq!(keys(&engine.search("i", "", &by_text).unwrap()), ["d:6"]);
}

/// The context of a match is cut between words, though no space is there, and so is the head of a text
/// without a match.
#[cfg(feature = "chinese")]
#[test]
fn chinese_summary_is_cut_between_words() {
    let text = "今天天气很好，小明和朋友来到北京清华大学图书馆学习历史，晚上回家吃饭。";
    let engine = analyzed("chinese", None, &[text]);
    let summary = |len: u32, frags: u32| Summarize {
        len: Some(len),
        frags: Some(frags),
        ..Summarize::default()
    };
    let options = SearchOptions::new().highlight();
    let with = options.clone().summarize_with(summary(4, 1));
    assert_eq!(
        first_value(&engine, "图书馆", with),
        "清华大学<b>图书馆</b>学习历史... "
    );
    // A length of all the words: the whole text but the mark at its end.
    let with = SearchOptions::new().summarize_with(summary(40, 1));
    assert_eq!(
        first_value(&engine, "图书馆", with),
        format!("{}... ", text.trim_end_matches('。'))
    );
    let head = |len| SearchOptions::new().summarize_with(summary(len, 1));
    assert_eq!(first_value(&engine, "*", head(2)), "今天天气很好");
    assert_eq!(first_value(&engine, "*", head(100)), text);
    assert_eq!(first_value(&engine, "*", head(0)), "今天天气");
}

#[test]
fn two_stemmed_languages_on_one_field() {
    let engine = engine();
    let versions = [("en", "english"), ("es", "spanish")];
    engine
        .create_index(
            &IndexDefinition::new("i").field(IndexField::text("description").languages(&versions)),
        )
        .unwrap();
    for (key, en, es) in [
        ("1", "red shoes", "zapatos rojos"),
        ("2", "zapatos", "shoes"),
        ("3", "of the mesa", "the mesas de playa"),
    ] {
        put(
            &engine,
            key,
            &[("description.en", en), ("description.es", es)],
        );
    }
    let find = |words, language| matching(&engine, "i", in_language(words, language));
    assert_eq!(find("shoe", Some("en")), ["1"]);
    assert_eq!(find("zapato", Some("es")), ["1"]);
    assert_eq!(find("¿Zapatos?", Some("es")), ["1"]);
    assert_eq!(find("zapato", Some("en")), ["2"], "English cuts the s too");
    // Each language has its own stopwords.
    assert_eq!(find("the mesa", Some("es")), ["3"]);
    assert_eq!(find("de mesa", Some("es")), ["3"]);
    assert_eq!(find("de mesa", Some("en")), Vec::<String>::new());
    let plain = SearchOptions::new();
    let page = engine.search("i", "@description.es:(zapato)", &plain);
    assert_eq!(keys(&page.unwrap()), ["1"]);
    let marked = |words, language| {
        let options = in_language(words, Some(language)).highlight();
        let page = engine.search("i", "", &options).unwrap();
        page.documents[0].fields.clone()
    };
    let shown = marked("zapato", "es");
    assert!(
        shown
            .iter()
            .any(|(_, value)| value == b"<b>zapatos</b> rojos"),
        "{shown:?}"
    );
}

#[test]
fn regex_analyzers_cut_codes_and_paths() {
    let values = ["abc-123_x", "ABC/456", "abc 123"];
    let split = analyzed(
        "codes",
        Some(AnalyzerDef {
            tokenizer: Tokenizer::RegexSplit {
                pattern: "[-_/]+".to_owned(),
            },
            filters: vec![Filter::Lowercase],
        }),
        &values,
    );
    assert_eq!(numbers(&split, "123"), [1]);
    assert_eq!(numbers(&split, "abc"), [1, 2]);
    // The pattern cuts the word of the query too, and all its parts must be there.
    assert_eq!(numbers(&split, "x_123"), [1]);
    assert_eq!(numbers(&split, "x_456"), [0usize; 0]);
    assert_eq!(numbers(&split, r#""abc-123""#), [1], "a phrase");
    assert_eq!(numbers(&split, r#""123-abc""#), [0usize; 0]);
    let capture = analyzed(
        "names",
        Some(AnalyzerDef {
            tokenizer: Tokenizer::RegexCapture {
                pattern: r"/([^/.]+)\.".to_owned(),
                group: 1,
            },
            filters: vec![],
        }),
        &["src/main.rs", "docs/main/index.md"],
    );
    // What is looked for in a stored term as it is, not cut by the pattern: a prefix.
    assert_eq!(numbers(&capture, "mai*"), [1]);
    assert_eq!(numbers(&capture, "ind*"), [2]);
}

// ---- 5. Search options ----

#[test]
fn no_content_returns_keys_only() {
    let engine = shop();
    let page = engine
        .search("shop", "@cat:{hats}", &SearchOptions::new().no_content())
        .unwrap();
    assert_eq!(page.total, 2);
    assert!(page.documents.iter().all(|d| d.fields.is_empty()));
}

#[test]
fn limit_pages_the_result_and_defaults_to_ten() {
    let engine = common::engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::numeric("n").sortable()))
        .unwrap();
    for i in 0..25 {
        put(&engine, &format!("d:{i}"), &[("n", &i.to_string())]);
    }
    let run = |options: SearchOptions| {
        let options = options.sort_by("n", Order::Asc).no_content();
        engine.search("i", "*", &options).unwrap()
    };
    let default = run(SearchOptions::new());
    assert_eq!((default.total, default.documents.len()), (25, 10));
    assert_eq!(
        keys(&run(SearchOptions::new().limit(20, 10))),
        ["d:20", "d:21", "d:22", "d:23", "d:24"]
    );
    assert!(engine
        .search("i", "*", &SearchOptions::new().limit(0, 1000001))
        .is_err());
}

#[test]
fn sort_by_orders_by_one_field_in_either_direction() {
    let engine = shop();
    let by = |order: Order| {
        let options = SearchOptions::new().sort_by("price", order).no_content();
        keys(&engine.search("shop", "*", &options).unwrap())
    };
    assert_eq!(
        by(Order::Asc),
        ["item:3", "item:4", "item:2", "item:1", "item:5", "item:6"]
    );
    assert_eq!(
        by(Order::Desc),
        ["item:6", "item:5", "item:1", "item:2", "item:4", "item:3"]
    );
    // Ties come back in key order.
    let tied_options = SearchOptions::new()
        .sort_by("cat", Order::Asc)
        .no_content()
        .limit(0, 2);
    let tied = engine.search("shop", "*", &tied_options).unwrap();
    assert_eq!(keys(&tied), ["item:3", "item:4"]);
}

#[test]
fn return_fields_names_the_fields_and_return_as_renames_them() {
    let engine = shop();
    let renamed = SearchOptions::new()
        .return_as("price", "cost")
        .sort_by("price", Order::Asc);
    let page = engine.search("shop", "@cat:{hats}", &renamed).unwrap();
    let first = &page.documents[0].fields;
    assert_eq!(first, &[(b"cost".to_vec(), b"10".to_vec())]);
    let plain = engine
        .search(
            "shop",
            "@cat:{hats}",
            &SearchOptions::new().return_fields(&["cat"]),
        )
        .unwrap();
    assert_eq!(plain.documents[0].fields.len(), 1);
}

#[test]
fn the_last_choice_of_returned_fields_counts() {
    let engine = shop();
    let names = |options: SearchOptions| -> Vec<Vec<u8>> {
        let page = engine.search("shop", "@cat:{hats}", &options).unwrap();
        let fields = &page.documents[0].fields;
        fields.iter().map(|(name, _)| name.clone()).collect()
    };
    let new = SearchOptions::new;
    let twice = new().return_as("price", "cost").return_as("cat", "kind");
    assert_eq!(names(twice), [b"kind".to_vec()]);
    let same_name = new().return_as("price", "x").return_as("cat", "x");
    assert_eq!(names(same_name), [b"x".to_vec()]);
    let plain_last = new().return_as("price", "cost").return_fields(&["cat"]);
    assert_eq!(names(plain_last), [b"cat".to_vec()]);
}

#[test]
fn a_returned_field_may_be_named_as() {
    let engine = shop();
    let pairs = [
        ("title", "T"),
        ("as", "small"),
        ("AS", "big"),
        ("price", "5"),
    ];
    let pairs = pairs.map(|(name, value)| (name, value.as_bytes()));
    engine.hash_set("item:as", &pairs).unwrap();
    let new = SearchOptions::new;
    let shown = |options: SearchOptions| -> Vec<(String, String)> {
        let options = options.in_keys(&["item:as"]);
        let page = engine.search("shop", "*", &options).unwrap();
        let text = |bytes: &Vec<u8>| String::from_utf8(bytes.clone()).unwrap();
        let fields = page.documents[0].fields.iter();
        fields.map(|(n, v)| (text(n), text(v))).collect()
    };
    let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    let (title, price) = (pair("title", "T"), pair("price", "5"));
    for (name, value) in [("as", "small"), ("AS", "big")] {
        let own = pair(name, value);
        let fields = |names: &[&str]| shown(new().return_fields(names));
        assert_eq!(fields(&[name]), std::slice::from_ref(&own));
        assert_eq!(fields(&[name, "title"]), [own.clone(), title.clone()]);
        assert_eq!(
            fields(&["title", name, "price"]),
            [title.clone(), own.clone(), price.clone()]
        );
        assert_eq!(fields(&["title", name]), [title.clone(), own]);
        // As a new name, and under another one.
        assert_eq!(shown(new().return_as("title", name)), [pair(name, "T")]);
        assert_eq!(shown(new().return_as(name, "x")), [pair("x", value)]);
    }
    let both = shown(new().return_fields(&["as", "AS"]));
    assert_eq!(both, [pair("as", "small"), pair("AS", "big")]);
    assert_eq!(shown(new().return_as("as", "AS")), [pair("AS", "small")]);
    // The last choice counts, whatever its names are.
    let last = new().return_fields(&["as"]).return_fields(&["price"]);
    assert_eq!(shown(last), [price]);
    let last = new().return_as("price", "p").return_as("title", "as");
    assert_eq!(shown(last), [pair("as", "T")]);
    // What is shown may change from page to page.
    let first = engine
        .search("shop", "*", &new().limit(0, 1).with_page_token())
        .unwrap();
    let next = new()
        .return_fields(&["as"])
        .after(first.page_token.as_ref().unwrap());
    engine.search("shop", "*", &next).unwrap();
}

#[test]
fn params_and_dialect_are_options_of_the_search() {
    let engine = shop();
    let options = SearchOptions::new()
        .params(&[("lo", "30")])
        .dialect(2)
        .no_content();
    let page = engine.search("shop", "@price:[$lo $lo]", &options).unwrap();
    assert_eq!(keys(&page), ["item:1"]);
}

#[test]
fn filter_keeps_the_documents_in_a_numeric_range() {
    let engine = shop();
    let options = SearchOptions::new()
        .filter("price", "(15", "45")
        .no_content()
        .sort_by("price", Order::Asc);
    let page = engine.search("shop", "*", &options).unwrap();
    assert_eq!(keys(&page), ["item:2", "item:1", "item:5"]);
}

#[test]
fn in_keys_restricts_the_search_to_the_keys_given() {
    let engine = shop();
    let options = SearchOptions::new()
        .in_keys(&["item:3", "item:1"])
        .no_content();
    let page = engine.search("shop", "@cat:{hats}", &options).unwrap();
    assert_eq!(keys(&page), ["item:3"]);
}

#[test]
fn with_sort_keys_shows_the_value_sorted_by() {
    let engine = shop();
    let options = SearchOptions::new()
        .sort_by("price", Order::Asc)
        .with_sort_keys()
        .no_content();
    let page = engine.search("shop", "@cat:{hats}", &options).unwrap();
    assert!(page.documents.iter().all(|d| d.sort_key.is_some()));
}

#[test]
fn with_scores_explain_score_and_scorer_score_text_indexes_by_bm25() {
    let engine = shop();
    let options = SearchOptions::new().explain_score().scorer("BM25STD");
    let page = engine.search("shop", "red", &options).unwrap();
    assert!(page
        .documents
        .iter()
        .all(|d| d.score.is_some_and(|s| s > 0.0)));
    assert!(page.documents.iter().all(|d| d.explanation.is_some()));
    // Highest score first: the shorter title holds "red" in fewer words.
    assert_eq!(page.documents[0].key, "item:3");
    assert!(failure(
        &engine,
        "shop",
        "red",
        &SearchOptions::new().scorer("TFIDF")
    )
    .contains("TFIDF"));
    // An index with no TEXT field scores every document 1.
    let tags = common::engine();
    tags.create_index(&IndexDefinition::new("i").field(IndexField::tag("t")))
        .unwrap();
    put(&tags, "d:1", &[("t", "a")]);
    let page = tags
        .search("i", "@t:{a}", &SearchOptions::new().with_scores())
        .unwrap();
    assert_eq!(page.documents[0].score, Some(1.0));
}

#[test]
fn a_generous_time_limit_returns_the_full_search_result() {
    let engine = shop();
    assert_eq!(
        engine
            .search("shop", "*", &SearchOptions::new().timeout_ms(30_000))
            .unwrap()
            .total,
        6
    );
}

#[test]
fn in_fields_restricts_words_to_the_fields_named() {
    let engine = shop();
    let count = |fields: &[&str]| {
        let options = SearchOptions::new().in_fields(fields).no_content();
        engine.search("shop", "hats", &options).unwrap().total
    };
    assert_eq!(count(&["title"]), 0);
    assert_eq!(count(&["cat"]), 0, "a TAG field holds no words");
    let title = engine
        .search(
            "shop",
            "hat",
            &SearchOptions::new().in_fields(&["title"]).no_content(),
        )
        .unwrap();
    assert_eq!(title.total, 2);
}

#[test]
fn summarize_and_highlight_rewrite_the_text_fields() {
    let engine = shop();
    let highlight = SearchOptions::new().highlight_with(Highlight {
        fields: vec!["title".to_owned()],
        open: "<b>".to_owned(),
        close: "</b>".to_owned(),
    });
    let page = engine.search("shop", "feather", &highlight).unwrap();
    let title = page.documents[0]
        .fields
        .iter()
        .find(|(n, _)| n == b"title")
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&title.1),
        "green hat with a <b>feather</b>"
    );
    let summarize = SearchOptions::new().summarize_with(Summarize {
        fields: vec!["title".to_owned()],
        len: Some(3),
        ..Summarize::default()
    });
    let page = engine.search("shop", "feather", &summarize).unwrap();
    assert!(page.documents[0].fields.iter().any(|(n, _)| n == b"title"));
}

/// Each field marks only what is looked for in it: a `no_stem` field next to a stemmed one marks no
/// word that only has the stem looked for in the other.
#[test]
fn a_field_marks_only_the_words_it_matches() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("stemmed"))
        .field(IndexField::text("exact").no_stem());
    engine.create_index(&index).unwrap();
    let text = "he runs one two three four five six seven eight nine ten running";
    put(&engine, "d:1", &[("stemmed", text), ("exact", text)]);
    let shown = |query: &str, options: SearchOptions| {
        let page = engine.search("i", query, &options).unwrap();
        ["stemmed", "exact"].map(|field| {
            let fields = &page.documents[0].fields;
            let (_, value) = fields.iter().find(|(n, _)| n == field.as_bytes()).unwrap();
            String::from_utf8(value.clone()).unwrap()
        })
    };
    let highlight = || SearchOptions::new().highlight();
    let both = "he <b>runs</b> one two three four five six seven eight nine ten <b>running</b>";
    let exact = "he runs one two three four five six seven eight nine ten <b>running</b>";
    assert_eq!(shown("running", highlight()), [both, exact]);
    let summary = SearchOptions::new().summarize_with(Summarize {
        len: Some(4),
        ..Summarize::default()
    });
    let cut = [
        "runs one two... nine ten running... ",
        "nine ten running... ",
    ];
    assert_eq!(shown("running", summary), cut);
    assert_eq!(shown("running", highlight().verbatim()), [exact, exact]);
    // A field that the query does not look in marks nothing, in any form of a query.
    assert_eq!(shown("@exact:running", highlight()), [text, exact]);
    assert_eq!(shown("@stemmed:running", highlight()), [both, text]);
    assert_eq!(shown("@stemmed:run*", highlight()), [both, text]);
    let phrase = "he runs one two three four five six seven eight nine <b>ten</b> <b>running</b>";
    assert_eq!(shown("@exact:\"ten running\"", highlight()), [text, phrase]);
    assert_eq!(
        shown("@exact:ten @stemmed:he", highlight()),
        [
            "<b>he</b> runs one two three four five six seven eight nine ten running",
            "he runs one two three four five six seven eight nine <b>ten</b> running",
        ]
    );
    assert_eq!(
        shown("running", highlight().in_fields(&["exact"])),
        [text, exact]
    );
    // A field shown under another name, even that of the other field, keeps its own marks.
    for (field, name, value) in [("exact", "stemmed", exact), ("stemmed", "exact", text)] {
        let renamed = highlight().return_as(field, name);
        let page = engine.search("i", "@exact:running", &renamed).unwrap();
        let expected = (name.as_bytes().to_vec(), value.as_bytes().to_vec());
        assert_eq!(page.documents[0].fields, [expected]);
    }

    let shop = IndexDefinition::new("shop")
        .prefix("s:")
        .field(IndexField::text("title"))
        .field(IndexField::text("sku").no_stem());
    engine.create_index(&shop).unwrap();
    put(&engine, "s:1", &[("title", "red fox"), ("sku", "fox 1")]);
    let page = engine.search("shop", "@title:fox", &highlight()).unwrap();
    let mut fields = page.documents[0].fields.clone();
    fields.sort();
    let field = |name: &str, value: &str| (name.as_bytes().to_vec(), value.as_bytes().to_vec());
    assert_eq!(
        fields,
        [field("sku", "fox 1"), field("title", "red <b>fox</b>")]
    );
}

#[test]
fn no_offsets_and_no_hl_leave_the_words_unmarked() {
    let title = |options: &[StorageOption]| {
        let engine = common::engine();
        let index = options.iter().fold(
            IndexDefinition::new("i").field(IndexField::text("t")),
            |index, option| index.storage_option(*option),
        );
        engine.create_index(&index).unwrap();
        put(&engine, "d:1", &[("t", "red hat")]);
        let page = engine
            .search("i", "red", &SearchOptions::new().highlight())
            .unwrap();
        String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap()
    };
    assert_eq!(title(&[]), "<b>red</b> hat");
    assert_eq!(title(&[StorageOption::NoFreqs]), "<b>red</b> hat");
    assert_eq!(title(&[StorageOption::NoHl]), "red hat");
    assert_eq!(title(&[StorageOption::NoOffsets]), "red hat");
}

#[test]
fn slop_and_in_order_loosen_or_order_a_plain_word_query() {
    let engine = shop();
    let near = |query: &str, options: SearchOptions| {
        engine
            .search("shop", query, &options.no_content())
            .unwrap()
            .total
    };
    // "green hat with a feather": one word (hat) lies between green and feather.
    assert_eq!(near("green feather", SearchOptions::new().slop(0)), 0);
    assert_eq!(near("green feather", SearchOptions::new().slop(1)), 1);
    assert_eq!(
        near("green feather", SearchOptions::new().slop(1).in_order()),
        1
    );
    assert_eq!(near("feather green", SearchOptions::new().slop(5)), 1);
    assert_eq!(
        near("feather green", SearchOptions::new().slop(5).in_order()),
        0
    );
}

#[test]
fn language_english_is_accepted_and_others_are_refused() {
    let engine = shop();
    assert_eq!(
        engine
            .search(
                "shop",
                "shoe",
                &SearchOptions::new().language("english").no_content(),
            )
            .unwrap()
            .total,
        2
    );
    assert!(engine
        .search("shop", "shoe", &SearchOptions::new().language("german"))
        .is_err());
}

#[test]
fn a_page_of_an_unsorted_search_holds_matching_documents() {
    let engine = shop();
    let options = SearchOptions::new().limit(0, 1).no_content();
    let page = engine.search("shop", "@cat:{shoes}", &options).unwrap();
    assert_eq!((page.total, page.documents.len()), (2, 1));
}

/// A filter for one of `values` in `field`.
fn tag(field: &str, values: &[&str]) -> FieldFilter {
    FieldFilter::Tag {
        field: field.to_owned(),
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    }
}

/// A filter for the numbers of `field` from `min` to `max`.
fn range(field: &str, min: &str, max: &str) -> FieldFilter {
    FieldFilter::Range {
        field: field.to_owned(),
        min: min.to_owned(),
        max: max.to_owned(),
    }
}

/// `words` in `fields`, each read by its own analyzer.
fn text(words: &str, fields: &[&str]) -> TextQuery {
    TextQuery {
        words: words.to_owned(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..TextQuery::default()
    }
}

/// `words` in `fields`, read by the built-in analyzer `name`.
fn text_by(name: &str, words: &str, fields: &[&str]) -> TextQuery {
    TextQuery {
        analyzer: Some(AnalyzerRef::Builtin(name.to_owned())),
        ..text(words, fields)
    }
}

/// An engine with the index `goods`: tags, a price and three `english` text fields.
fn goods() -> Rations {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("goods")
                .field(IndexField::tag("brand"))
                .field(IndexField::tag("color"))
                .field(IndexField::text("title"))
                .field(IndexField::text("category"))
                .field(IndexField::text("description"))
                .field(IndexField::numeric("price").sortable()),
        )
        .unwrap();
    let rows = [
        ("1", "x", "y", "one", "abc", "a plain thing", "10"),
        (
            "2",
            "x",
            "y",
            "two",
            "shoes",
            "made by ABC, for running",
            "20",
        ),
        ("3", "x", "y", "abc", "shoes", "running shoes", "30"),
        ("4", "x", "z", "four", "abc", "abc", "40"),
        ("5", "w", "y", "five", "abc", "abc", "50"),
        (
            "6",
            "x",
            "Y,z",
            "six",
            "abc abc shoes",
            "he runs in abc shoes",
            "60",
        ),
        ("7", "x", "y", "seven", "running", "the red hat", "70"),
    ];
    for (key, brand, color, title, category, description, price) in rows {
        put(
            &engine,
            key,
            &[
                ("brand", brand),
                ("color", color),
                ("title", title),
                ("category", category),
                ("description", description),
                ("price", price),
            ],
        );
    }
    engine
}

/// What `options` find in `index` next to the query string `query`.
fn typed(engine: &Rations, index: &str, query: &str, options: &SearchOptions) -> SearchResult {
    engine
        .search(index, query, options)
        .unwrap_or_else(|e| panic!("{query} {options:?}: {e}"))
}

/// Everything a result holds: the total, and the keys, scores, sort keys and fields in order.
fn whole(result: &SearchResult) -> String {
    format!("{result:#?}")
}

/// The sorted keys of [`typed`] without a query string.
fn matching(engine: &Rations, index: &str, options: SearchOptions) -> Vec<String> {
    let mut found = keys(&typed(engine, index, "", &options.limit(0, 100)));
    found.sort();
    found
}

#[test]
fn filters_and_text_equal_the_query_string() {
    let engine = goods();
    let both = ["category", "description"];
    let asked = SearchOptions::new()
        .filters(vec![tag("brand", &["x"]), tag("color", &["y"])])
        .text(text("abc", &both));
    let query = "@brand:{x} @color:{y} @category|description:(abc)";
    let by_type = typed(&engine, "goods", "", &asked);
    assert_eq!(by_type.total, 3);
    assert_eq!(
        whole(&by_type),
        whole(&typed(&engine, "goods", query, &SearchOptions::new()))
    );
    let mut found = keys(&by_type);
    found.sort();
    assert_eq!(found, ["1", "2", "6"]);

    // Each part alone, several values, a range, several words, and a part in the query string.
    let new = SearchOptions::new;
    let cases = [
        (
            "",
            new().filters(vec![tag("color", &["Z", "none"])]),
            "@color:{Z | none}",
        ),
        (
            "",
            new().filters(vec![range("price", "(10", "40")]),
            "@price:[(10 40]",
        ),
        (
            "",
            new()
                .filters(vec![tag("brand", &["x"])])
                .filters(vec![range("price", "-inf", "+inf")]),
            "@brand:{x} @price:[-inf +inf]",
        ),
        (
            "",
            new().text(text("shoes running", &both)),
            "@category|description:(shoes running)",
        ),
        (
            "",
            new().text(text("the shoes", &both)),
            "@category|description:(the shoes)",
        ),
        ("", new().text(text("abc", &[])), "abc"),
        (
            "shoes | @color:{z}",
            new()
                .filters(vec![tag("brand", &["x"])])
                .text(text("abc", &both)),
            "(shoes | @color:{z}) @brand:{x} @category|description:(abc)",
        ),
        (
            "*",
            new().text(text("abc", &both)),
            "@category|description:(abc)",
        ),
        (
            "",
            new().filters(vec![tag("description", &["runs", "red"])]),
            "@description:{runs | red}",
        ),
    ];
    for (query, options, equal) in cases {
        let options = options.with_scores();
        for dialect in [1, 2] {
            // `shoes | …` is in parentheses, so both dialects read it alike.
            let by_type = typed(&engine, "goods", query, &options.clone().dialect(dialect));
            assert!(by_type.total > 0, "{equal}");
            let plain = new().dialect(dialect).with_scores();
            let by_query = typed(&engine, "goods", equal, &plain);
            assert_eq!(whole(&by_type), whole(&by_query), "{equal}");
        }
    }
}

#[test]
fn an_empty_query_string_adds_nothing_to_filters_and_text() {
    let engine = goods();
    let new = SearchOptions::new;
    let all = ["1", "2", "3", "4", "5", "6", "7"];
    // Without filters or a text it finds nothing, as before.
    assert_eq!(matching(&engine, "goods", new()).len(), 0);
    assert_eq!(matching(&engine, "goods", new().filters(vec![])).len(), 0);
    // A text of stopwords (or of no word) is no condition; alone it finds nothing.
    for words in ["the", "The of", "", " ", "-", "()"] {
        let nothing = new().text(text(words, &["category"]));
        assert_eq!(
            matching(&engine, "goods", nothing.clone()).len(),
            0,
            "{words:?}"
        );
        let filtered = nothing.clone().filters(vec![tag("brand", &["w"])]);
        assert_eq!(matching(&engine, "goods", filtered), ["5"], "{words:?}");
        let mut found = keys(&typed(&engine, "goods", "*", &nothing));
        found.sort();
        assert_eq!(found, all, "{words:?}");
    }
    // The last text counts, and the filters of every call.
    let twice = new()
        .text(text("nowhere", &["title"]))
        .text(text("abc", &["title"]));
    assert_eq!(matching(&engine, "goods", twice), ["3"]);
}

#[test]
fn text_looks_only_in_the_named_fields() {
    let engine = goods();
    let find = |words: &str, fields: &[&str]| {
        matching(
            &engine,
            "goods",
            SearchOptions::new().text(text(words, fields)),
        )
    };
    // `abc` is in the title of 3 only, in the category of 1 and in the description of 2.
    assert_eq!(
        find("abc", &["category", "description"]),
        ["1", "2", "4", "5", "6"]
    );
    assert_eq!(find("abc", &["title"]), ["3"]);
    assert_eq!(find("abc", &["description"]), ["2", "4", "5", "6"]);
    // Every word is needed, each in either field.
    assert_eq!(find("running hat", &["category", "description"]), ["7"]);
    assert_eq!(find("running hat", &["description"]), Vec::<String>::new());
}

#[test]
fn the_query_may_name_its_own_analyzer() {
    let engine = goods();
    let find = |query: TextQuery| matching(&engine, "goods", SearchOptions::new().text(query));
    let both = ["category", "description"];
    assert_eq!(find(text("running", &both)), ["2", "3", "6", "7"]);
    assert_eq!(
        find(text_by("english", "running", &both)),
        ["2", "3", "6", "7"]
    );
    assert_eq!(
        find(text_by("standard", "Running", &both)),
        ["2", "3", "7"],
        "no stems"
    );
    // `keyword` keeps the case and the stopwords, which an `english` field has not.
    assert_eq!(find(text_by("keyword", "running", &both)), ["2", "3", "7"]);
    for words in ["Running", "the", "running the"] {
        assert_eq!(
            find(text_by("keyword", words, &both)),
            Vec::<String>::new(),
            "{words}"
        );
    }

    // A field of prefixes, looked in with the word as typed: the owner's case.
    let prefixes = AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 2, max: 4 },
        filters: vec![Filter::Lowercase],
    };
    let engine = analyzed(
        "prefixes",
        Some(prefixes.clone()),
        &["Search engines", "sea", "seats"],
    );
    let find = |query: TextQuery| matching(&engine, "i", SearchOptions::new().text(query));
    assert_eq!(
        find(text("seaside", &["t"])),
        Vec::<String>::new(),
        "`seas` is no gram"
    );
    assert_eq!(find(text("search", &["t"])), ["d:1"], "all its grams");
    assert_eq!(
        find(text_by("standard", "SEA", &["t"])),
        ["d:1", "d:2", "d:3"]
    );
    assert_eq!(
        find(text_by("standard", "search", &["t"])),
        Vec::<String>::new(),
        "no gram is as long"
    );
    // By the name the index gives it, and defined in the call.
    let by_index = AnalyzerRef::Index {
        index: "i".to_owned(),
        name: "prefixes".to_owned(),
    };
    for analyzer in [by_index, AnalyzerRef::Inline(prefixes)] {
        let query = TextQuery {
            analyzer: Some(analyzer),
            ..text("search", &["t"])
        };
        assert_eq!(find(query), ["d:1"]);
    }
    // An analyzer nobody knows, and one that is not valid.
    let refused = |analyzer| {
        let query = TextQuery {
            analyzer: Some(analyzer),
            ..text("sea", &["t"])
        };
        failure(&engine, "i", "", &SearchOptions::new().text(query))
    };
    let error = refused(AnalyzerRef::Builtin("klingon".to_owned()));
    assert!(
        error.contains("klingon") && error.contains("english"),
        "{error}"
    );
    let error = refused(AnalyzerRef::Index {
        index: "i".to_owned(),
        name: "nope".to_owned(),
    });
    assert!(
        error.contains("nope") && error.contains("prefixes"),
        "{error}"
    );
    refused(AnalyzerRef::Inline(AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 0, max: 40 },
        filters: vec![],
    }));
}

#[test]
fn a_text_over_the_limit_is_refused() {
    let engine = goods();
    // One word and many, at the limit of 4 KiB and one byte over it.
    for unit in ["a", "red "] {
        let words = |bytes: usize| unit.repeat(bytes / unit.len() + 1)[..bytes].to_owned();
        for analyzer in [text, |words: &str, fields: &[&str]| {
            text_by("keyword", words, fields)
        }] {
            let search = |words: &str| {
                let options = SearchOptions::new().text(analyzer(words, &["title"]));
                engine.search("goods", "", &options)
            };
            assert!(search(&words(4_096)).is_ok());
            let error = search(&words(4_097)).unwrap_err().to_string();
            for part in ["4097 bytes", "4096", "4 KiB"] {
                assert!(error.contains(part), "{part} is not in: {error}");
            }
        }
    }
}

#[test]
fn bad_fields_in_filters_and_text_are_refused() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("goods")
                .field(IndexField::tag("brand"))
                .field(IndexField::text("title"))
                .field(IndexField::text("hidden").no_index())
                .field(IndexField::numeric("price")),
        )
        .unwrap();
    let new = SearchOptions::new;
    let refused = |options: SearchOptions, name: &str| {
        for query in ["", "*", "red"] {
            for options in [options.clone(), options.clone().dialect(2)] {
                let error = failure(&engine, "goods", query, &options);
                assert!(error.contains(&format!("`{name}`")), "{name}: {error}");
            }
        }
    };
    refused(new().filters(vec![tag("colour", &["y"])]), "colour");
    refused(new().filters(vec![range("cost", "1", "2")]), "cost");
    refused(new().text(text("abc", &["title", "summary"])), "summary");
    for field in ["brand", "price", "hidden"] {
        refused(new().text(text("abc", &["title", field])), field);
    }
    // A field of a type that does not fit, and a filter with nothing to look for.
    refused(new().filters(vec![tag("price", &["1"])]), "price");
    refused(new().filters(vec![range("brand", "1", "2")]), "brand");
    refused(new().filters(vec![tag("brand", &[])]), "brand");
    // The bounds and the empty value are checked as in a query string.
    let same = |options: SearchOptions, query: &str| {
        assert_eq!(
            failure(&engine, "goods", "", &options),
            failure(&engine, "goods", query, &new().dialect(2)),
        );
    };
    same(
        new().filters(vec![range("price", "2", "1")]),
        "@price:[2 1]",
    );
    same(new().filters(vec![tag("brand", &[""])]), "@brand:{\"\"}");
    failure(
        &engine,
        "goods",
        "",
        &new().filters(vec![range("price", "x", "1")]),
    );
}

#[test]
fn values_and_words_are_data_not_query_syntax() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("odd")
                .field(IndexField::tag("tag").separator(';'))
                .field(IndexField::text("body"))
                .field(IndexField::text("code").analyzer("keyword")),
        )
        .unwrap();
    let values = [
        "a b|c}",
        "a b",
        "c",
        "$x",
        "sho*",
        "shoes",
        "w'sho*'",
        "\\-",
        "\"q\"",
        "@tag:{c}",
        "-c",
        "(c)",
        "the",
        "a, b",
        "\u{e9}t\u{e9}",
    ];
    for (i, value) in values.iter().enumerate() {
        put(
            &engine,
            &format!("{i:02}"),
            &[("tag", value), ("code", value)],
        );
    }
    let new = SearchOptions::new;
    for (i, value) in values.iter().enumerate() {
        for options in [new(), new().dialect(2), new().params(&[("x", "c")])] {
            let options = options.filters(vec![tag("tag", &[value])]);
            assert_eq!(
                matching(&engine, "odd", options),
                [format!("{i:02}")],
                "{value}"
            );
        }
        // One word for a `keyword` field, whatever is in it; a space ends a word.
        let found = matching(&engine, "odd", new().text(text(value, &["code"])));
        if value.contains(' ') {
            assert_eq!(found, Vec::<String>::new(), "{value}");
        } else {
            assert_eq!(found, [format!("{i:02}")], "{value}");
        }
    }
    // The spaces around a tag are not part of it, stored or asked for.
    let spaces = new().filters(vec![tag("tag", &["  shoes "])]);
    assert_eq!(matching(&engine, "odd", spaces), ["05"]);

    // The punctuation of a text separates words, as in a stored value.
    put(
        &engine,
        "red",
        &[("body", "red x and a y, either and/or both")],
    );
    put(&engine, "blue", &[("body", "blue x and a y")]);
    let find = |words: &str| {
        let all: Vec<Vec<String>> = [new(), new().dialect(2), new().params(&[("x", "blue")])]
            .into_iter()
            .map(|options| matching(&engine, "odd", options.text(text(words, &["body"]))))
            .collect();
        assert!(all.iter().all(|one| *one == all[0]), "{words}: {all:?}");
        all[0].clone()
    };
    assert_eq!(find("-red @x:(y)"), ["red"]);
    assert_eq!(find("x | red"), Vec::<String>::new(), "`|` is no operator");
    assert_eq!(find("red* \"x y\" %red% (((("), ["red"]);
    assert_eq!(find("re*"), Vec::<String>::new());
    assert_eq!(find("$x"), ["blue", "red"]);
    assert_eq!(find("and/or"), ["red"]);
    assert_eq!(find("*"), Vec::<String>::new());
    assert_eq!(find("red\t\n{x}"), ["red"]);
}

#[test]
fn each_field_reads_a_word_as_it_reads_a_stored_value() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("files")
                .analyzer(
                    "stem_name",
                    AnalyzerDef {
                        tokenizer: Tokenizer::RegexCapture {
                            pattern: r"(\w+)\.rs".to_owned(),
                            group: 1,
                        },
                        filters: vec![],
                    },
                )
                .field(IndexField::text("note"))
                .field(IndexField::text("more"))
                .field(IndexField::text("sku").analyzer("keyword"))
                .field(IndexField::text("file").analyzer("stem_name")),
        )
        .unwrap();
    put(&engine, "1", &[("note", "a red-hat"), ("file", "main.rs")]);
    put(
        &engine,
        "2",
        &[("sku", "red-hat"), ("note", "see main in rs")],
    );
    put(&engine, "3", &[("note", "red"), ("more", "hat")]);
    put(&engine, "4", &[("sku", "red"), ("note", "the")]);
    let find = |words: &str, fields: &[&str]| {
        matching(
            &engine,
            "files",
            SearchOptions::new().text(text(words, fields)),
        )
    };
    assert_eq!(find("red-hat", &["note"]), ["1"]);
    assert_eq!(find("red-hat", &["note", "more"]), ["1", "3"]);
    assert_eq!(find("red-hat", &["sku"]), ["2"]);
    assert_eq!(find("red-hat", &["note", "more", "sku"]), ["1", "2", "3"]);
    assert_eq!(find("main.rs", &["file"]), ["1"]);
    assert_eq!(find("main.rs", &["note", "file"]), ["1", "2"]);
    // A stopword of one of the fields is left out, also with punctuation.
    for words in ["red the", "red the,", "red - the"] {
        assert_eq!(find(words, &["note", "sku"]), ["1", "3", "4"], "{words}");
    }
    assert_eq!(find("red the", &["sku"]), Vec::<String>::new());
}

#[test]
fn a_text_equals_the_query_string_for_every_pair_of_analyzers() {
    let lowercase = |tokenizer| AnalyzerDef {
        tokenizer,
        filters: vec![Filter::Lowercase],
    };
    let split = Tokenizer::RegexSplit {
        pattern: "[ _]+".to_owned(),
    };
    let names = ["english", "standard", "keyword", "edge", "split"];
    let values = ["runs", "the runs", "a running_shoe", "Shoe", "the", "shoes"];
    let words = ["runs", "running", "the", "Shoe", "shoes", "sho"];
    for first in names {
        for second in names {
            let engine = engine();
            engine
                .create_index(
                    &IndexDefinition::new("i")
                        .analyzer("edge", lowercase(Tokenizer::EdgeNgram { min: 2, max: 4 }))
                        .analyzer("split", lowercase(split.clone()))
                        .field(IndexField::text("a").analyzer(first))
                        .field(IndexField::text("b").analyzer(second)),
                )
                .unwrap();
            for (i, a) in values.iter().enumerate() {
                for (j, b) in values.iter().enumerate() {
                    put(&engine, &format!("{i}{j}"), &[("a", a), ("b", b)]);
                }
            }
            for one in words {
                for two in words {
                    for add in [
                        |o: SearchOptions| o.with_scores().highlight(),
                        |o: SearchOptions| o.with_scores().highlight().verbatim(),
                    ] {
                        let options = add(SearchOptions::new().limit(0, 100));
                        let query = format!("@a|b:({one} {two})");
                        let asked = text(&format!("{one} {two}"), &["a", "b"]);
                        assert_eq!(
                            whole(&typed(&engine, "i", "", &options.clone().text(asked))),
                            whole(&typed(&engine, "i", &query, &options)),
                            "{query} on {first} and {second}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn search_options_work_with_filters_and_text() {
    let engine = goods();
    let both = ["category", "description"];
    let typed_part = SearchOptions::new()
        .filters(vec![tag("brand", &["x"]), range("price", "0", "100")])
        .text(text("running shoes", &both));
    let query = "@brand:{x} @price:[0 100] @category|description:(running shoes)";
    let new = SearchOptions::new;
    // `typed_part` comes first or last: the order of the calls does not matter.
    type Add = fn(SearchOptions) -> SearchOptions;
    let options: [(&str, Add); 13] = [
        ("limit", |o| o.limit(1, 1)),
        ("sort_by", |o| {
            o.sort_by("price", Order::Desc).with_sort_keys()
        }),
        ("return_fields", |o| o.return_fields(&["title"])),
        ("no_content", |o| o.no_content()),
        ("with_scores", |o| o.with_scores()),
        ("explain_score", |o| o.explain_score()),
        ("highlight", |o| o.highlight()),
        ("highlight_with", |o| {
            o.highlight_with(Highlight {
                fields: vec!["description".to_owned()],
                open: "[".to_owned(),
                close: "]".to_owned(),
            })
        }),
        ("summarize", |o| o.summarize().highlight()),
        ("verbatim", |o| o.verbatim().highlight()),
        ("in_fields", |o| o.in_fields(&["description"])),
        ("in_keys", |o| o.in_keys(&["3", "7"])),
        ("filter", |o| o.filter("price", "(20", "60")),
    ];
    for (name, add) in options {
        let by_type = typed(&engine, "goods", "", &add(typed_part.clone()));
        assert!(!by_type.documents.is_empty(), "{name}");
        assert_eq!(
            whole(&by_type),
            whole(&typed(&engine, "goods", query, &add(new()))),
            "{name}"
        );
    }
    let marked = typed(
        &engine,
        "goods",
        "",
        &typed_part.clone().highlight().in_keys(&["6"]),
    );
    let description = marked.documents[0]
        .fields
        .iter()
        .find(|(name, _)| name == b"description")
        .unwrap();
    assert_eq!(description.1, b"he <b>runs</b> in abc <b>shoes</b>");
    // Read without stems, the words are marked without them.
    let standard = new().text(text_by("standard", "shoes", &both)).highlight();
    let page = typed(&engine, "goods", "", &standard.in_keys(&["6"]));
    assert!(page.documents[0]
        .fields
        .contains(&(b"category".to_vec(), b"abc abc <b>shoes</b>".to_vec())));

    // As with the query string: `slop` orders plain words only, and one term needs no order.
    for options in [new().slop(1), new().in_order()] {
        let near = options.clone().text(text("running shoes", &both));
        assert!(failure(&engine, "goods", "", &near).contains("not supported"));
        assert!(failure(
            &engine,
            "goods",
            "@category|description:(running shoes)",
            &options
        )
        .contains("not supported"));
        let one = options.text(text("abc", &["title"]));
        assert_eq!(matching(&engine, "goods", one), ["3"]);
    }
}

#[test]
fn a_highlight_marks_what_a_text_finds_in_a_custom_field() {
    let grams = AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 3, max: 3 },
        filters: vec![Filter::Lowercase],
    };
    let engine = analyzed("grams", Some(grams), &["the Search of a seat"]);
    let show = |options: SearchOptions| {
        let page = typed(&engine, "i", "", &options.highlight());
        String::from_utf8(page.documents[0].fields[0].1.clone()).unwrap()
    };
    let new = SearchOptions::new;
    assert_eq!(
        show(new().text(text("sear", &["t"]))),
        "the <b>Search</b> of a seat"
    );
    assert_eq!(
        show(new().text(text_by("standard", "sea", &["t"]))),
        "the <b>Search</b> of a <b>seat</b>"
    );
    assert_eq!(
        show(new().filters(vec![tag("t", &["arch"])])),
        "the <b>Search</b> of a seat"
    );
}

#[test]
fn slop_and_in_order_count_the_words_each_field_reads() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("note"))
                .field(IndexField::text("sku").analyzer("keyword")),
        )
        .unwrap();
    put(&engine, "1", &[("note", "a hat that is red")]);
    put(&engine, "2", &[("note", "a red-hat"), ("sku", "red-hat")]);
    let new = SearchOptions::new;
    for near in [new().slop(0).in_order(), new().slop(0), new().in_order()] {
        let ask = |text: TextQuery| near.clone().text(text);
        // Two words of `note`, however they are written.
        for asked in [
            text("red hat", &["note"]),
            text("red-hat", &["note"]),
            text("red-hat", &["note", "sku"]),
            text("red-hat", &[]),
            text_by("standard", "red-hat", &["sku"]),
        ] {
            let error = failure(&engine, "i", "", &ask(asked.clone()));
            assert!(error.contains("slop or in_order"), "{asked:?}: {error}");
        }
        // One word needs no order: for `keyword`, and without its punctuation for `english`.
        for (asked, found) in [
            (text("red-hat", &["sku"]), vec!["2"]),
            (text_by("keyword", "red-hat", &["note", "sku"]), vec!["2"]),
            (text("(red)", &["note"]), vec!["1", "2"]),
            (text("- red", &["note"]), vec!["1", "2"]),
        ] {
            assert_eq!(
                matching(&engine, "i", ask(asked.clone())),
                found,
                "{asked:?}"
            );
        }
    }
}

/// The fields of the index in [`a_text_equals_the_query_string_with_in_fields`], and whether each
/// splits a word at its punctuation.
const READERS: [(&str, bool); 4] = [
    ("title", true),
    ("body", true),
    ("sku", false),
    ("code", false),
];

/// The query string that asks for `word` in the fields `named` as a text does when `in_fields`
/// leaves the fields `left`; `None` when the text asks for nothing.
fn equal_query(word: &str, named: &[&str], left: &[&str]) -> Option<String> {
    // The word for a field that splits it, and for one that reads it as written.
    let (split, written) = match word {
        "#" => ("\\#", "\\#"),
        "the," => ("the", "the\\,"),
        "red-hat" => ("red hat", "red\\-hat"),
        word => (word, word),
    };
    let (splitting, whole): (Vec<&str>, Vec<&str>) = named
        .iter()
        .partition(|name| READERS.contains(&(**name, true)));
    let reads = |fields: &[&str]| left.is_empty() || fields.iter().any(|f| left.contains(f));
    let splits = !splitting.is_empty() && reads(&splitting);
    let writes = !whole.is_empty() && reads(&whole);
    // A field that splits `#` reads no word in it, and finds a stopword in `the,`: a text leaves
    // that out for the other fields too.
    if splits && !left.is_empty() && (word == "#" || (word == "the," && writes)) {
        return None;
    }
    let all = named.join("|");
    Some(match (splits, writes) {
        (true, true) if split != written => format!(
            "(@{}:({split}) | @{}:({written}))",
            splitting.join("|"),
            whole.join("|")
        ),
        (true, _) => format!("@{all}:({split})"),
        _ => format!("@{all}:({written})"),
    })
}

#[test]
fn a_text_equals_the_query_string_with_in_fields() {
    let engine = engine();
    let code = AnalyzerDef {
        tokenizer: Tokenizer::RegexSplit {
            pattern: "[ _]+".to_owned(),
        },
        filters: vec![Filter::Lowercase],
    };
    engine
        .create_index(
            &IndexDefinition::new("i")
                .analyzer("code", code)
                .field(IndexField::tag("brand"))
                .field(IndexField::text("title"))
                .field(IndexField::text("body").analyzer("standard"))
                .field(IndexField::text("sku").analyzer("keyword"))
                .field(IndexField::text("code").analyzer("code")),
        )
        .unwrap();
    let values = ["the", "red", "runs", "#", "the,", "red-hat", "the red runs"];
    for (field, _) in READERS {
        for value in values {
            let key = format!("{field}:{value}");
            put(&engine, &key, &[("brand", "x"), (field, value)]);
        }
    }
    let subsets: Vec<Vec<&str>> = (0..16)
        .map(|bits| {
            let chosen = READERS.iter().enumerate();
            chosen
                .filter(|(i, _)| bits & (1 << i) != 0)
                .map(|(_, (name, _))| *name)
                .collect()
        })
        .collect();
    let texts = [
        "the", "The", "red", "running", "#", "the,", "red-hat", "the red", "the #", "# red",
    ];
    for named in &subsets {
        // A text that names no field looks in all of them.
        let looked = if named.is_empty() {
            &subsets[15]
        } else {
            named
        };
        for only in &subsets {
            // An empty `in_fields` is none.
            let kept = |name: &&str| only.is_empty() || only.contains(name);
            let left: Vec<&str> = looked.iter().copied().filter(kept).collect();
            for words in texts {
                let mut query = "@brand:{x}".to_owned();
                for word in words.split(' ') {
                    if let Some(equal) = equal_query(word, looked, &left) {
                        query = format!("{query} {equal}");
                    }
                }
                let mut asked = vec![text(words, named)];
                // The analyzer of the only field, named by the text, changes nothing.
                match named.as_slice() {
                    ["title"] => asked.push(text_by("english", words, named)),
                    ["body"] => asked.push(text_by("standard", words, named)),
                    ["sku"] => asked.push(text_by("keyword", words, named)),
                    _ => {}
                }
                for dialect in [1, 2] {
                    let options = SearchOptions::new()
                        .limit(0, 100)
                        .dialect(dialect)
                        .with_scores()
                        .in_fields(only);
                    let by_query = whole(&typed(&engine, "i", &query, &options));
                    for asked in &asked {
                        let options = options
                            .clone()
                            .filters(vec![tag("brand", &["x"])])
                            .text(asked.clone());
                        assert_eq!(
                            whole(&typed(&engine, "i", "", &options)),
                            by_query,
                            "{asked:?} in_fields {only:?}: {query}"
                        );
                    }
                }
            }
        }
    }

    // What some of them find.
    let find = |words: &str, fields: &[&str], only: &str| {
        let brand = SearchOptions::new().filters(vec![tag("brand", &["x"])]);
        let options = brand.text(text(words, fields)).in_fields(&[only]);
        typed(&engine, "i", "", &options.limit(0, 100))
    };
    let all = (READERS.len() * values.len()) as u64;
    // `sku` keeps stopwords, and `title` does not count when `in_fields` leaves it out.
    assert_eq!(keys(&find("the", &["title", "sku"], "sku")), ["sku:the"]);
    assert_eq!(find("the", &["title", "sku"], "title").total, all);
    // With no field left a stopword is left out, and any other word finds nothing.
    for (words, total) in [("the", all), ("#", 0), ("red", 0), ("red-hat", 0)] {
        assert_eq!(find(words, &["sku"], "title").total, total, "{words}");
    }
    for (words, total) in [("the,", all), ("#", 0), ("red", 0)] {
        assert_eq!(find(words, &["title"], "sku").total, total, "{words}");
    }
    assert_eq!(find("the,", &["sku"], "title").total, 0);
}

#[test]
fn a_stem_is_looked_for_only_in_fields_that_have_stems() {
    let words = |filters| AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters,
    };
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .analyzer("plain", words(vec![Filter::Lowercase]))
                .analyzer(
                    "stemmed",
                    words(vec![Filter::Lowercase, Filter::EnglishStem]),
                )
                .field(IndexField::text("sku").analyzer("keyword"))
                .field(IndexField::text("plain").analyzer("plain"))
                .field(IndexField::text("bare").no_stem())
                .field(IndexField::text("stemmed").analyzer("stemmed"))
                .field(IndexField::text("title")),
        )
        .unwrap();
    let fields = ["sku", "plain", "bare", "stemmed", "title"];
    for field in fields {
        put(&engine, &format!("{field}:run"), &[(field, "runs")]);
        // A value that is written as a stem is stored; a `\` keeps the `+` in a word.
        let escape = if field == "sku" { "" } else { "\\" };
        for stem in ["run", "this"] {
            let value = format!("{escape}+{stem}");
            put(&engine, &format!("{field}:+{stem}"), &[(field, &value)]);
        }
    }
    let find = |asked: TextQuery| matching(&engine, "i", SearchOptions::new().text(asked));
    let none = Vec::<String>::new();
    // The filters drop `this` after its stem was made: only the stem `+this` is left.
    let stem_only = AnalyzerRef::Inline(words(vec![
        Filter::Lowercase,
        Filter::EnglishStem,
        Filter::EnglishStopwords,
    ]));
    let this = |field: &str| TextQuery {
        analyzer: Some(stem_only.clone()),
        ..text("this", &[field])
    };
    for field in ["sku", "plain", "bare"] {
        assert_eq!(
            find(text_by("english", "running", &[field])),
            none,
            "{field}"
        );
        assert_eq!(find(this(field)), none, "{field}");
        // The word as written is still found.
        let runs = [format!("{field}:run")];
        assert_eq!(find(text_by("english", "runs", &[field])), runs);
    }
    // Where stems are stored, a stem cannot be told from a word written like one.
    for field in ["stemmed", "title"] {
        assert_eq!(
            find(text_by("english", "running", &[field])),
            [format!("{field}:+run"), format!("{field}:run")]
        );
        assert_eq!(find(this(field)), [format!("{field}:+this")]);
    }
}

#[test]
fn a_text_may_use_an_analyzer_of_another_index() {
    let prefixes = AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 2, max: 4 },
        filters: vec![Filter::Lowercase],
    };
    let engine = analyzed("prefixes", Some(prefixes), &["Search engines", "sea", "se"]);
    // `other` knows a `prefixes` of its own, which keeps the case and makes one term of a word.
    engine
        .create_index(
            &IndexDefinition::new("other")
                .prefix("other:")
                .analyzer(
                    "prefixes",
                    AnalyzerDef {
                        tokenizer: Tokenizer::Standard,
                        filters: vec![],
                    },
                )
                .field(IndexField::text("t").analyzer("prefixes")),
        )
        .unwrap();
    engine.add_alias("now", "i").unwrap();
    engine.add_alias("then", "other").unwrap();
    let find = |searched: &str, of: &str, words: &str| {
        let asked = TextQuery {
            analyzer: Some(AnalyzerRef::Index {
                index: of.to_owned(),
                name: "prefixes".to_owned(),
            }),
            ..text(words, &["t"])
        };
        matching(&engine, searched, SearchOptions::new().text(asked))
    };
    let none = Vec::<String>::new();
    for searched in ["i", "now"] {
        for own in ["i", "now"] {
            assert_eq!(find(searched, own, "SEARCH"), ["d:1"], "{searched} {own}");
        }
        for other in ["other", "then"] {
            assert_eq!(find(searched, other, "search"), none, "{searched} {other}");
            assert_eq!(find(searched, other, "SEA"), none, "{searched} {other}");
            assert_eq!(
                find(searched, other, "sea"),
                ["d:1", "d:2"],
                "{searched} {other}"
            );
        }
    }
}

// ---- Page tokens ----

/// An engine with `words` (a text field) and `plain` (none), the same 23 hashes in each: prices and
/// words repeat, and some hashes have no price.
fn paged_indexes() -> Rations {
    let engine = engine();
    fill_paged(&engine);
    engine
}

/// Creates the indexes of [`paged_indexes`] in `engine` and stores their hashes.
fn fill_paged(engine: &Rations) {
    for (index, titled) in [
        ("words", IndexField::text("title")),
        ("plain", IndexField::tag("title")),
    ] {
        engine
            .create_index(
                &IndexDefinition::new(index)
                    .prefix(&format!("{index}:"))
                    .field(titled)
                    .field(IndexField::tag("cat").sortable())
                    .field(IndexField::numeric("price").sortable()),
            )
            .unwrap();
        for i in 0..23 {
            put_paged(engine, index, &format!("{:02}", i * 7 % 23), i);
        }
    }
}

/// Stores the hash `key` of [`paged_indexes`] with the values of number `i`.
fn put_paged(engine: &Rations, index: &str, key: &str, i: usize) {
    let title = ["red", "red shoe", "red red hat", "blue redder shoe"][i % 4];
    let (cat, price) = (["a", "b", "c"][i % 3], (i % 5).to_string());
    let mut fields = vec![("title", title), ("cat", cat)];
    if !i.is_multiple_of(6) {
        fields.push(("price", &price));
    }
    put(engine, &format!("{index}:{key}"), &fields);
}

/// The pages of `size` that follow one another by token, the last one included. `between` runs
/// after each page.
fn pages(
    engine: &Rations,
    index: &str,
    query: &str,
    options: &SearchOptions,
    size: usize,
    mut between: impl FnMut(usize),
) -> Vec<SearchResult> {
    let options = options.clone().limit(0, size);
    let mut pages = vec![typed(
        engine,
        index,
        query,
        &options.clone().with_page_token(),
    )];
    while let Some(token) = pages.last().and_then(|page| page.page_token.clone()) {
        between(pages.len());
        assert!(pages.len() < 100, "{query} {options:?} does not end");
        // The token goes out and comes back as bytes.
        let token = PageToken::from_bytes(token.as_bytes()).unwrap();
        pages.push(typed(engine, index, query, &options.clone().after(&token)));
    }
    pages
}

fn all_keys(pages: &[SearchResult]) -> Vec<String> {
    pages.iter().flat_map(keys).collect()
}

/// The error of a search that must be refused as an invalid argument.
fn refused(engine: &Rations, index: &str, query: &str, options: &SearchOptions) -> String {
    match engine.search(index, query, options) {
        Err(Error::InvalidArgument(text)) => text,
        other => panic!("{query} {options:?}: {other:?}"),
    }
}

#[test]
fn a_page_token_continues_after_the_last_row() {
    let engine = paged_indexes();
    let new = SearchOptions::new;
    let conditions = [
        ("*", new()),
        ("@cat:{a | b}", new().filter("price", "1", "+inf")),
        ("", new().filters(vec![tag("cat", &["b", "c"])])),
        ("@cat:{$t}", new().params(&[("t", "a")]).dialect(2)),
        (
            "red | shoe",
            new().in_keys(&["words:01", "words:02", "words:07"]),
        ),
        ("red shoe", new().slop(2).in_order()),
        (
            "re*",
            new().verbatim().in_fields(&["title"]).language("english"),
        ),
        ("", new().text(text("red", &["title"]))),
        ("", new().text(text_by("standard", "shoe", &[]))),
        ("@cat:{none}", new()),
    ];
    let sorted = |sort: usize, options: SearchOptions| match sort {
        0 => options,
        1 => options.sort_by("price", Order::Asc),
        2 => options.sort_by("price", Order::Desc),
        3 => options.sort_by("cat", Order::Asc),
        _ => options.sort_by("cat", Order::Desc).with_scores(),
    };
    for (index, conditions) in [("words", &conditions[..]), ("plain", &conditions[..3])] {
        for (query, condition) in conditions {
            for sort in 0..5 {
                let options = sorted(sort, condition.clone());
                let whole = typed(&engine, index, query, &options.clone().limit(0, 100));
                let mut want = keys(&whole);
                if index == "plain" && sort == 0 {
                    // No order of its own: by key.
                    want.sort();
                }
                for size in [1, 2, 5, 30] {
                    let pages = pages(&engine, index, query, &options, size, |_| ());
                    let what = format!("{index} {query} {options:?} by {size}");
                    assert_eq!(all_keys(&pages), want, "{what}");
                    assert!(pages.iter().all(|p| p.total == whole.total), "{what}");
                }
            }
        }
    }
}

/// Hashes added, changed and deleted between the pages neither repeat nor hide one that did not
/// change, and the later pages are scored as the first.
#[test]
fn writes_between_token_pages_do_not_shift_them() {
    let sorted = SearchOptions::new().sort_by("price", Order::Asc);
    for (index, query, options) in [
        ("plain", "*", SearchOptions::new()),
        ("plain", "*", sorted.clone()),
        ("words", "red", sorted),
        ("words", "red", SearchOptions::new().with_scores()),
        ("words", "re*", SearchOptions::new().with_scores()),
    ] {
        let engine = paged_indexes();
        let before = typed(&engine, index, query, &options.clone().limit(0, 100));
        // Written over and over, so not counted: every other of the hashes found.
        let touched: Vec<String> = keys(&before).into_iter().step_by(2).collect();
        let pages = pages(&engine, index, query, &options, 3, |page| {
            for (i, key) in touched.iter().enumerate() {
                if (i + page).is_multiple_of(3) {
                    engine.delete(key);
                } else {
                    put_paged(&engine, index, key.split_once(':').unwrap().1, i + page);
                }
            }
            for i in 0..4 {
                put_paged(&engine, index, &format!("new{page}-{i}"), i);
            }
        });
        let steady = |list: Vec<String>| -> Vec<String> {
            let known = |key: &String| !touched.contains(key) && !key.contains("new");
            list.into_iter().filter(known).collect()
        };
        let (mut got, mut want) = (steady(all_keys(&pages)), steady(keys(&before)));
        if options == SearchOptions::new() {
            want.sort();
        }
        assert_eq!(got, want, "{index} {query} {options:?}");
        got.dedup();
        assert_eq!(got.len(), want.len());
        // The score of a hash that did not change is that of the first page.
        for document in pages.iter().flat_map(|page| &page.documents) {
            if let Some(old) = before.documents.iter().find(|d| d.key == document.key) {
                if want.contains(&old.key) {
                    assert_eq!(document.score, old.score, "{}", old.key);
                }
            }
        }
    }
}

#[test]
fn the_last_page_has_no_token() {
    let engine = paged_indexes();
    let sorted = SearchOptions::new().sort_by("price", Order::Asc);
    for (index, options) in [
        ("plain", SearchOptions::new()),
        ("plain", sorted.clone()),
        ("words", sorted),
        ("words", SearchOptions::new()),
    ] {
        let sizes = |size: usize| -> Vec<usize> {
            pages(&engine, index, "*", &options, size, |_| ())
                .iter()
                .map(|page| page.documents.len())
                .collect()
        };
        // Short; empty after a full last page; more than there is; nothing asked for.
        assert_eq!(sizes(10), [10, 10, 3]);
        assert_eq!(sizes(23), [23, 0]);
        assert_eq!(sizes(24), [23]);
        assert_eq!(sizes(0), [0]);
        // Without the option there is none, full page or not.
        for size in [10, 23, 24, 0] {
            let page = typed(&engine, index, "*", &options.clone().limit(0, size));
            assert_eq!(page.page_token, None);
        }
    }
}

#[test]
fn a_page_token_belongs_to_its_search() {
    let engine = paged_indexes();
    engine.add_alias("now", "words").unwrap();
    let new = SearchOptions::new;
    let token_of = |index: &str, query: &str, options: &SearchOptions| {
        let page = typed(
            &engine,
            index,
            query,
            &options.clone().limit(0, 2).with_page_token(),
        );
        page.page_token.expect("a full page")
    };
    let base = || new().sort_by("price", Order::Asc);
    let token = token_of("words", "red", &base());

    // Another query, sort or option that chooses the documents.
    let two = new().sort_by("price", Order::Desc);
    let mut others = vec![
        ("blue", base()),
        ("red", new()),
        ("red", two),
        ("red", new().sort_by("cat", Order::Asc)),
    ];
    others.extend(
        [
            base().verbatim(),
            base().dialect(2),
            base().in_keys(&["words:01"]),
            base().in_fields(&["title"]),
            base().filter("price", "1", "2"),
            base().filters(vec![tag("cat", &["a"])]),
            base().text(text("shoe", &[])),
            base().slop(1),
            base().in_order(),
            base().language("english"),
            base().scorer("BM25STD"),
            base().params(&[("a", "1")]),
        ]
        .map(|options| ("red", options)),
    );
    for (query, options) in others {
        let error = refused(&engine, "words", query, &options.after(&token));
        assert!(error.contains("another search"), "{error}");
    }

    // Another index, also behind the same alias.
    let error = refused(&engine, "plain", "red", &base().after(&token));
    assert!(error.contains("another index"), "{error}");
    let through_alias = token_of("now", "red", &base());
    assert_eq!(through_alias, token, "a token names the index");
    typed(&engine, "now", "red", &base().after(&token));
    typed(&engine, "words", "red", &base().after(&through_alias));
    engine.update_alias("now", "plain").unwrap();
    let error = refused(&engine, "now", "red", &base().after(&through_alias));
    assert!(error.contains("another index"), "{error}");

    // With an offset; the first page may have one.
    let error = refused(&engine, "words", "red", &base().limit(1, 2).after(&token));
    assert!(error.contains("offset"), "{error}");
    let jumped = base().limit(2, 2).with_page_token();
    let jumped = typed(&engine, "words", "red", &jumped).page_token.unwrap();
    assert_eq!(
        keys(&typed(
            &engine,
            "words",
            "red",
            &base().after(&jumped).limit(0, 2)
        )),
        keys(&typed(&engine, "words", "red", &base().limit(4, 2)))
    );

    // Damaged, for a sort, a score and a key.
    for token in [
        token.clone(),
        token_of("words", "red", &new()),
        token_of("plain", "*", &new()),
    ] {
        let bytes = token.as_bytes();
        let is_refused =
            |bytes: &[u8]| matches!(PageToken::from_bytes(bytes), Err(Error::InvalidArgument(_)));
        assert!((0..bytes.len()).all(|end| is_refused(&bytes[..end])));
        assert!(is_refused(&[bytes, b"x"].concat()));
        for at in 0..bytes.len() {
            let mut bad = bytes.to_vec();
            bad[at] ^= 0x10;
            assert!(is_refused(&bad), "byte {at}");
        }
    }
}

/// The arguments count one by one: bytes moved from one to the next, and values that read like the
/// name of an option that may change, are another search.
#[test]
fn a_page_token_tells_arguments_apart() {
    let engine = engine();
    let index = IndexDefinition::new("ix").field(IndexField::text("title"));
    engine.create_index(&index).unwrap();
    for key in ["a", "ab", "bc", "c", "d", "LIMIT", "TIMEOUT"] {
        put(&engine, key, &[("title", "limit timeout red")]);
    }
    let new = || SearchOptions::new().limit(0, 1);
    let params = |value: &str| new().params(&[("p", value)]).dialect(2);
    let first = |query: &str, options: &SearchOptions| {
        let page = typed(&engine, "ix", query, &options.clone().with_page_token());
        page.page_token.expect("a full page")
    };
    for ((query, options), (other_query, other)) in [
        (
            ("red", new().in_keys(&["ab", "c"])),
            ("red", new().in_keys(&["a", "bc"])),
        ),
        (("LIMIT", new()), ("TIMEOUT", new())),
        (("LIMIT", new()), ("red", new())),
        (
            ("red", new().in_keys(&["LIMIT", "a"])),
            ("red", new().in_keys(&["TIMEOUT", "a"])),
        ),
        (
            ("@title:{$p}", params("LIMIT")),
            ("@title:{$p}", params("TIMEOUT")),
        ),
    ] {
        let what = format!("{query} {options:?}");
        let token = first(query, &options);
        let next = typed(&engine, "ix", query, &options.clone().after(&token));
        assert_eq!(next.documents.len(), 1, "{what}");
        let error = refused(&engine, "ix", other_query, &other.clone().after(&token));
        assert!(error.contains("another search"), "{what}: {error}");
        let token = first(other_query, &other);
        let error = refused(&engine, "ix", query, &options.after(&token));
        assert!(error.contains("another search"), "{what}: {error}");
    }
}

/// A field added between two pages changes every score, so the token is refused and does not end
/// the pages early. An engine with the same definition takes the token.
#[test]
fn a_page_token_ends_with_the_definition_of_its_index() {
    let engines = [paged_indexes(), paged_indexes()];
    let sorted = SearchOptions::new().sort_by("price", Order::Asc);
    for (index, query, options) in [
        ("words", "red", SearchOptions::new()),
        ("words", "red", sorted),
        ("plain", "*", SearchOptions::new()),
    ] {
        let first = options.clone().limit(0, 3).with_page_token();
        let token = typed(&engines[0], index, query, &first).page_token.unwrap();
        let next = options.clone().limit(0, 3).after(&token);
        let [here, there] = engines.each_ref().map(|e| typed(e, index, query, &next));
        assert_eq!(whole(&here), whole(&there), "{index} {options:?}");
        assert_eq!(here.documents.len(), 3);

        let altered = paged_indexes();
        altered
            .alter_index(index, &[IndexField::text("body")])
            .unwrap();
        let error = refused(&altered, index, query, &next);
        assert!(error.contains("definition of the index"), "{error}");
        // The pages that start after the change go on to the end.
        let all = typed(&altered, index, query, &options.clone().limit(0, 100));
        let pages = pages(&altered, index, query, &options, 3, |_| ());
        assert_eq!(all_keys(&pages).len() as u64, all.total);
    }
}

/// Hashes that expire between two pages, the last one of the page included, are neither shown nor
/// counted, and hide no other.
#[test]
fn hashes_that_expire_between_token_pages_hide_no_other() {
    for (index, query, options) in [
        ("plain", "*", SearchOptions::new()),
        (
            "words",
            "red",
            SearchOptions::new().sort_by("price", Order::Asc),
        ),
        ("words", "red", SearchOptions::new()),
        ("words", "re*", SearchOptions::new()),
    ] {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000)));
        let engine = Rations::new(Config {
            clock: clock.clone(),
            expiry_tick: Duration::from_secs(3600),
            ..Config::default()
        });
        fill_paged(&engine);
        let ttl = Duration::from_secs(10);
        let first = options.clone().limit(0, 4).with_page_token();
        let first = typed(&engine, index, query, &first);
        let everything = options.clone().limit(0, 100).with_page_token();
        let all = keys(&typed(&engine, index, query, &everything));
        assert_eq!(keys(&first), all[..4]);
        // One seen, the last of the page, and two still to come.
        let gone = [1, 3, 4, 6].map(|i| all[i].clone());
        for key in &gone {
            assert!(engine.expire(key, ttl), "{key}");
        }
        clock.advance(ttl);
        let token = first.page_token.unwrap();
        let rest = typed(
            &engine,
            index,
            query,
            &options.clone().limit(0, 100).after(&token),
        );
        let mut want = all[4..].to_vec();
        want.retain(|key| !gone.contains(key));
        assert_eq!(keys(&rest), want, "{index} {query} {options:?}");
        assert_eq!(rest.total as usize, all.len() - gone.len());
    }
}

#[test]
fn the_page_size_may_change_between_pages() {
    let engine = paged_indexes();
    for (index, base) in [
        ("words", SearchOptions::new()),
        ("words", SearchOptions::new().sort_by("price", Order::Desc)),
        ("plain", SearchOptions::new()),
    ] {
        let first = typed(
            &engine,
            index,
            "*",
            &base.clone().limit(0, 4).no_content().with_page_token(),
        );
        let token = first.page_token.as_ref().unwrap();
        let after = |options: SearchOptions| typed(&engine, index, "*", &options.after(token));
        let want = keys(&after(base.clone().limit(0, 9)));
        assert_eq!(want.len(), 9);
        for options in [
            base.clone().return_fields(&["cat"]),
            base.clone().return_as("cat", "c"),
            base.clone().with_scores(),
            base.clone().explain_score().with_sort_keys(),
            base.clone().timeout_ms(100),
        ] {
            let page = after(options.clone().limit(0, 3));
            assert_eq!(keys(&page), want[..3], "{options:?}");
            // Its token continues in turn, with yet another size.
            let next = base.clone().after(page.page_token.as_ref().unwrap());
            assert_eq!(
                keys(&typed(&engine, index, "*", &next.limit(0, 6))),
                want[3..]
            );
        }
    }
    // Summaries and highlights only change what is shown.
    let first = SearchOptions::new().limit(0, 2).with_page_token();
    let token = typed(&engine, "words", "red", &first).page_token.unwrap();
    let plain = SearchOptions::new().after(&token);
    let marked = plain.clone().summarize().highlight();
    let marked = typed(&engine, "words", "red", &marked);
    assert_eq!(keys(&marked), keys(&typed(&engine, "words", "red", &plain)));
    let title = &marked.documents[0]
        .fields
        .iter()
        .find(|(n, _)| n == b"title");
    let title = String::from_utf8_lossy(&title.unwrap().1).into_owned();
    assert!(title.contains("<b>red</b>"), "{title}");
}

/// A page after a token weighs the words of its summaries as a page asked for with an offset does,
/// also when the first page showed none: a pattern weighs each of the words that it finds.
#[test]
fn a_summary_after_a_token_is_that_of_the_same_row_by_offset() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("ps")
                .prefix("p:")
                .field(IndexField::text("title"))
                .field(IndexField::text("body")),
        )
        .unwrap();
    // `fox` is in every body, `forest` in two: the fragment with `forest` weighs more.
    let filler: Vec<String> = (0..60).map(|i| format!("w{i}")).collect();
    let long = format!("one fox two {} three forest end", filler.join(" "));
    for i in 0..20 {
        let (title, body) = if i < 2 {
            ("foo", long.as_str())
        } else {
            ("dog", "fox")
        };
        put(
            &engine,
            &format!("p:{i:02}"),
            &[("title", title), ("body", body)],
        );
    }
    let query = "@title:fo* @body:fo*";
    let summarized = SearchOptions::new()
        .return_fields(&["body"])
        .summarize_with(Summarize {
            frags: Some(1),
            len: Some(4),
            ..Default::default()
        });
    let first = SearchOptions::new().limit(0, 1).with_page_token();
    let first = typed(&engine, "ps", query, &first);
    assert_eq!(keys(&first), ["p:00"]);
    let token = first.page_token.unwrap();
    let after = summarized.clone().limit(0, 1).after(&token);
    let mut after = typed(&engine, "ps", query, &after);
    assert!(after.page_token.take().is_some());
    let by_offset = typed(&engine, "ps", query, &summarized.limit(1, 1));
    assert_eq!(keys(&after), ["p:01"]);
    assert_eq!(whole(&after), whole(&by_offset));
    let shown = String::from_utf8_lossy(&after.documents[0].fields[0].1).into_owned();
    assert!(shown.contains("forest"), "{shown}");
}

/// An index whose text has languages and a custom analyzer, beside fields named like options.
fn analyzed_index(max: u32) -> Rations {
    let engine = engine();
    let grams = AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 2, max },
        filters: vec![Filter::Lowercase],
    };
    let index = IndexDefinition::new("i")
        .analyzer("grams", grams)
        .field(IndexField::text("text").languages(&[("en", "english"), ("es", "standard")]))
        .field(IndexField::text("weight").analyzer("grams"))
        .field(IndexField::numeric("sortable").sortable());
    engine.create_index(&index).unwrap();
    for i in 0..17 {
        let en = ["running shoes", "shoe", "red shoes shoes", "a hat"][i % 4];
        let es = ["shoes para correr", "zapato"][i % 2];
        let number = (i % 3).to_string();
        put(
            &engine,
            &format!("{:02}", i * 5 % 17),
            &[
                ("text.en", en),
                ("text.es", es),
                ("weight", ["redwood", "woodland oak"][i % 2]),
                ("sortable", &number),
            ],
        );
    }
    engine
}

#[test]
fn page_tokens_work_with_languages_and_analyzers() {
    let engine = analyzed_index(3);
    let new = SearchOptions::new;
    let shoes = |language: Option<&str>| {
        new().text(TextQuery {
            language: language.map(str::to_owned),
            ..text("shoes", &["text"])
        })
    };
    let by = |analyzer: AnalyzerRef, words: &str, field: &str| {
        new().text(TextQuery {
            analyzer: Some(analyzer),
            ..text(words, &[field])
        })
    };
    let own = |max| {
        AnalyzerRef::Inline(AnalyzerDef {
            tokenizer: Tokenizer::Ngram { min: 2, max },
            filters: vec![Filter::Lowercase],
        })
    };
    let standard = || AnalyzerRef::Builtin("standard".to_owned());
    for (query, options) in [
        ("", shoes(None)),
        ("", shoes(Some("en"))),
        ("", shoes(Some("es"))),
        ("@text:shoes", new()),
        ("shoes", new().in_fields(&["text"])),
        ("@weight:wood", new()),
        ("", by(own(3), "wood", "weight")),
        ("", by(standard(), "shoes", "text")),
    ] {
        for options in [
            options.clone().with_scores(),
            options.sort_by("sortable", Order::Desc),
        ] {
            let all = typed(&engine, "i", query, &options.clone().limit(0, 100));
            assert!(all.total > 3, "{query} {options:?}");
            let pages = pages(&engine, "i", query, &options, 3, |_| ());
            let rows: Vec<_> = pages.iter().flat_map(|page| &page.documents).collect();
            let want: Vec<_> = all.documents.iter().collect();
            assert_eq!(format!("{rows:?}"), format!("{want:?}"), "{query}");
        }
    }

    // The language and the analyzer of the text choose the documents, so they may not change.
    let first = |engine: &Rations, options: &SearchOptions| {
        let page = options.clone().limit(0, 2).with_page_token();
        typed(engine, "i", "", &page).page_token.unwrap()
    };
    let searches = [
        shoes(None),
        shoes(Some("en")),
        shoes(Some("es")),
        by(standard(), "shoes", "text"),
        by(own(2), "shoes", "text"),
        by(own(3), "shoes", "text"),
    ];
    for (i, made) in searches[..4].iter().enumerate() {
        let token = first(&engine, made);
        for (j, given) in searches.iter().enumerate().filter(|(j, _)| *j != i) {
            let error = refused(&engine, "i", "", &given.clone().after(&token));
            assert!(error.contains("another search"), "{i} {j}: {error}");
        }
    }

    // So does the definition of an analyzer that the index names.
    let token = first(&engine, &searches[0]);
    let error = refused(
        &analyzed_index(4),
        "i",
        "",
        &searches[0].clone().after(&token),
    );
    assert!(error.contains("definition of the index"), "{error}");
}

/// The index of the language case: `description` in English and Spanish, and a brand.
fn two_languages() -> Rations {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::tag("brand"))
                .field(
                    IndexField::text("description")
                        .sortable()
                        .languages(&[("en", "english"), ("es", "standard")]),
                ),
        )
        .unwrap();
    put(
        &engine,
        "1",
        &[
            ("brand", "acme"),
            ("description.en", "running shoes"),
            ("description.es", "zapatillas para correr"),
        ],
    );
    put(
        &engine,
        "2",
        &[("brand", "acme"), ("description.es", "shoes para correr")],
    );
    engine
}

/// The text `words` in `description`, in the version of `language`.
fn in_language(words: &str, language: Option<&str>) -> SearchOptions {
    SearchOptions::new().text(TextQuery {
        language: language.map(str::to_owned),
        ..text(words, &["description"])
    })
}

#[test]
fn a_language_picks_one_version_of_a_field() {
    let engine = two_languages();
    let find = |words, language| matching(&engine, "i", in_language(words, language));
    assert_eq!(find("shoes", Some("en")), ["1"]);
    assert_eq!(find("shoes", Some("es")), ["2"]);
    assert_eq!(find("shoes", None), ["1", "2"]);
    // Each version has its own analyzer: only the English one has stems.
    assert_eq!(find("shoe", Some("en")), ["1"]);
    assert_eq!(find("shoe", Some("es")), Vec::<String>::new());
    // Without fields the whole index is searched, in that language.
    let anywhere = |language: &str| {
        let asked = TextQuery {
            language: Some(language.to_owned()),
            ..text("shoes", &[])
        };
        matching(&engine, "i", SearchOptions::new().text(asked))
    };
    assert_eq!(anywhere("en"), ["1"]);
    assert_eq!(anywhere("es"), ["2"]);
    // The field without a language is stored and not indexed.
    put(&engine, "3", &[("description", "shoes")]);
    assert_eq!(find("shoes", None), ["1", "2"]);
}

#[test]
fn a_missing_version_never_matches() {
    let engine = two_languages();
    // A record without any version, too.
    put(&engine, "3", &[("brand", "acme")]);
    let acme = || in_language("x", None).filters(vec![tag("brand", &["acme"])]);
    let find = |query: &str, words: &str, language: Option<&str>, options: SearchOptions| {
        let asked = TextQuery {
            language: language.map(str::to_owned),
            ..text(words, &["description"])
        };
        let mut found = keys(&typed(&engine, "i", query, &options.text(asked)));
        found.sort();
        found
    };
    let none = Vec::<String>::new();
    for words in ["para", "correr", "zapatillas"] {
        assert_eq!(find("", words, Some("en"), acme()), none, "{words}");
        assert_eq!(find("*", words, Some("en"), acme()), none, "{words}");
    }
    // A text whose words are all stopwords leaves nothing to look for, but still the language.
    assert_eq!(find("", "the", Some("en"), acme()), ["1"]);
    assert_eq!(find("*", "the", Some("en"), SearchOptions::new()), ["1"]);
    assert_eq!(find("", "the", Some("es"), acme()), ["1", "2"]);
    assert_eq!(find("", "the", None, acme()), ["1", "2", "3"]);
    // Alone it finds nothing, as without a language.
    assert_eq!(find("", "the", Some("en"), SearchOptions::new()), none);
}

#[test]
fn an_undeclared_language_is_refused() {
    let engine = two_languages();
    engine
        .alter_index("i", &[IndexField::text("title")])
        .unwrap();
    let refused = |query: &str, options: SearchOptions| {
        let error = failure(&engine, "i", query, &options);
        assert!(error.contains("`fr`"), "{error}");
        error
    };
    let fr = |fields: &[&str]| {
        SearchOptions::new().text(TextQuery {
            language: Some("fr".to_owned()),
            ..text("shoes", fields)
        })
    };
    for error in [
        refused("", fr(&["description"])),
        refused("", fr(&["title", "description"]).no_content()).replace("declares no", "en, es"),
        refused("", fr(&[])),
        refused("@description.fr:(shoes)", SearchOptions::new()),
        refused("@description.fr:(shoes)", SearchOptions::new().dialect(2)),
        refused("-@description.fr:{shoes}", SearchOptions::new()),
        refused("@title|description.fr:(shoes)", SearchOptions::new()),
        refused(
            "ismissing(@description.fr)",
            SearchOptions::new().dialect(2),
        ),
        refused(
            "shoes",
            SearchOptions::new().sort_by("description.fr", Order::Asc),
        ),
        refused("shoes", SearchOptions::new().in_fields(&["description.fr"])),
        refused(
            "",
            SearchOptions::new().filters(vec![tag("description.fr", &["shoes"])]),
        ),
        refused(
            "",
            SearchOptions::new().text(text("a", &["description.fr"])),
        ),
    ] {
        assert!(error.contains("en, es"), "{error}");
    }
    // A code is not the name of a language, and a field without languages has none.
    let error = failure(&engine, "i", "", &in_language("shoes", Some("english")));
    assert!(error.contains("en, es"), "{error}");
    let en = SearchOptions::new().text(TextQuery {
        language: Some("en".to_owned()),
        ..text("shoes", &["title"])
    });
    let error = failure(&engine, "i", "", &en);
    assert!(error.contains("declares no languages"), "{error}");
    // One version is one language.
    let version = |language: &str| {
        SearchOptions::new().text(TextQuery {
            language: Some(language.to_owned()),
            ..text("shoes", &["description.en"])
        })
    };
    assert_eq!(matching(&engine, "i", version("en")), ["1"]);
    assert!(failure(&engine, "i", "", &version("es")).contains("languages are en"));
    // The language of the stems is another option, and says so.
    let error = failure(&engine, "i", "shoes", &SearchOptions::new().language("es"));
    assert!(error.contains("`language` of the text"), "{error}");
}

#[test]
fn the_query_string_reaches_a_version_by_its_full_name() {
    let engine = two_languages();
    let shown = || SearchOptions::new().with_scores().highlight();
    let string = |query: &str, dialect| {
        let options = shown().dialect(dialect);
        whole(&typed(&engine, "i", query, &options))
    };
    let by_text = |words: &str, language| {
        let options = in_language(words, language).with_scores().highlight();
        whole(&typed(&engine, "i", "", &options))
    };
    for dialect in [1, 2] {
        for words in ["shoes", "running shoe", "correr", "para correr", "none"] {
            for (field, language) in [
                ("description.en", Some("en")),
                (r"description\.en", Some("en")),
                ("description.es", Some("es")),
                ("description", None),
                ("description.en|description.es", None),
            ] {
                assert_eq!(
                    string(&format!("@{field}:({words})"), dialect),
                    by_text(words, language),
                    "{field} {words} {dialect}"
                );
            }
        }
        let find = |query: &str| {
            let options = SearchOptions::new().dialect(dialect);
            let mut found = keys(&typed(&engine, "i", query, &options));
            found.sort();
            found
        };
        // Text of other fields and languages does not count, as in the typed search.
        let mixed = english_with(&SPANISH);
        for words in ["shoes", "running shoes", "coat"] {
            let query = format!("@description.en:({words})");
            let options = SearchOptions::new().dialect(dialect);
            let by_language = ranked(&mixed, "", in_language(words, Some("en")));
            assert!(!by_language.is_empty());
            assert_eq!(ranked(&mixed, &query, options), by_language, "{query}");
            // A typed text may give the full name, too.
            let by_name = SearchOptions::new().text(text(words, &["description.en"]));
            assert_eq!(ranked(&mixed, "", by_name), by_language, "{words}");
        }
        // Every kind of term, the dot in the name only.
        assert_eq!(find("@description.en:shoes"), ["1"]);
        assert_eq!(find("@description.es:sho*"), ["2"]);
        assert_eq!(find("@description.en:{shoes}"), ["1"]);
        assert_eq!(find("@description:{shoes}"), ["1", "2"]);
        assert_eq!(find("@description.es:\"para correr\""), ["1", "2"]);
        assert_eq!(find("@description.es:%zapatilla%"), ["1"]);
        assert_eq!(find("@brand:{acme} -@description.en:shoes"), ["2"]);
        assert_eq!(
            find("(@description.en:running) | @description.es:shoes"),
            ["1", "2"]
        );
        assert_eq!(find("running.shoes"), ["1"]);
    }
}

/// Three records with English text and a title, and Spanish text as `spanish` gives it by key.
fn english_with(spanish: &[(&str, &str)]) -> Rations {
    let engine = engine();
    let languages = [("en", "english"), ("es", "standard")];
    let index = IndexDefinition::new("i")
        .field(IndexField::text("title"))
        .field(IndexField::text("description").languages(&languages));
    engine.create_index(&index).unwrap();
    for (key, title, english) in [
        ("1", "hat", "running shoes"),
        ("2", "red hat", "red shoes for running in the rain"),
        ("3", "shoes", "a coat"),
    ] {
        put(
            &engine,
            key,
            &[("title", title), ("description.en", english)],
        );
    }
    for (key, text) in spanish {
        put(&engine, key, &[("description.es", *text)]);
    }
    engine
}

/// The keys and scores of a search, in order.
fn ranked(engine: &Rations, query: &str, options: SearchOptions) -> Vec<(String, f64)> {
    let found = typed(engine, "i", query, &options.with_scores());
    let scores = found.documents.iter().map(|d| d.score.unwrap());
    keys(&found).into_iter().zip(scores).collect()
}

const SPANISH: [(&str, &str); 4] = [
    (
        "1",
        "unas zapatillas muy largas para correr todos los dias por la playa",
    ),
    ("2", "shoes shoes shoes"),
    ("3", "running shoes"),
    ("4", "shoes running rain rojo"),
];

#[test]
fn a_language_scores_by_its_own_text() {
    let (alone, mixed) = (english_with(&[]), english_with(&SPANISH));
    for words in ["shoes", "running shoes", "rain", "coat"] {
        let asked = || in_language(words, Some("en"));
        let expected = ranked(&alone, "", asked());
        assert!(!expected.is_empty(), "{words}");
        assert_eq!(ranked(&mixed, "", asked()), expected, "{words}");
        // Next to the whole index, and with every text field that has the language.
        assert_eq!(ranked(&mixed, "*", asked()), expected, "{words}");
        let anywhere = SearchOptions::new().text(TextQuery {
            language: Some("en".to_owned()),
            ..text(words, &[])
        });
        assert_eq!(ranked(&mixed, "", anywhere), expected, "{words}");
    }
    // A field that the search does not look in does not count either.
    put(&mixed, "1", &[("title", "a much longer title about shoes")]);
    let asked = || in_language("shoes", Some("en"));
    assert_eq!(ranked(&mixed, "", asked()), ranked(&alone, "", asked()));
}

#[test]
fn a_field_that_only_a_negation_looks_in_does_not_count() {
    let mixed = english_with(&SPANISH);
    let asked = || in_language("shoes", Some("en"));
    let expected = ranked(&mixed, "", asked());
    assert!(!expected.is_empty());
    assert_eq!(ranked(&mixed, "-@title:coat", asked()), expected);
}

#[test]
fn only_a_word_looked_for_in_a_version_chooses_its_language() {
    let mixed = english_with(&SPANISH);
    let score = |query: &str| ranked(&mixed, query, SearchOptions::new().dialect(2));
    for (nested, equal) in [
        ("@description.en:(@title:hat)", "@title:hat"),
        (
            "@description.en:(@description.en:{shoes})",
            "@description.en:{shoes}",
        ),
        (
            "@description.en:(@description.es:shoes)",
            "@description.es:shoes",
        ),
        ("@description.en:(@description:shoes)", "@description:shoes"),
    ] {
        let expected = score(equal);
        assert!(!expected.is_empty(), "{equal}");
        assert_eq!(score(nested), expected, "{nested}");
    }
    // The one in Spanish scores the same as the text in that language.
    let spanish = ranked(&mixed, "", in_language("shoes", Some("es")));
    assert_eq!(score("@description.en:(@description.es:shoes)"), spanish);
    // A version that `in_fields` leaves out is not looked in.
    let title = SearchOptions::new().dialect(2).in_fields(&["title"]);
    assert_eq!(
        ranked(&mixed, "@title|description.en:(hat)", title),
        score("@title:hat")
    );
}

#[test]
fn a_query_string_next_to_a_language_keeps_other_versions_out() {
    let (alone, mixed) = (english_with(&[]), english_with(&SPANISH));
    let asked = || in_language("shoes", Some("en"));
    for query in [
        "shoes",
        "running",
        "sho*",
        "hat",
        "@title:hat",
        "red | coat",
        "\"running shoes\"",
        "hat -coat",
    ] {
        let expected = ranked(&alone, query, asked());
        assert!(!expected.is_empty(), "{query}");
        assert_eq!(ranked(&mixed, query, asked()), expected, "{query}");
        // The same as the query string alone.
        let string = format!("({query}) @description.en:(shoes)");
        let options = SearchOptions::new().dialect(2);
        assert_eq!(ranked(&mixed, &string, options), expected, "{string}");
    }
    // A record that a part finds by its Spanish text only keeps the score of its English text.
    let text_only = ranked(&mixed, "", asked());
    let one = |rows: &[(String, f64)]| rows.iter().find(|(key, _)| key == "1").unwrap().1;
    for query in ["@description.es:playa", "@description.es:{playa}"] {
        let found = ranked(&mixed, query, asked());
        assert_eq!(found, [("1".to_owned(), one(&text_only))], "{query}");
    }
}

#[test]
fn highlight_works_on_a_language_version() {
    let engine = two_languages();
    let field = |found: &SearchResult, at: usize, name: &str| {
        let fields = &found.documents[at].fields;
        let value = fields.iter().find(|(n, _)| n == name.as_bytes());
        value.map(|(_, value)| String::from_utf8(value.clone()).unwrap())
    };
    let some = |value: &str| Some(value.to_owned());
    let only = |fields: &[&str]| Highlight {
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..Highlight::default()
    };
    let found = typed(
        &engine,
        "i",
        "",
        &in_language("shoe", Some("en")).highlight_with(only(&["description.en"])),
    );
    assert_eq!(found.total, 1);
    assert_eq!(
        field(&found, 0, "description.en"),
        some("running <b>shoes</b>")
    );
    // The name of the field is all its versions, in a highlight, a summary and what is returned.
    let sorted = || in_language("shoes correr", None).sort_by("description.es", Order::Asc);
    let summary = Summarize {
        fields: vec!["description".to_owned()],
        len: Some(1),
        ..Summarize::default()
    };
    for options in [sorted(), sorted().return_fields(&["description"])] {
        let found = typed(
            &engine,
            "i",
            "",
            &options.clone().highlight_with(only(&["description"])),
        );
        assert_eq!(keys(&found), ["2", "1"], "in the order of the Spanish text");
        assert_eq!(
            field(&found, 0, "description.es"),
            some("<b>shoes</b> para <b>correr</b>")
        );
        assert_eq!(
            field(&found, 1, "description.en"),
            some("running <b>shoes</b>")
        );
        assert_eq!(
            field(&found, 1, "description.es"),
            some("zapatillas para <b>correr</b>")
        );
        let cut = typed(&engine, "i", "", &options.summarize_with(summary.clone()));
        assert_ne!(field(&cut, 1, "description.en"), some("running shoes"));
    }
    // A sort needs one version; the records without it come last.
    let by_en = |order| in_language("shoes", None).sort_by("description.en", order);
    for order in [Order::Asc, Order::Desc] {
        assert_eq!(keys(&typed(&engine, "i", "", &by_en(order))), ["1", "2"]);
    }
    // A version in another language marks none of the words looked for in this one.
    let both = [
        ("description.en", "red shoes"),
        ("description.es", "shoes rojos"),
    ];
    put(&engine, "3", &both);
    for (language, en, es) in [
        ("en", "red <b>shoes</b>", "shoes rojos"),
        ("es", "red shoes", "<b>shoes</b> rojos"),
    ] {
        let options = in_language("shoes", Some(language)).highlight();
        let found = typed(&engine, "i", "", &options.in_keys(&["3"]));
        assert_eq!(field(&found, 0, "description.en"), some(en));
        assert_eq!(field(&found, 0, "description.es"), some(es));
    }
}

// ---- By key prefix ----

/// An index over `item:*`.
fn over_items(name: &str) -> IndexDefinition {
    IndexDefinition::new(name).prefix("item:")
}

/// Everything that a result shows but the token.
fn shown(result: &SearchResult) -> String {
    format!("{} {} {:?}", result.index, result.total, result.documents)
}

#[test]
fn a_search_by_prefix_answers_like_its_index() {
    let engine = shop();
    let cats = over_items("cats").priority(1);
    engine
        .create_index(&cats.field(IndexField::tag("cat")))
        .unwrap();
    let plain = SearchOptions::new();
    // Every option, so that a new one is not forgotten where the index is picked.
    let every = SearchOptions::new()
        .limit(0, 3)
        .sort_by("price", Order::Desc)
        .return_fields(&["title", "cat"])
        .with_scores()
        .explain_score()
        .with_sort_keys()
        .scorer("BM25STD")
        .in_fields(&["title"])
        .in_keys(&["item:1", "item:2", "item:3"])
        .filter("price", "1", "100")
        .filters(vec![FieldFilter::Range {
            field: "stock".to_owned(),
            min: "0".to_owned(),
            max: "9".to_owned(),
        }])
        .params(&[("c", "shoes")])
        .dialect(2)
        .verbatim()
        .summarize_with(Summarize {
            fields: vec!["title".to_owned()],
            frags: Some(1),
            len: Some(3),
            separator: Some("|".to_owned()),
        })
        .highlight()
        .language("english")
        .timeout_ms(1000)
        .with_page_token();
    let near = SearchOptions::new().slop(1).in_order().no_content();
    let text = SearchOptions::new().return_as("cat", "c").text(TextQuery {
        words: "red".to_owned(),
        fields: vec!["title".to_owned()],
        analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())),
        language: None,
    });
    for (index, query, options) in [
        ("cats", "@cat:{shoes}", &plain),
        ("shop", "red", &plain),
        ("shop", "@cat:{$c} running", &every),
        ("shop", "running shoes", &near),
        ("shop", "", &text),
    ] {
        let found = engine.search_prefix("item:", query, options).unwrap();
        assert!(found.total > 0, "{query}");
        assert_eq!(found.index, index, "{query}");
        let named = engine.search(index, query, options).unwrap();
        assert_eq!(shown(&found), shown(&named));
        assert_eq!(found.page_token, named.page_token);
    }
    engine.add_alias("store", "shop").unwrap();
    assert_eq!(engine.search("store", "*", &plain).unwrap().index, "shop");
}

#[test]
fn a_highlight_or_summary_does_not_limit_the_index_of_a_prefix() {
    let engine = engine();
    let short = IndexField::text("long_name").alias("short");
    for index in [
        over_items("a").field(IndexField::tag("x")),
        over_items("b").field(IndexField::tag("x")).field(short),
    ] {
        engine.create_index(&index).unwrap();
    }
    let long = "red shoes ".repeat(40);
    put(&engine, "item:1", &[("x", "red"), ("long_name", &long)]);
    let plain = SearchOptions::new();
    let fields = vec!["short".to_owned()];
    let highlight = plain.clone().highlight_with(Highlight {
        fields: fields.clone(),
        ..Highlight::default()
    });
    let summarize = plain.clone().summarize_with(Summarize {
        fields,
        ..Summarize::default()
    });
    let search = |options: &SearchOptions| {
        let found = engine.search_prefix("item:", "@x:{red}", options).unwrap();
        assert_eq!((found.index.as_str(), found.total), ("a", 1));
        shown(&found)
    };
    let unmarked = search(&plain);
    assert_eq!(search(&highlight), unmarked);
    assert_eq!(search(&summarize), unmarked);
    // Of a hash field that is no text field of the index, a summary is the start.
    let start = plain.clone().summarize_with(Summarize {
        fields: vec!["long_name".to_owned()],
        ..Summarize::default()
    });
    assert!(search(&start).len() < unmarked.len());
}

#[test]
fn a_search_by_prefix_looks_in_every_language() {
    let engine = engine();
    let text = |languages: &[(&str, &str)]| IndexField::text("text").languages(languages);
    let en = over_items("en")
        .priority(1)
        .field(text(&[("en", "english")]));
    engine.create_index(&en).unwrap();
    engine
        .create_index(&over_items("late").field(text(&[("en", "english")])))
        .unwrap();
    put(&engine, "item:1", &[("text.en", "red shoes")]);
    put(&engine, "item:2", &[("text.es", "red de pesca")]);
    let search = |query: &str| {
        let found = engine
            .search_prefix("item:", query, &SearchOptions::new())
            .unwrap();
        (found.index, found.total)
    };
    assert_eq!(search("red"), ("en".to_owned(), 1));
    // The version that `alter_index` adds counts from then on.
    engine
        .alter_index("late", &[text(&[("es", "standard")])])
        .unwrap();
    for query in ["red", "@text:red"] {
        assert_eq!(search(query), ("late".to_owned(), 2), "{query}");
    }
    assert_eq!(search("@text.en:red"), ("en".to_owned(), 1));
}

#[test]
fn a_new_index_does_not_break_paging() {
    let engine = shop();
    let options = SearchOptions::new()
        .sort_by("price", Order::Asc)
        .limit(0, 2)
        .no_content()
        .with_page_token();
    let mut page = engine.search_prefix("item:", "*", &options).unwrap();
    let better = over_items("better").priority(9);
    engine
        .create_index(&better.field(IndexField::numeric("price")))
        .unwrap();
    let first = engine.search_prefix("item:", "*", &options).unwrap();
    assert_eq!(first.index, "better");
    let mut found = Vec::new();
    loop {
        assert_eq!(page.index, "shop");
        found.extend(keys(&page));
        let Some(token) = &page.page_token else { break };
        let next = options.clone().after(token);
        page = engine.search_prefix("item:", "*", &next).unwrap();
    }
    assert_eq!(
        found,
        ["item:3", "item:4", "item:2", "item:1", "item:5", "item:6"]
    );
    // Without its index a token is of no use.
    let next = options.clone().after(&first.page_token.unwrap());
    engine.drop_index("better", false).unwrap();
    let error = engine.search_prefix("item:", "*", &next).unwrap_err();
    assert!(error.to_string().contains("first page"), "{error}");
}

#[test]
fn a_prefix_without_a_covering_index_is_an_error() {
    let engine = shop();
    let error = |prefix: &str, query: &str| {
        engine
            .search_prefix(prefix, query, &SearchOptions::new())
            .unwrap_err()
            .to_string()
    };
    for prefix in ["", "item", "item:1", "other:"] {
        let error = error(prefix, "*");
        assert!(error.contains("no such index"), "{error}");
        assert!(error.contains(&format!("`{prefix}`")), "{error}");
    }
    assert_eq!(
        error("item:", "@color:{red} @cat:{hats}"),
        "no index over the key prefix `item:` has `color`"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Every index that has the fields of a search gives the same documents, and a search by prefix
    /// gives them if there is one.
    #[test]
    fn every_covering_index_gives_the_same_documents(
        rows in prop::collection::vec((0u8..3, 0u8..5, prop::option::of(0u8..3)), 1..30),
        indexes in prop::collection::vec((0u8..8, -1i32..2), 1..5),
        cat in 0u8..3,
        low in 0u8..5,
        sort_by_size in any::<bool>(),
    ) {
        let engine = engine();
        for (i, (held, priority)) in indexes.iter().enumerate() {
            let mut index = over_items(&format!("i{i}"))
                .priority(*priority)
                .field(IndexField::tag("other"));
            for (bit, field) in [
                IndexField::tag("cat"),
                IndexField::numeric("price"),
                IndexField::numeric("size").sortable(),
            ].into_iter().enumerate() {
                if held & (1 << bit) != 0 {
                    index = index.field(field);
                }
            }
            engine.create_index(&index).unwrap();
        }
        for (i, (cat, price, size)) in rows.iter().enumerate() {
            let (cat, price) = (format!("c{cat}"), price.to_string());
            let mut fields = vec![("cat", cat.as_str()), ("price", price.as_str())];
            let size = size.map(|size| size.to_string());
            fields.extend(size.as_deref().map(|size| ("size", size)));
            put(&engine, &format!("item:{i:02}"), &fields);
        }
        let sort = if sort_by_size { "size" } else { "price" };
        let options = SearchOptions::new()
            .filter("price", &low.to_string(), "+inf")
            .sort_by(sort, Order::Asc)
            .limit(0, 100);
        let query = format!("@cat:{{c{cat}}}");
        let needed = if sort_by_size { 0b111 } else { 0b011 };
        let matching = rows.iter().filter(|(c, p, _)| *c == cat && *p >= low).count();
        let picked = engine.search_prefix("item:", &query, &options);
        let mut covering = 0;
        for (i, (held, _)) in indexes.iter().enumerate() {
            if held & needed == needed {
                covering += 1;
                let named = engine.search(&format!("i{i}"), &query, &options).unwrap();
                let picked = picked.as_ref().unwrap();
                prop_assert_eq!(named.total, matching as u64);
                prop_assert_eq!(keys(&named), keys(picked));
            }
        }
        prop_assert_eq!(picked.is_ok(), covering > 0);
    }
}

/// The names that the random calls use: fields of some of [`lone_indexes`], a hash field behind an
/// alias, a field that no index has, and the score.
const NAMES: [&str; 11] = [
    "cat",
    "price",
    "title",
    "body",
    "text",
    "text.en",
    "text.fr",
    "short",
    "long_name",
    "nope",
    "__score",
];

/// Indexes that read the same names in different ways, each the only one over its prefix `<i>:`,
/// and the same hashes under every prefix.
fn lone_indexes() -> (Rations, usize) {
    let tag = IndexField::tag;
    let words = IndexField::text;
    let number = IndexField::numeric;
    let languages = [("en", "english"), ("es", "standard")];
    let shapes = [
        vec![tag("cat"), number("price"), words("title"), words("body")],
        vec![
            tag("cat").sortable().index_empty().index_missing(),
            number("price").sortable().index_missing(),
            words("title").sortable().index_empty().index_missing(),
            words("text").sortable().languages(&languages),
            tag("long_name").alias("short").sortable(),
        ],
        vec![
            words("cat").sortable(),
            tag("price").sortable(),
            tag("title").index_empty(),
            words("text"),
            number("long_name").alias("short").sortable(),
        ],
        vec![
            tag("cat").case_sensitive().sortable().unf(),
            number("price").no_index().sortable(),
            words("title").no_index(),
            words("long_name").alias("short"),
        ],
        vec![tag("cat"), number("price").sortable()],
    ];
    let engine = engine();
    for (i, fields) in shapes.iter().enumerate() {
        let index = IndexDefinition::new(&format!("i{i}")).prefix(&format!("{i}:"));
        let index = fields.iter().cloned().fold(index, IndexDefinition::field);
        engine.create_index(&index).unwrap();
        for (key, cat, price, title) in [
            ("a", "red", "10", "red hat"),
            ("b", "Red,blue", "9", "Blue shoes"),
            ("c", "", "100", "the red shoes run"),
            ("d", " ", "-1", ""),
            ("e", "blue", "9.5", "hat"),
        ] {
            let fields = [
                ("cat", cat),
                ("price", price),
                ("title", title),
                ("body", "a red coat"),
                ("text", "red text"),
                ("text.en", "running shoes"),
                ("text.es", "red de pesca"),
                ("long_name", price),
            ];
            put(&engine, &format!("{i}:{key}"), &fields);
        }
        put(&engine, &format!("{i}:f"), &[("other", "1")]);
    }
    (engine, shapes.len())
}

/// A query on the field `name`, or on none.
fn lone_query(kind: usize, name: &str) -> String {
    match kind {
        0..=2 => "*".to_owned(),
        3 => "red".to_owned(),
        4 => "\"red hat\"".to_owned(),
        5 => format!("@{name}:{{red}}"),
        6 => format!("@{name}:{{r*}}"),
        7 => format!("@{name}:[1 50]"),
        8 => format!("@{name}:red"),
        9 => format!("@{name}:(red | \"red hat\")"),
        10 => format!("-@{name}:{{red | blue}}"),
        11 => format!("@{name}:{{\"\"}}"),
        12 => format!("ismissing(@{name})"),
        13 => format!("@{name}|title:red"),
        14 => format!("@{name}:{{\" \"}}"),
        15 => format!("@{name}:{{w'*'}}"),
        _ => format!("(@{name}:[(9 +inf]) | shoes"),
    }
}

/// Whether the choice may refuse a call that the index `def` answers by its name: `error` names a
/// field that the index does not have or cannot search that way, where it finds nothing. `searched`:
/// the names that the call looks in, as no other may be missing. `empty`: the call looks for the
/// empty value of a field.
fn documented(error: &str, def: &rations::index::IndexDef, searched: &[&str], empty: bool) -> bool {
    let quoted: Vec<&str> = error.split('`').skip(1).step_by(2).collect();
    let named = |name: &str| {
        def.attributes
            .iter()
            .filter(|a| a.alias == name || a.field_name() == name)
            .collect::<Vec<_>>()
    };
    if error.starts_with("no index over the key prefix") {
        // The first is the prefix.
        return quoted[1..].iter().all(|name| {
            let named = named(name);
            named.iter().all(|a| a.noindex) && (!named.is_empty() || searched.contains(name))
        });
    }
    let Some((_, what)) = error.split_once("cannot be searched for ") else {
        return false;
    };
    let field = quoted.first().map(|name| named(name)).unwrap_or_default();
    let is = |kind: Kind| field.iter().all(|a| a.kind == kind);
    !field.is_empty()
        && match what {
            "a range of numbers" => !is(Kind::Numeric),
            "words" => !is(Kind::Text),
            "an empty text" => !is(Kind::Text),
            "a tag" => is(Kind::Numeric),
            "a pattern of a tag" => !is(Kind::Tag),
            "an empty value" => empty && field.iter().all(|a| !a.indexempty),
            _ => false,
        }
}

/// The option `kind` of a search, for the field `name`.
fn lone_option(options: SearchOptions, kind: usize, name: &str) -> SearchOptions {
    let tags = |values: &[&str]| {
        vec![FieldFilter::Tag {
            field: name.to_owned(),
            values: values.iter().map(|v| (*v).to_owned()).collect(),
        }]
    };
    let words = |fields: &[&str], language: Option<&str>| TextQuery {
        language: language.map(str::to_owned),
        ..text("red shoes", fields)
    };
    match kind {
        0 | 1 => options.sort_by(name, Order::Desc),
        2 => options.limit(0, 3),
        3 => options.return_fields(&["cat", name]),
        4 => options.return_as(name, "title"),
        5 => options.with_scores(),
        6 => options.filter(name, "5", "50"),
        7 => options.filters(tags(&["red", " "])),
        8 => options.filters(tags(&["red", "blue"])),
        9 => options.filters(tags(&[""])),
        10 => options.in_fields(&["title", name]),
        11 => options.in_fields(&[name]),
        12 => options.highlight_with(Highlight {
            fields: vec![name.to_owned()],
            ..Highlight::default()
        }),
        13 => options.text(words(&[name], None)),
        14 => options.text(words(&[], None)),
        15 => options.text(words(&["text"], Some("en"))),
        16 => options.text(words(&[], Some("en"))),
        17 => options.with_sort_keys().verbatim(),
        _ => options
            .no_content()
            .in_keys(&["0:a", "1:a", "1:b", "2:b", "3:e"]),
    }
}

/// The step or option `kind` of an aggregation, for the field `name`.
fn lone_step(options: AggregateOptions, kind: usize, name: &str) -> AggregateOptions {
    match kind {
        0 => options.sort_by(&[(name, Order::Desc)], None),
        1 => options.sort_by(&[("__score", Order::Desc)], None),
        2 => options.sort_by(&[("__score", Order::Desc), (name, Order::Asc)], Some(3)),
        3 | 4 => options.limit(0, 3),
        5 | 6 => options.add_scores(),
        7 => options.load(&["cat", name]),
        8 => options.load_as(name, "price"),
        9 => options.load_as("price", name),
        10 => options.load_all(),
        11 => options.apply(&format!("@{name}"), "n"),
        12 => options.apply("1", name),
        13 => options.filter(&format!("@{name} > 9")),
        14 => options.group_by(&[name], &[Reduce::count().alias("price")]),
        15 => options.group_by(
            &["cat"],
            &[Reduce::new("MAX", &[&format!("@{name}")]).alias(name)],
        ),
        16 => options.in_fields(&[name]),
        _ => options.verbatim(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(800))]

    /// What an index answers by its name, a call by prefix answers the same if it is the only one:
    /// every search and aggregation with its words in any order, but for the documented refusals.
    #[test]
    fn a_lone_index_answers_by_prefix_what_it_answers_by_name(
        query in (0usize..17, prop::sample::select(&NAMES[..])),
        dialect in 1u8..5,
        words in prop::collection::vec((0usize..19, prop::sample::select(&NAMES[..])), 0..5),
    ) {
        static LONE: std::sync::LazyLock<(Rations, usize)> = std::sync::LazyLock::new(lone_indexes);
        let (engine, count) = &*LONE;
        let search = words.iter().fold(SearchOptions::new().dialect(dialect), |options, (kind, name)| {
            lone_option(options, *kind, name)
        });
        let steps = words.iter().fold(AggregateOptions::new().dialect(dialect), |options, (kind, name)| {
            lone_step(options, *kind, name)
        });
        let (kind, name) = query;
        let query = lone_query(kind, name);
        let empty_query = matches!(kind, 11 | 14);
        // The names that the query looks in, and those that the options of `kinds` do.
        let searched = |kinds: &[usize]| -> Vec<&str> {
            let options = words.iter().filter(|(kind, _)| kinds.contains(kind));
            let in_query = (kind >= 5).then_some(name);
            let title = kind == 13 || kinds.contains(&10) && words.iter().any(|(kind, _)| *kind == 10);
            let names = options.map(|(_, name)| *name).chain(in_query);
            names.chain(title.then_some("title")).collect()
        };
        for i in 0..*count {
            let (index, prefix) = (format!("i{i}"), format!("{i}:"));
            let def = engine.definition(&index).unwrap();
            if let Ok(named) = engine.search(&index, &query, &search) {
                // A text of only spaces is not empty.
                let empty = empty_query || words.iter().any(|(kind, name)| match kind {
                    7 => def.attributes.iter().any(|a| a.alias == *name && a.kind == Kind::Tag),
                    9 => true,
                    _ => false,
                });
                match engine.search_prefix(&prefix, &query, &search) {
                    Ok(found) => prop_assert_eq!(shown(&found), shown(&named)),
                    Err(e) => prop_assert!(
                        documented(&e.to_string(), &def, &searched(&[6, 10, 11]), empty),
                        "{index} {query} {search:?}: {e}"
                    ),
                }
            }
            if let Ok(named) = engine.aggregate(&index, &query, &steps) {
                match engine.aggregate_prefix(&prefix, &query, &steps) {
                    Ok(found) => prop_assert_eq!(format!("{found:?}"), format!("{named:?}")),
                    Err(e) => prop_assert!(
                        documented(&e.to_string(), &def, &searched(&[16]), empty_query),
                        "{index} {query} {steps:?}: {e}"
                    ),
                }
            }
        }
    }
}

#[test]
fn a_tag_query_on_a_text_index_lists_by_key() {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("title"))
        .field(IndexField::tag("cat"));
    engine.create_index(&index).unwrap();
    // Written out of order, with keys whose byte order is not that of their numbers or letters.
    let mut expected = Vec::new();
    for i in (0..60).rev() {
        let key = format!("{}{i}", ["k", "K", "é"][i % 3]);
        let cat = ["a", "b"][usize::from(i % 4 == 0)];
        put(&engine, &key, &[("title", "red red shoe"), ("cat", cat)]);
        if cat == "a" {
            expected.push(key);
        }
    }
    expected.sort();
    let base = SearchOptions::new().with_scores();
    let search = |options: &SearchOptions| engine.search("i", "@cat:{a}", options).unwrap();

    let all = search(&base.clone().explain_score().limit(0, 100));
    assert_eq!(keys(&all), expected);
    for found in &all.documents {
        assert_eq!(found.score, Some(0.0));
        let explain = found.explanation.as_ref().unwrap();
        assert_eq!(
            explain.text,
            "Final BM25 : words BM25 0.00 * document score 1.00"
        );
        assert_eq!(explain.children.len(), 1);
        assert_eq!(explain.children[0].text, "Irrelevant token -> score is 0");
    }

    let offsets = (0..expected.len()).step_by(7);
    let paged: Vec<String> = offsets
        .flat_map(|offset| {
            let page = search(&base.clone().limit(offset, 7));
            assert_eq!(page.total, expected.len() as u64);
            keys(&page)
        })
        .collect();
    assert_eq!(paged, expected);

    let options = base.limit(0, 7);
    let mut page = search(&options.clone().with_page_token());
    let mut paged = keys(&page);
    while let Some(token) = &page.page_token {
        page = search(&options.clone().after(token));
        assert_eq!(page.total, expected.len() as u64);
        paged.extend(keys(&page));
    }
    assert_eq!(paged, expected);
}

// ---- Synonym groups ----

/// An index `i` over `d:*` with `fields`, one hash `d:<n>` of `name` per value, from 1, and the
/// synonym groups `groups`.
fn synonyms(
    engine: Rations,
    fields: &[IndexField],
    values: &[&[(&str, &str)]],
    groups: &[&[&str]],
) -> Rations {
    let index = fields
        .iter()
        .fold(IndexDefinition::new("i"), |index, f| index.field(f.clone()));
    engine.create_index(&index).unwrap();
    for (n, value) in values.iter().enumerate() {
        put(&engine, &format!("d:{}", n + 1), value);
    }
    for (n, words) in groups.iter().enumerate() {
        engine
            .set_synonym_group("i", &n.to_string(), words)
            .unwrap();
    }
    engine
}

/// [`synonyms`] with one text field `t` of `analyzer`.
fn synonym_values(analyzer: &str, values: &[&str], groups: &[&[&str]]) -> Rations {
    let fields: Vec<[(&str, &str); 1]> = values.iter().map(|v| [("t", *v)]).collect();
    let values: Vec<&[(&str, &str)]> = fields.iter().map(|v| v.as_slice()).collect();
    let field = IndexField::text("t").analyzer(analyzer);
    synonyms(engine(), &[field], &values, groups)
}

/// The numbers of the documents the option `text` finds in the index `i`.
fn text_numbers(engine: &Rations, words: &str) -> Vec<usize> {
    let options = SearchOptions::new()
        .no_content()
        .limit(0, 100)
        .text(TextQuery {
            words: words.to_owned(),
            ..TextQuery::default()
        });
    let page = engine.search("i", "", &options).unwrap();
    let mut found: Vec<usize> = keys(&page)
        .iter()
        .map(|key| key.trim_start_matches("d:").parse().unwrap())
        .collect();
    found.sort_unstable();
    found
}

#[test]
fn a_word_finds_the_documents_with_its_synonyms() {
    let values = ["a red car", "a red auto", "a red boat"];
    let engine = synonym_values("english", &values, &[&["car", "auto"]]);
    let other = IndexDefinition::new("other").field(IndexField::text("t"));
    engine.create_index(&other).unwrap();
    for query in ["car", "auto", "@t:car", "@t:(auto)", "(car)"] {
        assert_eq!(numbers(&engine, query), [1, 2], "{query}");
    }
    assert_eq!(numbers(&engine, "red -car"), [3]);
    assert_eq!(numbers(&engine, "boat"), [3]);
    assert_eq!(numbers(&engine, "red"), [1, 2, 3]);
    let found = engine
        .search("other", "car", &SearchOptions::new())
        .unwrap();
    assert_eq!(found.total, 1, "another index has no groups");
}

#[test]
fn synonyms_apply_to_plain_words_only() {
    let fields = [IndexField::text("t"), IndexField::tag("c")];
    let values: [&[(&str, &str)]; 2] = [
        &[("t", "the car park"), ("c", "car")],
        &[("t", "the auto park"), ("c", "auto")],
    ];
    let engine = synonyms(engine(), &fields, &values, &[&["car", "auto", "the"]]);
    assert_eq!(numbers(&engine, "car"), [1, 2]);
    assert_eq!(text_numbers(&engine, "car park"), [1, 2]);
    for query in [
        "\"car park\"",
        "\"car\"",
        "ca*",
        "*ar",
        "*ca*",
        "%car%",
        "@c:{car}",
        "@t:{car}",
    ] {
        assert_eq!(numbers(&engine, query), [1], "{query}");
    }
    // A member that is a stopword is left out, as a typed one is.
    assert_eq!(numbers(&engine, "auto"), [1, 2]);
    assert!(numbers(&engine, "the").is_empty());

    let search = |query: &str, options: SearchOptions| engine.search("i", query, &options);
    let verbatim = search("car", SearchOptions::new().verbatim()).unwrap();
    assert_eq!(verbatim.total, 1);
    // One word with `slop` is read as usual; more words cannot say "one of these".
    assert_eq!(
        search("car", SearchOptions::new().slop(0)).unwrap().total,
        2
    );
    for options in [
        SearchOptions::new().slop(0),
        SearchOptions::new().in_order(),
    ] {
        let error = search("car park", options).unwrap_err().to_string();
        assert!(error.contains("`car`, which has synonyms"), "{error}");
    }
    let plain = search("park the", SearchOptions::new().slop(5)).unwrap();
    assert_eq!(plain.total, 2);
}

#[test]
fn a_query_word_meets_its_groups() {
    let values = ["car", "auto", "vehicle", "cars"];
    let groups: [&[&str]; 2] = [&["car", "auto"], &["Car", "vehicle"]];
    let english = synonym_values("english", &values, &groups);
    // `car` is in both groups; `cars` meets it by its stem.
    assert_eq!(numbers(&english, "car"), [1, 2, 3]);
    assert_eq!(numbers(&english, "CAR"), [1, 2, 3]);
    assert_eq!(numbers(&english, "cars"), [1, 2, 3, 4]);
    // A word in one of the two groups gets that one only, and no group of the words it adds.
    assert_eq!(numbers(&english, "auto"), [1, 2]);
    let standard = synonym_values("standard", &values, &groups);
    assert_eq!(numbers(&standard, "CAR"), [1, 2, 3]);
    assert_eq!(numbers(&standard, "cars"), [4]);
}

#[test]
fn each_field_reads_a_synonym_with_its_analyzer() {
    let regex = AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![Filter::Lowercase],
    };
    let index = IndexDefinition::new("i")
        .analyzer("lower", regex)
        .field(IndexField::text("e"))
        .field(IndexField::text("s").analyzer("standard"))
        .field(IndexField::text("k").analyzer("keyword"))
        .field(IndexField::text("c").analyzer("lower"));
    let engine = engine();
    engine.create_index(&index).unwrap();
    for (n, field, value) in [
        (1, "e", "autos"),
        (2, "s", "autos"),
        (3, "k", "Auto"),
        (4, "c", "AUTO"),
        (5, "k", "auto"),
        (6, "s", "wi fi"),
        (7, "s", "wlan"),
        (8, "s", "fi"),
    ] {
        put(&engine, &format!("d:{n}"), &[(field, value)]);
    }
    engine
        .set_synonym_group("i", "a", &["car", "auto"])
        .unwrap();
    engine
        .set_synonym_group("i", "w", &["wi-fi", "wlan"])
        .unwrap();
    for (word, expected) in [
        ("car", vec![1, 4, 5]),
        // A member split into words needs all of them, and is met as a whole.
        ("wlan", vec![6, 7]),
        ("wi\\-fi", vec![6, 7]),
    ] {
        assert_eq!(numbers(&engine, word), expected, "{word}");
        assert_eq!(text_numbers(&engine, &word.replace('\\', "")), expected);
    }
    // The text with its own analyzer reads the members with that one.
    let text = TextQuery {
        analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())),
        words: "car".to_owned(),
        ..TextQuery::default()
    };
    let found = engine
        .search("i", "", &SearchOptions::new().text(text))
        .unwrap();
    assert_eq!(found.total, 2, "`auto` as written: {:?}", keys(&found));
}

#[test]
fn a_stemmed_language_and_the_versions_of_a_field_read_synonyms() {
    let field = IndexField::text("t").languages(&[("de", "german"), ("es", "spanish")]);
    let values: [&[(&str, &str)]; 3] = [
        &[("t.de", "die Wagen")],
        &[("t.es", "los coches")],
        &[("t.es", "un barco")],
    ];
    let engine = synonyms(engine(), &[field], &values, &[&["wagen", "coche"]]);
    assert_eq!(numbers(&engine, "coches"), [1, 2]);
    assert_eq!(numbers(&engine, "wagen"), [1, 2]);
    assert_eq!(numbers(&engine, "@t.es:wagen"), [2]);
}

#[cfg(feature = "chinese")]
#[test]
fn a_dictionary_language_reads_synonyms() {
    let values = ["我的汽车", "我的轿车", "清华大学"];
    let engine = synonym_values("chinese", &values, &[&["汽车", "轿车"]]);
    assert_eq!(numbers(&engine, "汽车"), [1, 2]);
    assert_eq!(text_numbers(&engine, "轿车"), [1, 2]);
    assert_eq!(numbers(&engine, "大学"), [3]);
}

#[cfg(all(feature = "japanese", feature = "korean"))]
#[test]
fn japanese_and_korean_read_synonyms_in_their_base_forms() {
    for (analyzer, values, group, query) in [
        (
            "japanese",
            ["パンを食べました", "ご飯を召し上がる"],
            ["食べる", "召し上がる"],
            "食べた",
        ),
        (
            "korean",
            ["친구를 만났습니다", "친구를 보았다"],
            ["만나다", "보다"],
            "만나다",
        ),
    ] {
        let field = IndexField::text("t").analyzer(analyzer);
        let values: [&[(&str, &str)]; 2] = [&[("t", values[0])], &[("t", values[1])]];
        let engine = common::engine_with_dictionaries();
        let engine = synonyms(engine, &[field], &values, &[&group]);
        assert_eq!(numbers(&engine, query), [1, 2], "{analyzer}");
        assert_eq!(text_numbers(&engine, query), [1, 2], "{analyzer}");
    }
}

#[test]
fn synonyms_score_and_highlight() {
    let fields = [
        IndexField::text("t").weight(2.0),
        IndexField::text("b").analyzer("standard"),
    ];
    let values: [&[(&str, &str)]; 4] = [
        &[("t", "red car"), ("b", "a car and an auto")],
        &[("t", "red autos"), ("b", "old")],
        &[("t", "blue boat"), ("b", "auto auto")],
        &[("t", "green hat"), ("b", "hat")],
    ];
    let grouped = synonyms(engine(), &fields, &values, &[&["car", "auto"]]);
    let plain = synonyms(engine(), &fields, &values, &[]);
    for dialect in [1, 2] {
        let options = SearchOptions::new()
            .dialect(dialect)
            .with_scores()
            .explain_score()
            .highlight();
        for (word, typed) in [
            ("car", "(car|auto)"),
            ("red car", "red (car|auto)"),
            ("@t:car hat", "@t:(car|auto) hat"),
            ("car | hat", "(car|auto) | hat"),
        ] {
            let found = grouped.search("i", word, &options).unwrap();
            let expected = plain.search("i", typed, &options).unwrap();
            assert_eq!(
                format!("{:?}", found.documents),
                format!("{:?}", expected.documents),
                "{word} at dialect {dialect}"
            );
        }
    }
}

// ---- should words (`~`) ----

/// An index `i` over `t` (words), `b` (words), `brand` (tags) and `n`, with records of one length but
/// for `long`.
fn should_goods() -> Rations {
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("t"))
        .field(IndexField::text("b"))
        .field(IndexField::tag("brand"))
        .field(IndexField::numeric("n").sortable());
    engine.create_index(&index).unwrap();
    let long = format!("shoes red {}", "word ".repeat(60));
    for (n, (key, title, body, brand)) in [
        ("a", "shoes big sale", "x", "acme"),
        ("b", "red shoes sale", "x", "acme"),
        ("c", "shoes red sale", "x", "other"),
        ("d", "leather shoes sale", "x", "other"),
        ("e", "red leather shoes", "x", "acme"),
        ("f", "blue shoes sale", "red", "other"),
        ("g", "red hat sale", "x", "acme"),
        ("h", "green hat sale", "x", "other"),
        ("long", &long, "x", "other"),
    ]
    .into_iter()
    .enumerate()
    {
        let n = n.to_string();
        let fields = [("t", title), ("b", body), ("brand", brand), ("n", &n)];
        put(&engine, key, &fields);
    }
    engine
}

fn in_dialect(dialect: u8) -> SearchOptions {
    SearchOptions::new().dialect(dialect).limit(0, 100)
}

/// Checks that `query` finds what `must` finds, each record with the score that `must` gives it (0
/// for all records if `must` is empty) and that of each of `should` that it matches.
fn raises(engine: &Rations, query: &str, must: &str, should: &[&str], options: &SearchOptions) {
    let map = |query: &str| -> std::collections::BTreeMap<String, f64> {
        ranked(engine, query, options.clone()).into_iter().collect()
    };
    let mut expected = match must {
        "" => map("*").into_keys().map(|key| (key, 0.0)).collect(),
        must => map(must),
    };
    for part in should {
        for (key, score) in map(part) {
            expected.entry(key).and_modify(|sum| *sum += score);
        }
    }
    let found = ranked(engine, query, options.clone());
    let found_keys: std::collections::BTreeSet<&String> = found.iter().map(|(k, _)| k).collect();
    assert_eq!(found_keys, expected.keys().collect(), "{query}");
    assert_eq!(found.len(), expected.len(), "{query}");
    for (key, score) in &found {
        let wanted = expected[key];
        assert!(
            (score - wanted).abs() < 1e-9,
            "{query}: {key} has {score}, not {wanted}"
        );
    }
    let ordered = |w: &[(String, f64)]| w[0].1 > w[1].1 || (w[0].1 == w[1].1 && w[0].0 < w[1].0);
    assert!(found.windows(2).all(ordered), "{query}: {found:?}");
}

/// The keys that `query` finds in dialect 2, sorted.
fn found_by(engine: &Rations, query: &str) -> Vec<String> {
    let mut found = keys(&typed(engine, "i", query, &in_dialect(2)));
    found.sort();
    found
}

#[test]
fn should_words_only_raise_the_score() {
    let engine = should_goods();
    for dialect in 1..=4 {
        let options = in_dialect(dialect);
        raises(&engine, "shoes ~red", "shoes", &["red"], &options);
        raises(&engine, "~red shoes", "shoes", &["red"], &options);
        raises(&engine, "~red", "", &["red"], &options);
        let total = |query: &str| typed(&engine, "i", query, &options).total;
        assert_eq!(total("shoes ~red"), total("shoes"));
        // Of two records that differ in `red` alone, the one with it is first.
        let order: Vec<String> = keys(&typed(&engine, "i", "shoes ~red", &options));
        let place = |key: &str| order.iter().position(|k| k == key).unwrap();
        assert!(place("b") < place("a"), "{order:?}");
        let all = ranked(&engine, "~red", options);
        assert_eq!(all.len(), 9);
        let with = ["b", "c", "e", "f", "g", "long"];
        assert!(all[..6].iter().all(|(key, _)| with.contains(&&**key)));
        assert!(all[6..].iter().all(|(_, score)| *score == 0.0));
    }
}

#[test]
fn each_should_word_counts_on_its_own() {
    let engine = should_goods();
    for dialect in [1, 2] {
        let options = in_dialect(dialect);
        let query = "shoes ~red ~leather";
        raises(&engine, query, "shoes", &["red", "leather"], &options);
        let score = |query: &str, key: &str| {
            let rows = ranked(&engine, query, options.clone());
            rows.into_iter().find(|(k, _)| k == key).unwrap().1
        };
        // One with both is above one with either, and one with neither keeps its score to the bit.
        assert!(score(query, "e") > score(query, "b"));
        assert!(score(query, "e") > score(query, "d"));
        assert!(score(query, "b") > score(query, "a"));
        assert_eq!(score(query, "a"), score("shoes", "a"));
    }
}

#[test]
fn should_parts_in_every_place() {
    let engine = should_goods();
    let all = found_by(&engine, "*");
    let shoes = found_by(&engine, "shoes");
    let none: Vec<String> = Vec::new();

    // The best score is first: a long record with the word can stand below a short one without it.
    let order = keys(&typed(&engine, "i", "shoes ~red", &in_dialect(2)));
    assert_eq!(order.last().unwrap(), "long", "{order:?}");

    for dialect in [1, 2] {
        let find = |query: &str| {
            let mut found = keys(&typed(&engine, "i", query, &in_dialect(dialect)));
            found.sort();
            found
        };
        for query in [
            "hat | ~red",
            "~red | hat",
            "~red | ~blue",
            "~the",
            "~the ~red",
            "~~red",
            "~(~red)",
            "the | ~red",
            "the (shoes | ~red)",
        ] {
            assert_eq!(find(query), all, "{query} in dialect {dialect}");
        }
        for query in [
            "-~red",
            "-(~red)",
            "shoes (-~red)",
            "the ~red",
            "~red the",
            "(~red ~blue) the",
            "the (~red | ~blue)",
            "(the ~red)",
        ] {
            assert_eq!(find(query), none, "{query} in dialect {dialect}");
        }
        for query in [
            "shoes ~the",
            "(the ~red) shoes",
            "(~red) shoes",
            "~red the shoes",
        ] {
            assert_eq!(find(query), shoes, "{query} in dialect {dialect}");
        }
        // It covers one part, also in dialect 1, where a `-` goes on.
        let options = in_dialect(dialect);
        raises(&engine, "~red shoes sale", "shoes sale", &["red"], &options);
        raises(&engine, "~(red blue) hat", "hat", &["(red blue)"], &options);
        raises(
            &engine,
            "~(red | blue) hat",
            "hat",
            &["(red | blue)"],
            &options,
        );
        raises(&engine, "~@t:red shoes", "shoes", &["@t:red"], &options);
        let must = "shoes -leather";
        raises(&engine, "shoes ~red -leather", must, &["red"], &options);

        for query in [
            "~@brand:{acme}",
            "shoes ~@n:[1 2]",
            "~-red",
            "shoes ~(-red)",
            "~(@brand:{acme} -red)",
            "-~@brand:{acme}",
        ] {
            let error = failure(&engine, "i", query, &in_dialect(dialect));
            assert!(error.contains("without a word"), "{query}: {error}");
        }
        for query in ["~", "~ | red", "~*", "shoes ~", "~()", "~)", "~(red"] {
            let error = failure(&engine, "i", query, &in_dialect(dialect));
            assert!(error.contains("Syntax error"), "{query}: {error}");
        }
    }
    // A chain of signs is an error or a query, and never exhausts the stack.
    let deep = |sign: &str| {
        let query = format!("{}red", sign.repeat(200_000));
        engine.search("i", &query, &in_dialect(2)).map(|r| r.total)
    };
    assert_eq!(deep("~").unwrap(), 9);
    assert!(deep("~-").is_err());
    // The typed filters hold for a query of should words alone.
    let acme = in_dialect(2).filters(vec![tag("brand", &["acme"])]);
    let found = ranked(&engine, "~red", acme);
    assert_eq!(found.len(), 4);
    assert_eq!(found[3].0, "a");
    let stopword = in_dialect(2).text(text("the", &[]));
    assert_eq!(typed(&engine, "i", "~red", &stopword).total, 0);
    assert!(engine
        .search("i", "~red shoes", &in_dialect(2).slop(1))
        .is_err());
}

#[test]
fn a_should_part_raises_only_what_it_matches() {
    let engine = should_goods();
    for dialect in [1, 2] {
        let options = in_dialect(dialect);
        for part in [
            "\"red shoes\"",
            "(red @brand:{acme})",
            "(red -leather)",
            "(red (@brand:{acme} | blue))",
            "re*",
            "*ed",
            "*eathe*",
            "%rad%",
            "@t:red",
            "@b:red",
            "@t:{red}",
            "@t:(red sale)",
            "(red @n:[1 3])",
        ] {
            let query = format!("shoes ~{part}");
            raises(&engine, &query, "shoes", &[part], &options);
        }
        // The words of the phrase apart, and one of two parts, raise nothing.
        let score = |query: &str, key: &str| {
            let rows = ranked(&engine, query, options.clone());
            rows.into_iter().find(|(k, _)| k == key).unwrap().1
        };
        for (query, raised, kept) in [
            ("shoes ~\"red shoes\"", "b", "c"),
            ("shoes ~(red @brand:{acme})", "b", "c"),
            ("shoes ~@t:red", "b", "f"),
        ] {
            assert!(score(query, raised) > score("shoes", raised), "{query}");
            assert_eq!(score(query, kept), score("shoes", kept), "{query}");
        }
        // `in_fields` and `verbatim` hold in it.
        let body = options.clone().in_fields(&["b"]);
        raises(&engine, "~red", "", &["red"], &body);
        raises(&engine, "~reds", "", &["reds"], &options.clone().verbatim());
        raises(&engine, "~reds", "", &["reds"], &options);
    }
    // With a language a part in another one does not score, but still has to match.
    let mixed = english_with(&SPANISH);
    let asked = || in_language("shoes", Some("en")).dialect(2);
    let base = ranked(&mixed, "", asked());
    let part = "~(@description.en:running @description.es:playa)";
    let raised = ranked(&mixed, part, asked());
    let one = |rows: &[(String, f64)], key: &str| rows.iter().find(|(k, _)| k == key).unwrap().1;
    assert_eq!(raised.len(), base.len());
    assert!(one(&raised, "1") > one(&base, "1"));
    assert_eq!(one(&raised, "2"), one(&base, "2"));
}

#[test]
fn should_words_are_highlighted() {
    let engine = should_goods();
    for dialect in [1, 2] {
        let options = in_dialect(dialect).highlight();
        let title = |query: &str, key: &str| {
            let found = typed(&engine, "i", query, &options);
            let document = found.documents.into_iter().find(|d| d.key == key).unwrap();
            let (_, value) = document
                .fields
                .into_iter()
                .find(|(n, _)| n == b"t")
                .unwrap();
            String::from_utf8(value).unwrap()
        };
        assert_eq!(title("shoes ~red", "b"), "<b>red</b> <b>shoes</b> sale");
        assert_eq!(title("shoes ~red", "a"), "<b>shoes</b> big sale");
        assert_eq!(
            title("shoes ~lea*", "d"),
            "<b>leather</b> <b>shoes</b> sale"
        );
    }
}

/// The words of a should part are marked in the fields it looks in and that find them, in fields of
/// each kind of analyzer.
#[test]
fn a_should_word_is_marked_only_in_the_field_it_is_looked_for_in() {
    let engine = engine();
    let index = ["english", "standard", "french", "keyword"]
        .iter()
        .fold(IndexDefinition::new("i"), |index, name| {
            index.field(IndexField::text(name).analyzer(name))
        })
        .field(IndexField::text("must"));
    engine.create_index(&index).unwrap();
    let names = ["english", "standard", "french", "keyword", "must"];
    let values = ["runs", "runs", "runs", "runs", "shoes runs"];
    let pairs: Vec<(&str, &str)> = names.into_iter().zip(values).collect();
    put(&engine, "1", &pairs);
    let marked_with = |query: &str, options: SearchOptions| {
        let page = engine.search("i", query, &options.highlight());
        let fields = page.unwrap().documents.remove(0).fields;
        let text = |value: &[u8]| String::from_utf8(value.to_vec()).unwrap();
        names.map(|name| {
            let (_, value) = fields.iter().find(|(n, _)| n == name.as_bytes()).unwrap();
            text(value)
        })
    };
    let marked = |query: &str| marked_with(query, SearchOptions::new());
    let bold = "<b>runs</b>";
    for (at, name) in names[..4].iter().enumerate() {
        let mut expected = values;
        expected[at] = bold;
        expected[4] = "<b>shoes</b> runs";
        assert_eq!(marked(&format!("@must:shoes ~@{name}:runs")), expected);
        // The same with the option `should`, also when it has an analyzer of its own.
        for should in [text("runs", &[name]), text_by("standard", "runs", &[name])] {
            let options = SearchOptions::new().should(should);
            assert_eq!(marked_with("@must:shoes", options), expected, "{name}");
        }
    }
    // Only an English field finds `runs` by the stem of `running`.
    assert_eq!(
        marked("@must:shoes ~running"),
        [bold, "runs", "runs", "runs", "<b>shoes</b> <b>runs</b>"]
    );
}

#[test]
fn should_words_with_a_sort_and_an_explanation() {
    fn leaves(explain: &rations::score::Explain, out: &mut f64) {
        if let Some((_, rest)) = explain.text.split_once(": (") {
            *out += rest.split(' ').next().unwrap().parse::<f64>().unwrap();
        }
        explain.children.iter().for_each(|child| leaves(child, out));
    }
    let engine = should_goods();
    let options = in_dialect(2).explain_score();
    let plain = typed(&engine, "i", "shoes ~red ~\"red leather\"", &options);
    for document in &plain.documents {
        let mut sum = 0.0;
        leaves(document.explanation.as_ref().unwrap(), &mut sum);
        let score = document.score.unwrap();
        assert!((sum - score).abs() < 0.03, "{document:?}");
    }
    let sorted = options.sort_by("n", Order::Desc);
    let page = typed(&engine, "i", "shoes ~red ~\"red leather\"", &sorted);
    assert_eq!(keys(&page), ["long", "f", "e", "d", "c", "b", "a"]);
    for document in &page.documents {
        let same = plain.documents.iter().find(|d| d.key == document.key);
        assert_eq!(document.score, same.unwrap().score);
        assert_eq!(document.explanation, same.unwrap().explanation);
    }
}

#[test]
fn pages_with_should_words_are_complete() {
    let engine = should_goods();
    for i in 0..40 {
        let title = ["shoes", "shoes red", "red", "shoes red red"][i % 4];
        put(&engine, &format!("p{i:02}"), &[("t", title)]);
    }
    for query in ["shoes ~red", "~red", "shoes ~(red @t:shoes)"] {
        let whole = ranked(&engine, query, in_dialect(2));
        let mut paged = Vec::new();
        let mut options = in_dialect(2).limit(0, 7).with_page_token();
        loop {
            let page = typed(&engine, "i", query, &options.clone().with_scores());
            assert_eq!(page.total, whole.len() as u64);
            let scores = page.documents.iter().map(|d| d.score.unwrap());
            paged.extend(keys(&page).into_iter().zip(scores));
            match page.page_token {
                Some(token) => options = options.after(&token),
                None => break,
            }
        }
        assert_eq!(paged, whole, "{query}");
    }
}

// ---- should words as an option ----

/// The words of `query` that must be there, and the words that only raise the score.
fn with_should(must: TextQuery, should: TextQuery) -> SearchOptions {
    in_dialect(2).text(must).should(should)
}

#[test]
fn should_equals_the_query_string() {
    let engine = should_goods();
    let new = || in_dialect(2);
    let cases = [
        (
            "",
            with_should(text("shoes", &[]), text("red leather", &[])),
            "shoes ~red ~leather",
            new(),
        ),
        // The fields are its own, and each word may be in any of them.
        (
            "",
            with_should(text("shoes", &["t"]), text("red leather", &["b"])),
            "@t:(shoes) ~@b:(red) ~@b:(leather)",
            new(),
        ),
        (
            "",
            with_should(text("shoes", &["t"]), text("red x", &["b", "t"])),
            "@t:(shoes) ~@b|t:(red) ~@b|t:(x)",
            new(),
        ),
        // A word that a field cuts in two needs both, and a stem is a word too.
        (
            "",
            with_should(text("shoe", &[]), text("red-hat sales", &[])),
            "shoe ~(red hat) ~sales",
            new(),
        ),
        (
            "",
            with_should(text("shoes", &[]), text("sales", &[])).verbatim(),
            "shoes ~sales",
            new().verbatim(),
        ),
        (
            "",
            with_should(text("shoes", &[]), text("red", &[])).in_fields(&["t"]),
            "shoes ~red",
            new().in_fields(&["t"]),
        ),
        (
            "",
            with_should(text("shoes", &[]), text("red", &["t"])).in_fields(&["b"]),
            "@b:(shoes) ~@t:(red)",
            new().in_fields(&["b"]),
        ),
        (
            "",
            with_should(text("shoes", &[]), text("red", &[]))
                .filters(vec![tag("brand", &["acme"]), range("n", "1", "7")]),
            "@brand:{acme} @n:[1 7] shoes ~red",
            new(),
        ),
        // Next to a query string, alone, and with a `*`, which adds nothing.
        (
            "hat | sale",
            new().should(text("red", &[])),
            "(hat | sale) ~red",
            new(),
        ),
        (
            "shoes ~blue",
            new().should(text("red", &[])),
            "(shoes ~blue) ~red",
            new(),
        ),
        ("", new().should(text("red blue", &[])), "~red ~blue", new()),
        ("*", new().should(text("red", &[])), "~red", new()),
        (
            "",
            new()
                .should(text("red", &[]))
                .filters(vec![tag("brand", &["acme"])]),
            "@brand:{acme} ~red",
            new(),
        ),
        (
            "",
            with_should(text("shoes", &[]), text("red leather", &[])).sort_by("n", Order::Desc),
            "shoes ~red ~leather",
            new().sort_by("n", Order::Desc),
        ),
        // One word with `slop` is as without it.
        ("", new().should(text("red", &[])).slop(1), "~red", new()),
    ];
    for (query, options, equal, plain) in cases {
        for options in [options.clone(), options.dialect(1)] {
            let by_option = typed(
                &engine,
                "i",
                query,
                &options.clone().explain_score().highlight(),
            );
            let plain = plain.clone().explain_score().highlight();
            let by_query = typed(&engine, "i", equal, &plain);
            assert!(by_query.total > 0 || equal.starts_with("@b"), "{equal}");
            assert_eq!(whole(&by_option), whole(&by_query), "{equal}");
        }
    }

    // Another analyzer than that of the text: `leathers` has no stem in `standard`.
    let ask = |analyzer: &str| {
        let should = text_by(analyzer, "leathers", &["t"]);
        ranked(&engine, "", with_should(text("shoes", &[]), should))
    };
    assert_eq!(ask("english"), ranked(&engine, "shoes ~@t:leathers", new()));
    assert_eq!(ask("standard"), ranked(&engine, "shoes", new()));
}

#[test]
fn should_never_changes_what_is_found() {
    let engine = should_goods();
    let new = || in_dialect(2);
    // Alone it finds every record, those with a word first, also when no word is left of it.
    let found = ranked(&engine, "", new().should(text("red leather", &[])));
    assert_eq!(found.len(), 9);
    let (raised, rest) = found.split_at(7);
    assert!(raised.iter().all(|(_, score)| *score > 0.0), "{found:?}");
    assert!(rest.iter().all(|(_, score)| *score == 0.0), "{found:?}");
    let options = [
        new(),
        new().filters(vec![tag("brand", &["acme"])]),
        new().filters(vec![range("n", "3", "100")]),
        new().text(text("shoes", &[])),
        new().text(text("nowhere", &[])),
        new().text(text("the", &[])),
        new()
            .text(text("the", &[]))
            .filters(vec![tag("brand", &["acme"])]),
        new().text(text("shoes", &[])).in_keys(&["a", "b", "g"]),
    ];
    for query in [
        "",
        "*",
        "shoes",
        "the",
        "shoes | hat",
        "-red",
        "-shoes",
        "~red",
    ] {
        for options in &options {
            let plain = typed(&engine, "i", query, options);
            for words in ["red", "red leather", "nowhere", "the", "the red", "", " - "] {
                let should = options.clone().should(text(words, &[]));
                let found = typed(&engine, "i", query, &should);
                // Without anything else it asks for every record.
                let alone = query.is_empty() && *options == new();
                let total = if alone { 9 } else { plain.total };
                assert_eq!(found.total, total, "{query:?} {should:?}");
                let sorted = |result: &SearchResult| {
                    let mut keys = keys(result);
                    keys.sort();
                    keys
                };
                if !alone {
                    assert_eq!(sorted(&found), sorted(&plain), "{query:?} {should:?}");
                }
            }
        }
    }
    // The older `filter` is no condition that makes up for a query, but should words are a query.
    let filtered = new().filter("n", "3", "4").should(text("red", &[]));
    for query in ["", "*"] {
        assert_eq!(typed(&engine, "i", query, &filtered).total, 2);
    }
    // The last call counts.
    let twice = new().should(text("nowhere", &[])).should(text("red", &[]));
    assert_eq!(ranked(&engine, "", twice), ranked(&engine, "~red", new()));
}

#[test]
fn should_with_stopwords_and_languages() {
    let engine = should_goods();
    // A stopword in it adds nothing, and a text of stopwords finds nothing with or without it.
    let shoes = ranked(&engine, "shoes", in_dialect(2));
    let stopword = with_should(text("shoes", &[]), text("the", &[]));
    assert_eq!(ranked(&engine, "", stopword), shoes);
    let red = with_should(text("shoes", &[]), text("the red", &[]));
    assert_eq!(
        ranked(&engine, "", red),
        ranked(&engine, "shoes ~red", in_dialect(2))
    );
    let nothing = with_should(text("the", &[]), text("red", &[]));
    assert_eq!(typed(&engine, "i", "", &nothing).total, 0);
    assert_eq!(typed(&engine, "i", "~red", &nothing).total, 0);
    assert_eq!(typed(&engine, "i", "*", &nothing).total, 9);

    let (alone, mixed) = (english_with(&[]), english_with(&SPANISH));
    let words = |words: &str, language: Option<&str>| TextQuery {
        language: language.map(str::to_owned),
        ..text(words, &["description"])
    };
    let (en, es) = (Some("en"), Some("es"));
    let find = |engine: &Rations, must: TextQuery, should: TextQuery| {
        ranked(engine, "", with_should(must, should))
    };
    let equal = |query: &str| ranked(&mixed, query, in_dialect(2));
    let one = |rows: &[(String, f64)], key: &str| rows.iter().find(|(k, _)| k == key).unwrap().1;

    // The same language: only the text in it counts.
    let same = find(&mixed, words("shoes", en), words("rain", en));
    assert_eq!(same, find(&alone, words("shoes", en), words("rain", en)));
    let query = "@description.en:(shoes) ~@description.en:(rain)";
    assert_eq!(same, equal(query));

    // Two languages: every field counts, as in the equal query string.
    let two = find(&mixed, words("shoes", en), words("playa", es));
    let query = "@description.en:(shoes) ~@description.es:(playa)";
    assert_eq!(two, equal(query));

    // Only one has a language: it is scored, with what the other looks in outside it.
    let playa = find(&mixed, words("shoes", en), words("playa", None));
    let none = find(&mixed, words("shoes", en), words("nowhere", None));
    assert!(one(&playa, "1") > one(&none, "1"));
    assert_eq!(one(&playa, "2"), one(&none, "2"));
    let title = find(&mixed, words("shoes", en), text("hat", &["title"]));
    assert_eq!(title, equal("@description.en:(shoes) ~@title:(hat)"));
    assert_eq!(
        title,
        find(&alone, words("shoes", en), text("hat", &["title"]))
    );
    let playa = find(&mixed, words("shoes", None), words("playa", es));
    let none = find(&mixed, words("shoes", None), words("nowhere", es));
    assert_eq!(playa.len(), 4);
    assert!(one(&playa, "1") > one(&none, "1"));
    assert_eq!(one(&playa, "4"), one(&none, "4"));
    let title = find(&mixed, text("hat", &["title"]), words("rain", en));
    assert_eq!(
        title,
        find(&alone, text("hat", &["title"]), words("rain", en))
    );

    // A query string in another language chooses what is found, and adds nothing to the score.
    let options = with_should(words("shoes", en), text("hat", &["title"]));
    let found = ranked(&mixed, "@description.es:(playa)", options);
    let both = equal("@description.en:(shoes) ~@title:(hat)");
    assert_eq!(found, [("1".to_owned(), one(&both, "1"))]);
    let options = in_dialect(2).should(words("rain", en));
    let found = ranked(&mixed, "@description.es:(playa)", options);
    assert_eq!(found, [("1".to_owned(), 0.0)]);

    // Should words of stopwords only change no score of a text with a language.
    let plain = ranked(&mixed, "", in_dialect(2).text(words("shoes", en)));
    for language in [None, en] {
        assert_eq!(
            find(&mixed, words("shoes", en), words("the", language)),
            plain
        );
    }

    // A document without the language of `should` is found, one without that of the text is not.
    let should = |language| in_dialect(2).should(words("shoes", language));
    assert_eq!(ranked(&mixed, "", should(en)).len(), 4);
    let options = should(en).text(words("the", en));
    assert_eq!(typed(&mixed, "i", "", &options).total, 0);
    assert_eq!(typed(&mixed, "i", "~hat", &options).total, 0);
    assert_eq!(typed(&mixed, "i", "*", &options).total, 3);
}

#[test]
fn bad_should_words_are_refused() {
    let engine = should_goods();
    // Nothing in it is query syntax.
    for (words, equal) in [
        ("~red", "~red"),
        ("red|leather", "~nowhere"),
        ("-red", "~red"),
        ("\"red shoes\"", "~red ~shoes"),
        ("(red @brand:{acme}", "~red ~(brand acme)"),
        ("%rad% re*", "~rad ~re"),
    ] {
        let options = in_dialect(2).should(text(words, &[]));
        let found = ranked(&engine, "", options);
        assert_eq!(found, ranked(&engine, equal, in_dialect(2)), "{words}");
    }
    let long = "a".repeat(4096);
    assert!(engine
        .search("i", "", &in_dialect(2).should(text(&long, &[])))
        .is_ok());

    let in_a_language = |language: &str, fields: &[&str]| TextQuery {
        language: Some(language.to_owned()),
        ..text("red", fields)
    };
    let inline = |tokenizer| TextQuery {
        analyzer: Some(AnalyzerRef::Inline(AnalyzerDef {
            tokenizer,
            filters: vec![],
        })),
        ..text("red", &[])
    };
    let of_index = |index: &str, name: &str| TextQuery {
        analyzer: Some(AnalyzerRef::Index {
            index: index.to_owned(),
            name: name.to_owned(),
        }),
        ..text("red", &[])
    };
    for (should, reason) in [
        (text(&"a".repeat(4097), &[]), "4 KiB"),
        (text("red", &["nope"]), "nope"),
        (text("red", &["brand"]), "not a text field"),
        (text_by("nope", "red", &[]), "nope"),
        (of_index("i", "nope"), "nope"),
        (of_index("none", "english"), "none"),
        (inline(Tokenizer::Ngram { min: 0, max: 2 }), "min"),
        (
            inline(Tokenizer::RegexSplit {
                pattern: "(".to_owned(),
            }),
            "regex",
        ),
        (in_a_language("en", &["t"]), "`en`"),
        (in_a_language("en", &[]), "`en`"),
    ] {
        let asked = with_should(text("shoes", &[]), should.clone());
        let error = failure(&engine, "i", "", &asked);
        assert!(error.contains("`should`"), "{error}");
        assert!(error.contains(reason), "{reason}: {error}");
        // The same words as the text are refused too, and there nothing names `should`.
        let error = failure(&engine, "i", "", &in_dialect(2).text(should));
        assert!(!error.contains("should"), "{error}");
        assert!(error.contains(reason), "{reason}: {error}");
    }
    for near in [in_dialect(2).slop(1), in_dialect(2).in_order()] {
        for (query, options) in [
            ("", near.clone().should(text("red leather", &[]))),
            ("", near.clone().should(text("red-leather", &[]))),
            ("shoes", near.clone().should(text("red", &[]))),
        ] {
            let error = failure(&engine, "i", query, &options);
            assert!(error.contains("`should`"), "{error}");
        }
    }
    // A version that a field does not have, by its full name.
    let should = in_dialect(2).should(text("red", &["description.fr"]));
    let error = failure(&two_languages(), "i", "", &should);
    assert!(
        error.contains("`should`") && error.contains("`fr`"),
        "{error}"
    );
    let error = failure(
        &without_text(),
        "i",
        "",
        &in_dialect(2).should(text("red", &[])),
    );
    assert!(error.contains("`should` needs a text field"), "{error}");
}

/// An engine with the index `i`, which has no text field.
fn without_text() -> Rations {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::tag("brand")))
        .unwrap();
    engine
}

#[test]
fn a_page_token_belongs_to_its_should_words() {
    let engine = should_goods();
    let new = || SearchOptions::new().limit(0, 2).with_page_token();
    let base = || new().text(text("shoes", &["t"]));
    let red = || base().should(text("red", &["t"]));
    let token = typed(&engine, "i", "", &red()).page_token.unwrap();
    for other in [
        base(),
        base().should(text("leather", &["t"])),
        base().should(text("red", &[])),
        base().should(text_by("standard", "red", &["t"])),
        new()
            .should(text("shoes", &["t"]))
            .text(text("red", &["t"])),
    ] {
        let error = failure(&engine, "i", "", &other.after(&token));
        assert!(error.contains("another search"), "{error}");
    }
    // Given again they continue it, and the pages are the whole list.
    let whole = ranked(&engine, "", red().limit(0, 100));
    let mut paged = Vec::new();
    let mut options = red();
    loop {
        let page = typed(&engine, "i", "", &options.clone().with_scores());
        let scores = page.documents.iter().map(|d| d.score.unwrap());
        paged.extend(keys(&page).into_iter().zip(scores));
        match page.page_token {
            Some(token) => options = red().after(&token),
            None => break,
        }
    }
    assert_eq!(paged, whole);
}
