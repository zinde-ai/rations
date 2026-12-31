//! Text fields with languages: the definition and its bytes, the names that clash, and what the name
//! of the field stands for in each option. The criteria of the language case are proved in
//! `features_search.rs`.

mod common;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{engine, failure, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{
    AggregateOptions, FieldFilter, Highlight, IndexDefinition, IndexField, Rations, Reduce,
    SearchOptions, TextQuery,
};
use rations::expr::Val;
use rations::index::{decode, encode, IndexDef};
use rations::query::Order;
use rations::schema::Schema;

const BOTH: [(&str, &str); 2] = [("en", "english"), ("es", "standard")];

fn described() -> IndexField {
    IndexField::text("description").languages(&BOTH)
}

fn definition(field: IndexField) -> IndexDef {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(field))
        .unwrap();
    engine.definition("i").unwrap()
}

fn refused(fields: &[IndexField]) -> String {
    let index = fields
        .iter()
        .fold(IndexDefinition::new("i"), |index, f| index.field(f.clone()));
    let engine = engine();
    let error = engine.create_index(&index).unwrap_err().to_string();
    assert!(engine.list_indexes().unwrap().is_empty());
    error
}

fn found(engine: &Rations, query: &str, options: &SearchOptions) -> Vec<String> {
    let mut keys = keys(&engine.search("i", query, options).expect(query));
    keys.sort();
    keys
}

/// Three records: both versions, Spanish only, none.
fn stored(field: IndexField) -> Rations {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("title"))
                .field(field),
        )
        .unwrap();
    let both = [("description.en", "red shoes"), ("description.es", "rojo")];
    put(&engine, "1", &both);
    put(&engine, "2", &[("description.es", "shoes")]);
    put(&engine, "3", &[("title", "shoes")]);
    engine
}

#[test]
fn each_version_is_a_field_of_the_definition() {
    let field = described()
        .alias("text")
        .weight(2.0)
        .sortable()
        .index_empty();
    let def = definition(field.index_missing());
    let shown: Vec<_> = def
        .attributes
        .iter()
        .map(|a| {
            let names = (a.identifier.as_str(), a.alias.as_str(), a.field_name());
            (names, a.language.as_deref(), a.analyzer_name())
        })
        .collect();
    assert_eq!(
        shown,
        [
            (
                ("description.en", "text.en", "text"),
                Some("en"),
                Some("english")
            ),
            (
                ("description.es", "text.es", "text"),
                Some("es"),
                Some("standard")
            ),
        ]
    );
    for a in &def.attributes {
        assert!(a.weight == 2.0 && a.sortable && a.indexempty && a.indexmissing);
    }
    assert_eq!(
        definition(IndexField::text("t")).attributes[0].language,
        None
    );
    // No languages is a plain field, and a second call adds.
    let plain = definition(IndexField::text("t").languages(&[]));
    assert_eq!(plain, definition(IndexField::text("t")));
    let one_by_one = IndexField::text("description")
        .languages(&BOTH[..1])
        .languages(&BOTH[1..]);
    assert_eq!(definition(one_by_one), definition(described()));
}

#[test]
fn the_bytes_of_a_definition_keep_its_languages_and_damage_is_refused() {
    let def = definition(described().alias("d").weight(3.0));
    let bytes = encode(&def);
    assert_eq!(decode("i", &bytes), Some(def.clone()));
    for end in 0..bytes.len() {
        assert_eq!(decode("i", &bytes[..end]), None, "{end}");
    }
    // The flag of a version (bit 21) where the names or the type are not those of one.
    let damaged = |change: &dyn Fn(&mut IndexDef)| {
        let mut def = def.clone();
        change(&mut def);
        decode("i", &encode(&def))
    };
    assert_eq!(
        damaged(&|d| d.attributes[0].alias = "d.fr".to_owned()),
        None
    );
    assert_eq!(damaged(&|d| d.attributes[0].alias = "d".to_owned()), None);
    assert_eq!(
        damaged(&|d| d.attributes[0].identifier = "description".to_owned()),
        None
    );
    assert_eq!(
        damaged(&|d| {
            d.attributes[0].identifier = "description.EN".to_owned();
            d.attributes[0].alias = "d.EN".to_owned();
        }),
        None
    );
    assert_eq!(damaged(&|d| d.attributes[0].analyzer = None), None);
    assert_eq!(
        damaged(&|d| d.attributes[0].kind = rations::index::Kind::Tag),
        None
    );
    // Without languages the flags have no new bit: the bytes are those from before.
    let plain = definition(IndexField::text("a").analyzer("english"));
    let mut as_version = plain.clone();
    as_version.attributes[0].language = Some("en".to_owned());
    let flags = |def: &IndexDef| -> u32 {
        let text = String::from_utf8_lossy(&encode(def)).into_owned();
        let numbers = text.split(|c: char| !c.is_ascii_digit());
        numbers.filter_map(|n| n.parse().ok()).max().unwrap()
    };
    assert_eq!(flags(&plain) >> 21, 0);
    assert_eq!(flags(&as_version), flags(&plain) | 1 << 21);
}

#[test]
fn a_bad_definition_is_refused_when_the_index_is_created() {
    for code in [
        "",
        "e",
        "EN",
        "en.us",
        "en_us",
        "e1",
        "english",
        "-en",
        "en-",
        "en--us",
        "en us",
        "\u{e9}n",
        "en-abcdefgh-abcdefgh",
    ] {
        let error = refused(&[IndexField::text("t").languages(&[(code, "english")])]);
        assert!(error.contains("language code"), "{code:?}: {error}");
    }
    for code in ["en", "fil", "pt-br", "es-419", "zh-hant-tw"] {
        let def = definition(IndexField::text("t").languages(&[(code, "standard")]));
        assert_eq!(def.attributes[0].language.as_deref(), Some(code));
    }
    let twice =
        refused(&[IndexField::text("t").languages(&[("en", "english"), ("en", "standard")])]);
    assert!(twice.contains("`en` twice"), "{twice}");
    let unknown =
        refused(&[IndexField::text("t").languages(&[("en", "english"), ("tr", "klingon")])]);
    assert!(
        unknown.contains("klingon") && unknown.contains("t.tr"),
        "{unknown}"
    );
    for field in [described().analyzer("english"), described().no_stem()] {
        let error = refused(&[field]);
        assert!(error.contains("languages and"), "{error}");
    }
    for field in [IndexField::tag("t"), IndexField::numeric("t")] {
        let error = refused(&[field.languages(&BOTH)]);
        assert!(error.contains("`languages`"), "{error}");
    }
}

#[test]
fn a_name_that_clashes_with_a_version_or_its_field_is_refused() {
    let clashes = [
        IndexField::text("description"),
        IndexField::tag("description.en"),
        IndexField::text("description").alias("plain"),
        IndexField::text("other").alias("description"),
        IndexField::numeric("other").alias("description.es"),
    ];
    // In one definition a field is given once; `alter_index` may add languages to it.
    let again = IndexField::text("description").languages(&[("fr", "standard")]);
    let error = refused(&[described(), again]);
    assert!(error.contains("Duplicate field in schema - description"));
    for other in clashes {
        for pair in [[described(), other.clone()], [other.clone(), described()]] {
            let error = refused(&pair);
            assert!(
                error.contains("Duplicate field in schema - description"),
                "{error}"
            );
        }
        let engine = stored(described());
        let before = engine.definition("i").unwrap();
        let error = engine.alter_index("i", &[other]).unwrap_err().to_string();
        assert!(error.contains("Duplicate field"), "{error}");
        assert_eq!(engine.definition("i").unwrap(), before);
    }
    // A field may be called like a version that is none, and like an option word of the past.
    let engine = engine();
    let index = IndexDefinition::new("i")
        .field(described())
        .field(IndexField::tag("languages"))
        .field(IndexField::tag("language"));
    engine.create_index(&index).unwrap();
    assert_eq!(engine.definition("i").unwrap().attributes.len(), 4);
}

#[test]
fn alter_adds_a_field_with_languages_over_the_stored_hashes() {
    let engine = stored(IndexField::text("note"));
    engine
        .alter_index("i", &[described(), IndexField::numeric("price")])
        .unwrap();
    let options = SearchOptions::new();
    assert_eq!(found(&engine, "@description.en:shoes", &options), ["1"]);
    assert_eq!(found(&engine, "@description:shoes", &options), ["1", "2"]);
}

/// The keys of the records that have `words` in the version `language` of `description`.
fn in_language(engine: &Rations, words: &str, language: &str) -> Vec<String> {
    let text = TextQuery {
        words: words.to_owned(),
        fields: vec!["description".to_owned()],
        language: Some(language.to_owned()),
        ..TextQuery::default()
    };
    found(engine, "", &SearchOptions::new().text(text))
}

#[test]
fn a_language_is_added_to_a_field() {
    let engine = stored(described());
    engine
        .alter_index("i", &[IndexField::tag("brand")])
        .unwrap();
    put(&engine, "4", &[("description.fr", "chaussures rouges")]);
    let language = |code| [(code, "standard")];
    let french = IndexField::text("description").languages(&language("fr"));
    // Another new field may come with it, and a second language later.
    engine
        .alter_index("i", &[french, IndexField::numeric("price")])
        .unwrap();
    put(&engine, "5", &[("description.fr", "chaussures")]);
    let german = IndexField::text("description").languages(&language("de"));
    engine.alter_index("i", &[german]).unwrap();
    put(&engine, "6", &[("description.de", "schuhe")]);

    assert_eq!(in_language(&engine, "chaussures", "fr"), ["4", "5"]);
    assert_eq!(in_language(&engine, "schuhe", "de"), ["6"]);
    // The versions from before are found as they were, and the name of the field is all of them.
    assert_eq!(in_language(&engine, "shoe", "en"), ["1"]);
    assert_eq!(in_language(&engine, "shoes", "es"), ["2"]);
    let query = "@description:(shoes|chaussures|schuhe)";
    assert_eq!(
        found(&engine, query, &SearchOptions::new()),
        ["1", "2", "4", "5", "6"]
    );
    let def = engine.definition("i").unwrap();
    assert_eq!(decode("i", &encode(&def)), Some(def));
}

#[test]
fn a_language_is_added_to_a_field_with_every_option() {
    let field = || {
        IndexField::text("body")
            .alias("description")
            .weight(2.0)
            .sortable()
            .unf()
            .index_empty()
            .index_missing()
            .with_suffix_trie()
    };
    let engine = stored(field().languages(&BOTH));
    let french = [("fr", "standard")];
    engine
        .alter_index("i", &[field().languages(&french)])
        .unwrap();
    let all = [BOTH[0], BOTH[1], french[0]];
    assert!(engine
        .definition("i")
        .unwrap()
        .attributes
        .ends_with(&definition(field().languages(&all)).attributes));
    // An option left out is not the one the field has.
    for (option, other) in [
        ("hash field", IndexField::text("description")),
        ("alias", IndexField::text("body")),
        ("weight", field().weight(1.0)),
        (
            "sortable",
            IndexField::text("body")
                .alias("description")
                .weight(2.0)
                .unf(),
        ),
    ] {
        let error = engine
            .alter_index("i", &[other.languages(&[("de", "standard")])])
            .unwrap_err()
            .to_string();
        assert!(error.contains(&format!("another `{option}`")), "{error}");
    }
}

#[test]
fn a_wrong_addition_of_a_language_changes_nothing() {
    let codes: Vec<String> = (0..63).map(|i| format!("de-{i}")).collect();
    let many: Vec<_> = codes.iter().map(|code| (&**code, "standard")).collect();
    let field = || IndexField::text("description");
    let french = [("fr", "standard")];
    let engine = stored(described());
    // A field may be called like a version that does not exist yet.
    engine
        .alter_index("i", &[IndexField::tag("description.it")])
        .unwrap();
    let before = engine.definition("i").unwrap();
    let results = || {
        let options = SearchOptions::new().with_scores();
        format!("{:?}", engine.search("i", "shoes", &options).unwrap())
    };
    let shown = results();
    for (wrong, why) in [
        (
            field().languages(&BOTH[..1]),
            "already has the language `en`",
        ),
        (
            field().languages(&[french[0], BOTH[1]]),
            "already has the language `es`",
        ),
        (field().languages(&many), "has 65 languages"),
        (field().languages(&[("tr", "klingon")]), "klingon"),
        (
            field().languages(&[("it", "standard")]),
            "Duplicate field in schema - description.it",
        ),
        (field().languages(&french).alias("text"), "another `alias`"),
        (field().languages(&french).weight(2.0), "another `weight`"),
        (field().languages(&french).sortable(), "another `sortable`"),
        (field().languages(&french).unf(), "another `unf`"),
        (field().languages(&french).no_index(), "another `no_index`"),
        (
            field().languages(&french).index_empty(),
            "another `index_empty`",
        ),
        (
            field().languages(&french).index_missing(),
            "another `index_missing`",
        ),
        (
            field().languages(&french).with_suffix_trie(),
            "another `with_suffix_trie`",
        ),
        (field().analyzer("english"), "Duplicate field"),
        // A field without languages gets none.
        (
            IndexField::text("title").languages(&french),
            "Duplicate field in schema - title",
        ),
    ] {
        // A good field before it is not added either.
        let added = [IndexField::tag("brand"), wrong];
        let error = engine.alter_index("i", &added).unwrap_err().to_string();
        assert!(error.contains(why), "{why}: {error}");
        assert_eq!(engine.definition("i").unwrap(), before, "{why}");
        assert_eq!(results(), shown, "{why}");
    }
    // 62 more make the 64 that a field may have.
    engine
        .alter_index("i", &[field().languages(&many[..62])])
        .unwrap();
}

#[test]
fn a_version_may_have_a_custom_analyzer_and_its_field_an_alias() {
    let engine = engine();
    let prefixes = AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 2, max: 5 },
        filters: vec![Filter::Lowercase],
    };
    let field = IndexField::text("my-text")
        .alias("the-text")
        .languages(&[("en", "english"), ("pt-br", "prefixes")]);
    engine
        .create_index(
            &IndexDefinition::new("i")
                .analyzer("prefixes", prefixes)
                .field(field),
        )
        .unwrap();
    put(&engine, "1", &[("my-text.en", "shoes")]);
    put(&engine, "2", &[("my-text.pt-br", "Sapatos")]);
    let options = SearchOptions::new();
    for (query, keys) in [
        (r"@the\-text.pt-br:sap", vec!["2"]),
        (r"@the\-text.pt\-br:sap", vec![]),
        (r"@the\-text\.pt\-br:sap", vec!["2"]),
        (r"@the\-text.en|the\-text.pt-br:(sap|shoe)", vec!["1", "2"]),
        (r"@the\-text:(sap|shoe)", vec!["1", "2"]),
    ] {
        if keys.is_empty() {
            assert!(engine.search("i", query, &options).is_err(), "{query}");
        } else {
            assert_eq!(found(&engine, query, &options), keys, "{query}");
        }
    }
    let shown = engine
        .search(
            "i",
            r"@the\-text.pt-br:sap",
            &options.return_fields(&["the-text"]),
        )
        .unwrap();
    let field = (b"the-text.pt-br".to_vec(), b"Sapatos".to_vec());
    assert_eq!(shown.documents[0].fields, [field]);
}

#[test]
fn the_name_of_the_field_is_all_its_versions_in_the_options() {
    let engine = stored(described().index_missing().index_empty());
    let new = SearchOptions::new;
    // `in_fields`.
    assert_eq!(found(&engine, "shoes", &new()), ["1", "2", "3"]);
    let only = |field| new().in_fields(&[field]);
    assert_eq!(found(&engine, "shoes", &only("description")), ["1", "2"]);
    assert_eq!(found(&engine, "shoes", &only("description.en")), ["1"]);
    let text = |language: Option<&str>| {
        new().text(TextQuery {
            words: "shoes".to_owned(),
            language: language.map(str::to_owned),
            ..TextQuery::default()
        })
    };
    let both = text(Some("en")).in_fields(&["description.es"]);
    assert_eq!(found(&engine, "", &both), Vec::<String>::new());
    // A word written as it is, in a filter.
    let tag = |field: &str| {
        new().filters(vec![FieldFilter::Tag {
            field: field.to_owned(),
            values: vec!["shoes".to_owned()],
        }])
    };
    assert_eq!(found(&engine, "", &tag("description")), ["1", "2"]);
    assert_eq!(found(&engine, "", &tag("description.es")), ["2"]);
    // Missing is missing in every language, empty is empty in one of them.
    put(&engine, "4", &[("description.en", "")]);
    let later = || new().dialect(2);
    assert_eq!(found(&engine, "ismissing(@description)", &later()), ["3"]);
    assert_eq!(
        found(&engine, "ismissing(@description.en)", &later()),
        ["2", "3"]
    );
    assert_eq!(found(&engine, "@description:\"\"", &later()), ["4"]);
    // What is returned: each version under its own name, and one of them under another.
    let fields = |options: SearchOptions| {
        let result = engine
            .search("i", "@description.en:shoes", &options)
            .unwrap();
        let fields = result.documents[0].fields.iter();
        fields
            .map(|(name, _)| String::from_utf8_lossy(name).into_owned())
            .collect::<Vec<_>>()
    };
    let all = ["description.en", "description.es"];
    assert_eq!(fields(new().return_fields(&["description"])), all);
    assert_eq!(
        fields(new().return_fields(&["description", "description.es"])),
        all
    );
    assert_eq!(fields(new().return_as("description.es", "es")), ["es"]);
}

#[test]
fn an_option_that_needs_one_field_asks_for_a_version() {
    let engine = stored(described());
    let new = SearchOptions::new;
    for options in [
        new().sort_by("description", Order::Asc),
        new().return_as("description", "d"),
    ] {
        let error = failure(&engine, "i", "shoes", &options);
        assert!(
            error.contains("en, es") && error.contains("`description.en`"),
            "{error}"
        );
    }
    let group = |field: &str| AggregateOptions::new().group_by(&[field], &[Reduce::count()]);
    let steps = AggregateOptions::new;
    for options in [
        group("description"),
        steps().load(&["description"]),
        steps().load_as("description", "d"),
        steps().sort_by(&[("description", Order::Asc)], None),
        steps().group_by(
            &["title"],
            &[Reduce::new("COUNT_DISTINCT", &["@description"])],
        ),
        steps().load(&["title"]).group_by(&["description"], &[]),
    ] {
        let error = engine
            .aggregate("i", "*", &options)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("en, es") && error.contains("`description.en`"),
            "{error}"
        );
    }
    let error = engine
        .tag_values("i", "description")
        .unwrap_err()
        .to_string();
    assert!(error.contains("Not a tag field"), "{error}");
    // One version is a field like any other.
    let rows = |query: &str| {
        engine
            .aggregate("i", query, &group("description.es"))
            .unwrap()
    };
    assert_eq!(rows("@description.es:none").rows.len(), 0);
    assert_eq!(rows("@description:shoes").rows.len(), 2);
    assert_eq!(rows("@description.en:shoes").rows.len(), 1);
    let loaded = steps()
        .load_as("description.en", "en")
        .apply("upper(@en)", "up");
    let result = engine
        .aggregate("i", "@description.en:shoes", &loaded)
        .unwrap();
    assert_eq!(result.rows[0].len(), 2);
}

/// The keys and scores of `query`, in order.
fn scored(engine: &Rations, query: &str, options: &SearchOptions) -> Vec<(String, f64)> {
    let result = engine
        .search("i", query, &options.clone().with_scores())
        .expect(query);
    let scores = result.documents.iter().map(|d| d.score.expect("a score"));
    keys(&result).into_iter().zip(scores).collect()
}

#[test]
fn versions_score_as_text_fields_of_their_own() {
    let score = |engine: &Rations, query: &str| scored(engine, query, &SearchOptions::new());
    // The index with the English text of the same records and nothing else.
    let english = engine();
    let index = IndexDefinition::new("i").field(IndexField::text("en"));
    english.create_index(&index).unwrap();
    put(&english, "1", &[("en", "red shoes")]);
    let own = score(&english, "@en:shoes");
    assert_eq!(own.len(), 1);
    assert_eq!(
        score(&stored(described()), "@description.en:shoes"),
        own,
        "neither the Spanish text nor the title counts"
    );
    let heavier = score(&stored(described().weight(5.0)), "@description.en:shoes");
    assert!(heavier[0].1 > own[0].1);
}

#[test]
fn a_search_without_a_language_keeps_its_scores() {
    let versions = stored(described());
    // The same texts in fields without languages.
    let plain = engine();
    let index = IndexDefinition::new("i")
        .field(IndexField::text("title"))
        .field(IndexField::text("en"))
        .field(IndexField::text("es").no_stem());
    plain.create_index(&index).unwrap();
    put(&plain, "1", &[("en", "red shoes"), ("es", "rojo")]);
    put(&plain, "2", &[("es", "shoes")]);
    put(&plain, "3", &[("title", "shoes")]);
    for (query, equal) in [
        ("shoes", "shoes"),
        ("sho* | rojo", "sho* | rojo"),
        ("*", "*"),
        ("@title:shoes", "@title:shoes"),
        ("@description:shoes", "@en|es:shoes"),
        // Two languages are not one, and neither is a version next to the name of the field.
        ("@description.en|description.es:shoes", "@en|es:shoes"),
        ("@description.en|description:shoes", "@en|es:shoes"),
        (
            "@description.en:red | @description.es:shoes",
            "@en:red | @es:shoes",
        ),
        // What is left out, a value in braces and `in_fields` do not choose a language.
        ("shoes -@description.en:shoes", "shoes -@en:shoes"),
        ("@description.en:{shoes}", "@en:{shoes}"),
    ] {
        let none = SearchOptions::new();
        let found = scored(&versions, query, &none);
        assert!(!found.is_empty(), "{query}");
        assert_eq!(found, scored(&plain, equal, &none), "{query}");
    }
    let only = |field: &str| SearchOptions::new().in_fields(&[field]);
    assert_eq!(
        scored(&versions, "shoes", &only("description.en")),
        scored(&plain, "shoes", &only("en"))
    );
    let all = [
        ("3", 4_604_674_976_328_158_622),
        ("1", 4_601_863_094_154_190_923),
        ("2", 4_594_920_273_554_973_321),
    ];
    let pinned = |rows: &[(&str, u64)]| -> Vec<(String, u64)> {
        rows.iter().map(|(k, s)| ((*k).to_owned(), *s)).collect()
    };
    // To the bit, as before a language chose what a score counts.
    let bits = |query: &str| -> Vec<(String, u64)> {
        let found = scored(&versions, query, &SearchOptions::new());
        found.into_iter().map(|(k, s)| (k, s.to_bits())).collect()
    };
    assert_eq!(
        [bits("shoes"), bits("@title:shoes")],
        [pinned(&all), pinned(&all[..1])]
    );
}

#[test]
fn a_snapshot_keeps_the_languages() {
    static DIRS: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rations-languages-{}-{}",
        std::process::id(),
        DIRS.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let open = || {
        Rations::over(
            Database::open(Config {
                shards_per_collection: NonZeroUsize::new(2).unwrap(),
                snapshot_dir: Some(dir.clone()),
                snapshot_interval: None,
                ..Config::default()
            })
            .unwrap(),
        )
    };
    let options = SearchOptions::new();
    let before = {
        let engine = open();
        engine
            .create_index(
                &IndexDefinition::new("i")
                    .field(described())
                    .filter("!exists(@description.en) || @description.en != 'draft'"),
            )
            .unwrap();
        put(&engine, "1", &[("description.en", "running")]);
        put(&engine, "2", &[("description.es", "running")]);
        let draft = [("description.en", "draft"), ("description.es", "running")];
        put(&engine, "3", &draft);
        engine.db().snapshot().unwrap();
        engine.definition("i").unwrap()
    };
    let engine = open();
    assert_eq!(engine.definition("i").unwrap(), before);
    assert_eq!(found(&engine, "@description.en:runs", &options), ["1"]);
    assert_eq!(found(&engine, "@description:running", &options), ["1", "2"]);
    // The filter came back with the index, and stays when the index is altered.
    engine
        .alter_index("i", &[IndexField::numeric("price")])
        .unwrap();
    assert_eq!(found(&engine, "*", &options), ["1", "2"]);
    put(&engine, "4", &[("description.en", "draft")]);
    assert_eq!(found(&engine, "*", &options), ["1", "2"]);
    put(&engine, "3", &[("description.en", "ready")]);
    assert_eq!(found(&engine, "*", &options), ["1", "2", "3"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_index_filter_reads_a_version() {
    let index = |field: IndexField| {
        IndexDefinition::new("i")
            .field(field)
            .filter("@description.en != 'draft'")
    };
    let named = described().alias("d");
    for field in [described(), named.clone()] {
        let engine = engine();
        engine.create_index(&index(field)).unwrap();
        put(&engine, "1", &[("description.en", "shoes")]);
        put(
            &engine,
            "2",
            &[("description.en", "draft"), ("description.es", "shoes")],
        );
        // Without the version the filter does not hold.
        put(
            &engine,
            "3",
            &[("description.es", "shoes"), ("description", "shoes")],
        );
        assert_eq!(found(&engine, "*", &SearchOptions::new()), ["1"]);
        put(&engine, "2", &[("description.en", "ready")]);
        assert_eq!(found(&engine, "*", &SearchOptions::new()), ["1", "2"]);
        // The stored bytes read as the same filter.
        let def = engine.definition("i").unwrap();
        assert_eq!(decode("i", &encode(&def)), Some(def));
    }
    let refused = |field: IndexField, filter: &str| {
        engine()
            .create_index(&IndexDefinition::new("i").field(field).filter(filter))
            .unwrap_err()
            .to_string()
    };
    let error = refused(described(), "@description.fr == 'a'");
    assert!(
        error.contains("`fr`") && error.contains("en, es"),
        "{error}"
    );
    // A filter names hash fields, not aliases; and only a field with languages takes the dot.
    for (field, filter) in [
        (named, "@d.en == 'a'"),
        (described(), "@title.en == 'a'"),
        (IndexField::text("description"), "@description.en == 'a'"),
    ] {
        let error = refused(field, filter);
        assert!(error.contains("Syntax error"), "{error}");
    }
}

#[test]
fn an_aggregation_expression_reads_a_version() {
    let engine = stored(described());
    let steps = AggregateOptions::new;
    let run = |options: &AggregateOptions| engine.aggregate("i", "@description:shoes", options);
    let loaded = steps()
        .load(&["description.en", "description.es"])
        .filter("exists(@description.en) && @description.en == 'red shoes'")
        .apply("upper(@description.es)", "up");
    let rows = run(&loaded).unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].contains(&("up".to_owned(), Val::Text(b"ROJO".to_vec()))),
        "{rows:?}"
    );
    // After a group the name is that of its column.
    let grouped = steps()
        .group_by(&["description.es"], &[Reduce::count()])
        .filter("@description.es == 'shoes'");
    assert_eq!(run(&grouped).unwrap().rows.len(), 1);
    // As for any field, a `sortable` one needs no `load`, and another one does.
    let error = run(&steps().apply("upper(@description.en)", "up")).unwrap_err();
    assert!(error.to_string().contains("not loaded"), "{error}");
    let sortable = stored(described().sortable());
    let options = steps().apply("upper(@description.es)", "up");
    let result = sortable.aggregate("i", "@description.es:shoes", &options);
    assert_eq!(result.unwrap().rows.len(), 1);
    // A language the field does not have, and the name of all the versions.
    for source in ["upper(@description.fr)", "upper(@description)"] {
        let error = run(&steps().apply(source, "up")).unwrap_err().to_string();
        assert!(error.contains("en, es"), "{error}");
    }
    // Every field of the hash may be read after `load_all`, but not a language there is not.
    let all = steps()
        .load_all()
        .sort_by(&[("description.es", Order::Asc)], None);
    let error = run(&all.clone().apply("upper(@description.fr)", "up")).unwrap_err();
    assert!(error.to_string().contains("en, es"), "{error}");
    let rows = run(&all.apply("upper(@description.es)", "up"))
        .unwrap()
        .rows;
    for (row, value) in rows.iter().zip(["ROJO", "SHOES"]) {
        assert!(
            row.contains(&("up".to_owned(), Val::Text(value.into()))),
            "{rows:?}"
        );
    }
    assert_eq!(rows.len(), 2);
}

#[test]
fn an_aggregation_expression_reads_a_version_of_a_field_with_an_alias() {
    let engine = stored(described().alias("d"));
    let steps = AggregateOptions::new;
    let run = |options: AggregateOptions| engine.aggregate("i", "@d.en:shoes", &options);
    // The name in the expression is the one the value was loaded under.
    for (loaded, source) in [
        (steps().load_all(), "upper(@description.en)"),
        (steps().load(&["description.en"]), "upper(@description.en)"),
        (steps().load(&["d.en"]), "upper(@d.en)"),
    ] {
        let rows = run(loaded.apply(source, "up")).unwrap().rows;
        assert_eq!(rows.len(), 1, "{source}");
        assert!(
            rows[0].contains(&("up".to_owned(), Val::Text(b"RED SHOES".to_vec()))),
            "{rows:?}"
        );
    }
    for source in ["upper(@d.fr)", "upper(@description.fr)"] {
        let error = run(steps().load_all().apply(source, "up")).unwrap_err();
        assert!(error.to_string().contains("en, es"), "{error}");
    }
}

#[test]
fn an_index_filter_reads_the_hash_field_by_the_bare_name() {
    let engine = engine();
    let index = |filter: &str| IndexDefinition::new("i").field(described()).filter(filter);
    engine.create_index(&index("@description == 'a'")).unwrap();
    put(
        &engine,
        "1",
        &[("description", "a"), ("description.en", "shoes")],
    );
    put(&engine, "2", &[("description.en", "shoes")]);
    let options = SearchOptions::new();
    assert_eq!(found(&engine, "@description:shoes", &options), ["1"]);
}

#[test]
fn an_index_without_languages_reads_a_dot_as_before() {
    let engine = stored(IndexField::text("note"));
    for query in ["@title.en:shoes", "@none.en:shoes"] {
        let error = failure(&engine, "i", query, &SearchOptions::new());
        assert!(error.contains("Syntax error"), "{error}");
    }
    assert_eq!(found(&engine, "shoes.shoes", &SearchOptions::new()), ["3"]);
}

#[test]
fn a_field_may_have_at_most_64_languages() {
    let codes: Vec<String> = (0..65).map(|i| format!("en-{i}")).collect();
    let with = |count: usize| {
        let languages: Vec<_> = codes[..count].iter().map(|c| (&**c, "standard")).collect();
        IndexField::text("body").languages(&languages)
    };
    let limit = "field `body` has 65 languages: a field may have at most 64";
    assert_eq!(refused(&[with(65)]), limit);
    let engine = stored(described());
    let error = engine.alter_index("i", &[with(65)]).unwrap_err();
    assert_eq!(error.to_string(), limit);
    // The limit is that of one field, not of the index.
    engine.alter_index("i", &[with(64)]).unwrap();
    let mut def = engine.definition("i").unwrap();
    assert_eq!(def.attributes.len(), 67);
    assert_eq!(decode("i", &encode(&def)), Some(def.clone()));
    // One more, in a definition made by hand and in the bytes of a stored one.
    let mut more = def.attributes[66].clone();
    more.identifier = "body.fr".to_owned();
    more.alias = "body.fr".to_owned();
    more.language = Some("fr".to_owned());
    def.attributes.push(more);
    assert_eq!(def.check_analyzers().unwrap_err().to_string(), limit);
    assert_eq!(decode("i", &encode(&def)), None);
    let database = Database::new(Config::default());
    let definitions = database
        .create_collection(rations::registry::INDEXES, Schema::new())
        .unwrap();
    definitions
        .insert("i", &[("def", &encode(&def)[..])])
        .unwrap();
    let error = Rations::over(database).definition("i").unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("the definition of index 'i' is damaged: {limit}")
    );
}

#[test]
fn a_name_given_again_adds_nothing() {
    let engine = stored(described());
    let text = |fields: Vec<String>| {
        SearchOptions::new().text(TextQuery {
            words: "shoes".to_owned(),
            fields,
            ..TextQuery::default()
        })
    };
    let many = vec!["description"; 50_000];
    let names = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
    let shown = |query: &str, options: SearchOptions| {
        let options = options.with_scores().explain_score();
        format!("{:?}", engine.search("i", query, &options).unwrap())
    };
    let new = SearchOptions::new;
    let marked = |fields: &[&str]| {
        new().highlight_with(Highlight {
            fields: names(fields),
            ..Highlight::default()
        })
    };
    for (once, again) in [
        (text(names(&many[..1])), text(names(&many))),
        (
            text(names(&["description.es", "description.en"])),
            text(names(&["description.es", "description", "description.en"])),
        ),
        (new().in_fields(&many[..1]), new().in_fields(&many)),
        (marked(&many[..1]), marked(&many)),
    ] {
        let query = if format!("{once:?}").contains("text: Some") {
            ""
        } else {
            "shoes"
        };
        assert_eq!(shown(query, once), shown(query, again));
    }
}

#[test]
fn a_field_may_be_named_like_the_word_before_the_languages() {
    for name in ["languageversions", "LANGUAGEVERSIONS"] {
        for first in [
            IndexField::text("a"),
            IndexField::text("a").languages(&BOTH),
        ] {
            for second in [
                IndexField::text(name),
                IndexField::text(name).alias("b"),
                IndexField::text("b").alias(name),
                IndexField::text(name).languages(&BOTH),
                IndexField::tag(name),
            ] {
                let index = IndexDefinition::new("i").field(first.clone());
                let created = engine();
                created
                    .create_index(&index.clone().field(second.clone()))
                    .unwrap();
                let altered = engine();
                altered.create_index(&index).unwrap();
                altered
                    .alter_index("i", &[IndexField::text("c"), second.clone()])
                    .unwrap();
                let made = |engine: &Rations| engine.definition("i").unwrap().attributes;
                let alone = definition(second.clone()).attributes;
                assert!(made(&created).ends_with(&alone), "{second:?}");
                assert!(made(&altered).ends_with(&alone), "{second:?}");
                let field = &alone[0];
                for engine in [created, altered] {
                    put(&engine, "1", &[(field.identifier.as_str(), "shoes")]);
                    let query = format!("@{}:{{shoes}}", field.alias);
                    assert_eq!(found(&engine, &query, &SearchOptions::new()), ["1"]);
                }
            }
        }
    }
}

#[test]
fn an_empty_version_is_there_for_a_text_of_stopwords_only() {
    for field in [described(), described().index_empty()] {
        let engine = stored(field);
        put(&engine, "4", &[("description.en", "")]);
        let find = |words: &str| {
            let text = TextQuery {
                words: words.to_owned(),
                fields: vec!["description".to_owned()],
                language: Some("en".to_owned()),
                ..TextQuery::default()
            };
            found(&engine, "*", &SearchOptions::new().text(text))
        };
        // Record 2 and 3 do not have the English version.
        assert_eq!(find("the"), ["1", "4"]);
        assert_eq!(find("the shoes"), ["1"]);
    }
}

#[test]
fn a_language_decides_what_is_found_scored_and_marked() {
    let search = |spanish: &str| {
        let engine = engine();
        let index = IndexDefinition::new("i").field(described());
        engine.create_index(&index).unwrap();
        put(&engine, "1", &[("description.en", "red shoes")]);
        put(
            &engine,
            "2",
            &[("description.en", "red shoes"), ("description.es", spanish)],
        );
        let text = TextQuery {
            words: "shoes".to_owned(),
            language: Some("en".to_owned()),
            ..TextQuery::default()
        };
        let options = SearchOptions::new().text(text).with_scores().highlight();
        engine.search("i", "", &options).unwrap()
    };
    // The same English text is the same score, so the key decides.
    for spanish in ["una chaqueta azul muy larga", "shoes shoes shoes"] {
        let found = search(spanish);
        assert_eq!(keys(&found), ["1", "2"], "{spanish}");
        assert_eq!(found.documents[0].score, found.documents[1].score);
    }
    let fields = &search("shoes shoes shoes").documents[1].fields;
    for (name, value) in [
        ("description.en", "red <b>shoes</b>"),
        ("description.es", "shoes shoes shoes"),
    ] {
        let expected = (name.as_bytes().to_vec(), value.as_bytes().to_vec());
        assert!(fields.contains(&expected), "{name}");
    }
}
