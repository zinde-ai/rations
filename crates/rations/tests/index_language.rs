//! The language of an index: the analyzer that its text fields without one of their own get, also a
//! field that is added later, and the languages that are refused.

mod common;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

/// Each language with stems, a text in it, and another form of one of its words.
const STEMMED: [(&str, &str, &str); 17] = [
    ("spanish", "zapatos rojos", "zapato"),
    ("english", "running shoes", "shoe"),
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
];

/// The index `i` over every hash, in `language`.
fn index(language: &str) -> IndexDefinition {
    IndexDefinition::new("i").language(language)
}

fn lowercase() -> AnalyzerDef {
    AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![Filter::Lowercase],
    }
}

/// The fields of `i` as `index_info` shows them: the name and the analyzer of each.
fn shown(engine: &Rations) -> Vec<(String, Option<String>)> {
    let info = engine.index_info("i").unwrap();
    let attributes = info.definition.attributes.iter();
    attributes
        .map(|a| (a.alias.clone(), a.analyzer_name().map(str::to_owned)))
        .collect()
}

fn fields(wanted: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
    let owned = |(name, analyzer): &(&str, Option<&str>)| {
        ((*name).to_owned(), (*analyzer).map(str::to_owned))
    };
    wanted.iter().map(owned).collect()
}

/// The stems that the built-in analyzer `name` makes of `text`.
fn stems(engine: &Rations, name: &str, text: &str) -> Vec<Vec<u8>> {
    let analyzer = AnalyzerRef::Builtin(name.to_owned());
    let terms = engine.analyze(analyzer, text.as_bytes()).unwrap();
    let texts = terms.into_iter().map(|term| term.text);
    texts.filter(|text| text.starts_with(b"+")).collect()
}

/// The keys that `query` finds in the index `i`, sorted.
fn found(engine: &Rations, query: &str) -> Vec<String> {
    let result = engine.search("i", query, &SearchOptions::new());
    let mut keys = keys(&result.expect(query));
    keys.sort();
    keys
}

/// The error of creating `index`, which leaves no index behind.
fn refused(index: &IndexDefinition) -> String {
    let engine = engine();
    let error = engine.create_index(index).expect_err("refused").to_string();
    assert!(engine.list_indexes().unwrap().is_empty(), "{error}");
    error
}

// ---- C1 ----

#[test]
fn a_text_field_without_an_analyzer_follows_each_language_with_stems() {
    for (language, stored, base) in STEMMED {
        let engine = engine();
        engine
            .create_index(&index(language).field(IndexField::text("t")))
            .unwrap_or_else(|error| panic!("{language}: {error}"));
        put(&engine, "d:1", &[("t", stored)]);
        put(&engine, "d:2", &[("t", "x1")]);
        assert_eq!(shown(&engine), fields(&[("t", Some(language))]));
        assert_eq!(found(&engine, base), ["d:1"], "{language}");
        assert_eq!(found(&engine, &format!("@t:{base}")), ["d:1"]);

        let name = shown(&engine)[0].1.clone().unwrap();
        let of_base = stems(&engine, &name, base);
        assert_eq!(of_base.len(), 1, "{language}");
        assert!(
            stems(&engine, &name, stored).contains(&of_base[0]),
            "{language}"
        );
    }
}

#[test]
fn the_stopwords_are_those_of_the_language() {
    let engine = engine();
    let spanish = index("spanish").field(IndexField::text("t"));
    engine.create_index(&spanish).unwrap();
    put(&engine, "d:1", &[("t", "zapatos rojos")]);
    put(&engine, "d:2", &[("t", "the end")]);
    // `los` is not looked for, and `the` is a word like any other.
    assert_eq!(found(&engine, "los zapato"), ["d:1"]);
    assert_eq!(found(&engine, "the"), ["d:2"]);
}

#[cfg(feature = "chinese")]
#[test]
fn a_language_without_stems_is_taken_too() {
    let engine = engine();
    let chinese = index("chinese").field(IndexField::text("t"));
    engine.create_index(&chinese).unwrap();
    put(&engine, "d:1", &[("t", "我来到北京清华大学")]);
    assert_eq!(shown(&engine), fields(&[("t", Some("chinese"))]));
    assert_eq!(found(&engine, "大学"), ["d:1"]);
}

/// Without the dictionary the error is that of a field with the analyzer, also without a text field.
#[cfg(all(feature = "japanese", feature = "korean"))]
#[test]
fn a_language_whose_dictionary_is_missing_is_refused_as_its_analyzer_is() {
    for language in ["japanese", "korean"] {
        let named = IndexDefinition::new("i").field(IndexField::text("t").analyzer(language));
        let wanted = refused(&named);
        for field in [IndexField::text("t"), IndexField::tag("t")] {
            assert_eq!(refused(&index(language).field(field)), wanted);
        }
    }
}

// ---- C2 ----

/// A field of each kind, its names starting with `prefix`, and what an index in Spanish shows.
fn mixed(prefix: &str) -> (Vec<IndexField>, Vec<(String, Option<String>)>) {
    let name = |name: &str| format!("{prefix}{name}");
    let both = [("en", "english"), ("fr", "standard")];
    let made = vec![
        IndexField::text(&name("plain")),
        IndexField::text(&name("english")).analyzer("english"),
        IndexField::text(&name("keyword")).analyzer("keyword"),
        IndexField::text(&name("own")).analyzer("mine"),
        IndexField::text(&name("unstemmed")).no_stem(),
        IndexField::text(&name("versions")).languages(&both),
        IndexField::text(&name("unindexed")).no_index(),
        IndexField::tag(&name("tag")),
        IndexField::numeric(&name("number")),
    ];
    let wanted = [
        ("plain", Some("spanish")),
        ("english", Some("english")),
        ("keyword", Some("keyword")),
        ("own", Some("mine")),
        ("unstemmed", Some("standard")),
        ("versions.en", Some("english")),
        ("versions.fr", Some("standard")),
        ("unindexed", None),
        ("tag", None),
        ("number", None),
    ];
    let wanted = wanted.map(|(field, analyzer)| (name(field), analyzer.map(str::to_owned)));
    (made, wanted.to_vec())
}

#[test]
fn a_field_that_says_how_it_is_analyzed_keeps_that() {
    let engine = engine();
    let (made, mut wanted) = mixed("");
    let definition = index("spanish").analyzer("mine", lowercase());
    let definition = made.into_iter().fold(definition, IndexDefinition::field);
    engine.create_index(&definition).unwrap();
    assert_eq!(shown(&engine), wanted);

    put(&engine, "d:1", &[("plain", "zapatos"), ("own", "botas")]);
    put(
        &engine,
        "d:2",
        &[("english", "shoes"), ("unstemmed", "gatos")],
    );
    assert_eq!(found(&engine, "@plain:zapata"), ["d:1"]);
    assert_eq!(found(&engine, "@english:shoe"), ["d:2"]);
    assert_eq!(found(&engine, "@own:botas"), ["d:1"]);
    assert!(found(&engine, "@own:bota").is_empty());
    assert!(found(&engine, "@unstemmed:gato").is_empty());

    // The same holds for fields that are added.
    let (added, more) = mixed("new_");
    engine.alter_index("i", &added).unwrap();
    wanted.extend(more);
    assert_eq!(shown(&engine), wanted);
}

// ---- C3 ----

#[test]
fn an_added_field_follows_the_language_in_records_stored_before() {
    // With a text field from the start, and with none.
    for first in [IndexField::text("title"), IndexField::tag("title")] {
        let engine = engine();
        put(
            &engine,
            "d:1",
            &[("body", "Los zapatos"), ("note", "Gatos")],
        );
        engine
            .create_index(&index("Spanish").field(first))
            .expect("create");
        engine
            .alter_index("i", &[IndexField::text("body")])
            .unwrap();
        assert_eq!(shown(&engine)[1], fields(&[("body", Some("spanish"))])[0]);
        // The English stems would find `zapato`, but not `zapata`.
        assert_eq!(found(&engine, "@body:zapato"), ["d:1"]);
        assert_eq!(found(&engine, "@body:zapata"), ["d:1"]);

        // The definition is written again with a synonym group, and without it.
        engine
            .set_synonym_group("i", "shoes", &["zapato", "bota"])
            .unwrap();
        engine
            .alter_index("i", &[IndexField::text("note")])
            .unwrap();
        assert_eq!(shown(&engine)[2], fields(&[("note", Some("spanish"))])[0]);
        assert_eq!(found(&engine, "@note:gata"), ["d:1"]);
        engine.delete_synonym_group("i", "shoes").unwrap();
        engine
            .alter_index("i", &[IndexField::text("last")])
            .unwrap();
        assert_eq!(shown(&engine)[3], fields(&[("last", Some("spanish"))])[0]);

        let again = engine.alter_index("i", &[IndexField::text("note")]);
        let error = again.unwrap_err().to_string();
        assert!(error.contains("Duplicate field"), "{error}");
    }
}

// ---- C4 ----

#[test]
fn a_language_is_read_in_any_case() {
    for language in ["Spanish", "SPANISH", "sPaNiSh"] {
        let engine = engine();
        engine
            .create_index(&index(language).field(IndexField::text("t")))
            .unwrap();
        assert_eq!(shown(&engine), fields(&[("t", Some("spanish"))]));
    }
}

#[test]
fn another_language_is_refused_by_name_and_makes_no_index() {
    // No language, analyzers that are none, and names that only look like one.
    for language in [
        "klingon",
        "Klingon",
        "standard",
        "keyword",
        "es",
        " spanish",
        "spanish\0",
        "ｓｐａｎｉｓｈ",
        "TURKİSH",
    ] {
        for field in [IndexField::text("t"), IndexField::tag("t")] {
            assert_eq!(
                refused(&index(language).field(field)),
                format!("the language {language} is not supported by Rations")
            );
        }
    }
}

#[test]
fn a_custom_analyzer_is_no_language() {
    for field in [IndexField::text("t"), IndexField::tag("t")] {
        let index = index("mine").analyzer("mine", lowercase()).field(field);
        assert_eq!(
            refused(&index),
            "the language mine is not supported by Rations"
        );
    }
}
