//! An index without a language, and one in `english`, keep the bytes of their stored definition, their
//! analyzers and their results.

mod common;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::index::{decode, encode};

/// The keys that `query` finds in the index `i`, sorted.
fn found(engine: &Rations, query: &str) -> Vec<String> {
    let result = engine.search("i", query, &SearchOptions::new());
    let mut keys = keys(&result.expect(query));
    keys.sort();
    keys
}

/// The bytes of a definition: each part after its length.
fn bytes(parts: &[&str]) -> Vec<u8> {
    let part = |part: &&str| [&(part.len() as u32).to_le_bytes(), part.as_bytes()].concat();
    parts.iter().flat_map(part).collect()
}

/// `index`, which is named `i`, without a language and in English.
fn both(index: &IndexDefinition) -> [IndexDefinition; 3] {
    let index = || index.clone();
    [
        index(),
        index().language("english"),
        index().language("English"),
    ]
}

#[test]
fn the_stored_bytes_are_the_ones_from_before() {
    let small = IndexDefinition::new("i")
        .prefix("p:")
        .field(IndexField::text("title"))
        .field(IndexField::tag("cat"));
    let small_bytes = bytes(&SMALL);
    let filters = vec![Filter::Lowercase];
    let tokenizer = Tokenizer::Keyword;
    let big = IndexDefinition::new("i")
        .analyzer("whole", AnalyzerDef { tokenizer, filters })
        .priority(7)
        .field(IndexField::text("a"))
        .field(IndexField::text("b").analyzer("whole"))
        .field(IndexField::text("c").analyzer("spanish"))
        .field(IndexField::text("d").no_stem())
        .field(IndexField::text("e").languages(&[("es", "spanish")]));
    let big_bytes = bytes(&BIG);
    for (index, group, wanted) in [(&small, false, small_bytes), (&big, true, big_bytes)] {
        for index in both(index) {
            let engine = engine();
            engine.create_index(&index).unwrap();
            if group {
                engine.set_synonym_group("i", "g", &["x", "y"]).unwrap();
            }
            let def = engine.definition("i").unwrap();
            let stored = encode(&def);
            assert_eq!(
                String::from_utf8_lossy(&stored),
                String::from_utf8_lossy(&wanted)
            );
            assert_eq!(decode("i", &wanted), Some(def));
        }
    }
}

/// One prefix, then two fields: two names, the type and the flags of each.
const SMALL: [&str; 11] = [
    "1", "p:", "2", "title", "title", "TEXT", "142464", "cat", "cat", "TAG", "11280",
];

/// The fields, the analyzer of each that names one after its flags, the score, the options, no filter,
/// the custom analyzer, the priority and the synonym group.
const BIG: [&str; 41] = [
    "1",
    "",
    "5",
    "a",
    "a",
    "TEXT",
    "142464",
    "b",
    "b",
    "TEXT",
    "1191040",
    "whole",
    "c",
    "c",
    "TEXT",
    "1191040",
    "spanish",
    "d",
    "d",
    "TEXT",
    "76928",
    "e.es",
    "e.es",
    "TEXT",
    "3288192",
    "spanish",
    "4607182418800017408",
    "0",
    "",
    "1",
    "whole",
    "keyword",
    "1",
    "lowercase",
    "7",
    "SYNONYMS",
    "1",
    "g",
    "2",
    "x",
    "y",
];

#[test]
fn the_analyzers_and_the_results_are_those_of_english() {
    let index = IndexDefinition::new("i")
        .field(IndexField::text("a"))
        .field(IndexField::text("b").no_stem())
        .field(IndexField::text("c").analyzer("spanish"))
        .field(IndexField::text("d").no_index());
    for index in both(&index) {
        let engine = engine();
        engine.create_index(&index).unwrap();
        put(&engine, "1", &[("a", "the shoes"), ("later", "red boots")]);
        put(&engine, "2", &[("b", "shoes"), ("c", "zapatos")]);
        engine
            .alter_index("i", &[IndexField::text("later")])
            .unwrap();
        let def = engine.index_info("i").unwrap().definition;
        let named: Vec<_> = def.attributes.iter().map(|a| a.analyzer_name()).collect();
        let wanted = [
            Some("english"),
            Some("standard"),
            Some("spanish"),
            None,
            Some("english"),
        ];
        assert_eq!(named, wanted);
        assert_eq!(found(&engine, "shoe"), ["1"]);
        assert_eq!(found(&engine, "@a:(the shoe)"), ["1"]);
        assert_eq!(found(&engine, "@later:boot"), ["1"]);
        assert_eq!(found(&engine, "zapato"), ["2"]);
    }
}
