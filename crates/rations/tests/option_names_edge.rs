//! Edge cases of fields named like an option of a field: after a field with options of its own,
//! in a refused change, and through a snapshot.

mod common;

use std::num::NonZeroUsize;

use common::{engine, keys, put};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::index::Attribute;

/// The option words of a field.
const OPTIONS: [&str; 13] = [
    "sortable",
    "unf",
    "noindex",
    "indexmissing",
    "indexempty",
    "casesensitive",
    "separator",
    "nostem",
    "withsuffixtrie",
    "weight",
    "analyzer",
    "languageversions",
    "phonetic",
];

/// The fields that an engine keeps for a definition of `fields`.
fn kept(fields: &[IndexField]) -> Vec<Attribute> {
    let engine = engine();
    let index = fields
        .iter()
        .cloned()
        .fold(IndexDefinition::new("i"), IndexDefinition::field);
    engine
        .create_index(&index)
        .unwrap_or_else(|e| panic!("{fields:?}: {e}"));
    engine.definition("i").unwrap().attributes
}

/// Whatever options the field before has, neither field changes with the name of the second one.
#[test]
fn the_name_of_a_field_changes_no_option_of_its_neighbour() {
    let before = [
        IndexField::tag("a").separator(';').case_sensitive(),
        IndexField::tag("a").index_missing().index_empty(),
        IndexField::tag("a").with_suffix_trie().sortable().unf(),
        IndexField::tag("a").alias("tag").no_index(),
        IndexField::text("a").weight(3.0).no_stem(),
        IndexField::text("a").analyzer("english").sortable(),
        IndexField::text("a").languages(&[("en", "english"), ("es", "standard")]),
        IndexField::numeric("a").sortable().unf(),
        IndexField::numeric("a").index_missing(),
    ];
    let after = |name: &str| {
        [
            IndexField::tag(name).separator('|').index_empty(),
            IndexField::text(name).weight(2.0).sortable(),
            IndexField::numeric(name).no_index(),
            IndexField::tag(name).alias("shown"),
        ]
    };
    for first in before {
        for (n, plain) in after("plain").into_iter().enumerate() {
            let mut wanted = kept(&[first.clone(), plain]);
            for name in OPTIONS {
                // The last one: a field with languages is kept as one entry per language.
                let last = wanted.last_mut().unwrap();
                last.identifier = name.to_owned();
                if n != 3 {
                    last.alias = name.to_owned();
                }
                let found = kept(&[first.clone(), after(name)[n].clone()]);
                assert_eq!(found, wanted, "{name} after {first:?}");
            }
        }
    }
}

/// A refused change leaves the index as it was, and the error has the plain name.
#[test]
fn a_refused_field_named_like_an_option_changes_nothing() {
    for name in OPTIONS {
        let engine = engine();
        let index = IndexDefinition::new("i").field(IndexField::tag("a"));
        engine
            .create_index(&index.field(IndexField::tag(name)))
            .unwrap();
        let before = engine.definition("i").unwrap();
        let error = engine
            .alter_index("i", &[IndexField::tag("b"), IndexField::tag(name)])
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("Duplicate field in schema - {name}")
        );
        assert_eq!(engine.definition("i").unwrap(), before, "{name}");
    }
}

#[test]
fn a_snapshot_keeps_the_fields_named_like_an_option() {
    let dir = std::env::temp_dir().join(format!("rations-option-names-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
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
    let (made, added) = OPTIONS.split_at(6);
    let tags = |names: &[&str]| -> Vec<_> { names.iter().map(|n| IndexField::tag(n)).collect() };
    let before = {
        let engine = open();
        let index = IndexDefinition::new("i").field(IndexField::tag("a"));
        engine
            .create_index(&tags(made).into_iter().fold(index, IndexDefinition::field))
            .unwrap();
        engine.alter_index("i", &tags(added)).unwrap();
        for name in OPTIONS {
            put(&engine, &format!("k:{name}"), &[(name, "red")]);
        }
        engine.db().snapshot().unwrap();
        engine.definition("i").unwrap()
    };
    let engine = open();
    assert_eq!(engine.definition("i").unwrap(), before);
    for name in OPTIONS {
        let query = format!("@{name}:{{red}}");
        let found = engine.search("i", &query, &SearchOptions::new()).unwrap();
        assert_eq!(keys(&found), [format!("k:{name}")]);
    }
    // The fields can still be told from options after the reload.
    engine
        .alter_index("i", &[IndexField::tag("b"), IndexField::tag("Weight")])
        .unwrap();
    assert_eq!(engine.definition("i").unwrap().attributes.len(), 16);
    let _ = std::fs::remove_dir_all(&dir);
}
