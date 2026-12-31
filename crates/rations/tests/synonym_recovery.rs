//! Synonym changes survive log replay, catch-up from an earlier snapshot, and a fresh snapshot.

mod common;

use common::put;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::{index, registry};

// The synonym section of a stored definition, using the existing length-prefixed format.
const LEGACY_GROUPS: &[u8] = b"\x08\0\0\0SYNONYMS\x01\0\0\x002\
    \x04\0\0\0cars\x01\0\0\x002\x03\0\0\0car\x05\0\0\0sedan\
    \x05\0\0\0v\xc3\xa9lo\x01\0\0\x002\x04\0\0\0bike\x05\0\0\0cycle";

fn rows(engine: &Rations, query: &str) -> Vec<(String, f64)> {
    let result = engine
        .search("ads", query, &SearchOptions::new().with_scores())
        .unwrap();
    assert_eq!(result.total, result.documents.len() as u64);
    result
        .documents
        .into_iter()
        .map(|doc| (doc.key, doc.score.unwrap()))
        .collect()
}

#[test]
fn log_and_snapshot_recover_replaced_and_deleted_groups() {
    let source = Rations::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    source
        .create_index(&IndexDefinition::new("ads").field(IndexField::text("title")))
        .unwrap();
    for (key, title) in [
        ("old", "auto"),
        ("new", "sedan sedan"),
        ("literal", "car"),
        ("removed", "skiff"),
        ("kept", "cycle"),
    ] {
        put(&source, key, &[("title", title)]);
    }
    source
        .set_synonym_group("ads", "cars", &["car", "auto"])
        .unwrap();
    source
        .set_synonym_group("ads", "boats", &["boat", "skiff"])
        .unwrap();

    let mut before = Vec::new();
    source.db().snapshot_to(&mut before).unwrap();
    let following = source.db().latest_lsn() + 1;

    source
        .set_synonym_group("ads", "cars", &["car", "sedan"])
        .unwrap();
    source
        .set_synonym_group("ads", "vélo", &["bike", "cycle"])
        .unwrap();
    source.delete_synonym_group("ads", "boats").unwrap();
    let fields = source.db().collection(registry::INDEXES).unwrap();
    let (_, stored) = fields
        .get("ads")
        .unwrap()
        .into_iter()
        .find(|(name, _)| &**name == "def")
        .unwrap();
    assert!(stored.ends_with(LEGACY_GROUPS));
    let replica = Database::new(Config::default());
    for entry in source.db().log_from(1).unwrap() {
        replica.apply(&entry).unwrap();
    }
    let caught_up = Database::new(Config::default());
    let tail = source.db().log_from(following).unwrap();
    caught_up.restore(before.as_slice(), &tail).unwrap();
    let mut after = Vec::new();
    source.db().snapshot_to(&mut after).unwrap();
    let restored = Database::new(Config::default());
    restored.restore(after.as_slice(), &[]).unwrap();

    let groups = [
        ("cars".into(), vec!["car".into(), "sedan".into()]),
        ("vélo".into(), vec!["bike".into(), "cycle".into()]),
    ];
    assert_eq!(
        index::decode_stored("ads", &stored)
            .unwrap()
            .synonyms
            .groups(),
        groups
    );
    for (path, db) in [
        ("log replay", replica),
        ("snapshot with later log entries", caught_up),
        ("current snapshot", restored),
    ] {
        // Open the search engine over the database after it has replayed or restored its records.
        let recovered = Rations::over(db);
        assert_eq!(recovered.synonym_groups("ads").unwrap(), groups, "{path}");
        for (query, expected) in [
            ("car", &["literal", "new"][..]),
            ("auto", &["old"]),
            ("boat", &[]),
            ("bike", &["kept"]),
        ] {
            let found = rows(&recovered, query);
            assert_eq!(found, rows(&source, query), "{path}: {query}");
            let mut keys: Vec<_> = found.iter().map(|(key, _)| key.as_str()).collect();
            keys.sort_unstable();
            assert_eq!(keys, expected, "{path}: {query}");
        }
    }
}
