//! Proofs for snapshots of indexes (`docs/FEATURES.md`): a snapshot written by an older version
//! of Rations still loads and its fields match as they did.

mod common;

use std::fs;
use std::num::NonZeroUsize;
use std::sync::Arc;

use common::keys;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::ManualClock;

/// The keys `query` finds in `shop`, sorted.
fn found(engine: &Rations, query: &str) -> Vec<String> {
    let mut found = keys(
        &engine
            .search("shop", query, &SearchOptions::new().no_content())
            .expect(query),
    );
    found.sort();
    found
}

/// A snapshot written before the index definition named analyzers (by the code of `221c206`,
/// kept in `tests/fixtures/before-t276.rsnap`: the index `shop` over `item:*` with the text
/// fields `title` and `brand` (`NOSTEM`), the tag `cat` and the number `price`, and two
/// hashes) still loads. Its fields have no analyzer named, show the analyzer their options
/// mean, and match their words and stems as before.
#[test]
fn an_old_snapshot_loads_with_the_old_word_matching() {
    let dir = std::env::temp_dir().join(format!("rations-t276-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("temp dir");
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/before-t276.rsnap"
    );
    fs::copy(fixture, dir.join("snapshot-00000001797979475122.rsnap")).expect("copy");
    let db = Database::open(Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
        ..Config::default()
    })
    .expect("open");
    let engine = Rations::over(db);

    let definition = engine.index_info("shop").expect("info").definition;
    assert!(definition.analyzers.is_empty());
    assert!(definition.attributes.iter().all(|a| a.analyzer.is_none()));
    let shown: Vec<_> = definition
        .attributes
        .iter()
        .map(|a| (a.alias.as_str(), a.analyzer_name()))
        .collect();
    assert_eq!(
        shown,
        [
            ("title", Some("english")),
            ("brand", Some("standard")),
            ("cat", None),
            ("price", None),
        ]
    );

    // `title` matches its words and their English stems; `brand` (NOSTEM) its exact words.
    assert_eq!(found(&engine, "@title:runs"), ["item:1"]);
    assert_eq!(found(&engine, "@title:shoe"), ["item:1"]);
    assert_eq!(found(&engine, "@title:(red hat)"), ["item:2"]);
    assert_eq!(found(&engine, "@brand:boots"), ["item:1"]);
    assert!(found(&engine, "@brand:boot").is_empty());
    assert_eq!(found(&engine, "@cat:{hats}"), ["item:2"]);

    // Written again, the definition keeps its shape and the index keeps matching.
    engine.db().snapshot().expect("snapshot");
    drop(engine);
    let again = Rations::over(
        Database::open(Config {
            shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
            ..Config::default()
        })
        .expect("reopen"),
    );
    assert_eq!(
        again.index_info("shop").expect("info").definition,
        definition
    );
    assert_eq!(found(&again, "@title:runs"), ["item:1"]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_priority_survives_a_snapshot() {
    let dir = std::env::temp_dir().join(format!("rations-priority-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("temp dir");
    let open = || {
        let config = Config {
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..Config::default()
        };
        Rations::over(Database::open(config).expect("open"))
    };
    let engine = open();
    let shop = IndexDefinition::new("shop").field(IndexField::tag("cat"));
    engine.create_index(&shop.priority(7)).expect("create");
    engine.db().snapshot().expect("snapshot");
    drop(engine);
    let again = open().index_info("shop").expect("info").definition;
    assert_eq!(again.priority, 7);
    let _ = fs::remove_dir_all(&dir);
}

/// `spanish` was a free name before it became a built-in analyzer. The snapshot
/// `tests/fixtures/before-t290.rsnap`, written by the code of `e0e677a`, has the index `shop` over
/// `item:*` with a custom analyzer of that name (words in lower case, no stopwords, no stems) on
/// `title`, and two hashes. Searches go on with that analyzer, also after a close and an open.
#[test]
fn an_older_index_searches_with_its_own_analyzer_called_spanish() {
    let dir = std::env::temp_dir().join(format!("rations-spanish-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("temp dir");
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/before-t290.rsnap"
    );
    fs::copy(fixture, dir.join("snapshot-00000001798213373123.rsnap")).expect("copy");
    let open = || {
        let config = Config {
            shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..Config::default()
        };
        Rations::over(Database::open(config).expect("open"))
    };
    let check = |engine: &Rations| {
        // The built-in analyzer drops `el` and finds `zapatos` for `zapato`. Both cut at `«`.
        assert_eq!(found(engine, "el"), ["item:1"]);
        assert_eq!(found(engine, "zapato"), ["item:1"]);
        assert_eq!(found(engine, "«zapatos»"), ["item:2"]);
        assert_eq!(found(engine, "«zap*"), ["item:1", "item:2"]);
        assert_eq!(found(engine, "zapatos"), ["item:2"]);
    };
    let engine = open();
    check(&engine);
    engine
        .hash_set("item:3", &[("title", b"para el mes".as_slice())])
        .expect("write");
    engine.db().close();
    drop(engine);

    let again = open();
    assert_eq!(found(&again, "el"), ["item:1", "item:3"]);
    assert!(again.delete("item:3"));
    check(&again);
    let _ = fs::remove_dir_all(&dir);
}
