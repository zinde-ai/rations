//! Round trips for an ordered custom analyzer in a snapshot and the encoded write log.

mod common;

use common::{keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::log::LogEntry;

fn definition() -> IndexDefinition {
    IndexDefinition::new("i")
        .analyzer(
            "folded",
            AnalyzerDef {
                tokenizer: Tokenizer::Standard,
                filters: vec![
                    Filter::Lowercase,
                    Filter::EnglishStopwords,
                    Filter::FoldAccents,
                ],
            },
        )
        .field(IndexField::text("title").analyzer("folded"))
}

fn seed(engine: &Rations) {
    engine.create_index(&definition()).unwrap();
    put(engine, "coffee", &[("title", "THE thé café")]);
}

fn check(engine: &Rations) {
    let loaded = engine.index_info("i").unwrap().definition;
    assert_eq!(
        loaded.analyzers,
        [(
            "folded".to_owned(),
            AnalyzerDef {
                tokenizer: Tokenizer::Standard,
                filters: vec![
                    Filter::Lowercase,
                    Filter::EnglishStopwords,
                    Filter::FoldAccents
                ],
            }
        )]
    );
    for query in ["cafe", "café", "thé"] {
        let page = engine.search("i", query, &SearchOptions::new()).unwrap();
        assert_eq!(keys(&page), ["coffee"], "{query}");
    }
}

#[test]
fn fold_accents_survives_log_replay() {
    let primary = Rations::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    seed(&primary);
    // The log creates the engine's own collections too, so the engine opens after the replay.
    let replica = Database::new(Config::default());
    let mut wrote_filter_name = false;
    for entry in primary.db().log_from(1).unwrap() {
        let encoded = entry.encode();
        wrote_filter_name |= encoded
            .windows(b"fold_accents".len())
            .any(|part| part == b"fold_accents");
        let decoded = LogEntry::decode(&encoded).unwrap();
        replica.apply(&decoded).unwrap();
    }
    assert!(wrote_filter_name, "the log stores the filter by name");
    check(&Rations::over(replica));
}

#[test]
fn fold_accents_survives_a_snapshot() {
    let dir = std::env::temp_dir().join(format!("rations-fold-filter-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let open = || {
        Rations::over(
            Database::open(Config {
                snapshot_dir: Some(dir.clone()),
                snapshot_interval: None,
                ..Config::default()
            })
            .unwrap(),
        )
    };
    let engine = open();
    seed(&engine);
    engine.db().snapshot().unwrap();
    engine.db().close();
    drop(engine);
    let restored = open();
    // Drop both databases before cleaning up the test directory.
    let loaded = restored.index_info("i").map(|info| info.definition);
    let search = restored.search("i", "cafe", &SearchOptions::new());
    restored.db().close();
    drop(restored);
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(
        loaded.unwrap().analyzers[0].1.filters,
        [
            Filter::Lowercase,
            Filter::EnglishStopwords,
            Filter::FoldAccents
        ]
    );
    assert_eq!(keys(&search.unwrap()), ["coffee"]);
}
