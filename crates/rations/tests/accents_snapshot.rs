//! A snapshot written before the built-in analyzers folded accents.

use rations::db::{Config, Database};
use rations::engine::{Rations, SearchOptions};

#[test]
fn accents_are_folded_after_a_load() {
    let dir = std::env::temp_dir().join(format!("rations-before-fold-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    // Written by e0425669 with English title and standard plain fields, both containing café.
    std::fs::write(
        dir.join("snapshot-00000001798736222291.rsnap"),
        include_bytes!("fixtures/before-fold-accents.rsnap"),
    )
    .unwrap();
    let engine = Rations::over(
        Database::open(Config {
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..Config::default()
        })
        .unwrap(),
    );
    let stored = engine.hash_get("coffee", "title").unwrap().unwrap();
    let queries = ["@title:café", "@plain:café", "@title:cafe", "@plain:cafe"];
    let pages = queries.map(|query| engine.search("i", query, &SearchOptions::new()).unwrap());
    engine.db().close();
    drop(engine);
    std::fs::remove_dir_all(dir).unwrap();

    assert_eq!(stored, "café".as_bytes());
    for (query, page) in queries.into_iter().zip(pages) {
        assert_eq!(page.total, 1, "{query} after loading a pre-change snapshot");
        assert_eq!(page.documents[0].key, "coffee");
    }
}
