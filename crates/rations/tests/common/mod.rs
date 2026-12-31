//! Helpers shared by the `features_*` tests, which prove the rows of `docs/FEATURES.md`
//! (T204) over [`Rations`], the way the guide uses it.
#![allow(dead_code)] // each test file uses some of these

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::search::SearchResult;

/// The directory with the dictionaries of `japanese` and `korean`, downloaded if they are not there.
#[cfg(any(feature = "japanese", feature = "korean"))]
pub fn dictionaries() -> std::path::PathBuf {
    static DIR: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
    let find = || {
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/dictionary.sh");
        let run = std::process::Command::new(script).output().unwrap();
        let error = String::from_utf8_lossy(&run.stderr);
        assert!(run.status.success(), "{error}");
        String::from_utf8(run.stdout).unwrap().trim().into()
    };
    DIR.get_or_init(find).clone()
}

/// An empty engine that has these dictionaries.
#[cfg(any(feature = "japanese", feature = "korean"))]
pub fn engine_with_dictionaries() -> Rations {
    Rations::new(Config {
        dictionary_dir: Some(dictionaries()),
        ..Config::default()
    })
}

/// An empty engine.
pub fn engine() -> Rations {
    Rations::new(Config::default())
}

/// Stores a hash.
pub fn put(engine: &Rations, key: &str, fields: &[(&str, &str)]) {
    let pairs: Vec<(&str, &[u8])> = fields.iter().map(|(n, v)| (*n, v.as_bytes())).collect();
    engine.hash_set(key, &pairs).expect("hash_set");
}

/// An engine with the index `shop` over `item:*` and six hashes.
pub fn shop() -> Rations {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("shop")
                .prefix("item:")
                .field(IndexField::text("title"))
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price").sortable())
                .field(IndexField::numeric("stock")),
        )
        .expect("create");
    let rows = [
        ("item:1", "red running shoes", "shoes", "30", "5"),
        ("item:2", "blue running shoes", "shoes", "20", "0"),
        ("item:3", "red hat", "hats", "10", "7"),
        ("item:4", "green hat with a feather", "hats", "15", "2"),
        ("item:5", "Blue Jeans", "pants", "45", "9"),
        ("item:6", "red jeans", "pants", "50", "1"),
    ];
    for (key, title, cat, price, stock) in rows {
        put(
            &engine,
            key,
            &[
                ("title", title),
                ("cat", cat),
                ("price", price),
                ("stock", stock),
            ],
        );
    }
    engine
}

/// The keys of a result, in order.
pub fn keys(result: &SearchResult) -> Vec<String> {
    result.documents.iter().map(|d| d.key.clone()).collect()
}

/// The keys a query finds, sorted (the order of a search without `SORTBY` is unspecified).
pub fn found(engine: &Rations, query: &str) -> Vec<String> {
    let mut keys = keys(
        &engine
            .search(
                "shop",
                query,
                &SearchOptions::new().no_content().limit(0, 100),
            )
            .expect(query),
    );
    keys.sort();
    keys
}

/// The message of the error a query fails with.
pub fn failure(engine: &Rations, index: &str, query: &str, options: &SearchOptions) -> String {
    match engine.search(index, query, options) {
        Ok(found) => panic!("expected an error, found {} documents", found.total),
        Err(e) => e.to_string(),
    }
}
