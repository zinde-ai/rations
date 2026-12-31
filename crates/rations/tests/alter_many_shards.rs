//! An alter of an index with several shards reaches the records of every shard: it keeps them all,
//! or changes nothing if one of them does not fit.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::time::Duration;

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

const SHARDS: usize = 8;
const RECORDS: u64 = 1000;

/// The fields and the time to live of a record.
type Record = (BTreeMap<Vec<u8>, Vec<u8>>, Option<Duration>);

/// The index `i` with one tag field. Every record also has a number `n`, which is not in the index
/// yet, and every third one a time to live of its own.
fn loaded() -> Rations {
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(SHARDS).unwrap(),
        ..Config::default()
    });
    let index = IndexDefinition::new("i").field(IndexField::tag("a"));
    engine.create_index(&index).unwrap();
    for n in 0..RECORDS {
        let (key, number) = (format!("ключ:{n}"), n.to_string());
        let fields: [(&str, &[u8]); 3] =
            [("a", b"red"), ("n", number.as_bytes()), ("raw", b"\xff")];
        engine.hash_set(&key, &fields).unwrap();
        if n % 3 == 0 {
            assert!(engine.expire(&key, given_ttl(n)));
        }
    }
    engine
}

fn given_ttl(n: u64) -> Duration {
    Duration::from_secs(10_000 * (n + 1))
}

/// Every record of the index by its key, read shard by shard.
fn records(engine: &Rations) -> BTreeMap<String, Record> {
    let collection = engine.db().collection("i").unwrap();
    assert_eq!(collection.shard_count(), SHARDS);
    let mut found = BTreeMap::new();
    for shard in 0..SHARDS {
        let keys = collection.matching_keys(shard, |_| true);
        assert!(!keys.is_empty(), "shard {shard} has no record");
        for key in keys {
            let fields = engine.hash_get_all(&key).unwrap().into_iter().collect();
            let record = (fields, engine.ttl(&key));
            assert!(found.insert(key.clone(), record).is_none(), "{key} twice");
        }
    }
    found
}

/// Fails unless `after` has the records of `before`, with times to live that only went on.
fn assert_same(before: &BTreeMap<String, Record>, after: &BTreeMap<String, Record>) {
    assert!(before.keys().eq(after.keys()), "other keys than before");
    for (key, (fields, ttl)) in before {
        let (fields_after, ttl_after) = &after[key];
        assert_eq!(fields, fields_after, "{key}");
        match (ttl, ttl_after) {
            (None, None) => {}
            // The times of two records are 10,000 seconds apart at least.
            (Some(was), Some(is)) => assert!(
                is <= was && *was - *is < Duration::from_secs(600),
                "{key}: {was:?} became {is:?}"
            ),
            _ => panic!("{key}: {ttl:?} became {ttl_after:?}"),
        }
    }
}

fn total(engine: &Rations, query: &str) -> u64 {
    let options = SearchOptions::new();
    engine.search("i", query, &options).unwrap().total
}

#[test]
fn an_alter_keeps_the_records_of_every_shard() {
    let engine = loaded();
    let before = records(&engine);
    assert_eq!(before.len() as u64, RECORDS);
    let with_ttl = before.values().filter(|(_, ttl)| ttl.is_some()).count();
    assert_eq!(with_ttl as u64, RECORDS.div_ceil(3));

    let added = [IndexField::numeric("n"), IndexField::tag("later")];
    engine.alter_index("i", &added).unwrap();

    assert_same(&before, &records(&engine));
    assert_eq!(total(&engine, "@a:{red}"), RECORDS);
    assert_eq!(total(&engine, "@n:[0 999999]"), RECORDS);
    for n in 0..RECORDS {
        let options = SearchOptions::new();
        let found = engine.search("i", &format!("@n:[{n} {n}]"), &options);
        let keys: Vec<String> = found
            .unwrap()
            .documents
            .into_iter()
            .map(|d| d.key)
            .collect();
        assert_eq!(keys, [format!("ключ:{n}")]);
    }
}

#[test]
fn one_record_that_does_not_fit_in_any_shard_refuses_the_alter() {
    let engine = loaded();
    let collection = engine.db().collection("i").unwrap();
    let one_of_each: Vec<String> = (0..SHARDS)
        .map(|shard| collection.matching_keys(shard, |_| true).pop().unwrap())
        .collect();
    drop(collection);
    let fields = engine.definition("i").unwrap().attributes;
    let added = [IndexField::tag("later"), IndexField::numeric("n")];
    for key in &one_of_each {
        let good = engine.hash_get(key, "n").unwrap().unwrap();
        engine.hash_set(key, &[("n", b"many")]).unwrap();
        let before = records(&engine);

        let error = engine.alter_index("i", &added).unwrap_err().to_string();

        let wanted = format!("'{key}' holds a value that is not a number");
        assert!(error.contains(&wanted), "{error}");
        assert_eq!(engine.definition("i").unwrap().attributes, fields);
        assert_same(&before, &records(&engine));
        assert_eq!(total(&engine, "@a:{red}"), RECORDS);
        engine.hash_set(key, &[("n", &good)]).unwrap();
    }
    // Nothing of the refused ones is left in the way.
    engine.alter_index("i", &added).unwrap();
    assert_eq!(total(&engine, "@n:[0 999999]"), RECORDS);
}
