//! Bulk loading through the public API.

use std::num::NonZeroUsize;

use rations::bulk::BatchOptions;
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations::{Error, Result};

/// One owned input record: key and `(field, value)` pairs.
type OwnedRecord = (String, Vec<(String, Vec<u8>)>);

fn options(chunk_size: usize) -> BatchOptions {
    BatchOptions {
        chunk_size: NonZeroUsize::new(chunk_size).expect("nonzero"),
    }
}

#[test]
fn owned_records_load_like_single_inserts_and_report_rejections() -> Result<()> {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
        ..Config::default()
    });
    let schema = || Schema::new().text("city").numeric("age");
    let bulk = db.create_collection("bulk", schema())?;
    let single = db.create_collection("single", schema())?;

    let records: Vec<OwnedRecord> = (0..500)
        .map(|n| {
            let age = if n % 50 == 7 {
                b"old".to_vec()
            } else {
                (n % 90).to_string().into_bytes()
            };
            let fields = vec![
                ("city".to_string(), format!("city-{}", n % 13).into_bytes()),
                ("age".to_string(), age),
                ("bio".to_string(), b"same text".to_vec()),
            ];
            (format!("user:{}", n % 400), fields)
        })
        .collect();

    let mut expected_rejected = Vec::new();
    for (key, fields) in &records {
        let fields: Vec<(&str, &[u8])> = fields
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_slice()))
            .collect();
        if let Err(error) = single.insert(key, &fields) {
            expected_rejected.push(key.clone());
            assert!(matches!(error, Error::InvalidNumber(_)));
        }
    }

    let report = bulk.insert_batch(
        records.into_iter().map(|(key, fields)| (key, fields, None)),
        options(33),
    );
    assert_eq!(report.loaded, 500 - expected_rejected.len());
    let rejected: Vec<String> = report.rejected.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(rejected, expected_rejected);
    assert!(report
        .rejected
        .iter()
        .all(|(_, error)| matches!(error, Error::InvalidNumber(_))));

    assert_eq!(bulk.len(), single.len());
    for n in 0..400 {
        let key = format!("user:{n}");
        assert_eq!(bulk.get(&key), single.get(&key), "{key}");
    }
    Ok(())
}

#[test]
fn concurrent_batches_into_one_collection() -> Result<()> {
    let db = Database::new(Config::default());
    let coll = db.create_collection("items", Schema::new().numeric("n"))?;
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let coll = coll.clone();
            scope.spawn(move || {
                let records =
                    (0..1000).map(move |i| (format!("{worker}:{i}"), [("n", i.to_string())], None));
                let report = coll.insert_batch(records, options(128));
                assert_eq!(report.loaded, 1000);
                assert!(report.rejected.is_empty());
            });
        }
    });
    assert_eq!(coll.len(), 4000);
    assert_eq!(coll.get("3:999"), Some(vec![("n".into(), b"999".to_vec())]));
    Ok(())
}

#[test]
fn new_field_names_get_ids_in_input_order() -> Result<()> {
    let config = || Config {
        shards_per_collection: NonZeroUsize::new(8).expect("nonzero"),
        ..Config::default()
    };
    // Separate databases, so neither load benefits from names the other interned.
    let bulk = Database::new(config()).create_collection("c", Schema::new().numeric("n"))?;
    let single = Database::new(config()).create_collection("c", Schema::new().numeric("n"))?;
    let mut records: Vec<OwnedRecord> = (0..64)
        .map(|i| {
            let mut fields = vec![(format!("f{i}"), b"v".to_vec())];
            if i % 9 == 4 {
                // Rejected: its new name must not be interned before others.
                fields.insert(0, ("n".to_string(), b"bad".to_vec()));
            }
            (format!("k{i}"), fields)
        })
        .collect();
    let all = (0..64).map(|i| (format!("f{i}"), b"x".to_vec())).collect();
    records.push(("all".to_string(), all));
    for (key, fields) in &records {
        let fields: Vec<(&str, &[u8])> = fields
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_slice()))
            .collect();
        let _ = single.insert(key, &fields);
    }
    let report = bulk.insert_batch(
        records.into_iter().map(|(key, fields)| (key, fields, None)),
        options(1000),
    );
    assert_eq!(report.rejected.len(), 7);
    assert_eq!(bulk.get("all"), single.get("all"));
    for i in 0..64 {
        let key = format!("k{i}");
        assert_eq!(bulk.get(&key), single.get(&key), "{key}");
    }
    Ok(())
}
