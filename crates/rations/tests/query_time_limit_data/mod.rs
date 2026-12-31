use std::num::NonZeroUsize;

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations};

pub const ROWS: usize = 60_000;

fn indexed(shards: NonZeroUsize) -> Rations {
    let engine = Rations::new(Config {
        shards_per_collection: shards,
        ..Config::default()
    });
    engine
        .create_index(
            &IndexDefinition::new("timed")
                .prefix("item:")
                .field(IndexField::text("title"))
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price").sortable()),
        )
        .unwrap();
    engine
}

pub fn populated(shards: NonZeroUsize) -> Rations {
    with_records(shards, ROWS)
}

pub fn with_records(shards: NonZeroUsize, rows: usize) -> Rations {
    let engine = indexed(shards);
    for start in (0..rows).step_by(2_000) {
        let keys: Vec<_> = (start..(start + 2_000).min(rows))
            .map(|n| (format!("item:{n}"), (rows - n).to_string()))
            .collect();
        let fields: Vec<_> = keys
            .iter()
            .map(|(_, price)| {
                [
                    ("title", &b"red needle shoes"[..]),
                    ("cat", &b"sale"[..]),
                    ("price", price.as_bytes()),
                ]
            })
            .collect();
        let inputs: Vec<_> = keys
            .iter()
            .zip(&fields)
            .map(|((key, _), fields)| (key.as_str(), fields.as_slice()))
            .collect();
        let report = engine.hash_set_many(&inputs).unwrap();
        assert_eq!(report.written, inputs.len());
        assert!(report.rejected.is_empty(), "{:?}", report.rejected);
    }
    engine
}
