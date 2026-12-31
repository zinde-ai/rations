//! A snapshot is loaded in batches, not as one parsed copy (T057).

use std::num::NonZeroUsize;

use rations::db::{Config, Database};
use rations::schema::Schema;
use rations::Error;

fn config() -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
        log_enabled: true,
        ..Config::default()
    }
}

/// A snapshot bigger than one load batch restores completely, across collections, and a
/// damaged one leaves the database untouched.
#[test]
fn a_snapshot_larger_than_a_load_batch_restores_completely() {
    let source = Database::new(config());
    let schema = || Schema::new().text("t").numeric("n");
    let big = source.create_collection("big", schema()).expect("create");
    let small = source.create_collection("small", schema()).expect("create");
    let total = 70_000usize;
    for i in 0..total {
        big.insert(&format!("k{i}"), &[("t", b"x"), ("n", b"1")])
            .expect("insert");
    }
    small
        .insert("only", &[("t", b"y"), ("n", b"2")])
        .expect("insert");
    let mut bytes = Vec::new();
    source.snapshot_to(&mut bytes).expect("snapshot");

    let target = Database::new(config());
    target.restore(bytes.as_slice(), &[]).expect("restore");
    assert_eq!(target.collection("big").expect("big").len(), total);
    assert_eq!(target.collection("small").expect("small").len(), 1);

    let mut damaged = bytes.clone();
    let at = damaged.len() - 10;
    damaged[at] ^= 0xff;
    let untouched = Database::new(config());
    assert!(matches!(
        untouched.restore(damaged.as_slice(), &[]),
        Err(Error::CorruptSnapshot(_))
    ));
    assert!(untouched.list_collections().is_empty());
}
