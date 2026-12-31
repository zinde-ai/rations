//! A drop of an index's collection that is no alter stays: also when a restore reads a snapshot whose
//! definitions were written after the drop.

use std::num::NonZeroUsize;

use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::registry::{self, undo_unfinished_alters};

fn config() -> Config {
    Config {
        log_enabled: true,
        shards_per_collection: NonZeroUsize::new(3).unwrap(),
        ..Config::default()
    }
}

#[test]
fn a_dropped_collection_of_an_index_stays_dropped_after_a_restore() {
    let master = Rations::new(config());
    // Its shards come before those of the definitions.
    let index = IndexDefinition::new("Items").field(IndexField::tag("a"));
    master.create_index(&index).unwrap();
    master.hash_set("k", &[("a", b"1")]).unwrap();

    let from = master.db().snapshot_lsn() + 1;
    let (mut snapshot, mut pieces) = (Vec::new(), 0);
    master
        .db()
        .snapshot_between_shards(&mut snapshot, |_, _| {
            pieces += 1;
            if pieces == 2 {
                registry::drop_collection(master.db(), "Items").map_err(std::io::Error::other)?;
            }
            Ok(())
        })
        .unwrap();
    assert!(master.db().collection("Items").is_err());

    let restored = Database::new(config());
    let entries = master.db().log_from(from).unwrap();
    restored.restore_bytes(&snapshot, &entries).unwrap();
    assert!(!undo_unfinished_alters(&restored));
    assert!(restored.collection("Items").is_err());
}
