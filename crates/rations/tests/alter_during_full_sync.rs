//! Alters that run while a full sync sends the collections that come before the definitions of the
//! indexes (`__rations_indexes`): the replica must not keep an old copy aside afterwards, or its
//! promotion puts that copy back and loses every write since.

use std::num::NonZeroUsize;

use rations::db::{Config, Database, SnapshotPart};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::registry::undo_unfinished_alters;

fn config() -> Config {
    Config {
        log_enabled: true,
        shards_per_collection: NonZeroUsize::new(3).unwrap(),
        ..Config::default()
    }
}

/// A full sync of a master with the index `name`, which gets the fields `added`, one alter for each,
/// right after the snapshot has sent its first piece. Then writes, and the replica takes over.
fn sync_through_alters(name: &str, added: &[&str]) {
    let master = Rations::new(config());
    // Plain hashes come before the definitions in a snapshot.
    for n in 0..100 {
        master
            .hash_set(&format!("plain:{n}"), &[("a", b"1")])
            .unwrap();
    }
    let index = IndexDefinition::new(name)
        .prefix("i:")
        .field(IndexField::tag("a"));
    master.create_index(&index).unwrap();
    master.hash_set("i:old", &[("a", b"before")]).unwrap();

    let mut next = master.db().snapshot_lsn() + 1;
    let (mut bytes, mut parts) = (Vec::new(), Vec::new());
    let mut pieces = 0;
    master
        .db()
        .snapshot_between_shards(&mut bytes, |bytes, lsn| {
            pieces += 1;
            // After the header, or after the first shard of the index for one that comes first.
            if pieces == 2 {
                for field in added {
                    master
                        .alter_index(name, &[IndexField::tag(field)])
                        .map_err(std::io::Error::other)?;
                }
            }
            let mut entries = master.db().log_from(next).unwrap();
            entries.retain(|entry| entry.lsn <= lsn);
            next = next.max(lsn + 1);
            parts.push(SnapshotPart::Bytes(std::mem::take(bytes)));
            parts.push(SnapshotPart::Entries(entries));
            Ok(())
        })
        .unwrap();
    parts.push(SnapshotPart::Bytes(bytes));
    let replica = Database::new(config());
    let mut restored = replica
        .restore_with_entries(parts.into_iter().map(Ok))
        .unwrap();
    for entry in master.db().log_from(next).unwrap() {
        replica.apply_restored(&mut restored, &entry).unwrap();
    }
    replica.reset_log(master.db().latest_lsn());

    // Confirmed long after the alters, and applied by the replica.
    let synced = master.db().latest_lsn();
    master.hash_set("i:old", &[("a", b"after")]).unwrap();
    master.hash_set("i:new", &[("a", b"after")]).unwrap();
    for entry in master.db().log_from(synced + 1).unwrap() {
        replica.apply(&entry).unwrap();
    }
    let held = replica.latest_lsn() - replica.snapshot_lsn();

    // The master dies and the replica takes over.
    let undone = undo_unfinished_alters(&replica);
    let collection = replica.collection(name).unwrap();
    let value = |key: &str| collection.get(key).map(|fields| fields[0].1.clone());
    assert_eq!(
        (undone, held, value("i:old"), value("i:new")),
        (false, 0, Some(b"after".to_vec()), Some(b"after".to_vec())),
        "(undid an alter, entries held back, records)"
    );
}

#[test]
fn a_replica_synced_through_an_alter_of_an_index_sent_first_keeps_later_writes() {
    sync_through_alters("Items", &["b"]);
}

#[test]
fn a_replica_synced_through_two_alters_keeps_later_writes() {
    sync_through_alters("items", &["b", "c"]);
}
