//! A master that died right after it announced an alter leaves the announcement in the definition.
//! Dropping the index later is not that alter: whoever follows must not put the index back.

use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::log::LogOp;
use rations::registry::undo_unfinished_alters;

fn logged() -> Database {
    Database::new(Config {
        log_enabled: true,
        ..Config::default()
    })
}

#[test]
fn a_drop_of_the_index_after_an_announced_alter_leaves_one_copy_of_each_record() {
    let first = Rations::over(logged());
    let index = IndexDefinition::new("i").field(IndexField::tag("a"));
    first.create_index(&index).unwrap();
    first.hash_set("k", &[("a", b"1")]).unwrap();
    let announced = first.db().latest_lsn() + 1;
    first.alter_index("i", &[IndexField::tag("b")]).unwrap();

    // The next master has the announcement only, and drops the index; the hashes stay.
    let next = logged();
    for entry in first.db().log_from(1).unwrap() {
        if entry.lsn <= announced {
            next.apply(&entry).unwrap();
        }
    }
    assert!(!undo_unfinished_alters(&next));
    let next = Rations::over(next);
    next.drop_index("i", false).unwrap();

    // It dies right after the collection is gone.
    let replica = logged();
    for entry in next.db().log_from(1).unwrap() {
        replica.apply(&entry).unwrap();
        if matches!(&entry.op, LogOp::DropCollection { name } if name == "i") {
            break;
        }
    }
    undo_unfinished_alters(&replica);
    let holders: Vec<String> = replica
        .list_collections()
        .into_iter()
        .filter(|name| name != rations::registry::INDEXES)
        .filter(|name| replica.collection(name).unwrap().exists("k"))
        .collect();
    assert_eq!(holders.len(), 1, "the hash is in {holders:?}");
}
