//! `SlotTable::check_keys` reads every key, also when memory is freed while it reads.

use std::num::NonZeroUsize;

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::slots::SlotTable;

/// Records in front of the others that are deleted, and records that stay. Both take several of
/// the pages that the check reads.
const RECORDS: usize = 40_000;
const ROUNDS: usize = 8;

fn insert(items: &Collection, key: &str) {
    items
        .insert(key, &[("f", b"1".as_slice())])
        .expect("insert");
}

/// The first `count` keys with this prefix that `partition` holds.
fn held(table: &SlotTable, partition: u32, prefix: &str, count: usize) -> Vec<String> {
    let keys = (0..).map(|i| format!("{prefix}{i}"));
    keys.filter(|key| table.partition_of(key) == partition)
        .take(count)
        .collect()
}

#[test]
fn a_key_of_another_partition_is_found_while_memory_is_freed() {
    let pods = vec![vec!["p0:1".to_owned()], vec!["p1:1".to_owned()]];
    let table = SlotTable::first(pods).expect("table");
    let gone = held(&table, 0, "gone", RECORDS);
    let stay = held(&table, 0, "stay", RECORDS);
    let foreign = held(&table, 1, "foreign", 1).remove(0);
    for round in 0..ROUNDS {
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::MIN,
            ..Config::default()
        });
        let items = db
            .create_collection("items", Schema::new())
            .expect("collection");
        for key in gone.iter().chain(&stay) {
            insert(&items, key);
        }
        table.check_keys(&db, 0).expect("only keys of partition 0");
        // The last record of all: a check that goes on from an old place ends before it.
        insert(&items, &foreign);
        for key in &gone {
            assert!(items.delete(key));
        }
        let mut checks = 0;
        std::thread::scope(|scope| {
            let freeing = scope.spawn(|| db.free_unused_memory());
            loop {
                let last = freeing.is_finished();
                let why = table.check_keys(&db, 0);
                checks += 1;
                let Err(why) = why else {
                    panic!("check {checks} of round {round} missed {foreign}");
                };
                assert!(why.0.contains(&foreign), "{}", why.0);
                if last {
                    break;
                }
            }
            assert!(freeing.join().expect("free"), "nothing was freed");
        });
        // The same keys without the foreign one are fine, with their new ids too.
        assert!(items.delete(&foreign));
        table.check_keys(&db, 0).expect("only keys of partition 0");
    }
}
