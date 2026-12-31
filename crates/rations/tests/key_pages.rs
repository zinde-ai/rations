//! Keys listed page by page with `Collection::scan_keys`, also when `Database::free_unused_memory`
//! gives the records of a shard new ids between two pages.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rations::collection::{Collection, KeyPosition};
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::schema::Schema;
use rations::Error;

const SHARDS: usize = 2;
/// Keys that stay, in all shards together.
const STAY: usize = 24;
/// Records for each shard that come and go: enough for memory worth freeing.
const GONE: usize = 300;

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1000)))
}

fn database(clock: &Arc<ManualClock>) -> (Database, Collection) {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(SHARDS).expect("shards"),
        clock: Arc::clone(clock) as _,
        ..Config::default()
    });
    let items = db
        .create_collection("items", Schema::new().text("name"))
        .expect("collection");
    (db, items)
}

fn insert(items: &Collection, key: &str) {
    items
        .insert(key, &[("name", key.as_bytes())])
        .expect("insert");
}

fn stay(i: usize) -> String {
    format!("stay{i:02}")
}

fn staying() -> BTreeSet<String> {
    (0..STAY).map(stay).collect()
}

fn insert_gone(items: &Collection) {
    for i in 0..GONE * SHARDS {
        insert(items, &format!("gone{i}"));
    }
}

fn delete_gone(items: &Collection) {
    for i in 0..GONE * SHARDS {
        assert!(items.delete(&format!("gone{i}")));
    }
}

/// The keys that stay have unused memory in front of them, so freeing it gives them lower ids.
fn with_unused_memory() -> (Database, Collection) {
    let (db, items) = database(&clock());
    insert_gone(&items);
    for key in staying() {
        insert(&items, &key);
    }
    delete_gone(&items);
    (db, items)
}

/// Really frees the memory of every shard, which can be done any number of times.
fn free_every_shard(db: &Database, items: &Collection) {
    insert_gone(items);
    delete_gone(items);
    let freed = (0..).take_while(|_| db.free_unused_memory()).count();
    assert_eq!(freed, SHARDS);
}

/// Every key as a careful caller lists it: a refused position drops what the caller has of the
/// shard and begins the shard again. Calls `between` after each page with the number of pages so
/// far. Returns the keys, the number of pages and how often a shard began again.
fn list(
    items: &Collection,
    limit: usize,
    mut between: impl FnMut(usize),
) -> (Vec<String>, usize, usize) {
    let (mut all, mut pages, mut again) = (Vec::new(), 0, 0);
    for shard in 0..items.shard_count() {
        let mut of_shard = Vec::new();
        let mut from = Some(KeyPosition::default());
        while let Some(at) = from {
            match items.scan_keys(shard, at, limit) {
                Ok((keys, next)) => {
                    of_shard.extend(keys);
                    from = next;
                    pages += 1;
                    between(pages);
                }
                Err(Error::OutdatedPosition) => {
                    of_shard.clear();
                    from = Some(KeyPosition::default());
                    again += 1;
                }
                Err(other) => panic!("{other}"),
            }
        }
        all.append(&mut of_shard);
    }
    (all, pages, again)
}

/// The keys that stay are there exactly once.
fn assert_none_missed(keys: &[String], when: &str) {
    let mut found: Vec<&String> = keys.iter().filter(|key| key.starts_with("stay")).collect();
    found.sort();
    let want = staying();
    assert_eq!(found, want.iter().collect::<Vec<_>>(), "{when}");
}

/// The first page of `shard` with one key, and the position after it.
fn first_page(items: &Collection, shard: usize) -> (Vec<String>, KeyPosition) {
    let (keys, next) = items
        .scan_keys(shard, KeyPosition::default(), 1)
        .expect("first page");
    (keys, next.expect("more than one key in the shard"))
}

/// The rest of `shard` from `at` on.
fn rest(items: &Collection, shard: usize, at: KeyPosition) -> Vec<String> {
    let (keys, next) = items.scan_keys(shard, at, usize::MAX).expect("page");
    assert!(next.is_none());
    keys
}

fn assert_refused(items: &Collection, shard: usize, at: KeyPosition) {
    for limit in [0, 1, usize::MAX] {
        let refused = items.scan_keys(shard, at, limit);
        let Err(why) = refused else {
            panic!("an outdated position gave {refused:?}");
        };
        assert!(matches!(why, Error::OutdatedPosition), "{why:?}");
        let message = why.to_string().to_lowercase();
        for word in ["memory", "begin", "shard", "again"] {
            assert!(message.contains(word), "no {word:?} in {message:?}");
        }
    }
}

#[test]
fn pages_of_keys_miss_none_when_memory_is_freed() {
    for limit in [1, 2, 3, 5, 7, STAY - 1, STAY, STAY + 1, usize::MAX] {
        let mut began_again = 0;
        // Frees after page `cut`, and once more two pages later.
        for cut in 1.. {
            let (db, items) = with_unused_memory();
            let (keys, pages, again) = list(&items, limit, |page| {
                if page == cut || page == cut + 2 {
                    free_every_shard(&db, &items);
                    insert(&items, &format!("new{page}"));
                }
            });
            assert_none_missed(&keys, &format!("limit {limit}, freed after page {cut}"));
            assert!(again <= 2, "began {again} times again");
            began_again += again;
            if cut > pages {
                break;
            }
        }
        if limit < STAY / SHARDS {
            assert!(began_again > 0, "limit {limit} never met an old position");
        }
    }
}

#[test]
fn a_position_from_before_memory_was_freed_is_refused() {
    let (db, items) = with_unused_memory();
    let old: Vec<KeyPosition> = (0..SHARDS).map(|s| first_page(&items, s).1).collect();
    // Unused memory alone, or deleted records, refuse nothing.
    for (shard, &at) in old.iter().enumerate() {
        rest(&items, shard, at);
    }
    free_every_shard(&db, &items);
    for (shard, &at) in old.iter().enumerate() {
        assert_refused(&items, shard, at);
        assert_refused(&items.with_leaving(), shard, at);
        // The start is never refused, and what follows from it is good again.
        let (mut keys, next) = first_page(&items, shard);
        keys.extend(rest(&items, shard, next));
        assert_eq!(keys, rest(&items, shard, KeyPosition::default()));
    }
    // A later copy does not make an old position good again.
    free_every_shard(&db, &items);
    for (shard, &at) in old.iter().enumerate() {
        assert_refused(&items, shard, at);
    }
}

#[test]
fn a_position_in_a_shard_that_was_not_copied_stays_valid() {
    for copied in 0..SHARDS {
        let (db, items) = database(&clock());
        insert_gone(&items);
        for key in staying() {
            insert(&items, &key);
        }
        let before: Vec<_> = (0..SHARDS).map(|s| first_page(&items, s)).collect();
        // Only this shard gets memory to free.
        for key in rest(&items, copied, KeyPosition::default()) {
            if key.starts_with("gone") {
                assert!(items.delete(&key));
            }
        }
        assert!(db.free_unused_memory());
        assert!(!db.free_unused_memory(), "another shard was copied too");
        for (shard, (first, at)) in before.into_iter().enumerate() {
            if shard == copied {
                assert_refused(&items, shard, at);
                continue;
            }
            let mut keys = first;
            keys.extend(rest(&items, shard, at));
            assert_eq!(keys, rest(&items, shard, KeyPosition::default()));
        }
    }
}

#[test]
fn a_call_that_frees_nothing_refuses_no_position() {
    let (db, items) = database(&clock());
    for key in staying() {
        insert(&items, &key);
    }
    let (keys, _, again) = list(&items, 1, |_| assert!(!db.free_unused_memory()));
    assert_none_missed(&keys, "nothing to free");
    assert_eq!((keys.len(), again), (STAY, 0));
}

#[test]
fn pages_of_every_size_give_each_key_once() {
    let (_db, items) = with_unused_memory();
    for limit in [0, 1, 2, 3, 7, STAY, usize::MAX] {
        let (mut keys, _, again) = list(&items, limit, |_| {});
        keys.sort();
        assert_eq!(keys, staying().into_iter().collect::<Vec<_>>(), "{limit}");
        assert_eq!(again, 0);
    }
    let start = KeyPosition::default();
    let (keys, next) = items.scan_keys(0, start, 0).expect("page");
    assert_eq!(keys.len(), 1, "a limit of 0 counts as 1");
    assert!(next.is_some());
}

#[test]
fn expired_and_hidden_records_are_not_listed() {
    let clock = clock();
    let (_db, items) = database(&clock);
    for key in staying() {
        insert(&items, &key);
    }
    for i in 0..STAY / 3 {
        assert!(items.expire(&stay(i), Duration::from_secs(5)));
    }
    clock.advance(Duration::from_secs(10));
    let hidden = stay(STAY - 1);
    let rule = hidden.clone();
    items.set_leaving(move |key| key == rule);
    for limit in [0, 1, 3, usize::MAX] {
        let sorted = |items: &Collection| {
            let mut keys = list(items, limit, |_| {}).0;
            keys.sort();
            keys
        };
        let mut want: Vec<String> = (STAY / 3..STAY - 1).map(stay).collect();
        assert_eq!(sorted(&items), want, "limit {limit}");
        want.push(hidden.clone());
        assert_eq!(sorted(&items.with_leaving()), want, "limit {limit}");
    }
}

#[test]
fn a_shard_without_keys_or_out_of_range_has_nothing() {
    let (_db, empty) = database(&clock());
    let (_other, items) = with_unused_memory();
    let start = KeyPosition::default();
    let nothing = |items: &Collection, shard, at| {
        let (keys, next) = items.scan_keys(shard, at, 10).expect("no error");
        assert!(keys.is_empty() && next.is_none(), "shard {shard}");
    };
    nothing(&empty, 0, start);
    for shard in [SHARDS, usize::MAX] {
        nothing(&items, shard, start);
        nothing(&items, shard, first_page(&items, 0).1);
    }
}
