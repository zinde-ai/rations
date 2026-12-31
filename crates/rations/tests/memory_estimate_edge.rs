//! Edges of [`Collection::memory_estimate`] and of the sizes of `index_info`: few and odd records,
//! deletes, expiry, dropped and altered indexes, languages, aliases, snapshots, and reads during
//! writes.

mod common;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::{engine, put, shop};
use rations::collection::{Collection, MemoryEstimate, RecordInput};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::expiry::ManualClock;
use rations::schema::{Schema, TagOptions};

const NOTHING: MemoryEstimate = MemoryEstimate {
    data_bytes: 0,
    index_bytes: 0,
};

fn config(shards: usize) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    }
}

fn schema() -> Schema {
    let tags = TagOptions {
        fold_sort: true,
        keep_empty: true,
        ..TagOptions::default()
    };
    Schema::new().text("t").numeric("n").tag("g", tags)
}

fn items(shards: usize) -> Collection {
    let db = Database::new(config(shards));
    db.create_collection("items", schema()).unwrap()
}

fn size(engine: &Rations, index: &str) -> (u64, u64) {
    let info = engine.index_info(index).unwrap();
    (info.data_bytes, info.index_bytes)
}

fn write(items: &Collection, from: usize, to: usize) {
    for i in from..to {
        let (t, n, g) = (format!("text {i}"), i.to_string(), format!("A{},b", i % 7));
        let fields = [
            ("t", t.as_bytes()),
            ("n", n.as_bytes()),
            ("g", g.as_bytes()),
            ("other", b"plain"),
        ];
        items.insert(&format!("k{i}"), &fields).unwrap();
    }
}

#[test]
fn odd_records_have_a_size() {
    let records: [RecordInput<'_>; 7] = [
        ("", &[]),
        ("none", &[]),
        ("empty", &[("t", b""), ("g", b""), ("other", b"")]),
        (
            "\u{1f980}\u{0}\u{301}",
            &[("g", "\u{130},\u{df}".as_bytes())],
        ),
        ("bytes", &[("t", b"\xff\x00\xfe"), ("g", b"\xff,\xff")]),
        ("max", &[("n", b"1.7976931348623157e308")]),
        ("min", &[("n", b"-0")]),
    ];
    for (key, fields) in records {
        let items = items(1);
        assert_eq!(items.memory_estimate(), NOTHING);
        items.insert(key, fields).unwrap();
        let size = items.memory_estimate();
        assert!(size.data_bytes > 0, "{key:?}: {size:?}");
        assert!(
            size.data_bytes + size.index_bytes < 20_000,
            "{key:?}: {size:?}"
        );
    }
}

#[test]
fn a_huge_value_and_a_huge_key_count_in_full() {
    let items = items(1);
    let (value, key) = (vec![b'x'; 8 << 20], "k".repeat(4 << 20));
    items.insert(&key, &[("other", &value)]).unwrap();
    let size = items.memory_estimate();
    assert!((12 << 20..16 << 20).contains(&size.data_bytes), "{size:?}");
    assert!(items.delete(&key));
    assert!(items.memory_estimate().data_bytes < 1 << 20);
}

/// The number of records goes over the size of the sample and back, one at a time.
#[test]
fn the_size_does_not_jump_where_sampling_starts() {
    let items = items(1);
    write(&items, 0, 1000);
    let mut last = items.memory_estimate();
    for i in 1000..1060 {
        write(&items, i, i + 1);
        let now = items.memory_estimate();
        for (now, last) in [
            (now.data_bytes, last.data_bytes),
            (now.index_bytes, last.index_bytes),
        ] {
            // Lists double at 1,024, so that step may be large, but not more than double.
            assert!(
                now * 100 >= last * 95 && now <= last * 2,
                "{i}: {last} {now}"
            );
        }
        last = now;
    }
}

/// Deletes leave few records in many slots, wherever these are.
#[test]
fn few_records_left_in_many_slots() {
    for kept in [0..1100, 4_000..5_100, 8_900..10_000] {
        let items = items(1);
        write(&items, 0, 10_000);
        let full = items.memory_estimate();
        for i in (0..10_000).filter(|i| !kept.contains(i)) {
            assert!(items.delete(&format!("k{i}")));
        }
        let left = items.memory_estimate();
        assert!(
            left.data_bytes < full.data_bytes,
            "{kept:?}: {left:?} {full:?}"
        );
        assert!(
            left.index_bytes < full.index_bytes,
            "{kept:?}: {left:?} {full:?}"
        );
        for i in kept {
            assert!(items.delete(&format!("k{i}")));
        }
        let none = items.memory_estimate();
        assert!(none.data_bytes < left.data_bytes, "{none:?} {left:?}");
        assert!(none.index_bytes < left.index_bytes, "{none:?} {left:?}");
    }
}

#[test]
fn records_that_expire_leave_the_size() {
    let clock = Arc::new(ManualClock::new(
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
    ));
    let db = Database::new(Config {
        clock: clock.clone(),
        expiry_tick: Duration::from_millis(1),
        ..config(2)
    });
    let items = db.create_collection("items", schema()).unwrap();
    write(&items, 0, 3000);
    let without = items.memory_estimate();
    for i in 0..3000 {
        assert!(items.expire(&format!("k{i}"), Duration::from_secs(60)));
    }
    let full = items.memory_estimate();
    assert!(full.data_bytes > without.data_bytes);
    assert_eq!(full.index_bytes, without.index_bytes);
    clock.advance(Duration::from_secs(61));
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    loop {
        let now = items.memory_estimate();
        assert!(now.data_bytes <= full.data_bytes, "{now:?} {full:?}");
        // Lists and record sets keep the room they had, so not everything goes.
        if now.data_bytes * 10 < full.data_bytes * 6 && now.index_bytes < full.index_bytes {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{now:?} {full:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn leaving_records_count_until_they_are_deleted() {
    let items = items(2);
    write(&items, 0, 3000);
    let before = items.memory_estimate();
    items.set_leaving(|key| !key.ends_with('7'));
    let marked = items.memory_estimate();
    assert!(
        marked.data_bytes >= before.data_bytes,
        "{marked:?} {before:?}"
    );
    assert_eq!(marked.index_bytes, before.index_bytes);
    while items.remove_leaving(500) > 0 {}
    let after = items.memory_estimate();
    assert!(after.data_bytes < before.data_bytes, "{after:?} {before:?}");
    // The record sets and lists keep the room they had.
    assert!(
        after.index_bytes <= before.index_bytes,
        "{after:?} {before:?}"
    );
}

#[test]
fn far_more_shards_than_records() {
    let items = items(512);
    assert_eq!(items.memory_estimate(), NOTHING);
    write(&items, 0, 3);
    let size = items.memory_estimate();
    assert!(size.data_bytes > 0 && size.data_bytes < 20_000, "{size:?}");
    assert!(
        size.index_bytes > 0 && size.index_bytes < 20_000,
        "{size:?}"
    );
}

#[test]
fn a_dropped_index_has_no_size_and_a_new_one_starts_at_nothing() {
    for delete_docs in [false, true] {
        let engine = shop();
        let full = size(&engine, "shop");
        assert!(full.0 > 0 && full.1 > 0);
        engine.drop_index("shop", delete_docs).unwrap();
        assert!(engine.index_info("shop").is_err());
        let index = IndexDefinition::new("shop").prefix("item:");
        let index = index.field(IndexField::text("title"));
        engine.create_index(&index).unwrap();
        let again = size(&engine, "shop");
        if delete_docs {
            assert_eq!(again, (0, 0));
        } else {
            assert!(
                again.0 > 0 && again.1 > 0 && again.1 < full.1,
                "{again:?} {full:?}"
            );
        }
    }
}

#[test]
fn an_altered_index_and_a_moved_alias_tell_their_new_size() {
    let engine = shop();
    engine.add_alias("live", "shop").unwrap();
    let before = size(&engine, "live");
    engine
        .alter_index("shop", &[IndexField::text("extra")])
        .unwrap();
    for i in 0..50 {
        put(
            &engine,
            &format!("item:x{i}"),
            &[("extra", &format!("word{i}"))],
        );
    }
    let after = size(&engine, "live");
    assert!(
        after.0 > before.0 && after.1 > before.1,
        "{before:?} {after:?}"
    );
    assert_eq!(after, size(&engine, "shop"));

    let empty = IndexDefinition::new("empty").prefix("none:");
    engine
        .create_index(&empty.field(IndexField::tag("f")))
        .unwrap();
    engine.update_alias("live", "empty").unwrap();
    assert_eq!(size(&engine, "live"), (0, 0));
    engine.delete_alias("live").unwrap();
    assert!(engine.index_info("live").is_err());
}

#[test]
fn each_language_of_a_field_counts() {
    let engine = engine();
    let text =
        |name: &str| IndexField::text(name).languages(&[("en", "english"), ("es", "standard")]);
    let index = IndexDefinition::new("i").prefix("d:").field(text("body"));
    engine.create_index(&index).unwrap();
    let mut last = size(&engine, "i");
    for language in ["body.en", "body.es", "body.fr"] {
        for i in 0..200 {
            let words = format!("running {language}{i} \u{f1}and\u{fa}");
            put(&engine, &format!("d:{i}"), &[(language, &words)]);
        }
        let now = size(&engine, "i");
        assert!(now.0 > last.0, "{language}: {last:?} {now:?}");
        if language == "body.fr" {
            // No language of the field: a value that is stored only.
            assert_eq!(now.1, last.1);
        } else {
            assert!(now.1 > last.1, "{language}: {last:?} {now:?}");
        }
        last = now;
    }
}

#[test]
fn a_restored_snapshot_has_about_the_same_size() {
    let db = Database::new(config(2));
    let items = db.create_collection("items", schema()).unwrap();
    write(&items, 0, 5000);
    let mut snapshot = Vec::new();
    db.snapshot_to(&mut snapshot).unwrap();
    let other = Database::new(config(2));
    other.restore(snapshot.as_slice(), &[]).unwrap();
    let (was, is) = (
        items.memory_estimate(),
        other.collection("items").unwrap().memory_estimate(),
    );
    for (was, is) in [
        (was.data_bytes, is.data_bytes),
        (was.index_bytes, is.index_bytes),
    ] {
        assert!(is * 2 > was && is < was * 2, "{was} {is}");
    }
}

#[test]
fn the_size_can_be_read_while_others_write() {
    let engine = Arc::new(engine());
    let index = IndexDefinition::new("i").prefix("d:");
    let index = index
        .field(IndexField::text("body"))
        .field(IndexField::numeric("n").sortable());
    engine.create_index(&index).unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for writer in 0..3 {
            let (engine, stop) = (&engine, &stop);
            scope.spawn(move || {
                for i in 0.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let key = format!("d:{writer}:{}", i % 2000);
                    let (body, n) = (format!("w{i} common"), i.to_string());
                    put(engine, &key, &[("body", &body), ("n", &n)]);
                    if i % 3 == 0 {
                        engine.delete(&key);
                    }
                    if writer == 0 && i % 500 == 0 {
                        engine
                            .alter_index("i", &[IndexField::tag(&format!("f{i}"))])
                            .unwrap();
                    }
                }
            });
        }
        let end = std::time::Instant::now() + Duration::from_secs(1);
        let mut reads = 0;
        while std::time::Instant::now() < end {
            let (data, index) = size(&engine, "i");
            assert!(data < 1 << 30 && index < 1 << 30, "{data} {index}");
            reads += 1;
        }
        stop.store(true, Ordering::Relaxed);
        assert!(reads > 5, "{reads}");
    });
}
