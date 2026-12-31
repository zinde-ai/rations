//! Proofs for section 7 of `docs/FEATURES.md` (T204): hashes, keys and expiry over
//! [`rations::engine::Rations`], on a plain hash and on one an index holds.

mod common;

use std::time::{Duration, SystemTime};

use common::{engine, found, keys, put, shop};
use rations::collection::RecordInput;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::query::Order;

/// An engine with a plain hash `plain:1` and an indexed one `idx:1`, both `a=1 b=x`.
fn both() -> Rations {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .prefix("idx:")
                .field(IndexField::numeric("a"))
                .field(IndexField::tag("b")),
        )
        .unwrap();
    for key in ["plain:1", "idx:1"] {
        put(&engine, key, &[("a", "1"), ("b", "x")]);
    }
    engine
}

fn sorted(mut fields: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<(Vec<u8>, Vec<u8>)> {
    fields.sort();
    fields
}

#[test]
fn hash_set_get_get_all_get_many_and_remove_read_and_write_fields() {
    let engine = both();
    for key in ["plain:1", "idx:1"] {
        // HSET returns how many fields are new; HMSET is HSET.
        assert_eq!(
            engine.hash_set(key, &[("a", b"2"), ("c", b"y")]).unwrap(),
            1,
            "{key}"
        );
        assert_eq!(engine.hash_get(key, "a").unwrap(), Some(b"2".to_vec()));
        assert_eq!(engine.hash_get(key, "nope").unwrap(), None);
        assert_eq!(
            sorted(engine.hash_get_all(key).unwrap()),
            [
                (b"a".to_vec(), b"2".to_vec()),
                (b"b".to_vec(), b"x".to_vec()),
                (b"c".to_vec(), b"y".to_vec())
            ]
        );
        assert_eq!(
            engine.hash_get_many(key, &["c", "zz", "b"]).unwrap(),
            [Some(b"y".to_vec()), None, Some(b"x".to_vec())]
        );
        assert_eq!(engine.hash_remove(key, &["c", "zz"]).unwrap(), 1);
        assert_eq!(engine.hash_len(key).unwrap(), 2);
    }
    assert_eq!(engine.hash_get_all("missing").unwrap(), Vec::new());
}

#[test]
fn deleting_the_last_field_deletes_the_hash() {
    let engine = both();
    for key in ["plain:1", "idx:1"] {
        assert_eq!(engine.hash_remove(key, &["a", "b"]).unwrap(), 2);
        assert!(!engine.exists(key), "{key}");
    }
}

#[test]
fn hash_set_if_absent_has_len_field_names_field_values_and_field_len() {
    let engine = both();
    for key in ["plain:1", "idx:1"] {
        assert!(!engine.hash_set_if_absent(key, "a", b"9").unwrap());
        assert!(engine.hash_set_if_absent(key, "n", b"9").unwrap());
        assert!(engine.hash_has(key, "n").unwrap());
        assert!(!engine.hash_has(key, "zz").unwrap());
        assert_eq!(engine.hash_len(key).unwrap(), 3);
        let mut names = engine.hash_field_names(key).unwrap();
        names.sort();
        assert_eq!(names, [b"a".to_vec(), b"b".to_vec(), b"n".to_vec()]);
        let mut values = engine.hash_field_values(key).unwrap();
        values.sort();
        assert_eq!(values, [b"1".to_vec(), b"9".to_vec(), b"x".to_vec()]);
        assert_eq!(engine.hash_field_len(key, "b").unwrap(), 1);
        assert_eq!(engine.hash_field_len(key, "zz").unwrap(), 0);
    }
}

#[test]
fn hash_increment_and_hash_increment_float_add_to_numbers() {
    let engine = both();
    for key in ["plain:1", "idx:1"] {
        assert_eq!(engine.hash_increment(key, "a", 41).unwrap(), 42);
        assert_eq!(engine.hash_increment(key, "fresh", -3).unwrap(), -3);
        assert_eq!(engine.hash_increment_float(key, "a", 0.5).unwrap(), "42.5");
        assert!(engine.hash_increment(key, "b", 1).is_err(), "b holds text");
    }
    // The index sees the new number.
    assert_eq!(
        engine
            .search("i", "@a:[42 43]", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
}

#[test]
fn hash_random_fields_picks_fields_and_hash_fields_matching_returns_the_whole_hash() {
    let engine = both();
    let key = "idx:1";
    assert_eq!(
        engine.hash_random_fields(key, Some(10)).unwrap().len(),
        2,
        "distinct picks stop at the size"
    );
    assert_eq!(
        engine.hash_random_fields(key, Some(-5)).unwrap().len(),
        5,
        "a negative count may repeat"
    );
    assert_eq!(engine.hash_random_fields(key, None).unwrap().len(), 1);
    assert_eq!(
        sorted(engine.hash_fields_matching(key, None).unwrap()).len(),
        2
    );
    let matched = engine.hash_fields_matching(key, Some(b"a*")).unwrap();
    assert_eq!(matched, [(b"a".to_vec(), b"1".to_vec())]);
}

#[test]
fn delete_exists_and_list_keys_work_on_every_hash() {
    let engine = both();
    put(&engine, "plain:2", &[("a", "1")]);
    assert!(engine.exists("plain:1") && engine.exists("idx:1"));
    let mut all = engine.list_keys("*").unwrap();
    all.sort();
    assert_eq!(all, ["idx:1", "plain:1", "plain:2"]);
    assert_eq!(engine.list_keys("plain:?").unwrap().len(), 2);
    assert!(engine.delete("plain:1"));
    assert!(engine.delete("idx:1"));
    assert!(!engine.delete("idx:1"));
    assert_eq!(
        engine
            .search("i", "*", &SearchOptions::new())
            .unwrap()
            .total,
        0
    );
}

#[test]
fn expiry_sets_reads_and_clears_a_time_to_live() {
    let engine = both();
    for key in ["plain:1", "idx:1"] {
        assert_eq!(engine.ttl(key), None);
        assert!(engine.expire(key, Duration::from_secs(100)));
        let left = engine.ttl(key).unwrap();
        assert!(
            left > Duration::from_secs(90) && left <= Duration::from_secs(100),
            "{left:?}"
        );
        assert!(engine.persist(key));
        assert_eq!(engine.ttl(key), None);
        assert!(engine.expire_at(key, SystemTime::now() + Duration::from_secs(50)));
        assert!(engine.ttl(key).is_some());
        assert!(!engine.persist("missing"));
    }
    // An expired hash is gone, also from the index.
    assert!(
        engine.expire_at("idx:1", SystemTime::now() - Duration::from_secs(1))
            || !engine.exists("idx:1")
    );
    assert!(!engine.exists("idx:1"));
    assert_eq!(
        engine
            .search("i", "*", &SearchOptions::new())
            .unwrap()
            .total,
        0
    );
}

#[test]
fn expiry_is_capped_at_the_end_of_year_9999() {
    let engine = both();
    let far = SystemTime::UNIX_EPOCH + Duration::from_secs(400_000_000_000);
    assert!(engine.expire_at("plain:1", far));
    let left = engine.ttl("plain:1").unwrap();
    // 253402300799 is 9999-12-31T23:59:59Z.
    let cap = Duration::from_secs(253_402_300_799);
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    assert!(left <= cap - now + Duration::from_secs(2), "{left:?}");
}

#[test]
fn hash_set_many_matches_hash_set_one_by_one() {
    let rows: Vec<(String, Vec<(&str, String)>)> = (0..500)
        .map(|i| {
            // Hashes of the index `shop`, new and stored (`item:1` to `item:6`), and plain ones.
            let key = format!("{}:{i}", if i % 5 == 0 { "plain" } else { "item" });
            let mut fields = vec![("price", format!("{}.50", i % 40))];
            if i % 3 != 0 {
                fields.push(("cat", ["shoes", "hats", "bags"][i % 3].to_owned()));
            }
            if i % 7 == 0 {
                fields.push(("title", format!("red bag number {i}")));
            }
            (key, fields)
        })
        .collect();
    let fields: Vec<Vec<(&str, &[u8])>> = rows
        .iter()
        .map(|(_, fields)| fields.iter().map(|(n, v)| (*n, v.as_bytes())).collect())
        .collect();
    let entries: Vec<RecordInput<'_>> = rows
        .iter()
        .zip(&fields)
        .map(|((key, _), fields)| (key.as_str(), fields.as_slice()))
        .collect();

    let (one_by_one, many) = (shop(), shop());
    let mut added = 0;
    for (key, fields) in &entries {
        added += one_by_one.hash_set(key, fields).unwrap();
    }
    let report = many.hash_set_many(&entries).unwrap();
    assert_eq!((report.written, report.new_fields), (500, added));
    assert!(report.rejected.is_empty());

    let stored = one_by_one.list_keys("*").unwrap();
    assert_eq!(many.list_keys("*").unwrap(), stored);
    for key in &stored {
        assert_eq!(
            sorted(many.hash_get_all(key).unwrap()),
            sorted(one_by_one.hash_get_all(key).unwrap()),
            "{key}"
        );
    }
    for query in ["*", "red", "@cat:{hats}", "@price:[3 9]", "bag @cat:{bags}"] {
        assert!(!found(&many, query).is_empty(), "{query}");
        assert_eq!(found(&many, query), found(&one_by_one, query), "{query}");
        let options = SearchOptions::new()
            .sort_by("price", Order::Desc)
            .limit(0, 50);
        let page = |engine: &Rations| keys(&engine.search("shop", query, &options).unwrap());
        assert_eq!(page(&many), page(&one_by_one), "{query} by price");
    }
}

#[test]
fn hash_set_many_last_value_wins() {
    let engine = both();
    for key in ["plain:1", "idx:1", "plain:new", "idx:new"] {
        let before = engine.hash_len(key).unwrap();
        let report = engine
            .hash_set_many(&[
                (key, &[("a", b"5"), ("c", b"first")]),
                ("other", &[("a", b"1")]),
                (key, &[("a", b"6"), ("d", b"y")]),
                (key, &[("a", b"7"), ("a", b"8")]),
                (key, &[]),
            ])
            .unwrap();
        assert_eq!(report.written, 5, "{key}");
        assert_eq!(engine.hash_get(key, "a").unwrap(), Some(b"8".to_vec()));
        assert_eq!(engine.hash_get(key, "c").unwrap(), Some(b"first".to_vec()));
        assert_eq!(engine.hash_get(key, "d").unwrap(), Some(b"y".to_vec()));
        let other = usize::from(key == "plain:1");
        let after = engine.hash_len(key).unwrap();
        assert_eq!(report.new_fields, after - before + other, "{key}");
    }
    let count = |query: &str| {
        let options = SearchOptions::new();
        engine.search("i", query, &options).unwrap().total
    };
    assert_eq!(count("@a:[8 8]"), 2);
    assert_eq!(
        count("@a:[5 7]"),
        0,
        "no value in between is left in the index"
    );
}

#[test]
fn hash_set_many_reports_rejected_entries() {
    let engine = both();
    let report = engine
        .hash_set_many(&[
            ("idx:2", &[("a", b"cheap"), ("b", b"x")]),
            ("idx:3", &[("a", b"3")]),
            ("plain:2", &[("a", b"cheap")]),
            ("idx:1", &[("a", b"2")]),
            ("idx:1", &[("a", b"dear"), ("b", b"lost")]),
            ("idx:1", &[("c", b"4")]),
        ])
        .unwrap();
    assert_eq!((report.written, report.new_fields), (4, 3));
    let rejected: Vec<&str> = report.rejected.iter().map(|(key, _)| &**key).collect();
    assert_eq!(rejected, ["idx:2", "idx:1"]);
    let alone = engine.hash_set("idx:2", &[("a", b"cheap")]).unwrap_err();
    assert_eq!(report.rejected[0].1.to_string(), alone.to_string());

    assert!(!engine.exists("idx:2"));
    assert_eq!(engine.hash_get("idx:3", "a").unwrap(), Some(b"3".to_vec()));
    // A plain hash holds any value, and what came before and after a refused entry stays.
    assert!(engine.exists("plain:2"));
    assert_eq!(
        sorted(engine.hash_get_all("idx:1").unwrap()),
        [
            (b"a".to_vec(), b"2".to_vec()),
            (b"b".to_vec(), b"x".to_vec()),
            (b"c".to_vec(), b"4".to_vec())
        ]
    );
}

#[test]
fn hash_set_many_updates_indexes() {
    let engine = shop();
    engine
        .create_index(
            &IndexDefinition::new("cheap")
                .prefix("item:")
                .filter("@price < 20")
                .field(IndexField::numeric("price")),
        )
        .unwrap();
    let cheap = || {
        let found = engine
            .search("cheap", "*", &SearchOptions::new().no_content())
            .unwrap();
        let mut keys = keys(&found);
        keys.sort();
        keys
    };
    assert_eq!(cheap(), ["item:3", "item:4"]);
    let report = engine
        .hash_set_many(&[
            ("item:7", &[("title", b"silk scarf"), ("price", b"5")]),
            ("item:1", &[("title", b"silk shoes"), ("price", b"12")]),
            ("item:3", &[("cat", b"silk"), ("price", b"25")]),
        ])
        .unwrap();
    assert_eq!(report.written, 3);
    assert_eq!(found(&engine, "silk"), ["item:1", "item:7"]);
    assert_eq!(found(&engine, "running"), ["item:2"], "old words are gone");
    assert_eq!(found(&engine, "@cat:{silk}"), ["item:3"]);
    assert_eq!(found(&engine, "@price:[5 12]"), ["item:1", "item:7"]);
    // The filter of the other index admits two of them and refuses the third now.
    assert_eq!(cheap(), ["item:1", "item:4", "item:7"]);
}
