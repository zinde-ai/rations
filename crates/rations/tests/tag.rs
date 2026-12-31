//! Tag fields (T081): a stored value kept as written, matched by its tokens (split on a
//! separator, trimmed, case-folded unless case-sensitive), through writes, updates,
//! deletes, bulk loads, the write log and snapshots.

use std::fs;
use std::num::NonZeroUsize;
use std::sync::Arc;

use rations::collection::RecordInput;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::log::LogEntry;
use rations::query::filter::{Filter, Glob, Pattern};
use rations::query::group::Reducer;
use rations::query::sort::Order;
use rations::query::Query;
use rations::schema::{FieldNames, FieldType, Schema, TagOptions};
use rations::shard::Shard;
use rations::Result;

fn tags() -> TagOptions {
    TagOptions::default()
}

fn schema() -> Schema {
    Schema::new().tag("cat", tags()).numeric("n")
}

fn shard() -> Result<Shard> {
    shard_with(tags())
}

fn shard_with(options: TagOptions) -> Result<Shard> {
    let names = Arc::new(FieldNames::new());
    let schema = Schema::new().tag("cat", options).numeric("n");
    Ok(Shard::new(schema.resolve(&names)?, names))
}

/// The keys `filter` matches in `items`, sorted.
fn matching(items: &rations::collection::Collection, filter: Filter) -> Result<Vec<String>> {
    let result = items.query(&Query::new().filter(filter).keys_only())?;
    let mut keys: Vec<String> = result.rows.iter().map(|r| r.key.to_string()).collect();
    keys.sort();
    Ok(keys)
}

fn database(log: bool) -> Database {
    Database::new(Config {
        shards_per_collection: NonZeroUsize::new(3).expect("nonzero"),
        log_enabled: log,
        ..Config::default()
    })
}

fn load(db: &Database) -> Result<rations::collection::Collection> {
    let items = db.create_collection("items", schema())?;
    items.insert("a", &[("cat", b"Red, Blue"), ("n", b"1")])?;
    items.insert("b", &[("cat", b"blue"), ("n", b"2")])?;
    items.insert("c", &[("cat", b"green,,"), ("n", b"3")])?;
    items.insert("d", &[("cat", b"RED;x"), ("n", b"4")])?;
    items.insert("e", &[("n", b"5")])?;
    Ok(items)
}

#[test]
fn a_tag_matches_its_tokens_and_keeps_its_stored_value() -> Result<()> {
    let db = database(false);
    let items = load(&db)?;
    assert_eq!(matching(&items, Filter::eq("cat", "blue"))?, ["a", "b"]);
    assert_eq!(matching(&items, Filter::eq("cat", "BLUE"))?, ["a", "b"]);
    assert_eq!(matching(&items, Filter::eq("cat", " red "))?, ["a"]);
    // `;` is not the separator: `RED;x` is one token, `red;x`.
    assert_eq!(matching(&items, Filter::eq("cat", "red;X"))?, ["d"]);
    assert_eq!(
        matching(&items, Filter::one_of("cat", ["green", "nope"]))?,
        ["c"]
    );
    assert_eq!(
        matching(&items, Filter::eq("cat", ""))?,
        Vec::<String>::new()
    );
    assert_eq!(
        matching(&items, Filter::exists("cat"))?,
        ["a", "b", "c", "d"]
    );
    // The stored value comes back as written.
    let a = items.get("a").expect("stored");
    assert!(a.contains(&("cat".into(), b"Red, Blue".to_vec())));
    Ok(())
}

#[test]
fn separator_and_case_sensitivity_are_options() -> Result<()> {
    let db = database(false);
    let exact = TagOptions {
        separator: b';',
        case_sensitive: true,
        fold_sort: false,
        whole: false,
        keep_empty: false,
        words: false,
        stem: false,
        analyzer: None,
    };
    let items = db.create_collection("items", Schema::new().tag("cat", exact.clone()))?;
    items.insert("a", &[("cat", b"Red; blue")])?;
    items.insert("b", &[("cat", b"red,blue")])?;
    assert_eq!(matching(&items, Filter::eq("cat", "Red"))?, ["a"]);
    assert_eq!(
        matching(&items, Filter::eq("cat", "red"))?,
        Vec::<String>::new()
    );
    assert_eq!(matching(&items, Filter::eq("cat", "blue"))?, ["a"]);
    assert_eq!(matching(&items, Filter::eq("cat", "red,blue"))?, ["b"]);
    assert_eq!(
        items.schema()[0].1,
        FieldType::Tag(exact),
        "the collection reports its options"
    );
    Ok(())
}

#[test]
fn updates_and_deletes_leave_no_stale_token() -> Result<()> {
    let mut shard = shard()?;
    shard.insert("k", &[("cat", b"a,b")])?;
    shard.insert("j", &[("cat", b"b")])?;
    assert_eq!(shard.check_invariants(), Ok(()));
    shard.set_fields("k", &[("cat", b"B, c")])?;
    assert_eq!(shard.check_invariants(), Ok(()));
    assert_eq!(shard.evaluate(&Filter::eq("cat", "a")).len(), 0);
    assert_eq!(shard.evaluate(&Filter::eq("cat", "b")).len(), 2);
    assert_eq!(shard.evaluate(&Filter::eq("cat", "c")).len(), 1);
    // A token held twice by one record is indexed once.
    shard.insert("k", &[("cat", b"c,C, c")])?;
    assert_eq!(shard.check_invariants(), Ok(()));
    assert_eq!(shard.evaluate(&Filter::eq("cat", "c")).len(), 1);
    // A failed write changes nothing.
    assert!(shard
        .insert("k", &[("cat", b"z"), ("n", b"not a number")])
        .is_err());
    assert_eq!(shard.check_invariants(), Ok(()));
    assert_eq!(shard.evaluate(&Filter::eq("cat", "z")).len(), 0);
    assert!(shard.delete("k"));
    assert!(shard.delete("j"));
    assert_eq!(shard.check_invariants(), Ok(()));
    assert_eq!(shard.evaluate(&Filter::eq("cat", "b")).len(), 0);
    Ok(())
}

#[test]
fn a_bulk_load_indexes_the_same_tokens_as_single_inserts() -> Result<()> {
    bulk_load_matches_single_inserts(tags(), &["t0", "T1", "t4", "x3", "x99", "", "nothing"])?;
    // A case-sensitive whole tag, whose value dictionary is its token index (T108).
    let whole = TagOptions {
        case_sensitive: true,
        fold_sort: true,
        whole: true,
        ..tags()
    };
    bulk_load_matches_single_inserts(whole, &["t0, T0", "t1", "T1", "x3", ",,", "", "t0"])
}

fn bulk_load_matches_single_inserts(options: TagOptions, probes: &[&str]) -> Result<()> {
    let records: Vec<(String, Vec<u8>)> = (0..200)
        .map(|i| {
            let value = match i % 4 {
                0 => format!("t{}, T{}", i % 7, i % 3),
                1 => format!("t{}", i % 5),
                2 => ",,".to_owned(),
                _ => format!("x{i}"),
            };
            (format!("k{i}"), value.into_bytes())
        })
        .collect();
    let mut bulk = shard_with(options.clone())?;
    let fields: Vec<Vec<(&str, &[u8])>> = records
        .iter()
        .map(|(_, v)| vec![("cat", v.as_slice())])
        .collect();
    let input: Vec<RecordInput<'_>> = records
        .iter()
        .zip(&fields)
        .map(|((k, _), f)| (k.as_str(), f.as_slice()))
        .collect();
    assert!(bulk.insert_batch(&input).iter().all(Result::is_ok));
    assert_eq!(bulk.check_invariants(), Ok(()));
    let mut one_by_one = shard_with(options.clone())?;
    for (key, value) in &records {
        one_by_one.insert(key, &[("cat", value)])?;
    }
    assert_eq!(one_by_one.check_invariants(), Ok(()));
    for &token in probes {
        let filter = Filter::eq("cat", token);
        assert_eq!(
            bulk.evaluate(&Filter::Pattern("cat".into(), wild(&format!("{token}*")))),
            one_by_one.evaluate(&Filter::Pattern("cat".into(), wild(&format!("{token}*")))),
            "{token}*"
        );
        assert_eq!(
            bulk.evaluate(&filter),
            one_by_one.evaluate(&filter),
            "{token}"
        );
    }
    Ok(())
}

#[test]
fn a_range_on_a_tag_field_is_refused_and_sorting_uses_the_stored_value() -> Result<()> {
    let db = database(false);
    let items = load(&db)?;
    let range = Query::new().filter(Filter::range(
        "cat",
        std::ops::Bound::Unbounded,
        std::ops::Bound::Included(rations::Number::new(1.0)?),
    ));
    assert!(items.query(&range).is_err());
    let sorted = items.query(&Query::new().sort_by("cat", Order::Asc).keys_only())?;
    let keys: Vec<&str> = sorted.rows.iter().map(|r| &*r.key).collect();
    // Byte order of the stored values, records without the field last.
    assert_eq!(keys, ["d", "a", "b", "c", "e"]);
    Ok(())
}

#[test]
fn a_folded_tag_sorts_and_groups_by_its_lower_cased_whole_value() -> Result<()> {
    let db = database(false);
    let folded = TagOptions {
        fold_sort: true,
        ..TagOptions::default()
    };
    let items = db.create_collection("items", Schema::new().tag("cat", folded).numeric("n"))?;
    for (key, value) in [
        ("1", "Red , Blue"),
        ("2", "red"),
        ("3", "Banana"),
        ("4", "apple"),
        ("5", "ÄBC"),
        ("6", "RED"),
    ] {
        items.insert(key, &[("cat", value.as_bytes())])?;
    }
    items.insert("7", &[("n", b"1")])?;
    let sorted = items.query(&Query::new().sort_by("cat", Order::Asc).keys_only())?;
    let keys: Vec<&str> = sorted.rows.iter().map(|r| &*r.key).collect();
    // apple, banana, red (2 and 6 tie, key order), red , blue, äbc; then the record without it.
    assert_eq!(keys, ["4", "3", "2", "6", "1", "5", "7"]);
    // A row still returns the stored value.
    let row = items.query(&Query::new().filter(Filter::eq("cat", "banana")))?;
    assert!(row.rows[0]
        .fields
        .contains(&("cat".into(), b"Banana".to_vec())));
    // Groups are the folded values; `red` and `RED` are one group.
    let groups = items.query(&Query::new().group_by(["cat"]).reduce([Reducer::count()]))?;
    let mut seen: Vec<(Option<String>, u64)> = groups
        .groups
        .iter()
        .map(|g| {
            let value = g.values[0]
                .as_ref()
                .map(|v| String::from_utf8_lossy(v).into_owned());
            let count = match g.reduced[0] {
                rations::query::group::Aggregate::Count(n) => n,
                ref other => panic!("{other:?}"),
            };
            (value, count)
        })
        .collect();
    seen.sort();
    assert_eq!(
        seen,
        [
            (None, 1),
            (Some("apple".into()), 1),
            (Some("banana".into()), 1),
            (Some("red".into()), 2),
            (Some("red , blue".into()), 1),
            (Some("äbc".into()), 1),
        ]
    );
    // Grouping by two fields takes the per-record path and must agree.
    let two = items.query(
        &Query::new()
            .group_by(["cat", "n"])
            .reduce([Reducer::count()]),
    )?;
    assert_eq!(two.groups.len(), 6);
    Ok(())
}

fn wild(text: &str) -> Pattern {
    Pattern::Wildcard(
        text.bytes()
            .map(|b| match b {
                b'*' => Glob::Any,
                b'?' => Glob::One,
                b => Glob::Byte(b),
            })
            .collect(),
    )
}

#[test]
fn patterns_match_tags_folded_like_the_field() -> Result<()> {
    let db = database(false);
    let items = db.create_collection(
        "items",
        Schema::new()
            .tag("cat", tags())
            .tag(
                "cs",
                TagOptions {
                    case_sensitive: true,
                    ..tags()
                },
            )
            .text("plain")
            .numeric("n"),
    )?;
    for (key, value) in [
        ("1", "red"),
        ("2", "Reddish"),
        ("3", "bred"),
        ("4", "rose,Ruby"),
        ("5", "re"),
        ("6", "ÄBC"),
    ] {
        let v = value.as_bytes();
        items.insert(key, &[("cat", v), ("cs", v), ("plain", v), ("n", b"1")])?;
    }
    let find =
        |field: &str, pattern: Pattern| matching(&items, Filter::Pattern(field.into(), pattern));
    assert_eq!(
        find("cat", Pattern::Prefix(b"RE".to_vec()))?,
        ["1", "2", "5"]
    );
    assert_eq!(find("cat", Pattern::Suffix(b"ED".to_vec()))?, ["1", "3"]);
    assert_eq!(find("cat", Pattern::Contains(b"dd".to_vec()))?, ["2"]);
    assert_eq!(
        find("cat", Pattern::Prefix("äb".as_bytes().to_vec()))?,
        ["6"]
    );
    assert_eq!(find("cat", wild("R*"))?, ["1", "2", "4", "5"]);
    assert_eq!(find("cat", wild("r?d"))?, ["1"]);
    assert_eq!(find("cat", wild("*"))?, ["1", "2", "3", "4", "5", "6"]);
    // Case-sensitive: the pattern is not folded.
    assert_eq!(find("cs", Pattern::Prefix(b"Re".to_vec()))?, ["2"]);
    assert_eq!(find("cs", wild("R*"))?, ["2", "4"]);
    // A text field (as a TAG of an index from before T082) matches whole values.
    assert_eq!(find("plain", Pattern::Prefix(b"ros".to_vec()))?, ["4"]);
    assert_eq!(find("plain", Pattern::Suffix(b"Ruby".to_vec()))?, ["4"]);
    // Not on a numeric field.
    let numeric = Query::new().filter(Filter::Pattern("n".into(), wild("1")));
    assert!(items.query(&numeric).is_err());
    Ok(())
}

#[test]
fn tag_fields_replicate_through_the_write_log() -> Result<()> {
    let primary = database(true);
    let items = load(&primary)?;
    items.set_fields("b", &[("cat", b"blue, Yellow")])?;
    items.delete("c");
    let replica = database(false);
    for entry in primary.log_from(1).expect("buffered") {
        let decoded = LogEntry::decode(&entry.encode())?;
        assert_eq!(decoded, entry);
        replica.apply(&decoded)?;
    }
    let copy = replica.collection("items")?;
    assert_eq!(copy.schema(), items.schema());
    for token in ["red", "blue", "yellow", "green", "red;x"] {
        assert_eq!(
            matching(&copy, Filter::eq("cat", token))?,
            matching(&items, Filter::eq("cat", token))?,
            "{token}"
        );
    }
    Ok(())
}

#[test]
fn count_distinct_of_a_folded_tag_counts_its_folded_values() -> Result<()> {
    use rations::query::group::Aggregate;
    for (fold_sort, distinct) in [(true, 2), (false, 4)] {
        let db = database(false);
        let options = TagOptions {
            fold_sort,
            ..TagOptions::default()
        };
        let items =
            db.create_collection("items", Schema::new().tag("cat", options).numeric("n"))?;
        for (key, value) in [("1", "Red"), ("2", "red"), ("3", "RED"), ("4", "Blue")] {
            items.insert(key, &[("cat", value.as_bytes()), ("n", b"1")])?;
        }
        let result = items.query(
            &Query::new()
                .group_by(["n"])
                .reduce([Reducer::count_distinct("cat"), Reducer::to_list("cat")]),
        )?;
        assert_eq!(result.groups.len(), 1);
        assert_eq!(result.groups[0].reduced[0], Aggregate::Count(distinct));
        // TOLIST keeps the stored values either way.
        let stored = ["Blue", "RED", "Red", "red"].map(|v| v.as_bytes().to_vec());
        assert_eq!(
            result.groups[0].reduced[1],
            Aggregate::List(stored.to_vec())
        );
    }
    Ok(())
}

#[test]
fn a_whole_tag_is_one_exact_token_grouped_by_its_folded_value() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("rations-t107-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let config = || Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
        ..Config::default()
    };
    let whole = TagOptions {
        case_sensitive: true,
        fold_sort: true,
        whole: true,
        ..TagOptions::default()
    };
    assert_eq!(whole.tokens(b" Red, Blue "), [b" Red, Blue ".to_vec()]);
    assert_eq!(whole.tokens(b""), [Vec::<u8>::new()]);
    assert_eq!(
        TagOptions::from_flags(b',', whole.flags()),
        Some(whole.clone())
    );
    let db = Database::open(config())?;
    let items = db.create_collection("items", Schema::new().tag("t", whole).numeric("n"))?;
    for (key, value) in [
        ("1", "Red, Blue"),
        ("2", "red, blue"),
        ("3", " Red"),
        ("4", ""),
    ] {
        items.insert(key, &[("t", value.as_bytes())])?;
    }
    items.insert("5", &[("n", b"1")])?;
    let check = |items: &rations::collection::Collection| -> Result<()> {
        // Matched as written: whole, case-sensitive and untrimmed.
        assert_eq!(matching(items, Filter::eq("t", "Red, Blue"))?, ["1"]);
        assert_eq!(
            matching(items, Filter::eq("t", "Red"))?,
            Vec::<String>::new()
        );
        assert_eq!(matching(items, Filter::eq("t", " Red"))?, ["3"]);
        assert_eq!(matching(items, Filter::eq("t", ""))?, ["4"]);
        // Grouped by the lower-cased whole value: 1 and 2 are one group.
        let groups = items.query(&Query::new().group_by(["t"]).reduce([Reducer::count()]))?;
        let mut seen: Vec<(Option<Vec<u8>>, String)> = groups
            .groups
            .iter()
            .map(|g| (g.values[0].clone(), format!("{:?}", g.reduced[0])))
            .collect();
        seen.sort();
        let count = |n: u64| format!("{:?}", rations::query::group::Aggregate::Count(n));
        assert_eq!(
            seen,
            [
                (None, count(1)),
                (Some(b"".to_vec()), count(1)),
                (Some(b" red".to_vec()), count(1)),
                (Some(b"red, blue".to_vec()), count(2)),
            ]
        );
        assert!(items
            .get("2")
            .expect("stored")
            .contains(&("t".into(), b"red, blue".to_vec())));
        Ok(())
    };
    check(&items)?;
    db.snapshot()?;
    let loaded = Database::open(config())?;
    let copy = loaded.collection("items")?;
    assert_eq!(copy.schema(), items.schema());
    check(&copy)?;
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn tag_fields_survive_a_snapshot() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("rations-t081-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let config = || Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
        ..Config::default()
    };
    let db = Database::open(config())?;
    let items = db.create_collection(
        "items",
        Schema::new().tag(
            "cat",
            TagOptions {
                separator: b'|',
                case_sensitive: true,
                fold_sort: false,
                whole: false,
                keep_empty: false,
                words: false,
                stem: false,
                analyzer: None,
            },
        ),
    )?;
    items.insert("a", &[("cat", b"Red|blue")])?;
    items.insert("b", &[("cat", b"red")])?;
    db.snapshot()?;
    let loaded = Database::open(config())?;
    let copy = loaded.collection("items")?;
    assert_eq!(copy.schema(), items.schema());
    assert_eq!(matching(&copy, Filter::eq("cat", "Red"))?, ["a"]);
    assert_eq!(matching(&copy, Filter::eq("cat", "red"))?, ["b"]);
    assert!(copy
        .get("a")
        .expect("stored")
        .contains(&("cat".into(), b"Red|blue".to_vec())));
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

/// T113: a snapshot written before the tag options had `keep_empty` (by the code of
/// `da8df0b`, kept in `tests/fixtures/before-t113.rsnap`) still loads, its tag fields without
/// it: empty tags are still dropped.
#[test]
fn a_snapshot_from_before_keep_empty_still_loads() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("rations-t113-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("temp dir");
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/before-t113.rsnap"
    );
    fs::copy(fixture, dir.join("snapshot-00000001796935967895.rsnap")).expect("copy");
    let db = Database::open(Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
        ..Config::default()
    })?;
    let items = db.collection("items")?;
    let exact = TagOptions {
        separator: b';',
        case_sensitive: true,
        fold_sort: true,
        ..tags()
    };
    let types: Vec<(String, FieldType)> = items
        .schema()
        .into_iter()
        .map(|(name, kind)| (name.to_string(), kind))
        .collect();
    assert_eq!(
        types,
        [
            ("cat".to_owned(), FieldType::Tag(tags())),
            ("exact".to_owned(), FieldType::Tag(exact)),
            ("t".to_owned(), FieldType::Text),
            ("n".to_owned(), FieldType::Numeric),
        ]
    );
    assert_eq!(matching(&items, Filter::eq("cat", "red"))?, ["a", "c"]);
    assert_eq!(matching(&items, Filter::eq("exact", "A"))?, ["a"]);
    // No empty tags: the fields do not keep them.
    assert!(matching(&items, Filter::eq("cat", ""))?.is_empty());
    assert!(matching(&items, Filter::eq("exact", ""))?.is_empty());
    assert_eq!(matching(&items, Filter::eq("t", ""))?, ["a"]);
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

/// T113: a tag field that keeps its empty tags finds them, through updates, and keeps the
/// option through a snapshot and the write log.
#[test]
fn empty_tags_are_kept_when_asked() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("rations-t113-keep-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let config = || Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
        ..Config::default()
    };
    let keep = TagOptions {
        keep_empty: true,
        ..tags()
    };
    let db = Database::open(config())?;
    let items = db.create_collection("items", Schema::new().tag("cat", keep.clone()))?;
    for (key, value) in [
        ("a", "a,,b"),
        ("b", ""),
        ("c", " , "),
        ("d", "a"),
        ("e", "a, "),
    ] {
        items.insert(key, &[("cat", value.as_bytes())])?;
    }
    assert_eq!(
        matching(&items, Filter::eq("cat", ""))?,
        ["a", "b", "c", "e"]
    );
    items.set_fields("e", &[("cat", b"b")])?;
    assert_eq!(matching(&items, Filter::eq("cat", ""))?, ["a", "b", "c"]);
    db.snapshot()?;
    items.set_fields("d", &[("cat", b"a,")])?;
    drop(items);
    drop(db);
    let loaded = Database::open(config())?;
    let copy = loaded.collection("items")?;
    assert_eq!(copy.schema()[0].1, FieldType::Tag(keep));
    assert_eq!(
        matching(&copy, Filter::eq("cat", ""))?,
        ["a", "b", "c", "d"]
    );
    assert_eq!(matching(&copy, Filter::eq("cat", "a"))?, ["a", "d"]);
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

mod property {
    use std::collections::HashMap;

    use proptest::prelude::*;

    use super::{shard_with, tags};
    use rations::query::filter::{Filter, Glob, Pattern};
    use rations::schema::TagOptions;

    #[derive(Clone, Debug)]
    enum Op {
        Insert(u8, String),
        Set(u8, String),
        FailingSet(u8, String),
        Delete(u8),
    }

    fn value() -> impl Strategy<Value = String> {
        prop::collection::vec(
            prop::sample::select(vec!["a", "B", " b ", "c", "", "A", "Red", "red"]),
            0..4,
        )
        .prop_map(|parts| parts.join(","))
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (0u8..6, value()).prop_map(|(k, v)| Op::Insert(k, v)),
            (0u8..6, value()).prop_map(|(k, v)| Op::Set(k, v)),
            (0u8..6, value()).prop_map(|(k, v)| Op::FailingSet(k, v)),
            (0u8..6).prop_map(Op::Delete),
        ]
    }

    fn glob() -> impl Strategy<Value = Glob> {
        prop_oneof![
            Just(Glob::Any),
            Just(Glob::One),
            prop::sample::select(vec![b'a', b'b', b'A', b'z']).prop_map(Glob::Byte),
        ]
    }

    fn pattern() -> impl Strategy<Value = Pattern> {
        let bytes = || prop::collection::vec(prop::sample::select(vec![b'a', b'b', b'A']), 0..3);
        prop_oneof![
            bytes().prop_map(Pattern::Prefix),
            bytes().prop_map(Pattern::Suffix),
            bytes().prop_map(Pattern::Contains),
            prop::collection::vec(glob(), 0..5).prop_map(Pattern::Wildcard),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn a_pattern_finds_exactly_the_records_with_a_matching_tag(
            values in prop::collection::vec(
                prop::collection::vec(prop::sample::select(vec!["a", "ab", "ba", "Ab", "zz", "aab", ""]), 0..3)
                    .prop_map(|parts| parts.join(",")),
                1..20,
            ),
            pattern in pattern(),
            case_sensitive in any::<bool>(),
            whole in any::<bool>(),
            keep_empty in any::<bool>(),
        ) {
            let options = TagOptions { case_sensitive, whole, keep_empty, ..tags() };
            let mut shard = shard_with(options.clone()).expect("schema");
            for (i, value) in values.iter().enumerate() {
                shard.insert(&format!("k{i}"), &[("cat", value.as_bytes())]).expect("write");
            }
            let folded = if case_sensitive {
                pattern.clone()
            } else {
                // Folding by hand: these bytes are ASCII.
                match &pattern {
                    Pattern::Prefix(p) => Pattern::Prefix(p.to_ascii_lowercase()),
                    Pattern::Suffix(p) => Pattern::Suffix(p.to_ascii_lowercase()),
                    Pattern::Contains(p) => Pattern::Contains(p.to_ascii_lowercase()),
                    Pattern::Fuzzy { word, edits } => Pattern::Fuzzy {
                        word: word.to_ascii_lowercase(),
                        edits: *edits,
                    },
                    Pattern::Wildcard(g) => Pattern::Wildcard(g.iter().map(|g| match g {
                        Glob::Byte(b) => Glob::Byte(b.to_ascii_lowercase()),
                        other => *other,
                    }).collect()),
                }
            };
            let expected = values
                .iter()
                .filter(|v| options.tokens(v.as_bytes()).iter().any(|t| folded.matches(t)))
                .count() as u64;
            let found = shard.evaluate(&Filter::Pattern("cat".into(), pattern.clone())).len();
            prop_assert_eq!(found, expected, "{:?} on {:?}", pattern, values);
        }

        #[test]
        fn tokens_always_follow_the_stored_values(
            ops in prop::collection::vec(op(), 1..40),
            fold_sort in any::<bool>(),
            case_sensitive in any::<bool>(),
            whole in any::<bool>(),
            keep_empty in any::<bool>(),
        ) {
            // `whole` and `case_sensitive` together: the value dictionary is the token
            // index (T108). `keep_empty`: the empty tag is a token too (T113).
            let options = TagOptions { fold_sort, case_sensitive, whole, keep_empty, ..tags() };
            let mut shard = shard_with(options.clone()).expect("schema");
            let mut model: HashMap<String, String> = HashMap::new();
            for op in &ops {
                match op {
                    Op::Insert(k, v) | Op::Set(k, v) => {
                        let key = format!("k{k}");
                        let write = if matches!(op, Op::Insert(..)) {
                            shard.insert(&key, &[("cat", v.as_bytes())])
                        } else {
                            shard.set_fields(&key, &[("cat", v.as_bytes())])
                        };
                        write.expect("a valid write");
                        model.insert(key, v.clone());
                    }
                    Op::FailingSet(k, v) => {
                        let key = format!("k{k}");
                        let failed = shard.set_fields(&key, &[("cat", v.as_bytes()), ("n", b"x")]);
                        prop_assert!(failed.is_err());
                    }
                    Op::Delete(k) => {
                        let key = format!("k{k}");
                        prop_assert_eq!(shard.delete(&key), model.remove(&key).is_some());
                    }
                }
                prop_assert_eq!(shard.check_invariants(), Ok(()));
                for token in ["a", "b", "c", "", "B", "a,B", "Red,red"] {
                    let wanted = options.normalize(token.as_bytes());
                    let expected = model
                        .values()
                        .filter(|v| options.tokens(v.as_bytes()).contains(&wanted))
                        .count() as u64;
                    prop_assert_eq!(shard.evaluate(&Filter::eq("cat", token)).len(), expected);
                }
            }
        }
    }
}
