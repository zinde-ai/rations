//! Sorting across shards: numeric and text order, directions, missing values,
//! multiple fields, key tie-break, deep paging, and identical results for 1 and 16
//! shards (T008).

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use proptest::prelude::*;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::{Order, Query};
use rations::schema::Schema;
use rations::{Error, Number, Result};

fn collection(shards: usize) -> Result<Collection> {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero shard count"),
        ..Config::default()
    });
    db.create_collection("items", Schema::new().text("name").numeric("n"))
}

/// Inserts `(key, fields)` records.
fn load(coll: &Collection, records: &[(&str, &[(&str, &str)])]) -> Result<()> {
    for (key, fields) in records {
        let fields: Vec<(&str, &[u8])> = fields.iter().map(|&(f, v)| (f, v.as_bytes())).collect();
        coll.insert(key, &fields)?;
    }
    Ok(())
}

fn sorted_keys(coll: &Collection, query: Query) -> Result<Vec<String>> {
    Ok(coll
        .query(&query.keys_only())?
        .rows
        .iter()
        .map(|row| row.key.to_string())
        .collect())
}

/// Runs `check` against the same data loaded into 1 and into 16 shards.
fn for_shards(
    records: &[(&str, &[(&str, &str)])],
    check: impl Fn(&Collection) -> Result<()>,
) -> Result<()> {
    for shards in [1, 16] {
        let coll = collection(shards)?;
        load(&coll, records)?;
        check(&coll)?;
    }
    Ok(())
}

#[test]
fn numbers_sort_by_value() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("ten", &[("n", "10")]),
        ("nine", &[("n", "9")]),
        ("neg", &[("n", "-3")]),
        ("neg-half", &[("n", "-0.5")]),
        ("half", &[("n", "0.5")]),
        ("zero", &[("n", "0")]),
        ("big", &[("n", "100")]),
        ("frac", &[("n", "9.75")]),
    ];
    for_shards(records, |coll| {
        let asc = [
            "neg", "neg-half", "zero", "half", "nine", "frac", "ten", "big",
        ];
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("n", Order::Asc))?,
            asc
        );
        let mut desc = asc;
        desc.reverse();
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("n", Order::Desc))?,
            desc
        );
        Ok(())
    })
}

#[test]
fn text_sorts_byte_wise() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("1", &[("name", "b")]),
        ("2", &[("name", "B")]),
        ("3", &[("name", "a")]),
        ("4", &[("name", "ab")]),
        ("5", &[("name", "10")]),
        ("6", &[("name", "9")]),
        ("7", &[("name", "")]),
        ("8", &[("name", "é")]),
    ];
    for_shards(records, |coll| {
        // "" < "10" < "9" < "B" < "a" < "ab" < "b" < "é" (0xC3 0xA9)
        let asc = ["7", "5", "6", "2", "3", "4", "1", "8"];
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("name", Order::Asc))?,
            asc
        );
        let mut desc = asc;
        desc.reverse();
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("name", Order::Desc))?,
            desc
        );
        Ok(())
    })
}

#[test]
fn missing_values_sort_last_in_both_directions() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("a", &[("n", "2")]),
        ("m1", &[("name", "x")]),
        ("b", &[("n", "1")]),
        ("m0", &[]),
        ("c", &[("n", "3")]),
    ];
    for_shards(records, |coll| {
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("n", Order::Asc))?,
            ["b", "a", "c", "m0", "m1"]
        );
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("n", Order::Desc))?,
            ["c", "a", "b", "m0", "m1"]
        );
        Ok(())
    })
}

#[test]
fn ties_break_on_further_fields_then_key() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("k5", &[("name", "x"), ("n", "1")]),
        ("k4", &[("name", "x"), ("n", "2")]),
        ("k3", &[("name", "x"), ("n", "2")]),
        ("k2", &[("name", "y"), ("n", "1")]),
        ("k1", &[("name", "x")]),
        ("k0", &[("n", "2")]),
        ("k6", &[("n", "2")]),
    ];
    for_shards(records, |coll| {
        let query = Query::new()
            .sort_by("name", Order::Asc)
            .sort_by("n", Order::Desc);
        // x: n=2 (k3, k4 by key), n=1 (k5), missing n (k1); y: k2;
        // missing name: n=2 (k0, k6 by key).
        assert_eq!(
            sorted_keys(coll, query)?,
            ["k3", "k4", "k5", "k1", "k2", "k0", "k6"]
        );
        // Keys break ties ascending in either direction.
        assert_eq!(
            sorted_keys(coll, Query::new().sort_by("n", Order::Desc))?,
            ["k0", "k3", "k4", "k6", "k2", "k5", "k1"]
        );
        Ok(())
    })
}

#[test]
fn sort_respects_filter_and_returns_projected_fields() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("a", &[("name", "x"), ("n", "3"), ("note", "na")]),
        ("b", &[("name", "y"), ("n", "1")]),
        ("c", &[("name", "x"), ("n", "2.50"), ("note", "nc")]),
    ];
    for_shards(records, |coll| {
        let query = Query::new()
            .filter(Filter::eq("name", "x"))
            .sort_by("n", Order::Asc)
            .fields(["n", "note"]);
        let result = coll.query(&query)?;
        assert_eq!(result.total, 2);
        let rows: Vec<(String, Vec<(String, String)>)> = result
            .rows
            .iter()
            .map(|row| {
                let fields = row
                    .fields
                    .iter()
                    .map(|(f, v)| (f.to_string(), String::from_utf8_lossy(v).into_owned()))
                    .collect();
                (row.key.to_string(), fields)
            })
            .collect();
        let field = |f: &str, v: &str| (f.to_owned(), v.to_owned());
        assert_eq!(
            rows,
            [
                ("c".to_owned(), vec![field("n", "2.5"), field("note", "nc")]),
                ("a".to_owned(), vec![field("n", "3"), field("note", "na")]),
            ]
        );
        let count = coll.query(&Query::new().sort_by("n", Order::Asc).count_only())?;
        assert_eq!((count.total, count.rows.len()), (3, 0));
        Ok(())
    })
}

#[test]
fn sort_fields_must_be_indexed() -> Result<()> {
    let coll = collection(4)?;
    coll.insert("a", &[("note", b"x")])?;
    for name in ["note", "never-seen"] {
        for query in [
            Query::new().sort_by(name, Order::Asc),
            Query::new()
                .sort_by("n", Order::Asc)
                .sort_by(name, Order::Desc),
            Query::new().sort_by(name, Order::Asc).count_only(),
            Query::new().sort_by(name, Order::Asc).limit(0),
        ] {
            match coll.query(&query) {
                Err(Error::UnknownField(field)) => assert_eq!(field, name),
                other => panic!("expected UnknownField({name:?}), got {other:?}"),
            }
        }
    }
    Ok(())
}

/// Deterministic pseudo-random records: `n` from a small range (many ties, some
/// negative and fractional), `name` from a few words, each sometimes missing.
fn generated(count: usize) -> Vec<(String, Vec<(&'static str, String)>)> {
    const NAMES: [&str; 5] = ["ant", "Bee", "cat", "", "ant2"];
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    (0..count)
        .map(|i| {
            let mut fields = Vec::new();
            let r = next();
            if r % 7 != 0 {
                fields.push(("n", format!("{}", (r % 41) as f64 / 4.0 - 5.0)));
            }
            if (r >> 8) % 5 != 0 {
                fields.push(("name", NAMES[((r >> 16) % 5) as usize].to_owned()));
            }
            (format!("key-{i:05}"), fields)
        })
        .collect()
}

type Record = (String, Vec<(&'static str, String)>);

fn load_generated(coll: &Collection, records: &[Record]) -> Result<()> {
    for (key, fields) in records {
        let fields: Vec<(&str, &[u8])> = fields.iter().map(|(f, v)| (*f, v.as_bytes())).collect();
        coll.insert(key, &fields)?;
    }
    Ok(())
}

/// Brute-force sort of `records` by `(field, order)` pairs, missing last, then key.
fn expected(records: &[Record], sort: &[(&str, Order)]) -> Vec<String> {
    #[derive(PartialEq, PartialOrd)]
    enum V {
        Num(Number),
        Text(Vec<u8>),
    }
    let value = |record: &Record, field: &str| -> Option<V> {
        let (_, v) = record.1.iter().rev().find(|(f, _)| *f == field)?;
        Some(if field == "n" {
            V::Num(Number::parse(v.as_bytes()).ok()?)
        } else {
            V::Text(v.as_bytes().to_vec())
        })
    };
    let mut sorted: Vec<&Record> = records.iter().collect();
    sorted.sort_by(|a, b| {
        for &(field, order) in sort {
            let ordering = match (value(a, field), value(b, field)) {
                (Some(x), Some(y)) => {
                    let o = x.partial_cmp(&y).unwrap_or(Ordering::Equal);
                    if order == Order::Desc {
                        o.reverse()
                    } else {
                        o
                    }
                }
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        a.0.cmp(&b.0)
    });
    sorted.into_iter().map(|r| r.0.clone()).collect()
}

#[test]
fn deep_pages_partition_the_sorted_results() -> Result<()> {
    let records = generated(1_000);
    let sort = [("n", Order::Desc), ("name", Order::Asc)];
    let all = expected(&records, &sort);
    for shards in [1, 16] {
        let coll = collection(shards)?;
        load_generated(&coll, &records)?;
        let base = Query::new()
            .sort_by("n", Order::Desc)
            .sort_by("name", Order::Asc);
        let mut paged = Vec::new();
        for page in 0..34 {
            let query = base.clone().offset(page * 30).limit(30);
            let result = coll.query(&query.keys_only())?;
            assert_eq!(result.total, 1_000);
            paged.extend(result.rows.iter().map(|row| row.key.to_string()));
        }
        assert_eq!(paged, all, "{shards} shards");
        // One page deep into the results, and one past the end.
        assert_eq!(
            sorted_keys(&coll, base.clone().offset(977).limit(5))?,
            all[977..982]
        );
        assert!(sorted_keys(&coll, base.clone().offset(1_000).limit(5))?.is_empty());
        assert_eq!(sorted_keys(&coll, base.offset(990))?, all[990..]);
    }
    Ok(())
}

fn order() -> impl Strategy<Value = Order> {
    prop_oneof![Just(Order::Asc), Just(Order::Desc)]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn sorted_pages_match_brute_force_for_1_and_16_shards(
        count in 0usize..300,
        sort in prop::collection::vec(
            (prop_oneof![Just("n"), Just("name")], order()),
            1..4,
        ),
        offset in 0usize..320,
        limit in prop::option::of(0usize..64),
        filtered in any::<bool>(),
    ) {
        let records = generated(count);
        let filter = if filtered {
            Filter::Not(Box::new(Filter::eq("name", "cat")))
        } else {
            Filter::All
        };
        let kept: Vec<Record> = records
            .iter()
            .filter(|(_, fields)| {
                !filtered || !fields.iter().any(|(f, v)| *f == "name" && v == "cat")
            })
            .cloned()
            .collect();
        let all = expected(&kept, &sort);
        let end = limit.map_or(all.len(), |l| offset.saturating_add(l).min(all.len()));
        let want = all.get(offset.min(all.len())..end.max(offset.min(all.len()))).unwrap_or(&[]);

        let mut outputs = Vec::new();
        for shards in [1, 16] {
            let coll = collection(shards).map_err(|e| TestCaseError::fail(e.to_string()))?;
            load_generated(&coll, &records).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let mut query = Query::new().filter(filter.clone()).offset(offset);
            for &(field, order) in &sort {
                query = query.sort_by(field, order);
            }
            if let Some(limit) = limit {
                query = query.limit(limit);
            }
            let result = coll.query(&query).map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(result.total, kept.len() as u64);
            let keys: Vec<String> = result.rows.iter().map(|r| r.key.to_string()).collect();
            prop_assert_eq!(&keys[..], want);
            outputs.push(result.rows);
        }
        // Identical rows, fields included, for 1 and 16 shards.
        prop_assert_eq!(&outputs[0], &outputs[1]);
    }
}

#[test]
fn repeated_sort_field_is_kept_and_later_one_is_a_no_op() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("c", &[("n", "1")]),
        ("a", &[("n", "1")]),
        ("b", &[("n", "2")]),
    ];
    for_shards(records, |coll| {
        let q = Query::new()
            .sort_by("n", Order::Asc)
            .sort_by("n", Order::Desc);
        assert_eq!(sorted_keys(coll, q)?, ["a", "c", "b"]);
        Ok(())
    })
}

#[test]
fn key_ties_stay_ascending_under_desc() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[
        ("b", &[("n", "1")]),
        ("a", &[("n", "1")]),
        ("c", &[("n", "2")]),
    ];
    for_shards(records, |coll| {
        let q = Query::new().sort_by("n", Order::Desc);
        assert_eq!(sorted_keys(coll, q)?, ["c", "a", "b"]);
        Ok(())
    })
}

#[test]
fn filter_matching_nothing_in_most_shards() -> Result<()> {
    let records: &[(&str, &[(&str, &str)])] = &[("x", &[("n", "5")]), ("y", &[("name", "q")])];
    for_shards(records, |coll| {
        let q = Query::new()
            .filter(Filter::Eq("n".into(), "5".into()))
            .sort_by("n", Order::Asc);
        assert_eq!(sorted_keys(coll, q)?, ["x"]);
        Ok(())
    })
}

/// T019: a filter that keeps few records of a field with many distinct values sorts by
/// the matches themselves rather than by walking the dictionary; the order must be the
/// same as for the walk (an unfiltered query on the same data) and for brute force.
#[test]
fn few_matches_in_a_large_dictionary_sort_like_the_full_walk() -> Result<()> {
    let records: Vec<Record> = (0..2000u64)
        .map(|i| {
            let mut fields = vec![("n", ((i * 7919) % 2003).to_string())];
            if i % 50 == 0 {
                fields.push(("name", "pick".to_owned()));
            }
            (format!("key-{i:05}"), fields)
        })
        .collect();
    let picked: Vec<Record> = records
        .iter()
        .filter(|(_, fields)| fields.iter().any(|(f, _)| *f == "name"))
        .cloned()
        .collect();
    for shards in [1, 16] {
        let coll = collection(shards)?;
        load_generated(&coll, &records)?;
        for order in [Order::Asc, Order::Desc] {
            let want = expected(&picked, &[("n", order)]);
            let filtered = Query::new()
                .filter(Filter::eq("name", "pick"))
                .sort_by("n", order);
            assert_eq!(sorted_keys(&coll, filtered.clone())?, want);
            assert_eq!(
                sorted_keys(&coll, filtered.clone().offset(10).limit(7))?,
                want[10..17]
            );
        }
        // Matches that lack the sort field come last, in key order, in both directions.
        let with_gaps: Vec<Record> = records
            .iter()
            .map(|(key, fields)| {
                let mut fields = fields.clone();
                if fields.iter().any(|(f, _)| *f == "name") && key.ends_with("00") {
                    fields.retain(|(f, _)| *f != "n");
                }
                (key.clone(), fields)
            })
            .collect();
        let coll = collection(shards)?;
        load_generated(&coll, &with_gaps)?;
        let picked: Vec<Record> = with_gaps
            .iter()
            .filter(|(_, fields)| fields.iter().any(|(f, _)| *f == "name"))
            .cloned()
            .collect();
        assert!(picked.iter().any(|(_, fields)| fields.len() == 1));
        for order in [Order::Asc, Order::Desc] {
            let want = expected(&picked, &[("n", order)]);
            let query = Query::new()
                .filter(Filter::eq("name", "pick"))
                .sort_by("n", order);
            assert_eq!(sorted_keys(&coll, query.clone())?, want);
            assert_eq!(sorted_keys(&coll, query.limit(30))?, want[..30]);
        }
    }
    Ok(())
}
