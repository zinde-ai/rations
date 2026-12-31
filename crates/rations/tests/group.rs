//! Grouping and reducers (T009): every reducer against a brute-force computation on
//! random data, uneven shards, multi-field groups, group sorting and paging, and
//! identical output for 1 and 16 shards.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use proptest::prelude::*;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::group::{Aggregate, Fraction, Group, GroupKey, Reducer};
use rations::query::{Order, Query, QueryResult};
use rations::schema::Schema;
use rations::{Error, Result};

/// A record: optional `tag`, optional `size`, optional numeric `price` in quarters.
#[derive(Clone, Debug)]
struct Rec {
    tag: Option<u8>,
    size: Option<u8>,
    price: Option<i32>,
}

fn collection(shards: usize, records: &[Rec]) -> Result<Collection> {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        ..Config::default()
    });
    let items = db.create_collection(
        "items",
        Schema::new().text("tag").numeric("size").numeric("price"),
    )?;
    for (i, rec) in records.iter().enumerate() {
        let tag = rec.tag.map(|t| format!("t{t}"));
        let size = rec.size.map(|s| s.to_string());
        let price = rec.price.map(|p| (f64::from(p) / 4.0).to_string());
        let mut fields: Vec<(&str, &[u8])> = Vec::new();
        if let Some(v) = &tag {
            fields.push(("tag", v.as_bytes()));
        }
        if let Some(v) = &size {
            fields.push(("size", v.as_bytes()));
        }
        if let Some(v) = &price {
            fields.push(("price", v.as_bytes()));
        }
        items.insert(&format!("k{i}"), &fields)?;
    }
    Ok(items)
}

fn rec() -> impl Strategy<Value = Rec> {
    (
        proptest::option::of(0u8..4),
        proptest::option::of(0u8..3),
        proptest::option::of(-400i32..400),
    )
        .prop_map(|(tag, size, price)| Rec { tag, size, price })
}

fn all_reducers() -> Vec<Reducer> {
    vec![
        Reducer::count(),
        Reducer::sum("price"),
        Reducer::min("price"),
        Reducer::max("price"),
        Reducer::avg("price"),
    ]
}

/// Brute force: group by `tag` and/or `size` (missing = `None`), reduce `price`.
fn brute(records: &[Rec], by_tag: bool, by_size: bool) -> Vec<Group> {
    type Key = Vec<Option<Vec<u8>>>;
    type SortKey = Vec<(bool, Vec<u8>)>;
    let mut groups: BTreeMap<(SortKey, Key), Vec<&Rec>> = BTreeMap::new();
    for r in records {
        let mut key: Key = Vec::new();
        if by_tag {
            key.push(r.tag.map(|t| format!("t{t}").into_bytes()));
        }
        if by_size {
            key.push(r.size.map(|s| s.to_string().into_bytes()));
        }
        // Ascending, missing last; sizes are single digits, so bytes order = numbers.
        let order = key
            .iter()
            .map(|v| match v {
                Some(bytes) => (false, bytes.clone()),
                None => (true, Vec::new()),
            })
            .collect();
        groups.entry((order, key)).or_default().push(r);
    }
    groups
        .into_iter()
        .map(|((_, key), members)| {
            let prices: Vec<f64> = members
                .iter()
                .filter_map(|r| r.price)
                .map(|p| f64::from(p) / 4.0)
                .collect();
            let number = |f: &dyn Fn(&[f64]) -> f64| {
                if prices.is_empty() {
                    Aggregate::Null
                } else {
                    Aggregate::Number(f(&prices))
                }
            };
            Group {
                values: key,
                reduced: vec![
                    Aggregate::Count(members.len() as u64),
                    number(&|p| p.iter().sum()), // quarters are exact in f64
                    number(&|p| p.iter().copied().fold(f64::INFINITY, f64::min)),
                    number(&|p| p.iter().copied().fold(f64::NEG_INFINITY, f64::max)),
                    number(&|p| p.iter().sum::<f64>() / p.len() as f64),
                ],
            }
        })
        .collect()
}

fn run(coll: &Collection, by: &[&str]) -> Result<QueryResult> {
    coll.query(&Query::new().group_by(by).reduce(all_reducers()))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn every_reducer_matches_brute_force(
        records in proptest::collection::vec(rec(), 0..80),
        shards in prop::sample::select(vec![1usize, 3, 16]),
    ) {
        let coll = collection(shards, &records)?;
        for (by, tag, size) in [
            (vec!["tag"], true, false),
            (vec!["size"], false, true),
            (vec!["tag", "size"], true, true),
        ] {
            let result = run(&coll, &by)?;
            let expected = brute(&records, tag, size);
            prop_assert_eq!(result.total, expected.len() as u64);
            prop_assert_eq!(&result.groups, &expected);
            prop_assert!(result.rows.is_empty());
        }
    }

    #[test]
    fn one_and_sixteen_shards_give_identical_results(
        records in proptest::collection::vec(rec(), 0..80),
    ) {
        let one = collection(1, &records)?;
        let many = collection(16, &records)?;
        for by in [vec![], vec!["tag"], vec!["tag", "size"]] {
            prop_assert_eq!(run(&one, &by)?, run(&many, &by)?);
        }
    }

    #[test]
    fn group_counts_add_up_to_the_matches(
        records in proptest::collection::vec(rec(), 0..80),
        shards in prop::sample::select(vec![1usize, 5]),
    ) {
        let coll = collection(shards, &records)?;
        let query = Query::new().filter(Filter::exists("price")).group_by(["tag", "size"]).reduce([Reducer::count()]);
        let result = coll.query(&query)?;
        let counted: u64 = result.groups.iter().map(|g| match g.reduced[0] {
            Aggregate::Count(n) => n,
            _ => 0,
        }).sum();
        prop_assert_eq!(counted, records.iter().filter(|r| r.price.is_some()).count() as u64);
    }
}

fn sample() -> Vec<Rec> {
    // tag: 0,0,0,1,1,none; sizes vary; prices include gaps.
    let r = |tag, size, price| Rec { tag, size, price };
    vec![
        r(Some(0), Some(1), Some(40)),
        r(Some(0), Some(2), Some(80)),
        r(Some(0), None, None),
        r(Some(1), Some(1), Some(8)),
        r(Some(1), Some(1), Some(-4)),
        r(None, Some(2), Some(100)),
        r(None, None, None),
    ]
}

fn counts(result: &QueryResult) -> Vec<(Vec<Option<Vec<u8>>>, u64)> {
    result
        .groups
        .iter()
        .map(|g| match &g.reduced[0] {
            Aggregate::Count(n) => (g.values.clone(), *n),
            other => panic!("not a count: {other:?}"),
        })
        .collect()
}

fn text(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

#[test]
fn avg_is_total_sum_over_total_count_with_uneven_shards() -> Result<()> {
    // Group `t0`: prices 10, 20, 0.5 (quarters 40, 80, 2) spread so shards hold
    // 1, 2 and 0 of them; an average of averages would give a different value.
    let records = [
        Rec {
            tag: Some(0),
            size: None,
            price: Some(40),
        },
        Rec {
            tag: Some(0),
            size: None,
            price: Some(80),
        },
        Rec {
            tag: Some(0),
            size: None,
            price: Some(2),
        },
        Rec {
            tag: Some(0),
            size: None,
            price: None,
        },
    ];
    let expected = (10.0 + 20.0 + 0.5) / 3.0;
    for shards in [1, 2, 3, 16] {
        let result = collection(shards, &records)?.query(
            &Query::new()
                .group_by(["tag"])
                .reduce([Reducer::avg("price"), Reducer::count()]),
        )?;
        assert_eq!(
            result.groups[0].reduced,
            vec![Aggregate::Number(expected), Aggregate::Count(4)]
        );
    }
    Ok(())
}

#[test]
fn missing_group_and_null_aggregates() -> Result<()> {
    let coll = collection(4, &sample())?;
    let result = coll.query(&Query::new().group_by(["tag"]).reduce(all_reducers()))?;
    assert_eq!(result.total, 3);
    let missing = &result.groups[2];
    assert_eq!(missing.values, vec![None]);
    assert_eq!(missing.reduced[0], Aggregate::Count(2));
    assert_eq!(missing.reduced[1], Aggregate::Number(25.0));

    // Records without a price: sum/min/max/avg are Null, count still counts.
    let none = coll.query(
        &Query::new()
            .filter(Filter::missing("price"))
            .group_by(["tag"])
            .reduce(all_reducers()),
    )?;
    for group in &none.groups {
        assert!(matches!(group.reduced[0], Aggregate::Count(_)));
        assert!(group.reduced[1..].iter().all(|a| *a == Aggregate::Null));
    }
    Ok(())
}

#[test]
fn multi_field_groups_use_values_in_group_by_order() -> Result<()> {
    let coll = collection(3, &sample())?;
    let result = coll.query(
        &Query::new()
            .group_by(["tag", "size"])
            .reduce([Reducer::count()]),
    )?;
    let expected = vec![
        (vec![text("t0"), text("1")], 1),
        (vec![text("t0"), text("2")], 1),
        (vec![text("t0"), None], 1),
        (vec![text("t1"), text("1")], 2),
        (vec![None, text("2")], 1),
        (vec![None, None], 1),
    ];
    assert_eq!(counts(&result), expected);
    // Reversed field order: the same records grouped size-first.
    let swapped = coll.query(
        &Query::new()
            .group_by(["size", "tag"])
            .reduce([Reducer::count()]),
    )?;
    assert_eq!(swapped.groups[0].values, vec![text("1"), text("t0")]);
    Ok(())
}

#[test]
fn group_sorting_and_paging() -> Result<()> {
    let coll = collection(5, &sample())?;
    let base = Query::new()
        .group_by(["tag", "size"])
        .reduce([Reducer::count(), Reducer::sum("price")]);

    // By count descending; ties in ascending group values.
    let by_count = coll.query(
        &base
            .clone()
            .sort_groups_by(GroupKey::Reducer(0), Order::Desc),
    )?;
    let values: Vec<_> = by_count.groups.iter().map(|g| g.values.clone()).collect();
    assert_eq!(values[0], vec![text("t1"), text("1")]);
    assert_eq!(values[1], vec![text("t0"), text("1")]);
    assert_eq!(values[5], vec![None, None]);

    // By sum ascending: Null sums (no price) come last in both directions.
    for order in [Order::Asc, Order::Desc] {
        let by_sum = coll.query(&base.clone().sort_groups_by(GroupKey::Reducer(1), order))?;
        let tail: Vec<_> = by_sum
            .groups
            .iter()
            .rev()
            .take(2)
            .map(|g| g.reduced[1].clone())
            .collect();
        assert_eq!(tail, vec![Aggregate::Null, Aggregate::Null]);
    }
    let asc = coll.query(
        &base
            .clone()
            .sort_groups_by(GroupKey::Reducer(1), Order::Asc),
    )?;
    assert_eq!(asc.groups[0].reduced[1], Aggregate::Number(1.0)); // t1,1: 2 + -1

    // By group field descending; the missing group stays last. Second key breaks ties.
    let by_tag = coll.query(
        &base
            .clone()
            .sort_groups_by(GroupKey::Field("tag".into()), Order::Desc)
            .sort_groups_by(GroupKey::Field("size".into()), Order::Desc),
    )?;
    let values: Vec<_> = by_tag.groups.iter().map(|g| g.values.clone()).collect();
    assert_eq!(values[0], vec![text("t1"), text("1")]);
    assert_eq!(values[1], vec![text("t0"), text("2")]);
    assert_eq!(values[2], vec![text("t0"), text("1")]);
    assert_eq!(values[3], vec![text("t0"), None]);
    assert_eq!(values[4], vec![None, text("2")]);
    assert_eq!(values[5], vec![None, None]);

    // Paging counts groups; `total` is the number of groups before paging.
    let page = coll.query(&base.clone().offset(2).limit(3))?;
    let all = coll.query(&base)?;
    assert_eq!(page.total, 6);
    assert_eq!(page.groups, all.groups[2..5]);
    assert!(coll.query(&base.clone().offset(9))?.groups.is_empty());
    assert!(coll.query(&base.clone().limit(0))?.groups.is_empty());
    Ok(())
}

#[test]
fn numeric_group_values_are_canonical_and_sorted_by_number() -> Result<()> {
    let records: Vec<Rec> = [10u8, 9, 100, 9]
        .iter()
        .map(|&s| Rec {
            tag: None,
            size: Some(s),
            price: None,
        })
        .collect();
    let coll = collection(2, &records)?;
    let result = coll.query(&Query::new().group_by(["size"]).reduce([Reducer::count()]))?;
    let values: Vec<_> = result.groups.iter().map(|g| g.values[0].clone()).collect();
    assert_eq!(values, vec![text("9"), text("10"), text("100")]);
    Ok(())
}

#[test]
fn empty_group_by_makes_one_group_of_all_matches() -> Result<()> {
    let coll = collection(4, &sample())?;
    let one = coll.query(
        &Query::new()
            .group_by(Vec::<&str>::new())
            .reduce([Reducer::count(), Reducer::max("price")]),
    )?;
    assert_eq!(one.total, 1);
    assert_eq!(one.groups[0].values, Vec::<Option<Vec<u8>>>::new());
    assert_eq!(
        one.groups[0].reduced,
        vec![Aggregate::Count(7), Aggregate::Number(25.0)]
    );
    // `reduce` alone behaves the same.
    assert_eq!(
        coll.query(&Query::new().reduce([Reducer::count(), Reducer::max("price")]))?,
        one
    );
    // No matches: no groups.
    let none = coll.query(
        &Query::new()
            .filter(Filter::eq("tag", "nope"))
            .reduce([Reducer::count()]),
    )?;
    assert_eq!((none.total, none.groups.len()), (0, 0));
    Ok(())
}

#[test]
fn count_only_and_ignored_row_settings() -> Result<()> {
    let coll = collection(3, &sample())?;
    let base = Query::new().group_by(["tag"]).reduce([Reducer::count()]);
    let counted = coll.query(&base.clone().count_only().limit(1))?;
    assert_eq!(
        (counted.total, counted.groups.len(), counted.rows.len()),
        (3, 0, 0)
    );
    // Row projections and row sort do not change grouped output.
    let plain = coll.query(&base)?;
    assert_eq!(coll.query(&base.clone().keys_only())?, plain);
    assert_eq!(coll.query(&base.clone().fields(["tag"]))?, plain);
    assert_eq!(
        coll.query(&base.clone().sort_by("price", Order::Desc))?,
        plain
    );
    // Reducers are still validated for count only.
    assert!(coll
        .query(
            &Query::new()
                .group_by(["tag"])
                .reduce([Reducer::sum("nope")])
                .count_only()
        )
        .is_err());
    Ok(())
}

#[test]
fn invalid_queries_fail() -> Result<()> {
    let coll = collection(2, &sample())?;
    let run = |q: Query| coll.query(&q);
    assert!(
        matches!(run(Query::new().group_by(["nope"])), Err(Error::UnknownField(f)) if f == "nope")
    );
    assert!(matches!(
        run(Query::new().reduce([Reducer::sum("nope")])),
        Err(Error::UnknownField(_))
    ));
    // A text field is reduced by the values that read as numbers (T087): none here.
    let avg = run(Query::new().reduce([Reducer::avg("tag")]))?;
    assert_eq!(avg.groups[0].reduced, vec![Aggregate::Null]);
    let grouped = Query::new().group_by(["tag"]).reduce([Reducer::count()]);
    assert!(matches!(
        run(grouped
            .clone()
            .sort_groups_by(GroupKey::Field("size".into()), Order::Asc)),
        Err(Error::UnknownField(_))
    ));
    assert!(matches!(
        run(grouped.sort_groups_by(GroupKey::Reducer(1), Order::Asc)),
        Err(Error::UnknownField(_))
    ));
    Ok(())
}

#[test]
fn filters_apply_before_grouping_and_plain_queries_have_no_groups() -> Result<()> {
    let coll = collection(3, &sample())?;
    let result = coll.query(
        &Query::new()
            .filter(Filter::eq("tag", "t0"))
            .group_by(["size"])
            .reduce([Reducer::count()]),
    )?;
    assert_eq!(
        counts(&result),
        vec![(vec![text("1")], 1), (vec![text("2")], 1), (vec![None], 1)]
    );
    let plain = coll.query(&Query::new())?;
    assert!(plain.groups.is_empty());
    assert_eq!(plain.rows.len(), 7);
    Ok(())
}

#[test]
fn fractional_sums_do_not_depend_on_the_shard_count() -> Result<()> {
    let db = |shards: usize| -> Result<Collection> {
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
            ..Config::default()
        });
        let c = db.create_collection("c", Schema::new().text("g").numeric("x"))?;
        for i in 0..500 {
            let x = format!("{}", f64::from(i) * 0.1 + 1e-9 * f64::from(i % 7));
            c.insert(&format!("k{i}"), &[("g", b"a"), ("x", x.as_bytes())])?;
        }
        Ok(c)
    };
    let q = Query::new()
        .group_by(["g"])
        .reduce([Reducer::sum("x"), Reducer::avg("x")]);
    let one = db(1)?.query(&q)?;
    for shards in [2, 7, 16] {
        assert_eq!(db(shards)?.query(&q)?, one);
    }
    Ok(())
}

/// The T087 reducers, with the semantics measured on Redis 8.2.3, through 1 and 3 shards
/// and through the parts partitions exchange.
#[test]
fn every_reducer_merges_across_shards_and_parts() -> Result<()> {
    let r = |tag, size, price| Rec { tag, size, price };
    let records = vec![
        r(Some(0), Some(1), Some(40)),
        r(Some(0), Some(2), Some(80)),
        r(Some(0), Some(2), Some(120)),
        r(Some(1), Some(4), Some(160)),
        r(Some(1), Some(5), Some(200)),
        r(Some(1), None, None),
        r(Some(2), Some(6), Some(240)),
    ];
    let q = Query::new()
        .group_by(["tag"])
        .reduce([
            Reducer::count_distinct("size"),
            Reducer::stddev("size"),
            Reducer::quantile("price", Fraction::new(0.5)?),
            Reducer::quantile("price", Fraction::new(0.25)?),
            Reducer::to_list("size"),
            Reducer::first_value("price", Some(("size".into(), Order::Desc))),
            Reducer::first_value("size", None),
            Reducer::random_sample("size", 10),
            Reducer::random_sample("size", 1),
            Reducer::sum("tag"),
        ])
        .sort_groups_by(GroupKey::Field("tag".into()), Order::Asc);
    for shards in [1, 3] {
        let coll = collection(shards, &records)?;
        let direct = coll.query(&q)?;
        let parts = rations::query::parts::QueryParts::decode(&coll.query_parts(&q)?.encode())?;
        let merged = rations::query::parts::QueryParts::merge([parts], &q)?;
        for result in [&direct, &merged] {
            let t0 = &result.groups[0].reduced;
            assert_eq!(t0[0], Aggregate::Count(2), "{shards}");
            match t0[1] {
                Aggregate::Number(x) => assert!((x - 0.577_350_269_189_625_8).abs() < 1e-12),
                ref other => panic!("{other:?}"),
            }
            assert_eq!(t0[2], Aggregate::Number(20.0));
            assert_eq!(t0[3], Aggregate::Number(10.0));
            assert_eq!(t0[4], Aggregate::List(vec![b"1".to_vec(), b"2".to_vec()]));
            // The largest size is 2, held by two records: the smaller key wins.
            assert_eq!(t0[5], Aggregate::Value(b"20".to_vec()));
            assert_eq!(t0[6], Aggregate::Value(b"1".to_vec()));
            match &t0[7] {
                Aggregate::List(items) => {
                    let mut items = items.clone();
                    items.sort();
                    assert_eq!(items, vec![b"1".to_vec(), b"2".to_vec(), b"2".to_vec()]);
                }
                other => panic!("{other:?}"),
            }
            match &t0[8] {
                Aggregate::List(items) => assert_eq!(items.len(), 1),
                other => panic!("{other:?}"),
            }
            // `t0` does not read as a number.
            assert_eq!(t0[9], Aggregate::Null);
            // A group with one value: a deviation of 0.
            let t2 = &result.groups[2].reduced;
            assert_eq!(t2[1], Aggregate::Number(0.0));
            assert_eq!(t2[2], Aggregate::Number(60.0));
            // FIRST_VALUE BY prefers a record that has the BY value.
            let t1 = &result.groups[1].reduced;
            assert_eq!(t1[5], Aggregate::Value(b"50".to_vec()));
        }
    }
    Ok(())
}
