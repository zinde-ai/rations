//! Mergeable query parts (T026): records split by key over 1..=5 databases, the parts of
//! their queries merged, must give exactly the result of the query on one database
//! holding every record. Parts also round-trip through encode and decode.

use std::ops::Bound;

use proptest::prelude::*;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::group::{GroupKey, Reducer};
use rations::query::parts::QueryParts;
use rations::query::{Order, Query, QueryResult, Row};
use rations::schema::Schema;
use rations::{Number, Result};

/// A record: optional `tag`, `size` and `price` (in quarters), so values tie often.
#[derive(Clone, Debug)]
struct Rec {
    tag: Option<u8>,
    size: Option<u8>,
    price: Option<i32>,
}

fn rec() -> impl Strategy<Value = Rec> {
    (
        proptest::option::of(0u8..4),
        proptest::option::of(0u8..3),
        proptest::option::of(-40i32..40),
    )
        .prop_map(|(tag, size, price)| Rec { tag, size, price })
}

fn fill(items: &Collection, records: &[(usize, &Rec)]) -> Result<()> {
    for (i, rec) in records {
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
    Ok(())
}

fn collection(records: &[(usize, &Rec)]) -> Result<Collection> {
    let db = Database::new(Config::default());
    let items = db.create_collection(
        "items",
        Schema::new().text("tag").numeric("size").numeric("price"),
    )?;
    fill(&items, records)?;
    Ok(items)
}

/// One collection with every record, and `n` collections splitting them by key.
fn split(records: &[Rec], n: usize) -> Result<(Collection, Vec<Collection>)> {
    let all: Vec<(usize, &Rec)> = records.iter().enumerate().collect();
    let whole = collection(&all)?;
    let mut shares: Vec<Vec<(usize, &Rec)>> = vec![Vec::new(); n];
    for &(i, rec) in &all {
        let key_sum: usize = format!("k{i}").bytes().map(usize::from).sum();
        shares[key_sum % n].push((i, rec));
    }
    let parts = shares
        .iter()
        .map(|share| collection(share))
        .collect::<Result<_>>()?;
    Ok((whole, parts))
}

fn filter(choice: u8, tag: u8, bound: i32) -> Filter {
    let number = |q: i32| Number::new(f64::from(q) / 4.0).expect("finite");
    match choice % 6 {
        0 => Filter::All,
        1 => Filter::eq("tag", format!("t{tag}")),
        2 => Filter::range("price", Bound::Included(number(bound)), Bound::Unbounded),
        3 => Filter::and([Filter::exists("size"), Filter::eq("tag", format!("t{tag}"))]),
        4 => Filter::missing("price").negated(),
        _ => Filter::or([
            Filter::eq("tag", format!("t{tag}")),
            Filter::missing("size"),
        ]),
    }
}

/// Group-by field picks, reducer picks and group sort picks (`true`: descending).
type GroupShape = (Vec<u8>, Vec<u8>, Vec<(u8, bool)>);

/// A rows' key and its fields, for comparing rows regardless of order.
type RowView = (String, Vec<(String, Vec<u8>)>);

#[derive(Clone, Debug)]
struct Shape {
    filter: (u8, u8, i32),
    sort: Vec<(u8, bool)>,
    group: Option<GroupShape>,
    offset: usize,
    limit: Option<usize>,
    projection: u8,
}

fn shape() -> impl Strategy<Value = Shape> {
    (
        (0u8..6, 0u8..4, -40i32..40),
        proptest::collection::vec((0u8..3, any::<bool>()), 0..3),
        proptest::option::of((
            proptest::collection::vec(0u8..2, 0..3),
            proptest::collection::vec(0u8..5, 0..5),
            proptest::collection::vec((0u8..6, any::<bool>()), 0..3),
        )),
        0usize..8,
        proptest::option::of(0usize..12),
        0u8..4,
    )
        .prop_map(|(filter, sort, group, offset, limit, projection)| Shape {
            filter,
            sort,
            group,
            offset,
            limit,
            projection,
        })
}

fn order(desc: bool) -> Order {
    if desc {
        Order::Desc
    } else {
        Order::Asc
    }
}

fn build(shape: &Shape) -> Query {
    let (choice, tag, bound) = shape.filter;
    let mut query = Query::new().filter(filter(choice, tag, bound));
    query = match shape.projection {
        0 => query,
        1 => query.keys_only(),
        2 => query.fields(["price", "tag"]),
        _ => query.count_only(),
    };
    if let Some(limit) = shape.limit {
        query = query.limit(limit);
    }
    query = query.offset(shape.offset);
    if let Some((by, reducers, sorts)) = &shape.group {
        let fields = ["tag", "size"];
        let by: Vec<&str> = by.iter().map(|&b| fields[usize::from(b)]).collect();
        let mut reduce = Vec::new();
        for &r in reducers {
            reduce.push(match r {
                0 => Reducer::count(),
                1 => Reducer::sum("price"),
                2 => Reducer::min("size"),
                3 => Reducer::max("price"),
                _ => Reducer::avg("price"),
            });
        }
        let (by_len, reduce_len) = (by.len(), reduce.len());
        query = query.group_by(by.clone()).reduce(reduce);
        for &(key, desc) in sorts {
            let key = usize::from(key);
            if key < by_len {
                query = query.sort_groups_by(GroupKey::Field(by[key].into()), order(desc));
            } else if key - by_len < reduce_len {
                query = query.sort_groups_by(GroupKey::Reducer(key - by_len), order(desc));
            }
        }
    } else {
        let fields = ["tag", "size", "price"];
        for &(field, desc) in &shape.sort {
            query = query.sort_by(fields[usize::from(field)], order(desc));
        }
    }
    query
}

fn sorted_rows(rows: &[Row]) -> Vec<RowView> {
    let mut out: Vec<_> = rows
        .iter()
        .map(|row| {
            let mut fields: Vec<_> = row
                .fields
                .iter()
                .map(|(n, v)| (n.to_string(), v.clone()))
                .collect();
            fields.sort();
            (row.key.to_string(), fields)
        })
        .collect();
    out.sort();
    out
}

/// Merged parts against the same query on one database.
fn check(whole: &Collection, shares: &[Collection], query: &Query, shape: &Shape) -> Result<()> {
    let exact = shape.group.is_some() || !shape.sort.is_empty();
    let expected = whole.query(query)?;
    let mut parts = Vec::new();
    for share in shares {
        let part = share.query_parts(query)?;
        let bytes = part.encode();
        let decoded = QueryParts::decode(&bytes)?;
        assert_eq!(decoded.encode(), bytes, "parts round-trip");
        parts.push(decoded);
    }
    let merged = QueryParts::merge(parts, query)?;
    if exact {
        assert_eq!(merged, expected);
        return Ok(());
    }
    // Unsorted: row order is unspecified, and with a limit so is the page; the total
    // and the page size are exact, and the rows are rows of the full result.
    assert_eq!(merged.total, expected.total);
    assert_eq!(merged.rows.len(), expected.rows.len());
    let everything = whole.query(&query.clone().offset(0).limit(usize::MAX))?;
    let all = sorted_rows(&everything.rows);
    for row in sorted_rows(&merged.rows) {
        assert!(all.contains(&row), "{row:?} is not a match");
    }
    if shape.offset == 0 && shape.limit.is_none() {
        assert_eq!(sorted_rows(&merged.rows), all);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn merged_parts_equal_one_database(
        records in proptest::collection::vec(rec(), 0..40),
        n in 1usize..=5,
        shape in shape(),
    ) {
        let (whole, shares) = split(&records, n).expect("collections");
        let query = build(&shape);
        check(&whole, &shares, &query, &shape).expect("query");
    }

    #[test]
    fn unlimited_unsorted_merge_returns_every_match(
        records in proptest::collection::vec(rec(), 0..40),
        n in 1usize..=5,
        choice in 0u8..6,
        tag in 0u8..4,
    ) {
        let (whole, shares) = split(&records, n).expect("collections");
        let query = Query::new().filter(filter(choice, tag, 0));
        let expected = whole.query(&query).expect("whole");
        let parts: Vec<QueryParts> = shares
            .iter()
            .map(|share| share.query_parts(&query).expect("parts"))
            .collect();
        let merged = QueryParts::merge(parts, &query).expect("merge");
        prop_assert_eq!(merged.total, expected.total);
        prop_assert_eq!(sorted_rows(&merged.rows), sorted_rows(&expected.rows));
    }
}

fn pair_of(shape: &Shape) -> (Collection, Vec<Collection>, Query) {
    let records: Vec<Rec> = (0u8..12)
        .map(|i| Rec {
            tag: Some(i % 3),
            size: (i % 4 != 0).then_some(i % 3),
            price: (i % 5 != 0).then_some(i32::from(i) - 5),
        })
        .collect();
    let (whole, shares) = split(&records, 3).expect("split");
    (whole, shares, build(shape))
}

#[test]
fn fixed_shapes_merge_exactly() -> Result<()> {
    let sorted = Shape {
        filter: (0, 0, 0),
        sort: vec![(0, false), (1, true)],
        group: None,
        offset: 2,
        limit: Some(5),
        projection: 0,
    };
    let grouped = Shape {
        filter: (4, 0, 0),
        sort: Vec::new(),
        group: Some((vec![0, 1], vec![0, 1, 2, 3, 4], vec![(2, true), (0, false)])),
        offset: 1,
        limit: Some(4),
        projection: 0,
    };
    let counted = Shape {
        projection: 3,
        ..grouped.clone()
    };
    let count_rows = Shape {
        projection: 3,
        ..sorted.clone()
    };
    for shape in [sorted, grouped, counted, count_rows] {
        let (whole, shares, query) = pair_of(&shape);
        check(&whole, &shares, &query, &shape)?;
    }
    Ok(())
}

#[test]
fn merging_into_a_result_does_not_depend_on_part_order() -> Result<()> {
    let shape = Shape {
        filter: (0, 0, 0),
        sort: vec![(2, true)],
        group: None,
        offset: 0,
        limit: Some(7),
        projection: 1,
    };
    let (whole, shares, query) = pair_of(&shape);
    let mut parts = shares
        .iter()
        .map(|s| s.query_parts(&query))
        .collect::<Result<Vec<_>>>()?;
    parts.reverse();
    let merged: QueryResult = QueryParts::merge(parts, &query)?;
    assert_eq!(merged, whole.query(&query)?);
    Ok(())
}
