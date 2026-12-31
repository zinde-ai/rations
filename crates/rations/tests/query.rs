//! Cross-shard queries: validation, totals, paging edges, projection, and identical
//! results with 1 and 16 shards.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::ops::Bound::{Excluded, Included, Unbounded};

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::{Query, QueryResult, Row};
use rations::schema::Schema;
use rations::{Error, Number, Result};

const RECORDS: usize = 48;

/// 48 records: `item-00` … `item-47`. Even ones are tagged `sale`, odd ones
/// `regular`; `price` is `i % 5` except every 7th record has none; every record has
/// an unindexed `note`.
fn collection(shards: usize) -> Result<Collection> {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero shard count"),
        ..Config::default()
    });
    let items = db.create_collection("items", Schema::new().text("tag").numeric("price"))?;
    for i in 0..RECORDS {
        let tag: &[u8] = if i.is_multiple_of(2) {
            b"sale"
        } else {
            b"regular"
        };
        let price = format!("{}.0", i % 5);
        let note = format!("note {i}");
        let mut fields: Vec<(&str, &[u8])> = vec![("tag", tag), ("note", note.as_bytes())];
        if !i.is_multiple_of(7) {
            fields.push(("price", price.as_bytes()));
        }
        items.insert(&format!("item-{i:02}"), &fields)?;
    }
    Ok(items)
}

fn sorted(mut result: QueryResult) -> QueryResult {
    result.rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    result
}

fn keys(rows: &[Row]) -> Vec<String> {
    rows.iter().map(|row| row.key.to_string()).collect()
}

fn expected_keys(pred: impl Fn(usize) -> bool) -> Vec<String> {
    (0..RECORDS)
        .filter(|&i| pred(i))
        .map(|i| format!("item-{i:02}"))
        .collect()
}

fn price(n: &str) -> Result<Number> {
    Number::parse(n.as_bytes())
}

#[test]
fn totals_count_every_match_before_paging() -> Result<()> {
    for shards in [1, 16] {
        let items = collection(shards)?;
        let cases = [
            (Filter::All, expected_keys(|_| true)),
            (
                Filter::eq("tag", "sale"),
                expected_keys(|i| i.is_multiple_of(2)),
            ),
            (
                Filter::eq("price", "1e0"),
                expected_keys(|i| i % 5 == 1 && !i.is_multiple_of(7)),
            ),
            (
                Filter::missing("price"),
                expected_keys(|i| i.is_multiple_of(7)),
            ),
            (
                Filter::and([
                    Filter::eq("tag", "regular"),
                    Filter::range("price", Excluded(price("1")?), Included(price("3")?)),
                ]),
                expected_keys(|i| i % 2 == 1 && !i.is_multiple_of(7) && matches!(i % 5, 2 | 3)),
            ),
            (
                Filter::or([
                    Filter::Not(Box::new(Filter::exists("price"))),
                    Filter::eq("price", "4"),
                ]),
                expected_keys(|i| i.is_multiple_of(7) || i % 5 == 4),
            ),
            (Filter::eq("tag", "absent"), Vec::new()),
        ];
        for (filter, expected) in cases {
            let query = Query::new().filter(filter.clone());
            let all = sorted(items.query(&query)?);
            assert_eq!(all.total, expected.len() as u64, "{filter:?} on {shards}");
            assert_eq!(keys(&all.rows), expected, "{filter:?} on {shards}");
            for paged in [
                query.clone().offset(3).limit(2),
                query.clone().limit(0),
                query.clone().offset(RECORDS * 2),
                query.clone().count_only(),
                query.clone().keys_only().limit(1),
            ] {
                assert_eq!(items.query(&paged)?.total, all.total, "{paged:?}");
            }
        }
    }
    Ok(())
}

#[test]
fn paging_edges() -> Result<()> {
    let items = collection(16)?;
    let query = Query::new().filter(Filter::eq("tag", "sale"));
    let all: BTreeSet<String> = keys(&items.query(&query)?.rows).into_iter().collect();
    assert_eq!(all.len(), 24);
    for (offset, limit, expected) in [
        (0, Some(24), 24),
        (5, Some(7), 7),
        (21, Some(99), 3),
        (23, Some(1), 1),
        (24, Some(1), 0),  // offset at the end
        (99, Some(10), 0), // offset past the end
        (99, None, 0),     // offset past the end, no limit
        (2, Some(0), 0),   // limit 0
        (0, Some(0), 0),   // limit 0 at the start
        (usize::MAX, Some(2), 0),
        (1, Some(usize::MAX), 23), // offset + limit overflows
        (6, None, 18),
    ] {
        let mut paged = query.clone().offset(offset);
        if let Some(limit) = limit {
            paged = paged.limit(limit);
        }
        let result = items.query(&paged)?;
        assert_eq!(result.total, 24, "offset {offset}, limit {limit:?}");
        assert_eq!(
            result.rows.len(),
            expected,
            "offset {offset}, limit {limit:?}"
        );
        let page: BTreeSet<String> = keys(&result.rows).into_iter().collect();
        assert_eq!(page.len(), expected, "rows are distinct");
        assert!(page.is_subset(&all), "rows match the filter");
    }
    Ok(())
}

#[test]
fn projection_variants() -> Result<()> {
    let items = collection(4)?;
    let one = Query::new().filter(Filter::eq("price", "3"));
    let get = |q: Query| -> Result<Vec<Row>> { Ok(sorted(items.query(&q)?).rows) };

    // Default: every field, numbers in canonical form, as `get` returns them.
    let rows = get(one.clone())?;
    assert_eq!(
        keys(&rows),
        expected_keys(|i| i % 5 == 3 && !i.is_multiple_of(7))
    );
    for row in &rows {
        assert_eq!(Some(row.fields.clone()), items.get(&row.key));
        assert!(row.fields.contains(&("price".into(), b"3".to_vec())));
    }

    // Named fields: indexed and unindexed, in requested order, each once; names the
    // record lacks and names never seen are left out.
    let rows = get(Query::new()
        .filter(Filter::one_of("tag", ["sale"]))
        .fields(["price", "never-seen", "note", "price"]))?;
    assert_eq!(rows.len(), 24);
    for row in &rows {
        let i: usize = row.key["item-".len()..]
            .parse()
            .expect("numeric key suffix");
        let mut expected: Vec<(std::sync::Arc<str>, Vec<u8>)> = Vec::new();
        if !i.is_multiple_of(7) {
            expected.push(("price".into(), (i % 5).to_string().into_bytes()));
        }
        expected.push(("note".into(), format!("note {i}").into_bytes()));
        assert_eq!(row.fields, expected, "{}", row.key);
    }

    // An empty field list and keys_only both return keys with no fields.
    for query in [
        one.clone().fields(Vec::<&str>::new()),
        one.clone().keys_only(),
    ] {
        let rows = get(query)?;
        assert_eq!(
            keys(&rows),
            expected_keys(|i| i % 5 == 3 && !i.is_multiple_of(7))
        );
        assert!(rows.iter().all(|row| row.fields.is_empty()));
    }

    // count_only: the total, no rows, whatever the page.
    for query in [
        one.clone().count_only(),
        one.clone().offset(1).limit(2).count_only(),
        Query::new().count_only().offset(RECORDS),
    ] {
        let result = items.query(&query)?;
        assert!(result.rows.is_empty());
        assert!(result.total > 0);
    }

    // The last projection call wins.
    let rows = get(one.clone().count_only().keys_only().fields(["tag"]))?;
    assert!(rows.iter().all(
        |row| row.fields == vec![("tag".into(), b"regular".to_vec())]
            || row.fields == vec![("tag".into(), b"sale".to_vec())]
    ));
    assert!(!rows.is_empty());
    assert!(items
        .query(&one.fields(["tag"]).count_only())?
        .rows
        .is_empty());
    Ok(())
}

#[test]
fn one_and_sixteen_shards_give_identical_results() -> Result<()> {
    let one = collection(1)?;
    let sixteen = collection(16)?;
    let filters = [
        Filter::All,
        Filter::eq("tag", "sale"),
        Filter::and([Filter::eq("tag", "sale"), Filter::eq("price", "1.0e0")]),
        Filter::range("price", Included(price("2")?), Unbounded),
        Filter::Not(Box::new(Filter::eq("tag", "sale"))),
        Filter::missing("price"),
        Filter::eq("tag", "absent"),
    ];
    for filter in filters {
        let base = Query::new().filter(filter);
        for query in [
            base.clone(),
            base.clone().fields(["note", "tag"]),
            base.clone().keys_only(),
            base.clone().count_only(),
        ] {
            let a = sorted(one.query(&query)?);
            let b = sorted(sixteen.query(&query)?);
            assert_eq!(a, b, "{query:?}");
        }
        // Paged rows may differ (order is unspecified) but totals and sizes match.
        for (offset, limit) in [(0, 5), (10, 10), (40, 10), (0, 0)] {
            let query = base.clone().offset(offset).limit(limit);
            let (a, b) = (one.query(&query)?, sixteen.query(&query)?);
            assert_eq!(a.total, b.total, "{query:?}");
            assert_eq!(a.rows.len(), b.rows.len(), "{query:?}");
        }
    }
    Ok(())
}

#[test]
fn validates_before_dispatch_even_when_no_rows_are_requested() -> Result<()> {
    let items = collection(1)?;
    for query in [
        Query::new().filter(Filter::exists("note")).limit(0),
        Query::new().filter(Filter::exists("note")).count_only(),
    ] {
        assert!(matches!(
            items.query(&query),
            Err(Error::UnknownField(field)) if field == "note"
        ));
    }
    let invalid = Query::new().filter(Filter::eq("price", "NaN"));
    assert!(matches!(
        items.query(&invalid),
        Err(Error::InvalidNumber(value)) if value == "NaN"
    ));
    Ok(())
}
