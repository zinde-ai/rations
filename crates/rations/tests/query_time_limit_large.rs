//! A limit that is kept changes nothing, also where results are far larger than one deadline
//! check covers: many ties, unicode text, several shards, grouping and cursors.

use std::num::NonZeroUsize;

use rations::db::Config;
use rations::engine::{
    AggregateOptions, IndexDefinition, IndexField, Rations, Reduce, SearchOptions,
};
use rations::query::Order;

const ROWS: usize = 20_000;
const KEPT: u64 = 60_000;

fn engine(shards: usize) -> Rations {
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    });
    engine
        .create_index(
            &IndexDefinition::new("large")
                .prefix("item:")
                .field(IndexField::text("title"))
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price").sortable()),
        )
        .unwrap();
    for n in 0..ROWS {
        let title = match n % 3 {
            0 => "red needle shoes",
            1 => "needle needle café",
            _ => "a long blue needle for the 東京 shoe shop",
        };
        let cat = ["sale", "new", "été"][n % 3];
        let price = (n % 7).to_string();
        engine
            .hash_set(
                &format!("item:{n:05}"),
                &[
                    ("title", title.as_bytes()),
                    ("cat", cat.as_bytes()),
                    ("price", price.as_bytes()),
                ],
            )
            .unwrap();
    }
    engine
}

#[test]
fn a_kept_limit_returns_the_same_large_search_results() {
    let page = || SearchOptions::new().limit(4_090, 20);
    let searches = [
        ("*", page().sort_by("price", Order::Asc)),
        ("*", page().sort_by("price", Order::Desc).with_sort_keys()),
        ("needle", page().with_scores()),
        ("*eedl*", page().with_scores()),
        ("%nedle%", page().with_scores()),
        ("caf*", page()),
        ("@cat:{été}", page().sort_by("price", Order::Asc)),
        ("*", page()),
    ];
    for shards in [1, 8] {
        let engine = engine(shards);
        for (query, options) in &searches {
            let read = |options: &SearchOptions| {
                let found = engine.search("large", query, options).unwrap();
                let documents: Vec<_> = found
                    .documents
                    .into_iter()
                    .map(|d| (d.key, d.score, d.sort_key, d.fields))
                    .collect();
                (found.total, documents)
            };
            let free = read(options);
            assert!(!free.1.is_empty(), "{query} on {shards} shards");
            assert_eq!(
                read(&options.clone().timeout_ms(KEPT)),
                free,
                "{query} on {shards} shards"
            );
        }
    }
}

#[test]
fn a_kept_limit_returns_the_same_large_aggregation_rows() {
    let new = AggregateOptions::new;
    let reducers = [
        Reduce::count().alias("n"),
        Reduce::new("SUM", &["@price"]).alias("sum"),
        Reduce::new("MIN", &["@price"]).alias("min"),
        Reduce::new("MAX", &["@price"]).alias("max"),
        Reduce::new("AVG", &["@price"]).alias("avg"),
        Reduce::new("STDDEV", &["@price"]).alias("stddev"),
        Reduce::new("QUANTILE", &["@price", "0.5"]).alias("median"),
        Reduce::new("COUNT_DISTINCT", &["@price"]).alias("distinct"),
        Reduce::new("COUNT_DISTINCTISH", &["@price"]).alias("about"),
        Reduce::new("TOLIST", &["@cat"]).alias("cats"),
        Reduce::new("FIRST_VALUE", &["@cat", "BY", "@price", "DESC"]).alias("first"),
    ];
    let cases = [
        // More rows and more groups than one check covers, with many ties.
        new()
            .load(&["price", "cat"])
            .sort_by(&[("price", Order::Desc)], Some(9_000))
            .limit(4_090, 20),
        new()
            .load_all()
            .apply("@price * 2", "double")
            .filter("@double > 2")
            .sort_by(&[("double", Order::Asc)], Some(ROWS)),
        new()
            .group_by(&["price"], &reducers)
            .sort_by(&[("price", Order::Asc)], None),
        new()
            .load(&["__key"])
            .group_by(&["__key"], &[Reduce::count().alias("n")])
            .sort_by(&[("n", Order::Asc)], Some(ROWS))
            .limit(0, ROWS),
        new()
            .load(&["price", "title"])
            .group_by(&["price", "title"], &[Reduce::count().alias("n")])
            .group_by(&["price"], &reducers[..2])
            .sort_by(&[("price", Order::Desc)], None),
    ];
    for shards in [1, 8] {
        let engine = engine(shards);
        for (case, options) in cases.iter().enumerate() {
            let read = |options: &AggregateOptions| {
                let found = engine.aggregate("large", "needle", options).unwrap();
                assert!(!found.rows.is_empty(), "case {case}");
                // Groups without a sort, and the values of a list, come in no fixed order.
                let rows: Vec<_> = found
                    .rows
                    .into_iter()
                    .map(|row| format!("{row:?}"))
                    .collect();
                (found.total, rows, found.warnings)
            };
            let free = read(options);
            let kept = read(&options.clone().timeout_ms(KEPT));
            assert_eq!(kept, free, "case {case} on {shards} shards");
        }
    }
}

#[test]
fn a_cursor_opened_under_a_limit_returns_every_row_once() {
    let engine = engine(8);
    let options = AggregateOptions::new()
        .load(&["__key"])
        .sort_by(&[("__key", Order::Asc)], Some(ROWS))
        .limit(0, ROWS)
        .timeout_ms(KEPT);
    let mut batch = engine
        .aggregate_cursor("large", "*", &options, Some(1_000), None)
        .unwrap();
    let mut rows = batch.rows.len();
    while batch.id != 0 {
        batch = engine.cursor_read("large", batch.id, Some(1_000)).unwrap();
        rows += batch.rows.len();
    }
    assert_eq!(rows, ROWS);
}

#[test]
fn the_largest_accepted_limit_is_kept() {
    let engine = engine(8);
    let ms = i64::MAX as u64;
    let found = engine
        .search("large", "needle", &SearchOptions::new().timeout_ms(ms))
        .unwrap();
    assert_eq!(found.total, ROWS as u64);
    let grouped = AggregateOptions::new()
        .group_by(&["cat"], &[Reduce::count().alias("n")])
        .timeout_ms(ms);
    assert_eq!(
        engine.aggregate("large", "*", &grouped).unwrap().rows.len(),
        3
    );
}
