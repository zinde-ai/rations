//! Verifies that an unenforced or generous deadline preserves the complete result.

mod common;

use rations::engine::{AggregateOptions, Reduce, SearchOptions};
use rations::query::Order;

#[test]
fn a_limit_that_is_kept_changes_nothing() {
    let engine = common::shop();
    let search = SearchOptions::new()
        .sort_by("price", Order::Asc)
        .with_scores()
        .with_sort_keys()
        .limit(0, 20);
    let aggregate = AggregateOptions::new()
        .group_by(&["cat"], &[Reduce::count().alias("n")])
        .sort_by(&[("cat", Order::Asc)], None);

    let search_result = |options: &SearchOptions| {
        let result = engine.search("shop", "*", options).unwrap();
        assert_eq!((result.total, result.documents.len()), (6, 6));
        let documents = result
            .documents
            .into_iter()
            .map(|doc| (doc.key, doc.score, doc.sort_key, doc.fields))
            .collect::<Vec<_>>();
        (result.index, result.total, documents)
    };
    let aggregate_result = |options: &AggregateOptions| {
        let result = engine.aggregate("shop", "*", options).unwrap();
        assert_eq!((result.total, result.rows.len()), (3, 3));
        (result.index, result.total, result.rows, result.warnings)
    };
    for ms in [0, 60_000] {
        assert_eq!(
            search_result(&search),
            search_result(&search.clone().timeout_ms(ms))
        );
        assert_eq!(
            aggregate_result(&aggregate),
            aggregate_result(&aggregate.clone().timeout_ms(ms))
        );
    }

    for ms in [i64::MAX as u64 + 1, u64::MAX] {
        let search_error = engine
            .search("shop", "*", &search.clone().timeout_ms(ms))
            .unwrap_err();
        let aggregate_error = engine
            .aggregate("shop", "*", &aggregate.clone().timeout_ms(ms))
            .unwrap_err();
        for error in [search_error, aggregate_error] {
            assert!(error.to_string().contains("timeout_ms must be from 0 to"));
        }
    }
}
