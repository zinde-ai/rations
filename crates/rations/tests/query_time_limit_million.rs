//! Measures cancellation latency separately from the debug test suite.
#![cfg(not(debug_assertions))]

// This benchmark-sized fixture uses the same loader at a larger record count.
#[allow(dead_code)]
mod query_time_limit_data;

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use rations::engine::SearchOptions;
use rations::query::Order;

#[test]
fn a_million_record_search_returns_within_fifty_ms_of_its_deadline() {
    let rows = 1_000_000;
    let engine = query_time_limit_data::with_records(NonZeroUsize::MIN, rows);
    let options = SearchOptions::new()
        .sort_by("price", Order::Asc)
        .with_scores()
        .limit(0, rows);
    let limit_ms = 5;
    let options = options.timeout_ms(limit_ms);
    let start = Instant::now();
    let result = engine.search("timed", "red shoes", &options);
    let elapsed = start.elapsed();
    eprintln!("million-record search took {elapsed:?} with a {limit_ms} ms deadline");

    match result {
        Ok(reply) => panic!("search returned {} matches after its deadline", reply.total),
        Err(error) => {
            assert_eq!(format!("{error:?}"), format!("QueryTimeout({limit_ms})"));
            assert!(elapsed <= Duration::from_millis(limit_ms + 50), "{error}");
        }
    }
}
