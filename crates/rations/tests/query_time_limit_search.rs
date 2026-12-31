//! Search deadlines through the public Rust library.

mod query_time_limit_data;

use std::num::NonZeroUsize;

use query_time_limit_data::{populated, ROWS};
use rations::engine::SearchOptions;
use rations::query::Order;
use rations::Error;

#[test]
fn a_search_stops_at_its_time_limit() {
    let engine = populated(NonZeroUsize::MIN);
    let options = SearchOptions::new().limit(0, ROWS);
    for (name, query, options) in [
        ("infix", "*eedl*", options.clone().no_content()),
        ("scored", "red shoes", options.clone().with_scores()),
        ("sorted", "*", options.sort_by("price", Order::Asc)),
    ] {
        let run = |options| {
            if name == "infix" {
                engine.search_prefix("item:", query, options)
            } else {
                engine.search("timed", query, options)
            }
        };
        let complete = run(&options).unwrap();
        assert_eq!(complete.total, ROWS as u64, "{name}");
        assert_eq!(complete.documents.len(), ROWS, "{name}");
        if name == "scored" {
            assert!(complete.documents.iter().all(|doc| doc.score.is_some()));
        }
        if name == "sorted" {
            assert_eq!(
                complete.documents.first().unwrap().key,
                format!("item:{}", ROWS - 1)
            );
            assert_eq!(complete.documents.last().unwrap().key, "item:0");
        }
        drop(complete);

        let error = run(&options.clone().timeout_ms(1)).unwrap_err();
        assert!(matches!(error, Error::QueryTimeout(1)), "{name}: {error}");
    }
}
