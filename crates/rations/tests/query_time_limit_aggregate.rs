//! Aggregation deadlines and cursor cleanup through the public Rust library.

mod query_time_limit_data;

use std::num::NonZeroUsize;
use std::thread;
use std::time::Duration;

use query_time_limit_data::{populated, ROWS};
use rations::engine::{AggregateOptions, Reduce};
use rations::Error;

#[test]
fn an_aggregation_stops_at_its_time_limit() {
    let engine = populated(NonZeroUsize::MIN);
    // One group per row: grouping by the one category takes microseconds,
    // which no limit of 1 ms can stop.
    let grouped = AggregateOptions::new().group_by(&["price"], &[Reduce::count().alias("n")]);
    let documents = AggregateOptions::new().load_all();

    let complete = engine.aggregate("timed", "*", &grouped).unwrap();
    assert_eq!(complete.rows.len(), ROWS);
    let one = rations::expr::Val::Num(1.0);
    assert!(complete
        .rows
        .iter()
        .all(|row| row.iter().any(|(name, n)| name == "n" && *n == one)));
    let complete = engine.aggregate_prefix("item:", "*", &documents).unwrap();
    assert_eq!(complete.rows.len(), ROWS);
    drop(complete);

    let grouped_error = engine
        .aggregate("timed", "*", &grouped.timeout_ms(1))
        .unwrap_err();
    assert!(
        matches!(grouped_error, Error::QueryTimeout(1)),
        "{grouped_error}"
    );
    let timed = documents.clone().timeout_ms(1);
    let document_error = engine.aggregate_prefix("item:", "*", &timed).unwrap_err();
    assert!(
        matches!(document_error, Error::QueryTimeout(1)),
        "{document_error}"
    );
    for result in [
        engine.aggregate_cursor("timed", "*", &timed, Some(1), None),
        engine.aggregate_prefix_cursor("item:", "*", &timed, Some(1), None),
    ] {
        let error = result.unwrap_err();
        assert!(matches!(error, Error::QueryTimeout(1)), "{error}");
    }

    // Fill every cursor slot to check that neither failed open left a reservation.
    let open = |options: &AggregateOptions| {
        engine
            .aggregate_cursor("timed", "@price:[1 3]", options, Some(1), None)
            .unwrap()
    };
    let opening_ms = 250;
    let first = open(&documents.clone().timeout_ms(opening_ms));
    assert_ne!(first.id, 0);
    assert_eq!(first.rows.len(), 1);
    let mut ids = Vec::new();
    for _ in 1..128 {
        let batch = open(&documents);
        assert_ne!(batch.id, 0);
        ids.push(batch.id);
    }
    for id in ids {
        engine.cursor_delete("timed", id).unwrap();
    }
    thread::sleep(Duration::from_millis(opening_ms + 25));
    let rest = engine.cursor_read("timed", first.id, Some(3)).unwrap();
    assert_eq!(rest.rows.len(), 2);
    assert_eq!(rest.id, 0);
}
