//! Edge cases of the warning for a missing field: many documents, an index that goes away under
//! a cursor, and readers that race for the last batch.

mod common;

use common::{engine, put};
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations};
use rations::query::Order;

fn warning(name: &str) -> String {
    format!(
        "Could not find the value for a parameter name, consider using exists() if applicable for {name}"
    )
}

/// The index `ix` over `count` documents by `n`; the one at `gap` lacks the field `name`.
fn seeded(count: usize, gap: usize, name: &str) -> Rations {
    let engine = engine();
    let index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("n").sortable())
        .field(IndexField::numeric(name).sortable());
    engine.create_index(&index).unwrap();
    for i in 0..count {
        let number = i.to_string();
        let mut fields = vec![("n", number.as_str())];
        if i != gap {
            fields.push((name, "10"));
        }
        put(&engine, &format!("d:{i}"), &fields);
    }
    engine
}

fn reading(name: &str, max: usize) -> AggregateOptions {
    AggregateOptions::new()
        .sort_by(&[("n", Order::Asc)], Some(max))
        .apply(&format!("@{name} * 2"), "x")
}

#[test]
fn a_gap_after_thousands_of_rows_is_told_once_at_the_end() {
    let engine = seeded(5000, 4321, "stock");
    let options = reading("stock", 5000);
    let mut batch = engine
        .aggregate_cursor("ix", "*", &options, Some(1000), None)
        .unwrap();
    let mut rows = 0;
    while batch.id != 0 {
        assert!(batch.warnings.is_empty(), "{:?}", batch.warnings);
        rows += batch.rows.len();
        batch = engine.cursor_read("ix", batch.id, None).unwrap();
    }
    assert_eq!(rows + batch.rows.len(), 4321);
    assert_eq!(batch.warnings, [warning("stock")]);
}

#[test]
fn a_dropped_index_is_an_error_and_not_the_warning() {
    let engine = seeded(6, 3, "stock");
    let first = engine
        .aggregate_cursor("ix", "*", &reading("stock", 6), Some(3), None)
        .unwrap();
    engine.drop_index("ix", false).unwrap();
    let error = engine.cursor_read("ix", first.id, None).unwrap_err();
    assert!(!error.to_string().contains("parameter name"), "{error}");
}

#[test]
fn of_readers_that_race_for_the_last_batch_one_gets_the_warning() {
    let engine = seeded(6, 3, "stock");
    for _ in 0..50 {
        let first = engine
            .aggregate_cursor("ix", "*", &reading("stock", 6), Some(3), None)
            .unwrap();
        let answers: Vec<_> = std::thread::scope(|scope| {
            let readers: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| engine.cursor_read("ix", first.id, None)))
                .collect();
            readers.into_iter().map(|r| r.join().unwrap()).collect()
        });
        let last: Vec<_> = answers.into_iter().flatten().collect();
        assert_eq!(last.len(), 1, "{last:?}");
        assert_eq!((last[0].id, last[0].rows.len()), (0, 0));
        assert_eq!(last[0].warnings, [warning("stock")]);
    }
}
