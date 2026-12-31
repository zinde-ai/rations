//! A `sort_by` or `group_by` after the `apply` or `filter` that met a document without its field needs
//! every row, so the aggregation is refused with an error that names the field.

mod common;

use common::{engine, put};
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, Reduce};
use rations::query::Order;

/// Six documents by price, 0 to 5; the fourth has no stock.
fn gap() -> Rations {
    let engine = engine();
    let index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("price").sortable())
        .field(IndexField::numeric("stock").sortable());
    engine.create_index(&index).unwrap();
    for i in 0..6 {
        let price = i.to_string();
        let mut fields = vec![("price", price.as_str())];
        if i != 3 {
            fields.push(("stock", "10"));
        }
        put(&engine, &format!("d:{i}"), &fields);
    }
    engine
}

#[test]
fn a_sort_or_group_after_a_missing_field_is_refused() {
    let engine = gap();
    let apply = || AggregateOptions::new().apply("@stock * 2", "double");
    let filter = || AggregateOptions::new().filter("@stock > 1");
    let count = [Reduce::count().alias("n")];
    let price = [("price", Order::Asc)];
    let sorted = AggregateOptions::new().sort_by(&price, None);
    let cases = [
        ("apply, sort", apply().sort_by(&price, None)),
        ("filter, sort", filter().sort_by(&price, None)),
        ("apply, group", apply().group_by(&["price"], &count)),
        ("filter, group", filter().group_by(&[], &count)),
        (
            "sort, apply, group",
            sorted.apply("@stock * 2", "x").group_by(&[], &count),
        ),
        (
            "a step between",
            filter().apply("@price * 2", "x").group_by(&[], &count),
        ),
        (
            "a page that is not full",
            filter().limit(0, 50).group_by(&[], &count),
        ),
        (
            "no row left",
            AggregateOptions::new()
                .filter("@stock > 100")
                .sort_by(&price, None),
        ),
    ];
    for (what, options) in cases {
        let whole = engine
            .aggregate("ix", "*", &options)
            .map(|found| found.rows);
        let cursor = engine
            .aggregate_cursor("ix", "*", &options, Some(2), None)
            .map(|batch| batch.rows);
        for (how, answer) in [("whole", whole), ("cursor", cursor)] {
            let error = answer.expect_err(&format!("{what}, {how}")).to_string();
            assert!(
                error.contains("Could not find the value for a parameter name")
                    && error.ends_with("for stock"),
                "{what}, {how}: {error}"
            );
        }
    }
    // With a guard the same steps go through.
    let guarded = AggregateOptions::new()
        .filter("exists(@stock) && @stock > 1")
        .sort_by(&price, None);
    assert_eq!(engine.aggregate("ix", "*", &guarded).unwrap().rows.len(), 5);
}
