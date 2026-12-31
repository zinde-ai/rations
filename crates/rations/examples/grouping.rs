//! Grouping with reducers, sorting groups and bulk loading.
//!
//! Run with `cargo run --example grouping`.

use rations::bulk::BatchOptions;
use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::group::{Aggregate, GroupKey, Reducer};
use rations::query::{Order, Query};
use rations::schema::Schema;

fn show(value: &Option<Vec<u8>>) -> String {
    match value {
        Some(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        None => "(missing)".to_string(),
    }
}

/// Runs the example. `pub` so `tests/examples.rs` can run it under `cargo test`.
pub fn main() -> rations::Result<()> {
    let db = Database::new(Config::default());
    let orders = db.create_collection(
        "orders",
        Schema::new()
            .text("country")
            .text("status")
            .numeric("amount"),
    )?;

    // Bulk loading: any iterator of (key, fields, optional ttl). Bad records are reported, not fatal.
    let countries = ["DE", "FR", "US"];
    let records = (0..300).map(|n| {
        let mut fields = vec![
            ("country", countries[n % 3].to_string()),
            (
                "status",
                if n % 4 == 0 { "open" } else { "paid" }.to_string(),
            ),
        ];
        if n % 10 != 0 {
            fields.push(("amount", (10 + n % 50 + (n % 3) * 20).to_string())); // every 10th order has no amount
        }
        (format!("order:{n}"), fields, None)
    });
    let report = orders.insert_batch(records, BatchOptions::default());
    println!(
        "loaded {}, rejected {}",
        report.loaded,
        report.rejected.len()
    );
    assert_eq!(report.loaded, 300);
    assert!(report.rejected.is_empty());

    let bad = orders.insert_batch(
        [("bad", [("amount", "lots")], None)],
        BatchOptions::default(),
    );
    println!("bad record rejected: {:?}", bad.rejected[0]);
    assert_eq!(bad.loaded, 0);

    // Group paid orders by country: count, total and average amount, biggest total first.
    let query = Query::new()
        .filter(Filter::eq("status", "paid"))
        .group_by(["country"])
        .reduce([
            Reducer::count(),
            Reducer::sum("amount"),
            Reducer::avg("amount"),
        ])
        .sort_groups_by(GroupKey::Reducer(1), Order::Desc);
    let result = orders.query(&query)?;
    println!("\n{} groups", result.total);
    let mut counted = 0;
    for group in &result.groups {
        println!("  {} -> {:?}", show(&group.values[0]), group.reduced);
        if let Aggregate::Count(n) = group.reduced[0] {
            counted += n;
        }
    }
    // `total` is the number of groups; the group counts add up to the number of matching records.
    let paid = orders.query(
        &Query::new()
            .filter(Filter::eq("status", "paid"))
            .count_only(),
    )?;
    assert_eq!(counted, paid.total);

    // Records without the group-by field form their own group (value `None`).
    let by_amount = orders.query(
        &Query::new()
            .group_by(["amount"])
            .reduce([Reducer::count()])
            .sort_groups_by(GroupKey::Field("amount".into()), Order::Asc)
            .limit(3),
    )?;
    println!("\nfirst groups by amount (of {}):", by_amount.total);
    for group in &by_amount.groups {
        println!("  {} -> {:?}", show(&group.values[0]), group.reduced);
    }

    // `group_by` on several fields, and reducers without a group-by (one group for all matches).
    let by_two = orders.query(
        &Query::new()
            .group_by(["country", "status"])
            .reduce([Reducer::count()]),
    )?;
    assert_eq!(by_two.total, 6);
    let overall =
        orders.query(&Query::new().reduce([Reducer::min("amount"), Reducer::max("amount")]))?;
    println!("\noverall min/max: {:?}", overall.groups[0].reduced);
    assert_eq!(
        overall.groups[0].reduced,
        [Aggregate::Number(11.0), Aggregate::Number(99.0)]
    );

    Ok(())
}
