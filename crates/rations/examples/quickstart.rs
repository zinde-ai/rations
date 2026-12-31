//! Quickstart: create a collection, insert records, filter, sort and page.
//!
//! Run with `cargo run --example quickstart`.

use std::ops::Bound::{Excluded, Included, Unbounded};

use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::{Order, Query};
use rations::schema::Schema;
use rations::Number;

/// Runs the example. `pub` so `tests/examples.rs` can run it under `cargo test`.
pub fn main() -> rations::Result<()> {
    let db = Database::new(Config::default());

    // Only indexed fields can be filtered, sorted or grouped. `note` is stored but not indexed.
    let schema = Schema::new()
        .text("color")
        .text("brand")
        .numeric("price")
        .numeric("stock");
    let items = db.create_collection("items", schema)?;

    items.insert(
        "lamp",
        &[
            ("color", b"red"),
            ("brand", b"Lux"),
            ("price", b"12.50"),
            ("stock", b"7"),
            ("note", b"floor lamp"),
        ],
    )?;
    items.insert(
        "desk",
        &[
            ("color", b"oak"),
            ("brand", b"Nord"),
            ("price", b"140"),
            ("stock", b"2"),
        ],
    )?;
    items.insert(
        "chair",
        &[
            ("color", b"red"),
            ("brand", b"Nord"),
            ("price", b"45"),
            ("stock", b"11"),
        ],
    )?;
    items.insert(
        "shelf",
        &[
            ("color", b"oak"),
            ("brand", b"Lux"),
            ("price", b"9"),
            ("stock", b"0"),
        ],
    )?;
    items.insert("rug", &[("color", b"green"), ("price", b"60")])?; // no brand, no stock

    // Reading a record: numbers come back in canonical form ("12.50" -> "12.5").
    let lamp = items.get("lamp").expect("just inserted");
    for (name, value) in &lamp {
        println!("lamp.{name} = {}", String::from_utf8_lossy(value));
    }

    // Filter: red-or-oak items that cost less than 100, cheapest first.
    let query = Query::new()
        .filter(Filter::and([
            Filter::one_of("color", ["red", "oak"]),
            Filter::range("price", Unbounded, Excluded(Number::new(100.0)?)),
        ]))
        .sort_by("price", Order::Asc)
        .fields(["price", "color"]);
    let result = items.query(&query)?;
    println!("\n{} matches", result.total);
    for row in &result.rows {
        let fields: Vec<String> = row
            .fields
            .iter()
            .map(|(n, v)| format!("{n}={}", String::from_utf8_lossy(v)))
            .collect();
        println!("  {}: {}", row.key, fields.join(", "));
    }
    assert_eq!(result.total, 3);
    let keys: Vec<&str> = result.rows.iter().map(|r| &*r.key).collect();
    assert_eq!(keys, ["shelf", "lamp", "chair"]);

    // Matching is exact: "Lux" is not "lux", and "Lu" is not "Lux".
    let none = items.query(&Query::new().filter(Filter::eq("brand", "lux")).count_only())?;
    assert_eq!(none.total, 0);

    // MISSING, NOT and paging: items without a brand (two ways), and the second page of all items.
    let no_brand = items.query(&Query::new().filter(Filter::missing("brand")).keys_only())?;
    assert_eq!(no_brand.rows.len(), 1);
    let has_brand = items.query(
        &Query::new()
            .filter(Filter::missing("brand").negated())
            .count_only(),
    )?;
    assert_eq!(has_brand.total, 4);
    let page = items.query(
        &Query::new()
            .filter(Filter::All)
            .sort_by("price", Order::Desc)
            .offset(2)
            .limit(2)
            .keys_only(),
    )?;
    println!(
        "\npage 2 by price (desc): {:?}",
        page.rows.iter().map(|r| &*r.key).collect::<Vec<_>>()
    );
    assert_eq!(page.total, 5);
    let keys: Vec<&str> = page.rows.iter().map(|r| &*r.key).collect();
    assert_eq!(keys, ["chair", "lamp"]); // prices 140, 60 | 45, 12.5 | 9

    // Numeric ranges with both bounds, sorted by a numeric field (9 before 12.5 before 45).
    let mid = items.query(
        &Query::new()
            .filter(Filter::range(
                "price",
                Included(Number::new(9.0)?),
                Included(Number::new(45.0)?),
            ))
            .sort_by("price", Order::Asc)
            .keys_only(),
    )?;
    assert_eq!(mid.rows.len(), 3);

    // A write keeps the index exact right away: no stale entries.
    items.delete("chair");
    let red = items.query(&Query::new().filter(Filter::eq("color", "red")).count_only())?;
    assert_eq!(red.total, 1);
    println!("red items after deleting the chair: {}", red.total);

    Ok(())
}
