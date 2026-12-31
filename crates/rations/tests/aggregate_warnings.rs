//! A document that lacks the field an `apply` or `filter` reads ends the rows of an aggregation. The
//! answer says so with a warning beside the rows, over [`rations::engine::Rations`].

mod common;

use common::{engine, put};
use rations::engine::{
    AggregateOptions, AggregateResult, IndexDefinition, IndexField, Rations, Reduce,
};
use rations::expr::Val;
use rations::query::Order;

const DOCUMENTS: usize = 8;

/// The text for a document without the field `name`.
fn warning(name: &str) -> String {
    format!(
        "Could not find the value for a parameter name, consider using exists() if applicable for {name}"
    )
}

/// The index `ix` over `d:0 … d:7`. Document `i` has its number as `n` and every field `f0 … f7` but
/// `f<i>`, so a step that reads `f<i>` ends the rows at document `i`.
fn gaps() -> Rations {
    let engine = engine();
    let mut index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("n").sortable());
    for i in 0..DOCUMENTS {
        index = index.field(IndexField::numeric(&format!("f{i}")).sortable());
    }
    engine.create_index(&index).unwrap();
    for i in 0..DOCUMENTS {
        let number = i.to_string();
        let names: Vec<String> = (0..DOCUMENTS)
            .filter(|other| *other != i)
            .map(|other| format!("f{other}"))
            .collect();
        let mut fields = vec![("n", number.as_str())];
        fields.extend(names.iter().map(|name| (name.as_str(), "10")));
        put(&engine, &format!("d:{i}"), &fields);
    }
    engine
}

/// The rows in the order of `n`: document `i` is row `i`.
fn sorted() -> AggregateOptions {
    AggregateOptions::new().sort_by(&[("n", Order::Asc)], None)
}

/// The value of `n` in each row.
fn numbers(rows: &[Vec<(String, Val)>]) -> Vec<usize> {
    rows.iter()
        .map(|row| match row.iter().find(|(name, _)| name == "n") {
            Some((_, Val::Num(n))) => *n as usize,
            Some((_, Val::Text(t))) => String::from_utf8_lossy(t).parse().unwrap(),
            other => panic!("n is {other:?}"),
        })
        .collect()
}

fn run(engine: &Rations, options: &AggregateOptions) -> AggregateResult {
    engine.aggregate("ix", "*", options).unwrap()
}

/// The documents in the order in which the engine reads them when nothing sorts them.
fn unsorted(engine: &Rations) -> Vec<usize> {
    let order = numbers(&run(engine, &AggregateOptions::new().load(&["n"])).rows);
    assert_eq!(order.len(), DOCUMENTS);
    order
}

#[test]
fn a_missing_field_gives_the_rows_before_it_and_one_warning() {
    let engine = gaps();
    for options in [sorted().apply("@f5 * 2", "x"), sorted().filter("@f5 > 1")] {
        let found = run(&engine, &options);
        assert_eq!(numbers(&found.rows), [0, 1, 2, 3, 4]);
        assert_eq!(found.warnings, [warning("f5")]);
        assert_eq!(found.total, DOCUMENTS as u64, "the total stays as it was");
        let by_prefix = engine.aggregate_prefix("d:", "*", &options).unwrap();
        assert_eq!(numbers(&by_prefix.rows), [0, 1, 2, 3, 4]);
        assert_eq!(by_prefix.warnings, [warning("f5")]);
    }
    // Without a sort too, wherever the engine reads the document.
    let order = unsorted(&engine);
    let name = format!("f{}", order[3]);
    let options = AggregateOptions::new()
        .load(&["n"])
        .apply(&format!("@{name} * 2"), "x");
    let found = run(&engine, &options);
    assert_eq!(numbers(&found.rows), order[..3]);
    assert_eq!(found.warnings, [warning(&name)]);
}

#[test]
fn a_missing_field_that_leaves_no_row_is_a_warning_too() {
    let engine = gaps();
    let cases = [
        (
            "the first document lacks it",
            sorted().apply("@f0 * 2", "x"),
            "f0",
        ),
        ("a filter", sorted().filter("@f0 > 1"), "f0"),
        (
            "the filter keeps none before it",
            sorted().filter("@f4 > 100"),
            "f4",
        ),
        (
            "a later filter keeps none",
            sorted().apply("@f4 * 2", "x").filter("@x > 100"),
            "f4",
        ),
        (
            "a page after the last row",
            AggregateOptions::new()
                .load(&["n"])
                .filter("@f4 > 1")
                .limit(50, 5),
            "f4",
        ),
        (
            "a page of no rows",
            AggregateOptions::new()
                .load(&["n"])
                .filter("@f4 > 1")
                .limit(0, 0),
            "f4",
        ),
    ];
    for (what, options, name) in cases {
        let found = run(&engine, &options);
        assert!(found.rows.is_empty(), "{what}: {:?}", found.rows);
        assert_eq!(found.warnings, [warning(name)], "{what}");
    }
}

#[test]
fn two_missing_fields_give_one_warning_for_the_one_that_ended_the_rows() {
    let engine = gaps();
    let options = sorted().apply("@f5 * 2", "x").apply("@f2 * 2", "y");
    let found = run(&engine, &options);
    assert_eq!(numbers(&found.rows), [0, 1]);
    assert_eq!(found.warnings, [warning("f2")]);
}

#[test]
fn a_guarded_field_has_no_warning() {
    let engine = gaps();
    let found = run(&engine, &sorted().filter("exists(@f3) && @f3 > 1"));
    assert_eq!(numbers(&found.rows), [0, 1, 2, 4, 5, 6, 7]);
    assert!(found.warnings.is_empty(), "{:?}", found.warnings);
    let found = run(
        &engine,
        &sorted().filter("exists(@f3)").apply("@f3 * 2", "x"),
    );
    assert_eq!(found.rows.len(), DOCUMENTS - 1);
    assert!(found.warnings.is_empty(), "{:?}", found.warnings);
    // No document at all is no gap either.
    let none = engine
        .aggregate("ix", "@n:[100 200]", &sorted().apply("@f3 * 2", "x"))
        .unwrap();
    assert!(none.rows.is_empty() && none.warnings.is_empty(), "{none:?}");
}

#[test]
fn a_page_that_is_full_before_the_document_has_no_warning() {
    let engine = gaps();
    let order = unsorted(&engine);
    let reads = format!("@f{} * 2", order[4]);
    let steps = AggregateOptions::new().load(&["n"]).apply(&reads, "x");
    let full = run(&engine, &steps.clone().limit(0, 4));
    assert_eq!(numbers(&full.rows), order[..4]);
    assert!(full.warnings.is_empty(), "{:?}", full.warnings);
    // One row more, and the page meets the document.
    let short = run(&engine, &steps.clone().limit(0, 5));
    assert_eq!(numbers(&short.rows), order[..4]);
    assert_eq!(short.warnings, [warning(&format!("f{}", order[4]))]);
    // A group after the full page never sees the document.
    let count = steps
        .limit(0, 4)
        .group_by(&[], &[Reduce::count().alias("count")]);
    let grouped = run(&engine, &count);
    assert_eq!(grouped.rows.len(), 1);
    assert!(grouped.warnings.is_empty(), "{:?}", grouped.warnings);
}

/// Every batch of a cursor of `count` rows a batch: its rows, whether it is the last, its warnings.
fn batches(
    engine: &Rations,
    options: &AggregateOptions,
    count: usize,
) -> Vec<(Vec<usize>, bool, Vec<String>)> {
    let mut batch = engine
        .aggregate_cursor("ix", "*", options, Some(count), None)
        .unwrap();
    let mut all = Vec::new();
    loop {
        let id = batch.id;
        all.push((numbers(&batch.rows), id == 0, batch.warnings));
        if id == 0 {
            return all;
        }
        assert!(all.len() < 20, "the cursor does not end");
        batch = engine.cursor_read("ix", id, None).unwrap();
    }
}

#[test]
fn a_cursor_warns_with_its_last_batch_only() {
    let engine = gaps();
    let options = sorted().apply("@f5 * 2", "x");
    let why = vec![warning("f5")];
    assert_eq!(
        batches(&engine, &options, 2),
        [
            (vec![0, 1], false, vec![]),
            (vec![2, 3], false, vec![]),
            (vec![4], true, why.clone()),
        ]
    );
    // Five rows fill the batch: the next one is empty, and says why the rows ended.
    assert_eq!(
        batches(&engine, &options, 5),
        [
            (vec![0, 1, 2, 3, 4], false, vec![]),
            (vec![], true, why.clone()),
        ]
    );
    // The first batch is the last, with rows and without.
    assert_eq!(
        batches(&engine, &options, 6),
        [(vec![0, 1, 2, 3, 4], true, why)]
    );
    assert_eq!(
        batches(&engine, &sorted().filter("@f0 > 1"), 6),
        [(vec![], true, vec![warning("f0")])]
    );
    let guarded = sorted().filter("exists(@f5)");
    assert_eq!(
        batches(&engine, &guarded, 4),
        [
            (vec![0, 1, 2, 3], false, vec![]),
            (vec![4, 6, 7], true, vec![]),
        ]
    );
}

#[test]
fn a_cursor_is_gone_after_the_batch_with_the_warning() {
    let engine = gaps();
    let options = sorted().apply("@f5 * 2", "x");
    let first = engine
        .aggregate_prefix_cursor("d:", "*", &options, Some(5), None)
        .unwrap();
    assert!(first.id != 0 && first.warnings.is_empty(), "{first:?}");
    let last = engine.cursor_read("ix", first.id, Some(3)).unwrap();
    assert_eq!((last.id, last.rows.len()), (0, 0));
    assert_eq!(last.warnings, [warning("f5")]);
    let gone = engine.cursor_read("ix", first.id, None).unwrap_err();
    assert!(gone.to_string().starts_with("Cursor not found"), "{gone}");
}
