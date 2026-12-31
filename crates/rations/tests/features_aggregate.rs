//! Proofs for section 6 of `docs/FEATURES.md` (T204): aggregation over
//! [`rations::engine::Rations`].

mod common;

use std::time::Duration;

use common::{engine, put, shop};
use rations::engine::{
    AggregateOptions, AggregateResult, CursorBatch, IndexDefinition, IndexField, Reduce,
    SearchOptions,
};
use rations::expr::Val;
use rations::query::Order;

fn cell(result: &AggregateResult, row: usize, name: &str) -> Val {
    result.rows[row]
        .iter()
        .find(|(n, _)| n == name)
        .unwrap_or_else(|| panic!("no {name} in {:?}", result.rows[row]))
        .1
        .clone()
}

fn num(result: &AggregateResult, row: usize, name: &str) -> f64 {
    match cell(result, row, name) {
        Val::Num(n) => n,
        other => panic!("{name} is {other:?}"),
    }
}

fn text(result: &AggregateResult, row: usize, name: &str) -> String {
    match cell(result, row, name) {
        Val::Text(t) => String::from_utf8(t).unwrap(),
        Val::Num(n) => n.to_string(),
        other => panic!("{name} is {other:?}"),
    }
}

fn run(engine: &rations::engine::Rations, options: &AggregateOptions) -> AggregateResult {
    engine.aggregate("shop", "*", options).unwrap()
}

#[test]
fn group_by_groups_by_several_fields_and_repeats() {
    let engine = shop();
    let one = run(
        &engine,
        &AggregateOptions::new()
            .group_by(&["cat"], &[Reduce::count().alias("n")])
            .sort_by(&[("cat", Order::Asc)], None),
    );
    assert_eq!(one.rows.len(), 3);
    assert_eq!(text(&one, 0, "cat"), "hats");
    assert_eq!(num(&one, 0, "n"), 2.0);
    // A second GROUPBY groups the groups: how many categories have each count.
    let twice = run(
        &engine,
        &AggregateOptions::new()
            .group_by(&["cat"], &[Reduce::count().alias("n")])
            .group_by(&["n"], &[Reduce::count().alias("cats")]),
    );
    assert_eq!(
        (
            twice.rows.len(),
            num(&twice, 0, "n"),
            num(&twice, 0, "cats")
        ),
        (1, 2.0, 3.0)
    );
    let both = run(
        &engine,
        &AggregateOptions::new().group_by(&["cat", "stock"], &[Reduce::count()]),
    );
    assert_eq!(both.total, 6);
}

#[test]
fn every_reducer_answers() {
    let engine = shop();
    let price = "@price";
    let r = run(
        &engine,
        &AggregateOptions::new()
            .group_by(
                &["cat"],
                &[
                    Reduce::count().alias("count"),
                    Reduce::new("SUM", &[price]).alias("sum"),
                    Reduce::new("AVG", &[price]).alias("avg"),
                    Reduce::new("MIN", &[price]).alias("min"),
                    Reduce::new("MAX", &[price]).alias("max"),
                    Reduce::new("STDDEV", &[price]).alias("stddev"),
                    Reduce::new("TOLIST", &[price]).alias("list"),
                    Reduce::new("FIRST_VALUE", &[price]).alias("first"),
                    Reduce::new("RANDOM_SAMPLE", &[price, "1"]).alias("sample"),
                    Reduce::new("COUNT_DISTINCT", &[price]).alias("distinct"),
                    Reduce::new("COUNT_DISTINCTISH", &[price]).alias("ish"),
                    Reduce::new("QUANTILE", &[price, "0.5"]).alias("median"),
                ],
            )
            .sort_by(&[("cat", Order::Asc)], None),
    );
    // hats: prices 10 and 15.
    assert_eq!(text(&r, 0, "cat"), "hats");
    assert_eq!(num(&r, 0, "count"), 2.0);
    assert_eq!(num(&r, 0, "sum"), 25.0);
    assert_eq!(num(&r, 0, "avg"), 12.5);
    assert_eq!(num(&r, 0, "min"), 10.0);
    assert_eq!(num(&r, 0, "max"), 15.0);
    assert!((num(&r, 0, "stddev") - 3.5355339).abs() < 1e-6);
    match cell(&r, 0, "list") {
        Val::List(mut l) => {
            l.sort();
            assert_eq!(l, [b"10".to_vec(), b"15".to_vec()]);
        }
        other => panic!("{other:?}"),
    }
    assert!(["10", "15"].contains(&text(&r, 0, "first").as_str()));
    assert!(matches!(cell(&r, 0, "sample"), Val::List(l) if l.len() == 1));
    assert_eq!(num(&r, 0, "distinct"), 2.0);
    assert_eq!(num(&r, 0, "ish"), 2.0);
    assert!([10.0, 15.0].contains(&num(&r, 0, "median")));
}

#[test]
fn sort_by_limit_filter_and_apply_shape_the_rows() {
    let engine = shop();
    let r = run(
        &engine,
        &AggregateOptions::new()
            .load(&["price", "stock"])
            .apply("@price * @stock", "value")
            .filter("@value > 100")
            .sort_by(&[("value", Order::Desc)], None)
            .limit(0, 2),
    );
    assert_eq!(r.rows.len(), 2);
    assert_eq!(num(&r, 0, "value"), 405.0);
    assert_eq!(num(&r, 1, "value"), 150.0);
    let max = run(
        &engine,
        &AggregateOptions::new()
            .load(&["price"])
            .sort_by(&[("price", Order::Asc)], Some(3)),
    );
    assert_eq!(max.rows.len(), 3);
    assert_eq!(num(&max, 0, "price"), 10.0);
}

#[test]
fn load_reads_named_fields_with_aliases_or_all_of_them() {
    let engine = shop();
    let one = run(
        &engine,
        &AggregateOptions::new()
            .load_as("price", "cost")
            .sort_by(&[("cost", Order::Asc)], None)
            .limit(0, 1),
    );
    assert_eq!(num(&one, 0, "cost"), 10.0);
    let all = run(
        &engine,
        &AggregateOptions::new()
            .load_all()
            .sort_by(&[("price", Order::Asc)], None)
            .limit(0, 1),
    );
    assert_eq!(text(&all, 0, "title"), "red hat");
    assert_eq!(text(&all, 0, "cat"), "hats");
}

#[test]
fn params_dialect_timeout_and_verbatim_are_accepted() {
    let engine = shop();
    let options = AggregateOptions::new()
        .params(&[("lo", "10"), ("hi", "20")])
        .dialect(2)
        .timeout_ms(30_000)
        .verbatim()
        .group_by(&[], &[Reduce::count().alias("n")]);
    let r = engine
        .aggregate("shop", "@price:[$lo $hi]", &options)
        .unwrap();
    assert_eq!(num(&r, 0, "n"), 3.0);
}

#[test]
fn verbatim_turns_stemming_off() {
    let engine = shop();
    // Two titles have "shoes" and none has "shoe".
    let count = |options: AggregateOptions| {
        let options = options.group_by(&[], &[Reduce::count().alias("n")]);
        let r = engine.aggregate("shop", "shoe", &options).unwrap();
        r.rows.first().map_or(0.0, |_| num(&r, 0, "n"))
    };
    assert_eq!(count(AggregateOptions::new()), 2.0);
    assert_eq!(count(AggregateOptions::new().verbatim()), 0.0);
}

#[test]
fn in_fields_reads_the_languages_of_a_field_as_a_search_does() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(
            IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]),
        ))
        .unwrap();
    put(&engine, "1", &[("description.en", "running shoes")]);
    put(&engine, "2", &[("description.es", "shoes para correr")]);
    let load = |field: &str| {
        let options = AggregateOptions::new().in_fields(&[field]);
        engine.aggregate("i", "shoes", &options.load(&["__key"]))
    };
    let group = |field: &str| {
        let options = AggregateOptions::new().in_fields(&[field]);
        engine.aggregate(
            "i",
            "shoes",
            &options.group_by(&[], &[Reduce::count().alias("n")]),
        )
    };
    // The name of the field is all its versions.
    for (field, expected) in [
        ("description", &["1", "2"][..]),
        ("description.en", &["1"]),
        ("description.es", &["2"]),
    ] {
        let result = load(field).unwrap();
        let mut keys: Vec<String> = (0..result.rows.len())
            .map(|row| text(&result, row, "__key"))
            .collect();
        keys.sort();
        assert_eq!(keys, expected, "{field}");
        let result = group(field).unwrap();
        assert_eq!(num(&result, 0, "n"), expected.len() as f64, "{field}");
    }
    // A language the field does not declare is refused with the declared ones.
    for result in [load("description.fr"), group("description.fr")] {
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains("`fr`") && error.contains("en, es"),
            "{error}"
        );
    }
}

#[test]
fn in_fields_finds_what_a_search_with_the_same_in_fields_finds() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("title"))
                .field(IndexField::text("body"))
                .field(IndexField::tag("cat")),
        )
        .unwrap();
    let rows = [
        ("d:1", "red hat", "blue shoes"),
        ("d:2", "blue shoes", "red hat"),
        ("d:3", "red shoes", "red shoes"),
    ];
    for (key, title, body) in rows {
        put(
            &engine,
            key,
            &[("title", title), ("body", body), ("cat", "a")],
        );
    }
    for (query, fields, total) in [
        ("red", &["title"][..], 2),
        ("red", &["body"], 2),
        ("red", &["title", "body"], 3),
        ("red shoe", &["title"], 1),
        ("red", &["cat"], 0),
        ("red", &["nosuch"], 0),
        ("red", &[], 3),
        ("@body:red", &["title"], 0),
    ] {
        let search = SearchOptions::new().in_fields(fields).no_content();
        let mut found: Vec<String> = engine
            .search("i", query, &search)
            .unwrap()
            .documents
            .into_iter()
            .map(|d| d.key.to_string())
            .collect();
        found.sort();
        assert_eq!(found.len(), total, "{query} in {fields:?}");
        let options = AggregateOptions::new().in_fields(fields);
        // The documents, with and without scores.
        for options in [options.clone(), options.clone().add_scores()] {
            let loaded = options.load(&["__key"]);
            let result = engine.aggregate("i", query, &loaded).unwrap();
            let mut keys: Vec<String> = (0..result.rows.len())
                .map(|row| text(&result, row, "__key"))
                .collect();
            keys.sort();
            assert_eq!(keys, found, "{query} in {fields:?}");
        }
        // The groups, which the partitions count.
        let grouped = options.group_by(&["cat"], &[Reduce::count().alias("n")]);
        let result = engine.aggregate("i", query, &grouped).unwrap();
        let counted = result.rows.first().map_or(0.0, |_| num(&result, 0, "n"));
        assert_eq!(counted, total as f64, "{query} in {fields:?}");
    }

    // It comes before the steps.
    let late = AggregateOptions::new()
        .load(&["title"])
        .in_fields(&["title"]);
    assert!(engine.aggregate("i", "red", &late).is_err());
}

#[test]
fn add_scores_starts_each_row_with_the_score_of_its_document() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("t")))
        .unwrap();
    put(&engine, "d:1", &[("t", "blue hat")]);
    put(&engine, "d:2", &[("t", "red shoe")]);
    put(&engine, "d:3", &[("t", "red red red")]);
    let scored = AggregateOptions::new().add_scores().load(&["t"]);
    let rows = engine.aggregate("i", "red", &scored).unwrap();
    assert_eq!(rows.rows[0][0].0, "__score");
    assert_eq!(text(&rows, 0, "t"), "red red red");
    assert_eq!(text(&rows, 1, "t"), "red shoe");
    let search = SearchOptions::new().with_scores();
    let found = engine.search("i", "red", &search).unwrap();
    for (row, document) in found.documents.iter().enumerate() {
        assert_eq!(Some(num(&rows, row, "__score")), document.score);
    }
    assert!(num(&rows, 0, "__score") > num(&rows, 1, "__score"));

    // Without the option there is no score. An index without a text field scores every document 1.
    let plain = AggregateOptions::new().load(&["t"]);
    let rows = engine.aggregate("i", "red", &plain).unwrap();
    assert!(rows.rows[0].iter().all(|(name, _)| name != "__score"));
    let tags = IndexDefinition::new("tags").field(IndexField::tag("t"));
    engine.create_index(&tags).unwrap();
    let rows = engine.aggregate("tags", "*", &scored).unwrap();
    assert_eq!(rows.rows.len(), 3);
    assert!((0..3).all(|row| num(&rows, row, "__score") == 1.0));

    // It comes before the steps.
    let late = AggregateOptions::new().load(&["t"]).add_scores();
    assert!(engine.aggregate("i", "red", &late).is_err());
}

fn open(
    engine: &rations::engine::Rations,
    count: usize,
    idle: Option<Duration>,
) -> rations::Result<CursorBatch> {
    let options = AggregateOptions::new()
        .load(&["price"])
        .sort_by(&[("price", Order::Asc)], None);
    engine.aggregate_cursor("shop", "*", &options, Some(count), idle)
}

fn open_on(engine: &rations::engine::Rations, index: &str) -> rations::Result<CursorBatch> {
    engine.aggregate_cursor(index, "*", &AggregateOptions::new(), Some(1), None)
}

fn prices(batch: &CursorBatch) -> Vec<f64> {
    batch
        .rows
        .iter()
        .map(|row| match &row[0].1 {
            Val::Num(n) => *n,
            Val::Text(t) => String::from_utf8_lossy(t).parse().unwrap(),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn aggregate_cursor_hands_out_the_rows_in_batches_and_ends_with_the_short_one() {
    let engine = shop();
    let first = open(&engine, 4, None).unwrap();
    assert_ne!(first.id, 0);
    assert_eq!(prices(&first), [10.0, 15.0, 20.0, 30.0]);
    assert_eq!(
        first.total, 6,
        "the first batch shows the total, later ones 0"
    );
    let second = engine.cursor_read("shop", first.id, None).unwrap();
    assert_eq!((second.id, second.total), (0, 0));
    assert_eq!(prices(&second), [45.0, 50.0]);
    let gone = engine
        .cursor_read("shop", first.id, None)
        .unwrap_err()
        .to_string();
    assert!(gone.starts_with("Cursor not found"), "{gone}");
}

#[test]
fn cursor_calls_take_an_alias_and_name_an_unknown_index_or_cursor() {
    let engine = shop();
    let first = open(&engine, 4, Some(Duration::from_millis(1000))).unwrap();
    assert_eq!(prices(&first), [10.0, 15.0, 20.0, 30.0]);
    // A read with a count, through an alias of the index.
    engine.add_alias("products", "shop").unwrap();
    let second = engine.cursor_read("products", first.id, Some(1)).unwrap();
    assert_eq!((prices(&second), second.id != 0), (vec![45.0], true));
    assert_eq!(engine.cursor_sweep(), 0);
    engine.cursor_delete("shop", first.id).unwrap();
    // Errors: the index, then the cursor.
    let error = open_on(&engine, "nope").unwrap_err().to_string();
    assert!(error.contains("nope: no such index"), "{error}");
    let error = engine.cursor_read("shop", 1, None).unwrap_err().to_string();
    assert!(error.contains("Cursor not found, id: 1"), "{error}");
    let error = engine.cursor_delete("shop", 1).unwrap_err().to_string();
    assert!(error.contains("Cursor does not exist"), "{error}");
}

#[test]
fn a_read_may_change_the_batch_size_and_delete_forgets_the_cursor() {
    let engine = shop();
    let first = open(&engine, 1, None).unwrap();
    let next = engine.cursor_read("shop", first.id, Some(3)).unwrap();
    assert_eq!(prices(&next), [15.0, 20.0, 30.0]);
    assert_eq!(
        engine
            .cursor_read("shop", first.id, None)
            .unwrap()
            .rows
            .len(),
        2
    );
    let again = open(&engine, 1, None).unwrap();
    engine.cursor_delete("shop", again.id).unwrap();
    assert!(engine
        .cursor_delete("shop", again.id)
        .unwrap_err()
        .to_string()
        .contains("Cursor does not exist"));
    assert!(engine.cursor_read("shop", again.id, None).is_err());
}

#[test]
fn a_cursor_is_used_only_through_the_index_that_opened_it_or_its_alias() {
    let engine = shop();
    engine
        .create_index(
            &IndexDefinition::new("other")
                .prefix("other:")
                .field(IndexField::numeric("price")),
        )
        .unwrap();
    engine.add_alias("shop_alias", "shop").unwrap();
    let first = open(&engine, 2, None).unwrap();
    // Another index: refused with the cursor's own index named, nothing used up or freed.
    for error in [
        engine.cursor_read("other", first.id, None).unwrap_err(),
        engine.cursor_delete("other", first.id).unwrap_err(),
    ] {
        assert!(
            error.to_string().contains("opened on index 'shop'"),
            "{error}"
        );
    }
    // An alias reaches the cursor of its index: one cursor, one position.
    let by_alias = engine.cursor_read("shop_alias", first.id, Some(2)).unwrap();
    let by_name = engine.cursor_read("shop", first.id, Some(2)).unwrap();
    assert_eq!(prices(&by_alias), [20.0, 30.0]);
    assert_eq!(prices(&by_name), [45.0, 50.0]);
    let again = open(&engine, 1, None).unwrap();
    engine.cursor_delete("shop_alias", again.id).unwrap();
    assert!(engine.cursor_read("shop", again.id, None).is_err());
}

#[test]
fn an_idle_cursor_is_freed_and_cursor_sweep_says_how_many() {
    let engine = shop();
    let idle = Some(Duration::from_millis(60));
    let quick = open(&engine, 1, idle).unwrap();
    let slow = open(&engine, 1, None).unwrap();
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(engine.cursor_sweep(), 1);
    assert!(engine.cursor_read("shop", quick.id, None).is_err());
    assert_eq!(
        engine
            .cursor_read("shop", slow.id, None)
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn an_index_has_at_most_128_cursors_open() {
    let engine = shop();
    let ids: Vec<i64> = (0..128)
        .map(|_| open(&engine, 1, None).unwrap().id)
        .collect();
    let error = open(&engine, 1, None).unwrap_err().to_string();
    assert_eq!(error, "too many open cursors on one index: at most 128");
    engine.cursor_delete("shop", ids[0]).unwrap();
    assert_ne!(open(&engine, 1, None).unwrap().id, 0);
}

#[test]
fn dropping_the_index_ends_its_cursors() {
    let engine = shop();
    let first = open(&engine, 1, None).unwrap();
    engine.drop_index("shop", false).unwrap();
    let error = engine
        .cursor_read("shop", first.id, None)
        .unwrap_err()
        .to_string();
    assert_eq!(error, "The index was dropped while the cursor was idle");
    assert!(engine
        .cursor_read("shop", first.id, None)
        .unwrap_err()
        .to_string()
        .starts_with("Cursor not found"));
}

#[test]
fn expressions_use_operators_comparisons_math_strings_dates_and_conversions() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("e")
                .field(IndexField::text("s"))
                .field(IndexField::numeric("n"))
                .field(IndexField::numeric("t")),
        )
        .unwrap();
    put(
        &engine,
        "d:1",
        &[("s", "Hello"), ("n", "-7.5"), ("t", "86400")],
    );
    let apply = |expression: &str| {
        let options = AggregateOptions::new()
            .load(&["s", "n", "t"])
            .apply(expression, "x");
        let r = engine
            .aggregate("e", "*", &options)
            .unwrap_or_else(|e| panic!("{expression}: {e}"));
        match r.rows[0].iter().find(|(n, _)| n == "x").unwrap().1.clone() {
            Val::Num(n) => format!("{n}"),
            Val::Text(t) => String::from_utf8(t).unwrap(),
            other => format!("{other:?}"),
        }
    };
    assert_eq!(apply("1 + 2 * 3"), "7");
    assert_eq!(apply("(1 + 2) * 3 % 4"), "1");
    assert_eq!(apply("@n < 0 && @t > 0"), "1");
    assert_eq!(apply("@n >= 0 || @t == 1"), "0");
    assert_eq!(apply("!(@n > 0)"), "1");
    assert_eq!(apply("abs(@n)"), "7.5");
    assert_eq!(apply("ceil(@n)"), "-7");
    assert_eq!(apply("floor(@n)"), "-8");
    assert_eq!(apply("sqrt(16)"), "4");
    assert_eq!(apply("upper(@s)"), "HELLO");
    assert_eq!(apply("lower(@s)"), "hello");
    assert_eq!(apply("substr(@s, 1, 3)"), "ell");
    assert_eq!(apply("strlen(@s)"), "5");
    assert_eq!(apply("contains(@s, \"ell\")"), "1");
    assert_eq!(apply("format(\"%s!\", @s)"), "Hello!");
    assert_eq!(apply("timefmt(@t)"), "1970-01-02T00:00:00Z");
    assert_eq!(apply("day(@t)"), "86400");
    assert_eq!(apply("parsetime(\"1970-01-02\", \"%Y-%m-%d\")"), "86400");
    assert_eq!(apply("to_number(\"12\") + 1"), "13");
    assert_eq!(apply("to_str(@t)"), "86400");
    assert_eq!(apply("exists(@s)"), "1");
    assert_eq!(apply("startswith(@s, \"He\")"), "1");
}

#[test]
fn documents_are_read_when_steps_come_before_the_first_group_by() {
    let engine = shop();
    // The first step is not a GROUPBY, so the documents themselves are read, up to a cap.
    let r = run(
        &engine,
        &AggregateOptions::new()
            .load(&["price"])
            .apply("@price + 1", "next")
            .sort_by(&[("next", Order::Desc)], None)
            .limit(0, 1),
    );
    assert_eq!(num(&r, 0, "next"), 51.0);
    assert_eq!(rations::aggregate::documents::MAX_DOCUMENTS, 1_000_000);
}

// ---- By key prefix ----

/// [`shop`] with the index `cats` over the same hashes, which is picked where it can answer.
fn two_indexes() -> rations::engine::Rations {
    let engine = shop();
    let cats = IndexDefinition::new("cats").prefix("item:").priority(1);
    engine
        .create_index(&cats.field(IndexField::tag("cat")))
        .unwrap();
    engine
}

#[test]
fn an_aggregation_by_prefix_answers_like_its_index() {
    let engine = two_indexes();
    let count = Reduce::count().alias("n");
    let total = Reduce::new("SUM", &["@price"]).alias("total");
    let by_cat = |reducers: &[Reduce]| {
        AggregateOptions::new()
            .group_by(&["cat"], reducers)
            .sort_by(&[("cat", Order::Asc)], None)
    };
    let every_step = AggregateOptions::new()
        .params(&[("low", "15")])
        .dialect(2)
        .verbatim()
        .in_fields(&["title"])
        .add_scores()
        .timeout_ms(1000)
        .load(&["title"])
        .load_as("stock", "left")
        .apply("@price * @left", "worth")
        .filter("@worth > 0")
        .sort_by(&[("worth", Order::Desc), ("title", Order::Asc)], Some(4))
        .limit(0, 3);
    for (index, query, options) in [
        ("cats", "*", by_cat(std::slice::from_ref(&count))),
        ("shop", "*", by_cat(&[count, total])),
        ("shop", "@price:[$low +inf]", every_step),
        ("cats", "@cat:{hats}", AggregateOptions::new().load_all()),
    ] {
        let found = engine.aggregate_prefix("item:", query, &options).unwrap();
        assert_eq!(found.index, index);
        let named = engine.aggregate(index, query, &options).unwrap();
        assert_eq!(named.index, index);
        assert!(!found.rows.is_empty());
        assert_eq!((found.total, found.rows), (named.total, named.rows));
    }
    engine.add_alias("store", "shop").unwrap();
    let options = AggregateOptions::new();
    assert_eq!(
        engine.aggregate("store", "*", &options).unwrap().index,
        "shop"
    );
}

#[test]
fn a_cursor_by_prefix_is_read_through_its_index() {
    let engine = two_indexes();
    let options = AggregateOptions::new()
        .load(&["price"])
        .sort_by(&[("price", Order::Asc)], Some(10));
    let mut batch = engine
        .aggregate_prefix_cursor("item:", "*", &options, Some(4), None)
        .unwrap();
    assert_eq!(batch.index, "shop");
    let mut rows = Vec::new();
    loop {
        rows.append(&mut batch.rows);
        if batch.id == 0 {
            break;
        }
        batch = engine.cursor_read(&batch.index, batch.id, None).unwrap();
        assert_eq!(batch.index, "shop");
    }
    assert_eq!(rows, engine.aggregate("shop", "*", &options).unwrap().rows);
    assert_eq!(rows.len(), 6);
}

#[test]
fn the_query_of_an_aggregation_uses_synonyms() {
    let engine = shop();
    engine
        .set_synonym_group("shop", "s", &["shoes", "jeans"])
        .unwrap();
    let count = |query: &str| {
        let options = AggregateOptions::new().group_by(&[], &[Reduce::count().alias("n")]);
        num(&engine.aggregate("shop", query, &options).unwrap(), 0, "n")
    };
    assert_eq!(count("shoes"), 4.0);
    assert_eq!(count("jeans"), 4.0);
    assert_eq!(count("hat"), 2.0);
    let rows = engine
        .aggregate("shop", "shoes", &AggregateOptions::new().load(&["title"]))
        .unwrap();
    assert_eq!(rows.rows.len(), 4);
}

#[test]
fn should_words_change_only_the_scores_of_an_aggregation() {
    let engine = shop();
    for dialect in [1, 2] {
        let rows = |query: &str, options: AggregateOptions| {
            let options = options.dialect(dialect);
            engine.aggregate("shop", query, &options).unwrap()
        };
        let by_cat = || {
            AggregateOptions::new()
                .group_by(
                    &["cat"],
                    &[Reduce::count().alias("n"), Reduce::new("SUM", &["price"])],
                )
                .sort_by(&[("cat", Order::Asc)], None)
        };
        let (with, without) = (rows("running ~red", by_cat()), rows("running", by_cat()));
        assert_eq!((with.total, &with.rows), (without.total, &without.rows));
        assert_eq!(rows("~red", by_cat()).rows, rows("*", by_cat()).rows);

        let scored = AggregateOptions::new().add_scores().load(&["title"]);
        for query in ["running ~red", "~red", "~\"red hat\" red"] {
            let found = rows(query, scored.clone());
            let search = SearchOptions::new().dialect(dialect).with_scores();
            let mut expected: Vec<(String, f64)> = engine
                .search("shop", query, &search)
                .unwrap()
                .documents
                .iter()
                .map(|d| {
                    let title = d.fields.iter().find(|(name, _)| name == b"title").unwrap();
                    let title = String::from_utf8(title.1.clone()).unwrap();
                    (title, d.score.unwrap())
                })
                .collect();
            let mut found: Vec<(String, f64)> = (0..found.rows.len())
                .map(|row| (text(&found, row, "title"), num(&found, row, "__score")))
                .collect();
            expected.sort_by(|a, b| a.0.cmp(&b.0));
            found.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(found, expected, "{query}");
        }
    }
}

/// The text for a document without `stock`.
const NO_STOCK: &str = "Could not find the value for a parameter name, consider using exists() \
                        if applicable for stock";

/// The index `gaps`: six documents by price, the fourth without a stock.
fn gaps() -> rations::engine::Rations {
    let engine = engine();
    let mut index = rations::engine::IndexDefinition::new("gaps").prefix("g:");
    for name in ["price", "stock"] {
        index = index.field(rations::engine::IndexField::numeric(name).sortable());
    }
    engine.create_index(&index).unwrap();
    for i in 0..6 {
        let price = i.to_string();
        let mut fields = vec![("price", price.as_str())];
        if i != 3 {
            fields.push(("stock", "10"));
        }
        put(&engine, &format!("g:{i}"), &fields);
    }
    engine
}

fn by_price() -> AggregateOptions {
    AggregateOptions::new().sort_by(&[("price", Order::Asc)], None)
}

#[test]
fn a_missing_field_that_ends_the_rows_is_a_warning() {
    let engine = gaps();
    for options in [
        by_price().apply("@stock * 2", "double"),
        by_price().filter("@stock > 1"),
    ] {
        let found = engine.aggregate("gaps", "*", &options).unwrap();
        assert_eq!(found.rows.len(), 3);
        assert_eq!(found.warnings, [NO_STOCK]);
        let none = engine.aggregate("gaps", "@price:[3 3]", &options).unwrap();
        assert!(none.rows.is_empty());
        assert_eq!(none.warnings, [NO_STOCK]);
    }
}

#[test]
fn a_guarded_field_or_a_full_page_has_no_warning() {
    let engine = gaps();
    let guarded = by_price().filter("exists(@stock) && @stock > 1");
    let found = engine.aggregate("gaps", "*", &guarded).unwrap();
    assert_eq!(found.rows.len(), 5);
    assert!(found.warnings.is_empty());
    // Make the last unsorted row read a missing field, whatever order the index uses.
    let load = AggregateOptions::new().load(&["price", "missing"]);
    let all = engine.aggregate("gaps", "*", &load).unwrap();
    assert_eq!(all.rows.len(), 6);
    let before = all.rows.len() - 1;
    let last_price = num(&all, before, "price");
    let filter = load.filter(&format!("@price != {last_price} || @missing > 1"));
    let unpaged = engine.aggregate("gaps", "*", &filter).unwrap();
    assert_eq!(unpaged.rows.len(), before);
    assert_eq!(unpaged.warnings.len(), 1);
    let page = filter.limit(0, before);
    let full = engine.aggregate("gaps", "*", &page).unwrap();
    assert_eq!(full.rows.len(), before);
    assert!(full.warnings.is_empty());
}

#[test]
fn a_cursor_warns_with_its_last_batch() {
    let engine = gaps();
    let options = by_price().apply("@stock * 2", "double");
    // Three rows fill the batch: the next one is empty. Four do not: the first is the last.
    let first = engine
        .aggregate_cursor("gaps", "*", &options, Some(3), None)
        .unwrap();
    assert!(first.id != 0 && first.warnings.is_empty());
    let last = engine.cursor_read("gaps", first.id, None).unwrap();
    assert_eq!((last.id, last.rows.len()), (0, 0));
    assert_eq!(last.warnings, [NO_STOCK]);
    let only = engine
        .aggregate_cursor("gaps", "*", &options, Some(4), None)
        .unwrap();
    assert_eq!((only.id, only.rows.len()), (0, 3));
    assert_eq!(only.warnings, [NO_STOCK]);
}

#[test]
fn a_sort_or_group_after_a_missing_field_is_refused() {
    let engine = gaps();
    let reads = || {
        AggregateOptions::new()
            .load(&["stock"])
            .apply("@stock * 2", "double")
    };
    for options in [
        reads().sort_by(&[("double", Order::Asc)], None),
        reads().group_by(&["double"], &[]),
    ] {
        let refused = engine.aggregate("gaps", "*", &options).unwrap_err();
        assert!(refused.to_string().ends_with("for stock"), "{refused}");
        let refused = engine
            .aggregate_cursor("gaps", "*", &options, Some(2), None)
            .unwrap_err();
        assert!(refused.to_string().ends_with("for stock"), "{refused}");
    }
}
