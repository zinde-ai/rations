//! Exact shard-filter results, schema errors, and index consistency after writes.

use std::mem::discriminant;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

use rations::query::filter::Filter;
use rations::schema::{FieldNames, Schema};
use rations::shard::Shard;
use rations::{Error, Number, Result};

const RECORDS: u32 = 50;

fn color(id: u32) -> Option<&'static [u8]> {
    match id % 5 {
        0 => Some(b"red"),
        1 => Some(b"Red"),
        2 => Some(b"big red car"),
        3 => Some(b"red "),
        _ => None,
    }
}

fn price(id: u32) -> Option<i32> {
    (!id.is_multiple_of(4)).then(|| [-5, 0, 10, 20, 30][(id / 5 % 5) as usize])
}

fn live(id: u32) -> bool {
    id != 7 && id != 31
}

fn fixture() -> Result<(Schema, Shard)> {
    let schema = Schema::new().text("color").numeric("price").text("");
    let names = Arc::new(FieldNames::new());
    let mut shard = Shard::new(schema.resolve(&names)?, names);
    for id in 0..RECORDS {
        let mut fields: Vec<(&str, &[u8])> = vec![("note", b"not indexed")];
        if let Some(value) = color(id) {
            fields.push(("color", value));
        }
        if let Some(value) = price(id) {
            let bytes: &[u8] = match value {
                -5 => b"-5",
                0 => b"-0.0",
                10 => [b"10".as_slice(), b"10.0", b"1e1"][(id % 3) as usize],
                20 => b"20",
                30 => b"30",
                _ => unreachable!(),
            };
            fields.push(("price", bytes));
        }
        if id == 49 {
            fields.push(("", &[0xff]));
        }
        shard.insert(&id.to_string(), &fields)?;
    }
    assert!(shard.delete("7"));
    assert!(shard.delete("31"));
    Ok((schema, shard))
}

#[test]
fn fixture_filters_match_exact_record_ids() -> Result<()> {
    use Filter as F;
    type Case = (&'static str, Filter, fn(u32) -> bool);

    let (schema, shard) = fixture()?;
    let zero = Number::new(0.0)?;
    let ten = Number::new(10.0)?;
    let twenty = Number::new(20.0)?;
    let cases: &[Case] = &[
        ("all live", F::All, |_| true),
        ("exact red", F::eq("color", "red"), |i| i % 5 == 0),
        ("case sensitive", F::eq("color", "Red"), |i| i % 5 == 1),
        ("whole text", F::eq("color", "big red car"), |i| i % 5 == 2),
        ("trailing space", F::eq("color", "red "), |i| i % 5 == 3),
        ("no substrings", F::eq("color", "car"), |_| false),
        ("absent text", F::eq("color", "green"), |_| false),
        ("empty text", F::eq("color", ""), |_| false),
        ("10", F::eq("price", "10"), |i| price(i) == Some(10)),
        ("10.0", F::eq("price", "10.0"), |i| price(i) == Some(10)),
        ("1e1", F::eq("price", "1e1"), |i| price(i) == Some(10)),
        ("canonical zero", F::eq("price", "0"), |i| {
            price(i) == Some(0)
        }),
        ("absent numeric", F::eq("price", "15"), |_| false),
        ("empty field name and byte value", F::eq("", [0xff]), |i| {
            i == 49
        }),
        (
            "text union",
            F::one_of("color", ["red", "Red", "red", "absent"]),
            |i| i % 5 < 2,
        ),
        (
            "numeric union",
            F::one_of("price", ["1e1", "10.0", "20", "99"]),
            |i| matches!(price(i), Some(10 | 20)),
        ),
        (
            "empty in",
            F::one_of("price", std::iter::empty::<&str>()),
            |_| false,
        ),
        (
            "unbounded range",
            F::range("price", Unbounded, Unbounded),
            |i| price(i).is_some(),
        ),
        (
            "closed interval",
            F::range("price", Included(ten), Included(twenty)),
            |i| matches!(price(i), Some(10..=20)),
        ),
        (
            "open interval",
            F::range("price", Excluded(zero), Excluded(twenty)),
            |i| price(i) == Some(10),
        ),
        (
            "lower bounded",
            F::range("price", Excluded(ten), Unbounded),
            |i| price(i).is_some_and(|n| n > 10),
        ),
        (
            "upper bounded",
            F::range("price", Unbounded, Excluded(zero)),
            |i| price(i).is_some_and(|n| n < 0),
        ),
        (
            "equal included bounds",
            F::range("price", Included(ten), Included(ten)),
            |i| price(i) == Some(10),
        ),
        (
            "equal exclusive bounds",
            F::range("price", Excluded(ten), Excluded(ten)),
            |_| false,
        ),
        (
            "inverted range",
            F::range("price", Included(twenty), Included(ten)),
            |_| false,
        ),
        ("color exists", F::exists("color"), |i| i % 5 != 4),
        ("color missing", F::missing("color"), |i| i % 5 == 4),
        ("price exists", F::exists("price"), |i| price(i).is_some()),
        ("price missing", F::missing("price"), |i| price(i).is_none()),
        ("marker missing", F::missing(""), |i| i != 49),
        ("empty and", F::and([]), |_| true),
        ("empty or", F::or([]), |_| false),
        ("not all", F::All.negated(), |_| false),
        ("not empty", F::or([]).negated(), |_| true),
        (
            "not eq includes missing",
            F::eq("color", "Red").negated(),
            |i| i % 5 != 1,
        ),
        ("double not", F::exists("price").negated().negated(), |i| {
            price(i).is_some()
        }),
        (
            "intersection",
            F::and([F::All, F::eq("price", "10"), F::eq("color", "red")]),
            |i| price(i) == Some(10) && i % 5 == 0,
        ),
        (
            "disjoint intersection",
            F::and([F::exists("color"), F::missing("color")]),
            |_| false,
        ),
        (
            "union with overlap",
            F::or([
                F::eq("color", "red"),
                F::exists("color"),
                F::eq("price", "20"),
            ]),
            |i| i % 5 != 4 || price(i) == Some(20),
        ),
        (
            "nested",
            F::and([
                F::or([F::eq("color", "red"), F::missing("price")]),
                F::range("price", Included(zero), Unbounded).negated(),
            ]),
            |i| (i % 5 == 0 || price(i).is_none()) && price(i).is_none_or(|n| n < 0),
        ),
    ];

    for (label, filter, predicate) in cases {
        filter.validate(&schema)?;
        let expected: Vec<_> = (0..RECORDS)
            .filter(|&id| live(id) && predicate(id))
            .collect();
        assert_eq!(
            shard.evaluate(filter).iter().collect::<Vec<_>>(),
            expected,
            "{label}"
        );
    }
    Ok(())
}

#[test]
fn invalid_expressions_fail_as_a_whole() -> Result<()> {
    use Filter as F;

    let (schema, shard) = fixture()?;
    let cases = [
        (
            F::eq("note", "not indexed"),
            Error::UnknownField("note".into()),
        ),
        (
            F::exists("unknown").negated(),
            Error::UnknownField("unknown".into()),
        ),
        (F::missing("unknown"), Error::UnknownField("unknown".into())),
        (
            F::one_of("unknown", std::iter::empty::<&str>()),
            Error::UnknownField("unknown".into()),
        ),
        (
            F::range("unknown", Unbounded, Unbounded),
            Error::UnknownField("unknown".into()),
        ),
        (
            F::range("color", Unbounded, Unbounded),
            Error::WrongFieldType("color".into()),
        ),
        (
            F::or([F::All, F::eq("price", "NaN")]),
            Error::InvalidNumber("NaN".into()),
        ),
        (
            F::one_of("price", ["10", "10.0", "NaN"]).negated(),
            Error::InvalidNumber("NaN".into()),
        ),
        (
            F::and([F::or([]), F::exists("unknown")]).negated(),
            Error::UnknownField("unknown".into()),
        ),
    ];
    for (filter, expected) in cases {
        let error = filter.validate(&schema).expect_err("invalid filter");
        assert_eq!(discriminant(&error), discriminant(&expected), "{filter:?}");
        assert_eq!(error.to_string(), expected.to_string(), "{filter:?}");
        assert!(shard.evaluate(&filter).is_empty(), "{filter:?}");
    }
    Ok(())
}

#[test]
fn bitmap_results_reflect_replacement_and_record_id_reuse() -> Result<()> {
    let names = Arc::new(FieldNames::new());
    let mut shard = Shard::new(Schema::new().text("color").resolve(&names)?, names);
    assert!(shard.evaluate(&Filter::and([])).is_empty());
    shard.insert("old", &[("color", b"red")])?;
    assert!(shard.evaluate(&Filter::eq("color", "red")).contains(0));
    shard.insert("old", &[("color", b"blue")])?;
    assert!(shard.evaluate(&Filter::eq("color", "red")).is_empty());
    assert!(shard.delete("old"));
    assert!(shard
        .evaluate(&Filter::eq("color", "blue").negated())
        .is_empty());
    shard.insert("new", &[])?;
    assert!(shard.evaluate(&Filter::exists("color")).is_empty());
    assert!(shard.evaluate(&Filter::eq("color", "blue")).is_empty());
    assert_eq!(
        shard
            .evaluate(&Filter::missing("color"))
            .iter()
            .collect::<Vec<_>>(),
        vec![0]
    );
    Ok(())
}
