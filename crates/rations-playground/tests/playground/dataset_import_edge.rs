//! Edge cases of the import preview: odd texts are read as the module docs say, and a suggested
//! schema always is an index that takes every row of the text.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_playground::dataset::parse::{parse, Format, Parsed};
use rations_server::pb;
use serde_json::{json, Value};

const PREVIEW: &str = "/api/datasets/import/preview";

fn read(text: &str) -> Parsed {
    parse(Format::Auto, text).unwrap_or_else(|e| panic!("{text:?}: {e}"))
}

/// The rows as `column=text` lists.
fn rows(parsed: &Parsed) -> Vec<Vec<String>> {
    let row = |r: &rations_playground::dataset::parse::Row| {
        let cells = r.cells.iter();
        cells
            .map(|c| format!("{}={}", parsed.columns[c.column], c.text))
            .collect()
    };
    parsed.rows.iter().map(row).collect()
}

fn error_lines(parsed: &Parsed) -> Vec<usize> {
    parsed.errors.iter().map(|e| e.line).collect()
}

async fn preview(lab: &Lab, text: &str) -> Value {
    let body = json!({ "text": text, "file_name": "x.csv" });
    let (status, out) = lab.call("POST", PREVIEW, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{text:.200}: {out}");
    out
}

/// `[name, type]` of every suggested field.
fn types(preview: &Value) -> Vec<(&str, &str)> {
    let fields = preview["fields"].as_array().unwrap().iter();
    fields
        .map(|f| (f["name"].as_str().unwrap(), f["type"].as_str().unwrap()))
        .collect()
}

/// Creates an index with the suggested fields, writes every row of `text` and checks that the
/// index has the fields under their names and holds all the rows.
async fn suggestion_takes_every_row(lab: &Lab, name: &str, text: &str) {
    let out = preview(lab, text).await;
    let mut fields = out["fields"].clone();
    for field in fields.as_array_mut().unwrap() {
        field.as_object_mut().unwrap().remove("reason");
    }
    let prefix = format!("{name}:");
    let index = json!({"name": name, "prefixes": [prefix], "fields": fields});
    let (status, answer) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{text:.200}: {answer}");

    let parsed = read(text);
    let mut client = lab.client().await;
    let mut written = 0;
    for row in parsed.rows.iter().filter(|row| !row.cells.is_empty()) {
        let fields = row.cells.iter().map(|cell| pb::Field {
            name: parsed.columns[cell.column].clone(),
            value: cell.text.clone().into_bytes(),
        });
        let request = pb::HashSetRequest {
            key: format!("{prefix}{}", row.number),
            fields: fields.collect(),
        };
        let reply = client.hash_set(request).await;
        assert!(reply.is_ok(), "{text:.200}: line {}: {reply:?}", row.line);
        written += 1;
    }
    let uri = format!("/api/lab/indexes/{name}");
    let (_, index) = lab.call("GET", &uri, None).await;
    assert_eq!(types(&index), types(&out), "{text:.200}");
    assert_eq!(index["num_docs"], written, "{text:.200}");
}

#[test]
fn csv_odd_line_ends_quotes_and_blank_lines() {
    // Only LF and CRLF end a line; a lone CR is a part of its cell.
    let parsed = read("a,b\n1\r2,3\r\n\r\n\n4,\"x\ry\"\r\n");
    assert_eq!(rows(&parsed), [["a=1\r2", "b=3"], ["a=4", "b=x\ry"]]);
    assert_eq!(parsed.rows[1].line, 5);

    // A comma at the end is one more cell: a header without a name, or a row that is too long.
    let error = parse(Format::Csv, "a,b,\n1,2,\n").unwrap_err();
    assert!(error.reason.contains("column 3 has no name"), "{error}");
    let parsed = read("a,b\n1,2,\n1,2\n");
    assert_eq!((error_lines(&parsed), parsed.rows.len()), (vec![2], 1));

    // Quotes in the middle are text and do not swallow the next line.
    let parsed = read("a,b\n6\" nail,x\"y\"\n\"\"\"\",\"\"\"q\"\"\"\n");
    assert_eq!(
        rows(&parsed),
        [["a=6\" nail", "b=x\"y\""], ["a=\"", "b=\"q\""]]
    );
    // A blank line is skipped, a quoted empty cell alone on a line is a row without values.
    let parsed = read("a\n\n\"\"\n \n");
    assert_eq!(rows(&parsed), [vec![], vec!["a= ".to_owned()]]);

    // A byte order mark counts only at the start; the quotes behind it are quotes.
    let parsed = read("\u{feff}\"a,1\",\"b\"\"\"\r\n\u{feff}x,y");
    assert_eq!(parsed.columns, ["a,1", "b\""]);
    assert_eq!(rows(&parsed), [["a,1=\u{feff}x", "b\"=y"]]);
}

#[test]
fn json_escapes_and_repeated_names() {
    let parsed = read(concat!(
        "{\"a\": 1, \"\\u0061\": 2, \"A\": 3}\n",
        "{\"a\": \"x\", \"a\": null}\n",
        "{\"a\": \"\\ud83d\\ude00\\u0000\\n\"}\n",
        "{\"a\": 1, \"b\": \"\\ude00\"}\n",
        "{\"a\": [\"\\ud83d\"]}\n",
        "{\"\\ud83d\": 1}\n",
        "{\"a\": NaN}\n",
        "{\"a\": 01}\n",
        "{\"a\": +1}\n",
        "{\"a\": -Infinity}\n",
        "{\"a\": 9}",
    ));
    assert_eq!(
        rows(&parsed),
        [
            vec!["a=2", "A=3"],
            vec![],
            vec!["a=\u{1f600}\0\n"],
            vec!["a=9"]
        ]
    );
    assert_eq!(error_lines(&parsed), [4, 5, 6, 7, 8, 9, 10]);
    // A bad row leaves no column behind.
    assert_eq!(parsed.columns, ["a", "A"]);
}

#[tokio::test]
async fn deep_and_wide_texts_are_read() {
    let lab = Lab::start().await;
    let deep = format!("{}1{}", "[".repeat(100_000), "]".repeat(100_000));
    let out = preview(&lab, &format!("[{{\"a\": {deep}}}, {{\"a\": 1}}]")).await;
    assert_eq!(
        (&out["row_count"], &out["error_count"]),
        (&json!(2), &json!(0))
    );
    assert_eq!(out["rows"][0]["values"]["a"], deep);
    assert_eq!(out["fields"][0]["no_index"], true);

    let header: Vec<String> = (0..2_000).map(|n| format!("c{n}")).collect();
    let row = vec!["7"; 2_000].join(",");
    let text = format!("{}\n{row}\n{row},7\n{row}\n", header.join(","));
    assert_eq!(preview(&lab, &text).await["error_count"], 1);
    suggestion_takes_every_row(&lab, "wide", &text).await;
    lab.stop().await;
}

#[tokio::test]
async fn types_of_dates_numbers_and_booleans() {
    let lab = Lab::start().await;
    for (values, kind) in [
        (&["2024-01-31", "2023-12-01"][..], "text"),
        (&["2024-01-31", "2024-01-31"], "tag"),
        (&["-5", "-0", "+7", "-.5", "5."], "numeric"),
        (&["1e3", "1E-3", "+2.5e+10"], "numeric"),
        (&["1", "1e999"], "text"),
        (&["1", "-1e999"], "text"),
        (&["1", "inf"], "text"),
        (&["1", "Infinity"], "text"),
        (&["1", "NaN"], "text"),
        (&["1", "0x10"], "text"),
        (&["1", "1_000"], "text"),
        (&["1", "2 "], "text"),
        (&["1", "+"], "text"),
        (&["1", "."], "text"),
        (&["1", "e5"], "text"),
        (&["1", "\u{661}"], "text"),
        (&["192.168.0.1", "10.0.0.1"], "text"),
        (&["0", "0.0", "0e0"], "numeric"),
        (&["00", "1"], "tag"),
        (&["true", "false", "false", "true"], "tag"),
        (&["true", "false"], "text"),
        (&["", ""], "text"),
    ] {
        let text = format!("n,c\n1,{}\n", values.join("\n1,"));
        let out = preview(&lab, &text).await;
        assert_eq!(types(&out), [("n", "numeric"), ("c", kind)], "{values:?}");
    }
    lab.stop().await;
}

/// A numeric field refuses the whole hash if it cannot read the value, so what is suggested as
/// numeric must be what the server reads.
#[tokio::test]
async fn a_suggested_index_takes_every_row() {
    let lab = Lab::start().await;
    let digits = "9".repeat(300);
    let texts = [
        "c\n-5\n-0\n+7\n-.5\n5.\n1e3\n1E-3\n+2.5e+10\n".to_owned(),
        format!("c\n{digits}\n0.{digits}\n-{digits}.{digits}\n"),
        "c\n9007199254740993\n18446744073709551616\n1.7976931348623157e308\n".to_owned(),
        // No values at all, only a header, and rows without values between others.
        "a,b,c\n1,,\n2,,\n,,\n".to_owned(),
        "a,b,c\n".to_owned(),
        // Every kind of JSON value.
        "[{\"n\": 1, \"l\": [1, \"a,b\"], \"o\": {\"x\": 1}, \"b\": true, \"z\": null, \"e\": \"\"}]"
            .to_owned(),
        // Names with characters a query would have to escape, and names that differ in case.
        "a b,@c,\"d,e\",\"f\ng\",é 🦀,A B, x ,$.y,*\n1,x,2,x,3,x,4,x,5\n".to_owned(),
    ];
    for (n, text) in texts.iter().enumerate() {
        suggestion_takes_every_row(&lab, &format!("t{n}"), text).await;
    }
    lab.stop().await;
}

/// The engine refuses a number other than zero that a 64-bit float rounds to zero.
#[tokio::test]
async fn numbers_too_small_for_a_float_do_not_make_a_numeric_field() {
    let lab = Lab::start().await;
    suggestion_takes_every_row(&lab, "tiny", "c\n0.5\n1e-400\n-1e-9999\n").await;
    lab.stop().await;
}

/// A column may have the name of an option of a field, such as `weight`.
#[tokio::test]
async fn a_column_named_like_a_field_option_is_a_field() {
    let lab = Lab::start().await;
    let names = [
        "as",
        "text",
        "tag",
        "numeric",
        "schema",
        "prefix",
        "filter",
        "languageversions",
        "separator",
        "weight",
        "sortable",
        "unf",
        "noindex",
        "nostem",
        "casesensitive",
        "withsuffixtrie",
        "indexmissing",
        "indexempty",
        "analyzer",
        "phonetic",
    ];
    let mut refused = Vec::new();
    for (n, name) in names.into_iter().enumerate() {
        let text = format!("title,{name},price\nblue shirt,12,5\nred shoe,13,6\n");
        let out = preview(&lab, &text).await;
        let mut fields = out["fields"].clone();
        for field in fields.as_array_mut().unwrap() {
            field.as_object_mut().unwrap().remove("reason");
        }
        let index = json!({"name": format!("o{n}"), "prefixes": ["o:"], "fields": fields});
        let (status, answer) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
        if status == StatusCode::CREATED {
            let uri = format!("/api/lab/indexes/o{n}");
            let (_, index) = lab.call("GET", &uri, None).await;
            assert_eq!(types(&index), types(&out), "{name}");
        } else {
            refused.push(format!("{name}: {}", answer["error"]));
        }
    }
    assert!(refused.is_empty(), "{refused:#?}");
    lab.stop().await;
}
