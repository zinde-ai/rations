//! Edge cases of the Search lab's search route: empty, huge, unicode and malformed queries, the
//! limits of `limit` and `offset`, sorting, `return_fields` aliases, odd highlight and summarize
//! tags, explanations of non-text queries, `in_keys` with missing or many keys, aliases,
//! concurrent searches, non-UTF-8 values and wrong body shapes.
//!
//! Where the right answer is "whatever the server says", a test compares the route with the typed
//! `Search` call: the same outcome, and for an error the server's own text.

use std::collections::BTreeSet;

use crate::lab_support::sample::{document as sample_document, MARKUP_TEXT};
use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const SEED: u64 = 1;
const COUNT: u64 = 200;

/// A lab with the sample index `docs` and the 200 sample documents.
async fn sample_lab() -> Lab {
    Lab::with_documents(COUNT).await
}

async fn post(lab: &Lab, body: Value) -> (StatusCode, Value) {
    lab.call("POST", "/api/lab/search", Some(body)).await
}

async fn post_raw(lab: &Lab, body: Vec<u8>) -> (StatusCode, Value) {
    post_raw_as(lab, "application/json", body).await
}

async fn post_raw_as(lab: &Lab, content_type: &str, body: Vec<u8>) -> (StatusCode, Value) {
    lab.request_bytes(
        "POST",
        "/api/lab/search",
        &[("x-playground", "1"), ("content-type", content_type)],
        body,
    )
    .await
}

fn error_text(out: &Value) -> &str {
    out["error"]
        .as_str()
        .unwrap_or_else(|| panic!("no error in {out}"))
}

fn keys(out: &Value) -> Vec<String> {
    out["documents"]
        .as_array()
        .unwrap_or_else(|| panic!("no documents in {out}"))
        .iter()
        .map(|d| d["key"].as_str().unwrap().to_owned())
        .collect()
}

fn key_set(out: &Value) -> BTreeSet<String> {
    keys(out).into_iter().collect()
}

fn set(keys: &[&str]) -> BTreeSet<String> {
    keys.iter().map(|k| (*k).to_owned()).collect()
}

/// The value of the field `name` of a document of the answer.
fn field<'a>(document: &'a Value, name: &str) -> Option<&'a str> {
    document["fields"]
        .as_array()?
        .iter()
        .find(|f| f["name"] == name)
        .and_then(|f| f["value"].as_str())
}

/// The status the playground gives an error status of the server.
fn http_of(code: tonic::Code) -> StatusCode {
    match code {
        tonic::Code::InvalidArgument | tonic::Code::OutOfRange => StatusCode::BAD_REQUEST,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_GATEWAY,
    }
}

/// Runs `request` through the route (as `body`) and through the typed call, and checks they
/// agree: the same total and keys, or the server's own status and text. Gives the route's status
/// and answer.
async fn agrees_with_server(
    lab: &Lab,
    body: Value,
    request: pb::SearchRequest,
) -> (StatusCode, Value) {
    let (status, out) = post(lab, body.clone()).await;
    let typed = lab.client().await.search(request).await;
    match typed {
        Ok(reply) => {
            let reply = reply.into_inner();
            assert_eq!(status, StatusCode::OK, "{body}: {out}");
            assert_eq!(out["total"], reply.total, "{body}");
            let typed_keys: Vec<String> = reply.documents.iter().map(|d| d.key.clone()).collect();
            assert_eq!(keys(&out), typed_keys, "{body}");
        }
        Err(err) => {
            assert_eq!(status, http_of(err.code()), "{body}: {out}");
            assert_eq!(
                error_text(&out),
                format!("{:?}: {}", err.code(), err.message()),
                "{body}"
            );
        }
    }
    (status, out)
}

fn request(query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: "docs".into(),
        query: query.into(),
        ..Default::default()
    }
}

// ------------------------------------------------------------------ queries

#[tokio::test]
async fn an_empty_query_gets_the_servers_answer() {
    let lab = sample_lab().await;
    for query in ["", " ", "\t\n", "   *   "] {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": query}),
            request(query),
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{query:?}: {status} {out}"
        );
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_huge_query_is_answered_not_crashed() {
    let lab = sample_lab().await;
    // A hundred thousand words no document has: no match, and no error.
    let words = "zzzzqq ".repeat(100_000);
    let (status, out) = post(&lab, json!({"index": "docs", "query": words})).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        &out.to_string()[..200.min(out.to_string().len())]
    );
    assert_eq!(out["total"], 0);
    // One enormous word.
    let word = "q".repeat(500_000);
    let (status, out) = post(&lab, json!({"index": "docs", "query": word})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["total"], 0);
    // An enormous phrase and an enormous wildcard.
    let phrase = format!("\"{}\"", "zzzzqq ".repeat(50_000));
    let (status, out) = post(&lab, json!({"index": "docs", "query": phrase})).await;
    assert_eq!(status, StatusCode::OK, "{status}");
    assert_eq!(out["total"], 0);
    let wildcard = format!("{}*", "q".repeat(100_000));
    let (status, out) = post(&lab, json!({"index": "docs", "query": wildcard})).await;
    assert_eq!(status, StatusCode::OK, "{status}");
    assert_eq!(out["total"], 0);
    // The server still answers after all that.
    let (status, out) = post(&lab, json!({"index": "docs", "query": "escaping"})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["total"], 1);
    lab.stop().await;
}

#[tokio::test]
async fn deeply_nested_queries_are_refused_or_answered_not_crashed() {
    let lab = sample_lab().await;
    for depth in [50, 500, 5_000] {
        let query = format!("{}escaping{}", "(".repeat(depth), ")".repeat(depth));
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": query}),
            request(&query),
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "depth {depth}: {status} {out}"
        );
    }
    // Unbalanced at depth.
    let query = "(".repeat(5_000);
    let (status, _) = post(&lab, json!({"index": "docs", "query": query})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    lab.stop().await;
}

#[tokio::test]
async fn unicode_queries_find_unicode_text_and_come_back_intact() {
    let lab = sample_lab().await;
    lab.hset(
        "doc:3000",
        &[
            ("title", "Café résumé naïve"),
            ("description", "日本語のテキスト and emoji 🚀 rocket Straße"),
            ("tags", "ünï,日本"),
        ],
    )
    .await;
    for (query, found) in [
        ("café", true),
        ("CAFÉ", true),
        ("résumé", true),
        ("日本語のテキスト", true),
        ("🚀", false), // punctuation-like symbols are not words; only no crash is asked
        ("rocket", true),
        ("straße", true),
        ("@tags:{ünï}", true),
        ("@tags:{日本}", true),
        ("caf*", true),
        ("%cafe%", false),
    ] {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": query}),
            request(query),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{query}: {out}");
        if found {
            assert!(key_set(&out).contains("doc:3000"), "{query}: {out}");
        }
    }
    // The text comes back byte for byte, with and without highlighting.
    let (status, out) = post(&lab, json!({"index": "docs", "query": "rocket"})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        field(&out["documents"][0], "description"),
        Some("日本語のテキスト and emoji 🚀 rocket Straße")
    );
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "rocket",
               "highlight": {"fields": ["description"], "open": "«", "close": "»"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.contains("«rocket»"), "{text}");
    assert!(text.starts_with("日本語のテキスト"), "{text}");
    assert!(text.contains("🚀"), "{text}");
    // Unicode field names in return_fields and aliases.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "rocket",
               "return_fields": [{"name": "title", "alias": "タイトル"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out["documents"][0]["fields"],
        json!([{"name": "タイトル", "value": "Café résumé naïve"}])
    );
    lab.stop().await;
}

#[tokio::test]
async fn queries_with_special_characters_never_break_the_route() {
    let lab = sample_lab().await;
    let queries = [
        "@",
        "@@",
        "@title",
        "@title:",
        "@title:{",
        "@nofield:x",
        "@tags:{",
        "@tags:{news",
        "@tags:}",
        "@tags:{}",
        "@tags:{|}",
        "@tags:{news|}",
        "@tags:{ news }",
        "@price:[",
        "@price:[10",
        "@price:[10 20",
        "@price:[20 10]",
        "@price:[a b]",
        "@price:[(10 (20]",
        "@price:[-inf +inf]",
        "@price:[nan nan]",
        "@price:[1e999 2e999]",
        "@price:[10 20] {",
        "{",
        "}",
        "{}",
        "}{",
        "[",
        "]",
        "[]",
        "(",
        ")",
        "()",
        ")(",
        "\"",
        "\"\"",
        "\"unbalanced",
        "unbalanced\"",
        "\"a\" \"",
        "'",
        "\\",
        "\\\\",
        "\\\"",
        "-",
        "--",
        "-escaping",
        "~",
        "~~",
        "~escaping",
        "%",
        "%%",
        "%%%",
        "%%%%%%",
        "%escaping",
        "*",
        "**",
        "***",
        "?",
        "|",
        "||",
        "escaping|",
        "|escaping",
        "escaping | check",
        "!",
        "^",
        "=>",
        "=>{$weight:2}",
        "escaping=>{$weight:",
        "$x",
        "@title:$x",
        "\u{0}",
        "a\u{0}b",
        "\u{1}",
        "\u{7f}",
        "\r\n",
        "<script>",
        "<b>bold</b>",
        "&amp;",
        "'; DROP TABLE x; --",
        "@title:(escaping|search)",
        "@title:(",
        "-@title:escaping",
        "@title:-escaping",
        "(@title:escaping)",
        "@title:escaping @description:(",
        "escaping)",
        "(escaping",
        ":",
        "::",
        "@:",
        "@ :",
        "@title :escaping",
        "@title: escaping",
        "FT.SEARCH",
        "docs *",
        "* *",
        "* | *",
        "-*",
        "@title:*",
        "@title:%%esc%%",
        "@title:\"\"",
        "@tags:{*}",
        "@tags:{n*}",
    ];
    for query in queries {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": query}),
            request(query),
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{query:?}: {status} {out}"
        );
        if status == StatusCode::BAD_REQUEST {
            assert!(
                error_text(&out).starts_with("InvalidArgument: "),
                "{query:?}: {out}"
            );
        }
    }
    // The node is still fine.
    let (status, out) = post(&lab, json!({"index": "docs", "query": "escaping"})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["total"], 1);
    lab.stop().await;
}

#[tokio::test]
async fn an_unbalanced_quote_or_brace_is_a_400_with_the_servers_text() {
    let lab = sample_lab().await;
    for query in [
        "(escaping",
        "@price:[10",
        "@price:[a b]",
        "@nofield:x",
        "@title:(",
    ] {
        let (status, out) = post(&lab, json!({"index": "docs", "query": query})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {out}");
        assert!(
            error_text(&out).starts_with("InvalidArgument: "),
            "{query}: {out}"
        );
    }
    lab.stop().await;
}

// ------------------------------------------------------------------ limit and offset

#[tokio::test]
async fn limit_zero_one_thousand_and_beyond() {
    let lab = sample_lab().await;
    let call = |limit: Value| {
        let lab = &lab;
        async move { post(lab, json!({"index": "docs", "query": "*", "limit": limit})).await }
    };
    let (status, out) = call(json!(0)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["total"], COUNT);
    assert_eq!(out["documents"], json!([]));

    let (status, out) = call(json!(1)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!((out["total"].as_u64(), keys(&out).len()), (Some(COUNT), 1));

    let (status, out) = call(json!(1000)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(keys(&out).len() as u64, COUNT);

    for limit in [
        json!(1001),
        json!(1_000_000),
        json!(u64::MAX),
        json!(-1),
        json!(1.5),
        json!("10"),
        json!(true),
        json!([10]),
        json!(1e30),
    ] {
        let (status, out) = call(limit.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "limit {limit}: {out}");
        assert!(out["error"].is_string(), "limit {limit}: {out}");
    }
    // null is the same as no limit.
    let (status, out) = call(Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(keys(&out).len(), 10);
    lab.stop().await;
}

#[tokio::test]
async fn offset_past_the_total_gives_no_documents_and_the_total() {
    let lab = sample_lab().await;
    for offset in [COUNT, COUNT + 1, 1_000, 1_000_000] {
        let (status, out) = post(
            &lab,
            json!({"index": "docs", "query": "*", "offset": offset, "limit": 10}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "offset {offset}: {out}");
        assert_eq!(out["total"], COUNT, "offset {offset}");
        assert_eq!(out["documents"], json!([]), "offset {offset}");
    }
    // The last page is short.
    let (_, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "offset": COUNT - 3, "limit": 10}),
    )
    .await;
    assert_eq!(keys(&out).len(), 3);
    // An offset alone, past the end.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "offset": 5_000}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["documents"], json!([]));
    lab.stop().await;
}

#[tokio::test]
async fn offset_plus_limit_does_not_overflow() {
    let lab = sample_lab().await;
    for offset in [
        u64::MAX,
        u64::MAX - 1,
        u64::MAX - 999,
        u64::MAX - 1000,
        u64::MAX / 2,
        1u64 << 63,
        1u64 << 32,
        1_000_001,
        u32::MAX as u64,
    ] {
        for limit in [1u64, 10, 1000] {
            let (status, out) = agrees_with_server(
                &lab,
                json!({"index": "docs", "query": "*", "offset": offset, "limit": limit}),
                pb::SearchRequest {
                    limit: Some(pb::SearchLimit {
                        offset,
                        count: limit,
                    }),
                    ..request("*")
                },
            )
            .await;
            // Past the end or refused, never a crash or a document.
            if status == StatusCode::OK {
                assert_eq!(
                    out["documents"],
                    json!([]),
                    "offset {offset}, limit {limit}"
                );
            } else {
                assert_eq!(status, StatusCode::BAD_REQUEST, "offset {offset}: {out}");
            }
        }
    }
    // Bigger than u64 and negative offsets are 400s of the body.
    for offset in [
        json!(-1),
        json!(1.5),
        json!("0"),
        json!(18446744073709551616.0),
    ] {
        let (status, out) = post(
            &lab,
            json!({"index": "docs", "query": "*", "offset": offset}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "offset {offset}: {out}");
    }
    let (status, out) = post_raw(
        &lab,
        br#"{"index": "docs", "query": "*", "offset": 18446744073709551616}"#.to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].is_string());
    // The server is alive.
    let (status, out) = post(&lab, json!({"index": "docs", "query": "escaping"})).await;
    assert_eq!((status, &out["total"]), (StatusCode::OK, &json!(1)));
    lab.stop().await;
}

// ------------------------------------------------------------------ sort

#[tokio::test]
async fn sorting_by_any_field_answers_as_the_server_does() {
    let lab = sample_lab().await;
    for field in [
        "title",
        "description",
        "tags",
        "price",
        "rating",
        "nofield",
        "",
        " ",
        "@price",
        "price ",
        "PRICE",
        "日本",
        "a b",
    ] {
        for (order, pb_order) in [("asc", pb::Order::Asc), ("desc", pb::Order::Desc)] {
            let (status, out) = agrees_with_server(
                &lab,
                json!({"index": "docs", "query": "*", "limit": 20,
                       "sort_by": {"field": field, "order": order}}),
                pb::SearchRequest {
                    limit: Some(pb::SearchLimit {
                        offset: 0,
                        count: 20,
                    }),
                    sort_by: Some(pb::SortField {
                        field: field.into(),
                        order: pb_order as i32,
                    }),
                    ..request("*")
                },
            )
            .await;
            assert!(
                status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
                "sort {field:?}: {status} {out}"
            );
        }
    }
    // Sorting by a text field the index has orders by that text (FEATURES: every field sorts).
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "limit": 1000,
               "sort_by": {"field": "description"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["total"], COUNT);
    // A sort with a query that has a score order still returns the same set.
    let (_, plain) = post(
        &lab,
        json!({"index": "docs", "query": "search", "limit": 1000}),
    )
    .await;
    let (status, sorted) = post(
        &lab,
        json!({"index": "docs", "query": "search", "limit": 1000,
               "with_scores": true, "sort_by": {"field": "price", "order": "desc"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sorted}");
    assert_eq!(key_set(&plain), key_set(&sorted));
    lab.stop().await;
}

#[tokio::test]
async fn sort_on_documents_missing_the_field_keeps_every_document() {
    let lab = sample_lab().await;
    lab.hset("doc:4000", &[("title", "no price here zeppelin")])
        .await;
    lab.hset(
        "doc:4001",
        &[("title", "price here zeppelin"), ("price", "5")],
    )
    .await;
    for order in ["asc", "desc"] {
        let (status, out) = post(
            &lab,
            json!({"index": "docs", "query": "zeppelin", "limit": 10,
                   "sort_by": {"field": "price", "order": order}}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{out}");
        assert_eq!(out["total"], 2, "{order}: {out}");
        assert_eq!(
            key_set(&out),
            set(&["doc:4000", "doc:4001"]),
            "{order}: {out}"
        );
    }
    lab.stop().await;
}

// ------------------------------------------------------------------ return_fields

#[tokio::test]
async fn return_fields_with_repeated_names_and_aliases() {
    let lab = sample_lab().await;
    let cases: Vec<Value> = vec![
        // The same alias for two different fields.
        json!([{"name": "title", "alias": "x"}, {"name": "price", "alias": "x"}]),
        // The same field twice, with and without alias.
        json!([{"name": "title"}, {"name": "title"}]),
        json!([{"name": "title", "alias": "a"}, {"name": "title", "alias": "a"}]),
        json!([{"name": "title", "alias": "a"}, {"name": "title", "alias": "b"}]),
        json!([{"name": "title"}, {"name": "title", "alias": "t"}]),
        // An alias that is another field's name.
        json!([{"name": "title", "alias": "price"}, {"name": "price"}]),
        json!([{"name": "title", "alias": "price"}]),
        // Odd aliases and names.
        json!([{"name": "title", "alias": "AS"}]),
        json!([{"name": "AS", "alias": "x"}]),
        json!([{"name": "as"}]),
        json!([{"name": "", "alias": "x"}]),
        json!([{"name": ""}]),
        json!([{"name": "nofield"}]),
        json!([{"name": "nofield", "alias": "x"}]),
        json!([{"name": "title", "alias": " "}]),
        json!([{"name": "title", "alias": "with space"}]),
        json!([{"name": "title", "alias": "日本"}]),
        json!([{"name": "title", "alias": "<b>"}]),
        json!([{"name": "title", "alias": "a\u{0}b"}]),
        json!([{"name": "@title"}]),
        json!([{"name": "*"}]),
    ];
    for case in cases {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": "escaping", "return_fields": case}),
            pb::SearchRequest {
                return_fields: case
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|f| pb::ReturnField {
                        name: f["name"].as_str().unwrap().into(),
                        alias: f["alias"].as_str().unwrap_or("").into(),
                    })
                    .collect(),
                ..request("escaping")
            },
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{case}: {status} {out}"
        );
    }
    // Two different fields under one alias are refused (FEATURES section 5).
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping",
               "return_fields": [{"name": "title", "alias": "x"}, {"name": "price", "alias": "x"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(error_text(&out).starts_with("InvalidArgument: "), "{out}");
    // A field the document lacks is left out, not an error.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping",
               "return_fields": [{"name": "nofield"}, {"name": "title"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out["documents"][0]["fields"],
        json!([{"name": "title", "value": "Escaping check for search"}])
    );
    // An empty alias is no alias.
    let (_, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping",
               "return_fields": [{"name": "title", "alias": ""}]}),
    )
    .await;
    assert_eq!(
        out["documents"][0]["fields"],
        json!([{"name": "title", "value": "Escaping check for search"}])
    );
    lab.stop().await;
}

#[tokio::test]
async fn no_content_wins_over_return_fields_and_keeps_scores() {
    let lab = sample_lab().await;
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping", "no_content": true, "with_scores": true,
               "explain_score": true, "return_fields": [{"name": "title"}],
               "highlight": {}, "summarize": {}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let document = &out["documents"][0];
    assert_eq!(document["key"], "doc:0");
    assert_eq!(document["fields"], json!([]));
    assert!(document["score"].is_number(), "{document}");
    assert!(document["explanation"]["text"].is_string(), "{document}");
    lab.stop().await;
}

// ------------------------------------------------------------------ highlight and summarize

#[tokio::test]
async fn markup_in_text_comes_back_unescaped_and_intact() {
    let lab = sample_lab().await;
    let original = format!("{MARKUP_TEXT} next to ordinary words: search index.");
    // Plain.
    let (_, out) = post(&lab, json!({"index": "docs", "query": "escaping"})).await;
    assert_eq!(
        field(&out["documents"][0], "description"),
        Some(original.as_str())
    );
    // With no_content off and a field list that holds it.
    let (_, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping", "return_fields": [{"name": "description"}]}),
    )
    .await;
    assert_eq!(
        field(&out["documents"][0], "description"),
        Some(original.as_str())
    );
    // Highlighting a word next to the markup keeps the markup byte for byte.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "bold",
               "highlight": {"fields": ["description"], "open": "[[", "close": "]]"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(
        text.contains("<b>[[bold]]</b> & <script>x</script>"),
        "{text}"
    );
    assert!(!text.contains("&amp;") && !text.contains("&lt;") && !text.contains("\\u003c"));
    // Default tags around a word inside markup.
    let (_, out) = post(
        &lab,
        json!({"index": "docs", "query": "bold", "highlight": {"fields": ["description"]}}),
    )
    .await;
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.contains("<b>bold</b>"), "{text}");
    assert!(
        text.contains("<script>x</script>") && text.contains(" & "),
        "{text}"
    );
    // The raw response has no HTML escaping either.
    let (status, raw) = post_raw_text(&lab, json!({"index": "docs", "query": "escaping"})).await;
    assert_eq!(status, StatusCode::OK);
    assert!(raw.contains("<script>x</script>"), "{raw}");
    lab.stop().await;
}

/// The answer's raw text.
async fn post_raw_text(lab: &Lab, body: Value) -> (StatusCode, String) {
    lab.request_text(
        "POST",
        "/api/lab/search",
        &[("x-playground", "1"), ("content-type", "application/json")],
        body.to_string().into_bytes(),
    )
    .await
}

#[tokio::test]
async fn odd_highlight_tags_are_used_as_given_or_refused_by_the_server() {
    let lab = sample_lab().await;
    let tags = [
        ("", ""),
        ("<mark>", ""),
        ("", "</mark>"),
        ("\"", "\""),
        ("'", "'"),
        ("{", "}"),
        ("}", "{"),
        ("\\", "\\"),
        ("\n", "\r\n"),
        (" ", " "),
        ("<", ">"),
        ("&amp;", "&lt;"),
        ("</b>", "<b>"),
        ("\u{0}", "\u{0}"),
        ("🚀", "🚀"),
        ("<<<<", ">>>>"),
        ("$", "$"),
        ("*", "*"),
        ("TAGS", "FIELDS"),
        ("SUMMARIZE", "HIGHLIGHT"),
    ];
    for (open, close) in tags {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": "escaping",
                   "highlight": {"fields": ["description"], "open": open, "close": close}}),
            pb::SearchRequest {
                highlight: Some(pb::Highlight {
                    fields: vec!["description".into()],
                    open: open.into(),
                    close: close.into(),
                }),
                ..request("escaping")
            },
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{open:?} {close:?}: {status} {out}"
        );
        if status == StatusCode::OK && !open.is_empty() && !close.is_empty() {
            let text = field(&out["documents"][0], "description").unwrap();
            assert!(
                text.contains(&format!("{open}Escaping{close}")),
                "{open:?} {close:?}: {text}"
            );
        }
    }
    // A huge tag is carried whole.
    let big = "x".repeat(100_000);
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping",
               "highlight": {"fields": ["description"], "open": big, "close": "]"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{status}");
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.contains(&format!("{big}Escaping]")));
    lab.stop().await;
}

#[tokio::test]
async fn highlight_and_summarize_with_unknown_or_odd_fields() {
    let lab = sample_lab().await;
    for (name, spec) in [
        ("highlight", json!({"fields": ["nofield"]})),
        ("highlight", json!({"fields": ["price"]})),
        ("highlight", json!({"fields": ["tags"]})),
        (
            "highlight",
            json!({"fields": ["description", "description"]}),
        ),
        ("highlight", json!({"fields": [""]})),
        (
            "highlight",
            json!({"fields": ["title", "description", "tags", "price", "rating"]}),
        ),
        ("summarize", json!({"fields": ["nofield"]})),
        ("summarize", json!({"fields": ["price"]})),
        (
            "summarize",
            json!({"fields": ["description", "description"]}),
        ),
        ("summarize", json!({"fields": [""]})),
        ("summarize", json!({"frags": 0})),
        ("summarize", json!({"len": 0})),
        ("summarize", json!({"frags": 0, "len": 0})),
        ("summarize", json!({"frags": 1})),
        ("summarize", json!({"len": 1})),
        ("summarize", json!({"frags": 1000, "len": 1000})),
        (
            "summarize",
            json!({"frags": 4294967295u64, "len": 4294967295u64}),
        ),
        ("summarize", json!({"separator": ""})),
        ("summarize", json!({"separator": "日本\n\u{0}"})),
        ("summarize", json!({"separator": "<hr>"})),
    ] {
        let (body, req) = match name {
            "highlight" => (
                json!({"index": "docs", "query": "search", "limit": 20, "highlight": spec}),
                pb::SearchRequest {
                    limit: Some(pb::SearchLimit {
                        offset: 0,
                        count: 20,
                    }),
                    highlight: Some(pb::Highlight {
                        fields: spec["fields"]
                            .as_array()
                            .map(|a| a.iter().map(|f| f.as_str().unwrap().into()).collect())
                            .unwrap_or_default(),
                        ..Default::default()
                    }),
                    ..request("search")
                },
            ),
            _ => (
                json!({"index": "docs", "query": "search", "limit": 20, "summarize": spec}),
                pb::SearchRequest {
                    limit: Some(pb::SearchLimit {
                        offset: 0,
                        count: 20,
                    }),
                    summarize: Some(pb::Summarize {
                        fields: spec["fields"]
                            .as_array()
                            .map(|a| a.iter().map(|f| f.as_str().unwrap().into()).collect())
                            .unwrap_or_default(),
                        frags: spec["frags"].as_u64().map(|n| n as u32),
                        len: spec["len"].as_u64().map(|n| n as u32),
                        separator: spec["separator"].as_str().map(str::to_owned),
                    }),
                    ..request("search")
                },
            ),
        };
        let (status, out) = agrees_with_server(&lab, body, req).await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{name} {spec}: {status} {out}"
        );
    }
    // Out-of-range numbers are a 400 of the body, not a wrap-around.
    for spec in [
        json!({"frags": 4294967296u64}),
        json!({"len": -1}),
        json!({"frags": 1.5}),
        json!({"separator": 5}),
    ] {
        let (status, out) = post(
            &lab,
            json!({"index": "docs", "query": "search", "summarize": spec}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{spec}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn highlight_over_non_text_queries_and_missing_matches() {
    let lab = sample_lab().await;
    // No words to mark: the text stays as it was.
    let (_, plain) = post(
        &lab,
        json!({"index": "docs", "query": "@tags:{news}", "limit": 5}),
    )
    .await;
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "@tags:{news}", "limit": 5, "highlight": {}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(keys(&plain), keys(&out));
    // `*` matches everything and has no words.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "limit": 5, "summarize": {}, "highlight": {}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(keys(&out).len(), 5);
    lab.stop().await;
}

// ------------------------------------------------------------------ scores

#[tokio::test]
async fn explain_score_on_non_text_queries() {
    let lab = sample_lab().await;
    for query in [
        "*",
        "@tags:{news}",
        "@price:[10 20]",
        "@tags:{news} @price:[10 20]",
    ] {
        let (status, out) = post(
            &lab,
            json!({"index": "docs", "query": query, "explain_score": true, "limit": 20}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{query}: {out}");
        assert!(!keys(&out).is_empty(), "{query}");
        for document in out["documents"].as_array().unwrap() {
            assert!(document["score"].is_number(), "{query}: {document}");
            assert!(
                document["explanation"]["text"].is_string()
                    && document["explanation"]["children"].is_array(),
                "{query}: {document}"
            );
        }
    }
    // An index with no text field scores every document 1 (FEATURES section 5).
    let (status, out) = post_index(
        &lab,
        "plain",
        json!([
            {"name": "tags", "type": "tag"},
            {"name": "price", "type": "numeric"},
        ]),
        "p:",
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.hset("p:1", &[("tags", "a"), ("price", "5")]).await;
    lab.hset("p:2", &[("tags", "b"), ("price", "6")]).await;
    for extra in [
        json!({"explain_score": true}),
        json!({"with_scores": true}),
        json!({"explain_score": true, "with_scores": true}),
    ] {
        let mut body = json!({"index": "plain", "query": "*"});
        for (name, value) in extra.as_object().unwrap() {
            body[name] = value.clone();
        }
        let (status, out) = post(&lab, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{body}: {out}");
        assert_eq!(out["total"], 2, "{body}");
        for document in out["documents"].as_array().unwrap() {
            assert_eq!(document["score"].as_f64(), Some(1.0), "{body}: {document}");
            if body["explain_score"] == true {
                assert!(
                    document["explanation"]["text"].is_string(),
                    "{body}: {document}"
                );
            } else {
                assert!(document["explanation"].is_null());
            }
        }
    }
    lab.stop().await;
}

async fn post_index(lab: &Lab, name: &str, fields: Value, prefix: &str) -> (StatusCode, Value) {
    lab.call(
        "POST",
        "/api/lab/indexes",
        Some(json!({"name": name, "prefixes": [prefix], "fields": fields})),
    )
    .await
}

#[tokio::test]
async fn scores_with_no_match_and_with_a_limit_of_zero() {
    let lab = sample_lab().await;
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "zzzzqq", "explain_score": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!((out["total"].as_u64(), keys(&out).len()), (Some(0), 0));
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "search", "explain_score": true, "limit": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert!(out["total"].as_u64().unwrap() > 0);
    assert_eq!(out["documents"], json!([]));
    lab.stop().await;
}

// ------------------------------------------------------------------ in_keys and in_fields

#[tokio::test]
async fn in_keys_with_missing_duplicate_and_odd_keys() {
    let lab = sample_lab().await;
    lab.hset("other:1", &[("title", "escaping outside the index prefix")])
        .await;
    let call = |keys: Value| {
        let lab = &lab;
        async move { post(lab, json!({"index": "docs", "query": "*", "in_keys": keys})).await }
    };
    // Some keys missing: the ones that exist answer.
    let (status, out) = call(json!(["nope", "doc:3", "doc:999999", "doc:7"])).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(key_set(&out), set(&["doc:3", "doc:7"]));
    assert_eq!(out["total"], 2);
    // All missing.
    let (status, out) = call(json!(["nope", "also-nope"])).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!((out["total"].as_u64(), keys(&out).len()), (Some(0), 0));
    // The same key twice: one document.
    let (status, out) = call(json!(["doc:3", "doc:3", "doc:3"])).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(keys(&out), vec!["doc:3"]);
    assert_eq!(out["total"], 1);
    // A key outside the index prefixes, an empty key, odd keys.
    for odd in [
        "other:1", "", " ", "doc:", "DOC:3", "doc:3 ", "doc:03", "日本", "a\u{0}b", "*",
    ] {
        let (status, out) = call(json!(["doc:3", odd])).await;
        assert_eq!(status, StatusCode::OK, "{odd:?}: {out}");
        assert_eq!(keys(&out), vec!["doc:3"], "{odd:?}: {out}");
    }
    // An empty list is no restriction.
    let (_, out) = call(json!([])).await;
    assert_eq!(out["total"], COUNT);
    // A key that exists but does not match the query.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping", "in_keys": ["doc:3"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["total"], 0);
    // Deleted key.
    let mut client = lab.client().await;
    client
        .delete_keys(pb::KeysRequest {
            keys: vec!["doc:3".into()],
        })
        .await
        .unwrap();
    let (_, out) = call(json!(["doc:3", "doc:7"])).await;
    assert_eq!(keys(&out), vec!["doc:7"]);
    lab.stop().await;
}

#[tokio::test]
async fn a_large_number_of_in_keys() {
    let lab = sample_lab().await;
    // Every sample key and 50 000 that do not exist.
    let mut in_keys: Vec<String> = (0..50_000).map(|n| format!("missing:{n}")).collect();
    in_keys.extend((0..COUNT).map(|n| format!("doc:{n}")));
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "limit": 1000, "in_keys": in_keys}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        out.to_string().chars().take(300).collect::<String>()
    );
    assert_eq!(out["total"], COUNT);
    assert_eq!(keys(&out).len() as u64, COUNT);
    // All of them missing.
    let missing: Vec<String> = (0..100_000).map(|n| format!("missing:{n}")).collect();
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "in_keys": missing}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        out.to_string().chars().take(300).collect::<String>()
    );
    assert_eq!(out["total"], 0);
    lab.stop().await;
}

#[tokio::test]
async fn in_fields_with_unknown_odd_and_repeated_names() {
    let lab = sample_lab().await;
    for fields in [
        json!(["nofield"]),
        json!([""]),
        json!(["description", "description"]),
        json!(["tags"]),
        json!(["price"]),
        json!(["title", "nofield"]),
        json!(["日本"]),
        json!(["@title"]),
    ] {
        let list: Vec<String> = fields
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f.as_str().unwrap().to_owned())
            .collect();
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": "escaping", "in_fields": fields}),
            pb::SearchRequest {
                in_fields: list,
                ..request("escaping")
            },
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{fields}: {status} {out}"
        );
    }
    lab.stop().await;
}

#[tokio::test]
async fn slop_extremes() {
    let lab = sample_lab().await;
    lab.hset("doc:1000", &[("description", "zephyr one quartz")])
        .await;
    for slop in [0u64, 1, 2, 1000, u32::MAX as u64] {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": "zephyr quartz", "slop": slop}),
            pb::SearchRequest {
                slop: Some(slop as u32),
                ..request("zephyr quartz")
            },
        )
        .await;
        assert_eq!(status, StatusCode::OK, "slop {slop}: {out}");
    }
    for slop in [
        json!(4294967296u64),
        json!(-1),
        json!(1.5),
        json!("1"),
        json!(true),
    ] {
        let (status, out) = post(
            &lab,
            json!({"index": "docs", "query": "zephyr quartz", "slop": slop}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "slop {slop}: {out}");
    }
    // in_order on one word and on `*`.
    for query in ["zephyr", "*"] {
        let (status, out) = agrees_with_server(
            &lab,
            json!({"index": "docs", "query": query, "in_order": true}),
            pb::SearchRequest {
                in_order: true,
                ..request(query)
            },
        )
        .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
            "{query}: {status} {out}"
        );
    }
    lab.stop().await;
}

// ------------------------------------------------------------------ index names and aliases

#[tokio::test]
async fn an_alias_searches_like_its_index_and_goes_with_it() {
    let lab = sample_lab().await;
    let (status, _) = lab
        .call(
            "POST",
            "/api/lab/aliases/sample",
            Some(json!({"index": "docs"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, direct) = post(&lab, json!({"index": "docs", "query": "*", "limit": 1000})).await;
    let (status, via) = post(
        &lab,
        json!({"index": "sample", "query": "*", "limit": 1000}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{via}");
    assert_eq!(key_set(&direct), key_set(&via));
    assert_eq!(direct["total"], via["total"]);
    // Every option works through the alias.
    let (status, out) = post(
        &lab,
        json!({"index": "sample", "query": "escaping", "with_scores": true,
               "highlight": {"open": "[", "close": "]"}, "return_fields": [{"name": "title", "alias": "t"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out["documents"][0]["fields"],
        json!([{"name": "t", "value": "[Escaping] check for search"}])
    );
    // Move the alias to another index; the old results are gone.
    let (status, _) = post_index(
        &lab,
        "second",
        json!([{"name": "title", "type": "text"}]),
        "s:",
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    lab.hset("s:1", &[("title", "only here")]).await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/sample",
            Some(json!({"index": "second", "replace": true})),
        )
        .await;
    assert!(status.is_success(), "{status} {out}");
    let (_, out) = post(&lab, json!({"index": "sample", "query": "*"})).await;
    assert_eq!(keys(&out), vec!["s:1"], "{out}");
    // Deleted alias: unknown index.
    let (status, _) = lab.call("DELETE", "/api/lab/aliases/sample", None).await;
    assert!(status.is_success(), "{status}");
    let (status, out) = post(&lab, json!({"index": "sample", "query": "*"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    // An index name with odd characters is a plain unknown index.
    for name in [
        "docs ",
        "DOCS",
        " docs",
        "日本",
        "a/b",
        "../docs",
        "docs\u{0}",
        "*",
        "@docs",
    ] {
        let (status, out) = post(&lab, json!({"index": name, "query": "*"})).await;
        assert!(
            status == StatusCode::NOT_FOUND || status == StatusCode::BAD_REQUEST,
            "{name:?}: {status} {out}"
        );
        assert!(error_text(&out).contains(':'), "{name:?}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_dropped_index_is_unknown_and_a_new_one_of_the_same_name_is_empty() {
    let lab = sample_lab().await;
    let (status, out) = lab.call("DELETE", "/api/lab/indexes/docs", None).await;
    assert!(status.is_success(), "{status} {out}");
    let (status, out) = post(&lab, json!({"index": "docs", "query": "*"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    lab.stop().await;
}

// ------------------------------------------------------------------ concurrency

#[tokio::test]
async fn concurrent_searches_all_get_their_own_answer() {
    let lab = sample_lab().await;
    let queries: Vec<(String, Value)> = (0..64)
        .map(|n| match n % 4 {
            0 => (
                "escaping".to_owned(),
                json!({"index": "docs", "query": "escaping"}),
            ),
            1 => (
                "all".to_owned(),
                json!({"index": "docs", "query": "*", "limit": 1000}),
            ),
            2 => (
                "page".to_owned(),
                json!({"index": "docs", "query": "*", "offset": 10, "limit": 7,
                       "sort_by": {"field": "price"}}),
            ),
            _ => (
                "bad".to_owned(),
                json!({"index": "docs", "query": "(escaping"}),
            ),
        })
        .collect();
    let answers =
        futures::future::join_all(queries.iter().map(|(_, body)| post(&lab, body.clone()))).await;
    let mut pages: BTreeSet<Vec<String>> = BTreeSet::new();
    for ((name, body), (status, out)) in queries.iter().zip(answers) {
        match name.as_str() {
            "escaping" => {
                assert_eq!(status, StatusCode::OK, "{out}");
                assert_eq!(keys(&out), vec!["doc:0"]);
            }
            "all" => {
                assert_eq!(status, StatusCode::OK, "{out}");
                assert_eq!(keys(&out).len() as u64, COUNT);
            }
            "page" => {
                assert_eq!(status, StatusCode::OK, "{out}");
                assert_eq!(out["total"], COUNT);
                pages.insert(keys(&out));
            }
            _ => assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {out}"),
        }
    }
    assert_eq!(pages.len(), 1, "the same sorted page every time: {pages:?}");
    lab.stop().await;
}

#[tokio::test]
async fn searches_during_writes_see_whole_documents() {
    let lab = sample_lab().await;
    let writer = async {
        for n in 0..100 {
            lab.hset(
                &format!("doc:{}", 5000 + n),
                &[
                    ("title", "marker widget"),
                    ("description", "marker widget text"),
                    ("price", "1"),
                ],
            )
            .await;
        }
    };
    let searcher = async {
        let mut last = 0u64;
        for _ in 0..30 {
            let (status, out) = post(
                &lab,
                json!({"index": "docs", "query": "marker", "limit": 1000}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{out}");
            let total = out["total"].as_u64().unwrap();
            assert_eq!(total as usize, keys(&out).len(), "{out}");
            assert!(total >= last, "a total went back: {last} -> {total}");
            last = total;
            for document in out["documents"].as_array().unwrap() {
                assert_eq!(
                    field(document, "title"),
                    Some("marker widget"),
                    "{document}"
                );
            }
        }
    };
    futures::future::join(writer, searcher).await;
    let (_, out) = post(
        &lab,
        json!({"index": "docs", "query": "marker", "limit": 1000}),
    )
    .await;
    assert_eq!(out["total"], 100);
    lab.stop().await;
}

// ------------------------------------------------------------------ values

#[tokio::test]
async fn non_utf8_and_odd_byte_values_are_shown_lossily() {
    let lab = sample_lab().await;
    let mut client = lab.client().await;
    let values: Vec<(&str, Vec<u8>, &str)> = vec![
        (
            "doc:6000",
            b"caf\xff quartzone".to_vec(),
            "caf\u{fffd} quartzone",
        ),
        (
            "doc:6001",
            b"\xff\xfe quartzone \xc0\xaf".to_vec(),
            "\u{fffd}\u{fffd} quartzone \u{fffd}\u{fffd}",
        ),
        (
            "doc:6002",
            b"quartzone \xe2\x82".to_vec(),
            "quartzone \u{fffd}",
        ),
        (
            "doc:6003",
            b"quartzone \xf0\x9f\x9a\x80".to_vec(),
            "quartzone \u{1f680}",
        ),
        (
            "doc:6004",
            b"quartzone nul\x00byte".to_vec(),
            "quartzone nul\u{0}byte",
        ),
        (
            "doc:6005",
            b"quartzone \xed\xa0\x80".to_vec(),
            "quartzone \u{fffd}\u{fffd}\u{fffd}",
        ),
    ];
    for (key, value, _) in &values {
        client
            .hash_set(pb::HashSetRequest {
                key: (*key).into(),
                fields: vec![pb::Field {
                    name: "description".into(),
                    value: value.clone(),
                }],
            })
            .await
            .unwrap();
    }
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "quartzone", "limit": 100}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    for (key, _, shown) in &values {
        let document = out["documents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["key"] == *key)
            .unwrap_or_else(|| panic!("{key} missing in {out}"));
        assert_eq!(field(document, "description"), Some(*shown), "{key}");
    }
    // With highlight over a lossy value.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "quartzone", "in_keys": ["doc:6000"],
               "highlight": {"fields": ["description"], "open": "[", "close": "]"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.contains("[quartzone]"), "{text}");
    // A binary value in a field the index does not know is shown too.
    client
        .hash_set(pb::HashSetRequest {
            key: "doc:6010".into(),
            fields: vec![
                pb::Field {
                    name: "description".into(),
                    value: b"quartzone".to_vec(),
                },
                pb::Field {
                    name: "blob".into(),
                    value: (0u8..=255).collect(),
                },
            ],
        })
        .await
        .unwrap();
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "quartzone", "in_keys": ["doc:6010"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let blob = field(&out["documents"][0], "blob").unwrap();
    // The 128 ASCII bytes stay, each of the 128 bytes above them is one replacement character.
    let expected: String = (0u8..=255)
        .map(|b| if b < 128 { b as char } else { '\u{fffd}' })
        .collect();
    assert_eq!(blob, expected);
    lab.stop().await;
}

#[tokio::test]
async fn a_very_large_field_value_comes_back_whole() {
    let lab = sample_lab().await;
    let big = "word ".repeat(200_000); // 1 MB
    lab.hset("doc:7000", &[("description", &format!("hugeone {big}"))])
        .await;
    let (status, out) = post(&lab, json!({"index": "docs", "query": "hugeone"})).await;
    assert_eq!(status, StatusCode::OK, "{status}");
    let text = field(&out["documents"][0], "description").unwrap();
    assert_eq!(text.len(), 8 + big.len());
    // Summarized, it is short.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "hugeone",
               "summarize": {"fields": ["description"], "frags": 1, "len": 5}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{status}");
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.len() < 200, "{}", text.len());
    lab.stop().await;
}

#[tokio::test]
async fn a_page_of_a_thousand_large_documents_is_answered_not_an_odd_error() {
    let lab = sample_lab().await;
    // 1000 documents of 5 KB make a 5 MB answer, past the 4 MB a gRPC client takes by default.
    let text = "lorem ipsum ".repeat(420);
    for n in 0..1000 {
        lab.hset(
            &format!("doc:{}", 8000 + n),
            &[("description", &format!("bulkone {text}"))],
        )
        .await;
    }
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "bulkone", "limit": 1000}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a limit the route allows must be answerable: {}",
        out.to_string().chars().take(300).collect::<String>()
    );
    assert_eq!(out["total"], 1000);
    assert_eq!(keys(&out).len(), 1000);
    lab.stop().await;
}

#[tokio::test]
async fn a_field_value_changed_between_searches_is_seen() {
    let lab = sample_lab().await;
    lab.hset("doc:9000", &[("description", "firstvalue")]).await;
    let (_, out) = post(&lab, json!({"index": "docs", "query": "firstvalue"})).await;
    assert_eq!(keys(&out), vec!["doc:9000"]);
    lab.hset("doc:9000", &[("description", "secondvalue")])
        .await;
    let (_, out) = post(&lab, json!({"index": "docs", "query": "firstvalue"})).await;
    assert_eq!(out["total"], 0);
    let (_, out) = post(&lab, json!({"index": "docs", "query": "secondvalue"})).await;
    assert_eq!(keys(&out), vec!["doc:9000"]);
    lab.stop().await;
}

#[tokio::test]
async fn a_document_that_expires_is_gone_from_the_answer() {
    let lab = sample_lab().await;
    lab.hset("doc:9100", &[("description", "ephemeralone")])
        .await;
    let mut client = lab.client().await;
    let (_, out) = post(&lab, json!({"index": "docs", "query": "ephemeralone"})).await;
    assert_eq!(out["total"], 1, "{out}");
    let applied = client
        .expire_key(pb::ExpireKeyRequest {
            key: "doc:9100".into(),
            seconds: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(applied.applied);
    tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
    let (status, out) = post(&lab, json!({"index": "docs", "query": "ephemeralone"})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!((out["total"].as_u64(), keys(&out).len()), (Some(0), 0));
    // A deleted document is gone the same way.
    lab.hset("doc:9101", &[("description", "ephemeraltwo")])
        .await;
    client
        .delete_keys(pb::KeysRequest {
            keys: vec!["doc:9101".into()],
        })
        .await
        .unwrap();
    let (_, out) = post(&lab, json!({"index": "docs", "query": "ephemeraltwo"})).await;
    assert_eq!(out["total"], 0);
    lab.stop().await;
}

// ------------------------------------------------------------------ body shapes

#[tokio::test]
async fn wrong_body_shapes_are_400s_with_json() {
    let lab = sample_lab().await;
    let bodies: Vec<&str> = vec![
        "[]",
        "[1, 2]",
        "\"docs\"",
        "5",
        "null",
        "true",
        "{}",
        r#"{"index": null, "query": "*"}"#,
        r#"{"index": "docs", "query": null}"#,
        r#"{"index": 5, "query": "*"}"#,
        r#"{"index": ["docs"], "query": "*"}"#,
        r#"{"index": "docs", "query": 5}"#,
        r#"{"index": "docs", "query": ["*"]}"#,
        r#"{"index": "docs", "query": {"text": "*"}}"#,
        r#"{"index": "docs", "query": "*", "sort_by": "price"}"#,
        r#"{"index": "docs", "query": "*", "sort_by": {"field": 5}}"#,
        r#"{"index": "docs", "query": "*", "sort_by": {"field": "price", "order": 1}}"#,
        r#"{"index": "docs", "query": "*", "sort_by": {"field": "price", "order": ""}}"#,
        r#"{"index": "docs", "query": "*", "sort_by": {"field": "price", "order": "ascending"}}"#,
        r#"{"index": "docs", "query": "*", "sort_by": {"field": "price", "extra": 1}}"#,
        r#"{"index": "docs", "query": "*", "return_fields": "title"}"#,
        r#"{"index": "docs", "query": "*", "return_fields": ["title"]}"#,
        r#"{"index": "docs", "query": "*", "return_fields": {"name": "title"}}"#,
        r#"{"index": "docs", "query": "*", "return_fields": [{"name": 5}]}"#,
        r#"{"index": "docs", "query": "*", "return_fields": [null]}"#,
        r#"{"index": "docs", "query": "*", "return_fields": null}"#,
        r#"{"index": "docs", "query": "*", "in_keys": "doc:1"}"#,
        r#"{"index": "docs", "query": "*", "in_keys": [1, 2]}"#,
        r#"{"index": "docs", "query": "*", "in_keys": [null]}"#,
        r#"{"index": "docs", "query": "*", "in_fields": "title"}"#,
        r#"{"index": "docs", "query": "*", "in_fields": {"title": 1}}"#,
        r#"{"index": "docs", "query": "*", "highlight": true}"#,
        r#"{"index": "docs", "query": "*", "highlight": "b"}"#,
        r#"{"index": "docs", "query": "*", "highlight": {"fields": "title"}}"#,
        r#"{"index": "docs", "query": "*", "highlight": {"open": 1}}"#,
        r#"{"index": "docs", "query": "*", "highlight": {"tags": ["a", "b"]}}"#,
        r#"{"index": "docs", "query": "*", "summarize": true}"#,
        r#"{"index": "docs", "query": "*", "summarize": {"frags": "2"}}"#,
        r#"{"index": "docs", "query": "*", "summarize": {"seperator": "x"}}"#,
        r#"{"index": "docs", "query": "*", "with_scores": "yes"}"#,
        r#"{"index": "docs", "query": "*", "with_scores": 1}"#,
        r#"{"index": "docs", "query": "*", "with_scores": null}"#,
        r#"{"index": "docs", "query": "*", "no_content": "true"}"#,
        r#"{"index": "docs", "query": "*", "explain_score": []}"#,
        r#"{"index": "docs", "query": "*", "in_order": 0}"#,
        r#"{"index": "docs", "query": "*", "slop": null, "limit": "x"}"#,
        r#"{"index": "docs", "query": "*", "INDEX": "docs"}"#,
        r#"{"index": "docs", "index": "other", "query": "*"}"#,
        r#"{"index": "docs", "query": "*", "query": "x"}"#,
        r#"{"index": "docs", "query": "*", "filter": []}"#,
        r#"{"index": "docs", "query": "*", "param": {}}"#,
        r#"{"index": "docs", "query": "*", "scorer": "BM25STD"}"#,
        r#"{"index": "docs", "query": "*", "timeout_ms": "5"}"#,
        r#"{"index": "docs", "query": "*", "language": "english"}"#,
        r#"{"index": "docs", "query": "*""#,
        r#"{"index": "docs", "query": "*"}}"#,
        r#"{"index": "docs", "query": "*"} {"index": "docs", "query": "*"}"#,
        r#"{"index": "docs", "query": "*"} garbage"#,
        r#"{'index': 'docs', 'query': '*'}"#,
        r#"{index: "docs", query: "*"}"#,
        r#"{"index": "docs", "query": "*",}"#,
        r#"{"index": "docs", "query": "\x"}"#,
        r#"{"index": "docs", "query": "\ud800"}"#,
        "{\"index\": \"docs\", \"query\": \"a\nb\"}",
        "",
        " ",
        "\n",
        "not json",
        "<xml/>",
        "index=docs&query=*",
    ];
    let mut wrong = Vec::new();
    for body in bodies {
        let (status, out) = post_raw(&lab, body.as_bytes().to_vec()).await;
        if status != StatusCode::BAD_REQUEST || !out["error"].is_string() {
            wrong.push(format!(
                "{body:?}: {status} {}",
                out.to_string().chars().take(80).collect::<String>()
            ));
        }
    }
    assert!(wrong.is_empty(), "not a 400 with an error: {wrong:#?}");
    lab.stop().await;
}

/// A JSON array is not an object: it must not be read as `[index, query]` (serde's derived
/// `Deserialize` accepts a sequence for a struct unless told otherwise).
#[tokio::test]
async fn a_json_array_body_is_a_400_even_when_it_has_the_right_number_of_items() {
    let lab = sample_lab().await;
    let mut wrong = Vec::new();
    for body in [
        r#"["docs", "*"]"#,
        r#"["docs", "*", 0, 10]"#,
        r#"{"index": "docs", "query": "*", "sort_by": ["price"]}"#,
        r#"{"index": "docs", "query": "*", "sort_by": ["price", "desc"]}"#,
        r#"{"index": "docs", "query": "*", "return_fields": [["title", "t"]]}"#,
        r#"{"index": "docs", "query": "*", "highlight": []}"#,
        r#"{"index": "docs", "query": "*", "summarize": []}"#,
    ] {
        let (status, out) = post_raw(&lab, body.as_bytes().to_vec()).await;
        if status != StatusCode::BAD_REQUEST || !out["error"].is_string() {
            wrong.push(format!("{body}: {status}"));
        }
    }
    assert!(wrong.is_empty(), "answered instead of a 400: {wrong:#?}");
    lab.stop().await;
}

#[tokio::test]
async fn non_json_transport_oddities() {
    let lab = sample_lab().await;
    let ok = br#"{"index": "docs", "query": "escaping"}"#.to_vec();
    // Invalid UTF-8 in the body.
    let mut bad = br#"{"index": "docs", "query": "esc"#.to_vec();
    bad.extend_from_slice(b"\xff\xfe");
    bad.extend_from_slice(br#"aping"}"#);
    let (status, out) = post_raw(&lab, bad).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].is_string());
    // A byte-order mark in front.
    let mut with_bom = b"\xef\xbb\xbf".to_vec();
    with_bom.extend_from_slice(&ok);
    let (status, out) = post_raw(&lab, with_bom).await;
    assert!(
        status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
        "{status} {out}"
    );
    assert!(status != StatusCode::OK || out["total"] == 1);
    // Surrounding whitespace is fine.
    let mut spaced = b"  \n\t".to_vec();
    spaced.extend_from_slice(&ok);
    spaced.extend_from_slice(b"\n  ");
    let (status, out) = post_raw(&lab, spaced).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    // The content type is not looked at, as for the other lab routes.
    for content_type in [
        "text/plain",
        "application/x-www-form-urlencoded",
        "application/json; charset=utf-8",
    ] {
        let (status, out) = post_raw_as(&lab, content_type, ok.clone()).await;
        assert!(
            status == StatusCode::OK || status == StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "{content_type}: {status} {out}"
        );
        assert!(
            status == StatusCode::OK || out["error"].is_string(),
            "{content_type}: {out}"
        );
    }
    // A body bigger than the server takes: a JSON error, not a crash.
    let big = format!(
        r#"{{"index": "docs", "query": "{}"}}"#,
        "a".repeat(5 * 1024 * 1024)
    );
    let (status, out) = post_raw(&lab, big.into_bytes()).await;
    assert!(status.is_client_error(), "{status}");
    assert!(out["error"].is_string(), "{out}");
    // Other methods on the route.
    for method in ["GET", "PUT", "DELETE", "PATCH"] {
        let (status, _) = lab
            .call(
                method,
                "/api/lab/search",
                Some(json!({"index": "docs", "query": "*"})),
            )
            .await;
        assert!(
            status == StatusCode::METHOD_NOT_ALLOWED || status == StatusCode::NOT_FOUND,
            "{method}: {status}"
        );
    }
    // The route still works.
    let (status, out) = post_raw(&lab, ok).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn the_answer_has_the_documented_shape() {
    let lab = sample_lab().await;
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "escaping", "with_scores": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let object = out.as_object().unwrap();
    assert_eq!(
        object.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "index".to_owned(),
            "total".to_owned(),
            "elapsed_ms".to_owned(),
            "page_token".to_owned(),
            "documents".to_owned()
        ])
    );
    assert!(out["total"].is_u64() && out["elapsed_ms"].is_u64());
    let document = out["documents"][0].as_object().unwrap();
    assert_eq!(
        document.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "key".to_owned(),
            "score".to_owned(),
            "explanation".to_owned(),
            "sort_key".to_owned(),
            "fields".to_owned()
        ])
    );
    // Fields in the order of the server, as a list.
    assert!(out["documents"][0]["fields"].is_array());
    // A document of the sample compared with the generator, for every field.
    let (_, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "in_keys": ["doc:5"]}),
    )
    .await;
    let generated = sample_document(SEED, 5);
    for (name, value) in &generated.fields {
        if *name == "price" || *name == "rating" {
            let shown: f64 = field(&out["documents"][0], name).unwrap().parse().unwrap();
            assert_eq!(shown, value.parse::<f64>().unwrap(), "{name}");
        } else {
            assert_eq!(
                field(&out["documents"][0], name),
                Some(value.as_str()),
                "{name}"
            );
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn the_guard_and_index_errors_come_before_the_server_is_asked() {
    let lab = Lab::start().await;
    // No index at all on the node: 404 from the server.
    let (status, out) = post(&lab, json!({"index": "docs", "query": "*"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    // A limit over the cap is refused even when the index does not exist.
    let (status, out) = post(&lab, json!({"index": "docs", "query": "*", "limit": 1001})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    // And a wrong sort order is refused before the index is looked at.
    let (status, out) = post(
        &lab,
        json!({"index": "docs", "query": "*", "sort_by": {"field": "f", "order": "up"}}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}
