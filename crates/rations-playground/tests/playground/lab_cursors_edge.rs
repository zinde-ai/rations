//! Edge cases of the Search lab's aggregation cursor routes: batch sizes at and past the limits,
//! idle times and expiry, the open-cursor limit of an index, every odd form of an id, reads and
//! deletes naming the wrong index, dropped and re-created indexes, concurrent readers, several
//! cursors at once, the rows of all batches against the aggregate route, and bodies the routes
//! refuse.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::lab_support::sample::index_definition;
use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// A lab with the sample index `docs` and `count` sample documents.
async fn sample_lab(count: u64) -> Lab {
    Lab::with_documents(count).await
}

async fn write_docs(lab: &Lab, prefix: &str, count: u64) {
    lab.write_documents(prefix, 1, count).await;
}

/// The sample index definition under another name and prefix.
async fn second_index(lab: &Lab, name: &str, prefix: &str, count: u64) {
    let mut def = index_definition();
    def["name"] = json!(name);
    def["prefixes"] = json!([prefix]);
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(def)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    write_docs(lab, prefix, count).await;
}

/// The steps that list every document by its key: one distinct row each.
fn by_key() -> Value {
    json!([
        {"load": {"fields": [{"name": "__key"}, {"name": "title"}]}},
        {"sort_by": {"keys": [{"field": "__key"}], "max": 5000}}
    ])
}

fn open_body(count: u64) -> Value {
    json!({"index": "docs", "query": "*", "count": count, "steps": by_key()})
}

async fn open(lab: &Lab, body: Value) -> (StatusCode, Value) {
    lab.call("POST", "/api/lab/cursors", Some(body)).await
}

async fn open_ok(lab: &Lab, body: Value) -> Value {
    let (status, out) = open(lab, body).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out
}

async fn read_on(lab: &Lab, index: &str, id: &str, count: Option<u64>) -> (StatusCode, Value) {
    let mut body = json!({"index": index, "id": id});
    if let Some(count) = count {
        body["count"] = json!(count);
    }
    lab.call("POST", "/api/lab/cursors/read", Some(body)).await
}

async fn read(lab: &Lab, id: &str, count: Option<u64>) -> (StatusCode, Value) {
    read_on(lab, "docs", id, count).await
}

async fn read_ok(lab: &Lab, id: &str, count: Option<u64>) -> Value {
    let (status, out) = read(lab, id, count).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out
}

fn n_rows(out: &Value) -> usize {
    out["rows"].as_array().unwrap().len()
}

fn id_of(out: &Value) -> String {
    out["id"].as_str().expect("the id is a string").to_owned()
}

fn error_text(out: &Value) -> &str {
    out["error"]
        .as_str()
        .unwrap_or_else(|| panic!("no error in {out}"))
}

fn cell<'a>(row: &'a Value, name: &str) -> Option<&'a Value> {
    row.as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .map(|c| &c["value"])
}

/// The `__key` of each row of an answer.
fn keys(out: &Value) -> Vec<String> {
    out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| cell(row, "__key").unwrap().as_str().unwrap().to_owned())
        .collect()
}

/// Reads a cursor to its end by `count` rows a batch, giving every batch's rows' keys.
async fn drain(lab: &Lab, first: &Value, count: Option<u64>) -> Vec<String> {
    let mut all = keys(first);
    let mut id = id_of(first);
    while id != "0" {
        let out = read_ok(lab, &id, count).await;
        all.extend(keys(&out));
        id = id_of(&out);
    }
    all
}

fn delete_uri(index: &str, id: &str) -> String {
    format!("/api/lab/cursors/{index}/{id}")
}

// ---- batch sizes -------------------------------------------------------------------------

#[tokio::test]
async fn count_zero_is_not_a_crash_and_loses_no_row() {
    let lab = sample_lab(12).await;
    let (status, out) = open(&lab, open_body(0)).await;
    // Whatever the lab says (a 400 or the default batch), it says it as JSON and never hangs.
    assert!(
        status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
        "{status}: {out}"
    );
    if status == StatusCode::OK {
        let id = id_of(&out);
        let mut all = keys(&out);
        if id != "0" {
            all.extend(drain(&lab, &read_ok(&lab, &id, None).await, None).await);
        }
        assert_eq!(all.len(), 12, "no row lost or repeated: {out}");
    } else {
        assert!(error_text(&out).starts_with("InvalidArgument: "));
    }
    // A read with count 0: as many rows as before, or a 400; not an empty batch that never ends.
    let first = open_ok(&lab, open_body(5)).await;
    let (status, out) = read(&lab, &id_of(&first), Some(0)).await;
    assert!(
        status == StatusCode::BAD_REQUEST || (status == StatusCode::OK && n_rows(&out) > 0),
        "{status}: {out}"
    );
    lab.stop().await;
}

#[tokio::test]
async fn count_1000_and_1001_over_1001_documents() {
    let lab = sample_lab(1001).await;
    let (status, out) = open(&lab, open_body(1001)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(error_text(&out).contains("1000"), "{out}");

    let first = open_ok(&lab, open_body(1000)).await;
    assert_eq!(n_rows(&first), 1000);
    assert_ne!(id_of(&first), "0");
    assert_eq!(first["total"], 1001);
    assert_eq!(first["truncated"], false);
    let second = read_ok(&lab, &id_of(&first), None).await;
    assert_eq!(n_rows(&second), 1);
    assert_eq!(id_of(&second), "0");
    let mut all = keys(&first);
    all.extend(keys(&second));
    assert_eq!(all.iter().collect::<BTreeSet<_>>().len(), 1001);

    // A read can ask for more than the cursor's size, up to 1000, and not above.
    let first = open_ok(&lab, open_body(1)).await;
    let id = id_of(&first);
    let (status, out) = read(&lab, &id, Some(1001)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    // The refusal left the cursor alone.
    let big = read_ok(&lab, &id, Some(1000)).await;
    assert_eq!(n_rows(&big), 1000);
    // 1 + 1000 rows are all 1001, yet the last batch was full: only a short one ends a cursor.
    assert_ne!(id_of(&big), "0");
    let end = read_ok(&lab, &id_of(&big), None).await;
    assert_eq!((n_rows(&end), id_of(&end)), (0, "0".to_owned()));
    lab.stop().await;
}

#[tokio::test]
async fn a_batch_as_big_as_the_rows_ends_with_an_empty_one() {
    // The engine ends a cursor when a batch holds fewer rows than asked for.
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(12)).await;
    assert_eq!(n_rows(&first), 12);
    let id = id_of(&first);
    if id != "0" {
        let last = read_ok(&lab, &id, None).await;
        assert_eq!(n_rows(&last), 0);
        assert_eq!(id_of(&last), "0");
        let (status, _) = read(&lab, &id, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_result_is_one_empty_batch_without_a_cursor() {
    let lab = sample_lab(12).await;
    let mut body = open_body(5);
    body["query"] = json!("@title:zzzzqqqq");
    let out = open_ok(&lab, body).await;
    assert_eq!(n_rows(&out), 0);
    assert_eq!(out["id"], "0");
    // And an index of no documents.
    let lab2 = sample_lab(0).await;
    let out = open_ok(&lab2, open_body(5)).await;
    assert_eq!(n_rows(&out), 0);
    assert_eq!(out["id"], "0");
    lab.stop().await;
    lab2.stop().await;
}

// ---- idle times ---------------------------------------------------------------------------

#[tokio::test]
async fn an_idle_cursor_is_gone_after_its_max_idle() {
    let lab = sample_lab(12).await;
    let mut body = open_body(5);
    body["max_idle_ms"] = json!(50);
    let first = open_ok(&lab, body).await;
    let id = id_of(&first);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (status, out) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert!(error_text(&out).starts_with("NotFound: "), "{out}");
    // And a delete of it is a 404, too.
    let (status, out) = lab.call("DELETE", &delete_uri("docs", &id), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn every_read_renews_the_idle_time() {
    let lab = sample_lab(12).await;
    let mut body = open_body(1);
    body["max_idle_ms"] = json!(600);
    let first = open_ok(&lab, body).await;
    let id = id_of(&first);
    // Five reads 300 ms apart: 1.5 s in all, which is more than the idle time, yet no gap is.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        read_ok(&lab, &id, None).await;
    }
    lab.stop().await;
}

#[tokio::test]
async fn max_idle_zero_does_not_keep_a_cursor_forever() {
    let lab = sample_lab(12).await;
    let mut body = open_body(5);
    body["max_idle_ms"] = json!(0);
    let (status, out) = open(&lab, body).await;
    assert!(
        status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
        "{status}: {out}"
    );
    if status == StatusCode::OK {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (status, out) = read(&lab, &id_of(&out), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_huge_max_idle_is_capped_by_the_server_not_refused() {
    let lab = sample_lab(12).await;
    let mut body = open_body(5);
    body["max_idle_ms"] = json!(u32::MAX);
    let first = open_ok(&lab, body).await;
    read_ok(&lab, &id_of(&first), None).await;
    lab.stop().await;
}

#[tokio::test]
async fn max_idle_of_the_wrong_type_or_range_is_400() {
    let lab = sample_lab(12).await;
    for value in [
        json!(u64::from(u32::MAX) + 1),
        json!(-1),
        json!(1.5),
        json!("100"),
        json!(true),
        json!([1]),
        json!({}),
    ] {
        let mut body = open_body(5);
        body["max_idle_ms"] = value.clone();
        let (status, out) = open(&lab, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{value}: {out}");
        assert!(out["error"].is_string(), "{out}");
    }
    // null is the same as absent.
    let mut body = open_body(5);
    body["max_idle_ms"] = Value::Null;
    open_ok(&lab, body).await;
    lab.stop().await;
}

// ---- the limit of open cursors --------------------------------------------------------------

#[tokio::test]
async fn an_index_has_at_most_128_open_cursors() {
    let lab = sample_lab(12).await;
    second_index(&lab, "other", "other:", 12).await;
    let mut ids = Vec::new();
    for _ in 0..128 {
        ids.push(id_of(&open_ok(&lab, open_body(1)).await));
    }
    let unique: BTreeSet<_> = ids.iter().collect();
    assert_eq!(unique.len(), 128, "ids are distinct");

    let (status, out) = open(&lab, open_body(1)).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{out}");
    let text = error_text(&out);
    assert!(text.starts_with("ResourceExhausted: "), "{text}");
    assert!(text.len() > "ResourceExhausted: ".len(), "{text}");

    // The limit is the index's: another index still opens cursors.
    let mut other = open_body(1);
    other["index"] = json!("other");
    open_ok(&lab, other).await;

    // A read to the end frees a place, and so does a delete.
    let (status, out) = lab.call("DELETE", &delete_uri("docs", &ids[0]), None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let again = open_ok(&lab, open_body(1)).await;
    let (status, _) = open(&lab, open_body(1)).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    drain(&lab, &again, Some(1000)).await;
    open_ok(&lab, open_body(1)).await;
    lab.stop().await;
}

#[tokio::test]
async fn idle_cursors_make_room_under_the_limit() {
    let lab = sample_lab(12).await;
    let mut body = open_body(1);
    body["max_idle_ms"] = json!(30);
    for _ in 0..128 {
        open_ok(&lab, body.clone()).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    open_ok(&lab, open_body(1)).await;
    lab.stop().await;
}

#[tokio::test]
async fn failed_opens_do_not_keep_a_place() {
    let lab = sample_lab(12).await;
    let mut bad = open_body(1);
    bad["steps"] = json!([{"filter": "@@@"}]);
    for _ in 0..140 {
        let (status, out) = open(&lab, bad.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    }
    // Opens that end at once (one batch) keep none either.
    for _ in 0..140 {
        let out = open_ok(&lab, open_body(100)).await;
        assert_eq!(out["id"], "0");
    }
    open_ok(&lab, open_body(1)).await;
    lab.stop().await;
}

// ---- ids ---------------------------------------------------------------------------------

#[tokio::test]
async fn every_odd_form_of_an_id() {
    let lab = sample_lab(12).await;
    // Refused by the playground: a 400 before any call.
    // One list split on `|`, since the empty id is among them.
    let refused = "|-1|-0|+1| 1|1 |1\n|1_000|0x1|1e2|1.0|٣|１２|9223372036854775808|\
        18446744073709551615|18446744073709551616|99999999999999999999999999999999";
    for id in refused.split('|') {
        let (status, out) = read(&lab, id, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{id:?}: {out}");
        assert!(error_text(&out).starts_with("InvalidArgument: "), "{id:?}");
    }
    // Digits that fit: the call reaches the server, which has no such cursor.
    let absent = "0 00 000000000000000000000001 1 2147483648 4294967296 9007199254740992 9223372036854775807";
    for id in absent.split(' ') {
        let (status, out) = read(&lab, id, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id:?}: {out}");
        assert!(error_text(&out).starts_with("NotFound: "), "{id:?}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_id_with_leading_zeros_names_the_same_cursor() {
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(5)).await;
    let id = id_of(&first);
    let padded = format!("000{id}");
    let out = read_ok(&lab, &padded, None).await;
    assert_eq!(out["id"], id, "the id comes back in its plain form");
    lab.stop().await;
}

#[tokio::test]
async fn ids_in_paths_follow_the_same_rules() {
    let lab = sample_lab(12).await;
    for (id, status) in [
        ("%2D1", StatusCode::BAD_REQUEST),
        ("%2B1", StatusCode::BAD_REQUEST),
        ("%201", StatusCode::BAD_REQUEST),
        ("1%20", StatusCode::BAD_REQUEST),
        ("%D9%A3", StatusCode::BAD_REQUEST),
        ("%EF%BC%91", StatusCode::BAD_REQUEST),
        ("%FF", StatusCode::BAD_REQUEST),
        ("0x1", StatusCode::BAD_REQUEST),
        ("00", StatusCode::NOT_FOUND),
        ("0", StatusCode::NOT_FOUND),
        ("9223372036854775807", StatusCode::NOT_FOUND),
        ("9223372036854775808", StatusCode::BAD_REQUEST),
    ] {
        let (code, out) = lab.call("DELETE", &delete_uri("docs", id), None).await;
        assert_eq!(code, status, "{id}: {out}");
        assert!(out["error"].is_string(), "{id}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_id_that_is_not_a_string_is_400() {
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(5)).await;
    let n: i64 = id_of(&first).parse().unwrap();
    for id in [
        json!(n),
        json!(n as f64),
        json!(0),
        json!(-1),
        json!(true),
        json!(null),
        json!([id_of(&first)]),
        json!({"id": id_of(&first)}),
    ] {
        let (status, out) = lab
            .call(
                "POST",
                "/api/lab/cursors/read",
                Some(json!({"index": "docs", "id": id})),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{id}: {out}");
        assert!(out["error"].is_string(), "{id}");
    }
    // None of those touched the cursor.
    read_ok(&lab, &id_of(&first), None).await;
    lab.stop().await;
}

// ---- the wrong index ---------------------------------------------------------------------

#[tokio::test]
async fn a_read_on_an_index_that_does_not_exist_is_404_and_leaves_the_cursor() {
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(5)).await;
    let id = id_of(&first);
    for index in ["nope", "DOCS", "docs ", "Ünï/cödé"] {
        let (status, out) = read_on(&lab, index, &id, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{index:?}: {out}");
        assert!(error_text(&out).starts_with("NotFound: "), "{out}");
    }
    assert_eq!(drain(&lab, &first, None).await.len(), 12);
    lab.stop().await;
}

#[tokio::test]
async fn a_read_on_another_index_does_not_take_the_cursors_rows() {
    let lab = sample_lab(12).await;
    second_index(&lab, "other", "other:", 12).await;
    let first = open_ok(&lab, open_body(5)).await;
    let id = id_of(&first);
    let (status, out) = read_on(&lab, "other", &id, None).await;
    assert!(
        status.is_client_error(),
        "the cursor of `docs` read through `other` gave {status}: {out}"
    );
    assert!(error_text(&out).contains("'docs'"), "{out}");
    let all = drain(&lab, &first, None).await;
    assert_eq!(all.len(), 12);
    lab.stop().await;
}

#[tokio::test]
async fn delete_with_another_index_does_not_free_the_cursor() {
    let lab = sample_lab(12).await;
    second_index(&lab, "other", "other:", 12).await;
    let first = open_ok(&lab, open_body(5)).await;
    let id = id_of(&first);
    let (status, out) = lab.call("DELETE", &delete_uri("other", &id), None).await;
    assert!(
        status.is_client_error(),
        "deleting through `other` gave {status}: {out}"
    );
    assert!(error_text(&out).contains("'docs'"), "{out}");
    let (status, out) = lab.call("DELETE", &delete_uri("nope", &id), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert_eq!(drain(&lab, &first, None).await.len(), 12);
    lab.stop().await;
}

#[tokio::test]
async fn an_alias_reads_and_deletes_the_cursor_of_its_index() {
    let lab = sample_lab(12).await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/docs_alias",
            Some(json!({"index": "docs"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let mut body = open_body(5);
    body["index"] = json!("docs_alias");
    let first = open_ok(&lab, body).await;
    let id = id_of(&first);
    let by_alias = read_on(&lab, "docs_alias", &id, Some(2)).await;
    assert_eq!(by_alias.0, StatusCode::OK, "{}", by_alias.1);
    let by_name = read_ok(&lab, &id, Some(2)).await;
    assert_ne!(keys(&by_alias.1), keys(&by_name));
    let (status, out) = lab
        .call("DELETE", &delete_uri("docs_alias", &id), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, _) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    lab.stop().await;
}

#[tokio::test]
async fn percent_encoded_index_names_reach_the_server_decoded() {
    let lab = sample_lab(12).await;
    // An index name with `/` cannot be a plain path part; the encoded one is one part, and the
    // server's answer is about the name it was given.
    for (encoded, decoded) in [
        ("a%2Fb", "a/b"),
        ("%2F", "/"),
        ("a%2Fb%2Fc", "a/b/c"),
        ("%C3%9Cn%C3%AFc%C3%B6d%C3%A9", "Ünïcödé"),
        ("with%20space", "with space"),
        ("100%25", "100%"),
        ("a%3Fb%23c", "a?b#c"),
    ] {
        let (status, out) = lab.call("DELETE", &delete_uri(encoded, "123"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{encoded}: {out}");
        let text = error_text(&out);
        assert!(text.starts_with("NotFound: "), "{encoded}: {text}");
        assert!(
            text.contains(decoded),
            "{encoded}: the text should name {decoded:?}: {text}"
        );
    }
    // An index named with a slash, made behind the lab's back, is reached by its encoded name.
    let mut client = lab.client().await;
    let made = client
        .create_index(pb::CreateIndexRequest {
            name: "a/b".into(),
            prefixes: vec!["slash:".into()],
            fields: vec![pb::IndexField {
                name: "title".into(),
                r#type: pb::IndexFieldType::Text as i32,
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
    if made.is_ok() {
        lab.hset("slash:1", &[("title", "one")]).await;
        lab.hset("slash:2", &[("title", "two")]).await;
        let (status, first) = open(
            &lab,
            json!({"index": "a/b", "query": "*", "count": 1,
                   "steps": [{"load": {"fields": [{"name": "title"}]}}]}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{first}");
        let id = id_of(&first);
        assert_ne!(id, "0");
        let (status, out) = lab.call("DELETE", &delete_uri("a%2Fb", &id), None).await;
        assert_eq!(status, StatusCode::OK, "{out}");
        let (status, out) = read_on(&lab, "a/b", &id, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn delete_paths_with_the_wrong_shape_are_not_deletes() {
    let lab = sample_lab(12).await;
    for uri in [
        "/api/lab/cursors/docs",
        "/api/lab/cursors/docs/",
        "/api/lab/cursors//1",
        "/api/lab/cursors/docs/1/extra",
        "/api/lab/cursors",
    ] {
        let (status, out) = lab.call("DELETE", uri, None).await;
        assert!(
            status.is_client_error() && status != StatusCode::OK,
            "{uri}: {status} {out}"
        );
    }
    for method in ["GET", "PUT", "PATCH"] {
        let (status, _) = lab.call(method, "/api/lab/cursors", None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        let (status, _) = lab.call(method, "/api/lab/cursors/read", None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
    }
    let (status, _) = lab.call("POST", "/api/lab/cursors/docs/1", None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    lab.stop().await;
}

// ---- indexes dropped and made again -------------------------------------------------------

#[tokio::test]
async fn a_cursor_of_a_dropped_index_is_not_read_after_the_index_is_made_again() {
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(5)).await;
    let id = id_of(&first);
    let (status, out) = lab.call("DELETE", "/api/lab/indexes/docs", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, out) = lab
        .call("POST", "/api/lab/indexes", Some(index_definition()))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (status, out) = read(&lab, &id, None).await;
    assert!(
        status.is_client_error(),
        "an old cursor read through a new index gave {status}: {out}"
    );
    assert!(out["error"].is_string(), "{out}");
    // The new index has no cursor of its own to see.
    let (status, out) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_dropped_index_frees_its_places_under_the_limit() {
    let lab = sample_lab(12).await;
    for _ in 0..128 {
        open_ok(&lab, open_body(1)).await;
    }
    let (status, out) = lab.call("DELETE", "/api/lab/indexes/docs", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, out) = lab
        .call("POST", "/api/lab/indexes", Some(index_definition()))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (status, out) = open(&lab, open_body(1)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    lab.stop().await;
}

// ---- the documents change under a cursor ----------------------------------------------------

#[tokio::test]
async fn a_cursor_keeps_the_rows_it_made_when_documents_go_or_expire() {
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(3)).await;
    // Delete every document behind the lab's back.
    let mut client = lab.client().await;
    for n in 0..12 {
        client
            .delete_keys(pb::KeysRequest {
                keys: vec![format!("doc:{n}")],
            })
            .await
            .unwrap();
    }
    let all = drain(&lab, &first, None).await;
    assert_eq!(all.len(), 12, "the rows were made when the cursor opened");
    assert_eq!(all.iter().collect::<BTreeSet<_>>().len(), 12);
    // A new cursor sees none.
    let none = open_ok(&lab, open_body(3)).await;
    assert_eq!(n_rows(&none), 0);
    lab.stop().await;
}

// ---- the rows ---------------------------------------------------------------------------

#[tokio::test]
async fn batches_together_are_the_rows_of_the_aggregate_route() {
    let lab = sample_lab(250).await;
    let (status, plain) = lab
        .call(
            "POST",
            "/api/lab/aggregate",
            Some(json!({"index": "docs", "query": "*", "steps": by_key(), "row_limit": 1000})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{plain}");
    let plain_rows = plain["rows"].as_array().unwrap().clone();
    assert_eq!(plain_rows.len(), 250);
    for count in [1u64, 7, 100, 249, 250, 251, 1000] {
        let first = open_ok(&lab, open_body(count)).await;
        assert_eq!(first["total"], plain["total"], "count {count}");
        let mut rows = first["rows"].as_array().unwrap().clone();
        let mut id = id_of(&first);
        let mut batches = 1;
        while id != "0" {
            let out = read_ok(&lab, &id, None).await;
            assert_eq!(out["total"], 0);
            assert!(n_rows(&out) as u64 <= count);
            rows.extend(out["rows"].as_array().unwrap().clone());
            id = id_of(&out);
            batches += 1;
        }
        assert_eq!(rows, plain_rows, "count {count}: {batches} batches");
    }
    lab.stop().await;
}

#[tokio::test]
async fn grouped_rows_and_scores_come_through_a_cursor() {
    let lab = sample_lab(60).await;
    let steps = json!([
        {"group_by": {"fields": ["tags"], "reducers": [{"function": "COUNT", "alias": "n"}]}},
        {"sort_by": {"keys": [{"field": "tags"}], "max": 5000}}
    ]);
    let (status, plain) = lab
        .call(
            "POST",
            "/api/lab/aggregate",
            Some(json!({"index": "docs", "query": "*", "steps": steps, "row_limit": 1000})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{plain}");
    let groups = plain["rows"].as_array().unwrap().len();
    assert!(groups > 3, "{plain}");
    let first = open_ok(
        &lab,
        json!({"index": "docs", "query": "*", "count": 3, "steps": steps}),
    )
    .await;
    assert_eq!(first["total"], plain["total"]);
    let mut rows = first["rows"].as_array().unwrap().clone();
    let mut id = id_of(&first);
    while id != "0" {
        let out = read_ok(&lab, &id, None).await;
        rows.extend(out["rows"].as_array().unwrap().clone());
        id = id_of(&out);
    }
    assert_eq!(&rows, plain["rows"].as_array().unwrap());

    // add_scores starts every row with `__score`.
    let mut body = open_body(5);
    body["add_scores"] = json!(true);
    let out = open_ok(&lab, body).await;
    for row in out["rows"].as_array().unwrap() {
        assert_eq!(row[0]["name"], "__score", "{row}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn unicode_values_survive_the_batches() {
    let lab = Lab::start().await;
    let mut def = index_definition();
    def["prefixes"] = json!(["u:"]);
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(def)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let titles = [
        "日本語",
        "Ünïcödé",
        "emoji 🍞🥖",
        "عربى",
        "plain",
        "a\u{0}b",
    ];
    for (n, title) in titles.iter().enumerate() {
        lab.hset(&format!("u:{n}"), &[("title", title), ("price", "1")])
            .await;
    }
    let first = open_ok(
        &lab,
        json!({"index": "docs", "query": "*", "count": 2,
               "steps": [{"load": {"fields": [{"name": "__key"}, {"name": "title"}]}},
                         {"sort_by": {"keys": [{"field": "__key"}], "max": 100}}]}),
    )
    .await;
    let mut got = Vec::new();
    let mut batch = first;
    loop {
        for row in batch["rows"].as_array().unwrap() {
            got.push(cell(row, "title").unwrap().as_str().unwrap().to_owned());
        }
        let id = id_of(&batch);
        if id == "0" {
            break;
        }
        batch = read_ok(&lab, &id, None).await;
    }
    let mut want: Vec<String> = titles.iter().map(|t| (*t).to_owned()).collect();
    got.sort();
    want.sort();
    assert_eq!(got, want);
    lab.stop().await;
}

// ---- concurrency ------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_reads_of_one_cursor_lose_and_repeat_no_row() {
    let lab = Arc::new(sample_lab(200).await);
    let first = open_ok(&lab, open_body(3)).await;
    let id = id_of(&first);
    let mut tasks = Vec::new();
    for worker in 0..16 {
        let lab = Arc::clone(&lab);
        let id = id.clone();
        tasks.push(tokio::spawn(async move {
            let mut mine = Vec::new();
            let mut statuses = Vec::new();
            loop {
                let count = 1 + (worker % 5) as u64;
                let (status, out) = read(&lab, &id, Some(count)).await;
                statuses.push(status);
                if status != StatusCode::OK {
                    // Another worker took the last batch: the cursor is gone.
                    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
                    break;
                }
                mine.extend(keys(&out));
                if out["id"] == "0" {
                    break;
                }
            }
            mine
        }));
    }
    let mut all = keys(&first);
    for task in tasks {
        all.extend(task.await.unwrap());
    }
    assert_eq!(all.len(), 200, "no row lost or repeated");
    assert_eq!(all.iter().collect::<BTreeSet<_>>().len(), 200);
    let (status, _) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Arc::try_unwrap(lab).ok().unwrap().stop().await;
}

#[tokio::test]
async fn deletes_racing_reads_end_in_not_found_never_a_5xx() {
    let lab = Arc::new(sample_lab(100).await);
    let first = open_ok(&lab, open_body(1)).await;
    let id = id_of(&first);
    let mut tasks = Vec::new();
    for worker in 0..12 {
        let lab = Arc::clone(&lab);
        let id = id.clone();
        tasks.push(tokio::spawn(async move {
            let mut out = Vec::new();
            for _ in 0..10 {
                let (status, body) = if worker % 3 == 0 {
                    lab.call("DELETE", &delete_uri("docs", &id), None).await
                } else {
                    read(&lab, &id, None).await
                };
                out.push((status, body));
            }
            out
        }));
    }
    let mut deletes_ok = 0;
    for task in tasks {
        for (status, body) in task.await.unwrap() {
            assert!(
                status == StatusCode::OK || status == StatusCode::NOT_FOUND,
                "{status}: {body}"
            );
            if status == StatusCode::OK && body == json!({}) {
                deletes_ok += 1;
            }
        }
    }
    assert_eq!(deletes_ok, 1, "a cursor is deleted once");
    Arc::try_unwrap(lab).ok().unwrap().stop().await;
}

#[tokio::test]
async fn several_cursors_at_once_each_see_every_row_in_order() {
    let lab = Arc::new(sample_lab(120).await);
    let mut tasks = Vec::new();
    for n in 1..=10u64 {
        let lab = Arc::clone(&lab);
        tasks.push(tokio::spawn(async move {
            let first = open_ok(&lab, open_body(n * 3)).await;
            // Interleave with the others.
            let mut all = keys(&first);
            let mut id = id_of(&first);
            while id != "0" {
                tokio::task::yield_now().await;
                let out = read_ok(&lab, &id, None).await;
                all.extend(keys(&out));
                id = id_of(&out);
            }
            all
        }));
    }
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    for all in &results {
        assert_eq!(all, &results[0]);
        assert_eq!(all.len(), 120);
    }
    Arc::try_unwrap(lab).ok().unwrap().stop().await;
}

// ---- bodies that are refused --------------------------------------------------------------

#[tokio::test]
async fn names_the_open_route_does_not_take_are_400() {
    let lab = sample_lab(12).await;
    for (name, value) in [
        ("trace", json!(true)),
        ("trace", json!(false)),
        ("trace", json!(null)),
        ("row_limit", json!(5)),
        ("row_limit", json!(0)),
        ("row_limit", json!(null)),
        ("param", json!({})),
        ("scorer", json!("BM25STD")),
        ("language", json!("english")),
        ("timeout_ms", json!(10)),
        ("id", json!("1")),
        ("Count", json!(5)),
        ("max_idle", json!(5)),
        ("maxidle", json!(5)),
        ("withcursor", json!(true)),
    ] {
        let mut body = open_body(5);
        body[name] = value.clone();
        let (status, out) = open(&lab, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}={value}: {out}");
        assert!(out["error"].is_string(), "{out}");
        assert!(error_text(&out).contains(name), "{name}: {out}");
    }
    // A name of a step the route does not know.
    let mut body = open_body(5);
    body["steps"] = json!([{"load": {"all": true, "trace": true}}]);
    let (status, out) = open(&lab, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn the_read_route_takes_only_index_id_and_count() {
    let lab = sample_lab(12).await;
    let first = open_ok(&lab, open_body(3)).await;
    let id = id_of(&first);
    for (name, value) in [
        ("steps", json!([])),
        ("query", json!("*")),
        ("trace", json!(false)),
        ("row_limit", json!(5)),
        ("max_idle_ms", json!(5)),
        ("Index", json!("docs")),
    ] {
        let mut body = json!({"index": "docs", "id": id});
        body[name] = value.clone();
        let (status, out) = lab.call("POST", "/api/lab/cursors/read", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {out}");
    }
    // The same name twice in a body is refused, not resolved to one of them.
    let raw = format!(r#"{{"index":"docs","id":"{id}","id":"1"}}"#);
    let (status, out) = lab
        .request(
            "POST",
            "/api/lab/cursors/read",
            &[("x-playground", "1"), ("content-type", "application/json")],
            Some(raw),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let raw = r#"{"index":"docs","query":"*","query":"x"}"#.to_owned();
    let (status, out) = lab
        .request(
            "POST",
            "/api/lab/cursors",
            &[("x-playground", "1"), ("content-type", "application/json")],
            Some(raw),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    // None of that touched the cursor.
    assert_eq!(drain(&lab, &first, None).await.len(), 12);
    lab.stop().await;
}

#[tokio::test]
async fn bodies_that_are_not_objects_are_400() {
    let lab = sample_lab(12).await;
    let h = [("x-playground", "1"), ("content-type", "application/json")];
    for raw in [
        "[]",
        r#"["docs","1"]"#,
        r#"["docs","*"]"#,
        r#"[["docs"],"1"]"#,
        "null",
        "1",
        r#""docs""#,
        "true",
        "{",
        "{}{}",
        r#"{"index":"docs","id":"1"} x"#,
        "",
        "\u{feff}{}",
    ] {
        for uri in ["/api/lab/cursors", "/api/lab/cursors/read"] {
            let (status, out) = lab.request("POST", uri, &h, Some(raw.to_owned())).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {raw:?}: {out}");
            assert!(out["error"].is_string(), "{out}");
        }
    }
    let (status, out) = lab
        .request_bytes("POST", "/api/lab/cursors/read", &h, vec![0xff, 0xfe, b'{'])
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}
