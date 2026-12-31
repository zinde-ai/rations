//! Searches, aggregations and cursors that name a key prefix in place of an index, against an in-process
//! server: the server picks the index, and the answer names it.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

const SEARCH: &str = "/api/lab/search";
const AGGREGATE: &str = "/api/lab/aggregate";
const CURSORS: &str = "/api/lab/cursors";

/// Calls a route that must answer `status`.
async fn post(lab: &Lab, status: StatusCode, uri: &str, body: Value) -> Value {
    let (got, out) = lab.call("POST", uri, Some(body.clone())).await;
    assert_eq!(got, status, "{uri} {body}: {out}");
    out
}

/// The answer without the time it took and the id of its cursor, which differ from call to call.
fn steady(mut answer: Value) -> Value {
    let fields = answer.as_object_mut().unwrap();
    fields.remove("elapsed_ms");
    fields.remove("id");
    answer
}

/// The body with another way to say what it works on.
fn on(body: &Value, name: &str, value: &str) -> Value {
    let mut body = body.clone();
    body[name] = json!(value);
    body
}

/// Three movies in two indexes over `movies:`, `narrow` with the title and `wide` with the year and genre too.
async fn movies() -> Lab {
    let lab = Lab::start().await;
    let title = json!({"name": "title", "type": "text"});
    let year = json!({"name": "year", "type": "numeric", "sortable": true});
    let genre = json!({"name": "genre", "type": "tag"});
    for (name, fields) in [
        ("narrow", json!([title])),
        ("wide", json!([title, year, genre])),
    ] {
        let body = json!({"name": name, "prefixes": ["movies:"], "fields": fields});
        post(&lab, StatusCode::CREATED, "/api/lab/indexes", body).await;
    }
    for (key, title, year, genre) in [
        ("movies:1", "Red River", "1948", "western"),
        ("movies:2", "The Red Shoes", "1948", "drama"),
        ("movies:3", "Solaris", "1972", "drama"),
    ] {
        lab.hset(key, &[("title", title), ("year", year), ("genre", genre)])
            .await;
    }
    lab
}

#[tokio::test]
async fn calls_by_prefix_name_their_index() {
    let lab = movies().await;
    let by_genre = json!([
        {"load": {"fields": [{"name": "title"}]}},
        {"sort_by": {"keys": [{"field": "title"}]}},
        {"group_by": {"fields": ["genre"], "reducers": [{"function": "COUNT", "alias": "n"}]}},
        {"sort_by": {"keys": [{"field": "genre"}]}},
    ]);
    // The fields a call needs decide; the narrow index answers when it can.
    for (uri, body, index) in [
        (
            SEARCH,
            json!({"query": "red", "in_keys": ["movies:1"]}),
            "narrow",
        ),
        (
            SEARCH,
            json!({"query": "@year:[1948 1948]", "sort_by": {"field": "year"}, "with_sort_keys": true, "in_keys": ["movies:2"]}),
            "wide",
        ),
        (AGGREGATE, json!({"query": "*", "steps": by_genre}), "wide"),
        (CURSORS, json!({"query": "*", "steps": by_genre}), "wide"),
    ] {
        let picked = post(
            &lab,
            StatusCode::OK,
            uri,
            on(&body, "key_prefix", "movies:"),
        )
        .await;
        assert_eq!(picked["index"], index, "{uri} {body}: {picked}");
        let named = post(&lab, StatusCode::OK, uri, on(&body, "index", index)).await;
        assert_eq!(steady(picked), steady(named), "{uri} {body}");
    }

    // Each batch of a cursor names the index that the next one is read through.
    let body = json!({
        "key_prefix": "movies:", "query": "*", "count": 2,
        "steps": [{"load": {"fields": [{"name": "year"}]}}, {"sort_by": {"keys": [{"field": "year"}]}}],
    });
    let first = post(&lab, StatusCode::OK, CURSORS, body).await;
    assert_eq!(first["index"], "wide", "{first}");
    assert_eq!(first["rows"].as_array().unwrap().len(), 2);
    let next = json!({"index": first["index"], "id": first["id"]});
    let last = post(&lab, StatusCode::OK, "/api/lab/cursors/read", next).await;
    assert_eq!((&last["index"], &last["id"]), (&json!("wide"), &json!("0")));
    assert_eq!(last["rows"].as_array().unwrap().len(), 1, "{last}");

    // Pages by token go on in the same way.
    let mut body =
        json!({"key_prefix": "movies:", "query": "*", "limit": 2, "with_page_token": true});
    let first = post(&lab, StatusCode::OK, SEARCH, body.clone()).await;
    body["after"] = first["page_token"].clone();
    let second = post(&lab, StatusCode::OK, SEARCH, body).await;
    assert_eq!(second["index"], first["index"]);
    assert_eq!(second["documents"].as_array().unwrap().len(), 1, "{second}");

    // A named index is named too: the one an alias stands for.
    let alias = json!({"index": "wide"});
    post(&lab, StatusCode::OK, "/api/lab/aliases/films", alias).await;
    let body = json!({"index": "films", "query": "*"});
    let out = post(&lab, StatusCode::OK, SEARCH, body).await;
    assert_eq!(out["index"], "wide", "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_trace_picks_the_index_for_the_whole_pipeline() {
    let lab = Lab::start().await;
    // Both can run the first step, and the query finds other movies in each: they split the genres differently.
    for (name, separator, more) in [
        ("comma", ",", None),
        (
            "semicolon",
            ";",
            Some(json!({"name": "year", "type": "numeric"})),
        ),
    ] {
        let mut fields = vec![
            json!({"name": "title", "type": "text"}),
            json!({"name": "genre", "type": "tag", "separator": separator}),
        ];
        fields.extend(more);
        let body = json!({"name": name, "prefixes": ["movies:"], "fields": fields});
        post(&lab, StatusCode::CREATED, "/api/lab/indexes", body).await;
    }
    for (key, title, genre) in [
        ("movies:1", "Red River", "western;drama"),
        ("movies:2", "Solaris", "drama,space"),
    ] {
        lab.hset(key, &[("title", title), ("year", "1948"), ("genre", genre)])
            .await;
    }
    let steps = [
        json!({"load": {"fields": [{"name": "title"}]}}),
        json!({"group_by": {"fields": ["title", "year"], "reducers": [{"function": "COUNT", "alias": "n"}]}}),
    ];
    let body = json!({"query": "@genre:{drama}", "steps": steps[..1]});
    let alone = on(&body, "key_prefix", "movies:");
    let alone = post(&lab, StatusCode::OK, AGGREGATE, alone).await;
    assert_eq!(alone["index"], "comma", "{alone}");
    assert_eq!(alone["rows"][0][0]["value"], "Solaris", "{alone}");

    let body = json!({"query": "@genre:{drama}", "steps": steps, "trace": true});
    let picked = on(&body, "key_prefix", "movies:");
    let picked = post(&lab, StatusCode::OK, AGGREGATE, picked).await;
    assert_eq!(picked["index"], "semicolon", "{picked}");
    let first = &picked["stages"][0]["rows"];
    assert_eq!(first[0][0]["value"], "Red River", "{picked}");
    let named = on(&body, "index", "semicolon");
    let named = post(&lab, StatusCode::OK, AGGREGATE, named).await;
    assert_eq!(steady(picked), steady(named));
    lab.stop().await;
}

#[tokio::test]
async fn the_empty_prefix_stands_for_all_keys() {
    let lab = movies().await;
    let body = json!({"key_prefix": "", "query": "red"});
    for uri in [SEARCH, AGGREGATE, CURSORS] {
        post(&lab, StatusCode::NOT_FOUND, uri, body.clone()).await;
    }
    let fields = json!([{"name": "title", "type": "text"}]);
    let everything = json!({"name": "everything", "prefixes": [], "fields": fields});
    post(&lab, StatusCode::CREATED, "/api/lab/indexes", everything).await;
    lab.hset("songs:1", &[("title", "Red Red Wine")]).await;
    for uri in [SEARCH, AGGREGATE, CURSORS] {
        let out = post(&lab, StatusCode::OK, uri, body.clone()).await;
        assert_eq!(out["index"], "everything", "{uri}: {out}");
        let named = json!({"index": "everything", "query": "red"});
        let named = post(&lab, StatusCode::OK, uri, named).await;
        assert_eq!(steady(out), steady(named), "{uri}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn bad_targets_are_refused() {
    let lab = movies().await;
    for uri in [SEARCH, AGGREGATE, CURSORS] {
        for (target, text) in [
            (
                json!({"index": "wide", "key_prefix": "movies:"}),
                "InvalidArgument: give an index name or a key_prefix, not both",
            ),
            (
                json!({"index": "wide", "key_prefix": ""}),
                "InvalidArgument: give an index name or a key_prefix, not both",
            ),
            (
                json!({}),
                "InvalidArgument: an index name is required, or a key_prefix",
            ),
            (
                json!({"index": ""}),
                "InvalidArgument: an index name is required, or a key_prefix",
            ),
        ] {
            let mut body = target;
            body["query"] = json!("*");
            let out = post(&lab, StatusCode::BAD_REQUEST, uri, body.clone()).await;
            assert_eq!(out["error"], text, "{uri} {body}");
        }
        // What no index can answer is the server's word, as is a prefix without an index.
        let body = json!({"key_prefix": "movies:", "query": "@nope:{x}"});
        let out = post(&lab, StatusCode::BAD_REQUEST, uri, body).await;
        assert!(out["error"].as_str().unwrap().contains("nope"), "{out}");
        let body = json!({"key_prefix": "songs:", "query": "*"});
        post(&lab, StatusCode::NOT_FOUND, uri, body).await;
    }
    lab.stop().await;
}

#[tokio::test]
async fn the_priority_decides() {
    let lab = movies().await;
    let answered = |body: Value| {
        let lab = &lab;
        async move { post(lab, StatusCode::OK, SEARCH, body).await["index"].clone() }
    };
    let red = json!({"key_prefix": "movies:", "query": "red"});
    assert_eq!(answered(red.clone()).await, "narrow", "the fewest fields");
    let body = json!({
        "name": "zebra", "prefixes": ["movies:"], "priority": 7,
        "fields": [{"name": "title", "type": "text"}, {"name": "genre", "type": "tag"}],
    });
    post(&lab, StatusCode::CREATED, "/api/lab/indexes", body).await;
    assert_eq!(answered(red.clone()).await, "zebra", "the priority");
    // It decides only between indexes that can answer.
    let year = json!({"key_prefix": "movies:", "query": "@year:[1948 1948]"});
    assert_eq!(answered(year).await, "wide");

    for (name, priority) in [("zebra", 7), ("narrow", 0)] {
        let (_, out) = lab
            .call("GET", &format!("/api/lab/indexes/{name}"), None)
            .await;
        assert_eq!(out["priority"], priority, "{out}");
    }
    for priority in [json!(1.5), json!(2_147_483_648_u64), json!("1")] {
        let body =
            json!({"name": "bad", "prefixes": ["movies:"], "priority": priority, "fields": []});
        post(&lab, StatusCode::BAD_REQUEST, "/api/lab/indexes", body).await;
    }
    lab.stop().await;
}
