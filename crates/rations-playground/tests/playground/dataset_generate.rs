//! The routes that write sample rows for an index of any fields, against an in-process server.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::lab_support::Lab;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rations_playground::data::{self, DataService};
use rations_playground::dataset::example::EXAMPLES;
use rations_playground::dataset::generate::Rows;
use rations_playground::lab::index::FieldJson;
use rations_playground::system_clock;
use rations_server::pb;
use serde_json::{json, Value};
use tower::ServiceExt;

const LOAD: &str = "/api/datasets/generate/load";
const CHURN: &str = "/api/datasets/generate/churn";
const PREVIEW: &str = "/api/datasets/generate/preview";

/// Calls a route that must answer `status`.
async fn post(lab: &Lab, status: StatusCode, uri: &str, body: Value) -> Value {
    let (got, out) = lab.call("POST", uri, Some(body.clone())).await;
    assert_eq!(got, status, "{uri} {body}: {out}");
    out
}

async fn make(lab: &Lab, name: &str, prefixes: Value, fields: Value) {
    let body = json!({"name": name, "prefixes": prefixes, "fields": fields});
    post(lab, StatusCode::CREATED, "/api/lab/indexes", body).await;
}

/// Every key with its fields as text, read behind the playground's back.
async fn hashes(lab: &Lab) -> BTreeMap<String, BTreeMap<String, String>> {
    let mut client = lab.client().await;
    let request = pb::ListKeysRequest {
        pattern: "*".into(),
    };
    let keys = client.list_keys(request).await.unwrap().into_inner().keys;
    let mut out = BTreeMap::new();
    for key in keys {
        let request = pb::HashKeyRequest { key: key.clone() };
        let reply = client.hash_get_all(request).await.unwrap().into_inner();
        let fields = reply.fields.into_iter();
        let fields = fields.map(|f| (f.name, String::from_utf8(f.value).unwrap()));
        out.insert(key, fields.collect());
    }
    out
}

async fn num_docs(lab: &Lab, index: &str) -> Value {
    let uri = format!("/api/lab/indexes/{index}");
    let (status, out) = lab.call("GET", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out["num_docs"].clone()
}

#[tokio::test]
async fn generated_rows_hold_only_the_fields_of_the_index() {
    let lab = Lab::start().await;
    make(
        &lab,
        "shop",
        json!(["shop:"]),
        json!([
            {"name": "title", "type": "text", "alias": "t"},
            {"name": "city", "type": "tag", "separator": ";"},
            {"name": "mood", "type": "tag", "separator": "a", "index_empty": true},
            {"name": "unit_price", "type": "numeric", "sortable": true},
            {"name": "code", "type": "numeric"},
            {"name": "note", "type": "text", "no_index": true, "sortable": true},
        ]),
    )
    .await;
    let mut names = BTreeSet::from(["title", "city", "mood", "unit_price", "code", "note"]);
    // The one prefix of the index is taken when the body names none.
    let job = post(
        &lab,
        StatusCode::OK,
        LOAD,
        json!({"index": "shop", "count": 300}),
    )
    .await;
    assert_eq!(job["state"], "done", "{job}");
    assert_eq!((&job["done"], &job["rejected"]), (&json!(300), &json!(0)));
    assert_eq!(
        num_docs(&lab, "shop").await,
        300,
        "every row is in the index"
    );
    let rows = hashes(&lab).await;
    assert_eq!(rows.len(), 300);
    for (key, row) in &rows {
        assert!(key.starts_with("shop:"));
        let got: BTreeSet<&str> = row.keys().map(String::as_str).collect();
        assert_eq!(got, names, "{key}");
    }
    let city = &rows["shop:0"]["city"];
    for query in [
        "@t:index".to_owned(),
        format!("@city:{{{city}}}"),
        "@unit_price:[1 100]".to_owned(),
    ] {
        let body = json!({"index": "shop", "query": query});
        let found = post(&lab, StatusCode::OK, "/api/lab/search", body).await;
        let total = found["total"].as_u64().unwrap();
        assert!((1..300).contains(&total), "{query} finds {total}");
    }

    // A field that was added a moment ago is in the rows.
    let body = json!({"fields": [{"name": "brand", "type": "tag"}]});
    post(&lab, StatusCode::OK, "/api/lab/indexes/shop/fields", body).await;
    post(
        &lab,
        StatusCode::OK,
        LOAD,
        json!({"index": "shop", "count": 1}),
    )
    .await;
    names.insert("brand");
    let row = hashes(&lab).await.remove("shop:300").unwrap();
    assert_eq!(
        row.keys().map(String::as_str).collect::<BTreeSet<_>>(),
        names
    );
    lab.stop().await;
}

#[tokio::test]
async fn a_preview_writes_nothing() {
    let lab = Lab::start().await;
    make(
        &lab,
        "one",
        json!(["one:"]),
        json!([{"name": "title", "type": "text"}]),
    )
    .await;
    let body = json!({"index": "one", "seed": 7});
    let shown = post(&lab, StatusCode::OK, PREVIEW, body.clone()).await;
    let rows = shown["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    for row in rows {
        assert_eq!(row.as_object().unwrap().len(), 1);
        assert!(!row["title"].as_str().unwrap().is_empty());
    }
    assert_eq!(post(&lab, StatusCode::OK, PREVIEW, body).await, shown);
    assert!(hashes(&lab).await.is_empty());

    // They are the rows that a load of the same seed writes first.
    let body = json!({"index": "one", "seed": 7, "count": 5});
    post(&lab, StatusCode::OK, LOAD, body).await;
    let written: Vec<Value> = hashes(&lab).await.into_values().map(|r| json!(r)).collect();
    assert_eq!(&written, rows);
    lab.stop().await;
}

#[tokio::test]
async fn generated_rows_never_overwrite() {
    let lab = Lab::start().await;
    let fields = json!([{"name": "title", "type": "text"}]);
    make(&lab, "all", json!([]), fields).await;
    for key in ["a:3", "a:7", "a:007", "a:x", "a:12b", "b:99"] {
        lab.hset(key, &[("title", key), ("mine", "yes")]).await;
    }
    let before = hashes(&lab).await;
    let body = json!({"index": "all", "prefix": "a:", "count": 4});
    for first in [8, 12] {
        post(&lab, StatusCode::OK, LOAD, body.clone()).await;
        let now = hashes(&lab).await;
        for n in first..first + 4 {
            assert_eq!(now[&format!("a:{n}")].len(), 1, "a:{n}");
        }
        assert!(before.iter().all(|(key, row)| now[key] == *row));
        assert_eq!(now.len(), before.len() + first - 4);
    }
    // Nothing is left after the highest number there is.
    let last = format!("z:{}", u64::MAX);
    lab.hset(&last, &[("title", "last")]).await;
    let body = json!({"index": "all", "prefix": "z:", "count": 1});
    post(&lab, StatusCode::CONFLICT, LOAD, body).await;
    // The refused call does not keep the next one out.
    let body = json!({"index": "all", "prefix": "y:", "count": 1});
    post(&lab, StatusCode::OK, LOAD, body).await;
    lab.stop().await;
}

#[tokio::test]
async fn bad_targets_are_refused() {
    let lab = Lab::start().await;
    let fields = json!([{"name": "title", "type": "text"}]);
    make(&lab, "one", json!(["one:"]), fields.clone()).await;
    make(&lab, "two", json!(["a:", "b:"]), fields.clone()).await;
    make(&lab, "all", json!([]), fields).await;

    for uri in [LOAD, PREVIEW, CHURN] {
        let out = post(&lab, StatusCode::NOT_FOUND, uri, json!({"index": "gone"})).await;
        assert!(out["error"].as_str().unwrap().contains("gone"), "{out}");
        post(&lab, StatusCode::BAD_REQUEST, uri, json!({})).await;
        let body = json!({"index": "one", "sede": 1});
        post(&lab, StatusCode::BAD_REQUEST, uri, body).await;
    }
    for body in [
        json!({"index": "one", "prefix": "other:"}),
        json!({"index": "one", "prefix": "on"}),
        json!({"index": "one", "prefix": ""}),
        json!({"index": "two"}),
        json!({"index": "all"}),
        json!({"index": "one", "count": 5_000_001}),
    ] {
        let out = post(&lab, StatusCode::BAD_REQUEST, LOAD, body.clone()).await;
        let word = if body["count"].is_null() {
            "prefix"
        } else {
            "count"
        };
        let error = out["error"].as_str().unwrap();
        assert!(
            error.contains(word) || error.contains("only under"),
            "{body}: {error}"
        );
    }
    assert!(hashes(&lab).await.is_empty());

    for body in [
        json!({"index": "two", "prefix": "b:", "count": 1}),
        json!({"index": "one", "prefix": "one:sub:", "count": 1}),
    ] {
        post(&lab, StatusCode::OK, LOAD, body).await;
    }
    let keys: Vec<String> = hashes(&lab).await.into_keys().collect();
    assert_eq!(keys, ["b:0", "one:sub:0"]);
    lab.stop().await;
}

#[tokio::test]
async fn a_churn_changes_adds_and_deletes() {
    let lab = Lab::start().await;
    let own = json!([
        {"name": "title", "type": "text", "index_missing": true},
        {"name": "mood", "type": "tag", "separator": ";", "index_missing": true, "index_empty": true},
        {"name": "unit_price", "type": "numeric", "alias": "cost"},
    ]);
    let examples = EXAMPLES.iter().map(|e| (e.id, e.index()["fields"].take()));
    for (id, fields) in examples.chain([("own", own)]) {
        let names = fields.as_array().unwrap().iter();
        let names: BTreeSet<&str> = names.map(|f| f["name"].as_str().unwrap()).collect();
        // A prefix with glob characters, and keys the churn must not touch.
        let prefix = format!("my*{id}:");
        make(&lab, id, json!([prefix]), fields.clone()).await;
        let body = json!({"index": id, "count": 200, "seed": 3});
        post(&lab, StatusCode::OK, LOAD, body).await;
        let others = [
            format!("{prefix}007"),
            format!("{prefix}1:x"),
            format!("myother{id}:5"),
        ];
        for key in &others {
            lab.hset(key, &[("mine", "yes")]).await;
        }
        // The user added a field to every row.
        for n in 0..200 {
            lab.hset(&format!("{prefix}{n}"), &[("mine", "yes")]).await;
        }
        let ours = |mut all: BTreeMap<String, BTreeMap<String, String>>| {
            all.retain(|key, _| key.contains(&format!("{id}:")));
            all
        };
        let before = ours(hashes(&lab).await);
        assert_eq!(before.len(), 203);

        // A new service knows nothing of the load, as after a restart.
        let service = Arc::new(DataService::new(&lab.addr, system_clock()).unwrap());
        let body = json!({
            "index": id, "prefix": prefix, "update_share": 0.25, "add": 30, "delete": 20, "seed": 3
        });
        let request = Request::post(CHURN)
            .header("x-playground", "1")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = data::router(service).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let job: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!((&job["state"], &job["done"]), (&json!("done"), &json!(100)));
        assert_eq!(
            (&job["kind"], &job["rejected"]),
            (&json!("churn"), &json!(0))
        );

        let after = ours(hashes(&lab).await);
        let deleted = before.keys().filter(|k| !after.contains_key(*k)).count();
        let changed: Vec<_> = before
            .iter()
            .filter_map(|(key, old)| Some((key, after.get(key).filter(|new| *new != old)?)))
            .collect();
        assert_eq!((deleted, changed.len()), (20, 50), "{id}");
        for (key, row) in changed {
            let mut got: BTreeSet<&str> = row.keys().map(String::as_str).collect();
            assert!(got.remove("mine"), "{key}: other fields stay");
            assert_eq!(got, names, "{key}: every field of the index");
        }
        // They fit the index: it holds every row, and the two odd keys under its prefix.
        assert_eq!(num_docs(&lab, id).await, 212, "{id}");

        let added: Vec<_> = after
            .iter()
            .filter(|(key, _)| !before.contains_key(*key))
            .collect();
        assert_eq!(added.len(), 30, "{id}");
        let schema: Vec<FieldJson> = serde_json::from_value(fields.clone()).unwrap();
        let generator = Rows::new(&schema);
        for (key, row) in added {
            let n: u64 = key.strip_prefix(&prefix).unwrap().parse().unwrap();
            assert!((200..230).contains(&n), "{key}");
            assert!(!row.is_empty() && row.keys().all(|name| names.contains(name.as_str())));
            let mut new: BTreeMap<_, _> = generator.row(3, n, 0).into_iter().collect();
            // The server gives numbers back in canonical form: `2.0` as `2`.
            for field in schema
                .iter()
                .filter(|f| f.kind.as_deref() == Some("numeric"))
            {
                if let Some(value) = new.get_mut(&field.name) {
                    *value = value.parse::<f64>().unwrap().to_string();
                }
            }
            assert_eq!(*row, new, "{key}: a new row of the seed");
        }
        for key in &others {
            assert_eq!(after[key], before[key]);
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_bad_churn_is_refused() {
    let lab = Lab::start().await;
    let fields = json!([{"name": "title", "type": "text"}]);
    make(&lab, "one", json!(["one:"]), fields.clone()).await;
    make(&lab, "two", json!(["a:", "b:"]), fields.clone()).await;
    make(&lab, "all", json!([]), fields).await;
    lab.hset("one:x", &[("title", "mine")]).await;
    let before = hashes(&lab).await;
    let bad = StatusCode::BAD_REQUEST;
    for (body, status, word) in [
        // Nothing was loaded; `one:x` has no number.
        (
            json!({"index": "one"}),
            StatusCode::CONFLICT,
            "one:<number>",
        ),
        (
            json!({"index": "one", "update_share": 1.5}),
            bad,
            "update_share",
        ),
        (
            json!({"index": "one", "update_share": -0.1}),
            bad,
            "update_share",
        ),
        (json!({"index": "one", "add": 5_000_001}), bad, "add"),
        (json!({"index": "one", "delete": -1}), bad, "u64"),
        (json!({"index": "one", "prefix": ""}), bad, "prefix"),
        (json!({"index": "one", "prefix": "two:"}), bad, "only under"),
        (json!({"index": "two"}), bad, "prefix"),
        (json!({"index": "all"}), bad, "prefix"),
    ] {
        let out = post(&lab, status, CHURN, body.clone()).await;
        assert!(
            out["error"].as_str().unwrap().contains(word),
            "{body}: {out}"
        );
    }
    assert_eq!(hashes(&lab).await, before);

    // A failed churn does not block the next job, and a repeated one changes other values.
    let body = json!({"index": "one", "count": 20});
    post(&lab, StatusCode::OK, LOAD, body).await;
    let body = json!({"index": "one", "update_share": 1.0, "add": 0, "delete": 0});
    post(&lab, StatusCode::OK, CHURN, body.clone()).await;
    let first = hashes(&lab).await;
    post(&lab, StatusCode::OK, CHURN, body).await;
    let second = hashes(&lab).await;
    assert_eq!(second.len(), 21);
    let mut rows = first.iter().filter(|(key, _)| !before.contains_key(*key));
    assert!(rows.all(|(key, old)| second[key] != *old));
    lab.stop().await;
}

#[tokio::test]
async fn the_example_churn_is_gone() {
    let lab = Lab::start().await;
    for id in EXAMPLES.iter().map(|e| e.id).chain(["nothing"]) {
        let uri = format!("/api/datasets/examples/{id}/churn");
        let (status, _) = lab.call("POST", &uri, Some(json!({}))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_preview_takes_fields_or_an_index() {
    let lab = Lab::start().await;
    let fields = json!([
        {"name": "title", "type": "text", "alias": "t"},
        {"name": "city", "type": "tag", "separator": ";"},
    ]);
    let body = json!({"fields": fields, "seed": 7});
    let before = post(&lab, StatusCode::OK, PREVIEW, body).await;
    let rows = before["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    for row in rows {
        let names: Vec<&String> = row.as_object().unwrap().keys().collect();
        assert_eq!(names, ["city", "title"]);
    }
    // An index with these fields shows the same rows.
    make(&lab, "one", json!(["one:"]), fields.clone()).await;
    let body = json!({"index": "one", "fields": null, "seed": 7});
    assert_eq!(post(&lab, StatusCode::OK, PREVIEW, body).await, before);

    for (body, word) in [
        (json!({"index": "one", "fields": fields}), "either"),
        (json!({"index": "one", "fields": []}), "either"),
        (json!({"index": "one", "language": "spanish"}), "language"),
        (json!({"seed": 1}), "either"),
        (json!({"index": null, "fields": null}), "either"),
        (json!({"fields": []}), "empty"),
        (json!({"fields": [{"name": "title"}]}), "type"),
        (
            json!({"fields": [{"name": "title", "type": "geo"}]}),
            "type",
        ),
        (
            json!({"fields": [{"name": "title", "type": "text", "odd": 1}]}),
            "odd",
        ),
        (json!({"fields": "title"}), "JSON"),
    ] {
        let out = post(&lab, StatusCode::BAD_REQUEST, PREVIEW, body.clone()).await;
        let error = out["error"].as_str().unwrap();
        assert!(error.contains(word), "{body}: {error}");
    }
    assert!(hashes(&lab).await.is_empty());
    lab.stop().await;
}

/// The form shows the rows before there is an index: they are the ones that are written then.
#[tokio::test]
async fn a_preview_in_a_language_shows_the_rows_that_are_written() {
    let lab = Lab::start().await;
    // One kind of text field each, as they make their values in different ways.
    let fields = json!([
        {"name": "title", "type": "text"},
        {"name": "headline", "type": "text", "no_stem": true},
        {"name": "summary", "type": "text", "no_index": true},
        {"name": "description", "type": "text", "analyzer": "english"},
        {"name": "body", "type": "text", "languages": [{"code": "en", "analyzer": "english"}]},
        {"name": "city", "type": "tag"},
    ]);
    let preview = async |language: &str| {
        let body = json!({"fields": fields, "language": language, "seed": 3});
        post(&lab, StatusCode::OK, PREVIEW, body).await
    };
    let english = preview("english").await;
    assert_eq!(preview("").await, english);
    for language in ["english", "spanish", "Spanish", "german"] {
        let (name, prefix) = (format!("in_{language}"), format!("{language}:"));
        let index =
            json!({"name": name, "prefixes": [prefix], "fields": fields, "language": language});
        post(&lab, StatusCode::CREATED, "/api/lab/indexes", index).await;
        let load = json!({"index": name, "count": 5, "seed": 3});
        post(&lab, StatusCode::OK, "/api/datasets/generate/load", load).await;

        let shown = preview(language).await;
        let written = hashes(&lab).await;
        let mut written: Vec<Value> = written
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(_, fields)| json!(fields))
            .collect();
        let mut rows = shown["rows"].as_array().unwrap().clone();
        for list in [&mut rows, &mut written] {
            list.sort_by_key(Value::to_string);
        }
        assert_eq!(rows, written, "{language}");

        // Only the plain text field follows the language.
        let spanish = language.eq_ignore_ascii_case("spanish");
        for (row, in_english) in shown["rows"]
            .as_array()
            .unwrap()
            .iter()
            .zip(english["rows"].as_array().unwrap())
        {
            assert_eq!(row["title"] != in_english["title"], spanish, "{row}");
            for other in ["headline", "summary", "description", "body.en"] {
                assert_eq!(row[other], in_english[other], "{language}");
            }
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_index_named_products_works_next_to_the_load() {
    let lab = Lab::start().await;
    let seed = json!({"count": 50, "acks": "leader"});
    post(&lab, StatusCode::OK, "/api/data/seed", seed).await;
    let fields = json!([{"name": "name", "type": "text"}, {"name": "price", "type": "numeric"}]);
    make(&lab, "products", json!(["products:"]), fields).await;
    let load = json!({"index": "products", "count": 20});
    let job = post(&lab, StatusCode::OK, LOAD, load).await;
    assert_eq!((&job["done"], &job["rejected"]), (&json!(20), &json!(0)));
    assert_eq!(num_docs(&lab, "products").await, 20);

    // The load is not touched, keeps working, and leaves the index alone.
    let count = |body: Value| post(&lab, StatusCode::OK, "/api/data/query", body);
    let all = json!({"projection": "count_only"});
    assert_eq!(count(all.clone()).await["total"], 50);
    let churn = json!({"update_share": 0.5, "add": 10, "delete": 5, "acks": "leader"});
    post(&lab, StatusCode::OK, "/api/data/churn", churn).await;
    assert_eq!(count(all).await["total"], 55);
    let own = json!({"collection": "products", "projection": "count_only"});
    assert_eq!(count(own).await["total"], 20);
    lab.stop().await;
}

#[tokio::test]
async fn language_versions_get_sample_values() {
    let lab = Lab::start().await;
    let languages =
        json!([{"code": "en", "analyzer": "english"}, {"code": "es", "analyzer": "standard"}]);
    let fields = json!([{"name": "description", "type": "text", "languages": languages}]);
    make(&lab, "shop", json!(["shop:"]), fields).await;
    let load = json!({"index": "shop", "count": 20});
    post(&lab, StatusCode::OK, LOAD, load).await;
    // A word of the first row is found in each language, by the version of the field and by its code.
    let row = hashes(&lab).await.remove("shop:0").unwrap();
    for code in ["en", "es"] {
        let word = row[&format!("description.{code}")]
            .split(|c: char| !c.is_alphanumeric())
            .find(|word| word.len() > 4)
            .unwrap();
        for body in [
            json!({"index": "shop", "query": format!("@description\\.{code}:{word}"), "limit": 20}),
            json!({"index": "shop", "text": {"words": word, "language": code}, "limit": 20}),
        ] {
            let found = post(&lab, StatusCode::OK, "/api/lab/search", body.clone()).await;
            let mut keys = found["documents"].as_array().unwrap().iter();
            assert!(keys.any(|one| one["key"] == "shop:0"), "{body}: {found}");
        }
    }
    lab.stop().await;
}
