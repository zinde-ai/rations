//! The dataset routes against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// Creates an index with one text field `title`, as an application would: with the typed client,
/// not through the playground.
async fn index(lab: &Lab, name: &str, prefixes: &[&str], filter: &str) {
    lab.client()
        .await
        .create_index(pb::CreateIndexRequest {
            name: name.into(),
            prefixes: prefixes.iter().map(|p| (*p).to_owned()).collect(),
            filter: filter.into(),
            fields: vec![pb::IndexField {
                name: "title".into(),
                r#type: pb::IndexFieldType::Text.into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
}

/// Calls a route that must answer 200.
async fn ok(lab: &Lab, method: &str, uri: &str, body: Option<Value>) -> Value {
    let (status, out) = lab.call(method, uri, body).await;
    assert_eq!(status, StatusCode::OK, "{method} {uri}: {out}");
    out
}

/// `(prefixes, index names)` of a list of datasets.
fn shape(datasets: &Value) -> Value {
    datasets
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            let names: Vec<&Value> = d["indexes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| &i["name"])
                .collect();
            json!([d["prefixes"], names])
        })
        .collect()
}

async fn datasets(lab: &Lab) -> Value {
    shape(&ok(lab, "GET", "/api/datasets", None).await["datasets"])
}

/// Every key of the server, sorted.
async fn keys(lab: &Lab) -> Vec<String> {
    lab.client()
        .await
        .list_keys(pb::ListKeysRequest {
            pattern: "*".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .keys
}

#[tokio::test]
async fn datasets_group_indexes_by_prefixes() {
    let lab = Lab::start().await;
    assert_eq!(datasets(&lab).await, json!([]));
    index(&lab, "movies2", &["movies:"], "").await;
    index(&lab, "movies1", &["movies:"], "@year > 2000").await;
    index(&lab, "songs", &["songs:"], "").await;
    index(&lab, "ab", &["a:", "b:"], "").await;
    index(&lab, "ba", &["b:", "a:"], "").await;
    index(&lab, "every", &[], "").await;
    index(&lab, "every2", &["", "songs:"], "").await;
    lab.hset("movies:1", &[("title", "Alien"), ("year", "1979")])
        .await;
    lab.hset("movies:2", &[("title", "Arrival"), ("year", "2016")])
        .await;
    assert_eq!(
        datasets(&lab).await,
        json!([
            [[], ["every", "every2"]],
            [["a:", "b:"], ["ab", "ba"]],
            [["movies:"], ["movies1", "movies2"]],
            [["songs:"], ["songs"]],
        ])
    );

    // An index has its count, its filter and the fields as the lab route gives them.
    let out = ok(&lab, "GET", "/api/datasets", None).await;
    let movies = &out["datasets"][2]["indexes"];
    let lab_fields = ok(&lab, "GET", "/api/lab/indexes/movies1", None).await["fields"].clone();
    assert_eq!(lab_fields[0]["name"], "title");
    assert_eq!(
        movies[0],
        json!({
            "name": "movies1", "num_docs": 1, "filter": "@year > 2000", "fields": lab_fields,
            "data_bytes": movies[0]["data_bytes"], "index_bytes": movies[0]["index_bytes"],
        })
    );
    assert_eq!(movies[1]["num_docs"], 2);
    assert_eq!(movies[1]["filter"], "");
    lab.stop().await;
}

#[tokio::test]
async fn a_dataset_has_the_size_of_its_indexes() {
    let lab = Lab::start().await;
    index(&lab, "movies1", &["movies:"], "").await;
    index(&lab, "movies2", &["movies:"], "").await;
    let mut before = (0, 0);
    for round in 0..2 {
        for n in 0..500 {
            let title = format!("film {n} of round {round}");
            lab.hset(&format!("movies:{round}:{n}"), &[("title", &title)])
                .await;
        }
        let out = ok(&lab, "GET", "/api/datasets", None).await;
        let dataset = &out["datasets"][0];
        let mut sums = (0, 0);
        for (at, name) in ["movies1", "movies2"].into_iter().enumerate() {
            let told = lab
                .client()
                .await
                .get_index(pb::GetIndexRequest { name: name.into() })
                .await
                .unwrap()
                .into_inner();
            let listed = &dataset["indexes"][at];
            assert_eq!(listed["name"], name);
            assert_eq!(listed["data_bytes"], told.data_bytes);
            assert_eq!(listed["index_bytes"], told.index_bytes);
            sums.0 += told.data_bytes;
            sums.1 += told.index_bytes;
        }
        assert_eq!(dataset["data_bytes"], sums.0);
        assert_eq!(dataset["index_bytes"], sums.1);
        assert!(
            sums.0 > before.0 && sums.1 > before.1,
            "{before:?} {sums:?}"
        );
        before = sums;
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_index_made_by_a_client_is_listed() {
    let lab = Lab::start().await;
    index(&lab, "first", &["first:"], "").await;
    assert_eq!(datasets(&lab).await, json!([[["first:"], ["first"]]]));
    index(&lab, "app", &["app:"], "").await;
    assert_eq!(
        datasets(&lab).await,
        json!([[["app:"], ["app"]], [["first:"], ["first"]]])
    );
    lab.stop().await;
}

#[tokio::test]
async fn drop_removes_only_this_dataset() {
    let lab = Lab::start().await;
    index(&lab, "movies", &["movies:", "films:"], "").await;
    index(&lab, "new", &["films:", "movies:"], "@year > 2000").await;
    index(&lab, "songs", &["songs:"], "").await;
    // More keys than one `DeleteKeys` call takes.
    for n in 0..1100 {
        lab.hset(&format!("movies:{n}"), &[("title", "x"), ("year", "1990")])
            .await;
    }
    lab.hset("films:1", &[("title", "x"), ("year", "2010")])
        .await;
    lab.client()
        .await
        .suggest_add(pb::SuggestAddRequest {
            dict: "movies:titles".into(),
            text: "alien".into(),
            score: 1.0,
            ..Default::default()
        })
        .await
        .unwrap();
    let others = ["Movies:1", "movie:1", "movies", "songs:1", "x:movies:1"];
    for key in others {
        lab.hset(key, &[("title", "x")]).await;
    }

    let body = Some(json!({"prefixes": ["movies:", "films:"]}));
    let out = ok(&lab, "POST", "/api/datasets/preview-drop", body.clone()).await;
    assert_eq!(out["keys"], 1102, "{out}");
    assert_eq!(keys(&lab).await.len(), 1102 + others.len());
    let out = ok(&lab, "POST", "/api/datasets/drop", body.clone()).await;
    assert_eq!(
        out,
        json!({"prefixes": ["films:", "movies:"], "indexes": ["movies", "new"], "deleted_keys": 1102})
    );
    assert_eq!(keys(&lab).await, others);
    assert_eq!(datasets(&lab).await, json!([[["songs:"], ["songs"]]]));

    // It is gone now.
    let (status, _) = lab.call("POST", "/api/datasets/drop", body).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    lab.stop().await;
}

#[tokio::test]
async fn drop_escapes_glob_characters() {
    let lab = Lab::start().await;
    let mut left: Vec<String> = ["g:1", "ga:1", "gx:1", "gxy:1", "g", "x:g*:1"]
        .map(str::to_owned)
        .to_vec();
    let prefixes = ["g*:", "g?:", "g[x]:", "g\\:", "g\\*:", "g[a-z", "*"];
    for (n, prefix) in prefixes.iter().enumerate() {
        index(&lab, &format!("i{n}"), &[prefix], "").await;
        left.push(format!("{prefix}1"));
    }
    left.sort();
    for key in &left {
        lab.hset(key, &[("title", "x")]).await;
    }
    for prefix in prefixes {
        let body = Some(json!({ "prefixes": [prefix] }));
        let out = ok(&lab, "POST", "/api/datasets/preview-drop", body.clone()).await;
        assert_eq!(out["keys"], 1, "{prefix}");
        let out = ok(&lab, "POST", "/api/datasets/drop", body).await;
        assert_eq!(out["deleted_keys"], 1, "{prefix}");
        left.retain(|key| !key.starts_with(prefix));
        assert_eq!(keys(&lab).await, left, "{prefix}");
    }
    assert_eq!(left.len(), 6);
    lab.stop().await;
}

#[tokio::test]
async fn preview_drop_names_overlapping_datasets() {
    let lab = Lab::start().await;
    index(&lab, "movies", &["movies:"], "").await;
    index(&lab, "old", &["movies:old:", "z:"], "").await;
    index(&lab, "wide", &["mov"], "").await;
    index(&lab, "every", &[], "").await;
    index(&lab, "movie", &["movie:"], "").await;
    index(&lab, "songs", &["songs:"], "").await;
    for key in ["movies:1", "movies:old:1", "movie:1"] {
        lab.hset(key, &[("title", "x")]).await;
    }
    let body = Some(json!({"prefixes": ["movies:"]}));
    let out = ok(&lab, "POST", "/api/datasets/preview-drop", body).await;
    assert_eq!(out["prefixes"], json!(["movies:"]));
    assert_eq!(out["indexes"].as_array().unwrap().len(), 1);
    assert_eq!(out["indexes"][0]["name"], "movies");
    assert_eq!(out["indexes"][0]["num_docs"], 2);
    assert_eq!(out["keys"], 2);
    assert_eq!(
        shape(&out["overlapping"]),
        json!([
            [[], ["every"]],
            [["mov"], ["wide"]],
            [["movies:old:", "z:"], ["old"]],
        ])
    );
    let body = Some(json!({"prefixes": ["songs:"]}));
    let out = ok(&lab, "POST", "/api/datasets/preview-drop", body).await;
    assert_eq!(out["keys"], 0);
    assert_eq!(shape(&out["overlapping"]), json!([[[], ["every"]]]));
    assert_eq!(keys(&lab).await.len(), 3);
    lab.stop().await;
}

#[tokio::test]
async fn refused_drops_write_nothing() {
    let lab = Lab::start().await;
    index(&lab, "movies", &["movies:"], "").await;
    index(&lab, "every", &[], "").await;
    index(&lab, "every2", &["", "movies:"], "").await;
    for key in ["movies:1", "movies:old:1", "other"] {
        lab.hset(key, &[("title", "x")]).await;
    }
    let before = (datasets(&lab).await, keys(&lab).await);
    for (body, want) in [
        // "All keys", also spelled with the empty prefix.
        (json!({"prefixes": []}), StatusCode::CONFLICT),
        (json!({"prefixes": [""]}), StatusCode::CONFLICT),
        (json!({"prefixes": ["movies:", ""]}), StatusCode::CONFLICT),
        // No index has exactly this set.
        (json!({"prefixes": ["none:"]}), StatusCode::NOT_FOUND),
        (json!({"prefixes": ["movies:old:"]}), StatusCode::NOT_FOUND),
        (json!({"prefixes": ["mov"]}), StatusCode::NOT_FOUND),
        (json!({"prefixes": ["*"]}), StatusCode::NOT_FOUND),
        (
            json!({"prefixes": ["movies:", "none:"]}),
            StatusCode::NOT_FOUND,
        ),
        (json!({}), StatusCode::BAD_REQUEST),
        (json!({"prefixes": "movies:"}), StatusCode::BAD_REQUEST),
        (json!({"prefix": ["movies:"]}), StatusCode::BAD_REQUEST),
        (json!([["movies:"]]), StatusCode::BAD_REQUEST),
    ] {
        for route in ["/api/datasets/preview-drop", "/api/datasets/drop"] {
            let (status, out) = lab.call("POST", route, Some(body.clone())).await;
            assert_eq!(status, want, "{route} {body}: {out}");
            let error = out["error"].as_str().unwrap();
            if want == StatusCode::CONFLICT {
                assert!(error.contains("one by one"), "{error}");
            }
        }
    }
    // The guard covers these routes: a blind form-like `POST` drops nothing.
    let (status, _) = lab
        .request(
            "POST",
            "/api/datasets/drop",
            &[("content-type", "text/plain")],
            Some(json!({"prefixes": ["movies:"]}).to_string()),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!((datasets(&lab).await, keys(&lab).await), before);
    lab.stop().await;
}
