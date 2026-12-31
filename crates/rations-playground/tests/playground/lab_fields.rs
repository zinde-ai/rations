//! The Search lab's field routes (`/api/lab/fields/*`) against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// Runs `/api/lab/fields/<op>` and gives the answer of a 200.
async fn run(lab: &Lab, op: &str, body: Value) -> Value {
    let uri = format!("/api/lab/fields/{op}");
    let (status, out) = lab.call("POST", &uri, Some(body.clone())).await;
    assert_eq!(status, StatusCode::OK, "{op} {body}: {out}");
    out
}

/// Runs `/api/lab/fields/<op>` and gives the error text of a 400.
async fn refused(lab: &Lab, op: &str, body: Value) -> String {
    let uri = format!("/api/lab/fields/{op}");
    let (status, out) = lab.call("POST", &uri, Some(body.clone())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{op} {body}: {out}");
    out["error"].as_str().unwrap().to_owned()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Fields of a typed answer in the shape of the routes, in a fixed order.
fn fields(reply: pb::HashFieldsResponse) -> Value {
    sorted(
        reply
            .fields
            .iter()
            .map(|f| json!({"name": f.name, "value": text(&f.value)}))
            .collect(),
    )
}

/// A list in a fixed order (the order of a hash's fields is not promised).
fn sorted(mut items: Vec<Value>) -> Value {
    items.sort_by_key(Value::to_string);
    Value::Array(items)
}

fn sorted_list(list: &Value) -> Value {
    sorted(list.as_array().unwrap().clone())
}

#[tokio::test]
async fn read_operations_match_the_client() {
    let lab = Lab::start().await;
    lab.hset(
        "h/1 é",
        &[
            ("title", "héllo"),
            ("tag_a", "x"),
            ("tag_b", ""),
            ("n", "7"),
        ],
    )
    .await;
    let mut client = lab.client().await;

    for (key, present) in [("h/1 é", true), ("missing", false)] {
        let of_key = || pb::HashKeyRequest { key: key.into() };

        for field in ["title", "tag_b", "nope"] {
            let body = json!({"key": key, "field": field});
            let of_field = || pb::HashFieldRequest {
                key: key.into(),
                field: field.into(),
            };
            let want = client
                .hash_get(pb::HashGetRequest {
                    key: key.into(),
                    field: field.into(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(want.found, present && field != "nope");
            assert_eq!(
                run(&lab, "get", body.clone()).await,
                json!({"found": want.found, "value": text(&want.value)})
            );
            let want = client.hash_has(of_field()).await.unwrap().into_inner();
            assert_eq!(
                run(&lab, "has", body.clone()).await,
                json!({"exists": want.exists})
            );
            let want = client
                .hash_field_len(of_field())
                .await
                .unwrap()
                .into_inner();
            // Bytes, not characters: "héllo" is 6.
            assert_eq!(want.len, if present && field == "title" { 6 } else { 0 });
            assert_eq!(run(&lab, "length", body).await, json!({"len": want.len}));
        }

        let names = ["n", "nope", "title"];
        let want = client
            .hash_get_many(pb::HashGetManyRequest {
                key: key.into(),
                fields: names.map(String::from).to_vec(),
            })
            .await
            .unwrap()
            .into_inner();
        let want: Vec<Value> = want
            .values
            .iter()
            .map(|v| json!({"found": v.found, "value": text(&v.value)}))
            .collect();
        assert_eq!(want.len(), 3);
        assert_eq!(
            run(&lab, "get-many", json!({"key": key, "fields": names})).await,
            json!({"values": want})
        );

        let body = json!({"key": key});
        let want = client.hash_len(of_key()).await.unwrap().into_inner();
        assert_eq!(want.len, if present { 4 } else { 0 });
        assert_eq!(
            run(&lab, "count", body.clone()).await,
            json!({"len": want.len})
        );
        let want = client
            .hash_field_names(of_key())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            sorted_list(&run(&lab, "names", body.clone()).await["names"]),
            sorted(want.names.into_iter().map(Value::from).collect())
        );
        let want = client
            .hash_field_values(of_key())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            sorted_list(&run(&lab, "values", body.clone()).await["values"]),
            sorted(want.values.iter().map(|v| text(v).into()).collect())
        );

        for (pattern, no_values) in [
            ("", false),
            ("tag_*", false),
            ("tag_*", true),
            ("z*", false),
        ] {
            let want = client
                .hash_fields_matching(pb::HashFieldsMatchingRequest {
                    key: key.into(),
                    pattern: pattern.into(),
                    no_values,
                })
                .await
                .unwrap()
                .into_inner();
            let got = run(
                &lab,
                "matching",
                json!({"key": key, "pattern": pattern, "no_values": no_values}),
            )
            .await;
            assert_eq!(
                sorted_list(&got["fields"]),
                fields(want),
                "{pattern} {no_values}"
            );
        }

        // A count over the size gives every field, so the draw is the same set for both.
        for with_values in [false, true] {
            let want = client
                .hash_random_fields(pb::HashRandomFieldsRequest {
                    key: key.into(),
                    count: Some(10),
                    with_values,
                })
                .await
                .unwrap()
                .into_inner();
            let got = run(
                &lab,
                "random",
                json!({"key": key, "count": 10, "with_values": with_values}),
            )
            .await;
            assert_eq!(sorted_list(&got["fields"]), fields(want), "{with_values}");
        }
        // No count: one field; a negative count: that many, repeats allowed.
        let one = run(&lab, "random", body).await;
        let many = run(&lab, "random", json!({"key": key, "count": -9})).await;
        let sizes = [&one, &many].map(|out| out["fields"].as_array().unwrap().len());
        assert_eq!(sizes, if present { [1, 9] } else { [0, 0] });
    }
    lab.stop().await;
}

/// The keys a query on the index `docs` finds, sorted.
async fn found(lab: &Lab, query: &str) -> Vec<String> {
    let reply = lab
        .client()
        .await
        .search(pb::SearchRequest {
            index: "docs".into(),
            query: query.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    keys
}

#[tokio::test]
async fn write_operations_change_the_hash_and_its_index() {
    let lab = Lab::start().await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({
                "name": "docs",
                "prefixes": ["doc:"],
                "fields": [
                    {"name": "title", "type": "text"},
                    {"name": "price", "type": "numeric"},
                ],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let value = |field: &'static str| {
        let lab = &lab;
        async move { run(lab, "get", json!({"key": "doc:1", "field": field})).await["value"].clone() }
    };

    // Set if absent: creates the hash, then leaves the value alone.
    let set = |text: &str| json!({"key": "doc:1", "field": "title", "value": text});
    assert_eq!(
        run(&lab, "set-if-absent", set("alpha")).await,
        json!({"set": true})
    );
    assert_eq!(found(&lab, "alpha").await, ["doc:1"]);
    assert_eq!(
        run(&lab, "set-if-absent", set("beta")).await,
        json!({"set": false})
    );
    assert_eq!(value("title").await, "alpha");
    assert!(found(&lab, "beta").await.is_empty());

    // Increments: a missing field counts as 0.
    let by = |by: Value| json!({"key": "doc:1", "field": "price", "by": by});
    assert_eq!(
        run(&lab, "increment", by(json!("12"))).await,
        json!({"value": "12"})
    );
    assert_eq!(found(&lab, "@price:[12 12]").await, ["doc:1"]);
    assert_eq!(
        run(&lab, "increment", by(json!("-2"))).await,
        json!({"value": "10"})
    );
    assert_eq!(value("price").await, "10");
    assert!(found(&lab, "@price:[12 12]").await.is_empty());
    assert_eq!(
        run(&lab, "increment-float", by(json!(0.5))).await,
        json!({"value": "10.5"})
    );
    assert_eq!(value("price").await, "10.5");
    assert_eq!(found(&lab, "@price:[10.5 10.5]").await, ["doc:1"]);

    // Remove counts the fields that were there; removing the last one deletes the hash.
    let remove = |names: Value| json!({"key": "doc:1", "fields": names});
    assert_eq!(
        run(&lab, "remove", remove(json!(["title", "nope"]))).await,
        json!({"removed": 1})
    );
    assert!(found(&lab, "alpha").await.is_empty());
    assert_eq!(found(&lab, "*").await, ["doc:1"]);
    assert_eq!(
        run(&lab, "remove", remove(json!(["price"]))).await,
        json!({"removed": 1})
    );
    assert!(!lab.hash_exists("doc:1").await);
    assert!(found(&lab, "*").await.is_empty());
    assert_eq!(
        run(&lab, "remove", remove(json!(["price"]))).await,
        json!({"removed": 0})
    );
    lab.stop().await;
}

#[tokio::test]
async fn increment_keeps_64_bits() {
    let lab = Lab::start().await;
    let body = |by: &str| json!({"key": "h", "field": "n", "by": by});
    // 2^53 + 1 is the first integer a double cannot hold.
    assert_eq!(
        run(&lab, "increment", body("9007199254740993")).await,
        json!({"value": "9007199254740993"})
    );
    assert_eq!(
        run(&lab, "increment", body("9214364837600034814")).await,
        json!({"value": "9223372036854775807"})
    );
    assert_eq!(
        run(&lab, "get", json!({"key": "h", "field": "n"})).await["value"],
        "9223372036854775807"
    );
    let low = json!({"key": "h", "field": "low", "by": "-9223372036854775808"});
    assert_eq!(
        run(&lab, "increment", low).await,
        json!({"value": "-9223372036854775808"})
    );
    // A JSON number, or text that is no 64-bit integer, is refused and changes nothing.
    for by in [json!(1), json!("1.5"), json!("9223372036854775808")] {
        refused(
            &lab,
            "increment",
            json!({"key": "h", "field": "n", "by": by}),
        )
        .await;
    }
    assert_eq!(
        run(&lab, "get", json!({"key": "h", "field": "n"})).await["value"],
        "9223372036854775807"
    );
    lab.stop().await;
}

#[tokio::test]
async fn server_errors_pass_through() {
    let lab = Lab::start().await;
    lab.hset("h", &[("title", "alpha")]).await;
    let mut client = lab.client().await;

    let status = client
        .hash_increment(pb::HashIncrementRequest {
            key: "h".into(),
            field: "title".into(),
            by: 1,
        })
        .await
        .unwrap_err();
    let error = refused(
        &lab,
        "increment",
        json!({"key": "h", "field": "title", "by": "1"}),
    )
    .await;
    assert_eq!(error, format!("InvalidArgument: {}", status.message()));
    assert!(error.contains("not an integer"), "{error}");

    let status = client
        .hash_increment_float(pb::HashIncrementFloatRequest {
            key: "h".into(),
            field: "title".into(),
            by: 1.5,
        })
        .await
        .unwrap_err();
    let error = refused(
        &lab,
        "increment-float",
        json!({"key": "h", "field": "title", "by": 1.5}),
    )
    .await;
    assert_eq!(error, format!("InvalidArgument: {}", status.message()));

    // Calls the server refuses for their arguments.
    let error = refused(&lab, "random", json!({"key": "h", "with_values": true})).await;
    assert_eq!(error, "InvalidArgument: with_values needs a count");
    for op in ["get-many", "remove"] {
        let error = refused(&lab, op, json!({"key": "h", "fields": []})).await;
        assert_eq!(error, "InvalidArgument: at least one field is needed");
    }
    assert_eq!(
        run(&lab, "get", json!({"key": "h", "field": "title"})).await["value"],
        "alpha"
    );
    lab.stop().await;
}
