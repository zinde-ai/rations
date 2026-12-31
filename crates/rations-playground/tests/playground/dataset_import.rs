//! The import routes against an in-process rations server.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const PREVIEW: &str = "/api/datasets/import/preview";
const LOAD: &str = "/api/datasets/import/load";
const MIB: usize = 1024 * 1024;

/// A preview that must answer 200.
async fn preview(lab: &Lab, body: Value) -> Value {
    let (status, out) = lab.call("POST", PREVIEW, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out
}

/// Asserts that the server has no key and no index.
async fn assert_empty(lab: &Lab) {
    let mut client = lab.client().await;
    let request = pb::ListKeysRequest {
        pattern: "*".into(),
    };
    let keys = client.list_keys(request).await.unwrap().into_inner().keys;
    assert_eq!(keys, [""; 0]);
    let request = pb::ListIndexesRequest {};
    let names = client.list_indexes(request).await.unwrap().into_inner();
    assert_eq!(names.names, [""; 0]);
}

#[tokio::test]
async fn preview_suggests_fields_and_writes_nothing() {
    let lab = Lab::start().await;
    let text = "id,title,zip,genre,year\n\
                1,\"Alien, the\nfirst\",01234,horror,1979\n\
                bad\n\
                2,Arrival,90210,drama,\n\
                3,Heat,10001,drama,1995\n\
                4,Ring,10001,horror,2002\n";
    let out = preview(&lab, json!({"text": text, "file_name": "My Movies.csv"})).await;
    assert_eq!(out["format"], "csv");
    assert_eq!(out["row_count"], 4);
    assert_eq!(
        out["rows"][1],
        json!({"line": 5, "number": 3,
               "values": {"id": "2", "title": "Arrival", "zip": "90210", "genre": "drama"}})
    );
    assert_eq!(out["rows"][0]["values"]["title"], "Alien, the\nfirst");
    assert_eq!(
        out["errors"],
        json!([{"line": 4, "reason": "the row has 1 cells, the header has 5"}])
    );
    assert_eq!(out["error_count"], 1);
    assert_eq!(out["id_column"], "id");
    assert_eq!(out["suggested_name"], "my_movies");
    assert_eq!(out["suggested_prefix"], "my_movies:");
    let fields = out["fields"].as_array().unwrap();
    let short: Value = fields
        .iter()
        .map(|f| json!([f["name"], f["type"], f["sortable"]]))
        .collect();
    assert_eq!(
        short,
        json!([
            ["id", "numeric", true],
            ["title", "text", false],
            ["zip", "tag", true],
            ["genre", "tag", true],
            ["year", "numeric", true],
        ])
    );
    assert!(fields.iter().all(|f| f["reason"].is_string()));
    assert_empty(&lab).await;

    // The suggestion is an index the server takes, a nested object included.
    let nested = "[{\"title\": \"x\", \"tags\": [\"a\"], \"more\": {\"y\": 1}}]";
    let out = preview(&lab, json!({"format": "json", "text": nested})).await;
    assert_eq!(out["id_column"], Value::Null);
    assert_eq!(out["suggested_name"], Value::Null);
    assert_eq!(out["suggested_prefix"], Value::Null);
    assert_eq!(out["fields"][2]["no_index"], true);
    assert_empty(&lab).await;
    let mut fields = out["fields"].clone();
    for field in fields.as_array_mut().unwrap() {
        field.as_object_mut().unwrap().remove("reason");
    }
    let index = json!({"name": "x", "prefixes": ["x:"], "fields": fields});
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_preview_shows_a_part_and_counts_all() {
    let lab = Lab::start().await;
    let text = "{\"a\": 1}\n[]\n".repeat(150);
    let out = preview(&lab, json!({"format": "json_lines", "text": text})).await;
    assert_eq!(out["format"], "json_lines");
    assert_eq!(out["row_count"], 150);
    assert_eq!(out["rows"].as_array().unwrap().len(), 20);
    assert_eq!(out["error_count"], 150);
    assert_eq!(out["errors"].as_array().unwrap().len(), 100);
    lab.stop().await;
}

#[tokio::test]
async fn an_unreadable_text_or_body_is_a_400() {
    let lab = Lab::start().await;
    for (body, error) in [
        (
            json!({"text": "a,a\n1,2"}),
            "InvalidArgument: line 1: the header is not usable: the name \"a\" is there twice",
        ),
        (
            json!({"text": " "}),
            "InvalidArgument: line 1: the text is empty",
        ),
        (
            json!({"text": "a", "format": "xml"}),
            "bad JSON body: unknown variant `xml`",
        ),
        (json!({}), "bad JSON body: missing field `text`"),
    ] {
        let (status, out) = lab.call("POST", PREVIEW, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(out["error"].as_str().unwrap().starts_with(error), "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_oversized_body_is_refused() {
    let lab = Lab::start().await;
    let headers = [("content-type", "application/json")];
    // A body of exactly `size` bytes.
    let body = |size: usize| {
        let (start, end) = ("{\"text\": \"a\\n", "\"}");
        let fill = "x".repeat(size - start.len() - end.len());
        Some(format!("{start}{fill}{end}"))
    };
    let (status, out) = lab
        .request("POST", PREVIEW, &headers, body(20 * MIB + 1))
        .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        out,
        json!({"error": "the request body is larger than the limit of 20 MiB"})
    );
    let (status, out) = lab.request("POST", PREVIEW, &headers, body(20 * MIB)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out["row_count"], 1);

    // The limit is the import routes' own: another route refuses a body this one takes.
    let (status, _) = lab
        .request("POST", "/api/datasets/drop", &headers, body(3 * MIB))
        .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    lab.stop().await;
}

/// A load that must answer 200 with a finished job.
async fn load(lab: &Lab, body: Value) -> Value {
    let (status, job) = lab.call("POST", LOAD, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(
        (&job["kind"], &job["state"]),
        (&json!("import"), &json!("done"))
    );
    job
}

/// Polls a job until it ends.
async fn wait(lab: &Lab, job: &Value) -> Value {
    let uri = format!("/api/data/jobs/{}", job["id"]);
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (status, job) = lab.call("GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{job}");
        if job["state"] != "running" {
            return job;
        }
        assert!(Instant::now() < deadline, "{job}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The hashes under `prefix`, by what follows it, read behind the playground's back.
async fn hashes(lab: &Lab, prefix: &str) -> BTreeMap<String, BTreeMap<String, String>> {
    let mut client = lab.client().await;
    let request = pb::ListKeysRequest {
        pattern: format!("{prefix}*"),
    };
    let keys = client.list_keys(request).await.unwrap().into_inner().keys;
    let mut out = BTreeMap::new();
    for key in keys {
        let id = key.strip_prefix(prefix).unwrap().to_owned();
        let reply = client.hash_get_all(pb::HashKeyRequest { key }).await;
        let fields = reply.unwrap().into_inner().fields.into_iter();
        let fields = fields.map(|f| (f.name, String::from_utf8(f.value).unwrap()));
        out.insert(id, fields.collect());
    }
    out
}

#[tokio::test]
async fn csv_loads_and_is_searchable() {
    let lab = Lab::start().await;
    let index = json!({
        "name": "movies",
        "prefixes": ["movies:"],
        "fields": [{"name": "title", "type": "text"}, {"name": "year", "type": "numeric"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let text = "id,title,year\n\
                a1,\"Alien, the first\",1979\n\
                a2,Arrival,\n\
                a3,Heat,1995\n";
    let body = json!({"format": "csv", "text": text, "prefix": "movies:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!((&job["total"], &job["done"]), (&json!(3), &json!(3)));
    assert_eq!(
        (&job["skipped"], &job["skipped_count"]),
        (&json!([]), &json!(0))
    );

    let (_, index) = lab.call("GET", "/api/lab/indexes/movies", None).await;
    assert_eq!(index["num_docs"], 3, "{index}");
    let search = json!({"index": "movies", "query": "alien"});
    let (status, found) = lab.call("POST", "/api/lab/search", Some(search)).await;
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["total"], 1, "{found}");
    assert!(found.to_string().contains("movies:a1"), "{found}");
    lab.stop().await;
}

#[tokio::test]
async fn bad_rows_are_skipped_and_reported() {
    // The server refuses a hash whose value does not fit a numeric field of an index.
    let lab = Lab::start().await;
    let index = json!({
        "name": "x",
        "prefixes": ["x:"],
        "fields": [{"name": "n", "type": "numeric"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let text = r#"{"id": 1, "t": "first"}
{"id": 2, "t": }
{"t": "no id"}
{"id": "", "t": "empty id"}
{}
{"id": 1, "t": "again"}
{"id": 3, "t": "refused", "n": "many"}
{"id": 4, "t": "last"}
"#;
    let job = load(
        &lab,
        json!({"text": text, "prefix": "x:", "id_column": "id"}),
    )
    .await;
    let skipped = job["skipped"].as_array().unwrap();
    let lines_and_keys: Vec<Value> = skipped
        .iter()
        .map(|row| json!([row["line"], row["key"]]))
        .collect();
    assert_eq!(
        json!(lines_and_keys),
        json!([
            [2, null],
            [3, null],
            [4, null],
            [5, null],
            [6, "x:1"],
            [7, "x:3"]
        ])
    );
    let reasons: Vec<&str> = skipped
        .iter()
        .map(|row| row["reason"].as_str().unwrap())
        .collect();
    assert_eq!(
        reasons[..5],
        [
            "bad JSON: expected value",
            "the id in \"id\" is missing or empty",
            "the id in \"id\" is missing or empty",
            "the row has no value",
            "the id is already used on line 1",
        ]
    );
    // The last reason is the server's.
    let first = format!("x:3: {}", reasons[5]);
    assert_eq!(job["first_rejection"], first);
    assert_eq!(job["skipped_count"], 6);
    assert_eq!(
        (&job["total"], &job["done"], &job["rejected"]),
        (&json!(3), &json!(2), &json!(1))
    );
    let hashes = hashes(&lab, "x:").await;
    let titles: Vec<_> = hashes
        .iter()
        .map(|(id, h)| (&id[..], &h["t"][..]))
        .collect();
    assert_eq!(titles, [("1", "first"), ("4", "last")]);
    lab.stop().await;
}

#[tokio::test]
async fn json_and_csv_load_the_same_hashes() {
    let lab = Lab::start().await;
    let csv = "id,title,price,tags\n7,\"Up, \"\"up\"\"\",1.50,\"a,b\"\n8,Heat,,c\n";
    let first = r#"{"id": 7, "title": "Up, \"up\"", "price": 1.50, "tags": ["a", "b"]}"#;
    let second = r#"{"id": "8", "title": "Heat", "price": null, "tags": "c"}"#;
    let array = format!("[{first},\n{second}]");
    let lines = format!("{first}\n{second}\n");
    for (id_column, ids) in [(json!("id"), ["7", "8"]), (Value::Null, ["1", "2"])] {
        let mut loaded = Vec::new();
        for (format, text) in [("csv", csv), ("json", &array), ("json_lines", &lines)] {
            let prefix = format!("{format}-{}:", ids[0]);
            let body =
                json!({"format": format, "text": text, "prefix": prefix, "id_column": id_column});
            let job = load(&lab, body).await;
            assert_eq!(
                (&job["done"], &job["skipped_count"]),
                (&json!(2), &json!(0))
            );
            loaded.push(hashes(&lab, &prefix).await);
        }
        assert!(loaded[0].keys().eq(ids));
        assert_eq!(loaded[0][ids[0]]["title"], "Up, \"up\"");
        assert_eq!(loaded[0][ids[0]]["price"], "1.50");
        assert!(!loaded[0][ids[1]].contains_key("price"));
        assert_eq!(loaded[1], loaded[0]);
        assert_eq!(loaded[2], loaded[0]);
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_unreachable_server_fails_the_job() {
    let mut lab = Lab::start().await;
    let body = |background: bool| json!({"text": "a,b\n1,2\nbad\n", "prefix": "x:", "background": background});
    load(&lab, body(false)).await;
    lab.stop_server().await;

    let (status, job) = lab.call("POST", LOAD, Some(body(true))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    assert_eq!(job["skipped_count"], 1);
    let job = wait(&lab, &job).await;
    assert_eq!((&job["state"], &job["done"]), (&json!("failed"), &json!(0)));
    let error = job["error"].as_str().unwrap();
    assert!(error.starts_with("Unavailable: "), "{error}");
    // What was skipped before the first call is still reported, and it is not a refused row.
    assert_eq!(
        (&job["skipped_count"], &job["rejected"]),
        (&json!(1), &json!(0))
    );

    // The failed job is over, so the next one may run; inline the error is the answer.
    let (status, out) = lab.call("POST", LOAD, Some(body(false))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{out}");
    assert!(out["error"].as_str().unwrap().starts_with("Unavailable: "));
    assert_eq!(out["job"]["state"], "failed");
}

#[tokio::test]
async fn a_big_load_is_a_job_and_the_only_one() {
    let lab = Lab::start().await;
    let text = format!("a\n{}", "x\n".repeat(10_001));
    let body = json!({"text": text, "prefix": "big:"});
    let (status, job) = lab.call("POST", LOAD, Some(body)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    assert_eq!(job["total"], 10_001);
    let small = json!({"text": "a\n1\n", "prefix": "small:"});
    let (status, out) = lab.call("POST", LOAD, Some(small)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    let job = wait(&lab, &job).await;
    assert_eq!(
        (&job["state"], &job["done"]),
        (&json!("done"), &json!(10_001))
    );

    // Only an import has a list of skipped rows.
    let index = json!({"name": "n", "prefixes": ["n:"], "fields": [{"name": "a", "type": "text"}]});
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let generate = "/api/datasets/generate/load";
    let body = json!({"index": "n", "count": 1});
    let (status, job) = lab.call("POST", generate, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert!(job.get("skipped").is_none() && job.get("skipped_count").is_none());
    lab.stop().await;
}

#[tokio::test]
async fn a_check_names_the_rows_that_change_a_hash() {
    let lab = Lab::start().await;
    let check = |ids: Vec<usize>| {
        let rows: String = ids.iter().map(|id| format!("{id},x\n")).collect();
        let body = json!({"text": format!("id,t\n{rows}"), "prefix": "x:", "id_column": "id"});
        lab.call("POST", "/api/datasets/import/check", Some(body))
    };
    let (status, none) = check(vec![1, 2, 3]).await;
    assert_eq!(status, StatusCode::OK, "{none}");
    assert_eq!(none, json!({"existing_count": 0, "existing": []}));
    assert_empty(&lab).await;

    load(
        &lab,
        json!({"text": "id,t\n3,old\n700,old\n701,old\n", "prefix": "x:", "id_column": "id"}),
    )
    .await;
    // More keys than one call takes.
    let (_, some) = check((1..=1200).collect()).await;
    assert_eq!(
        some,
        json!({"existing_count": 3, "existing": [
            {"line": 4, "key": "x:3"}, {"line": 701, "key": "x:700"}, {"line": 702, "key": "x:701"}
        ]})
    );
    assert_eq!(hashes(&lab, "x:").await["3"]["t"], "old");

    let rows: String = (1..=1200).map(|id| format!("{id},y\n")).collect();
    load(
        &lab,
        json!({"text": format!("id,t\n{rows}"), "prefix": "x:", "id_column": "id"}),
    )
    .await;
    let (_, all) = check((1..=1200).collect()).await;
    assert_eq!(all["existing_count"], 1200);
    let lines: Vec<u64> = all["existing"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["line"].as_u64())
        .collect();
    assert_eq!(lines, (2..22).collect::<Vec<u64>>());

    let body = json!({"text": "a\n1\n", "prefix": ""});
    let (status, _) = lab
        .call("POST", "/api/datasets/import/check", Some(body))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    lab.stop().await;
}

#[tokio::test]
async fn a_wrong_load_writes_nothing() {
    let lab = Lab::start().await;
    let text = "a\n1\n";
    for (body, error) in [
        (
            json!({"text": text, "prefix": ""}),
            "prefix must not be empty",
        ),
        (
            json!({"text": text}),
            "bad JSON body: missing field `prefix`",
        ),
        (
            json!({"text": text, "prefix": "x:", "id_column": "id"}),
            "the text has no column \"id\"",
        ),
        (
            json!({"text": "", "prefix": "x:"}),
            "InvalidArgument: line 1: the text is empty",
        ),
    ] {
        let (status, out) = lab.call("POST", LOAD, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(out["error"].as_str().unwrap().starts_with(error), "{out}");
    }
    let body = json!({"text": "x".repeat(20 * MIB), "prefix": "x:"});
    let (status, out) = lab.call("POST", LOAD, Some(body)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{out}");
    assert_empty(&lab).await;
    lab.stop().await;
}
