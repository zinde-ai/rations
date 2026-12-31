//! The data API against an in-process rations server (as the server crate's tests do).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_playground::data::{self, DataService};
use rations_playground::dummy::{self, Product};
use rations_playground::system_clock;
use rations_server::pb::admin_client::AdminClient;
use rations_server::{follow_master, pb, serve, Node};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tower::ServiceExt;

/// A server node and the playground's data API in front of it.
struct Fixture {
    node: Arc<Node>,
    addr: String,
    app: axum::Router,
    stop: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
    follower: Option<JoinHandle<()>>,
}

impl Fixture {
    async fn master() -> Fixture {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        Fixture::start(Node::new(db, "master")).await
    }

    async fn replica_of(master: &Fixture) -> Fixture {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        Fixture::start(Node::replica(db, "replica", master.addr.clone())).await
    }

    async fn start(node: Node) -> Fixture {
        let node = Arc::new(node);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let serving = Arc::clone(&node);
        let server = tokio::spawn(async move {
            serve(serving, listener, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let follower = node
            .is_replica()
            .then(|| tokio::spawn(follow_master(Arc::clone(&node))));
        let service = Arc::new(DataService::new(&addr, system_clock()).unwrap());
        Fixture {
            node,
            addr,
            app: data::router(service),
            stop: Some(stop),
            server,
            follower,
        }
    }

    async fn call(&self, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("x-playground", "1");
        let body = match body {
            Some(b) => {
                request = request.header("content-type", "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
        let response = self
            .app
            .clone()
            .oneshot(request.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn seed(&self, count: u64, seed: u64) -> Value {
        let (status, job) = self
            .call(
                "POST",
                "/api/data/seed",
                Some(json!({ "count": count, "seed": seed })),
            )
            .await;
        assert!(
            status == StatusCode::OK || status == StatusCode::ACCEPTED,
            "{job}"
        );
        self.wait_job(&job).await
    }

    async fn wait_job(&self, job: &Value) -> Value {
        let id = job["id"].as_u64().unwrap();
        let until = Instant::now() + Duration::from_secs(120);
        loop {
            let (status, now) = self
                .call("GET", &format!("/api/data/jobs/{id}"), None)
                .await;
            assert_eq!(status, StatusCode::OK);
            if now["state"] != "running" {
                return now;
            }
            assert!(Instant::now() < until, "job did not finish: {now}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn query(&self, body: Value) -> Value {
        let (status, out) = self.call("POST", "/api/data/query", Some(body)).await;
        assert_eq!(status, StatusCode::OK, "{out}");
        out
    }

    /// The collections the server has.
    async fn collections(&self) -> Vec<String> {
        let mut admin = AdminClient::connect(self.addr.clone()).await.unwrap();
        let reply = admin.list_collections(pb::ListCollectionsRequest {}).await;
        reply.unwrap().into_inner().names
    }

    async fn stop(mut self) {
        if let Some(follower) = self.follower.take() {
            follower.abort();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = self.server.await;
        let _ = self.node;
    }
}

fn products(seed: u64, count: u64) -> Vec<Product> {
    (0..count).map(|n| dummy::product(seed, n)).collect()
}

fn field(p: &Product, name: &str) -> String {
    p.fields.iter().find(|f| f.0 == name).unwrap().1.clone()
}

fn num(p: &Product, name: &str) -> f64 {
    field(p, name).parse().unwrap()
}

fn row_keys(out: &Value) -> Vec<String> {
    out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["key"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn generated_records_satisfy_the_schema_of_an_in_process_collection() {
    let mut schema = Schema::new();
    for (name, kind) in dummy::schema() {
        schema = match kind {
            pb::FieldType::Text => schema.text(name),
            pb::FieldType::Numeric => schema.numeric(name),
            pb::FieldType::Tag => schema.tag(name, Default::default()),
            pb::FieldType::Unspecified => unreachable!(),
        };
    }
    let db = Database::new(Config::default());
    let collection = db.create_collection(dummy::COLLECTION, schema).unwrap();
    for p in products(11, 3_000) {
        let fields: Vec<(&str, &[u8])> = p.fields.iter().map(|(n, v)| (*n, v.as_bytes())).collect();
        collection.insert(&p.key, &fields).unwrap();
    }
    // Writing them again is a replacement with identical data.
    let again = dummy::product(11, 5);
    let fields: Vec<(&str, &[u8])> = again
        .fields
        .iter()
        .map(|(n, v)| (*n, v.as_bytes()))
        .collect();
    collection.insert(&again.key, &fields).unwrap();
    assert_eq!(collection.len(), 3_000);
    assert!(collection.get(&again.key).is_some());
}

#[tokio::test]
async fn seed_creates_the_collection_and_the_data_is_deterministic() {
    let f = Fixture::master().await;
    assert_eq!(f.collections().await, [""; 0]);
    let job = f.seed(1_200, 3).await;
    assert_eq!(job["state"], "done", "{job}");
    assert_eq!(job["kind"], "seed");
    assert_eq!(job["done"], 1_200);
    assert_eq!(job["total"], 1_200);
    assert_eq!(job["rejected"], 0);
    assert_eq!(job["generations"][0]["partition"], 0);
    assert!(job["generations"][0]["generation"].as_u64().unwrap() >= 1);
    assert_eq!(f.collections().await, ["load"]);
    let total = f.query(json!({ "projection": "count_only" })).await;
    assert_eq!(total["total"], 1_200);
    assert_eq!(total["rows"], json!([]));
    assert_eq!(total["generations"][0]["partition"], 0);
    // A record is what the generator says it is.
    let expected = dummy::product(3, 7);
    let (status, got) = f.call("GET", "/api/data/records/p-7", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got["found"], true);
    for (name, value) in &expected.fields {
        let got_value = got["fields"][name].as_str().unwrap();
        if dummy::NUMERIC_FIELDS.contains(name) {
            // Numbers come back in canonical form ("12.50" is "12.5").
            assert_eq!(
                got_value.parse::<f64>().unwrap(),
                value.parse::<f64>().unwrap(),
                "{name}"
            );
        } else {
            assert_eq!(got_value, value, "{name}");
        }
    }
    f.stop().await;
}

#[tokio::test]
async fn filters_sorts_paging_and_count_only_match_the_generator() {
    let f = Fixture::master().await;
    f.seed(2_000, 5).await;
    let all = products(5, 2_000);

    // eq
    let books: Vec<&Product> = all
        .iter()
        .filter(|p| field(p, "category") == "books")
        .collect();
    let out = f
        .query(json!({ "filter": {"eq": {"field": "category", "value": "books"}}, "projection": "count_only" }))
        .await;
    assert_eq!(out["total"], books.len());

    // all_of + range with both bound kinds + not + one_of
    let expected = all
        .iter()
        .filter(|p| {
            let price = num(p, "price");
            field(p, "color") != "red"
                && ["DE", "FR"].contains(&field(p, "country").as_str())
                && (10.0..50.0).contains(&price)
        })
        .count();
    let out = f
        .query(json!({
            "filter": {"all_of": [
                {"not": {"eq": {"field": "color", "value": "red"}}},
                {"one_of": {"field": "country", "values": ["DE", "FR"]}},
                {"range": {"field": "price", "min": {"inclusive": 10}, "max": {"exclusive": 50}}}
            ]},
            "projection": "count_only"
        }))
        .await;
    assert_eq!(out["total"], expected);
    assert!(expected > 0);

    // any_of, exists, missing, match_all
    let any = all
        .iter()
        .filter(|p| field(p, "category") == "toys" || field(p, "brand") == "acme")
        .count();
    let out = f
        .query(json!({ "filter": {"any_of": [
            {"eq": {"field": "category", "value": "toys"}},
            {"eq": {"field": "brand", "value": "acme"}}]}, "projection": "count_only" }))
        .await;
    assert_eq!(out["total"], any);
    for (filter, total) in [
        (json!({"exists": "price"}), 2_000),
        (json!({"missing": "price"}), 0),
        (json!({"match_all": true}), 2_000),
    ] {
        let out = f
            .query(json!({ "filter": filter, "projection": "count_only" }))
            .await;
        assert_eq!(out["total"], total);
    }

    // sort by a number, descending, with the key as the tie-break (ascending)
    let mut by_price: Vec<&Product> = all.iter().collect();
    by_price.sort_by(|a, b| {
        num(b, "price")
            .partial_cmp(&num(a, "price"))
            .unwrap()
            .then_with(|| a.key.cmp(&b.key))
    });
    let out = f
        .query(json!({ "sort": [{"field": "price", "order": "desc"}], "limit": 5 }))
        .await;
    assert_eq!(out["total"], 2_000);
    let want: Vec<String> = by_price.iter().take(5).map(|p| p.key.clone()).collect();
    assert_eq!(row_keys(&out), want);

    // paging: offset and limit take the next slice of the same order
    let out = f
        .query(
            json!({ "sort": [{"field": "price", "order": "desc"}], "offset": 5, "limit": 5,
                       "projection": {"fields": ["price", "brand"]} }),
        )
        .await;
    let want: Vec<String> = by_price
        .iter()
        .skip(5)
        .take(5)
        .map(|p| p.key.clone())
        .collect();
    assert_eq!(row_keys(&out), want);
    let first = &out["rows"][0]["fields"];
    assert_eq!(first.as_object().unwrap().len(), 2);
    assert_eq!(
        first["price"].as_str().unwrap().parse::<f64>().unwrap(),
        num(by_price[5], "price")
    );
    let keys = f
        .query(json!({ "sort": [{"field": "created_at"}], "limit": 3, "projection": "keys_only" }))
        .await;
    assert_eq!(keys["rows"][0]["fields"], json!({}));
    f.stop().await;
}

#[tokio::test]
async fn group_by_with_every_reducer() {
    let f = Fixture::master().await;
    f.seed(2_000, 9).await;
    let all = products(9, 2_000);
    let out = f
        .query(json!({
            "group_by": ["category"],
            "reducers": [
                {"kind": "count"},
                {"kind": "sum", "field": "price"},
                {"kind": "min", "field": "price"},
                {"kind": "max", "field": "price"},
                {"kind": "avg", "field": "price"}
            ],
            "group_sort": [{"reducer": 0, "order": "desc"}, {"field": "category"}]
        }))
        .await;
    assert_eq!(out["total"], 10);
    let groups = out["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 10);
    let mut counts = Vec::new();
    for g in groups {
        let category = g["values"][0].as_str().unwrap();
        let members: Vec<f64> = all
            .iter()
            .filter(|p| field(p, "category") == category)
            .map(|p| num(p, "price"))
            .collect();
        let reduced = g["reduced"].as_array().unwrap();
        let count = reduced[0]["count"].as_u64().unwrap();
        counts.push(count);
        assert_eq!(count as usize, members.len());
        let sum: f64 = members.iter().sum();
        let near = |a: f64, b: f64| (a - b).abs() <= 1e-6 * b.abs().max(1.0);
        assert!(near(reduced[1]["number"].as_f64().unwrap(), sum));
        assert!(near(
            reduced[2]["number"].as_f64().unwrap(),
            members.iter().cloned().fold(f64::INFINITY, f64::min)
        ));
        assert!(near(
            reduced[3]["number"].as_f64().unwrap(),
            members.iter().cloned().fold(f64::NEG_INFINITY, f64::max)
        ));
        assert!(near(
            reduced[4]["number"].as_f64().unwrap(),
            sum / members.len() as f64
        ));
    }
    assert_eq!(counts.iter().sum::<u64>(), 2_000);
    assert!(
        counts.windows(2).all(|w| w[0] >= w[1]),
        "sorted by count, descending"
    );

    // Two group-by fields with paging of the groups; the missing group has a null value.
    let out = f
        .query(
            json!({ "group_by": ["category", "color"], "reducers": [{"kind": "count"}],
                       "group_sort": [{"field": "category"}, {"field": "color"}], "limit": 4 }),
        )
        .await;
    assert_eq!(out["total"], 80);
    assert_eq!(out["groups"].as_array().unwrap().len(), 4);
    let none = f
        .query(json!({ "filter": {"missing": "price"}, "group_by": ["category"], "reducers": [{"kind": "avg", "field": "price"}] }))
        .await;
    assert_eq!(none["groups"], json!([]));
    f.stop().await;
}

#[tokio::test]
async fn bad_queries_are_400_and_unknown_things_are_404() {
    let f = Fixture::master().await;
    f.seed(100, 1).await;
    let (status, body) = f
        .call(
            "POST",
            "/api/data/query",
            Some(json!({ "filter": {"eq": {"field": "nope", "value": "x"}} })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, _) = f
        .call(
            "POST",
            "/api/data/query",
            Some(json!({ "collection": "ghosts" })),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = f
        .call(
            "POST",
            "/api/data/query",
            Some(json!({ "group_sort": [{"order": "asc"}] })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = f
        .call(
            "POST",
            "/api/data/query",
            Some(json!({ "filter": {"eq": {"field": "price", "value": [1]}} })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = f
        .call("POST", "/api/data/query", Some(json!({ "bogus": 1 })))
        .await;
    assert_eq!(status, StatusCode::OK, "unknown fields are ignored");
    let (status, _) = f.call("GET", "/api/data/jobs/999", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = f
        .call("POST", "/api/data/seed", Some(json!({ "batch_size": 0 })))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    f.stop().await;
}

#[tokio::test]
async fn product_tags_match_individual_tokens() {
    let f = Fixture::master().await;
    f.seed(1, 1).await;
    let (status, reply) = f
        .call(
            "PUT",
            "/api/data/records/tag-example",
            Some(json!({ "fields": {"tags": "smart,organic,handmade"} })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    for (filter, expected) in [
        (json!({"eq": {"field": "tags", "value": "organic"}}), true),
        (
            json!({"one_of": {"field": "tags", "values": ["smart", "organic"]}}),
            true,
        ),
        (json!({"eq": {"field": "tags", "value": "organ"}}), false),
    ] {
        let out = f.query(json!({"filter": filter})).await;
        assert_eq!(
            row_keys(&out).iter().any(|key| key == "tag-example"),
            expected
        );
    }
    f.stop().await;
}

#[tokio::test]
async fn single_records_can_be_written_read_and_deleted() {
    let f = Fixture::master().await;
    f.seed(10, 1).await;
    let (status, put) = f
        .call(
            "PUT",
            "/api/data/records/hand-made?acks=leader",
            Some(json!({ "fields": {"category": "books", "price": 12.5, "stock": 3} })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["generations"][0]["partition"], 0);
    let (_, got) = f.call("GET", "/api/data/records/hand-made", None).await;
    assert_eq!(got["found"], true);
    assert_eq!(
        got["fields"],
        json!({ "category": "books", "price": "12.5", "stock": "3" })
    );
    assert_eq!(got["generations"][0]["partition"], 0);
    let (status, bad) = f
        .call(
            "PUT",
            "/api/data/records/x",
            Some(json!({ "fields": {"price": "cheap"} })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    let (status, _) = f
        .call("PUT", "/api/data/records/x", Some(json!({ "fields": {} })))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (_, deleted) = f.call("DELETE", "/api/data/records/hand-made", None).await;
    assert_eq!(deleted["deleted"], true);
    let (_, again) = f.call("DELETE", "/api/data/records/hand-made", None).await;
    assert_eq!(again["deleted"], false);
    let (status, gone) = f.call("GET", "/api/data/records/hand-made", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gone["found"], false);
    f.stop().await;
}

#[tokio::test]
async fn churn_changes_adds_and_deletes_records() {
    let f = Fixture::master().await;
    let (status, _) = f.call("POST", "/api/data/churn", None).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "nothing to churn before a seed"
    );
    f.seed(1_000, 2).await;
    let before = f.call("GET", "/api/data/records/p-1", None).await.1;
    let (status, job) = f
        .call(
            "POST",
            "/api/data/churn",
            Some(json!({ "update_share": 1.0, "add": 100, "delete": 50 })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(job["kind"], "churn");
    assert_eq!(job["state"], "done", "{job}");
    // Every key but the 50 that are deleted is rewritten once, 100 are added, 50 deleted.
    assert_eq!(job["total"], 1_100);
    assert_eq!(job["done"], 1_100);
    let total = f.query(json!({ "projection": "count_only" })).await["total"]
        .as_u64()
        .unwrap();
    assert_eq!(total, 1_050);
    // The new records exist (unless deleted by chance, which is unlikely for all of them).
    let added = f
        .query(json!({ "filter": {"eq": {"field": "category", "value": dummy::product(2, 1_050).fields[0].1}},
                       "projection": "count_only" }))
        .await;
    assert!(added["total"].as_u64().unwrap() > 0);
    // An update share of 1.0 draws a record per existing key, so many records changed.
    let mut changed = 0;
    for n in 0..50 {
        let now = f
            .call("GET", &format!("/api/data/records/p-{n}"), None)
            .await
            .1;
        if now["found"] == true && now["fields"]["tags"] != json!(dummy::product(2, n).fields[4].1)
        {
            changed += 1;
        }
    }
    assert!(changed > 10, "{changed} of 50 changed");
    assert_eq!(before["found"], true);
    f.stop().await;
}

#[tokio::test]
async fn a_replica_serves_replica_reads_and_refuses_master_reads() {
    let master = Fixture::master().await;
    let replica = Fixture::replica_of(&master).await;
    master.seed(1_500, 4).await;
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, out) = replica
            .call(
                "POST",
                "/api/data/query",
                Some(json!({ "projection": "count_only", "read_preference": "replica_ok" })),
            )
            .await;
        if status == StatusCode::OK && out["total"] == 1_500 {
            break;
        }
        assert!(
            Instant::now() < until,
            "replica did not catch up: {status} {out}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let out = replica
        .query(
            json!({ "filter": {"eq": {"field": "category", "value": "books"}},
                       "sort": [{"field": "price"}], "limit": 3, "read_preference": "replica_ok" }),
        )
        .await;
    assert_eq!(out["rows"].as_array().unwrap().len(), 3);
    let (status, rec) = replica
        .call(
            "GET",
            "/api/data/records/p-3?read_preference=replica_ok",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rec["found"], true);
    // A master read, and every write, is refused by a replica.
    let (status, body) = replica
        .call(
            "POST",
            "/api/data/query",
            Some(json!({ "projection": "count_only" })),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, _) = replica
        .call(
            "PUT",
            "/api/data/records/z",
            Some(json!({ "fields": {"category": "books"} })),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    replica.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn seeding_fifty_thousand_records_runs_in_the_background_and_is_timed() {
    let f = Fixture::master().await;
    let started = Instant::now();
    let (status, job) = f
        .call(
            "POST",
            "/api/data/seed",
            Some(json!({ "count": 50_000, "seed": 1, "acks": "leader" })),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "more than the inline limit runs in the background"
    );
    assert_eq!(job["total"], 50_000);
    // Progress can be watched while it runs.
    let id = job["id"].as_u64().unwrap();
    let mut progress = BTreeMap::new();
    let done = loop {
        let (_, now) = f.call("GET", &format!("/api/data/jobs/{id}"), None).await;
        progress.insert(now["done"].as_u64().unwrap(), ());
        if now["state"] != "running" {
            break now;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let wall = started.elapsed();
    assert_eq!(done["state"], "done", "{done}");
    assert_eq!(done["done"], 50_000);
    assert_eq!(done["rejected"], 0);
    eprintln!(
        "SEED 50000: {} ms (job elapsed_ms {}, {} records/s, {} distinct progress readings)",
        wall.as_millis(),
        done["elapsed_ms"],
        done["records_per_sec"],
        progress.len()
    );
    let total = f.query(json!({ "projection": "count_only" })).await;
    assert_eq!(total["total"], 50_000);
    f.stop().await;
}

#[tokio::test]
async fn churn_never_brings_deleted_records_back() {
    let f = Fixture::master().await;
    f.seed(1_000, 2).await;
    let (_, job) = f
        .call(
            "POST",
            "/api/data/churn",
            Some(json!({ "update_share": 0.0, "add": 0, "delete": 300 })),
        )
        .await;
    assert_eq!(job["state"], "done", "{job}");
    assert_eq!(job["total"], 300);
    assert_eq!(
        f.query(json!({ "projection": "count_only" })).await["total"],
        700
    );
    // Rewriting every key leaves the deleted ones deleted and rewrites the others exactly once.
    let (_, job) = f
        .call(
            "POST",
            "/api/data/churn",
            Some(json!({ "update_share": 1.0, "add": 0, "delete": 0 })),
        )
        .await;
    assert_eq!(job["total"], 700, "{job}");
    assert_eq!(job["done"], 700);
    assert_eq!(
        f.query(json!({ "projection": "count_only" })).await["total"],
        700
    );
    // A bigger delete than what is left deletes only what is left.
    let (_, job) = f
        .call(
            "POST",
            "/api/data/churn",
            Some(json!({ "update_share": 0.0, "add": 0, "delete": 5_000 })),
        )
        .await;
    assert_eq!(job["total"], 700, "{job}");
    assert_eq!(
        f.query(json!({ "projection": "count_only" })).await["total"],
        0
    );
    f.stop().await;
}

#[tokio::test]
async fn one_seed_or_churn_runs_at_a_time() {
    let f = Fixture::master().await;
    let (status, job) = f
        .call(
            "POST",
            "/api/data/seed",
            Some(json!({ "count": 30_000, "seed": 1 })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, body) = f
        .call("POST", "/api/data/seed", Some(json!({ "count": 10 })))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, _) = f.call("POST", "/api/data/churn", None).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let done = f.wait_job(&job).await;
    assert_eq!(done["state"], "done");
    // The work does not depend on the caller: a finished job lets the next one start.
    let (status, _) = f
        .call(
            "POST",
            "/api/data/churn",
            Some(json!({ "add": 5, "delete": 0, "update_share": 0.0 })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    f.stop().await;
}

#[tokio::test]
async fn a_failed_inline_job_is_an_http_error_with_the_job() {
    // Nothing listens on this address.
    let service = Arc::new(DataService::new("http://127.0.0.1:1", system_clock()).unwrap());
    let app = data::router(service);
    let request = Request::builder()
        .method("POST")
        .uri("/api/data/seed")
        .header("content-type", "application/json")
        .body(Body::from(json!({ "count": 10 }).to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["job"]["state"], "failed");
    assert!(
        body["error"].as_str().unwrap().contains("Unavailable"),
        "{body}"
    );
    assert_eq!(body["job"]["error"], body["error"]);
}

#[tokio::test]
async fn keys_may_contain_slashes_and_match_all_must_be_true() {
    let f = Fixture::master().await;
    f.seed(5, 1).await;
    let (status, _) = f
        .call(
            "PUT",
            "/api/data/records/user/42",
            Some(json!({ "fields": {"category": "books"} })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, got) = f.call("GET", "/api/data/records/user/42", None).await;
    assert_eq!(got["found"], true);
    assert_eq!(got["key"], "user/42");
    let (status, _) = f
        .call(
            "POST",
            "/api/data/query",
            Some(json!({ "filter": {"match_all": false} })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    f.stop().await;
}

#[tokio::test]
async fn the_data_routes_refuse_blind_and_cross_site_writes() {
    let f = Fixture::master().await;
    let blind = Request::builder()
        .method("POST")
        .uri("/api/data/seed")
        .header("host", "localhost:8080")
        .header("content-type", "text/plain")
        .body(Body::from("{}"))
        .unwrap();
    let response = f.app.clone().oneshot(blind).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let foreign = Request::builder()
        .method("DELETE")
        .uri("/api/data/records/p-1")
        .header("host", "localhost:8080")
        .header("origin", "http://evil.example")
        .header("x-playground", "1")
        .body(Body::empty())
        .unwrap();
    let response = f.app.clone().oneshot(foreign).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

/// `METHOD /path` of every call of `api` in `deploy/playground/test.sh`.
fn platform_test_calls() -> BTreeSet<String> {
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/playground/test.sh"
    );
    let script = std::fs::read_to_string(script).unwrap();
    let mut calls = BTreeSet::new();
    for call in script.split("api ").skip(1) {
        let mut words = call.split([' ', ')', '\n']);
        let (method, path) = (words.next().unwrap(), words.next().unwrap_or_default());
        if path.starts_with("/api/") {
            calls.insert(format!("{method} {path}"));
        }
    }
    calls
}

#[tokio::test]
async fn the_platform_test_calls_work() {
    // The script needs a cluster, so its calls run here, in its order, with what it reads of the
    // answers. A call that is added to it must be added here.
    let expected = [
        "GET /api/cluster",
        "GET /api/events",
        "POST /api/actions/delete-master",
        "POST /api/data/query",
        "POST /api/data/seed",
    ];
    assert_eq!(
        platform_test_calls().iter().collect::<Vec<_>>(),
        expected,
        "left: deploy/playground/test.sh"
    );

    let mut f = Fixture::master().await;
    let cluster = crate::cluster_support::fixture();
    // One app, as in the binary.
    f.app = cluster.app.clone().merge(f.app.clone());
    // `acks` of `all` needs a replica in sync; the script waits for its cluster too.
    let replica = Fixture::replica_of(&f).await;
    let until = Instant::now() + Duration::from_secs(20);
    let one = json!({ "count": 1, "seed": 1, "acks": "all" });
    while f.call("POST", "/api/data/seed", Some(one.clone())).await.0 != StatusCode::OK {
        assert!(Instant::now() < until, "the replica is not in sync");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ok = async |method: &str, path: &str, body: Option<Value>| {
        let (status, out) = f.call(method, path, body).await;
        assert_eq!(status, StatusCode::OK, "{method} {path}: {out}");
        out
    };

    let view = ok("GET", "/api/cluster", None).await;
    let partitions = view["partitions"].as_array().unwrap();
    assert_eq!(partitions.len(), 2);
    for partition in partitions {
        let pods = partition["pods"].as_array().unwrap();
        assert_eq!(pods.len(), 3);
        assert_eq!(pods.iter().filter(|p| p["role"] == "master").count(), 1);
    }
    assert_eq!(partitions[0]["master"], "rations-p0-0");
    assert_eq!(partitions[0]["generation"], 1);
    assert_eq!(view["shards_per_collection"], 8);
    assert_eq!(view["minio"]["desired_replicas"], 1);

    let body = json!({ "count": 1_000, "seed": 1, "acks": "all" });
    let job = ok("POST", "/api/data/seed", Some(body)).await;
    assert_eq!(job["state"], "done");
    assert_eq!((&job["done"], &job["rejected"]), (&json!(1_000), &json!(0)));
    for read in ["master", "replica_ok"] {
        let body = json!({ "limit": 0, "projection": "count_only", "read_preference": read });
        let out = ok("POST", "/api/data/query", Some(body)).await;
        assert_eq!(out["total"], 1_000, "{read}");
    }
    let body = json!({ "group_by": ["category"], "reducers": [{ "kind": "count" }] });
    let out = ok("POST", "/api/data/query", Some(body)).await;
    let groups = out["groups"].as_array().unwrap().iter();
    let sum: u64 = groups
        .map(|g| g["reduced"][0]["count"].as_u64().unwrap())
        .sum();
    assert_eq!(sum, 1_000);

    let body = json!({ "partition": 0 });
    let out = ok("POST", "/api/actions/delete-master", Some(body)).await;
    assert_eq!(out["deleted"], json!(["rations-p0-0"]));
    {
        use crate::cluster_support::{lease, master, replica};
        let mut pods = cluster.status.0.lock();
        pods.insert("10.0.0.0".into(), Ok(replica(0, 0, 1, 2)));
        pods.insert("10.0.0.1".into(), Ok(master(0, 1, 2)));
        pods.insert("10.0.0.2".into(), Ok(replica(0, 2, 1, 2)));
        cluster.kube.0.lock().leases[0] = lease(0, "rations-p0-1", 1);
    }
    let view = ok("GET", "/api/cluster", None).await;
    let partition = &view["partitions"][0];
    assert_eq!(partition["master"], "rations-p0-1");
    assert_eq!(partition["generation"], 2);
    assert_eq!(partition["last_change_reason"], "failover");
    let events = ok("GET", "/api/events", None).await;
    let events = events["events"].as_array().unwrap();
    for kind in ["action", "leader_changed"] {
        assert!(
            events.iter().any(|e| e["kind"] == kind),
            "{kind}: {events:?}"
        );
    }
    replica.stop().await;
    f.stop().await;
}
