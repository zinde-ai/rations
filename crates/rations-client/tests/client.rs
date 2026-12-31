//! The client against a three-partition cluster: balancing, retries, errors and the calls of
//! indexes and hashes (T217).

mod support;

use std::time::Duration;

use rations_client::{
    AggregateOptions, Client, ClientConfig, HashEntry, HashSetManyReport, IndexDefinition,
    IndexField, Order, RetryPolicy, SearchOptions,
};
use rations_server::pb::{self, data_client::DataClient};
use support::{cluster, nodes, proxy, Mode};
use tonic::codegen::tokio_stream::{self, StreamExt};

fn fast(endpoints: Vec<String>) -> ClientConfig {
    ClientConfig::new(endpoints)
        .timeout(Duration::from_secs(5))
        .down_for(Duration::from_secs(30))
        .retry(RetryPolicy {
            max_attempts: 4,
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(20),
        })
}

fn addrs<'a>(proxies: impl IntoIterator<Item = &'a support::Proxy>) -> Vec<String> {
    proxies.into_iter().map(|p| p.addr.to_string()).collect()
}

async fn proxies(pods: &[std::net::SocketAddr], mode: Mode) -> Vec<support::Proxy> {
    let mut out = Vec::new();
    for pod in pods {
        out.push(proxy(*pod, mode).await);
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_are_spread_over_the_pods_and_reach_every_partition() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    for i in 0..30 {
        let key = format!("k:{i}");
        assert_eq!(
            client
                .hash_set(&key, &[("n", i.to_string().as_bytes())])
                .await
                .unwrap(),
            1
        );
    }
    for i in 0..30 {
        let got = client.hash_get(&format!("k:{i}"), "n").await.unwrap();
        assert_eq!(got, Some(i.to_string().into_bytes()));
    }
    let stats = client.pods();
    assert_eq!(stats.len(), 3);
    assert!(
        stats.iter().all(|p| p.calls >= 10 && p.failures == 0),
        "{stats:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_that_goes_away_is_skipped_and_the_calls_go_on() {
    let pods = cluster(3).await;
    let proxies = proxies(&pods, Mode::Forward).await;
    let client = Client::connect(fast(addrs(&proxies))).await.unwrap();
    for i in 0..6 {
        client
            .hash_set(&format!("a:{i}"), &[("f", b"v")])
            .await
            .unwrap();
    }
    // The first pod is cut off from the client (the pod itself runs, for the other pods).
    proxies[0].kill();
    for i in 0..30 {
        let key = format!("b:{i}");
        client.hash_set(&key, &[("f", b"v")]).await.unwrap();
        assert_eq!(
            client.hash_get(&key, "f").await.unwrap(),
            Some(b"v".to_vec())
        );
    }
    // Once it is set aside, a call that must not repeat goes to the others.
    assert_eq!(client.hash_increment("count", "n", 2).await.unwrap(), 2);
    assert_eq!(client.hash_increment("count", "n", 3).await.unwrap(), 5);
    let stats = client.pods();
    assert!(stats[0].failures >= 1, "{stats:?}");
    assert!(stats[1].calls > 20 && stats[2].calls > 20, "{stats:?}");
    // Everything written before is still readable.
    assert_eq!(
        client.hash_get("a:3", "f").await.unwrap(),
        Some(b"v".to_vec())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_must_not_repeat_is_not_tried_again_after_the_request_was_sent() {
    let pods = cluster(3).await;
    let swallow = proxy(pods[0], Mode::Swallow).await;
    let good = proxy(pods[1], Mode::Forward).await;
    let client = Client::connect(fast(vec![swallow.addr.to_string(), good.addr.to_string()]))
        .await
        .unwrap();
    // The first pod takes the request and never answers: the increment may have been applied.
    let error = client.hash_increment("k", "n", 1).await.unwrap_err();
    assert!(error.is_unavailable(), "{error}");
    assert_eq!(good.accepted(), 0, "the call was not sent to another pod");
    // A write that is the same when run twice is tried again on the next pod.
    let client = Client::connect(fast(vec![swallow.addr.to_string(), good.addr.to_string()]))
        .await
        .unwrap();
    assert_eq!(client.hash_set("k", &[("f", b"v")]).await.unwrap(), 1);
    assert!(good.accepted() >= 1);
    assert_eq!(swallow.accepted(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn suggest_add_is_tried_again_only_without_incr() {
    let pods = cluster(3).await;
    let swallow = proxy(pods[0], Mode::Swallow).await;
    let good = proxy(pods[1], Mode::Forward).await;
    let endpoints = vec![swallow.addr.to_string(), good.addr.to_string()];
    let client = Client::connect(fast(endpoints.clone())).await.unwrap();
    let error = client
        .suggest_add("d", "shoes", 1.0, true, None)
        .await
        .unwrap_err();
    assert!(error.is_unavailable(), "{error}");
    assert_eq!(good.accepted(), 0, "the call was not sent to another pod");
    let client = Client::connect(fast(endpoints)).await.unwrap();
    let size = client.suggest_add("d", "shoes", 1.0, false, None).await;
    assert_eq!(size.unwrap(), 1);
    assert_eq!(swallow.accepted(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_deadline_covers_the_whole_call() {
    // The pods take a request, answer nothing and close the connection after 300 ms.
    let pods = cluster(1).await;
    let silent = [
        proxy(pods[0], Mode::Swallow).await,
        proxy(pods[0], Mode::Swallow).await,
    ];
    let accepted = || silent.iter().map(support::Proxy::accepted).sum::<usize>();

    // It passes during the first try: no other pod is asked.
    let short = fast(addrs(&silent)).timeout(Duration::from_millis(100));
    let client = Client::connect(short.clone()).await.unwrap();
    let error = client.hash_get("k", "f").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert_eq!(accepted(), 1);
    assert_eq!(client.pods()[0].failures, 1, "the silent pod is set aside");
    let client = Client::connect(short).await.unwrap();
    let error = client.hash_set("k", &[("f", b"v")]).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert_eq!(accepted(), 2);

    // It passes during the second try: that try does not get the whole time again.
    let client = Client::connect(fast(addrs(&silent)).timeout(Duration::from_millis(450)))
        .await
        .unwrap();
    let error = client.hash_get("k", "f").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert_eq!(accepted(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_that_cannot_be_connected_to_is_skipped_for_every_call() {
    let pods = cluster(3).await;
    let dead = proxy(pods[0], Mode::Forward).await;
    dead.kill();
    // Wait for the proxy to stop listening.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let live = proxy(pods[1], Mode::Forward).await;
    let client = Client::connect(fast(vec![dead.addr.to_string(), live.addr.to_string()]))
        .await
        .unwrap();
    // Nothing was sent to the dead pod, so even a call that must not repeat goes on.
    assert_eq!(client.hash_increment("k", "n", 4).await.unwrap(), 4);
    assert_eq!(client.pods()[0].failures, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_no_pod_a_call_fails_unavailable() {
    let dead = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let client = Client::connect(fast(vec![dead.to_string()])).await.unwrap();
    let error = client.hash_get("k", "f").await.unwrap_err();
    assert!(error.is_unavailable(), "{error}");
    let missing = Client::connect(ClientConfig::new(Vec::<String>::new()))
        .await
        .unwrap_err();
    assert!(missing.is_unavailable());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_is_resolved_and_the_addresses_that_do_not_answer_are_skipped() {
    let pods = cluster(3).await;
    // `localhost` may resolve to ::1 as well as 127.0.0.1; the pod listens on the second only.
    let client = Client::connect(fast(vec![format!("localhost:{}", pods[0].port())]))
        .await
        .unwrap();
    for i in 0..5 {
        client
            .hash_set(&format!("n:{i}"), &[("f", b"v")])
            .await
            .unwrap();
    }
    assert_eq!(client.list_keys("n:*").await.unwrap().len(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_keep_their_status_code_and_are_not_tried_again() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    let missing = client.index_info("nope").await.unwrap_err();
    assert!(missing.is_not_found(), "{missing}");
    assert!(
        missing.message().contains("no such index") || missing.message().contains("No such index"),
        "{missing}"
    );
    let bad = client
        .create_index(&IndexDefinition::new("bad"))
        .await
        .unwrap_err();
    assert!(bad.is_invalid_argument(), "{bad}");
    client.hash_set("k", &[("s", b"text")]).await.unwrap();
    let wrong = client.hash_increment("k", "s", 1).await.unwrap_err();
    assert!(wrong.is_invalid_argument(), "{wrong}");
    // Each failed call reached one pod once.
    let calls: u64 = client.pods().iter().map(|p| p.calls).sum();
    assert_eq!(calls, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_above_the_limit_is_not_retried() {
    let pods = nodes(2, |node| node.with_max_calls(1)).await;
    // A call on each pod that waits for more records.
    let mut held = Vec::new();
    for (partition, (addr, node)) in (0..).zip(&pods) {
        let db = node.database();
        let items = db.create_collection("items", rations::schema::Schema::new());
        let items = items.unwrap();
        let mut keys = (0..).map(|i| format!("k{i}"));
        let own = keys.find(|key| rations_server::partition_of(key, 2) == partition);
        let key = own.unwrap();
        let record = pb::BatchRecord {
            key: key.clone(),
            ..Default::default()
        };
        let first = pb::WriteBatchRequest {
            collection: "items".to_owned(),
            records: vec![record],
            ..Default::default()
        };
        let endless = tokio_stream::iter([first]).chain(tokio_stream::pending());
        let mut data = DataClient::connect(format!("http://{addr}")).await.unwrap();
        held.push(tokio::spawn(async move { data.write_batch(endless).await }));
        while !items.exists(&key) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    let endpoints = pods.iter().map(|(addr, _)| addr.to_string()).collect();
    let client = Client::connect(fast(endpoints)).await.unwrap();
    // A read, a write that may be sent twice and one that may not.
    let refused = [
        client.hash_get("h", "f").await.unwrap_err(),
        client.hash_set("h", &[("f", b"v")]).await.unwrap_err(),
        client.hash_increment("h", "n", 1).await.unwrap_err(),
    ];
    for error in refused {
        assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");
        let text = "too many calls at once on this pod (at most 1)";
        assert!(error.message().starts_with(text), "{error}");
    }
    let stats = client.pods();
    let calls: u64 = stats.iter().map(|pod| pod.calls).sum();
    assert_eq!(calls, 3, "{stats:?}");
    // The pods are not set aside.
    assert!(stats.iter().all(|pod| pod.failures == 0), "{stats:?}");
    held.iter().for_each(tokio::task::JoinHandle::abort);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_info_has_the_size() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    let shop = IndexDefinition::new("shop").field(IndexField::tag("cat"));
    client.create_index(&shop).await.unwrap();
    let empty = client.index_info("shop").await.unwrap();
    for i in 0..50 {
        let cat = format!("c{}", i % 5);
        let fields = [("cat", cat.as_bytes())];
        client.hash_set(&format!("s:{i}"), &fields).await.unwrap();
    }
    let info = client.index_info("shop").await.unwrap();
    assert!(info.data_bytes > empty.data_bytes, "{info:?}");
    assert!(info.index_bytes > empty.index_bytes, "{info:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexes_aliases_and_tag_values() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    client
        .create_index(
            &IndexDefinition::new("shop")
                .prefix("item:")
                .default_score(0.5)
                .field(IndexField::text("title").alias("name").weight(2.0))
                .field(IndexField::tag("cat").separator('|'))
                .field(IndexField::numeric("price").sortable()),
        )
        .await
        .unwrap();
    assert_eq!(client.list_indexes().await.unwrap(), ["shop"]);
    for i in 0..12 {
        client
            .hash_set(
                &format!("item:{i}"),
                &[
                    ("title", b"red shoes"),
                    ("cat", format!("c{}|x", i % 2).as_bytes()),
                    ("price", i.to_string().as_bytes()),
                ],
            )
            .await
            .unwrap();
    }
    let info = client.index_info("shop").await.unwrap();
    assert_eq!(
        (info.num_docs, info.default_score, info.prefixes.clone()),
        (12, 0.5, vec!["item:".to_owned()])
    );
    assert_eq!(
        (info.fields[0].alias.as_str(), info.fields[0].weight),
        ("name", Some(2.0))
    );
    assert_eq!(
        client.tag_values("shop", "cat").await.unwrap(),
        [b"c0".to_vec(), b"c1".to_vec(), b"x".to_vec()]
    );
    client
        .alter_index("shop", vec![IndexField::tag("brand")])
        .await
        .unwrap();
    assert_eq!(client.index_info("shop").await.unwrap().fields.len(), 4);
    client.add_alias("store", "shop").await.unwrap();
    assert_eq!(client.index_info("store").await.unwrap().name, "shop");
    client
        .create_index(&IndexDefinition::new("other").field(IndexField::tag("t")))
        .await
        .unwrap();
    client.update_alias("store", "other").await.unwrap();
    assert_eq!(client.index_info("store").await.unwrap().name, "other");
    client.delete_alias("store").await.unwrap();
    assert!(client.index_info("store").await.unwrap_err().is_not_found());
    let exists = client
        .create_index(&IndexDefinition::new("shop").field(IndexField::tag("t")))
        .await
        .unwrap_err();
    assert_eq!(exists.code(), tonic::Code::AlreadyExists);
    client.drop_index("shop", true).await.unwrap();
    client.drop_index("other", false).await.unwrap();
    assert!(client.list_indexes().await.unwrap().is_empty());
    assert!(
        !client.exists("item:1").await.unwrap(),
        "DD deleted the hashes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hashes_keys_and_expiry() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    assert_eq!(
        client
            .hash_set("h", &[("a", b"1"), ("b", b"x")])
            .await
            .unwrap(),
        2
    );
    assert_eq!(client.hash_get("h", "zz").await.unwrap(), None);
    assert_eq!(
        client.hash_get_many("h", &["a", "zz", "b"]).await.unwrap(),
        [Some(b"1".to_vec()), None, Some(b"x".to_vec())]
    );
    let mut all = client.hash_get_all("h").await.unwrap();
    all.sort();
    assert_eq!(
        all,
        [
            ("a".to_owned(), b"1".to_vec()),
            ("b".to_owned(), b"x".to_vec())
        ]
    );
    assert_eq!(
        (
            client.hash_len("h").await.unwrap(),
            client.hash_field_len("h", "b").await.unwrap()
        ),
        (2, 1)
    );
    assert!(client.hash_has("h", "a").await.unwrap() && !client.hash_has("h", "q").await.unwrap());
    let mut names = client.hash_field_names("h").await.unwrap();
    names.sort();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(client.hash_field_values("h").await.unwrap().len(), 2);
    assert!(
        client.hash_set_if_absent("h", "c", b"3").await.unwrap()
            && !client.hash_set_if_absent("h", "c", b"4").await.unwrap()
    );
    assert_eq!(client.hash_increment("h", "a", 4).await.unwrap(), 5);
    assert_eq!(
        client.hash_increment_float("h", "f", 1.5).await.unwrap(),
        "1.5"
    );
    assert_eq!(client.hash_random_fields("h", None).await.unwrap().len(), 1);
    assert_eq!(
        client
            .hash_random_fields("h", Some(10))
            .await
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        client.hash_fields_matching("h", Some("a*")).await.unwrap(),
        [("a".to_owned(), b"5".to_vec())]
    );
    assert_eq!(client.hash_remove("h", &["a", "zz"]).await.unwrap(), 1);
    assert_eq!(client.list_keys("h*").await.unwrap(), ["h"]);
    assert_eq!(client.exists_many(&["h", "nope"]).await.unwrap(), 1);

    assert!(client.expire("h", Duration::from_secs(100)).await.unwrap());
    let left = client.ttl("h").await.unwrap().unwrap();
    assert!(
        left > Duration::from_secs(90) && left <= Duration::from_secs(100),
        "{left:?}"
    );
    assert!(client.persist("h").await.unwrap());
    assert_eq!(client.ttl("h").await.unwrap(), None);
    let at = std::time::SystemTime::now() + Duration::from_secs(60);
    assert!(client.expire_at("h", at).await.unwrap());
    assert!(client.ttl("h").await.unwrap().is_some());
    assert!(client.delete("h").await.unwrap() && !client.delete("h").await.unwrap());
    assert!(!client.expire("h", Duration::from_secs(5)).await.unwrap());
    client.hash_set("x", &[("f", b"v")]).await.unwrap();
    client.hash_set("y", &[("f", b"v")]).await.unwrap();
    assert_eq!(client.delete_many(&["x", "y", "z"]).await.unwrap(), 2);
}

/// Redis command names (and the `ft_` prefix of the search module's commands) that no public
/// method of the client may carry.
const REDIS_NAMES: &[&str] = &[
    "hset",
    "hget",
    "hmget",
    "hgetall",
    "hdel",
    "hsetnx",
    "hexists",
    "hlen",
    "hkeys",
    "hvals",
    "hstrlen",
    "hincrby",
    "hincrbyfloat",
    "hrandfield",
    "hscan",
    "del",
    "keys",
    "mget",
    "mset",
    "setnx",
    "incr",
    "incrby",
    "pttl",
    "expireat",
    "cursor_gc",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_then_search() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    let shop = IndexDefinition::new("shop")
        .prefix("item:")
        .field(IndexField::text("title"))
        .field(IndexField::numeric("price").sortable());
    client.create_index(&shop).await.unwrap();
    let report = client
        .hash_set_many(&[
            ("item:1", &[("title", b"red shoes"), ("price", b"30")]),
            ("item:2", &[("title", b"blue shoes"), ("price", b"20")]),
            ("item:3", &[("title", b"red hat"), ("price", b"cheap")]),
            ("item:4", &[]),
            ("item:2", &[("title", b"red boots")]),
            ("other", &[("title", b"red")]),
        ])
        .await
        .unwrap();
    assert_eq!((report.written, report.new_fields), (4, 5));
    let rejected: Vec<&str> = report.rejected.iter().map(|(key, _)| &**key).collect();
    assert_eq!(rejected, ["item:3", "item:4"]);
    let price: &[(&str, &[u8])] = &[("price", b"cheap")];
    let alone = client.hash_set("item:3", price).await.unwrap_err();
    assert_eq!(report.rejected[0].1, alone.message());

    let options = SearchOptions::new().sort_by("price", Order::Asc);
    let found = client.search("shop", "red", &options).await.unwrap();
    let keys: Vec<&str> = found.documents.iter().map(|d| d.key.as_str()).collect();
    assert_eq!(keys, ["item:2", "item:1"]);

    let nothing = client.hash_set_many(&[]).await.unwrap();
    assert_eq!(nothing, HashSetManyReport::default());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_splits_big_inputs() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    let value = vec![b'x'; 100_000];
    let keys: Vec<String> = (0..100).map(|i| format!("big:{i}")).collect();
    let fields: &[(&str, &[u8])] = &[("v", &value)];
    let mut entries: Vec<_> = keys.iter().map(|k| (k.as_str(), fields)).collect();
    // The last entry changes the first hash, in another request.
    entries.push(("big:0", &[("v", b"last")]));
    let report = client.hash_set_many(&entries).await.unwrap();
    assert_eq!((report.written, report.new_fields), (101, 100));
    assert!(report.rejected.is_empty());
    let calls: u64 = client.pods().iter().map(|p| p.calls).sum();
    assert_eq!(calls, 4, "10 MB in requests of 3 MiB");
    assert_eq!(
        client.hash_get("big:0", "v").await.unwrap(),
        Some(b"last".to_vec())
    );
    for key in &keys[1..] {
        assert_eq!(
            client.hash_field_len(key, "v").await.unwrap(),
            value.len(),
            "{key}"
        );
    }

    // An entry too big for any request fails, and the error says what was done before it.
    let huge = vec![b'x'; 5 << 20];
    let huge: &[(&str, &[u8])] = &[("v", &huge)];
    let error = client
        .hash_set_many(&[("small", &[("v", b"1")]), ("huge", huge)])
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::OutOfRange, "{error}");
    let done = "(the first 1 of 2 entries are done, 1 of them written)";
    assert!(error.message().ends_with(done), "{error}");
    assert_eq!(
        client.hash_get("small", "v").await.unwrap(),
        Some(b"1".to_vec())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_is_tried_again_on_another_pod() {
    let pods = cluster(3).await;
    let swallow = proxy(pods[0], Mode::Swallow).await;
    let good = proxy(pods[1], Mode::Forward).await;
    let endpoints = vec![swallow.addr.to_string(), good.addr.to_string()];
    let client = Client::connect(fast(endpoints)).await.unwrap();
    let report = client
        .hash_set_many(&[("a", &[("f", b"1")]), ("b", &[("f", b"2")])])
        .await
        .unwrap();
    assert_eq!(report.written, 2);
    assert_eq!(
        client.hash_get("b", "f").await.unwrap(),
        Some(b"2".to_vec())
    );
}

/// Tiny entries: tens of thousands refused, over two requests, with an answer of more than 4 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_reports_many_rejected_entries_in_order() {
    let pods = cluster(3).await;
    let client = Client::connect(
        fast(pods.iter().map(ToString::to_string).collect()).timeout(Duration::from_secs(60)),
    )
    .await
    .unwrap();
    let keys: Vec<String> = (0..70_000).map(|i| format!("{i:0>40}")).collect();
    let good: &[(&str, &[u8])] = &[("f", b"1")];
    let entries: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| (key.as_str(), if i % 1000 == 0 { good } else { &[] }))
        .collect();
    let report = client.hash_set_many(&entries).await.unwrap();
    let calls: u64 = client.pods().iter().map(|p| p.calls).sum();
    assert_eq!(calls, 2);
    assert_eq!((report.written, report.new_fields), (70, 70));
    let refused = report.rejected.iter().map(|(key, _)| key);
    let want = keys
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 1000 != 0)
        .map(|(_, key)| key);
    assert!(refused.eq(want), "{} rejected", report.rejected.len());
}

/// An entry over the split size and under the server's limit, for every partition (so it is
/// forwarded), between small entries that change the same hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_takes_entries_between_the_split_and_the_limit() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(vec![pods[0].to_string()]))
        .await
        .unwrap();
    let value = vec![b'x'; (4 << 20) - 1000];
    let big: &[(&str, &[u8])] = &[("v", &value), ("w", b"big")];
    let keys: Vec<String> = (0..6).map(|i| format!("k:{i}")).collect();
    let mut entries: Vec<HashEntry<'_>> = Vec::new();
    for key in &keys {
        entries.push((key, &[("v", b"before"), ("w", b"before")]));
        entries.push((key, big));
        entries.push((key, &[("w", b"after")]));
    }
    let report = client.hash_set_many(&entries).await.unwrap();
    assert_eq!((report.written, report.new_fields), (18, 12));
    for key in &keys {
        assert_eq!(client.hash_field_len(key, "v").await.unwrap(), value.len());
        let w = client.hash_get(key, "w").await.unwrap();
        assert_eq!(w, Some(b"after".to_vec()), "{key}");
    }
}

/// The only pod goes away in the middle of a load: the error counts what was done, all of that is
/// stored, and the same load made again completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_says_what_was_done_when_the_pod_goes_away() {
    let pods = cluster(1).await;
    let between = proxy(pods[0], Mode::Forward).await;
    let client = Client::connect(fast(vec![between.addr.to_string()]))
        .await
        .unwrap();
    let direct = Client::connect(fast(vec![pods[0].to_string()]))
        .await
        .unwrap();
    let value = vec![b'x'; 2 << 20];
    let keys: Vec<String> = (0..40).map(|i| format!("big:{i}")).collect();
    let fields: &[(&str, &[u8])] = &[("v", &value)];
    let entries: Vec<_> = keys.iter().map(|k| (k.as_str(), fields)).collect();
    // Killed once the third request is stored, so the second is certainly done.
    let kill = async {
        while !direct.exists("big:2").await.unwrap() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        between.kill();
    };
    let (result, ()) = tokio::join!(client.hash_set_many(&entries), kill);
    let error = result.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    let done: usize = error
        .message()
        .split_once("(the first ")
        .and_then(|(_, rest)| rest.split_once(" of 40 entries are done, "))
        .unwrap_or_else(|| panic!("{error}"))
        .0
        .parse()
        .unwrap();
    assert!((2..40).contains(&done), "{error}");
    assert!(
        error
            .message()
            .ends_with(&format!("{done} of them written)")),
        "{error}"
    );
    for key in &keys[..done] {
        assert_eq!(direct.hash_field_len(key, "v").await.unwrap(), value.len());
    }
    let report = direct.hash_set_many(&entries).await.unwrap();
    assert_eq!(report.written, 40);
    assert!(report.new_fields <= 40 - done, "{report:?}");
    assert_eq!(direct.list_keys("big:*").await.unwrap().len(), 40);
}

/// Loads of the same keys at the same time through different pods: every hash is one of the
/// entries written, never a mix of two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_from_concurrent_writers_never_mixes_entries() {
    let pods = cluster(3).await;
    let keys: Vec<String> = (0..200).map(|i| format!("k:{i}")).collect();
    let mut writers = Vec::new();
    for writer in 0..6usize {
        let keys = keys.clone();
        let pod = pods[writer % 3].to_string();
        writers.push(tokio::spawn(async move {
            let client = Client::connect(fast(vec![pod])).await.unwrap();
            let mut new = 0;
            for round in 0..5 {
                let value = format!("{writer}-{round}").into_bytes();
                let fields: &[(&str, &[u8])] = &[("a", &value), ("b", &value)];
                let entries: Vec<_> = keys.iter().map(|k| (k.as_str(), fields)).collect();
                let report = client.hash_set_many(&entries).await.unwrap();
                assert_eq!(report.written, 200);
                new += report.new_fields;
            }
            new
        }));
    }
    let mut new = 0;
    for writer in writers {
        new += writer.await.unwrap();
    }
    assert_eq!(new, 400, "each field is new once");
    let client = Client::connect(fast(vec![pods[0].to_string()]))
        .await
        .unwrap();
    for key in &keys {
        let got = client.hash_get_many(key, &["a", "b"]).await.unwrap();
        assert!(got[0].is_some() && got[0] == got[1], "{key}: {got:?}");
    }
}

/// Odd keys, names and values, and a hash that expires: the same as `hash_set` for each entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_matches_hash_set_for_odd_entries() {
    let entries: &[HashEntry<'_>] = &[
        ("", &[("f", b"1")]),
        ("k", &[("", b""), ("f", b"\xff\x00")]),
        ("ключ:\u{1f45f}\0", &[("поле\u{301}", "é".as_bytes())]),
        ("twice", &[("f", b"1"), ("f", b"2")]),
        ("ttl", &[("f", b"2")]),
    ];
    let mut outcomes = Vec::new();
    for many in [true, false] {
        let pods = cluster(3).await;
        let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
            .await
            .unwrap();
        client.hash_set("ttl", &[("old", b"1")]).await.unwrap();
        assert!(client
            .expire("ttl", Duration::from_secs(900))
            .await
            .unwrap());
        let (mut written, mut new, mut rejected) = (0, 0, Vec::new());
        if many {
            let report = client.hash_set_many(entries).await.unwrap();
            (written, new, rejected) = (report.written, report.new_fields, report.rejected);
        } else {
            for (key, fields) in entries {
                match client.hash_set(key, fields).await {
                    Ok(added) => (written, new) = (written + 1, new + added),
                    Err(e) => rejected.push(((*key).to_owned(), e.message().to_owned())),
                }
            }
        }
        let mut stored = Vec::new();
        for (key, _) in entries {
            let mut fields = client.hash_get_all(key).await.unwrap();
            fields.sort();
            stored.push(fields);
        }
        let expires = client.ttl("ttl").await.unwrap().is_some();
        outcomes.push((written, new, rejected, stored, expires));
    }
    assert_eq!(outcomes[0], outcomes[1]);
}

#[test]
fn no_method_has_a_redis_name() {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut seen = 0;
    for entry in std::fs::read_dir(&src).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        for line in text.lines() {
            let line = line.trim_start();
            let Some(rest) = line
                .strip_prefix("pub async fn ")
                .or_else(|| line.strip_prefix("pub fn "))
            else {
                continue;
            };
            let name = rest
                .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                .next()
                .unwrap_or_default();
            seen += 1;
            assert!(
                !name.starts_with("ft_") && !REDIS_NAMES.contains(&name),
                "{}: `{name}` is a Redis name",
                path.display()
            );
        }
    }
    assert!(seen > 50, "the scan found only {seen} public methods");
}

/// A pod that loads its snapshot has its port open and refuses every call before it does anything;
/// a client passes it as it passes a pod whose port is closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_kind_of_call_passes_a_pod_that_loads() {
    let good = cluster(1).await[0];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let loads = listener.local_addr().unwrap();
    // The load ends with the test, when this is dropped.
    let (_let_go, held) = std::sync::mpsc::channel::<()>();
    tokio::spawn(async move { rations_server::load(&listener, move || held.recv()).await });
    // A new client for each call, and each pod first once: a pod set aside would not be asked.
    let mut failed = Vec::new();
    for order in [[good, loads], [loads, good]] {
        let new = || Client::connect(fast(order.iter().map(ToString::to_string).collect()));
        if let Err(e) = new().await.unwrap().hash_set("k", &[("n", b"1")]).await {
            failed.push(format!("hash_set: {e}"));
        }
        if let Err(e) = new().await.unwrap().hash_get("k", "n").await {
            failed.push(format!("hash_get: {e}"));
        }
        if let Err(e) = new().await.unwrap().hash_increment("i", "n", 1).await {
            failed.push(format!("hash_increment: {e}"));
        }
    }
    assert!(failed.is_empty(), "{failed:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn synonym_groups_over_the_client() {
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    let shop = IndexDefinition::new("ads").field(IndexField::text("title"));
    client.create_index(&shop).await.unwrap();
    for i in 0..20 {
        let title: &[u8] = [&b"used car"[..], b"old auto"][i % 2];
        client
            .hash_set(&format!("k:{i}"), &[("title", title)])
            .await
            .unwrap();
    }
    let found = || async {
        let options = SearchOptions::new();
        client.search("ads", "car", &options).await.unwrap().total
    };

    client
        .set_synonym_group("ads", "cars", &["car", "auto"])
        .await
        .unwrap();
    let groups = client.synonym_groups("ads").await.unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].name, "cars");
    assert_eq!(groups[0].words, ["car", "auto"]);
    assert_eq!(found().await, 20);

    client.delete_synonym_group("ads", "cars").await.unwrap();
    assert_eq!(found().await, 10);
    assert!(client.synonym_groups("ads").await.unwrap().is_empty());
}

/// Groups with long words, whose list and definition are over 4 MiB: set, searched, listed and
/// deleted through the client and three partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synonym_groups_over_four_mebibytes_pass_through_the_client() {
    let pods = cluster(3).await;
    let config = fast(pods.iter().map(ToString::to_string).collect());
    let client = Client::connect(config.timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    let shop = IndexDefinition::new("ads").field(IndexField::text("title"));
    client.create_index(&shop).await.unwrap();
    let word = |g: usize, w: usize| format!("g{g:04}w{w:03}{}", "x".repeat(1000));
    for i in 0..30 {
        let title = word(49, 99);
        client
            .hash_set(&format!("k:{i}"), &[("title", title.as_bytes())])
            .await
            .unwrap();
    }
    for g in 0..50 {
        let words: Vec<String> = (0..100).map(|w| word(g, w)).collect();
        client
            .set_synonym_group("ads", &format!("g{g:04}"), &words)
            .await
            .unwrap_or_else(|e| panic!("group {g}: {e}"));
    }
    let listed = client.synonym_groups("ads").await.unwrap();
    assert_eq!(listed.len(), 50);
    assert!(listed.iter().all(|g| g.words.len() == 100));
    assert_eq!(listed[49].words[99], word(49, 99));
    let options = SearchOptions::new();
    for _ in 0..5 {
        let found = client.search("ads", &word(49, 0), &options).await;
        assert_eq!(found.unwrap().total, 30);
    }
    client.delete_synonym_group("ads", "g0049").await.unwrap();
    let found = client.search("ads", &word(49, 0), &options).await;
    assert_eq!(found.unwrap().total, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_warnings_over_the_client() {
    let why = "Could not find the value for a parameter name, consider using exists() \
               if applicable for stock";
    let pods = cluster(3).await;
    let client = Client::connect(fast(pods.iter().map(ToString::to_string).collect()))
        .await
        .unwrap();
    let index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("price").sortable());
    client.create_index(&index).await.unwrap();
    client.hash_set("d:1", &[("price", b"1")]).await.unwrap();
    let options = AggregateOptions::new().load(&["stock"]);
    let found = client.aggregate("ix", "*", &options).await.unwrap();
    assert!(found.warnings.is_empty(), "{found:?}");
    let reads = options.filter("@stock > 1");
    let found = client.aggregate("ix", "*", &reads).await.unwrap();
    assert_eq!(found.warnings, [why]);
    let batch = client
        .aggregate_cursor("ix", "*", &reads, Some(5), None)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!((batch.id, batch.warnings), (0, vec![why.to_owned()]));
}
