//! Hash and key calls across partitions, over the typed calls of the `Rations` service: any
//! pod accepts any key and runs the call on the key's partition, and a call with several keys
//! is split by partition.

mod support;

use std::sync::Arc;

use rations_server::partition_of;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, admin_client::AdminClient};
use rations_server::reserved::HASHES;
use support::typed_seed::{hash_get, hash_get_all};
use support::{cluster, cluster_with, raw, typed, Pod};
use tonic::transport::Channel;
use tonic::Code;

const PARTITIONS: u32 = 3;

type Client = RationsClient<Channel>;

/// One fixed master per partition.
async fn pods() -> Vec<Pod> {
    cluster(PARTITIONS).await
}

/// Keys spread over every partition.
fn keys() -> Vec<String> {
    let keys: Vec<String> = (0..30).map(|i| format!("user:{i}")).collect();
    for p in 0..PARTITIONS {
        assert!(
            keys.iter().any(|k| partition_of(k, PARTITIONS) == p),
            "partition {p} has no key"
        );
    }
    keys
}

/// Sets one field of the hash `key`.
async fn set(client: &mut Client, key: &str, field: &str, value: &str) {
    client
        .hash_set(pb::HashSetRequest {
            key: key.to_owned(),
            fields: vec![pb::Field {
                name: field.to_owned(),
                value: value.as_bytes().to_vec(),
            }],
        })
        .await
        .unwrap();
}

/// Adds `by` to an integer field: the new value.
async fn increment(
    client: &mut Client,
    key: &str,
    field: &str,
    by: i64,
) -> Result<i64, tonic::Status> {
    let reply = client
        .hash_increment(pb::HashIncrementRequest {
            key: key.to_owned(),
            field: field.to_owned(),
            by,
        })
        .await?;
    Ok(reply.into_inner().value)
}

/// The value of a field that is there, as text.
async fn get(client: &mut Client, key: &str, field: &str) -> String {
    let reply = client
        .hash_get(pb::HashGetRequest {
            key: key.to_owned(),
            field: field.to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(reply.found, "{key} {field}");
    String::from_utf8(reply.value).unwrap()
}

/// How many of `keys` exist, counting a key once per mention.
async fn count_existing(client: &mut Client, keys: &[String]) -> u64 {
    let request = pb::KeysRequest {
        keys: keys.to_vec(),
    };
    client.key_exists(request).await.unwrap().into_inner().count
}

/// The keys that match `pattern`, in the order of the reply.
async fn list(client: &mut Client, pattern: &str) -> Vec<String> {
    let request = pb::ListKeysRequest {
        pattern: pattern.to_owned(),
    };
    client.list_keys(request).await.unwrap().into_inner().keys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_written_through_one_pod_is_read_through_another_and_lives_in_its_partition() {
    let pods = pods().await;
    let mut first = typed(&pods[0]).await;
    let mut last = typed(&pods[2]).await;
    for key in keys() {
        set(&mut first, &key, "f", "1").await;
    }
    for key in keys() {
        assert_eq!(get(&mut last, &key, "f").await, "1");
        assert_eq!(increment(&mut last, &key, "f", 2).await.unwrap(), 3);
        // Stored in the owning partition only.
        let owner = partition_of(&key, PARTITIONS) as usize;
        for (p, pod) in pods.iter().enumerate() {
            let hashes = pod.node.database().collection(HASHES);
            let here = hashes.is_ok_and(|c| c.exists(&key));
            assert_eq!(here, p == owner, "{key} in partition {p}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_with_several_keys_are_split_by_partition_and_merged_in_order() {
    let pods = pods().await;
    let mut client = typed(&pods[1]).await;
    let keys = keys();
    for key in &keys {
        set(&mut client, key, "f", &format!("v-{key}")).await;
    }
    let mut asked: Vec<String> = keys.clone();
    asked.insert(5, "missing".to_owned());
    asked.push(keys[0].clone());
    // The keys of every partition, merged in order.
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(list(&mut client, "user:*").await, sorted);
    // The existence count has a key once per mention; the delete takes each once.
    let exists = count_existing(&mut client, &asked).await;
    assert_eq!(exists, keys.len() as u64 + 1);
    let deleted = client
        .delete_keys(pb::KeysRequest {
            keys: asked.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.count, keys.len() as u64);
    assert_eq!(count_existing(&mut client, &keys).await, 0);
    assert!(list(&mut client, "user:*").await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_increments_through_different_pods_are_atomic() {
    let pods = Arc::new(pods().await);
    let mut tasks = Vec::new();
    for worker in 0..8 {
        let pods = Arc::clone(&pods);
        tasks.push(tokio::spawn(async move {
            let mut client = typed(&pods[worker % pods.len()]).await;
            for _ in 0..50 {
                increment(&mut client, "stats", "hits", 1).await.unwrap();
                increment(&mut client, "counter", "n", 1).await.unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let mut client = typed(&pods[0]).await;
    let hits = get(&mut client, "stats", "hits").await;
    let counter = get(&mut client, "counter", "n").await;
    assert_eq!((hits.as_str(), counter.as_str()), ("400", "400"));
}

/// Each worker's writes are answered in order, see the writes before them and fail alone.
/// Keys of other partitions are forwarded in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_are_answered_in_order_and_fail_alone() {
    let pods = Arc::new(pods().await);
    let mut tasks = Vec::new();
    for worker in 0..4usize {
        let pods = Arc::clone(&pods);
        tasks.push(tokio::spawn(async move {
            let mut client = typed(&pods[worker % pods.len()]).await;
            let hash = format!("hash{worker}");
            set(&mut client, &hash, "f", "v").await;
            let mut own = [0i64; 7];
            let mut shared = 0;
            for _ in 0..20 {
                for i in 0..50 {
                    let key = format!("own{worker}:{}", i % 7);
                    own[i % 7] += 1;
                    // Its own counter: exactly one more than the last.
                    assert_eq!(
                        increment(&mut client, &key, "n", 1).await.unwrap(),
                        own[i % 7]
                    );
                    // The counter every worker shares: more than the last one seen.
                    let got = increment(&mut client, "shared", "n", 1).await.unwrap();
                    assert!(got > shared, "{got} after {shared}");
                    shared = got;
                    if i % 10 == 9 {
                        // A read sees the writes before it.
                        assert_eq!(get(&mut client, &key, "n").await, own[i % 7].to_string());
                        // A failing call answers an error and nothing else is lost.
                        let error = increment(&mut client, &hash, "f", 1).await.unwrap_err();
                        assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
                        assert!(
                            error.message().contains("hash value is not an integer"),
                            "{error:?}"
                        );
                    }
                }
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let mut client = typed(&pods[0]).await;
    assert_eq!(
        get(&mut client, "shared", "n").await,
        (4 * 20 * 50).to_string()
    );
}

/// A length-delimited protobuf field shorter than 128 bytes.
fn delimited(number: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![(number << 3) | 2, u8::try_from(bytes.len()).unwrap()];
    assert!(bytes.len() < 128);
    out.extend_from_slice(bytes);
    out
}

/// Sets the field `name` of the hash `key` to `v` by the typed call that sets fields, with a
/// key and a name of any bytes.
async fn set_raw(pod: &Pod, key: &[u8], name: &[u8]) -> Result<(), tonic::Status> {
    let field = [delimited(1, name), delimited(2, b"v")].concat();
    let message = [delimited(1, key), delimited(2, &field)].concat();
    let path = "/rations.v1.Rations/HashSet";
    raw::call(raw::channel(pod.grpc).await, path, message).await
}

/// A key and a field name are text in the typed calls; a value is any bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_and_field_names_must_be_utf8_and_values_may_be_any_bytes() {
    let pods = pods().await;
    // The hand-made message is a good one when its key and name are text.
    set_raw(&pods[0], b"text", b"f").await.unwrap();
    assert_eq!(hash_get(&pods[1], "text", "f").await.unwrap(), b"v");
    for (key, name) in [(&b"\xffkey"[..], &b"f"[..]), (b"bin", b"\xff\x00f")] {
        let refused = set_raw(&pods[0], key, name).await.unwrap_err();
        assert_eq!(refused.code(), Code::Internal, "{refused:?}");
        assert!(refused.message().contains("UTF-8"), "{refused:?}");
    }
    // Nothing was stored by the refused calls.
    let mut client = typed(&pods[0]).await;
    assert_eq!(list(&mut client, "*").await, ["text"]);
    let value = b"\x01\xff\x00v".to_vec();
    client
        .hash_set(pb::HashSetRequest {
            key: "bin".to_owned(),
            fields: vec![pb::Field {
                name: "f\0é".to_owned(),
                value: value.clone(),
            }],
        })
        .await
        .unwrap();
    for pod in &pods {
        assert_eq!(hash_get(pod, "bin", "f\0é").await.unwrap(), value);
        let all = hash_get_all(pod, "bin").await;
        assert_eq!(all, [("f\0é".to_owned(), value.clone())]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_reserved_collections_are_not_part_of_the_grpc_namespace() {
    let pods = pods().await;
    let mut client = typed(&pods[0]).await;
    for key in keys() {
        set(&mut client, &key, "f", "1").await;
        set(&mut client, &format!("{key}:h"), "f", "1").await;
    }
    // As on a partition that copies slots.
    let mark = rations_server::reserved::copy_mark(2);
    for pod in &pods {
        let db = pod.node.database();
        db.create_collection(&mark, Default::default()).unwrap();
    }
    for pod in &pods {
        let mut admin = AdminClient::connect(format!("http://{}", pod.grpc))
            .await
            .unwrap();
        let names = admin
            .list_collections(pb::ListCollectionsRequest::default())
            .await
            .unwrap()
            .into_inner()
            .names;
        assert!(
            names.iter().all(|n| !n.starts_with("__rations_")),
            "{names:?}"
        );
    }
    // The keys are there all the same, in every partition that owns some.
    assert!(
        pods.iter()
            .filter(|p| p.node.database().collection(HASHES).is_ok())
            .count()
            >= 2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_listing_above_the_limit_fails_with_a_hint() {
    // The 30 keys take 230 bytes: no part is above 150, all parts together are. Some part is
    // above 30.
    for max in [150, 30] {
        let pods = cluster_with(PARTITIONS, false, |_, node| node.with_max_reply_bytes(max)).await;
        let keys = keys();
        let mut client = typed(&pods[0]).await;
        for key in &keys {
            set(&mut client, key, "f", "1").await;
        }
        for pod in &pods {
            let mut client = typed(pod).await;
            let request = pb::ListKeysRequest {
                pattern: "*".to_owned(),
            };
            let status = client.list_keys(request).await.unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
            let hint = format!("the reply is larger than {max} bytes: use a narrower pattern");
            assert_eq!(status.message(), hint);
            assert_eq!(list(&mut client, "user:2").await, ["user:2"]);
        }
    }
}

// ---- source scan below ----

/// The string literals of `code`, comments left out; an escaped character reads as a space.
fn literals(code: &str) -> Vec<String> {
    let mut all = Vec::new();
    let mut chars = code.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '/' && chars.peek() == Some(&'/') {
            chars.by_ref().find(|c| *c == '\n');
        } else if c == '"' {
            let mut literal = String::new();
            loop {
                match chars.next().expect("a string ends") {
                    '\\' => {
                        chars.next();
                        literal.push(' ');
                    }
                    '"' => break,
                    other => literal.push(other),
                }
            }
            all.push(literal);
        }
    }
    all
}

/// The cursor, key, missing-field and routing tests build no command: no word-command
/// connection, no line or word entry point, and no string that holds a command or option word.
#[test]
fn uses_no_command_words() {
    const MARK: &str = "// ---- source scan below ----";
    const WORDS: [&str; 41] = [
        "ON",
        "HASH",
        "PREFIX",
        "SCHEMA",
        "TAG",
        "TEXT",
        "NUMERIC",
        "SORTABLE",
        "INDEXMISSING",
        "NOCONTENT",
        "LIMIT",
        "SORTBY",
        "ASC",
        "DESC",
        "MAX",
        "DIALECT",
        "GROUPBY",
        "REDUCE",
        "AS",
        "LOAD",
        "APPLY",
        "WITHCURSOR",
        "MAXIDLE",
        "READ",
        "GC",
        "HSET",
        "HGET",
        "HGETALL",
        "HMGET",
        "HDEL",
        "HINCRBY",
        "HLEN",
        "DEL",
        "EXISTS",
        "KEYS",
        "EXPIRE",
        "EXPIREAT",
        "TTL",
        "PTTL",
        "PERSIST",
        "SCAN",
    ];
    let (keys, _) = include_str!("cluster_keys.rs").split_once(MARK).unwrap();
    // The property tests of the routing file have a runner of their own.
    let routing = include_str!("routing.rs").replace("runner.run(&shape(), ", "");
    for (name, code) in [
        ("cluster_cursor.rs", include_str!("cluster_cursor.rs")),
        ("cluster_keys.rs", keys),
        ("cluster_missing.rs", include_str!("cluster_missing.rs")),
        ("routing.rs", &routing),
    ] {
        for token in code.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
            assert_ne!(token, "Con", "{name} uses the word-command connection");
        }
        for needle in [".line(", ".run(", ".run_bytes(", "rpc::cmd(", ".command("] {
            assert!(!code.contains(needle), "{name} calls {needle}");
        }
        let literals = literals(code);
        assert!(!literals.is_empty(), "{name}");
        for literal in literals {
            for token in literal.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.')) {
                assert!(
                    !WORDS.contains(&token) && !token.starts_with("FT."),
                    "`{token}` is a command word, in \"{literal}\" of {name}"
                );
            }
        }
    }
}
