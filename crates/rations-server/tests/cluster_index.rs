//! Indexes across partitions, over the typed calls of the `Rations` service: creating an index
//! over hashes that already exist, describing, altering and dropping it, aliases, tag values, and
//! what a refused create leaves behind.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::partition_of;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, IndexFieldType, IndexStorageOption as Storage};
use rations_server::reserved::{ALIASES, HASHES, INDEXES};
use rations_server::{
    follow_master, run_election, serve, ElectionConfig, Holder, MemoryElector, Node, Router,
    RouterConfig,
};
use support::typed_seed::{
    hash_get, hash_get_all, hash_set, hash_set_many, index_field, numeric_sortable, tag, IndexSpec,
};
use support::{cluster as start_cluster, cluster_recorded, typed, Pod};
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::{Code, Status};

const PARTITIONS: u32 = 3;

type Client = RationsClient<Channel>;

async fn cluster() -> Vec<Pod> {
    start_cluster(PARTITIONS).await
}

/// Keys `p:0 … p:29`: spread over every partition.
fn keys() -> Vec<String> {
    let keys: Vec<String> = (0..30).map(|i| format!("p:{i}")).collect();
    for p in 0..PARTITIONS {
        assert!(
            keys.iter().any(|k| partition_of(k, PARTITIONS) == p),
            "partition {p} has no key"
        );
    }
    keys
}

fn owner(key: &str) -> usize {
    partition_of(key, PARTITIONS) as usize
}

/// Sets every key of [`keys`] through `pod`, field by field as `fields` gives them for the
/// position of the key.
async fn seed(pod: &Pod, fields: impl Fn(usize) -> Vec<(&'static str, String)>) {
    let hashes: Vec<(String, Vec<(String, String)>)> = keys()
        .into_iter()
        .enumerate()
        .map(|(i, key)| {
            let pairs = fields(i)
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect();
            (key, pairs)
        })
        .collect();
    hash_set_many(std::slice::from_ref(pod), &hashes).await;
}

/// The index `name` over the key prefix `prefix` (none when empty), with `fields`.
fn spec<'a>(name: &'a str, prefixes: &'a [&'a str], fields: Vec<pb::IndexField>) -> IndexSpec<'a> {
    IndexSpec {
        name,
        prefixes,
        fields,
    }
}

async fn try_create(client: &mut Client, spec: &IndexSpec<'_>) -> Result<(), Status> {
    client.create_index(spec.request()).await.map(|_| ())
}

async fn try_alter(
    client: &mut Client,
    name: &str,
    add_fields: Vec<pb::IndexField>,
) -> Result<(), Status> {
    client
        .alter_index(pb::AlterIndexRequest {
            name: name.to_owned(),
            add_fields,
        })
        .await
        .map(|_| ())
}

async fn try_drop(client: &mut Client, name: &str, delete_documents: bool) -> Result<(), Status> {
    client
        .drop_index(pb::DropIndexRequest {
            name: name.to_owned(),
            delete_documents,
        })
        .await
        .map(|_| ())
}

async fn drop_index(client: &mut Client, name: &str, delete_documents: bool) {
    try_drop(client, name, delete_documents).await.unwrap();
}

async fn indexes(client: &mut Client) -> Vec<String> {
    client
        .list_indexes(pb::ListIndexesRequest {})
        .await
        .unwrap()
        .into_inner()
        .names
}

async fn info(client: &mut Client, name: &str) -> pb::GetIndexResponse {
    client
        .get_index(pb::GetIndexRequest {
            name: name.to_owned(),
        })
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_size_of_an_index_is_summed_over_the_partitions() {
    let pods = cluster().await;
    let mut client = typed(&pods[0]).await;
    let fields = vec![tag("color"), numeric("price")];
    try_create(&mut client, &spec("idx", &["p:"], fields))
        .await
        .unwrap();
    seed(&pods[0], |i| {
        vec![("color", format!("c{}", i % 4)), ("price", i.to_string())]
    })
    .await;
    let (mut data, mut index) = (0, 0);
    for pod in &pods {
        let part = pod.node.database().collection("idx").unwrap();
        let part = part.memory_estimate();
        assert!(part.data_bytes > 0 && part.index_bytes > 0, "{part:?}");
        data += part.data_bytes;
        index += part.index_bytes;
    }
    for pod in &pods {
        let info = info(&mut typed(pod).await, "idx").await;
        assert_eq!((info.data_bytes, info.index_bytes), (data, index));
    }
}

/// On eight partitions, some without a record: the size through an alias, while others write and
/// alter the index, and after the index is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_size_of_an_index_follows_writes_alters_and_drops() {
    let pods = start_cluster(8).await;
    let mut client = typed(&pods[0]).await;
    try_create(&mut client, &spec("idx", &["p:"], vec![tag("color")]))
        .await
        .unwrap();
    let request = pb::AliasRequest {
        alias: "live".into(),
        index: "idx".into(),
    };
    client.add_alias(request).await.unwrap();
    let size = |info: &pb::GetIndexResponse| (info.data_bytes, info.index_bytes);
    assert_eq!(size(&info(&mut client, "live").await), (0, 0));

    let color = |value: String| vec![("color".to_owned(), value)];
    hash_set_many(&pods[..1], &[("p:one".to_owned(), color("red".into()))]).await;
    let one = info(&mut client, "live").await;
    assert_eq!(one.num_docs, 1);
    assert!(one.data_bytes > 0 && one.index_bytes > 0, "{one:?}");

    let writes = async {
        for round in 0..10 {
            let row = |i: usize| (format!("p:{round}:{i}"), color(format!("c{round}x{i}")));
            let rows: Vec<_> = (0..40).map(row).collect();
            hash_set_many(&pods[..1], &rows).await;
            if round == 5 {
                let mut client = typed(&pods[1]).await;
                try_alter(&mut client, "idx", vec![numeric("price")])
                    .await
                    .unwrap();
            }
        }
    };
    let reads = async {
        let mut client = typed(&pods[7]).await;
        for _ in 0..30 {
            let now = info(&mut client, "live").await;
            assert!(now.data_bytes > 0 && now.index_bytes > 0, "{now:?}");
        }
    };
    tokio::join!(writes, reads);
    let full = info(&mut client, "live").await;
    assert_eq!(full.num_docs, 401);
    assert!(full.data_bytes > one.data_bytes, "{one:?} {full:?}");
    assert!(full.index_bytes > one.index_bytes, "{one:?} {full:?}");
    for pod in &pods {
        assert_eq!(size(&info(&mut typed(pod).await, "idx").await), size(&full));
    }

    drop_index(&mut client, "idx", true).await;
    let gone = pb::GetIndexRequest { name: "idx".into() };
    assert!(client.get_index(gone).await.is_err());
    try_create(&mut client, &spec("idx", &["p:"], vec![tag("color")]))
        .await
        .unwrap();
    assert_eq!(size(&info(&mut client, "idx").await), (0, 0));
}

/// A `NUMERIC` field.
fn numeric(name: &str) -> pb::IndexField {
    index_field(name, IndexFieldType::Numeric, false)
}

fn field_names(info: &pb::GetIndexResponse) -> Vec<&str> {
    info.fields.iter().map(|f| f.name.as_str()).collect()
}

/// How many documents `query` finds in `index` (a count over every partition).
async fn found_in(client: &mut Client, index: &str, query: &str) -> u64 {
    search(client, index, query).await.unwrap().total
}

async fn search(
    client: &mut Client,
    index: &str,
    query: &str,
) -> Result<pb::SearchResponse, Status> {
    client
        .search(pb::SearchRequest {
            index: index.to_owned(),
            query: query.to_owned(),
            no_content: true,
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 100,
            }),
            ..Default::default()
        })
        .await
        .map(|r| r.into_inner())
}

async fn expire(client: &mut Client, key: &str, seconds: i64) {
    let applied = client
        .expire_key(pb::ExpireKeyRequest {
            key: key.to_owned(),
            seconds,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(applied.applied, "{key} has no expiry set");
}

/// The time to live of `key` in milliseconds; `None` when it has none or is not there.
async fn ttl_ms(client: &mut Client, key: &str) -> Option<u64> {
    let ttl = client
        .key_ttl(pb::HashKeyRequest {
            key: key.to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    (ttl.found && ttl.has_expiry).then_some(ttl.remaining_ms)
}

async fn persist(client: &mut Client, key: &str) -> bool {
    client
        .persist_key(pb::HashKeyRequest {
            key: key.to_owned(),
        })
        .await
        .unwrap()
        .into_inner()
        .applied
}

async fn exists(client: &mut Client, key: &str) -> bool {
    client
        .key_exists(pb::KeysRequest {
            keys: vec![key.to_owned()],
        })
        .await
        .unwrap()
        .into_inner()
        .count
        == 1
}

async fn delete(client: &mut Client, keys: &[&str]) -> u64 {
    client
        .delete_keys(pb::KeysRequest {
            keys: keys.iter().map(|k| (*k).to_owned()).collect(),
        })
        .await
        .unwrap()
        .into_inner()
        .count
}

async fn list_keys(client: &mut Client, pattern: &str) -> Vec<String> {
    client
        .list_keys(pb::ListKeysRequest {
            pattern: pattern.to_owned(),
        })
        .await
        .unwrap()
        .into_inner()
        .keys
}

fn alias_request(alias: &str, index: &str) -> pb::AliasRequest {
    pb::AliasRequest {
        alias: alias.to_owned(),
        index: index.to_owned(),
    }
}

fn str_value(value: Option<Vec<u8>>) -> Option<String> {
    value.map(|v| String::from_utf8(v).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_over_existing_hashes_holds_them_in_their_partitions() {
    let pods = cluster().await;
    let mut first = typed(&pods[0]).await;
    let mut last = typed(&pods[2]).await;
    seed(&pods[0], |i| {
        vec![
            ("category", format!("c{}", i % 3)),
            ("price", i.to_string()),
        ]
    })
    .await;
    hash_set(&pods[0], "other:1", &[("price", "not a number")]).await;
    expire(&mut first, "p:3", 1000).await;

    // Created through one pod: every partition gets the index and moves its own hashes.
    try_create(
        &mut first,
        &spec(
            "idx",
            &["p:"],
            vec![tag("category"), numeric_sortable("price")],
        ),
    )
    .await
    .unwrap();
    for key in keys() {
        let holder = &pods[owner(&key)];
        assert!(
            holder
                .node
                .database()
                .collection("idx")
                .unwrap()
                .exists(&key),
            "{key} not in its index"
        );
        assert!(
            holder
                .node
                .database()
                .collection(HASHES)
                .is_ok_and(|h| !h.exists(&key)),
            "{key} still plain"
        );
    }
    // The hash outside the prefix stays plain; the TTL travelled with its hash.
    assert!(pods[owner("other:1")]
        .node
        .database()
        .collection(HASHES)
        .unwrap()
        .exists("other:1"));
    let ttl = ttl_ms(&mut last, "p:3").await.unwrap();
    assert!((990_000..=1_000_000).contains(&ttl), "{ttl}");

    // Visible and consistent through any pod.
    assert_eq!(indexes(&mut last).await, ["idx"]);
    assert_eq!(hash_get_all(&pods[2], "p:7").await.len(), 2);
    hash_set(&pods[2], "p:7", &[("price", "99")]).await;
    assert_eq!(
        str_value(hash_get(&pods[0], "p:7", "price").await).as_deref(),
        Some("99")
    );
    hash_set(&pods[2], "p:new", &[("price", "1")]).await;
    assert!(pods[owner("p:new")]
        .node
        .database()
        .collection("idx")
        .unwrap()
        .exists("p:new"));

    // The description counts every partition's documents.
    assert_eq!(info(&mut last, "idx").await.num_docs, 31);

    // The index is a collection to gRPC; the reserved ones are not listed.
    for pod in &pods {
        let mut admin = AdminClient::connect(format!("http://{}", pod.grpc))
            .await
            .unwrap();
        let names = admin
            .list_collections(rations_server::pb::ListCollectionsRequest::default())
            .await
            .unwrap()
            .into_inner()
            .names;
        assert_eq!(names, ["idx"], "{names:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_through_another_pod_gives_the_hashes_back_or_deletes_them() {
    let pods = cluster().await;
    let mut first = typed(&pods[0]).await;
    let mut last = typed(&pods[2]).await;
    seed(&pods[0], |_| vec![("price", "5".to_owned())]).await;
    try_create(&mut first, &spec("keep", &["p:"], vec![numeric("price")]))
        .await
        .unwrap();
    drop_index(&mut last, "keep", false).await;
    for pod in &pods {
        assert!(
            pod.node.database().collection("keep").is_err(),
            "the collection is gone everywhere"
        );
    }
    for key in keys() {
        assert!(pods[owner(&key)]
            .node
            .database()
            .collection(HASHES)
            .unwrap()
            .exists(&key));
        assert_eq!(
            str_value(hash_get(&pods[2], &key, "price").await).as_deref(),
            Some("5")
        );
    }
    assert!(indexes(&mut first).await.is_empty());

    try_create(&mut first, &spec("gone", &["p:"], vec![numeric("price")]))
        .await
        .unwrap();
    drop_index(&mut last, "gone", true).await;
    for key in keys() {
        assert!(!exists(&mut first, &key).await, "{key} survived the drop");
    }
    let err = try_drop(&mut first, "gone", false).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
    assert!(err.message().contains("gone"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_create_changes_nothing_on_any_partition() {
    let pods = cluster().await;
    let mut con = typed(&pods[1]).await;
    seed(&pods[1], |_| vec![("price", "5".to_owned())]).await;
    // One hash that a NUMERIC field cannot hold, wherever it lives.
    hash_set(&pods[1], "p:bad", &[("price", "cheap")]).await;
    let err = try_create(&mut con, &spec("idx", &["p:"], vec![numeric("price")]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    assert!(err.message().contains("p:bad"), "{err}");

    // An existing index blocks its own name.
    assert_eq!(delete(&mut con, &["p:bad"]).await, 1);
    try_create(&mut con, &spec("idx", &["p:1"], vec![numeric("price")]))
        .await
        .unwrap();
    let err = try_create(&mut con, &spec("idx", &["q:"], vec![numeric("price")]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists, "{err}");

    for pod in &pods {
        let db = pod.node.database();
        assert!(db.collection("other").is_err());
        let defs = db.collection(INDEXES).unwrap();
        assert_eq!(defs.len(), 1, "only `idx` is defined");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexed_hashes_keep_to_their_schema() {
    let pods = cluster().await;
    let mut con = typed(&pods[0]).await;
    try_create(
        &mut con,
        &spec("idx", &["p:"], vec![numeric("price"), tag("category")]),
    )
    .await
    .unwrap();
    // A number field takes only numbers (a Redis search server would leave the document out of
    // the index).
    let err = con
        .hash_set(pb::HashSetRequest {
            key: "p:1".to_owned(),
            fields: vec![pb::Field {
                name: "price".to_owned(),
                value: b"cheap".to_vec(),
            }],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    assert!(err.message().contains("not a number"), "{err}");
    assert!(
        !exists(&mut con, "p:1").await,
        "a refused write leaves nothing behind"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_created_or_dropped_through_another_pod_is_used_by_the_next_command() {
    let pods = cluster().await;
    let mut first = typed(&pods[0]).await;
    let key = "q:1";
    // Warm the cache of the pods that own the keys used below: they read the (empty) list of
    // indexes with a key call of their own.
    for warm in [key, "q:2"] {
        assert_eq!(hash_get(&pods[2], warm, "f").await, None);
    }
    try_create(&mut first, &spec("iq", &["q:"], vec![tag("f")]))
        .await
        .unwrap();
    // The call after the create, on another pod, stores the hash in the index.
    hash_set(&pods[2], key, &[("f", "v")]).await;
    let holder = &pods[owner(key)];
    assert!(holder.node.database().collection("iq").unwrap().exists(key));
    assert!(!holder
        .node
        .database()
        .collection(HASHES)
        .unwrap()
        .exists(key));
    drop_index(&mut first, "iq", false).await;
    // After the drop the next call stores plain hashes again, and finds the old one.
    hash_set(&pods[2], "q:2", &[("f", "v")]).await;
    let plain = pods[owner("q:2")]
        .node
        .database()
        .collection(HASHES)
        .unwrap();
    assert!(plain.exists("q:2"));
    assert_eq!(
        str_value(hash_get(&pods[2], key, "f").await).as_deref(),
        Some("v")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn altering_an_index_adds_fields_over_the_hashes_of_every_partition() {
    let pods = cluster().await;
    let mut first = typed(&pods[0]).await;
    let mut last = typed(&pods[2]).await;
    seed(&pods[0], |i| {
        vec![
            ("category", format!("c{}", i % 3)),
            ("price", i.to_string()),
        ]
    })
    .await;
    expire(&mut first, "p:3", 1000).await;
    try_create(&mut first, &spec("idx", &["p:"], vec![tag("category")]))
        .await
        .unwrap();
    // `price` is not indexed yet: a range on it is a field the index lacks (no node).
    assert_eq!(found_in(&mut first, "idx", "@price:[10 19]").await, 0);

    // Altered through another pod; the old hashes are indexed under the new field.
    try_alter(&mut last, "idx", vec![numeric_sortable("price")])
        .await
        .unwrap();
    assert_eq!(found_in(&mut first, "idx", "@price:[10 19]").await, 10);
    assert_eq!(
        found_in(&mut last, "idx", "@category:{c1} @price:[0 9]").await,
        3
    );
    // Hashes written after it are indexed too, the time to live of an old one is kept, and the
    // old field still works.
    hash_set(&pods[0], "p:new", &[("category", "c9"), ("price", "15")]).await;
    assert_eq!(found_in(&mut last, "idx", "@price:[15 15]").await, 2);
    assert_eq!(found_in(&mut last, "idx", "@category:{c0}").await, 10);
    let ttl = ttl_ms(&mut first, "p:3").await.unwrap();
    assert!((1..=1_000_000).contains(&ttl), "{ttl}");
    assert!(field_names(&info(&mut first, "idx").await).contains(&"price"));

    // Refused: a duplicate field (also under another name), a missing index, no field at all,
    // and a field a hash cannot hold.
    let err = try_alter(&mut first, "idx", vec![tag("price")])
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    assert!(err.message().contains("price"), "{err}");
    let err = try_alter(&mut first, "nope", vec![tag("x")])
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
    let err = try_alter(&mut first, "idx", Vec::new()).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    let err = try_alter(
        &mut first,
        "idx",
        vec![pb::IndexField {
            alias: "cat2".to_owned(),
            ..tag("category")
        }],
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    assert!(err.message().contains("category"), "{err}");
    hash_set(&pods[0], "p:text", &[("label", "red")]).await;
    hash_set(&pods[0], "p:text2", &[("label", "blue")]).await;
    let err = try_alter(&mut first, "idx", vec![numeric("label")])
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    // The refused call changed nothing: `label` is not a field of the index.
    let after = info(&mut first, "idx").await;
    assert!(!field_names(&after).contains(&"label"), "{after:?}");
    for pod in &pods {
        assert_eq!(
            pod.node
                .database()
                .collection("idx")
                .unwrap()
                .schema()
                .len(),
            2
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_stands_for_its_index_on_every_pod_until_it_is_moved_or_dropped() {
    let pods = cluster().await;
    let mut first = typed(&pods[0]).await;
    let mut last = typed(&pods[2]).await;
    seed(&pods[0], |i| vec![("category", format!("c{}", i % 3))]).await;
    try_create(&mut first, &spec("idx", &["p:"], vec![tag("category")]))
        .await
        .unwrap();
    try_create(&mut first, &spec("idx2", &["q:"], vec![tag("category")]))
        .await
        .unwrap();
    hash_set(&pods[0], "q:1", &[("category", "c0")]).await;

    // Added through one pod, used through another, by every call that reads an index.
    first
        .add_alias(alias_request("products", "idx"))
        .await
        .unwrap();
    assert_eq!(found_in(&mut last, "products", "@category:{c0}").await, 10);
    assert_eq!(found_in(&mut last, "idx", "@category:{c0}").await, 10);
    assert_eq!(info(&mut last, "products").await.name, "idx");
    let tags = last
        .tag_values(pb::TagValuesRequest {
            index: "products".to_owned(),
            field: "category".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(tags.values.len(), 3);
    let grouped = last
        .aggregate(pb::AggregateRequest {
            index: "products".to_owned(),
            query: "*".to_owned(),
            steps: vec![pb::AggregateStep {
                kind: Some(pb::aggregate_step::Kind::GroupBy(pb::AggregateGroupBy {
                    fields: vec!["@category".to_owned()],
                    reducers: Vec::new(),
                })),
            }],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grouped.total, 3);
    // The alias is not an index: it is not listed.
    let listed = indexes(&mut first).await;
    assert_eq!(listed.len(), 2, "{listed:?}");

    // Refused: the same alias again, an unknown index, an alias named like an index (added or
    // moved), a name that is not an alias, and an alias given where an index is meant.
    let err = first
        .add_alias(alias_request("products", "idx2"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists, "{err}");
    let err = first
        .add_alias(alias_request("other", "nope"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
    let err = first
        .add_alias(alias_request("idx2", "idx"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    let err = first
        .update_alias(alias_request("idx2", "idx"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    let err = first
        .delete_alias(alias_request("nothing", ""))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
    let err = try_drop(&mut first, "products", false).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    let err = try_alter(&mut first, "products", vec![numeric("n")])
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    let err = try_create(&mut first, &spec("products", &["z:"], vec![tag("a")]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");

    // Moved to another index: the next call through any pod reads that one.
    last.update_alias(alias_request("products", "idx2"))
        .await
        .unwrap();
    assert_eq!(found_in(&mut first, "products", "@category:{c0}").await, 1);
    // Updating an alias that does not exist creates it.
    first
        .update_alias(alias_request("fresh", "idx"))
        .await
        .unwrap();

    // Deleted: it names nothing; dropping an index takes its aliases with it.
    first
        .delete_alias(alias_request("products", ""))
        .await
        .unwrap();
    let err = search(&mut last, "products", "@category:{c0}")
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
    drop_index(&mut last, "idx", false).await;
    let err = search(&mut first, "fresh", "@category:{c0}")
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
    for pod in &pods {
        let aliases = pod.node.database().collection(ALIASES).unwrap();
        assert_eq!(aliases.len(), 0, "no alias is left on any partition");
    }
    // The name can be an index's again.
    try_create(&mut first, &spec("products", &["z:"], vec![tag("a")]))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_with_storage_options_answers_like_one_without_and_lists_them() {
    let pods = cluster().await;
    let mut con = typed(&pods[1]).await;
    seed(&pods[1], |i| vec![("category", format!("c{}", i % 3))]).await;
    let storage_options = [
        Storage::MaxTextFields,
        Storage::NoOffsets,
        Storage::NoHl,
        Storage::NoFields,
        Storage::NoFreqs,
    ];
    con.create_index(pb::CreateIndexRequest {
        storage_options: storage_options.iter().map(|o| *o as i32).collect(),
        ..spec("idx", &["p:"], vec![tag("category")]).request()
    })
    .await
    .unwrap();
    assert_eq!(found_in(&mut con, "idx", "@category:{c0}").await, 10);
    let shown = info(&mut con, "idx").await.storage_options;
    for option in storage_options {
        assert!(
            shown.contains(&(option as i32)),
            "{option:?} missing from {shown:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_index_holds_the_hashes_that_pass_on_every_partition() {
    let pods = cluster().await;
    let mut con = typed(&pods[1]).await;
    // Every third hash is a draft; the others are docs.
    seed(&pods[1], |i| {
        let kind = if i % 3 == 0 { "draft" } else { "doc" };
        vec![("type", kind.to_owned()), ("cat", "a".to_owned())]
    })
    .await;
    let docs = keys().len() as u64 - 10;
    let filtered = || pb::CreateIndexRequest {
        filter: "@type=='doc'".to_owned(),
        ..spec("idx", &["p:"], vec![tag("cat")]).request()
    };
    con.create_index(filtered()).await.unwrap();
    assert_eq!(found_in(&mut con, "idx", "@cat:{a}").await, docs);

    // A hash written after the create is checked as it is written.
    hash_set(&pods[1], "p:new", &[("type", "doc"), ("cat", "a")]).await;
    hash_set(&pods[1], "p:newer", &[("type", "draft"), ("cat", "a")]).await;
    assert_eq!(found_in(&mut con, "idx", "@cat:{a}").await, docs + 1);

    // A doc that becomes a draft leaves the index and stays a hash, with its expiry; it
    // comes back when it is a doc again.
    expire(&mut con, "p:1", 1000).await;
    hash_set(&pods[1], "p:1", &[("type", "draft")]).await;
    assert_eq!(found_in(&mut con, "idx", "@cat:{a}").await, docs);
    let all = hash_get_all(&pods[1], "p:1").await;
    assert!(
        all.contains(&("type".to_owned(), b"draft".to_vec())),
        "{all:?}"
    );
    let ttl = ttl_ms(&mut con, "p:1").await.unwrap();
    assert!(ttl > 0 && ttl <= 1_000_000, "ttl {ttl}");
    hash_set(&pods[1], "p:1", &[("type", "doc")]).await;
    assert_eq!(found_in(&mut con, "idx", "@cat:{a}").await, docs + 1);
    let ttl = ttl_ms(&mut con, "p:1").await.unwrap();
    assert!(ttl > 0 && ttl <= 1_000_000, "ttl {ttl}");

    // The key space sees each hash once, and a delete removes it from either place.
    let mut all_keys = list_keys(&mut con, "p:*").await;
    all_keys.sort();
    all_keys.dedup();
    assert_eq!(all_keys.len(), keys().len() + 2);
    assert_eq!(delete(&mut con, &["p:0", "p:1"]).await, 2);
    assert_eq!(found_in(&mut con, "idx", "@cat:{a}").await, docs);
    assert_eq!(list_keys(&mut con, "p:*").await.len(), keys().len());

    // The description shows the filter; a bad one creates nothing.
    assert_eq!(info(&mut con, "idx").await.filter, "@type=='doc'");
    let bad = con
        .create_index(pb::CreateIndexRequest {
            filter: "@a==".to_owned(),
            ..spec("bad", &["q:"], vec![tag("cat")]).request()
        })
        .await
        .unwrap_err();
    assert_eq!(bad.code(), Code::InvalidArgument, "{bad}");
    assert_eq!(indexes(&mut con).await, ["idx"]);

    // Dropping the index keeps every hash, the ones it held and the ones it did not.
    drop_index(&mut con, "idx", false).await;
    assert_eq!(list_keys(&mut con, "p:*").await.len(), keys().len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_indexes_over_one_prefix_each_hold_every_hash_and_the_key_exists_once() {
    let pods = cluster().await;
    let mut con = typed(&pods[1]).await;
    seed(&pods[1], |i| {
        vec![("cat", format!("c{}", i % 3)), ("n", i.to_string())]
    })
    .await;
    let total = keys().len() as u64;
    // The first index takes the plain hashes; the second, over the same prefix and with no
    // prefix at all, copies them from it.
    try_create(&mut con, &spec("ia", &["p:"], vec![tag("cat")]))
        .await
        .unwrap();
    try_create(&mut con, &spec("ib", &["p:"], vec![numeric("n")]))
        .await
        .unwrap();
    try_create(&mut con, &spec("ic", &[], vec![tag("cat")]))
        .await
        .unwrap();
    assert_eq!(found_in(&mut con, "ia", "@cat:{c0}").await, 10);
    assert_eq!(found_in(&mut con, "ib", "@n:[0 9]").await, 10);
    assert_eq!(found_in(&mut con, "ic", "@cat:{c1}").await, 10);

    // Writes reach every index; the key space shows each hash once.
    hash_set(&pods[1], "p:new", &[("cat", "c0"), ("n", "100")]).await;
    assert_eq!(found_in(&mut con, "ia", "@cat:{c0}").await, 11);
    assert_eq!(found_in(&mut con, "ib", "@n:[100 100]").await, 1);
    assert_eq!(found_in(&mut con, "ic", "@cat:{c0}").await, 11);
    hash_set(&pods[1], "p:new", &[("n", "200")]).await;
    assert_eq!(found_in(&mut con, "ib", "@n:[100 100]").await, 0);
    assert_eq!(found_in(&mut con, "ib", "@n:[200 200]").await, 1);
    let mut listed = list_keys(&mut con, "p:*").await;
    listed.sort();
    assert_eq!(listed.len() as u64, total + 1);
    listed.dedup();
    assert_eq!(listed.len() as u64, total + 1, "the key list repeats a key");

    // An expiry is on every copy: it shows, and removing it removes it everywhere.
    expire(&mut con, "p:new", 1000).await;
    let ttl = ttl_ms(&mut con, "p:new").await.unwrap();
    assert!(ttl > 0 && ttl <= 1_000_000);
    hash_set(&pods[1], "p:new", &[("cat", "c2")]).await;
    for pod in &pods {
        for name in ["ia", "ib", "ic"] {
            if let Ok(collection) = pod.node.database().collection(name) {
                if collection.exists("p:new") {
                    assert!(
                        collection.ttl("p:new").flatten().is_some(),
                        "{name} lost the expiry"
                    );
                }
            }
        }
    }
    assert!(persist(&mut con, "p:new").await);
    for pod in &pods {
        for name in ["ia", "ib", "ic"] {
            if let Ok(collection) = pod.node.database().collection(name) {
                if collection.exists("p:new") {
                    assert_eq!(collection.ttl("p:new"), Some(None), "{name} kept an expiry");
                }
            }
        }
    }

    // A delete removes every copy.
    assert_eq!(delete(&mut con, &["p:new"]).await, 1);
    for name in ["ia", "ib", "ic"] {
        assert_eq!(found_in(&mut con, name, "*").await, total, "{name}");
    }

    // Dropping one index leaves the hashes in the others; dropping the last gives them back.
    for name in ["ia", "ib"] {
        drop_index(&mut con, name, false).await;
        assert_eq!(found_in(&mut con, "ic", "*").await, total);
        assert_eq!(
            list_keys(&mut con, "p:*").await.len() as u64,
            total,
            "{name}"
        );
    }
    drop_index(&mut con, "ic", false).await;
    assert_eq!(list_keys(&mut con, "p:*").await.len() as u64, total);
    assert_eq!(hash_get_all(&pods[1], "p:3").await.len(), 2);
    for pod in &pods {
        for name in ["ia", "ib", "ic"] {
            assert!(pod.node.database().collection(name).is_err());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_one_of_two_indexes_deleting_documents_deletes_the_hashes_from_both() {
    let pods = cluster().await;
    let mut con = typed(&pods[0]).await;
    seed(&pods[0], |_| vec![("cat", "a".to_owned())]).await;
    try_create(&mut con, &spec("ia", &["p:"], vec![tag("cat")]))
        .await
        .unwrap();
    con.create_index(pb::CreateIndexRequest {
        filter: "@cat=='a'".to_owned(),
        ..spec("ib", &["p:"], vec![tag("cat")]).request()
    })
    .await
    .unwrap();
    drop_index(&mut con, "ia", true).await;
    assert_eq!(found_in(&mut con, "ib", "*").await, 0);
    let left = list_keys(&mut con, "p:*").await;
    assert!(left.is_empty(), "{left:?}");
}

const LEASE: Duration = Duration::from_millis(800);

/// A pod of the one partition whose pods are `peers`; `lease` decides which of them leads.
fn elected(name: &str, listener: TcpListener, peers: &[String], lease: &Arc<MemoryElector>) -> Pod {
    // So small that a pod that starts late cannot read the log from its beginning.
    let db = Database::new(Config {
        log_enabled: true,
        log_buffer_bytes: 4096,
        ..Config::default()
    });
    let router = Router::new(RouterConfig::new(0, vec![peers.to_vec()])).unwrap();
    let node = Arc::new(Node::elected(db, name).with_router(Arc::new(router)));
    let grpc = listener.local_addr().unwrap();
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    tokio::spawn(run_election(
        Arc::clone(&node),
        Arc::clone(lease) as _,
        Holder::new(name, grpc.to_string()),
        ElectionConfig {
            lease_duration: LEASE,
            renew_interval: Duration::from_millis(100),
            orphan_restore_after: Duration::from_secs(3600),
        },
    ));
    tokio::spawn(follow_master(Arc::clone(&node)));
    Pod { node, grpc }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Waits until `replica` holds everything `master` has logged and may take over.
async fn wait_in_sync(master: &Pod, replica: &Pod) {
    wait_until("the replica to be in sync", || {
        let applied = replica.node.applied_lsn();
        replica.node.is_synced()
            && replica.node.is_eligible()
            && applied == master.node.database().latest_lsn()
    })
    .await;
}

/// What a search for `query` in the index `idx` finds through `pod`: the number of hashes, or why it
/// is refused. Asks again only while no master can be reached.
async fn answer(pod: &Pod, query: &str) -> Result<u64, Code> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut client = typed(pod).await;
    loop {
        match search(&mut client, "idx", query).await {
            Ok(found) => return Ok(found.total),
            Err(e) if e.code() == Code::Unavailable && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => return Err(e.code()),
        }
    }
}

/// A field that the definition lacks finds nothing.
///
/// A search goes to the master, so what a replica holds shows once it leads. Each takeover
/// starts from an older definition in memory; the pod that just synced holds none yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_sees_an_index_change_on_every_node() {
    const COLOR: &str = "@color:{red}";
    const PRICE: &str = "@price:[1 1]";
    const SIZE: &str = "@size:{big}";
    let lease = MemoryElector::new(LEASE);
    let (on_a, on_b) = (
        TcpListener::bind("127.0.0.1:0").await.unwrap(),
        TcpListener::bind("127.0.0.1:0").await.unwrap(),
    );
    let peers = [&on_a, &on_b].map(|l| l.local_addr().unwrap().to_string());
    let a = elected("a", on_a, &peers, &lease);
    wait_until("a to lead", || a.node.is_master()).await;
    let mut client = typed(&a).await;
    assert_eq!(answer(&a, COLOR).await, Err(Code::NotFound));

    // Created, and altered: the next search on the master.
    try_create(&mut client, &spec("idx", &["p:"], vec![tag("color")]))
        .await
        .unwrap();
    assert_eq!(answer(&a, COLOR).await, Ok(0));
    let hash = [("color", "red"), ("price", "1"), ("size", "big")];
    hash_set(&a, "p:1", &hash).await;
    assert_eq!(answer(&a, COLOR).await, Ok(1));
    assert_eq!(answer(&a, PRICE).await, Ok(0));
    try_alter(&mut client, "idx", vec![numeric("price")])
        .await
        .unwrap();
    assert_eq!(answer(&a, PRICE).await, Ok(1));

    // A replica that got the definition with a full sync, and leads.
    for i in 0..500 {
        a.node
            .database()
            .collection("idx")
            .unwrap()
            .insert(&format!("p:more{i}"), &[("color", b"blue")])
            .unwrap();
    }
    assert!(a.node.database().log_from(1).is_none());
    let b = elected("b", on_b, &peers, &lease);
    wait_in_sync(&a, &b).await;
    assert_eq!(b.node.full_syncs(), 1);
    assert_eq!(answer(&b, PRICE).await, Ok(1));
    lease.cut_off("a");
    wait_until("b to lead", || b.node.is_master()).await;
    assert_eq!(answer(&b, PRICE).await, Ok(1));
    assert_eq!(answer(&b, SIZE).await, Ok(0));

    // Altered on the new master; the old one, which knows its own list, gets that and leads again.
    lease.restore("a");
    wait_in_sync(&b, &a).await;
    let mut client = typed(&b).await;
    try_alter(&mut client, "idx", vec![tag("size")])
        .await
        .unwrap();
    assert_eq!(answer(&b, SIZE).await, Ok(1));
    wait_in_sync(&b, &a).await;
    assert_eq!(answer(&a, SIZE).await, Ok(1));
    lease.cut_off("b");
    wait_until("a to lead", || a.node.is_master()).await;
    assert_eq!(answer(&a, SIZE).await, Ok(1));

    // Dropped, and created with other fields: the same the other way round.
    lease.restore("b");
    wait_in_sync(&a, &b).await;
    let mut client = typed(&a).await;
    drop_index(&mut client, "idx", false).await;
    assert_eq!(answer(&a, COLOR).await, Err(Code::NotFound));
    wait_in_sync(&a, &b).await;
    assert_eq!(answer(&b, COLOR).await, Err(Code::NotFound));
    lease.cut_off("a");
    wait_until("b to lead", || b.node.is_master()).await;
    assert_eq!(answer(&b, COLOR).await, Err(Code::NotFound));
    let mut client = typed(&b).await;
    try_create(&mut client, &spec("idx", &["p:"], vec![tag("size")]))
        .await
        .unwrap();
    assert_eq!(answer(&b, SIZE).await, Ok(1));
    assert_eq!(answer(&b, COLOR).await, Ok(0));
}

// ---- source scan below ----

/// This file builds no command: it has no word-command connection, no line or word entry point,
/// and no string that holds a command or option word.
#[test]
fn uses_no_command_words() {
    const SOURCE: &str = include_str!("cluster_index.rs");
    const MARK: &str = "// ---- source scan below ----";
    let (code, _) = SOURCE.split_once(MARK).unwrap();

    // Names and calls: the connection type and the two entry points that take words.
    let connection = ["C", "on"].concat();
    for token in code.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        assert_ne!(token, connection, "the word-command connection is used");
    }
    for needle in [[".li", "ne("].concat(), [".ru", "n("].concat()] {
        assert!(!code.contains(&needle), "{needle} is called");
    }

    // Strings: no token of a string literal is a command or option word.
    const WORDS: [&str; 24] = [
        "ON",
        "HASH",
        "PREFIX",
        "SCHEMA",
        "FILTER",
        "SORTABLE",
        "NOCONTENT",
        "LIMIT",
        "GROUPBY",
        "ADD",
        "DD",
        "SKIPINITIALSCAN",
        "HSET",
        "HGET",
        "HGETALL",
        "DEL",
        "EXISTS",
        "EXPIRE",
        "TTL",
        "PERSIST",
        "KEYS",
        "NUMERIC",
        "MAXTEXTFIELDS",
        "NOOFFSETS",
    ];
    for line in code.lines() {
        let line = line.split("//").next().unwrap_or("");
        for (i, literal) in line.split('"').enumerate() {
            if i % 2 == 0 {
                continue;
            }
            for token in literal.split_whitespace() {
                assert!(
                    !WORDS.contains(&token) && !token.starts_with("FT."),
                    "`{token}` is a command word, in {line}"
                );
            }
        }
    }
}

// ---- synonym groups ----

async fn try_set_synonyms(
    client: &mut Client,
    index: &str,
    group: &str,
    words: &[&str],
) -> Result<(), Status> {
    let request = pb::SetSynonymGroupRequest {
        index: index.to_owned(),
        group: group.to_owned(),
        words: words.iter().map(|w| (*w).to_owned()).collect(),
    };
    client.set_synonym_group(request).await.map(|_| ())
}

async fn try_delete_synonyms(client: &mut Client, index: &str, group: &str) -> Result<(), Status> {
    let request = pb::DeleteSynonymGroupRequest {
        index: index.to_owned(),
        group: group.to_owned(),
    };
    client.delete_synonym_group(request).await.map(|_| ())
}

/// Each group of `index` as its name and its words.
async fn synonyms(client: &mut Client, index: &str) -> Result<Vec<(String, Vec<String>)>, Status> {
    let request = pb::SynonymGroupsRequest {
        index: index.to_owned(),
    };
    let reply = client.synonym_groups(request).await?.into_inner();
    Ok(reply
        .groups
        .into_iter()
        .map(|g| (g.name, g.words))
        .collect())
}

/// The groups that each partition itself holds for `index`.
fn held_synonyms(pods: &[Pod], index: &str) -> Vec<Vec<String>> {
    pods.iter()
        .map(|pod| {
            let defs = rations::registry::definitions(pod.node.database()).unwrap();
            let def = defs.iter().find(|d| d.name == index).unwrap();
            let groups = def.synonyms.groups().iter();
            groups.map(|(name, _)| name.clone()).collect()
        })
        .collect()
}

/// The index `ads` over titles of which some say `car`, some `auto` and some neither.
async fn car_ads(pod: &Pod) {
    let mut client = typed(pod).await;
    let title = index_field("title", IndexFieldType::Text, false);
    try_create(&mut client, &spec("ads", &["p:"], vec![title]))
        .await
        .unwrap();
    seed(pod, |i| {
        let title = ["used car", "auto for sale today", "red bike", "car car"][i % 4];
        vec![("title", title.to_owned())]
    })
    .await;
}

/// The keys and scores that `query` finds, best first.
async fn scored(client: &mut Client, query: &str) -> Vec<(String, f64)> {
    let request = pb::SearchRequest {
        index: "ads".to_owned(),
        query: query.to_owned(),
        no_content: true,
        with_scores: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 100,
        }),
        ..Default::default()
    };
    let reply = client.search(request).await.unwrap().into_inner();
    let documents = reply.documents.into_iter();
    documents.map(|d| (d.key, d.score.unwrap())).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synonym_groups_reach_every_partition() {
    let pods = cluster().await;
    let one = start_cluster(1).await;
    car_ads(&pods[0]).await;
    car_ads(&one[0]).await;
    let mut con = typed(&pods[1]).await;
    let mut single = typed(&one[0]).await;
    con.add_alias(alias_request("shop", "ads")).await.unwrap();

    for words in [&["car", "auto"][..], &["car", "bike"]] {
        try_set_synonyms(&mut con, "ads", "cars", words)
            .await
            .unwrap();
        try_set_synonyms(&mut single, "ads", "cars", words)
            .await
            .unwrap();
        let expected = scored(&mut single, "car").await;
        assert!(expected.len() > keys().len() / 2, "{expected:?}");
        for pod in &pods {
            let mut client = typed(pod).await;
            assert_eq!(scored(&mut client, "car").await, expected);
            let words: Vec<String> = words.iter().map(|w| (*w).to_owned()).collect();
            let listed = vec![("cars".to_owned(), words)];
            assert_eq!(synonyms(&mut client, "ads").await.unwrap(), listed);
            assert_eq!(synonyms(&mut client, "shop").await.unwrap(), listed);
        }
    }

    for pod in &pods {
        let mut client = typed(pod).await;
        for error in [
            try_set_synonyms(&mut client, "nope", "g", &["a"])
                .await
                .unwrap_err(),
            try_set_synonyms(&mut client, "shop", "g", &["a"])
                .await
                .unwrap_err(),
            try_delete_synonyms(&mut client, "nope", "cars")
                .await
                .unwrap_err(),
            synonyms(&mut client, "nope").await.unwrap_err(),
        ] {
            assert_eq!(error.code(), Code::NotFound, "{error}");
        }
    }

    try_delete_synonyms(&mut con, "ads", "cars").await.unwrap();
    let error = try_delete_synonyms(&mut con, "ads", "cars")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    for pod in &pods {
        let mut client = typed(pod).await;
        assert_eq!(scored(&mut client, "car").await.len(), keys().len() / 2);
        assert!(synonyms(&mut client, "ads").await.unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_synonym_group_changes_no_partition() {
    let pods = cluster().await;
    car_ads(&pods[0]).await;
    let mut con = typed(&pods[1]).await;
    try_set_synonyms(&mut con, "ads", "cars", &["car", "auto"])
        .await
        .unwrap();
    let many: Vec<String> = (0..101).map(|i| format!("w{i}")).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    for words in [&many[..], &["used car"], &["car", ""], &[]] {
        for group in ["cars", "new"] {
            let error = try_set_synonyms(&mut con, "ads", group, words)
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        }
    }
    assert_eq!(held_synonyms(&pods, "ads"), vec![vec!["cars"]; 3]);
    let kept = vec![("cars".to_owned(), vec!["car".to_owned(), "auto".to_owned()])];
    assert_eq!(synonyms(&mut con, "ads").await.unwrap(), kept);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_synonym_change_may_be_sent_again() {
    let (pods, between) = cluster_recorded(PARTITIONS).await;
    car_ads(&pods[0]).await;
    let mut con = typed(&pods[0]).await;
    let last = PARTITIONS as usize - 1;

    between.cut(Some("FT.SYNSET"));
    let error = try_set_synonyms(&mut con, "ads", "cars", &["car", "auto"])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    // Only the pod that was asked has it: it did not need the network for its own part.
    let held = held_synonyms(&pods, "ads");
    assert_eq!(held[0], ["cars"]);
    assert!(held[last].is_empty(), "{held:?}");
    between.cut(None);
    try_set_synonyms(&mut con, "ads", "cars", &["car", "auto"])
        .await
        .unwrap();
    assert_eq!(held_synonyms(&pods, "ads"), vec![vec!["cars"]; 3]);

    // A delete that was done by partition 0, which is asked first, and not by the others.
    between.cut(Some("FT.SYNDEL"));
    let error = try_delete_synonyms(&mut con, "ads", "cars")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    let held = held_synonyms(&pods, "ads");
    assert!(held[0].is_empty(), "{held:?}");
    assert_eq!(held[last], ["cars"]);
    between.cut(None);
    try_delete_synonyms(&mut con, "ads", "cars").await.unwrap();
    assert_eq!(held_synonyms(&pods, "ads"), vec![Vec::<String>::new(); 3]);
}
