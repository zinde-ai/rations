//! Edges of the limit of a reply on the server: an aggregation through a pod of an earlier
//! version, and `Data.Query` and `ListKeys` at the exact byte.

mod support;

use std::sync::Arc;

use rations::db::{Config, Database};
use rations_server::pb::data_client::DataClient;
use rations_server::pb::{
    self, admin_client::AdminClient, forward_reply::Kind, internal_client::InternalClient,
};
use rations_server::{serve, Node};
use support::raw::channel;
use support::typed_seed::{create_index, hash_set, tag, IndexSpec};
use support::{cluster_with, typed, Pod};
use tonic::Code;

/// A pod of an earlier version that merges an aggregation fetches the documents with
/// `FT._PARTS`. An upgraded partition must still answer it: aggregations have no limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregation_of_an_earlier_pod_is_not_refused() {
    let pods = cluster_with(1, false, |_, node| node.with_max_reply_bytes(2000)).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields: vec![tag("cat")],
        },
    )
    .await;
    let body = "x".repeat(1500);
    for key in ["d:1", "d:2"] {
        hash_set(&pods[0], key, &[("cat", "a"), ("body", &body)]).await;
    }
    // What the earlier version sends for the documents of an aggregation of every match.
    let request = pb::ForwardRequest {
        args: ["FT._PARTS", "ix", "*", "LIMIT", "0", "10000"]
            .iter()
            .map(|word| word.as_bytes().to_vec())
            .collect(),
    };
    let mut internal = InternalClient::new(channel(pods[0].grpc).await);
    let reply = internal.forward(request).await.unwrap().into_inner();
    assert!(
        matches!(reply.kind, Some(Kind::Bulk(_))),
        "{:?}",
        reply.kind
    );
}

/// A pod without partitions whose limit is `max`.
async fn lone(max: usize) -> Pod {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap();
    let node = Node::new(Database::new(Config::default()), "node-0").with_max_reply_bytes(max);
    let node = Arc::new(node);
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    Pod { node, grpc }
}

/// Without partitions, `Data.Query` has a way of its own to the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_pod_holds_a_query_to_the_limit() {
    let pod = lone(400).await;
    let uri = format!("http://{}", pod.grpc);
    let mut admin = AdminClient::connect(uri.clone()).await.unwrap();
    admin
        .create_collection(pb::CreateCollectionRequest {
            name: "items".to_owned(),
            schema: Vec::new(),
        })
        .await
        .unwrap();
    let mut data = DataClient::connect(uri).await.unwrap();
    for key in ["a", "b", "c"] {
        data.insert(pb::InsertRequest {
            collection: "items".to_owned(),
            key: key.to_owned(),
            fields: vec![pb::Field {
                name: "body".to_owned(),
                value: vec![b'x'; 150],
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let query = |offset, limit| pb::QueryRequest {
        collection: "items".to_owned(),
        offset,
        limit,
        ..Default::default()
    };
    let status = data.query(query(0, None)).await.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert!(status
        .message()
        .starts_with("the reply is larger than 400 bytes"));
    let page = data.query(query(0, Some(2))).await.unwrap().into_inner();
    assert_eq!((page.total, page.rows.len()), (3, 2));
    let grouped = pb::QueryRequest {
        group_by: vec!["body".to_owned()],
        ..query(0, None)
    };
    // Grouping by a field the schema does not have is refused for that, not for its size.
    let answer = data.query(grouped).await;
    assert!(answer
        .err()
        .is_none_or(|s| s.code() != Code::ResourceExhausted));
}

/// The keys of all partitions are counted in bytes, not in characters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_listing_is_counted_in_bytes_over_the_partitions() {
    let keys: Vec<String> = (0..12).map(|i| format!("é🦊{i:02}")).collect();
    let bytes: usize = keys.iter().map(String::len).sum();
    for (max, fits) in [(bytes, true), (bytes - 1, false)] {
        let pods = cluster_with(3, false, |_, node| node.with_max_reply_bytes(max)).await;
        for key in &keys {
            hash_set(&pods[0], key, &[("f", "1")]).await;
        }
        for pod in &pods {
            let request = pb::ListKeysRequest {
                pattern: "*".to_owned(),
            };
            let reply = typed(pod).await.list_keys(request).await;
            match fits {
                true => assert_eq!(reply.unwrap().into_inner().keys.len(), keys.len()),
                false => assert_eq!(reply.unwrap_err().code(), Code::ResourceExhausted),
            }
        }
    }
}
