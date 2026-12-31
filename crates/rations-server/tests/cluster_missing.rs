//! `ismissing(@f)` on fields that index their absence, across the partitions of a cluster and
//! over the typed calls of the `Rations` service: a hash matches while it lacks the field, and
//! never once expired.

mod support;

use std::time::Duration;

use rations_server::partition_of;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, aggregate_step::Kind as Step, IndexFieldType as Type};
use support::typed_seed::{create_index, hash_set, index_field, tag, IndexSpec};
use support::{cluster, typed};
use tonic::transport::Channel;

const PARTITIONS: u32 = 3;

type Client = RationsClient<Channel>;

/// `field`, found by `ismissing` where a hash lacks it.
fn or_missing(field: pb::IndexField) -> pb::IndexField {
    pb::IndexField {
        index_missing: true,
        ..field
    }
}

/// The keys a search of `ix` found, in key order.
async fn found(client: &mut Client, query: &str) -> Vec<String> {
    client
        .search(pb::SearchRequest {
            index: "ix".to_owned(),
            query: query.to_owned(),
            no_content: true,
            sort_by: Some(pb::SortField {
                field: "k".to_owned(),
                order: pb::Order::Asc as i32,
            }),
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 100,
            }),
            dialect: Some(2),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .into_inner()
        .documents
        .into_iter()
        .map(|d| d.key)
        .collect()
}

/// Removes the field `field`, which the hash `key` has.
async fn remove(client: &mut Client, key: &str, field: &str) {
    let reply = client
        .hash_remove(pb::HashRemoveRequest {
            key: key.to_owned(),
            fields: vec![field.to_owned()],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.removed, 1, "{key} {field}");
}

/// Lets the hash `key`, which exists, expire in `seconds`.
async fn expire(client: &mut Client, key: &str, seconds: i64) {
    let reply = client
        .expire_key(pb::ExpireKeyRequest {
            key: key.to_owned(),
            seconds,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(reply.applied, "{key}");
}

#[tokio::test]
async fn a_hash_matches_ismissing_while_it_lacks_the_field_and_never_once_expired() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["h:"],
            fields: vec![
                index_field("k", Type::Tag, true),
                or_missing(tag("c")),
                or_missing(index_field("n", Type::Numeric, false)),
            ],
        },
    )
    .await;
    // Keys on every partition.
    let keys: Vec<String> = (0..12).map(|i| format!("h:{i:02}")).collect();
    let mut owners: Vec<u32> = keys.iter().map(|k| partition_of(k, PARTITIONS)).collect();
    owners.sort_unstable();
    owners.dedup();
    assert_eq!(owners.len(), PARTITIONS as usize);
    for key in &keys {
        hash_set(&pods[0], key, &[("k", key), ("c", "red"), ("n", "1")]).await;
    }
    let mut client = typed(&pods[0]).await;
    assert!(found(&mut client, "ismissing(@c)").await.is_empty());

    // Through another pod: a hash matches once the field is deleted, and stops once it is
    // set again.
    let mut other = typed(&pods[1]).await;
    for key in ["h:01", "h:05", "h:10"] {
        remove(&mut other, key, "c").await;
    }
    assert_eq!(
        found(&mut client, "ismissing(@c)").await,
        ["h:01", "h:05", "h:10"]
    );
    assert_eq!(found(&mut client, "-ismissing(@c)").await.len(), 9);
    assert_eq!(
        found(&mut client, "ismissing(@c) | ismissing(@n)").await,
        ["h:01", "h:05", "h:10"]
    );
    hash_set(&pods[1], "h:05", &[("c", "blue")]).await;
    assert_eq!(found(&mut client, "ismissing(@c)").await, ["h:01", "h:10"]);
    remove(&mut other, "h:07", "n").await;
    assert_eq!(found(&mut client, "ismissing(@n)").await, ["h:07"]);

    // An expired hash never matches: through every pod right after it expires, and later.
    expire(&mut other, "h:01", 1).await;
    expire(&mut other, "h:07", 1).await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    for pod in &pods {
        let mut client = typed(pod).await;
        assert_eq!(found(&mut client, "ismissing(@c)").await, ["h:10"]);
        assert!(found(&mut client, "ismissing(@n)").await.is_empty());
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(found(&mut client, "ismissing(@c)").await, ["h:10"]);
    assert_eq!(found(&mut client, "*").await.len(), 10);

    // An aggregation reads it too.
    let reply = client
        .aggregate(pb::AggregateRequest {
            index: "ix".to_owned(),
            query: "ismissing(@c)".to_owned(),
            steps: vec![pb::AggregateStep {
                kind: Some(Step::Load(pb::AggregateLoad {
                    fields: vec![pb::ReturnField {
                        name: "k".to_owned(),
                        alias: String::new(),
                    }],
                    all: false,
                })),
            }],
            dialect: Some(2),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.rows.len(), 1, "{reply:?}");
}
