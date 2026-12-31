//! A search and an aggregation by key prefix while the partitions have other synonym groups.

use rations_server::pb::aggregate_step::Kind as Step;
use rations_server::pb::{self, rations_client::RationsClient};
use tonic::transport::Channel;
use tonic::Code;

mod support;

use support::typed_seed::{text, IndexSpec};
use support::{cluster_recorded, typed};

type Client = RationsClient<Channel>;

fn by_prefix() -> pb::SearchRequest {
    pb::SearchRequest {
        key_prefix: Some("p:".into()),
        query: "car".into(),
        no_content: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 1000,
        }),
        ..Default::default()
    }
}

/// An aggregation by the prefix: grouped, or on the documents themselves.
fn aggregate(grouped: bool) -> pb::AggregateRequest {
    let group = pb::AggregateGroupBy {
        fields: vec![],
        reducers: vec![pb::AggregateReducer {
            function: "COUNT".into(),
            alias: "n".into(),
            ..Default::default()
        }],
    };
    pb::AggregateRequest {
        key_prefix: Some("p:".into()),
        query: "car".into(),
        steps: grouped
            .then_some(pb::AggregateStep {
                kind: Some(Step::GroupBy(group)),
            })
            .into_iter()
            .collect(),
        ..Default::default()
    }
}

/// The index that answers each call by prefix.
async fn answering(client: &mut Client) -> Vec<String> {
    let mut names = vec![client.search(by_prefix()).await.unwrap().into_inner().index];
    for grouped in [true, false] {
        let rows = client.aggregate(aggregate(grouped)).await.unwrap();
        names.push(rows.into_inner().index);
    }
    names
}

/// Another index over the same prefix does not take over while the groups of the first differ. A
/// page token holds the groups, so the first page that asks for one is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_index_answers_a_prefix_while_its_groups_differ() {
    let (pods, between) = cluster_recorded(3).await;
    let mut client = typed(&pods[0]).await;
    for name in ["ads", "ads2"] {
        let spec = IndexSpec {
            name,
            prefixes: &["p:"],
            fields: vec![text("title")],
        };
        client.create_index(spec.request()).await.unwrap();
    }
    for i in 0..40 {
        let request = pb::HashSetRequest {
            key: format!("p:{i}"),
            fields: vec![pb::Field {
                name: "title".into(),
                value: ["used car", "old auto"][i % 2].into(),
            }],
        };
        client.hash_set(request).await.unwrap();
    }
    let before = answering(&mut client).await;
    let chosen = before[0].clone();
    between.cut(Some("FT.SYNSET"));
    let request = pb::SetSynonymGroupRequest {
        index: chosen.clone(),
        group: "cars".into(),
        words: vec!["car".into(), "auto".into()],
    };
    client.set_synonym_group(request).await.unwrap_err();
    between.cut(None);

    for pod in &pods {
        let mut client = typed(pod).await;
        assert_eq!(answering(&mut client).await, before);
        for request in [
            by_prefix(),
            pb::SearchRequest {
                key_prefix: None,
                index: chosen.clone(),
                ..by_prefix()
            },
        ] {
            let paged = pb::SearchRequest {
                with_page_token: true,
                ..request
            };
            // By prefix the other index, whose groups agree, may answer instead.
            match client.search(paged).await {
                Ok(found) => assert_ne!(found.into_inner().index, chosen),
                Err(error) => assert_eq!(error.code(), Code::Unavailable, "{error}"),
            }
        }
    }
}
