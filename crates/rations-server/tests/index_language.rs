//! The language of an index over gRPC on a cluster: each partition gives it to the text fields without an
//! analyzer, also to one that is added later, and an alter that is sent again sees which partitions
//! have the field.

#[path = "support/one_partition.rs"]
mod one_partition;
mod support;

use one_partition::{fields_on, index_names, on_one};
use rations_server::partition_of;
use rations_server::pb;
use support::typed_seed::{create_index_request, hash_set, tag, text};
use support::{cluster, cluster_recorded, typed, Pod};
use tonic::{Code, Status};

fn goods(language: &str, fields: Vec<pb::IndexField>) -> pb::CreateIndexRequest {
    pb::CreateIndexRequest {
        name: "goods".to_owned(),
        prefixes: vec!["g:".to_owned()],
        fields,
        language: language.to_owned(),
        ..Default::default()
    }
}

async fn alter(pod: &Pod, field: &pb::IndexField) -> Result<(), Status> {
    let request = pb::AlterIndexRequest {
        name: "goods".to_owned(),
        add_fields: vec![field.clone()],
    };
    typed(pod).await.alter_index(request).await.map(|_| ())
}

/// Stores records on every partition of `pods` and returns their keys, sorted.
async fn store(pods: &[Pod]) -> Vec<String> {
    let partitions = pods.len() as u32;
    let mut keys: Vec<String> = (0..30).map(|i| format!("g:{i}")).collect();
    keys.sort();
    for partition in 0..partitions {
        let on_it = |key: &String| partition_of(key, partitions) == partition;
        assert!(keys.iter().any(on_it), "partition {partition}");
    }
    for key in &keys {
        let fields = [("title", "Los zapatos"), ("body", "Gatos negros")];
        hash_set(&pods[0], key, &fields).await;
    }
    keys
}

/// The keys `query` finds through `pod`, sorted.
async fn found(pod: &Pod, query: &str) -> Vec<String> {
    let request = pb::SearchRequest {
        index: "goods".to_owned(),
        query: query.to_owned(),
        no_content: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 100,
        }),
        ..Default::default()
    };
    let reply = typed(pod).await.search(request).await.unwrap().into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    keys
}

/// The name and the analyzer of each field in `GetIndex`, asked through `pod`.
async fn shown(pod: &Pod) -> Vec<(String, Option<String>)> {
    let request = pb::GetIndexRequest {
        name: "goods".to_owned(),
    };
    let reply = typed(pod).await.get_index(request).await.unwrap();
    let fields = reply.into_inner().fields.into_iter();
    fields.map(|field| (field.name, field.analyzer)).collect()
}

fn spanish(name: &str) -> (String, Option<String>) {
    (name.to_owned(), Some("spanish".to_owned()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_partition_follows_the_language_of_the_index() {
    let pods = cluster(3).await;
    create_index_request(&pods[0], goods("Spanish", vec![text("title")])).await;
    let keys = store(&pods).await;
    for pod in &pods {
        assert_eq!(shown(pod).await, [spanish("title")]);
        // Only the Spanish stems find `zapata`, the English ones find `zapato` too.
        for query in ["@title:zapato", "@title:zapata"] {
            assert_eq!(found(pod, query).await, keys, "{query}");
        }
    }

    alter(&pods[1], &text("body")).await.unwrap();
    for pod in &pods {
        assert_eq!(shown(pod).await, [spanish("title"), spanish("body")]);
        assert_eq!(found(pod, "@body:gata").await, keys);
        assert_eq!(found(pod, "@title:zapata").await, keys);
        let error = alter(pod, &text("body")).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        assert!(error.message().contains("Duplicate field"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn altering_again_finishes_a_field_that_follows_the_language() {
    // The partition that has the change, and the one that is asked to finish it.
    for (done, asked) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        let (pods, between) = cluster_recorded(2).await;
        create_index_request(&pods[0], goods("spanish", vec![tag("brand")])).await;
        let keys = store(&pods).await;

        between.cut(Some("FT.ALTER"));
        let error = alter(&pods[done], &text("body")).await.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        let counts = [0, 1].map(|p| fields_on(&pods[p], "goods").unwrap().len());
        assert_eq!((counts[done], counts[1 - done]), (2, 1));

        between.cut(None);
        let written = pods[done].node.database().latest_lsn();
        alter(&pods[asked], &text("body")).await.unwrap();
        let fields = fields_on(&pods[0], "goods").unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[1].analyzer_name(), Some("spanish"));
        assert_eq!(fields_on(&pods[1], "goods"), Some(fields));
        // The partition that had the field was not built again.
        assert_eq!(pods[done].node.database().latest_lsn(), written);
        for pod in &pods {
            assert_eq!(found(pod, "@body:gata").await, keys);
        }

        let error = alter(&pods[asked], &text("body")).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        assert!(error.message().contains("Duplicate field"), "{error}");
    }
}

/// A field that one partition has with another analyzer is not the one that is asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_with_another_analyzer_refuses_the_field() {
    for holder in 0..2 {
        let pods = cluster(2).await;
        create_index_request(&pods[0], goods("spanish", vec![tag("brand")])).await;
        let added = "FT.ALTER goods SCHEMA ADD body TEXT ANALYZER english";
        on_one(&pods[holder], added).await;
        let fields = || [0, 1].map(|p| fields_on(&pods[p], "goods"));
        let before = fields();
        for pod in &pods {
            let error = alter(pod, &text("body")).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{error}");
            assert_eq!(fields(), before);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_language_is_refused_and_no_partition_has_the_index() {
    let pods = cluster(2).await;
    for language in ["klingon", "standard", "keyword"] {
        for field in [text("title"), tag("brand")] {
            let mut client = typed(&pods[1]).await;
            let request = goods(language, vec![field]);
            let error = client.create_index(request).await.unwrap_err();
            let wanted = format!("the language {language} is not supported by Rations");
            assert!(error.message().contains(&wanted), "{error}");
            for pod in &pods {
                assert!(fields_on(pod, "goods").is_none());
            }
            assert!(index_names(&mut client).await.is_empty());
        }
    }
}
