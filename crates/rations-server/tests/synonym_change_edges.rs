//! Search results immediately after changing an index whose synonym lookup is warm.

mod support;

use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{
    DeleteSynonymGroupRequest, Field, HashSetRequest, SearchRequest, SearchResponse,
    SetSynonymGroupRequest,
};
use support::typed_seed::{text, IndexSpec};
use support::{cluster, typed};
use tonic::transport::Channel;

async fn search(client: &mut RationsClient<Channel>, index: &str, query: &str) -> SearchResponse {
    client
        .search(SearchRequest {
            index: index.into(),
            query: query.into(),
            with_scores: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
}

async fn check(client: &mut RationsClient<Channel>, query: &str, explicit: &str, keys: &[&str]) {
    let found = search(client, "grouped", query).await;
    let expected = search(client, "plain", explicit).await;
    assert_eq!(found.total, keys.len() as u64, "{query} as {explicit}");
    let mut actual_keys: Vec<_> = found.documents.iter().map(|doc| doc.key.as_str()).collect();
    actual_keys.sort_unstable();
    assert_eq!(actual_keys, keys, "{query} as {explicit}");
    assert!(found.documents.iter().all(|doc| doc.score.is_some()));
    assert_eq!(found.total, expected.total);
    assert_eq!(found.documents, expected.documents, "{query} as {explicit}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_warm_search_sees_each_group_change() {
    let pods = cluster(3).await;
    let mut writer = typed(&pods[0]).await;
    let mut reader = typed(&pods[2]).await;
    for name in ["grouped", "plain"] {
        writer
            .create_index(
                IndexSpec {
                    name,
                    prefixes: &["ad:"],
                    fields: vec![text("title")],
                }
                .request(),
            )
            .await
            .unwrap();
    }
    for (key, title) in [
        ("ad:0", "car car"),
        ("ad:1", "used auto"),
        ("ad:2", "sedan"),
        ("ad:3", "bike"),
        ("ad:4", "cycle cycle"),
        ("ad:5", "other"),
    ] {
        writer
            .hash_set(HashSetRequest {
                key: key.into(),
                fields: vec![Field {
                    name: "title".into(),
                    value: title.as_bytes().to_vec(),
                }],
            })
            .await
            .unwrap();
    }

    let set = |group: &str, words: [&str; 2]| SetSynonymGroupRequest {
        index: "grouped".into(),
        group: group.into(),
        words: words.map(str::to_owned).into(),
    };
    writer
        .set_synonym_group(set("z-bike", ["bike", "cycle"]))
        .await
        .unwrap();
    check(&mut reader, "bike", "(bike|cycle)", &["ad:3", "ad:4"]).await;
    check(&mut reader, "car", "car", &["ad:0"]).await;

    writer
        .set_synonym_group(set("a-car", ["car", "auto"]))
        .await
        .unwrap();
    check(&mut reader, "car", "(car|auto)", &["ad:0", "ad:1"]).await;
    check(&mut reader, "bike", "(bike|cycle)", &["ad:3", "ad:4"]).await;

    writer
        .set_synonym_group(set("a-car", ["car", "sedan"]))
        .await
        .unwrap();
    check(&mut reader, "car", "(car|sedan)", &["ad:0", "ad:2"]).await;
    check(&mut reader, "auto", "auto", &["ad:1"]).await;
    check(&mut reader, "bike", "(bike|cycle)", &["ad:3", "ad:4"]).await;

    writer
        .delete_synonym_group(DeleteSynonymGroupRequest {
            index: "grouped".into(),
            group: "a-car".into(),
        })
        .await
        .unwrap();
    check(&mut reader, "car", "car", &["ad:0"]).await;
    check(&mut reader, "sedan", "sedan", &["ad:2"]).await;
    check(&mut reader, "bike", "(bike|cycle)", &["ad:3", "ad:4"]).await;
}
