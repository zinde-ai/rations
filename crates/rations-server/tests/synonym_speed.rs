//! Measures one gRPC write to a nearly full synonym table on three local partitions.

mod support;

use std::time::{Duration, Instant};

use rations_server::pb::{SetSynonymGroupRequest, SynonymGroupsRequest};
use support::typed_seed::{text, IndexSpec};
use support::{cluster, typed};

fn group(number: usize) -> SetSynonymGroupRequest {
    let words = (0..100)
        .map(|member| format!("word{:05}", number * 100 + member))
        .collect();
    SetSynonymGroupRequest {
        index: "ads".into(),
        group: format!("g{number:04}"),
        words,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_set_among_many_groups_is_quick() {
    if cfg!(debug_assertions) {
        return; // The workload and its time limit are for the separate release run.
    }
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    let spec = IndexSpec {
        name: "ads",
        prefixes: &["ad:"],
        fields: vec![text("title")],
    };
    client.create_index(spec.request()).await.unwrap();
    for number in 0..999 {
        client.set_synonym_group(group(number)).await.unwrap();
    }

    let last = group(999);
    let start = Instant::now();
    let result = client.set_synonym_group(last).await;
    let elapsed = start.elapsed();
    result.unwrap();
    assert!(
        elapsed < Duration::from_millis(40),
        "SetSynonymGroup with 99,900 existing words took {elapsed:?}, expected under 40 ms"
    );

    for pod in &pods {
        let groups = typed(pod)
            .await
            .synonym_groups(SynonymGroupsRequest {
                index: "ads".into(),
            })
            .await
            .unwrap()
            .into_inner()
            .groups;
        assert_eq!(groups.len(), 1000);
        for (number, actual) in groups.iter().enumerate() {
            let expected = group(number);
            assert_eq!(actual.name, expected.group);
            assert_eq!(actual.words, expected.words, "{}", actual.name);
        }
    }
}
