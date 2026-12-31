//! At capacity, every partition keeps the exact saved groups after a refused write.

mod support;

use rations::registry;
use rations_server::pb::SetSynonymGroupRequest;
use support::typed_seed::{text, IndexSpec};
use support::{cluster, typed, Pod};
use tonic::Code;

fn assert_saved(pods: &[Pod], expected: &[(String, Vec<String>)]) {
    for (number, pod) in pods.iter().enumerate() {
        let definitions = registry::definitions(pod.node.database()).unwrap();
        let ads = definitions.iter().find(|def| def.name == "ads").unwrap();
        assert_eq!(ads.synonyms.groups(), expected, "partition {number}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_sets_at_capacity_keep_every_saved_group() {
    let pods = cluster(3).await;
    let mut creator = typed(&pods[0]).await;
    creator
        .create_index(
            IndexSpec {
                name: "ads",
                prefixes: &["ad:"],
                fields: vec![text("title")],
            }
            .request(),
        )
        .await
        .unwrap();
    let request = |group: String, words: Vec<String>| SetSynonymGroupRequest {
        index: "ads".into(),
        group,
        words,
    };
    let mut expected = Vec::new();
    for number in 0..1000 {
        let group = format!("g{number:04}");
        let words = vec![format!("word{number:04}")];
        creator
            .set_synonym_group(request(group.clone(), words.clone()))
            .await
            .unwrap();
        expected.push((group, words));
    }

    let mut writer = typed(&pods[2]).await;
    let replacement: Vec<_> = (0..100).map(|at| format!("replacement{at:02}")).collect();
    writer
        .set_synonym_group(request("g0500".into(), replacement.clone()))
        .await
        .unwrap();
    expected[500].1 = replacement;
    assert_saved(&pods, &expected);

    for (name, words) in [
        ("extra", vec!["valid".into()]),
        ("g0500", vec!["valid".into(), "two\u{3000}words".into()]),
        ("g0500", vec![String::new()]),
        ("g0500", Vec::new()),
        (
            "g0500",
            (0..101).map(|at| format!("extra{at:03}")).collect(),
        ),
    ] {
        let error = writer
            .set_synonym_group(request(name.into(), words))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{name}: {error}");
        assert_saved(&pods, &expected);
    }
}
