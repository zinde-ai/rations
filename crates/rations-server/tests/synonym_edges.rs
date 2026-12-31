//! Synonym groups at the edges: partitions whose groups differ, odd names and words, the limits,
//! and changes of one index that run at the same time.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rations::registry;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, aggregate_step::Kind as Step, IndexFieldType};
use tonic::transport::Channel;
use tonic::{Code, Status};

mod support;

use support::typed_seed::{index_field, text, IndexSpec};
use support::{cluster, cluster_recorded, typed, Pod};

type Client = RationsClient<Channel>;

async fn create(client: &mut Client, name: &str, prefix: &str) {
    let spec = IndexSpec {
        name,
        prefixes: &[prefix],
        fields: vec![text("title")],
    };
    client.create_index(spec.request()).await.unwrap();
}

async fn put(client: &mut Client, key: &str, title: &str) {
    let fields = vec![pb::Field {
        name: "title".into(),
        value: title.as_bytes().to_vec(),
    }];
    let request = pb::HashSetRequest {
        key: key.into(),
        fields,
    };
    client.hash_set(request).await.unwrap();
}

/// `count` hashes under `p:`, enough to be on every partition.
async fn seed(client: &mut Client, count: usize) {
    for i in 0..count {
        let title = [
            "used car here",
            "old auto here",
            "red bike",
            "car car wagon",
        ][i % 4];
        put(client, &format!("p:{i}"), title).await;
    }
}

async fn set(client: &mut Client, index: &str, group: &str, words: &[&str]) -> Result<(), Status> {
    let request = pb::SetSynonymGroupRequest {
        index: index.into(),
        group: group.into(),
        words: words.iter().map(|w| (*w).to_owned()).collect(),
    };
    client.set_synonym_group(request).await.map(drop)
}

async fn delete(client: &mut Client, index: &str, group: &str) -> Result<(), Status> {
    let request = pb::DeleteSynonymGroupRequest {
        index: index.into(),
        group: group.into(),
    };
    client.delete_synonym_group(request).await.map(drop)
}

async fn list(client: &mut Client, index: &str) -> Result<Vec<pb::SynonymGroup>, Status> {
    let request = pb::SynonymGroupsRequest {
        index: index.into(),
    };
    Ok(client.synonym_groups(request).await?.into_inner().groups)
}

/// The synonym groups of an index, each its name and words.
type Groups = Vec<(String, Vec<String>)>;

/// What each pod's own database holds for `index`; `None` where it lacks the index.
fn held(pods: &[Pod], index: &str) -> Vec<Option<Groups>> {
    pods.iter()
        .map(|pod| {
            let defs = registry::definitions(pod.node.database()).unwrap();
            let def = defs.into_iter().find(|d| d.name == index)?;
            Some(def.synonyms.groups().to_vec())
        })
        .collect()
}

fn request(index: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.into(),
        query: query.into(),
        no_content: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 1000,
        }),
        ..Default::default()
    }
}

fn by_prefix(prefix: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        key_prefix: Some(prefix.into()),
        ..request("", query)
    }
}

/// SPEC 8.2: "While a change is under way a search may find by the old groups on one partition
/// and by the new ones on another; it does not fail for that, except with page tokens." A change
/// that failed half way leaves that state for as long as nobody sends it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_by_prefix_does_not_fail_after_a_half_done_change() {
    let (pods, between) = cluster_recorded(3).await;
    let mut client = typed(&pods[0]).await;
    create(&mut client, "ads", "p:").await;
    seed(&mut client, 40).await;
    between.cut(Some("FT.SYNSET"));
    let error = set(&mut client, "ads", "cars", &["car", "auto"])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    between.cut(None);
    let held = held(&pods, "ads");
    assert_ne!(held[0], held[2], "the partitions differ");

    client.search(request("ads", "car")).await.unwrap();
    let found = client.search(by_prefix("p:", "car")).await;
    assert!(found.is_ok(), "search by prefix: {:?}", found.err());
}

/// As above, for searches by prefix that run while a group changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_by_prefix_run_while_synonyms_change() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    create(&mut client, "ads", "p:").await;
    seed(&mut client, 40).await;
    let done = Arc::new(AtomicBool::new(false));
    let mut searcher = typed(&pods[1]).await;
    let stop = Arc::clone(&done);
    let searches = tokio::spawn(async move {
        let (mut ran, mut failed) = (0, Vec::new());
        while !stop.load(Ordering::Relaxed) {
            if let Err(e) = searcher.search(by_prefix("p:", "car")).await {
                failed.push(e.message().to_owned());
            }
            ran += 1;
        }
        (ran, failed)
    });
    for _ in 0..100 {
        set(&mut client, "ads", "cars", &["car", "auto"])
            .await
            .unwrap();
        delete(&mut client, "ads", "cars").await.unwrap();
    }
    done.store(true, Ordering::Relaxed);
    let (ran, failed) = searches.await.unwrap();
    assert!(
        failed.is_empty(),
        "{} of {ran} searches failed: {:?}",
        failed.len(),
        failed.first()
    );
}

/// Every shape of a search by index name answers while each partition has other groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_shape_of_search_answers_while_partitions_differ() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    create(&mut client, "ads", "p:").await;
    seed(&mut client, 60).await;
    // Partition 0, which reads the query for the others, has one group, the others other ones.
    let groups: [&[&str]; 3] = [&["car", "auto"], &["car", "bike", "red"], &["car", "wagon"]];
    for differ in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        for (pod, of) in pods.iter().zip(differ) {
            let words = groups[of].iter().map(|w| (*w).to_owned()).collect();
            registry::set_synonym_group(pod.node.database(), "ads", "cars", words).unwrap();
        }
        for pod in &pods {
            let mut client = typed(pod).await;
            let plain = request("ads", "car here");
            let shapes = [
                plain.clone(),
                pb::SearchRequest {
                    with_scores: true,
                    ..request("ads", "car")
                },
                pb::SearchRequest {
                    with_scores: true,
                    explain_score: true,
                    ..request("ads", "car -bike")
                },
                pb::SearchRequest {
                    no_content: false,
                    highlight: Some(Default::default()),
                    summarize: Some(Default::default()),
                    ..request("ads", "car")
                },
                pb::SearchRequest {
                    with_scores: true,
                    sort_by: Some(pb::SortField {
                        field: "title".into(),
                        ..Default::default()
                    }),
                    ..request("ads", "car")
                },
            ];
            for shape in shapes {
                let found = client.search(shape.clone()).await;
                assert!(found.is_ok(), "{shape:?}: {:?}", found.err());
            }
            for add_scores in [false, true] {
                let group = pb::AggregateGroupBy {
                    fields: vec![],
                    reducers: vec![pb::AggregateReducer {
                        function: "COUNT".into(),
                        alias: "n".into(),
                        ..Default::default()
                    }],
                };
                let aggregate = pb::AggregateRequest {
                    index: "ads".into(),
                    query: "car".into(),
                    add_scores,
                    steps: vec![pb::AggregateStep {
                        kind: Some(Step::GroupBy(group)),
                    }],
                    ..Default::default()
                };
                let rows = client.aggregate(aggregate).await;
                assert!(rows.is_ok(), "{:?}", rows.err());
            }
        }
    }
    // Sent again, the change makes them one.
    set(&mut client, "ads", "cars", &["car", "auto"])
        .await
        .unwrap();
    let held = held(&pods, "ads");
    assert!(held.windows(2).all(|w| w[0] == w[1]), "{held:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn odd_names_and_words_are_kept_as_they_were_given() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[1]).await;
    let index = "объявления 🚗";
    create(&mut client, index, "p:").await;
    let titles = [
        "used car",
        "東京タワー",
        "ein Straßenbahnwagen",
        "🚗 for sale",
        "ÉCOLE",
        "nothing",
    ];
    for (i, title) in titles.iter().enumerate() {
        put(&mut client, &format!("p:{i}"), title).await;
    }
    let groups: [(&str, &[&str]); 8] = [
        ("", &["a1", "a2"]),
        (" two words ", &["b1"]),
        ("FT.SYNSET", &["index", "SCHEMA", "__STATS", "__DEFINITION"]),
        ("née", &["école", "lycée"]),
        ("née\0", &["a\0b"]),
        (
            "ops",
            &[
                "car", "a)|(b", "@title:x", "-x", "*", "%%y%%", "$p", "!!!", "\"", "\\",
            ],
        ),
        ("東京", &["東京タワー", "🚗", "car"]),
        ("zero\u{200b}width", &["z\u{200b}w"]),
    ];
    for (name, words) in groups {
        let done = set(&mut client, index, name, words).await;
        assert!(done.is_ok(), "{name:?}: {done:?}");
    }
    let mut expected: Vec<pb::SynonymGroup> = groups
        .iter()
        .map(|(name, words)| pb::SynonymGroup {
            name: (*name).to_owned(),
            words: words.iter().map(|w| (*w).to_owned()).collect(),
        })
        .collect();
    expected.sort_by(|a, b| a.name.cmp(&b.name));
    for pod in &pods {
        let mut client = typed(pod).await;
        assert_eq!(list(&mut client, index).await.unwrap(), expected);
        // Members with characters of the query syntax are words, not syntax.
        for query in [
            "car",
            "🚗",
            "東京タワー",
            "-car",
            "@title:car",
            "École",
            "a1",
        ] {
            let found = client.search(request(index, query)).await;
            assert!(found.is_ok(), "{query}: {:?}", found.err());
        }
        let found = client.search(request(index, "car")).await.unwrap();
        let mut keys: Vec<String> = found
            .into_inner()
            .documents
            .into_iter()
            .map(|d| d.key)
            .collect();
        keys.sort();
        assert_eq!(keys, ["p:0", "p:1", "p:3"]);
    }
    for space in ["\u{a0}", "\u{3000}", "\u{2028}", "\t", "\n", "\u{85}"] {
        let word = format!("a{space}b");
        let error = set(&mut client, index, "bad", &["ok", &word])
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{space:?}: {error}");
    }
    assert_eq!(list(&mut client, index).await.unwrap(), expected);
    for (name, _) in groups {
        let done = delete(&mut client, index, name).await;
        assert!(done.is_ok(), "{name:?}: {done:?}");
    }
    assert!(list(&mut client, index).await.unwrap().is_empty());
}

/// An empty index name is no index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_index_name_is_not_found() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[2]).await;
    for error in [
        set(&mut client, "", "g", &["a"]).await.unwrap_err(),
        delete(&mut client, "", "g").await.unwrap_err(),
        list(&mut client, "").await.unwrap_err(),
    ] {
        assert_eq!(error.code(), Code::NotFound, "{error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_thousand_group_limit_holds_on_every_partition() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    create(&mut client, "ads", "p:").await;
    for i in 0..1000 {
        set(&mut client, "ads", &format!("g{i:04}"), &["w"])
            .await
            .unwrap();
    }
    let mut other = typed(&pods[2]).await;
    let error = set(&mut other, "ads", "one more", &["w"])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    set(&mut other, "ads", "g0500", &["x", "y"]).await.unwrap();
    delete(&mut other, "ads", "g0000").await.unwrap();
    set(&mut other, "ads", "one more", &["w"]).await.unwrap();
    for groups in held(&pods, "ads") {
        assert_eq!(groups.unwrap().len(), 1000);
    }
    assert_eq!(list(&mut other, "ads").await.unwrap().len(), 1000);
}

/// Sets of other groups and alters of the index, from every pod at once: every partition ends up
/// with all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_from_every_pod_at_once_all_arrive() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    create(&mut client, "ads", "p:").await;
    seed(&mut client, 40).await;
    let mut tasks = Vec::new();
    for (p, pod) in pods.iter().enumerate() {
        let mut client = typed(pod).await;
        tasks.push(tokio::spawn(async move {
            for i in 0..15 {
                let name = format!("g{p}-{i}");
                set(&mut client, "ads", &name, &["car", "auto"])
                    .await
                    .unwrap();
                if i % 2 == 0 {
                    delete(&mut client, "ads", &name).await.unwrap();
                }
                let alter = pb::AlterIndexRequest {
                    name: "ads".into(),
                    add_fields: vec![index_field(
                        &format!("f{p}x{i}"),
                        IndexFieldType::Tag,
                        false,
                    )],
                };
                client.alter_index(alter).await.unwrap();
                client.search(request("ads", "car")).await.unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    for pod in &pods {
        let defs = registry::definitions(pod.node.database()).unwrap();
        assert_eq!(defs[0].attributes.len(), 1 + 45);
        assert_eq!(defs[0].synonyms.groups().len(), 3 * 7);
    }
}

/// Set, delete, list and search while the index is dropped and created again: nothing fails but
/// for what was not there, and afterwards a change makes every partition equal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_while_the_index_is_dropped_and_created() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    create(&mut client, "ads", "p:").await;
    seed(&mut client, 40).await;
    let done = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for pod in &pods {
        let mut client = typed(pod).await;
        let done = Arc::clone(&done);
        tasks.push(tokio::spawn(async move {
            let mut odd = Vec::new();
            while !done.load(Ordering::Relaxed) {
                let results = [
                    set(&mut client, "ads", "cars", &["car", "auto"]).await,
                    list(&mut client, "ads").await.map(drop),
                    client.search(request("ads", "car")).await.map(drop),
                    delete(&mut client, "ads", "cars").await,
                ];
                for error in results.into_iter().filter_map(Result::err) {
                    let code = error.code();
                    if code != Code::NotFound && code != Code::InvalidArgument {
                        odd.push(error.to_string());
                    }
                }
            }
            odd
        }));
    }
    for _ in 0..30 {
        let drop = pb::DropIndexRequest {
            name: "ads".into(),
            delete_documents: false,
        };
        client.drop_index(drop).await.unwrap();
        create(&mut client, "ads", "p:").await;
    }
    done.store(true, Ordering::Relaxed);
    let mut odd = Vec::new();
    for task in tasks {
        odd.extend(task.await.unwrap());
    }
    assert!(odd.is_empty(), "{} errors: {:?}", odd.len(), odd.first());
    set(&mut client, "ads", "cars", &["car", "auto"])
        .await
        .unwrap();
    let held = held(&pods, "ads");
    let cars =
        |groups: &Option<Vec<(String, Vec<String>)>>| groups.as_ref().is_some_and(|g| g.len() == 1);
    assert!(held.iter().all(cars), "{held:?}");
}
