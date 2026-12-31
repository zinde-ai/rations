//! Reads during one index change after another, and reads that another pod passes on.

#[path = "support/altering.rs"]
mod altering;
mod support;

use altering::{ask, blocking_task_runs, get, runtime, seed, Altering, LIMIT};
use rations_server::partition_of;
use rations_server::pb::{self, forward_reply::Kind};
use support::typed_seed::{create_index, hash_set, tag, IndexSpec};
use support::{cluster, raw::channel, typed, Pod};

/// Index changes that queue up at any moment of a read neither lock up with it on two blocking
/// threads, nor show it an index without some of its hashes.
#[test]
fn reads_between_many_changes_all_end_and_see_the_whole_index() {
    runtime(2).block_on(async {
        let pod = cluster(1).await.remove(0);
        let to = channel(pod.grpc).await;
        seed(&pod, &to).await;
        let changes = {
            let to = to.clone();
            tokio::spawn(async move {
                for n in 0..60 {
                    let change = format!("FT.ALTER goods SCHEMA ADD f{n} TAG");
                    let done = ask(&to, &change).await.unwrap();
                    assert_eq!(done, Some(Kind::Simple("OK".to_owned())), "{change}");
                }
            })
        };
        let readers: Vec<_> = (0..16)
            .map(|n| {
                let to = to.clone();
                tokio::spawn(async move {
                    for _ in 0..60 {
                        let (command, answer) = match n % 4 {
                            0 => ("FT._COUNT goods", Some(Kind::Integer(3))),
                            1 => ("HGET g:2 size", Some(Kind::Bulk(b"2".to_vec()))),
                            2 => ("EXISTS g:1 g:2 g:3", Some(Kind::Integer(3))),
                            _ => ("FT._PARTS goods *", None),
                        };
                        let got = ask(&to, command).await.unwrap();
                        assert!(!matches!(got, Some(Kind::Error(_))), "{command}: {got:?}");
                        assert!(answer.is_none() || got == answer, "{command}: {got:?}");
                    }
                })
            })
            .collect();
        let all = async {
            for reader in readers {
                reader.await.unwrap();
            }
            changes.await.unwrap();
        };
        tokio::time::timeout(LIMIT, all).await.expect("a lock-up");
    });
}

/// A client asks the pod whose index is not being changed: its search and its hash reads wait for
/// the other pod, and both pods keep a blocking thread (they share the runtime).
#[test]
fn calls_that_another_pod_passes_on_wait_without_a_blocking_thread() {
    runtime(2).block_on(async {
        let pods = cluster(2).await;
        let changed = channel(pods[0].grpc).await;
        let asked = channel(pods[1].grpc).await;
        let key = seed_both(&pods).await;
        let altering = Altering::start_reading(&pods[0], &changed, &key).await;
        let mut searches = Vec::new();
        let mut reads = Vec::new();
        for _ in 0..4 {
            let mut client = typed(&pods[1]).await;
            searches.push(tokio::spawn(async move {
                let request = pb::SearchRequest {
                    index: "goods".to_owned(),
                    query: "@brand:{acme}".to_owned(),
                    ..Default::default()
                };
                client.search(request).await.map(|r| r.into_inner().total)
            }));
            let (to, key) = (asked.clone(), key.clone());
            reads.push(tokio::spawn(async move { get(&to, &key, "size").await }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let free = blocking_task_runs().await;
        let early =
            searches.iter().any(|s| s.is_finished()) || reads.iter().any(|r| r.is_finished());
        assert!(altering.runs());
        altering.finish().await;
        for search in searches {
            let total = tokio::time::timeout(LIMIT, search).await.unwrap().unwrap();
            assert_eq!(total.unwrap(), 11);
        }
        for read in reads {
            let value = tokio::time::timeout(LIMIT, read).await.unwrap().unwrap();
            assert_eq!(value.unwrap(), Some(b"7".to_vec()));
        }
        assert!(!early, "answered during the change");
        assert!(free, "no blocking thread was left");
    });
}

/// Eleven hashes of `goods` over both pods; returns the key of one on the first pod with size 7.
async fn seed_both(pods: &[Pod]) -> String {
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    create_index(&pods[0], &goods).await;
    let mut keys = (0..).map(|n| format!("g:{n}"));
    let key = keys.find(|key| partition_of(key, 2) == 0).unwrap();
    for n in 0..10 {
        hash_set(&pods[0], &format!("g:x{n}"), &[("brand", "acme")]).await;
    }
    hash_set(&pods[0], &key, &[("brand", "acme"), ("size", "7")]).await;
    key
}
