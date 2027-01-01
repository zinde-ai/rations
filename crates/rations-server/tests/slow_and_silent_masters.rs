//! A pod that passes writes on sends each to one pod only, leaves a master that is slow alone, and
//! finds one that was silent again. Here with whole pods; `src/router.rs` tests the same rules for the
//! router alone.

#[path = "support/fast_pods.rs"]
mod fast_pods;
#[path = "support/kube_api.rs"]
mod kube_api;
#[path = "support/writes.rs"]
mod writes;

use std::time::{Duration, Instant};

use fast_pods::{wait_until, Cluster, Way};
use rations_server::pb::Acks;
use tonic::Code;
use writes::{channel, key, write, By, Writes, COLLECTION};

/// Well above the time after which a pod checks on a master that has not answered.
const LONG: Duration = Duration::from_secs(2);

fn has(pod: &fast_pods::Pod, key: &str) -> bool {
    let collection = pod.node.database().collection(COLLECTION);
    collection.is_ok_and(|c| c.exists(key))
}

/// The master waits for its replica, which gets nothing from it for a while.
#[tokio::test]
async fn a_master_that_waits_for_a_replica_keeps_the_write() {
    let cluster = Cluster::start(2).await;
    let to = channel(cluster.other);
    let warm = write(to.clone(), &key(2), Acks::All, By::Anyone).await;
    assert_eq!(warm.unwrap(), 1);

    cluster.pods[0].stream.set(Way::Silent);
    let (slow, through) = (key(2), to.clone());
    let name = slow.clone();
    let waiting = tokio::spawn(async move { write(through, &name, Acks::All, By::Anyone).await });
    let start = Instant::now();
    while start.elapsed() < LONG {
        let later = key(2);
        let sent = Instant::now();
        let taken = write(to.clone(), &later, Acks::Leader, By::Anyone).await;
        assert_eq!(taken.unwrap(), 1, "a later write goes to the same master");
        assert!(sent.elapsed() < Duration::from_millis(500));
        assert!(has(&cluster.pods[0], &later));
        assert!(!waiting.is_finished(), "the write was given up");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    cluster.pods[0].stream.set(Way::Open);
    let answer = tokio::time::timeout(Duration::from_secs(20), waiting).await;
    assert_eq!(answer.expect("no answer").unwrap().unwrap(), 1);
    assert!(has(&cluster.pods[0], &slow) && has(&cluster.pods[1], &slow));
}

/// Those that were on their way fail and are nowhere else, though another pod leads soon.
#[tokio::test]
async fn a_write_on_its_way_to_a_silent_master_goes_to_no_other_pod() {
    let cluster = Cluster::start(3).await;
    let writes = Writes::start(
        cluster.other,
        By::Anyone,
        &[Acks::Leader],
        cluster.partitions,
        Duration::from_millis(20),
    );
    let start = Instant::now();
    writes.are_back("before", start, LONG).await;
    cluster.confirmed(Duration::ZERO).await;
    cluster.pods[0].go_silent(Way::Silent);
    let silent = Instant::now();
    let first = async {
        loop {
            // The pod that passes them on cannot know of the silence yet.
            if let Some(found) = writes.since(silent).first().cloned() {
                return found.key;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let lost = first.await;
    let leads = || cluster.pods[1..].iter().find(|pod| pod.node.is_master());
    wait_until("another pod to lead", || leads().is_some()).await;
    let answer = || {
        let all = writes.all();
        all.into_iter().find(|w| w.key == lost).unwrap().answer
    };
    wait_until("the lost write to be answered", || answer().is_some()).await;
    let (at, result) = answer().unwrap();
    assert_eq!(result.unwrap_err().code(), Code::Unknown);
    let took = at - silent;
    assert!(
        took > Duration::from_secs(4) && took < Duration::from_secs(8),
        "it failed after {took:?}"
    );
    writes.stop();
    for pod in &cluster.pods[1..] {
        assert!(!has(pod, &lost), "it was sent to another pod");
    }
}

/// The master stays the master: only its connections are silent, and there is no other pod to ask.
#[tokio::test]
async fn a_master_that_was_silent_gets_writes_again() {
    let cluster = Cluster::start(1).await;
    let to = channel(cluster.other);
    for way in [Way::Silent, Way::Dark] {
        let taken = write(to.clone(), &key(2), Acks::Leader, By::Anyone).await;
        assert_eq!(taken.unwrap(), 1);

        cluster.pods[0].calls.set(way);
        let (on_its_way, name) = (to.clone(), key(2));
        let first =
            tokio::spawn(async move { write(on_its_way, &name, Acks::Leader, By::Anyone).await });
        tokio::time::sleep(LONG).await;
        assert!(!first.is_finished(), "{way:?}: it was given up early");
        // By now the pod is known to be silent: a write does not hang on it.
        let sent = Instant::now();
        let refused = write(to.clone(), &key(2), Acks::Leader, By::Anyone).await;
        let took = sent.elapsed();
        assert!(
            took < Duration::from_millis(2500),
            "{way:?}: answered only after {took:?}: {refused:?}"
        );
        assert_eq!(refused.unwrap_err().code(), Code::Unavailable, "{way:?}");
        assert!(first.await.unwrap().is_err());

        cluster.pods[0].calls.set(Way::Open);
        let back = Instant::now();
        while let Err(status) = write(to.clone(), &key(2), Acks::Leader, By::Anyone).await {
            let gone = back.elapsed();
            assert!(gone < Duration::from_secs(4), "{way:?}: {gone:?}: {status}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
