//! A master that shuts down cleanly gives its lease back: who may take it, and how soon.

#[path = "support/lease.rs"]
mod lease;

use std::time::{Duration, Instant};

use k8s_openapi::serde_json::json;
use lease::{database, wait_until, Api, Pod, Scene, B_LOOKS, C_LOOKS, LEASE};
use rations_server::{shutdown_master, DRAIN_MAX};

/// Shuts `pod` down as the server does; it must give its lease back.
async fn shut_down(pod: &mut Pod) {
    pod.stop_election();
    let link = pod.link.clone();
    assert!(shutdown_master(&pod.node, link.as_ref(), &pod.holder, DRAIN_MAX).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_lease_is_not_taken_without_an_acknowledged_write() {
    let mut scene = Scene::play(true).await;
    shut_down(&mut scene.a).await;
    let looked = scene.renewed + B_LOOKS * 2 + Duration::from_millis(500);
    let took = scene.c_leads_and_b_never_does(looked).await;
    assert!(took < LEASE / 2, "c waited {took:?} for a free lease");
}

/// The verdict names the last renewal that the replica saw, but not the last one that there was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_did_not_see_the_last_renewal_does_not_take_the_released_lease() {
    let mut scene = Scene::play(false).await;
    shut_down(&mut scene.a).await;
    scene.b.elect(C_LOOKS);
    let looked = Instant::now() + C_LOOKS * 3;
    scene.c_leads_and_b_never_does(looked).await;
}

async fn pod(name: &str, api: &Api) -> Pod {
    let elector = api.elector(LEASE);
    Pod::start(name, database(), elector, LEASE, LEASE, C_LOOKS).await
}

/// Waits until `next` leads, and checks that it did not wait for the lease to run out.
async fn takes_over_at_once(next: &Pod, term: u64) {
    let released = Instant::now();
    wait_until("the replica in sync to lead", || next.node.is_master()).await;
    let took = released.elapsed();
    assert!(took < LEASE / 2, "it took {took:?}");
    assert_eq!(next.node.term(), term);
}

/// The last renewal is so young that no replica has reported since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shutdown_right_after_a_renewal_leaves_a_replica_that_takes_over() {
    let api = Api::default();
    let mut a = pod("a", &api).await;
    wait_until("a to lead", || a.node.is_master()).await;
    let b = pod("b", &api).await;
    b.in_sync_with(&a).await;
    api.next_renewal().await;
    // Time for the master to note its renewal.
    tokio::time::sleep(Duration::from_millis(10)).await;
    shut_down(&mut a).await;
    takes_over_at_once(&b, 2).await;
}

/// The annotations that a version knows that does not name the last renewal in a released lease.
const OLD_ANNOTATIONS: [&str; 6] = [
    "rations.io/holder-address",
    "rations.io/holder-instance",
    "rations.io/generation",
    "rations.io/change-reason",
    "rations.io/change-unix-ms",
    "rations.io/change-lsn",
];

/// In a rolling upgrade a master of an older version gives the lease back. It keeps annotations that
/// it does not know, so what an earlier release left in the lease is about an earlier term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_in_sync_takes_a_lease_that_an_older_version_released() {
    let api = Api::default();
    let mut a = pod("a", &api).await;
    wait_until("a to lead", || a.node.is_master()).await;
    let mut b = pod("b", &api).await;
    b.in_sync_with(&a).await;
    shut_down(&mut a).await;
    let left = api.lease()["metadata"]["annotations"].clone();
    takes_over_at_once(&b, 2).await;
    let c = pod("c", &api).await;
    c.in_sync_with(&b).await;

    // The last renewal of `b`, which `c` sees and reports under.
    api.next_renewal().await;
    tokio::time::sleep(C_LOOKS / 3).await;
    b.stop_election();
    tokio::time::sleep(C_LOOKS * 2).await;
    api.edit(|lease| {
        let now = k8s_openapi::jiff::Timestamp::now();
        lease["spec"]["holderIdentity"] = json!("");
        lease["spec"]["renewTime"] = json!(format!("{now:.6}"));
        let annotations = lease["metadata"]["annotations"].as_object_mut().unwrap();
        annotations.retain(|key, _| OLD_ANNOTATIONS.contains(&key.as_str()));
        for (key, value) in left.as_object().unwrap() {
            if !OLD_ANNOTATIONS.contains(&key.as_str()) {
                annotations.insert(key.clone(), value.clone());
            }
        }
    });
    takes_over_at_once(&c, 3).await;
}
