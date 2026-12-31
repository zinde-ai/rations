//! A replica that was cut off from its master just before the master's last renewal: the master
//! acknowledged an `ALL` write without it and died.

#[path = "support/lease.rs"]
mod lease;

use std::time::Duration;

use lease::{Scene, B_LOOKS, LEASE};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_cut_off_just_before_the_last_renewal_does_not_lose_an_acknowledged_write() {
    let mut scene = Scene::play(true).await;
    // The first look that finds the lease run out is over by then.
    let looked = scene.renewed + B_LOOKS * 2 + Duration::from_millis(500);
    assert!(looked > scene.renewed + LEASE);
    scene.c_leads_and_b_never_does(looked).await;
}
