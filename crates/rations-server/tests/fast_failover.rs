//! With the times that the server has without any settings, writes are back within 3 s after a
//! partition loses its master, and a slow or absent Kubernetes API costs no more than it has to.

#[path = "support/fast_pods.rs"]
mod fast_pods;
#[path = "support/kube_api.rs"]
mod kube_api;
#[path = "support/lease.rs"]
mod lease;
#[path = "support/quiet_master.rs"]
mod quiet_master;
#[path = "support/writes.rs"]
mod writes;

use std::sync::Arc;
use std::time::{Duration, Instant};

use fast_pods::{default_times, Cluster, Way};
use futures::future::join_all;
use kube_api::{Api, Fault};
use quiet_master::goes_quiet;
use rations_server::pb::Acks;
use rations_server::{LeaderElector, MemoryElector};
use tonic::Code;
use writes::{By, Writes};

/// Writes have to be back before this has passed since the master was lost.
const BACK: Duration = Duration::from_secs(3);
/// How often a test writes.
const EVERY: Duration = Duration::from_millis(25);

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn writes_to(addr: std::net::SocketAddr, by: By, partitions: u32) -> Writes {
    Writes::start(addr, by, &[Acks::Leader], partitions, EVERY)
}

/// The first pod of a cluster of three stops at least `after` its last renewal.
async fn a_master_dies(after: Duration) {
    let cluster = Cluster::start(3).await;
    let writes = [1, 2].map(|at| {
        let addr = cluster.pods[at].calls.addr;
        writes_to(addr, By::Anyone, cluster.partitions)
    });
    let before = Instant::now();
    for writes in &writes {
        writes.are_back("a master that lives", before, BACK).await;
    }

    cluster.confirmed(after).await;
    cluster.pods[0].die();
    let died = Instant::now();
    let what = format!("stopped {after:?} after a renewal");
    for writes in &writes {
        let took = writes.are_back(&what, died, BACK).await;
        // And they stay back.
        let back = died + took;
        tokio::time::sleep(ms(500)).await;
        writes.all_taken(&what, back, back + ms(500)).await;
    }
    let (holder, term) = cluster.api.holder().unwrap();
    assert_ne!(holder, "p0-0");
    assert_eq!(term, 2, "the lease changed hands once");
}

#[tokio::test]
async fn writes_are_back_within_three_seconds() {
    join_all([0, 150, 300, 420].map(|after| a_master_dies(ms(after)))).await;
}

/// The replica looks every 1.9 s, and sees the last renewal at one of its looks: the lease of 2 s is
/// still valid at the next one, and has long run out at the one after that.
async fn takes_over_on_time(what: &str, electors: [Arc<dyn LeaderElector>; 2]) {
    const LEASE: Duration = Duration::from_secs(2);
    const RENEW: Duration = Duration::from_millis(100);
    const LOOKS: Duration = Duration::from_millis(1900);
    let lag_max = Duration::from_secs(10);
    let [first, second] = electors;
    let mut a = lease::Pod::start("a", lease::database(), first, LEASE, lag_max, RENEW).await;
    lease::wait_until("a to lead", || a.node.is_master()).await;
    let b = lease::Pod::start("b", lease::database(), second, LEASE, lag_max, LOOKS).await;
    b.in_sync_with(&a).await;

    let seen = goes_quiet(&mut a, &b, RENEW).await;
    // For the lease in memory the time runs from the renewal, which the replica saw a little later.
    let (_, renewed) = a.link.seen().unwrap();
    lease::wait_until("b to lead", || b.node.is_master()).await;
    let led = Instant::now();
    let after = led - seen;
    assert!(
        after < LEASE + ms(300),
        "{what}: b led only {after:?} after it saw the last renewal"
    );
    // Both times were taken a moment after the renewal itself.
    let after = led - renewed.min(seen);
    assert!(
        after > LEASE - ms(20),
        "{what}: b led {after:?} after the last renewal, before the lease ran out"
    );
    assert_eq!(b.node.term(), 2);
}

#[tokio::test]
async fn a_replica_looks_when_the_lease_runs_out() {
    let duration = Duration::from_secs(2);
    let memory = MemoryElector::new(duration);
    let api = lease::Api::default();
    tokio::join!(
        takes_over_on_time("in memory", [memory.clone() as _, memory]),
        takes_over_on_time(
            "in Kubernetes",
            [api.elector(duration), api.elector(duration)]
        ),
    );
}

/// The master of partition 0 falls silent, while writes for it reach each of the other pods.
async fn a_master_falls_silent(way: Way) {
    let cluster = Cluster::start(3).await;
    let through = [
        ("a pod of another partition", cluster.other),
        ("a replica", cluster.pods[1].calls.addr),
        ("another replica", cluster.pods[2].calls.addr),
    ]
    .map(|(name, addr)| (name, writes_to(addr, By::Anyone, cluster.partitions)));
    let before = Instant::now();
    for (name, writes) in &through {
        writes.are_back(name, before, BACK).await;
    }

    cluster.confirmed(Duration::ZERO).await;
    cluster.pods[0].go_silent(way);
    let silent = Instant::now();
    let mut back = Vec::new();
    for (name, writes) in &through {
        let what = format!("{way:?}, through {name}");
        back.push(silent + writes.are_back(&what, silent, BACK).await);
    }
    // The old master stays silent, and later writes have nothing to do with it any more.
    tokio::time::sleep(ms(1500)).await;
    for ((name, writes), back) in through.iter().zip(back) {
        let what = format!("{way:?}, through {name}, later");
        writes.all_taken(&what, back, back + ms(1500)).await;
    }
}

#[tokio::test]
async fn writes_through_another_pod_leave_a_silent_master() {
    join_all([Way::Silent, Way::Dark].map(a_master_falls_silent)).await;
}

async fn one_call_hangs(fault: Fault) {
    let cluster = Cluster::start(3).await;
    let master = &cluster.pods[0];
    let writes = writes_to(master.calls.addr, By::ItSelf, cluster.partitions);
    let start = Instant::now();
    writes.are_back("before the fault", start, BACK).await;

    let begin = Instant::now();
    master.api.disturb(fault);
    fast_pods::wait_until("a call to hang", || !master.api.is_disturbed()).await;
    // Long enough for a lease that the hanging call was to renew to run out.
    tokio::time::sleep(default_times().lease_duration * 2).await;
    let what = format!("{fault:?}");
    writes.all_taken(&what, begin, Instant::now()).await;
    assert_eq!(cluster.api.holder(), Some(("p0-0".to_owned(), 1)), "{what}");
}

#[tokio::test]
async fn one_hanging_call_does_not_cost_the_lease() {
    let faults = [Fault::HangingRead, Fault::HangingWrite, Fault::LostAnswer];
    join_all(faults.map(one_call_hangs)).await;
}

/// No pod reaches the API for a while. Afterwards the master is the first to reach it again: a replica
/// that came first could take the lease, which has run out.
async fn the_api_is_away(how: Api) {
    let cluster = Cluster::start(3).await;
    let [master, replicas @ ..] = &cluster.pods[..] else {
        panic!("no pods");
    };
    let own = writes_to(master.calls.addr, By::ItSelf, cluster.partitions);
    let passed_on = writes_to(replicas[0].calls.addr, By::Anyone, cluster.partitions);
    let start = Instant::now();
    for writes in [&own, &passed_on] {
        writes.are_back("before", start, BACK).await;
    }

    let begin = Instant::now();
    for pod in &cluster.pods {
        pod.api.set(how);
    }
    let gone = Instant::now();
    while gone.elapsed() < default_times().lease_duration * 3 {
        for replica in replicas {
            assert!(!replica.node.is_master(), "{how:?}: a replica leads");
        }
        tokio::time::sleep(ms(5)).await;
    }
    let refused_from = cluster.api.last_renewal_began() + Duration::from_secs(2);
    let until = Instant::now();
    // A short absence costs nothing.
    own.all_taken(&format!("{how:?}, at first"), begin, gone + ms(1200))
        .await;
    for (name, writes) in [("the master", &own), ("a replica", &passed_on)] {
        let writes = writes.since(refused_from);
        // The last ones may still be on their way.
        let late: Vec<_> = writes
            .iter()
            .filter(|w| w.started < until - ms(1000))
            .collect();
        assert!(late.len() > 10, "{how:?}: only {} late writes", late.len());
        for write in late {
            let after = write.started - refused_from;
            let (_, answer) = write.answer.as_ref().expect("an answer");
            let code = answer.as_ref().map_err(tonic::Status::code);
            assert_eq!(
                code,
                Err(Code::Unavailable),
                "{how:?}, through {name}: {after:?} after the lease ran out"
            );
        }
    }

    master.api.set(Api::Answers);
    let answers = Instant::now();
    for writes in [&own, &passed_on] {
        writes.are_back("the API is back", answers, BACK).await;
    }
    for replica in replicas {
        replica.api.set(Api::Answers);
    }
    tokio::time::sleep(ms(1500)).await;
    assert_eq!(cluster.api.holder(), Some(("p0-0".to_owned(), 1)));
    assert!(master.node.is_master());
}

#[tokio::test]
async fn writes_pause_while_the_api_is_away() {
    join_all([Api::Hangs, Api::Fails].map(the_api_is_away)).await;
}
