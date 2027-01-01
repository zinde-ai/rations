//! What can go wrong beside the loss of a master: the answer to a takeover is lost, a renewal is stored
//! after its master gave it up, and callers have less time than a pod needs to notice a silent master.

#[path = "support/fast_pods.rs"]
mod fast_pods;
#[path = "support/kube_api.rs"]
mod kube_api;
#[path = "support/writes.rs"]
mod writes;

use std::time::{Duration, Instant};

use fast_pods::{wait_until, Cluster, Way};
use kube_api::{Api, Fault};
use rations_server::pb::Acks;
use tonic::Code;
use writes::{channel, key, write, By, Writes};

const LEASE: Duration = Duration::from_secs(2);

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// The lease says that a replica has it, and the replica does not know. It finds out at its next look,
/// and leads in the term that it was given.
#[tokio::test]
async fn a_takeover_whose_answer_is_lost_still_gives_a_master() {
    let cluster = Cluster::start(3).await;
    for replica in &cluster.pods[1..] {
        // Replicas do not write before they take the lease.
        replica.api.disturb(Fault::LostAnswer);
    }
    cluster.confirmed(Duration::ZERO).await;
    cluster.pods[0].die();
    let died = Instant::now();
    let leads = || cluster.pods[1..].iter().position(|p| p.node.is_master());
    wait_until("a replica to lead", || leads().is_some()).await;
    assert!(died.elapsed() < LEASE + ms(2000), "{:?}", died.elapsed());

    let to = cluster.pods[1 + leads().unwrap()].calls.addr;
    // The first write of a new master comes as its generation 2.
    let taken = write(channel(to), &key(2), Acks::Leader, By::ItSelf).await;
    assert_eq!(taken.unwrap(), 2);
    let (holder, term) = cluster.api.holder().unwrap();
    assert_eq!(holder, format!("p0-{}", 1 + leads().unwrap()));
    assert_eq!(term, 2, "the lease changed hands once");
    let masters = cluster.pods[1..].iter().filter(|p| p.node.is_master());
    assert_eq!(masters.count(), 1);
}

/// The API stores a renewal and its answer is lost, then it is away. The master has given that renewal
/// up, so its time to write still runs from the one before.
#[tokio::test]
async fn a_renewal_that_was_given_up_does_not_extend_the_time_to_write() {
    let cluster = Cluster::start(3).await;
    let master = &cluster.pods[0];
    let writes = Writes::start(
        master.calls.addr,
        By::ItSelf,
        &[Acks::Leader],
        cluster.partitions,
        ms(10),
    );
    writes.are_back("before", Instant::now(), LEASE).await;

    cluster.confirmed(Duration::ZERO).await;
    let counted = cluster.api.last_renewal_began();
    let known = cluster.api.last_write().unwrap().at;
    master.api.disturb(Fault::LostAnswer);
    let stored = || cluster.api.last_write().is_some_and(|w| w.at > known);
    wait_until("the renewal to be stored", stored).await;
    for pod in &cluster.pods {
        pod.api.set(Api::Hangs);
    }
    let given_up = cluster.api.last_renewal_began();
    assert!(given_up > counted + ms(300), "the renewals are too close");

    tokio::time::sleep(LEASE + ms(1000)).await;
    let late = writes.since(counted + LEASE);
    let answered: Vec<_> = late.iter().filter_map(|w| w.answer.as_ref()).collect();
    assert!(answered.len() > 20, "only {} late writes", answered.len());
    for (_, answer) in answered {
        let code = answer.as_ref().map_err(tonic::Status::code);
        assert_eq!(code, Err(Code::Unavailable));
    }
    // It did write for as long as it may, or the test would show nothing.
    let last = writes.all().into_iter().rfind(|w| w.taken()).unwrap();
    assert!(last.started > counted + LEASE - ms(300));
}

/// No caller waits for the 0.5 s after which a pod looks at the master by itself.
#[tokio::test]
async fn callers_with_little_time_leave_a_silent_master_too() {
    let cluster = Cluster::start(3).await;
    let to = channel(cluster.other);
    let ask = || async {
        let name = key(cluster.partitions);
        let call = write(to.clone(), &name, Acks::Leader, By::Anyone);
        tokio::time::timeout(ms(250), call).await
    };
    assert_eq!(ask().await.unwrap().unwrap(), 1);
    cluster.confirmed(Duration::ZERO).await;
    cluster.pods[0].go_silent(Way::Silent);
    let silent = Instant::now();
    let generation = loop {
        if let Ok(Ok(generation)) = ask().await {
            break generation;
        }
        let gone = silent.elapsed();
        assert!(gone < Duration::from_secs(3), "no write for {gone:?}");
        tokio::time::sleep(ms(10)).await;
    };
    assert_eq!(generation, 2);
}
