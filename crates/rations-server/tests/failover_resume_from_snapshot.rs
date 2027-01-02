//! A pod crashes, and the snapshot it restarts from was written under writes: it reflects entries past
//! the LSN it reaches. By then another pod leads in the next term. The pod resumes from that master's
//! log if the master took over all that the snapshot reflects, and else makes a full sync.

#[allow(dead_code)] // the other tests of a failover use more of it
mod failover_pods;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use failover_pods::{
    block_until, cluster, records, scratch, start_pod, started_at, wait_in_sync, wait_until, Pod,
    LEASE,
};
use parking_lot::Mutex;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_message::Message;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::{pb, Holder, Intent, LeaderElector, MemoryElector};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

const HOUR: Duration = Duration::from_secs(3600);
/// How long the first expiry of some records lasts: until after the failover.
const TTL: Duration = Duration::from_secs(6);

/// `a` renews its lease no more, and nobody can take it before the test lets them reach it.
async fn stop_renewing(a: &Pod, lease: &MemoryElector) {
    a.stop_renewing().await;
    for replica in ["b", "c"] {
        lease.cut_off(replica);
    }
}

fn holds_all_of(replica: &Pod, master: &Pod) {
    block_until("a replica to hold the writes", || {
        replica.node.applied_lsn() == master.last_lsn()
    });
}

/// Leaves a snapshot of `pod`, a replica or the master, in `dir` and calls `write` once while it is
/// written. `write` must wait until `pod` holds what it wrote. Returns the LSN that the snapshot
/// reaches, and the newest one that it reflects.
fn snapshot_under_writes(pod: &Pod, dir: &Path, write: impl FnOnce()) -> (u64, u64) {
    let reaches = pod.last_lsn();
    let mut reflects = reaches;
    let mut write = Some(write);
    let mut bytes = Vec::new();
    pod.node
        .database()
        .snapshot_between_shards(&mut bytes, |_, lsn| {
            if let Some(write) = write.take() {
                write();
            }
            reflects = lsn;
            Ok(())
        })
        .unwrap();
    assert!(reflects > reaches, "nothing was written meanwhile");
    assert_eq!(reflects, pod.last_lsn());
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), bytes).unwrap();
    (reaches, reflects)
}

/// The last writes of the master `a` that the snapshot reflects.
fn write_between(a: &Pod) {
    for i in 0..4 {
        let key = format!("between{i}");
        a.z().insert(&key, &[("color", b"between")]).unwrap();
    }
    a.z().insert("changed", &[("color", b"between")]).unwrap();
    assert!(a.z().delete("removed"));
    assert!(a.z().expire("kept", HOUR));
}

/// `c`, which reaches the lease again, leads in term 2.
async fn c_takes_over(c: &Pod, lease: &MemoryElector) {
    lease.restore("c");
    wait_until("c to become the master", || c.node.is_master()).await;
    assert_eq!(c.node.term(), 2);
}

/// After `a` has died: `c` leads, and changes what the snapshot holds and what it reflects.
async fn c_leads_and_writes(c: &Pod, lease: &MemoryElector) {
    c_takes_over(c, lease).await;
    c.z().insert("own", &[("color", b"new")]).unwrap();
    c.z().set_fields("changed", &[("color", b"new")]).unwrap();
    c.z().insert("removed", &[("color", b"new")]).unwrap();
    assert!(c.z().delete("between0"));
    assert!(c.z().expire("between1", HOUR));
    assert!(c.z().persist("kept"));
    assert!(c.z().expire("renewed", HOUR), "it was due too early");
    wait_until("a record to be due", || !c.z().exists("brief")).await;
}

/// `pod`, back from its snapshot, holds what `c` holds after `full_syncs` full syncs, and goes on
/// following it.
async fn holds_what_c_holds(pod: &Pod, c: &Pod, full_syncs: u64) {
    wait_in_sync(pod, c).await;
    assert_eq!(pod.node.full_syncs(), full_syncs, "full syncs");
    assert_eq!(records(pod), records(c));
    c.z().insert("later", &[("color", b"new")]).unwrap();
    wait_in_sync(pod, c).await;
    assert_eq!(records(pod), records(c));
    assert_eq!(pod.node.full_syncs(), full_syncs, "another full sync");
}

/// What [`c_leads_and_writes`] did to expiries and records.
fn has_the_changes(pod: &Pod) {
    let z = pod.z();
    assert!(z.exists("own") && z.exists("removed") && z.exists("between2"));
    assert!(!z.exists("between0") && !z.exists("brief"));
    assert_eq!(z.ttl("kept"), Some(None));
    for key in ["between1", "renewed"] {
        let left = z.ttl(key).flatten();
        assert!(left.is_some_and(|left| left > HOUR / 2), "{key}: {left:?}");
    }
}

/// Two records that are due after the failover, which all three pods hold.
async fn insert_due(a: &Pod, b: &Pod, c: &Pod) {
    for key in ["brief", "renewed"] {
        a.z()
            .insert_with_ttl(key, &[("color", b"early")], TTL)
            .unwrap();
    }
    wait_in_sync(b, a).await;
    wait_in_sync(c, a).await;
}

// ------------------------------------------------------------------ it resumes

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_that_was_a_replica_resumes_from_the_new_master() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("resume-replica");
    let (a, b, c) = cluster(&lease, &dir).await;
    insert_due(&a, &b, &c).await;
    stop_renewing(&a, &lease).await;
    let (reaches, reflects) = snapshot_under_writes(&b, &dir, || {
        write_between(&a);
        holds_all_of(&b, &a);
    });
    b.crash();
    // It lacks these, which the new master takes over too.
    a.z().insert("away", &[("color", b"old")]).unwrap();
    a.z().insert("between3", &[("color", b"old")]).unwrap();
    holds_all_of(&c, &a);
    let taken_over = a.last_lsn();
    assert!(reflects < taken_over);
    a.crash();
    c_leads_and_writes(&c, &lease).await;

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    holds_what_c_holds(&b, &c, 0).await;
    has_the_changes(&b);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The snapshot reflects exactly what the new master took over, and not an entry less.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_that_was_the_master_resumes_from_the_new_master() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("resume-master");
    let (a, b, c) = cluster(&lease, &dir).await;
    insert_due(&a, &b, &c).await;
    stop_renewing(&a, &lease).await;
    let (reaches, reflects) = snapshot_under_writes(&a, &dir, || write_between(&a));
    holds_all_of(&c, &a);
    assert_eq!(c.node.applied_lsn(), reflects);
    a.crash();
    b.crash();
    c_leads_and_writes(&c, &lease).await;

    let a = start_pod("a", &lease, Some(&dir)).await;
    assert_eq!(started_at(&a), reaches);
    holds_what_c_holds(&a, &c, 0).await;
    has_the_changes(&a);
    assert!(a.node.is_replica());
    std::fs::remove_dir_all(dir).unwrap();
}

// ------------------------------------------------------------------ a full sync

/// Only the last entry that the snapshot reflects is missing in the new master, which has one of
/// its own at that LSN.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_reflected_entry_more_than_the_master_took_over_is_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("one-more");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    let (_, reflects) = snapshot_under_writes(&b, &dir, || {
        write_between(&a);
        holds_all_of(&c, &a);
        c.follower.abort();
        a.z().insert("dead", &[("color", b"dead")]).unwrap();
        holds_all_of(&b, &a);
    });
    b.crash();
    a.crash();
    c_takes_over(&c, &lease).await;
    assert_eq!(c.last_lsn(), reflects - 1, "c lacks one entry");
    c.z().insert("own", &[("color", b"new")]).unwrap();
    c.z().insert("changed", &[("color", b"new")]).unwrap();

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    holds_what_c_holds(&b, &c, 1).await;
    assert!(b.z().exists("own") && !b.z().exists("dead"));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Two failovers while the pod was away: the third master took over from the second one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_of_a_later_term_than_the_next_is_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("later-term");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    snapshot_under_writes(&b, &dir, || {
        write_between(&a);
        holds_all_of(&b, &a);
    });
    holds_all_of(&c, &a);
    b.crash();
    a.crash();
    c_takes_over(&c, &lease).await;
    c.z().insert("second", &[("color", b"new")]).unwrap();
    let d = start_pod("d", &lease, None).await;
    wait_in_sync(&d, &c).await;
    wait_until("d to be able to take over", || d.node.is_eligible()).await;
    c.stop_renewing().await;
    c.crash();
    wait_until("d to become the master", || d.node.is_master()).await;
    assert_eq!(d.node.term(), 3);
    d.z().insert("own", &[("color", b"new")]).unwrap();

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    holds_what_c_holds(&b, &d, 1).await;
    assert!(b.z().exists("second") && b.z().exists("own"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_that_no_longer_holds_the_entries_is_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("log-gone");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    let (reaches, _) = snapshot_under_writes(&b, &dir, || {
        write_between(&a);
        holds_all_of(&b, &a);
    });
    holds_all_of(&c, &a);
    b.crash();
    a.crash();
    c_takes_over(&c, &lease).await;
    // One record, changed until the log is over its limit.
    let z = c.z();
    let writes = tokio::task::spawn_blocking(move || {
        for i in 0..70u8 {
            z.insert("large", &[("color", &vec![i; 4 << 20])]).unwrap();
        }
    });
    writes.await.unwrap();
    assert!(c.node.database().log_from(reaches + 1).is_none());

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    holds_what_c_holds(&b, &c, 1).await;
    assert!(b.z().exists("large"));
    std::fs::remove_dir_all(dir).unwrap();
}

// ------------------------------------------------------------------ what the two tell each other

/// The address where the pod that holds the lease serves.
async fn leader_addr(lease: &MemoryElector) -> String {
    let watcher = Holder::new("watcher", "127.0.0.1:1");
    let state = lease.try_lead(&watcher, Intent::Observe).await.unwrap();
    state.holder.unwrap().addr
}

async fn connect(addr: &str) -> ReplicationClient<Channel> {
    ReplicationClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
}

#[derive(Debug, PartialEq)]
enum Answer {
    FullSync,
    /// The entries of the log from this LSN on.
    LogFrom(u64),
}

/// What the master at `addr` sends first that is data.
async fn answer(addr: &str, request: pb::ReplicationRequest) -> Answer {
    let first = async {
        let mut stream = connect(addr)
            .await
            .stream(request)
            .await
            .unwrap()
            .into_inner();
        loop {
            match stream.message().await.unwrap().unwrap().message {
                Some(Message::SnapshotChunk(_)) => return Answer::FullSync,
                Some(Message::Entries(batch)) => {
                    let first = rations::log::LogEntry::decode(&batch.entries[0]).unwrap();
                    return Answer::LogFrom(first.lsn);
                }
                Some(Message::SnapshotEnd(_)) => panic!("an end without a snapshot"),
                None => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), first)
        .await
        .expect("an answer")
}

/// The master resumes only if all holds: the field is set, the history is the same, the data is of
/// the term it took over from, and it took over all that the replica has applied and reflects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_master_resumes_only_what_it_has_all_of_in_common() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("requests");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    write_between(&a);
    holds_all_of(&c, &a);
    let taken_over = a.last_lsn();
    a.crash();
    b.crash();
    c_takes_over(&c, &lease).await;
    for i in 0..5 {
        c.z().insert(&format!("own{i}"), &[]).unwrap();
    }

    let addr = leader_addr(&lease).await;
    let from_lsn = taken_over - 3;
    let good = pb::ReplicationRequest {
        from_lsn,
        full_sync: true,
        term: 2,
        data_term: 1,
        epoch: c.node.epoch(),
        entries_between_shards: true,
        snapshot_reflects_lsn: taken_over - 1,
    };
    for reflects in [taken_over - 1, taken_over] {
        let request = pb::ReplicationRequest {
            snapshot_reflects_lsn: reflects,
            ..good
        };
        let what = format!("reflects {reflects}, taken over {taken_over}");
        assert_eq!(
            answer(&addr, request).await,
            Answer::LogFrom(from_lsn),
            "{what}"
        );
    }
    let refused = |what, change: fn(&mut pb::ReplicationRequest, u64)| {
        let mut request = good;
        change(&mut request, taken_over);
        (what, request)
    };
    for (what, request) in [
        refused("no reflected LSN", |r, _| r.snapshot_reflects_lsn = 0),
        refused("one entry more", |r, taken_over| {
            r.snapshot_reflects_lsn = taken_over + 1;
        }),
        refused("the largest LSN", |r, _| r.snapshot_reflects_lsn = u64::MAX),
        refused("applied more", |r, taken_over| r.from_lsn = taken_over + 2),
        refused("another history", |r, _| r.epoch ^= 1),
        refused("no history", |r, _| r.epoch = 0),
        refused("data of no term", |r, _| r.data_term = 0),
        refused("data of this term", |r, _| r.data_term = 2),
        refused("data of a later term", |r, _| r.data_term = 3),
    ] {
        assert_eq!(answer(&addr, request).await, Answer::FullSync, "{what}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Stands between a replica and its master, and notes what the replica asks for.
#[derive(Clone)]
struct Between {
    master: ReplicationClient<Channel>,
    asked: Arc<Mutex<Vec<pb::ReplicationRequest>>>,
    /// Passes requests on as a master of an older version reads them: without the new field.
    older: bool,
    /// Answers the first request with an entry that cannot be read.
    spoils: bool,
}

#[tonic::async_trait]
impl Replication for Between {
    type StreamStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn stream(
        &self,
        request: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        let mut request = request.into_inner();
        let first = {
            let mut asked = self.asked.lock();
            asked.push(request);
            asked.len() == 1
        };
        let (to, stream) = mpsc::channel(1);
        if self.spoils && first {
            let entries = pb::Entries {
                entries: vec![vec![0xff]],
                ..Default::default()
            };
            let message = pb::ReplicationMessage {
                message: Some(Message::Entries(entries)),
                term: request.term,
                epoch: request.epoch,
                clock_ms: 1,
                ..Default::default()
            };
            to.send(Ok(message)).await.unwrap();
            return Ok(Response::new(ReceiverStream::new(stream)));
        }
        if self.older {
            request.snapshot_reflects_lsn = 0;
        }
        let mut from = self.master.clone().stream(request).await?.into_inner();
        tokio::spawn(async move {
            while let Some(message) = from.message().await.transpose() {
                if to.send(message).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }

    async fn report_applied(
        &self,
        request: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        self.master.clone().report_applied(request).await
    }

    async fn split_check(
        &self,
        _: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    async fn copy_step(
        &self,
        _: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    type CopySlotsStream = Self::StreamStream;

    async fn copy_slots(
        &self,
        _: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        Err(Status::unimplemented("not relayed"))
    }
}

/// A lease for a pod that is to follow `addr` as the master `c` of term 2, which renews it for as long
/// as the test runs.
async fn lease_of_c_at(addr: &str) -> Arc<MemoryElector> {
    let lease = MemoryElector::new(Duration::from_secs(2));
    let before = Holder::new("before", "127.0.0.1:1");
    let state = lease.try_lead(&before, Intent::Campaign).await.unwrap();
    assert_eq!(state.term, 1);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let c = Holder::new("c", addr);
    let state = lease.try_lead(&c, Intent::Campaign).await.unwrap();
    assert_eq!(state.term, 2);
    let renewed = Arc::clone(&lease);
    tokio::spawn(async move {
        while renewed.try_lead(&c, Intent::Campaign).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    lease
}

/// A pod restarts under a new master that took over all that its snapshot reflects, with a
/// [`Between`] in the middle. Checks that it makes a full sync, and returns its requests and the
/// newest LSN that the snapshot reflects.
async fn full_sync_through(
    name: &str,
    older: bool,
    spoils: bool,
) -> (Vec<pb::ReplicationRequest>, u64) {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch(name);
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    let (reaches, reflects) = snapshot_under_writes(&b, &dir, || {
        write_between(&a);
        holds_all_of(&b, &a);
    });
    holds_all_of(&c, &a);
    b.crash();
    a.crash();
    c_takes_over(&c, &lease).await;
    c.z().insert("own", &[("color", b"new")]).unwrap();
    assert!(c.z().delete("between0"));

    let asked = Arc::default();
    let between = Between {
        master: connect(&leader_addr(&lease).await).await,
        asked: Arc::clone(&asked),
        older,
        spoils,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ReplicationServer::new(between))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let b = start_pod("b", &lease_of_c_at(&addr).await, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    holds_what_c_holds(&b, &c, 1).await;
    std::fs::remove_dir_all(dir).unwrap();
    let asked = asked.lock().clone();
    assert_eq!(asked[0].from_lsn, reaches + 1);
    assert_eq!(asked[0].data_term, 1);
    (asked, reflects)
}

/// Such a master goes by `full_sync`, so the replica has to set it beside the new field.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_of_an_older_version_sends_a_full_sync() {
    let (asked, reflects) = full_sync_through("older-master", true, false).await;
    assert!(asked[0].full_sync);
    assert_eq!(asked[0].snapshot_reflects_lsn, reflects);
}

/// The next request is for a full sync whatever the snapshot reflects, so it does not name that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_an_entry_that_failed_the_replica_does_not_offer_to_resume() {
    let (asked, reflects) = full_sync_through("failed-entry", false, true).await;
    assert!(asked[0].full_sync);
    assert_eq!(asked[0].snapshot_reflects_lsn, reflects);
    assert!(asked[1].full_sync);
    assert_eq!(asked[1].snapshot_reflects_lsn, 0);
}
