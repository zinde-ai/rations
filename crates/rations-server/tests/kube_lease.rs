//! The Kubernetes `Lease` elector against a fake Kubernetes API: a tiny
//! in-memory server for the one `Lease` object, behind `kube`'s mock service. It keeps
//! the object's `resourceVersion` and refuses a write on top of a stale one with
//! `409 Conflict`, like the real API server, so the races are real.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{Method, Request, Response, StatusCode};
use k8s_openapi::serde_json::{json, Value};
use kube::client::Body;
use kube::Client;
use parking_lot::Mutex;
use rations::db::{Config, Database};
use rations_server::{
    follow_master, run_election, serve, AckConfig, ElectionConfig, ElectionError, Holder, Intent,
    KubeElector, LeaderElector, LeaseState, Node,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower_test::mock;

const NAMESPACE: &str = "prod";
const NAME: &str = "rations-p0-leader";

type Edit = Box<dyn FnOnce(&mut Value) + Send>;

/// What the fake API server holds and has seen.
#[derive(Default)]
struct Fake {
    lease: Option<Value>,
    resource_version: u64,
    /// Applied to the stored lease just before the next `PUT`, as if another candidate
    /// had written in between.
    before_next_put: Option<Edit>,
    creates: u32,
    replaces: u32,
    conflicts: u32,
}

fn status(code: u16, reason: &str) -> (StatusCode, Value) {
    (
        StatusCode::from_u16(code).unwrap(),
        json!({
            "kind": "Status", "apiVersion": "v1", "status": "Failure",
            "code": code, "reason": reason, "message": reason,
        }),
    )
}

impl Fake {
    fn bump(&mut self, lease: &mut Value) {
        self.resource_version += 1;
        lease["metadata"]["resourceVersion"] = json!(self.resource_version.to_string());
        lease["metadata"]["namespace"] = json!(NAMESPACE);
    }

    fn handle(&mut self, method: &Method, path: &str, body: &[u8]) -> (StatusCode, Value) {
        let collection = format!("/apis/coordination.k8s.io/v1/namespaces/{NAMESPACE}/leases");
        let item = format!("{collection}/{NAME}");
        match (method.as_str(), path) {
            ("GET", p) if p == item => match &self.lease {
                Some(lease) => (StatusCode::OK, lease.clone()),
                None => status(404, "NotFound"),
            },
            ("POST", p) if p == collection => {
                if self.lease.is_some() {
                    return status(409, "AlreadyExists");
                }
                let mut lease: Value = k8s_openapi::serde_json::from_slice(body).unwrap();
                self.bump(&mut lease);
                self.creates += 1;
                self.lease = Some(lease.clone());
                (StatusCode::CREATED, lease)
            }
            ("PUT", p) if p == item => {
                if let Some(edit) = self.before_next_put.take() {
                    let mut stored = self.lease.take().unwrap();
                    edit(&mut stored);
                    self.bump(&mut stored);
                    self.lease = Some(stored);
                }
                let mut lease: Value = k8s_openapi::serde_json::from_slice(body).unwrap();
                let stored_version = self
                    .lease
                    .as_ref()
                    .map(|l| l["metadata"]["resourceVersion"].clone());
                if stored_version != Some(lease["metadata"]["resourceVersion"].clone()) {
                    self.conflicts += 1;
                    return status(409, "Conflict");
                }
                self.bump(&mut lease);
                self.replaces += 1;
                self.lease = Some(lease.clone());
                (StatusCode::OK, lease)
            }
            _ => status(400, &format!("unexpected {method} {path}")),
        }
    }
}

/// A `kube` client whose API server is `fake`.
fn client(fake: &Arc<Mutex<Fake>>) -> Client {
    let (service, mut handle) = mock::pair::<Request<Body>, Response<Body>>();
    let fake = Arc::clone(fake);
    tokio::spawn(async move {
        while let Some((request, send)) = handle.next_request().await {
            let method = request.method().clone();
            let path = request.uri().path().to_owned();
            let body = request.into_body().collect_bytes().await.unwrap();
            let (code, reply) = fake.lock().handle(&method, &path, &body);
            send.send_response(
                Response::builder()
                    .status(code)
                    .header("content-type", "application/json")
                    .body(Body::from(reply.to_string().into_bytes()))
                    .unwrap(),
            );
        }
    });
    Client::new(service, NAMESPACE)
}

fn elector(fake: &Arc<Mutex<Fake>>, lease_duration: Duration) -> KubeElector {
    KubeElector::new(client(fake), NAMESPACE, NAME, lease_duration)
}

fn holder(name: &str) -> Holder {
    Holder::new(name, format!("{name}.rations:50051"))
}

/// The shortest lease that the object can store.
const SHORT: Duration = Duration::from_secs(1);

/// Lets a [`SHORT`] lease run out for every one of `electors`: each sees the last renewal, and
/// no other follows.
async fn run_out(electors: impl IntoIterator<Item = &KubeElector>) {
    for elector in electors {
        elector
            .try_lead(&holder("looks"), Intent::Observe)
            .await
            .unwrap();
    }
    tokio::time::sleep(SHORT + Duration::from_millis(20)).await;
}

/// Edits the stored lease, as somebody else would.
fn edit(fake: &Arc<Mutex<Fake>>, edit: impl FnOnce(&mut Value)) {
    let mut fake = fake.lock();
    let mut lease = fake.lease.take().unwrap();
    edit(&mut lease);
    fake.bump(&mut lease);
    fake.lease = Some(lease);
}

/// Campaigns as `me` until the lease is taken, with `between` before each attempt. Returns how
/// long that took.
async fn campaign(elector: &KubeElector, me: &Holder, mut between: impl FnMut(u32)) -> Duration {
    let started = Instant::now();
    for attempt in 0.. {
        between(attempt);
        let state = elector.try_lead(me, Intent::Campaign).await.unwrap();
        if state.holder.as_ref() == Some(me) {
            break;
        }
        assert!(!state.expired, "expired, but not taken");
        assert!(started.elapsed() < SHORT * 20, "the lease is never taken");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    started.elapsed()
}

/// A lease of `a`, whose clock is hours off: `renewTime` is always at `hour`.
async fn follow_a_clock_at(hour: &str) {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, SHORT);
    let (a, b) = (holder("a"), holder("b"));
    elector.try_lead(&a, Intent::Campaign).await.unwrap();
    let started = Instant::now();
    let mut renewals = 0;
    while started.elapsed() < SHORT * 2 {
        renewals += 1;
        edit(&fake, |lease| {
            lease["spec"]["renewTime"] = json!(format!("{hour}:00:00.{renewals:06}Z"));
        });
        let state = elector.try_lead(&b, Intent::Campaign).await.unwrap();
        assert_eq!(state.holder.as_ref(), Some(&a), "{hour}: taken");
        assert!(!state.expired);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // One more renewal, seen by the first attempt, and no other.
    let took = campaign(&elector, &b, |attempt| {
        if attempt == 0 {
            edit(&fake, |lease| {
                lease["spec"]["renewTime"] = json!(format!("{hour}:30:00.000000Z"));
            });
        }
    })
    .await;
    assert!(took > SHORT, "{hour}: taken after {took:?}");
}

#[tokio::test]
async fn a_renew_time_of_another_clock_changes_nothing() {
    let at = |hours: i64| {
        let now = k8s_openapi::jiff::Timestamp::now();
        let there = now + k8s_openapi::jiff::SignedDuration::from_hours(hours);
        there.to_string()[..13].to_owned()
    };
    let (behind, ahead) = (at(-5), at(5));
    tokio::join!(follow_a_clock_at(&behind), follow_a_clock_at(&ahead));
}

#[tokio::test]
async fn the_first_look_at_a_dead_lease_waits_a_whole_lease() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let before = elector(&fake, SHORT);
    before
        .try_lead(&holder("a"), Intent::Campaign)
        .await
        .unwrap();
    edit(&fake, |lease| {
        lease["spec"]["renewTime"] = json!("2020-01-01T00:00:00.000000Z");
    });
    run_out([&before]).await;
    // Another pod knows that the lease has run out; one that starts now does not.
    let seen = before.try_lead(&holder("c"), Intent::Observe).await;
    assert!(seen.unwrap().expired);
    let took = campaign(&elector(&fake, SHORT), &holder("b"), |_| {}).await;
    assert!(took > SHORT, "taken after {took:?}");
}

#[tokio::test]
async fn an_edit_that_is_no_renewal_does_not_extend_the_lease() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, SHORT);
    elector
        .try_lead(&holder("a"), Intent::Campaign)
        .await
        .unwrap();
    let took = campaign(&elector, &holder("b"), |attempt| {
        edit(&fake, |lease| {
            lease["metadata"]["annotations"]["touched"] = json!(attempt.to_string());
        });
    })
    .await;
    assert!(took > SHORT, "taken after {took:?}");
}

#[tokio::test]
async fn the_first_candidate_creates_the_lease_as_term_one() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let a = holder("a");
    let state = elector(&fake, Duration::from_secs(10))
        .try_lead(&a, Intent::Initial)
        .await
        .unwrap();
    assert_eq!(state.holder.as_ref(), Some(&a));
    assert_eq!((state.term, state.generation), (1, 1));
    assert!(!state.expired);
    assert_eq!(state.change_reason, "");

    let fake = fake.lock();
    assert_eq!(fake.creates, 1);
    let lease = fake.lease.as_ref().unwrap();
    assert_eq!(lease["spec"]["holderIdentity"], "a");
    assert_eq!(lease["spec"]["leaseDurationSeconds"], 10);
    assert_eq!(lease["spec"]["leaseTransitions"], 0);
    assert_eq!(
        lease["metadata"]["annotations"]["rations.io/holder-address"],
        "a.rations:50051"
    );
}

#[tokio::test]
async fn a_renewal_keeps_the_term_and_the_acquire_time() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, Duration::from_secs(10));
    let a = holder("a");
    elector.try_lead(&a, Intent::Campaign).await.unwrap();
    let before = fake.lock().lease.clone().unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let state = elector.try_lead(&a, Intent::Campaign).await.unwrap();
    assert_eq!((state.term, state.generation), (1, 1));

    let fake = fake.lock();
    assert_eq!(fake.replaces, 1);
    let after = fake.lease.as_ref().unwrap();
    assert_eq!(after["spec"]["acquireTime"], before["spec"]["acquireTime"]);
    assert_ne!(after["spec"]["renewTime"], before["spec"]["renewTime"]);
    assert_eq!(after["spec"]["leaseTransitions"], 0);
}

#[tokio::test]
async fn a_live_lease_is_not_taken_and_nothing_is_written() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, Duration::from_secs(10));
    let (a, b) = (holder("a"), holder("b"));
    elector.try_lead(&a, Intent::Campaign).await.unwrap();
    let state = elector.try_lead(&b, Intent::Campaign).await.unwrap();
    assert_eq!(state.holder.as_ref(), Some(&a));
    assert!(!state.expired);
    assert_eq!(fake.lock().replaces, 0);
}

#[tokio::test]
async fn an_expired_lease_is_taken_only_by_a_campaigner_and_starts_a_failover() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, SHORT);
    let (a, b, c) = (holder("a"), holder("b"), holder("c"));
    elector.try_lead(&a, Intent::Campaign).await.unwrap();
    run_out([&elector]).await;

    // A pod that may not campaign (not in sync) cannot take an existing lease.
    let seen = elector.try_lead(&c, Intent::Initial).await.unwrap();
    assert_eq!(seen.holder.as_ref(), Some(&a));
    assert!(seen.expired);
    let observed = elector.try_lead(&c, Intent::Observe).await.unwrap();
    assert_eq!(observed.term, 1);
    assert_eq!(fake.lock().replaces, 0);

    let before = now_ms();
    let state = elector.try_lead(&b, Intent::Campaign).await.unwrap();
    assert_eq!(state.holder.as_ref(), Some(&b));
    assert_eq!((state.term, state.generation), (2, 2));
    assert_eq!(state.change_reason, "failover");
    assert!(state.change_unix_ms >= before);
    assert_eq!(
        fake.lock().lease.as_ref().unwrap()["spec"]["leaseTransitions"],
        1
    );

    // Everyone now reads the same term, generation, reason and time.
    let seen = elector.try_lead(&a, Intent::Campaign).await.unwrap();
    assert_eq!(seen.holder.as_ref(), Some(&b));
    assert_eq!(seen.generation, 2);
    assert_eq!(seen.change_reason, "failover");
    assert_eq!(seen.change_unix_ms, state.change_unix_ms);
}

fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

#[tokio::test]
async fn a_restarted_pod_with_the_same_name_does_not_inherit_the_lease() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, Duration::from_secs(10));
    let before = holder("a");
    elector.try_lead(&before, Intent::Campaign).await.unwrap();
    let after = holder("a");
    let state = elector.try_lead(&after, Intent::Campaign).await.unwrap();
    assert_eq!(state.holder.as_ref(), Some(&before));
    assert_eq!(fake.lock().replaces, 0);
}

#[tokio::test]
async fn a_candidate_that_loses_the_write_race_sees_the_winner() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, SHORT);
    let (a, b, rival) = (holder("a"), holder("b"), holder("rival"));
    elector.try_lead(&a, Intent::Campaign).await.unwrap();
    run_out([&elector]).await;
    // Between b's read and b's write, another pod takes the lease.
    let winner = rival.clone();
    fake.lock().before_next_put = Some(Box::new(move |lease: &mut Value| {
        lease["spec"]["holderIdentity"] = json!(winner.name);
        lease["spec"]["leaseTransitions"] = json!(1);
        lease["spec"]["renewTime"] = json!(k8s_openapi::jiff::Timestamp::now().to_string());
        lease["metadata"]["annotations"]["rations.io/holder-instance"] =
            json!(format!("{:x}", winner.instance));
        lease["metadata"]["annotations"]["rations.io/generation"] = json!("2");
    }));
    let state = elector.try_lead(&b, Intent::Campaign).await.unwrap();
    assert_eq!(fake.lock().conflicts, 1, "b's write was refused");
    assert_eq!(
        state.holder.as_ref().map(|h| h.name.as_str()),
        Some("rival")
    );
    assert_eq!((state.term, state.generation), (2, 2));
    assert!(!state.expired);
}

/// Several pods that see the same lease at once: whatever each one sees for a term, it is
/// always the same holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_pods_never_share_a_term() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let pods: Vec<(Holder, KubeElector)> = (0..4)
        .map(|i| (holder(&format!("p{i}")), elector(&fake, SHORT)))
        .collect();
    let mut holder_of_term = std::collections::BTreeMap::new();
    let mut dead: Option<String> = None;
    for round in 0..6 {
        if round > 0 {
            // The holder stops renewing: its lease runs out and the others race for it.
            run_out(pods.iter().map(|(_, elector)| elector)).await;
        }
        let attempts: Vec<_> = pods
            .iter()
            .filter(|(me, _)| dead.as_deref() != Some(me.name.as_str()))
            .cloned()
            .map(|(me, elector)| {
                tokio::spawn(async move { elector.try_lead(&me, Intent::Campaign).await.unwrap() })
            })
            .collect();
        for attempt in attempts {
            let state = attempt.await.unwrap();
            let name = state.holder.unwrap().name;
            if let Some(earlier) = holder_of_term.insert(state.term, name.clone()) {
                assert_eq!(earlier, name, "two holders in term {}", state.term);
            }
            dead = Some(name);
        }
    }
    assert!(
        holder_of_term.len() == 6,
        "the lease changed hands: {holder_of_term:?}"
    );
    // Terms went up one at a time.
    let terms: Vec<u64> = holder_of_term.keys().copied().collect();
    assert_eq!(terms, (1..=terms.len() as u64).collect::<Vec<_>>());
}

/// A `Lease` that exists but was never held (for example created empty by the Helm chart)
/// is a cold start: the first pod takes it as term 1, generation 1, no failover.
#[tokio::test]
async fn an_empty_lease_object_counts_as_never_held() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    {
        let mut fake = fake.lock();
        fake.resource_version = 5;
        fake.lease = Some(json!({
            "apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
            "metadata": {"name": NAME, "namespace": NAMESPACE, "resourceVersion": "5"},
            "spec": {},
        }));
    }
    let a = holder("a");
    let elector = elector(&fake, Duration::from_secs(10));
    let seen = elector.try_lead(&a, Intent::Observe).await.unwrap();
    assert_eq!(seen.term, 0);
    let state = elector.try_lead(&a, Intent::Initial).await.unwrap();
    assert_eq!(state.holder.as_ref(), Some(&a));
    assert_eq!((state.term, state.generation), (1, 1));
    assert_eq!(state.change_reason, "");
}

/// A renewal that loses the write race is an error, not a success: the master must not
/// extend its write window on a renewal that was never written.
#[tokio::test]
async fn a_renewal_that_conflicts_is_an_error() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, Duration::from_secs(10));
    let a = holder("a");
    elector.try_lead(&a, Intent::Campaign).await.unwrap();
    // Someone edits the object (an annotation, say) between the read and the write.
    fake.lock().before_next_put = Some(Box::new(|lease: &mut Value| {
        lease["metadata"]["annotations"]["touched"] = json!("yes");
    }));
    let result = elector.try_lead(&a, Intent::Campaign).await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(fake.lock().conflicts, 1);
    // The next attempt renews normally.
    assert!(elector.try_lead(&a, Intent::Campaign).await.is_ok());
}

/// T044: a released lease has an empty holder, keeps its term and generation, and the next
/// campaigner takes it at once (not after the lease ran out) as the next term.
#[tokio::test]
async fn a_released_lease_has_no_holder_and_the_next_campaigner_gets_the_next_term() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let elector = elector(&fake, Duration::from_secs(10));
    let (a, b) = (holder("a"), holder("b"));
    elector.try_lead(&a, Intent::Campaign).await.unwrap();

    // Only the holder of the term can release it.
    assert!(elector.release(&b, 1).await.is_err());
    assert!(elector.release(&a, 2).await.is_err());
    assert_eq!(fake.lock().replaces, 0);

    let state = elector.release(&a, 1).await.unwrap();
    assert!(state.holder.is_none() && state.expired);
    assert_eq!((state.term, state.generation), (1, 1));
    {
        let fake = fake.lock();
        let lease = fake.lease.as_ref().unwrap();
        assert_eq!(lease["spec"]["holderIdentity"], "");
        assert_eq!(lease["spec"]["leaseTransitions"], 0);
        assert_eq!(
            lease["metadata"]["annotations"]["rations.io/generation"],
            "1"
        );
    }
    // A second release finds nothing to release.
    assert!(elector.release(&a, 1).await.is_err());

    // The lease is nowhere near expiring, and the next campaigner still takes it.
    let state = elector.try_lead(&b, Intent::Campaign).await.unwrap();
    assert_eq!(state.holder.as_ref(), Some(&b));
    assert_eq!((state.term, state.generation), (2, 2));
    assert_eq!(state.change_reason, "failover");
    assert_eq!(
        fake.lock().lease.as_ref().unwrap()["spec"]["leaseTransitions"],
        1
    );
}

/// The elector of a pod whose way to the Kubernetes API can be cut.
#[derive(Debug)]
struct Link {
    elector: KubeElector,
    cut: AtomicBool,
}

#[tonic::async_trait]
impl LeaderElector for Link {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        if self.cut.load(Ordering::Acquire) {
            return Err(ElectionError("cut off".to_owned()));
        }
        self.elector.try_lead(me, intent).await
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        self.elector.mark_restored(me, term, lsn).await
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        self.elector.release(me, term).await
    }
}

/// How long the lease lasts and a replica may be silent, and how often pods look at the lease.
const LEASE: Duration = Duration::from_secs(2);
const RENEW: Duration = Duration::from_millis(400);

/// A pod with a server, its election over the fake API, and its follower.
struct Pod {
    node: Arc<Node>,
    link: Arc<Link>,
    election: JoinHandle<()>,
    follower: JoinHandle<()>,
}

async fn pod(name: &str, fake: &Arc<Mutex<Fake>>) -> Pod {
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let node = Arc::new(Node::elected(db, name).with_ack_config(AckConfig {
        replica_lag_max: LEASE,
        ..AckConfig::default()
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    let link = Arc::new(Link {
        elector: elector(fake, LEASE),
        cut: AtomicBool::new(false),
    });
    let election = tokio::spawn(run_election(
        Arc::clone(&node),
        Arc::clone(&link) as _,
        Holder::new(name, addr),
        ElectionConfig {
            lease_duration: LEASE,
            renew_interval: RENEW,
            orphan_restore_after: Duration::from_secs(3600),
        },
    ));
    let follower = tokio::spawn(follow_master(Arc::clone(&node)));
    Pod {
        node,
        link,
        election,
        follower,
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The master `a` and its replica `b`, which is in sync and has all of `a`'s log.
async fn master_and_replica(fake: &Arc<Mutex<Fake>>) -> (Pod, Pod) {
    let a = pod("a", fake).await;
    wait_until("a to lead", || a.node.is_master()).await;
    let schema = rations::schema::Schema::new();
    a.node.database().create_collection("c", schema).unwrap();
    let b = pod("b", fake).await;
    wait_until("b to be in sync", || {
        b.node.is_synced() && b.node.is_eligible() && b.node.applied_lsn() > 0
    })
    .await;
    (a, b)
}

/// The master dies right after a renewal, and its replica sees that renewal only two renew
/// intervals later: when the lease runs out for it, its last verdict is older than
/// `replica_lag_max`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_in_sync_takes_over_although_it_saw_the_last_renewal_late() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let (a, b) = master_and_replica(&fake).await;
    b.link.cut.store(true, Ordering::Release);
    // Let a look that is under way end.
    tokio::time::sleep(RENEW / 4).await;
    let before = fake.lock().replaces;
    wait_until("a renewal", || fake.lock().replaces > before).await;
    let renewed = Instant::now();
    // Time for the master to note the renewal and for one more report.
    tokio::time::sleep(RENEW / 2).await;
    a.election.abort();
    b.follower.abort();
    assert_eq!(fake.lock().replaces, before + 1, "a renewed again");
    tokio::time::sleep_until((renewed + RENEW * 2).into()).await;
    b.link.cut.store(false, Ordering::Release);
    wait_until("b to lead", || {
        assert!(b.node.is_eligible(), "lost after {:?}", renewed.elapsed());
        b.node.is_master()
    })
    .await;
    assert!(renewed.elapsed() > RENEW * 2 + LEASE);
    assert_eq!(b.node.term(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_cut_off_from_a_master_that_renews_may_not_take_over() {
    let fake = Arc::new(Mutex::new(Fake::default()));
    let (a, b) = master_and_replica(&fake).await;
    let cut = Instant::now();
    b.follower.abort();
    wait_until("b to lose its eligibility", || !b.node.is_eligible()).await;
    let took = cut.elapsed();
    // The last verdict is up to one report interval (100 ms) older than the cut.
    assert!(took > LEASE - RENEW, "after {took:?}");
    assert!(took < LEASE + RENEW * 3, "after {took:?}");
    // The master dies now: nobody may lead.
    a.election.abort();
    tokio::time::sleep(LEASE + RENEW * 3).await;
    assert!(!b.node.is_master());
}
