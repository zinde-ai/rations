//! Test support: pods of one partition that share a lease, and what a test needs to take them
//! apart: the lease in a fake Kubernetes API or in memory, a pod that no longer reaches it, a
//! stand-in that sees every report, and a replica that is nothing but its reports.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{Method, Request, Response, StatusCode};
use k8s_openapi::serde_json::{self, json, Value};
use kube::client::Body;
use parking_lot::Mutex;
use rations::db::{Config, Database};
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::{
    follow_master, pb, run_election, serve, AckConfig, ElectionConfig, ElectionError, Holder,
    Intent, KubeElector, LeaderElector, LeaseState, Node,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Channel;
use tonic::Status;
use tower_test::mock;

const NAMESPACE: &str = "prod";
const NAME: &str = "rations-p0-leader";

/// The collection that [`Pod::insert`] writes to.
pub const COLLECTION: &str = "c";

/// The one `Lease` object of a fake Kubernetes API. Like the real one it refuses a write on top of
/// a stale `resourceVersion`.
#[derive(Default)]
pub struct LeaseObject {
    lease: Option<Value>,
    version: u64,
    /// How many writes replaced the object. While one pod leads, these are its renewals.
    replaced: u32,
}

/// The fake API, shared by the electors of all pods.
#[derive(Clone, Default)]
pub struct Api(Arc<Mutex<LeaseObject>>);

impl LeaseObject {
    fn store(&mut self, mut lease: Value) -> Value {
        self.version += 1;
        lease["metadata"]["resourceVersion"] = json!(self.version.to_string());
        lease["metadata"]["namespace"] = json!(NAMESPACE);
        self.lease = Some(lease.clone());
        lease
    }

    fn handle(&mut self, method: &Method, path: &str, body: &[u8]) -> (StatusCode, Value) {
        let refuse = |code: StatusCode, reason: &str| {
            let status = json!({
                "kind": "Status", "apiVersion": "v1", "status": "Failure",
                "code": code.as_u16(), "reason": reason, "message": reason,
            });
            (code, status)
        };
        assert!(path.contains("/leases"), "unexpected {method} {path}");
        match method.as_str() {
            "GET" => match &self.lease {
                Some(lease) => (StatusCode::OK, lease.clone()),
                None => refuse(StatusCode::NOT_FOUND, "NotFound"),
            },
            "POST" if self.lease.is_some() => refuse(StatusCode::CONFLICT, "AlreadyExists"),
            "POST" => {
                let lease = serde_json::from_slice(body).unwrap();
                (StatusCode::CREATED, self.store(lease))
            }
            "PUT" => {
                let lease: Value = serde_json::from_slice(body).unwrap();
                let version = |l: &Value| l["metadata"]["resourceVersion"].clone();
                if self.lease.as_ref().map(version) != Some(version(&lease)) {
                    return refuse(StatusCode::CONFLICT, "Conflict");
                }
                self.replaced += 1;
                (StatusCode::OK, self.store(lease))
            }
            _ => panic!("unexpected {method} {path}"),
        }
    }
}

impl Api {
    /// A new elector, as each pod has its own.
    pub fn elector(&self, lease_duration: Duration) -> Arc<dyn LeaderElector> {
        let (service, mut calls) = mock::pair::<Request<Body>, Response<Body>>();
        let object = Arc::clone(&self.0);
        tokio::spawn(async move {
            while let Some((request, reply)) = calls.next_request().await {
                let (method, path) = (request.method().clone(), request.uri().path().to_owned());
                let body = request.into_body().collect_bytes().await.unwrap();
                let (code, answer) = object.lock().handle(&method, &path, &body);
                reply.send_response(
                    Response::builder()
                        .status(code)
                        .header("content-type", "application/json")
                        .body(Body::from(answer.to_string().into_bytes()))
                        .unwrap(),
                );
            }
        });
        let client = kube::Client::new(service, NAMESPACE);
        Arc::new(KubeElector::new(client, NAMESPACE, NAME, lease_duration))
    }

    /// How often the object was replaced.
    pub fn replaced(&self) -> u32 {
        self.0.lock().replaced
    }

    /// Waits for the next renewal, and returns when it was seen.
    pub async fn next_renewal(&self) -> Instant {
        let before = self.replaced();
        wait_until("a renewal", || self.replaced() > before).await;
        Instant::now()
    }

    /// The object as it is stored.
    pub fn lease(&self) -> Value {
        self.0.lock().lease.clone().unwrap()
    }

    /// Changes the object, as somebody else would.
    pub fn edit(&self, edit: impl FnOnce(&mut Value)) {
        let mut object = self.0.lock();
        let mut lease = object.lease.take().unwrap();
        edit(&mut lease);
        object.store(lease);
    }
}

/// The way of one pod to the lease, which can be cut.
#[derive(Debug)]
pub struct Link {
    pub elector: Arc<dyn LeaderElector>,
    cut: AtomicBool,
    /// The renewal that the pod saw last, and when it saw it first.
    seen: Mutex<Option<(String, Instant)>>,
}

impl Link {
    pub fn cut(&self) {
        self.cut.store(true, Ordering::Release);
    }

    pub fn mend(&self) {
        self.cut.store(false, Ordering::Release);
    }

    pub fn seen(&self) -> Option<(String, Instant)> {
        self.seen.lock().clone()
    }

    fn check(&self) -> Result<(), ElectionError> {
        if self.cut.load(Ordering::Acquire) {
            return Err(ElectionError("cut off".to_owned()));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl LeaderElector for Link {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        self.check()?;
        let state = self.elector.try_lead(me, intent).await?;
        if let Some(renewal) = &state.renewal {
            let mut seen = self.seen.lock();
            if seen.as_ref().is_none_or(|(last, _)| last != renewal) {
                *seen = Some((renewal.clone(), Instant::now()));
            }
        }
        Ok(state)
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        self.check()?;
        self.elector.mark_restored(me, term, lsn).await
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        self.check()?;
        self.elector.release(me, term).await
    }
}

/// A pod with a server, its election and its follower.
pub struct Pod {
    pub node: Arc<Node>,
    pub link: Arc<Link>,
    pub addr: SocketAddr,
    pub holder: Holder,
    lease: Duration,
    election: Option<JoinHandle<()>>,
    follower: Option<JoinHandle<()>>,
}

pub fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        ..Config::default()
    })
}

/// Serves `node` on a free port.
pub async fn serve_node(node: &Arc<Node>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(Arc::clone(node), listener, std::future::pending()));
    addr
}

impl Pod {
    /// Starts a pod with the data of `db` that looks at the lease every `renew`.
    pub async fn start(
        name: &str,
        db: Database,
        elector: Arc<dyn LeaderElector>,
        lease: Duration,
        lag_max: Duration,
        renew: Duration,
    ) -> Self {
        let mut pod = Self::idle(name, db, elector, lease, lag_max).await;
        pod.elect(renew);
        pod
    }

    /// As [`start`](Self::start), but its election waits for [`elect`](Self::elect).
    pub async fn idle(
        name: &str,
        db: Database,
        elector: Arc<dyn LeaderElector>,
        lease: Duration,
        lag_max: Duration,
    ) -> Self {
        let node = Arc::new(Node::elected(db, name).with_ack_config(AckConfig {
            replica_lag_max: lag_max,
            ..AckConfig::default()
        }));
        let addr = serve_node(&node).await;
        let mut pod = Self {
            link: Arc::new(Link {
                elector,
                cut: AtomicBool::new(false),
                seen: Mutex::new(None),
            }),
            addr,
            holder: Holder::new(name, addr.to_string()),
            lease,
            election: None,
            follower: None,
            node,
        };
        pod.follow();
        pod
    }

    /// Looks at the lease now and then every `renew`: a master renews it at once. An election before
    /// it ends first: its last look could otherwise set the master back to an older renewal.
    pub fn elect(&mut self, renew: Duration) {
        let before = self.election.take();
        let election = run_election(
            Arc::clone(&self.node),
            Arc::clone(&self.link) as _,
            self.holder.clone(),
            ElectionConfig {
                lease_duration: self.lease,
                renew_interval: renew,
                orphan_restore_after: Duration::from_secs(3600),
            },
        );
        if let Some(before) = &before {
            before.abort();
        }
        self.election = Some(tokio::spawn(async move {
            if let Some(before) = before {
                let _ = before.await;
            }
            election.await;
        }));
    }

    /// Stops the election. When this returns, no look at the lease is under way.
    pub async fn end_election(&mut self) {
        if let Some(election) = self.election.take() {
            election.abort();
            let _ = election.await;
        }
    }

    pub fn stop_election(&mut self) {
        if let Some(election) = self.election.take() {
            election.abort();
        }
    }

    pub fn follow(&mut self) {
        self.follower = Some(tokio::spawn(follow_master(Arc::clone(&self.node))));
    }

    /// Cuts the pod off from its master. When this returns, no entry and no verdict arrives.
    pub async fn stop_following(&mut self) {
        if let Some(follower) = self.follower.take() {
            follower.abort();
            let _ = follower.await;
        }
    }

    /// Waits until the pod follows the master `of`, has all it has, and is in sync.
    pub async fn in_sync_with(&self, of: &Pod) {
        wait_until("a replica to be in sync", || {
            self.node.term() == of.node.term()
                && self.node.is_synced()
                && self.node.is_eligible()
                && self.node.applied_lsn() == of.node.database().latest_lsn()
        })
        .await;
    }

    pub async fn insert(&self, key: &str, acks: pb::Acks) -> Result<(), Status> {
        insert(self.addr, key, acks).await
    }

    pub fn has(&self, key: &str) -> bool {
        let collection = self.node.database().collection(COLLECTION);
        collection.is_ok_and(|c| c.exists(key))
    }
}

/// Writes a record without fields to the [`COLLECTION`] of the master at `addr`.
pub async fn insert(addr: SocketAddr, key: &str, acks: pb::Acks) -> Result<(), Status> {
    let mut data = DataClient::connect(format!("http://{addr}")).await.unwrap();
    let request = pb::InsertRequest {
        collection: COLLECTION.to_owned(),
        key: key.to_owned(),
        acks: acks as i32,
        ..Default::default()
    };
    data.insert(request).await.map(drop)
}

/// What the master at `addr` says of the replica `name` in its status.
pub async fn status_of(addr: SocketAddr, name: &str) -> pb::ReplicaStatus {
    let mut admin = AdminClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let request = pb::ClusterStatusRequest::default();
    let status = admin.cluster_status(request).await.unwrap().into_inner();
    let replicas = &status.partitions[0].replicas;
    let found = replicas.iter().find(|r| r.node == name);
    found.unwrap_or_else(|| panic!("no {name}")).clone()
}

pub async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A replica that is nothing but its reports: the test says what they hold and when they come.
#[derive(Clone)]
pub struct Reporter {
    client: ReplicationClient<Channel>,
    /// What every report has in common.
    pub report: pb::AppliedReport,
}

impl Reporter {
    pub async fn connect(name: &str, master: SocketAddr, term: u64) -> Self {
        Self {
            client: ReplicationClient::connect(format!("http://{master}"))
                .await
                .unwrap(),
            report: pb::AppliedReport {
                node: name.to_owned(),
                instance: 1,
                term,
                ..Default::default()
            },
        }
    }

    /// Reports that everything up to `applied` is applied.
    pub async fn applied(&self, applied: u64) -> pb::AppliedAck {
        self.send(pb::AppliedReport {
            applied_lsn: applied,
            ..self.report.clone()
        })
        .await
    }

    pub async fn send(&self, report: pb::AppliedReport) -> pb::AppliedAck {
        let mut client = self.client.clone();
        client.report_applied(report).await.unwrap().into_inner()
    }

    /// Reports all that `master` has, again and again, for as long as the test runs.
    pub fn keep_up_with(self, master: &Arc<Node>) {
        let master = Arc::clone(master);
        tokio::spawn(async move {
            loop {
                self.applied(master.database().latest_lsn()).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }
}

/// A report that a [`Relay`] passed on, when it came, and the master's answer.
#[derive(Clone, Debug)]
pub struct Passed {
    pub at: Instant,
    pub report: pb::AppliedReport,
    pub ack: pb::AppliedAck,
}

/// Stands before a master, passes everything on and keeps the reports.
#[derive(Clone)]
pub struct Relay {
    master: ReplicationClient<Channel>,
    passed: Arc<Mutex<Vec<Passed>>>,
}

impl Relay {
    pub async fn start(master: SocketAddr) -> (Self, SocketAddr) {
        let relay = Self {
            master: ReplicationClient::connect(format!("http://{master}"))
                .await
                .unwrap(),
            passed: Arc::default(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ReplicationServer::new(relay.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        (relay, addr)
    }

    pub fn passed(&self) -> Vec<Passed> {
        self.passed.lock().clone()
    }

    pub fn count(&self) -> usize {
        self.passed.lock().len()
    }
}

#[tonic::async_trait]
impl Replication for Relay {
    type StreamStream = tonic::Streaming<pb::ReplicationMessage>;

    async fn stream(
        &self,
        request: tonic::Request<pb::ReplicationRequest>,
    ) -> Result<tonic::Response<Self::StreamStream>, Status> {
        self.master.clone().stream(request.into_inner()).await
    }

    async fn report_applied(
        &self,
        request: tonic::Request<pb::AppliedReport>,
    ) -> Result<tonic::Response<pb::AppliedAck>, Status> {
        let at = Instant::now();
        let report = request.into_inner();
        let ack = self.master.clone().report_applied(report.clone()).await?;
        let ack = ack.into_inner();
        self.passed.lock().push(Passed {
            at,
            report,
            ack: ack.clone(),
        });
        Ok(tonic::Response::new(ack))
    }

    type CopySlotsStream = tonic::Streaming<pb::ReplicationMessage>;

    async fn copy_slots(
        &self,
        request: tonic::Request<pb::CopySlotsRequest>,
    ) -> Result<tonic::Response<Self::CopySlotsStream>, Status> {
        self.master.clone().copy_slots(request.into_inner()).await
    }

    async fn copy_step(
        &self,
        request: tonic::Request<pb::CopyStepRequest>,
    ) -> Result<tonic::Response<pb::CopyStepReply>, Status> {
        self.master.clone().copy_step(request.into_inner()).await
    }

    async fn split_check(
        &self,
        request: tonic::Request<pb::SplitCheckRequest>,
    ) -> Result<tonic::Response<pb::SplitCheckReply>, Status> {
        self.master.clone().split_check(request.into_inner()).await
    }
}

/// How long the lease of a [`Scene`] lasts and a replica may be silent.
pub const LEASE: Duration = Duration::from_secs(3);
/// How often the master `a` renews, and how often `b` and `c` look. `b` looks once more at the live
/// lease after the last renewal, and then right after the lease has run out.
pub const A_RENEWS: Duration = Duration::from_millis(800);
pub const B_LOOKS: Duration = Duration::from_millis(1600);
pub const C_LOOKS: Duration = Duration::from_millis(300);

/// The write that was acknowledged without `b`.
pub const WRITE: &str = "acknowledged";

/// Three pods after this: `b` was cut off from the master `a`, `a` renewed once more, dropped `b`,
/// and acknowledged [`WRITE`] with `ALL`, which only `c` has. `a` does not renew again. `c` is in
/// sync, but does not reach the lease until the test mends its link, so `b` is the first to look.
pub struct Scene {
    pub api: Api,
    pub a: Pod,
    pub b: Pod,
    pub c: Pod,
    /// When the last renewal was seen.
    pub renewed: Instant,
}

impl Scene {
    /// With `b_sees_it`, `b` looks at the lease right after the last renewal and goes on looking.
    /// Without, it does not look again until the test lets it.
    pub async fn play(b_sees_it: bool) -> Self {
        let api = Api::default();
        let pod =
            |name, renew| Pod::start(name, database(), api.elector(LEASE), LEASE, LEASE, renew);
        let mut a = pod("a", A_RENEWS).await;
        wait_until("a to lead", || a.node.is_master()).await;
        let schema = rations::schema::Schema::new();
        a.node
            .database()
            .create_collection(COLLECTION, schema)
            .unwrap();
        let mut b = pod("b", C_LOOKS).await;
        let c = pod("c", C_LOOKS).await;
        b.in_sync_with(&a).await;
        c.in_sync_with(&a).await;

        // Time for `b` to see this renewal, and to report under it.
        let first = api.next_renewal().await;
        tokio::time::sleep_until((first + Duration::from_millis(320)).into()).await;
        b.stop_following().await;
        b.stop_election();
        let master = a.addr;
        let write = tokio::spawn(async move { insert(master, WRITE, pb::Acks::All).await });

        let renewed = api.next_renewal().await;
        let renewals = api.replaced();
        if b_sees_it {
            b.elect(B_LOOKS);
        }
        // Time for the master to note its renewal.
        tokio::time::sleep(A_RENEWS / 4).await;
        a.stop_election();
        // Time for `c` to see it.
        tokio::time::sleep(C_LOOKS * 2).await;
        c.link.cut();
        write.await.unwrap().unwrap();
        assert!(renewed.elapsed() < LEASE, "the machine is too slow");
        assert_eq!(api.replaced(), renewals, "a renewed again");
        assert!(c.has(WRITE) && !b.has(WRITE));
        Self {
            api,
            a,
            b,
            c,
            renewed,
        }
    }

    /// `b` has had its chance to take the lease by `until`, and now `c` may. Checks that `b` never
    /// leads and that `c` leads with the write. Returns how long `c` took.
    pub async fn c_leads_and_b_never_does(&mut self, until: Instant) -> Duration {
        let (b, c) = (&self.b, &self.c);
        let b_does_not_lead = || {
            let after = self.renewed.elapsed();
            assert!(
                !b.node.is_master(),
                "b leads without the acknowledged write, {after:?} after the last renewal"
            );
        };
        while Instant::now() < until {
            b_does_not_lead();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        c.link.mend();
        let mended = Instant::now();
        wait_until("c to lead", || {
            b_does_not_lead();
            c.node.is_master()
        })
        .await;
        let took = mended.elapsed();
        assert!(c.has(WRITE), "c leads without the acknowledged write");
        assert_eq!(c.node.term(), 2);

        // `b` reaches the new master, and gets what it lacks.
        self.b.follow();
        wait_until("b to get the write", || {
            assert!(!self.b.node.is_master());
            self.b.has(WRITE)
        })
        .await;
        took
    }
}
