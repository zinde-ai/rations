//! The partitions that the controller adds in Kubernetes, and what the uninstall deletes of them,
//! against a fake Kubernetes API that keeps objects and refuses a write on top of a stale
//! `resourceVersion` with `409 Conflict`. A client that died is one whose requests all fail.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use http::{Request, Response, StatusCode};
use k8s_openapi::serde_json::{from_slice, json, Value};
use kube::client::Body;
use kube::Client;
use parking_lot::Mutex;
use rations_server::{
    pb, run_controller, GrowConfig, KubePartitionStore, PartitionStore, Partitions, SlotTable,
    Verdict, Verdicts,
};
use tokio::task::JoinHandle;
use tonic::transport::Endpoint;
use tower_test::mock;

mod support;

use support::growing::{wait_until, Growing};

const NAMESPACE: &str = "prod";
const LAYOUT: &str = "configmaps/rel-layout";
const ADDED: &str = "configmaps/rel-layout-added";
const SLOTS: &str = "configmaps/rel-slots";

type Edit = Box<dyn FnOnce(&mut BTreeMap<String, Value>) + Send>;

/// How the API server fails one request.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// It answers with this code and does nothing.
    Refuses(u16),
    /// It does what was asked, but answers 500.
    Loses,
    /// It never answers, and does nothing.
    Hangs,
}

const FAULTS: [Fault; 6] = [
    Fault::Refuses(403),
    Fault::Refuses(409),
    Fault::Refuses(429),
    Fault::Refuses(500),
    Fault::Loses,
    Fault::Hangs,
];

/// How long a request takes, and how it fails.
type Weather = Box<dyn FnMut() -> (Duration, Option<Fault>) + Send>;

#[derive(Default)]
struct State {
    /// By `<resource>/<name>`.
    objects: BTreeMap<String, Value>,
    version: u64,
    /// Every request but a `GET`, as `<method> <resource>/<name>`.
    writes: Vec<String>,
    /// What was answered with 409.
    conflicts: Vec<String>,
    gets: usize,
    /// Changes the objects just before the write with this text, as another client would.
    before: Option<(String, Edit)>,
    /// The writes that are not valid, as in `writes`.
    refuses: Vec<String>,
    /// Asked for every request; `None`: all is well, at once.
    weather: Option<Weather>,
}

/// The fake API server.
#[derive(Default)]
struct Fake(Mutex<State>);

/// What the cluster says of partition 2 with two pods, of which `master` leads.
fn status_of(master: u32, in_sync: bool) -> pb::ClusterStatusResponse {
    let replica = pb::ReplicaStatus {
        node: format!("rel-p2-{}", 1 - master),
        in_sync,
        ..Default::default()
    };
    let partition = pb::PartitionStatus {
        partition: 2,
        master: format!("rel-p2-{master}"),
        replicas: vec![replica],
        memory_used_bytes: 1,
        ..Default::default()
    };
    pb::ClusterStatusResponse {
        partitions: vec![partition],
    }
}

fn status(code: u16, reason: &str) -> (u16, Value) {
    let body = json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure",
        "code": code, "reason": reason, "message": reason,
    });
    (code, body)
}

impl State {
    fn put(&mut self, path: &str, mut object: Value) -> Value {
        self.version += 1;
        object["metadata"]["resourceVersion"] = json!(self.version.to_string());
        object["metadata"]["uid"] = json!(self.version.to_string());
        self.objects.insert(path.to_owned(), object.clone());
        object
    }

    fn handle(&mut self, method: &str, uri: &http::Uri, body: &[u8]) -> (u16, Value) {
        let marker = format!("/namespaces/{NAMESPACE}/");
        let (_, mut path) = uri.path().split_once(&marker).unwrap();
        let object: Value = from_slice(body).unwrap_or_default();
        let created;
        if method == "POST" {
            let name = object["metadata"]["name"].as_str().unwrap();
            created = format!("{path}/{name}");
            path = &created;
        }
        if method == "GET" {
            self.gets += 1;
        } else {
            let write = format!("{method} {path}");
            if self.before.as_ref().is_some_and(|(at, _)| *at == write) {
                let (_, edit) = self.before.take().unwrap();
                edit(&mut self.objects);
            }
            self.writes.push(write);
            if self.refuses.contains(self.writes.last().unwrap()) {
                return status(422, "Invalid");
            }
        }
        let held = self.objects.get(path);
        let conflicts = match (method, held) {
            ("POST", held) => held.is_some(),
            ("PUT", Some(held)) => {
                let version = |object: &Value| object["metadata"]["resourceVersion"].clone();
                version(held) != version(&object)
            }
            // Optional; without it the object may be made.
            ("PATCH", held) => {
                let wanted = &object["metadata"]["resourceVersion"];
                let version = |held: &Value| held["metadata"]["resourceVersion"].clone();
                !wanted.is_null() && Some(wanted.clone()) != held.map(version)
            }
            // Both are optional.
            ("DELETE", Some(held)) => ["uid", "resourceVersion"].iter().any(|key| {
                let wanted = &object["preconditions"][key];
                !wanted.is_null() && *wanted != held["metadata"][key]
            }),
            _ => false,
        };
        if conflicts {
            self.conflicts.push(path.to_owned());
            return status(409, "Conflict");
        }
        match (method, held) {
            ("PATCH", _) => {
                // Server-side apply, which also creates.
                let query = uri.query().unwrap_or_default();
                assert!(query.contains("fieldManager=rations-controller"), "{query}");
                // Only a change is forced, and never blindly.
                let changes = !object["metadata"]["resourceVersion"].is_null();
                assert_eq!(query.contains("force=true"), changes, "{query}");
                (201, self.put(path, object))
            }
            ("POST", _) => (201, self.put(path, object)),
            (_, None) => status(404, "NotFound"),
            ("GET", Some(held)) => (200, held.clone()),
            ("PUT", Some(_)) => (200, self.put(path, object)),
            ("DELETE", Some(_)) => {
                self.objects.remove(path);
                (
                    200,
                    json!({"kind": "Status", "apiVersion": "v1", "status": "Success"}),
                )
            }
            _ => panic!("unexpected {method} {path}"),
        }
    }
}

fn pods(partition: u32) -> String {
    format!("rel-p{partition}-0:1")
}

fn all_pods(partitions: u32) -> String {
    let pods: Vec<String> = (0..partitions).map(pods).collect();
    pods.join(";")
}

fn config(name: &str, data: Value) -> Value {
    json!({
        "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}, "data": data,
    })
}

fn layout(partitions: u32) -> Value {
    let data = json!({"partitions": partitions.to_string(), "pods": all_pods(partitions)});
    config("rel-layout", data)
}

fn added(count: u32) -> Value {
    let data = json!({"partitions": count.to_string(), "pods": all_pods(count), "verdicts": ""});
    config("rel-layout-added", data)
}

fn slots(partitions: u32) -> Value {
    let pods = (0..partitions).map(|p| vec![pods(p)]).collect();
    let table = SlotTable::first(pods).unwrap();
    let slots: Vec<String> = table.slots().iter().map(u32::to_string).collect();
    let data = json!({"version": "1", "slots": slots.join(","), "pods": all_pods(partitions)});
    config("rel-slots", data)
}

/// As the chart renders it.
fn template() -> Value {
    template_with("1Gi", 1)
}

/// The same with this memory limit and so many replicas.
fn template_with(memory: &str, replicas: usize) -> Value {
    let object = |version: &str, kind: &str| {
        let object = json!({
            "apiVersion": version, "kind": kind,
            "metadata": {
                "name": "rel-p__PARTITION__", "namespace": NAMESPACE,
                "labels": {
                    "app.kubernetes.io/instance": "release",
                    "app.kubernetes.io/managed-by": "Helm",
                    "rations.io/partition": "__PARTITION__",
                },
            },
            "spec": {"replicas": replicas, "memory": memory},
        });
        object.to_string()
    };
    let pods: Vec<String> = (0..replicas)
        .map(|pod| format!("rel-p__PARTITION__-{pod}:1"))
        .collect();
    let data = json!({
        "pods": pods.join(","),
        "service": object("v1", "Service"),
        "statefulset": object("apps/v1", "StatefulSet"),
    });
    config("rel-partition-template", data)
}

/// By which the chart says whose an object is.
fn labels(partition: u32) -> Value {
    json!({
        "app.kubernetes.io/instance": "release", "rations.io/partition": partition.to_string(),
    })
}

fn set(partition: u32) -> (String, Value) {
    let name = format!("rel-p{partition}");
    let object = json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": name, "labels": labels(partition)},
    });
    (format!("statefulsets/{name}"), object)
}

fn service(partition: u32) -> (String, Value) {
    let name = format!("rel-p{partition}");
    let object = json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": name, "labels": labels(partition)},
    });
    (format!("services/{name}"), object)
}

/// What a controller has in a cluster that it has grown from `from` partitions to `to`.
async fn made(from: u32, to: u32) -> Vec<(String, Value)> {
    let fake = grown(from, to).await;
    let paths = (from..to).flat_map(|p| [service(p).0, set(p).0]);
    let paths = paths.chain([ADDED.to_owned()]);
    paths
        .map(|path| (path.clone(), fake.get(&path).unwrap()))
        .collect()
}

/// A release with `from` partitions of the chart to which a controller has added those up to `to`.
async fn grown(from: u32, to: u32) -> Arc<Fake> {
    let fake = Fake::with(from);
    for number in from..to {
        add(&fake.store(), number).await;
    }
    fake.0.lock().writes.clear();
    fake
}

/// The writes that add a partition, or change it.
fn adds(partition: u32) -> [String; 2] {
    [service(partition).0, set(partition).0].map(|path| format!("PATCH {path}"))
}

impl Fake {
    /// A release with `partitions` partitions, all of the chart, whose pods all run.
    fn with(partitions: u32) -> Arc<Self> {
        let fake = Self::default();
        fake.put(LAYOUT, layout(partitions));
        fake.put(SLOTS, slots(partitions));
        fake.put("configmaps/rel-partition-template", template());
        for partition in 0..partitions {
            for (path, object) in [service(partition), set(partition)] {
                fake.put(&path, object);
            }
        }
        Arc::new(fake)
    }

    fn put(&self, path: &str, object: Value) {
        self.0.lock().put(path, object);
    }

    fn remove(&self, path: &str) {
        self.0.lock().objects.remove(path).expect(path);
    }

    fn get(&self, path: &str) -> Option<Value> {
        self.0.lock().objects.get(path).cloned()
    }

    fn writes(&self) -> Vec<String> {
        self.0.lock().writes.clone()
    }

    fn before(
        &self,
        write: &str,
        edit: impl FnOnce(&mut BTreeMap<String, Value>) + Send + 'static,
    ) {
        self.0.lock().before = Some((write.to_owned(), Box::new(edit)));
    }

    /// The store of a controller.
    fn store(self: &Arc<Self>) -> KubePartitionStore {
        self.store_that_dies(usize::MAX)
    }

    /// The store of a controller that can ask the cluster: pod `master` of partition 2 leads, and the
    /// other one of its two pods may be in sync.
    fn store_that_asks(
        self: &Arc<Self>,
        in_sync: &Arc<AtomicBool>,
        master: u32,
    ) -> KubePartitionStore {
        let in_sync = Arc::clone(in_sync);
        self.store().with_status(move || {
            let status = status_of(master, in_sync.load(Ordering::SeqCst));
            async { Some(status) }
        })
    }

    /// The store of a controller that dies after so many writes.
    fn store_that_dies(self: &Arc<Self>, after: usize) -> KubePartitionStore {
        let (service, mut handle) = mock::pair::<Request<Body>, Response<Body>>();
        let fake = Arc::clone(self);
        let mut left = after;
        tokio::spawn(async move {
            // Dropping one would be an answer.
            let mut hanging = Vec::new();
            while let Some((request, send)) = handle.next_request().await {
                let (parts, body) = request.into_parts();
                let body = body.collect_bytes().await.unwrap();
                let writes = parts.method != http::Method::GET;
                let weather = fake.0.lock().weather.as_mut().map(|weather| weather());
                let (takes, fault) = weather.unwrap_or_default();
                if !takes.is_zero() {
                    tokio::time::sleep(takes).await;
                }
                if fault == Some(Fault::Hangs) {
                    hanging.push(send);
                    continue;
                }
                let (code, reply) = if left == 0 {
                    status(503, "ServiceUnavailable")
                } else if let Some(Fault::Refuses(code)) = fault {
                    status(code, "Refused")
                } else {
                    left -= usize::from(writes);
                    let mut state = fake.0.lock();
                    let answer = state.handle(parts.method.as_str(), &parts.uri, &body);
                    match fault {
                        Some(Fault::Loses) => status(500, "InternalError"),
                        _ => answer,
                    }
                };
                send.send_response(
                    Response::builder()
                        .status(StatusCode::from_u16(code).unwrap())
                        .header("content-type", "application/json")
                        .body(Body::from(reply.to_string().into_bytes()))
                        .unwrap(),
                );
            }
        });
        let client = Client::new(service, NAMESPACE);
        KubePartitionStore::new(client, NAMESPACE, "rel", "release")
    }

    /// Fails request number `at` from now on, once.
    fn fail(&self, at: usize, fault: Fault) {
        let mut asked = 0;
        self.weather(move || {
            asked += 1;
            (Duration::ZERO, (asked == at).then_some(fault))
        });
    }

    fn weather(&self, weather: impl FnMut() -> (Duration, Option<Fault>) + Send + 'static) {
        self.0.lock().weather = Some(Box::new(weather));
    }

    /// Waits until the controllers have looked a few times more.
    async fn looks(&self) {
        let before = self.0.lock().gets;
        wait_until("the controller to look", || {
            self.0.lock().gets > before + 40
        })
        .await;
    }
}

/// Runs a controller that asks `pods`.
fn control(store: KubePartitionStore, pods: &str, hold: Duration) -> JoinHandle<()> {
    let config = GrowConfig {
        hold,
        ..GrowConfig::new(5)
    };
    let pods = Endpoint::from_shared(format!("http://{pods}")).unwrap();
    tokio::spawn(run_controller(pods, Arc::new(store), config))
}

/// A controller that cannot ask the cluster, so it only makes what is missing.
fn control_blind(store: KubePartitionStore) -> JoinHandle<()> {
    control(store, "127.0.0.1:9", Duration::from_millis(200))
}

/// A cluster with one partition that is nearly full.
async fn full_cluster() -> (Growing, String) {
    let cluster = <Growing>::reserve(1, 1, 1).await;
    cluster.fill(0, 700).await;
    let pods = cluster.pods[0].grpc.to_string();
    (cluster, pods)
}

const HOLD: Duration = Duration::from_secs(1);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adds_the_layout_the_service_and_the_stateful_set() {
    let (_cluster, pods) = full_cluster().await;
    let fake = Fake::with(1);
    let controller = control(fake.store(), &pods, HOLD);
    wait_until("a partition", || fake.get(&set(1).0).is_some()).await;
    fake.looks().await;
    let [service_first, then_set] = adds(1);
    let order = [format!("POST {ADDED}"), service_first, then_set];
    assert_eq!(fake.writes(), order, "in this order, and nothing twice");

    let argo = [
        ("argocd.argoproj.io/sync-options", "Prune=false"),
        ("argocd.argoproj.io/compare-options", "IgnoreExtraneous"),
    ];
    let helm = [
        ("meta.helm.sh/release-name", "release"),
        ("meta.helm.sh/release-namespace", NAMESPACE),
    ];
    let layout = fake.get(ADDED).unwrap();
    let data = json!({"partitions": "2", "pods": "rel-p0-0:1;rel-p1-0:1", "verdicts": ""});
    assert_eq!(layout["data"], data);
    for path in [ADDED.to_owned(), service(1).0, set(1).0] {
        let object = fake.get(&path).unwrap();
        let metadata = &object["metadata"];
        assert_eq!(metadata["ownerReferences"], Value::Null, "{path}");
        for (key, value) in argo {
            assert_eq!(metadata["annotations"][key], value, "{path}");
        }
        if path != ADDED {
            for (key, value) in helm {
                assert_eq!(metadata["annotations"][key], value, "{path}");
            }
            let labels = &metadata["labels"];
            assert_eq!(labels["app.kubernetes.io/managed-by"], "Helm", "{path}");
            assert_eq!(labels["rations.io/partition"], "1", "{path}");
        }
    }
    controller.abort();
}

/// Adds partition `number` as `run_controller` does.
async fn add(store: &KubePartitionStore, number: u32) {
    let read = store.read().await.unwrap();
    let next = Partitions {
        wanted: number + 1,
        ..read.clone()
    };
    assert!(store.replace(&read, &next).await.unwrap());
    let _ = store.complete().await;
}

#[tokio::test]
async fn a_controller_that_died_half_way_is_finished_by_the_next() {
    for steps in 1..=3 {
        let fake = Fake::with(2);
        add(&fake.store_that_dies(steps), 2).await;
        assert_eq!(fake.writes().len(), steps);
        let next = control_blind(fake.store());
        fake.looks().await;
        let [service, set] = adds(2);
        let want = [format!("POST {ADDED}"), service, set];
        assert_eq!(fake.writes(), want, "after {steps}");
        next.abort();
    }
}

/// What the slot table lists was there once. The layout of the controller comes first, because the
/// new pods read it.
#[tokio::test]
async fn a_partition_that_the_slot_table_lists_is_made_again() {
    let fake = Fake::with(2);
    fake.put(SLOTS, slots(3));
    fake.store().complete().await.unwrap();
    let [service, set] = adds(2);
    let want = [format!("POST {ADDED}"), service, set];
    assert_eq!(fake.writes(), want);
    assert_eq!(fake.get(ADDED).unwrap()["data"]["partitions"], "3");
    assert_eq!(fake.store().read().await.unwrap().wanted, 3);
}

/// The pods of the chart changed since the controller added one, whose `StatefulSet` is gone.
#[tokio::test]
async fn a_partition_that_is_made_again_is_told_the_pods_of_now() {
    let fake = Fake::with(2);
    let store = fake.store();
    add(&store, 2).await;
    let pods = "rel-p0-0:1,rel-p0-1:1;rel-p1-0:1,rel-p1-1:1";
    let data = json!({"partitions": "2", "pods": pods});
    fake.put(LAYOUT, config("rel-layout", data));
    fake.remove(&set(2).0);
    store.complete().await.unwrap();
    let want = [format!("PUT {ADDED}"), adds(2)[1].clone()];
    assert_eq!(fake.writes()[3..], want);
    let told = &fake.get(ADDED).unwrap()["data"]["pods"];
    assert_eq!(*told, format!("{pods};rel-p2-0:1"));
}

#[tokio::test]
async fn the_verdicts_are_kept() {
    let fake = Fake::with(2);
    let store = fake.store();
    let read = store.read().await.unwrap();
    assert_eq!(read.wanted, 2);
    let verdict = Verdict {
        slots: 2520,
        data_bytes: 1000,
    };
    let next = Partitions {
        wanted: 2,
        verdicts: Verdicts::from([(1, verdict)]),
    };
    assert!(store.replace(&read, &next).await.unwrap());
    assert!(!store.replace(&read, &next).await.unwrap(), "not on top");
    assert_eq!(fake.store().read().await.unwrap(), next);
    store.complete().await.unwrap();
    assert_eq!(fake.writes(), [format!("POST {ADDED}")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_controller_adds_nothing_after_its_conflict() {
    let (_cluster, pods) = full_cluster().await;
    let fake = Fake::with(1);
    // The other one is done just before this one writes.
    let other = made(1, 2).await;
    fake.before(&format!("POST {ADDED}"), |objects| objects.extend(other));
    let second = control(fake.store(), &pods, HOLD);
    wait_until("the conflict", || !fake.0.lock().conflicts.is_empty()).await;
    // The status lists one partition still, and that is nearly full.
    tokio::time::sleep(3 * HOLD).await;
    fake.looks().await;
    assert_eq!(fake.writes(), [format!("POST {ADDED}")]);
    assert_eq!(fake.0.lock().conflicts, [ADDED]);
    second.abort();
}

#[tokio::test]
async fn partitions_of_the_values_are_left_to_helm() {
    // `helm upgrade` has written its layout and makes partition 2 now; partition 0 is missing.
    let fake = Fake::with(2);
    fake.put(LAYOUT, layout(3));
    for path in [set(0).0, service(0).0] {
        fake.remove(&path);
    }
    let controller = control_blind(fake.store());
    fake.looks().await;
    assert_eq!(fake.writes(), [""; 0]);
    controller.abort();

    // The upgrade comes while the controller adds the same partition: between any two of its steps.
    let fake = Fake::with(2);
    add(&fake.store_that_dies(1), 2).await;
    let [service, _] = adds(2);
    fake.before(&service, |objects| {
        objects.insert(LAYOUT.to_owned(), layout(3));
    });
    fake.store().complete().await.unwrap();
    assert_eq!(fake.writes(), [format!("POST {ADDED}"), service]);
}

#[tokio::test]
async fn nothing_is_made_without_the_layout_of_the_chart() {
    let fake = Fake::with(2);
    let store = fake.store();
    add(&store, 2).await;
    let read = store.read().await.unwrap();
    let before = fake.writes().len();
    fake.remove(&set(2).0);
    fake.remove(LAYOUT);
    let controller = control_blind(fake.store());
    fake.looks().await;
    let next = Partitions {
        wanted: 4,
        ..read.clone()
    };
    for error in [
        store.read().await.unwrap_err(),
        store.complete().await.unwrap_err(),
        store.replace(&read, &next).await.unwrap_err(),
    ] {
        assert!(error.0.contains("rel-layout of the Helm chart"), "{error}");
    }
    assert_eq!(fake.writes().len(), before);
    controller.abort();
}

/// A release that was uninstalled, with `count` partitions of which those from 2 on were added.
fn uninstalled(count: u32) -> Arc<Fake> {
    let fake = Fake::with(count);
    for path in [set(0).0, service(0).0, set(1).0, service(1).0] {
        fake.remove(&path);
    }
    fake.remove(LAYOUT);
    fake.put(ADDED, added(count));
    fake
}

#[tokio::test(start_paused = true)]
async fn the_uninstall_removes_the_added_partitions() {
    let fake = uninstalled(4);
    fake.put("persistentvolumeclaims/data-rel-p2-0", json!({}));
    fake.put("leases/rel-p2-leader", json!({}));
    fake.remove(&set(3).0);
    // A controller that is just ending adds one more: after the first pass, and once again after
    // that was found.
    let late = Arc::clone(&fake);
    let late = tokio::spawn(async move {
        for number in [4, 5] {
            tokio::time::sleep(Duration::from_secs(8)).await;
            late.put(ADDED, added(number + 1));
            for (path, object) in [service(number), set(number)] {
                late.put(&path, object);
            }
        }
    });
    let started = tokio::time::Instant::now();
    fake.store().remove_added().await.unwrap();
    assert!(late.is_finished());
    assert!(started.elapsed() >= Duration::from_secs(26));

    let state = fake.0.lock();
    let left: Vec<&str> = state.objects.keys().map(String::as_str).collect();
    let stays = [
        "configmaps/rel-partition-template",
        SLOTS,
        "leases/rel-p2-leader",
        "persistentvolumeclaims/data-rel-p2-0",
    ];
    assert_eq!(left, stays);
    for write in &state.writes {
        let ours = ["DELETE statefulsets/", "DELETE services/"];
        let ours = ours.iter().any(|start| write.starts_with(start));
        assert!(ours || *write == format!("DELETE {ADDED}"), "{write}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_uninstall_without_added_partitions_ends_well() {
    let fake = Fake::with(1);
    fake.remove(LAYOUT);
    fake.remove(&set(0).0);
    fake.store().remove_added().await.unwrap();
    assert_eq!(fake.writes(), [""; 0]);
}

#[tokio::test(start_paused = true)]
async fn the_uninstall_removes_nothing_from_a_running_cluster() {
    for there in [
        vec![(LAYOUT.to_owned(), layout(2)), set(0)],
        vec![(LAYOUT.to_owned(), layout(2))],
        vec![set(0)],
    ] {
        let fake = uninstalled(4);
        let what: Vec<_> = there.iter().map(|(path, _)| path.clone()).collect();
        for (path, object) in there {
            fake.put(&path, object);
        }
        let said = fake.store().remove_added().await.unwrap();
        assert!(said.contains("nothing is deleted"), "{said}");
        assert_eq!(fake.writes(), [""; 0], "{what:?}");
    }

    // One that is being deleted counts as gone.
    let fake = uninstalled(3);
    let (path, mut object) = set(0);
    object["metadata"]["deletionTimestamp"] = json!("2026-12-25T00:00:00Z");
    fake.put(&path, object);
    fake.store().remove_added().await.unwrap();
    assert!(fake.get(&set(2).0).is_none());

    // The release is installed again meanwhile.
    let fake = uninstalled(4);
    fake.before(&format!("DELETE {}", set(2).0), |objects| {
        objects.insert(LAYOUT.to_owned(), layout(2));
    });
    let said = fake.store().remove_added().await.unwrap();
    assert!(said.contains("nothing more is deleted"), "{said}");
    assert!(fake.get(&service(2).0).is_some() && fake.get(&set(3).0).is_some());
}

/// One look of a controller that wants `count` partitions, as `run_controller` does it.
async fn look(store: &KubePartitionStore, count: u32) {
    let Ok(read) = store.read().await else { return };
    let whole = store.complete().await.is_ok();
    if whole && read.wanted < count {
        let next = Partitions {
            wanted: read.wanted + 1,
            ..read.clone()
        };
        if store.replace(&read, &next).await == Ok(true) {
            let _ = store.complete().await;
        }
    }
}

/// Every partition from `from` to before `to` is there, and the layout of the controller counts `to`.
fn whole(fake: &Fake, from: u32, to: u32, what: &str) {
    for number in from..to {
        for path in [service(number).0, set(number).0] {
            assert!(fake.get(&path).is_some(), "{what}: {path} is missing");
        }
    }
    let data = &fake
        .get(ADDED)
        .unwrap_or_else(|| panic!("{what}: no layout"))["data"];
    assert_eq!(data["partitions"], to.to_string(), "{what}");
    assert_eq!(data["pods"], all_pods(to), "{what}");
}

/// The API refuses, hangs or loses its answer at any one request: the next looks finish the partition,
/// and make no other.
#[tokio::test(start_paused = true)]
async fn one_partition_is_added_whatever_request_fails() {
    let mut failed = 0;
    for fault in FAULTS {
        for at in 1..=30 {
            let what = format!("{fault:?} at request {at}");
            let fake = Fake::with(2);
            fake.fail(at, fault);
            let store = fake.store();
            for _ in 0..4 {
                look(&store, 3).await;
            }
            whole(&fake, 2, 3, &what);
            assert!(fake.get(&set(3).0).is_none(), "{what}");
            let writes = fake.writes();
            assert!(!writes.iter().any(|w| w.starts_with("DELETE")), "{what}");
            failed += usize::from(writes.len() > 3);
        }
    }
    // Lost answers of the three writes: only an apply may be sent twice.
    assert!(failed <= 3, "{failed}");
}

/// The Job starts again after any request that failed, and in the end nothing is left.
#[tokio::test(start_paused = true)]
async fn the_uninstall_removes_all_whatever_request_fails() {
    for fault in FAULTS {
        for at in 1..=40 {
            let what = format!("{fault:?} at request {at}");
            let fake = uninstalled(4);
            fake.fail(at, fault);
            for _ in 0..2 {
                if fake.store().remove_added().await.is_ok() {
                    break;
                }
            }
            for path in [2, 3].into_iter().flat_map(|p| [service(p).0, set(p).0]) {
                assert!(fake.get(&path).is_none(), "{what}: {path} is left");
            }
            assert!(fake.get(ADDED).is_none(), "{what}");
        }
    }
}

/// While the API cannot say whether the cluster runs, nothing is deleted.
#[tokio::test(start_paused = true)]
async fn the_uninstall_removes_nothing_when_it_may_not_look() {
    for fault in [Fault::Refuses(403), Fault::Refuses(500), Fault::Hangs] {
        // The first request is for the layout of the controller, the next two ask if the cluster runs.
        for at in 1..=3 {
            let fake = uninstalled(4);
            fake.fail(at, fault);
            fake.store().remove_added().await.unwrap_err();
            assert_eq!(fake.writes(), [""; 0], "{fault:?} at request {at}");
        }
    }
}

/// The pod of the Job dies while it waits for a late write. The write comes, and the next pod of the
/// Job must find it: the layout of the controller, which says where to look, has to be there still.
#[tokio::test(start_paused = true)]
async fn an_uninstall_that_starts_again_still_removes_a_late_write() {
    let fake = uninstalled(3);
    // It has deleted partition 2 and looks for late writes when the pod dies.
    let first = fake.store();
    let first = tokio::time::timeout(Duration::from_secs(5), first.remove_added());
    first.await.unwrap_err();
    assert!(fake.get(&set(2).0).is_none());
    let (path, object) = set(2);
    fake.put(&path, object);
    fake.store().remove_added().await.unwrap();
    assert!(fake.get(&path).is_none(), "the late {path} runs on");
}

/// The `Service` becomes that of another release between the look at it and its deletion.
#[tokio::test(start_paused = true)]
async fn the_uninstall_leaves_an_object_that_was_replaced_meanwhile() {
    let fake = uninstalled(3);
    let (path, mut other) = foreign(2);
    other["metadata"]["uid"] = json!("another");
    let (at, now) = (path.clone(), other.clone());
    fake.before(&format!("DELETE {path}"), move |objects| {
        objects.insert(at, now);
    });
    let said = fake.store().remove_added().await.unwrap();
    assert_eq!(fake.0.lock().conflicts, [path.as_str()]);
    assert_eq!(fake.get(&path), Some(other));
    assert!(said.contains("left the Service rel-p2"), "{said}");
}

/// A controller that is just ending adds partition 3 right before its layout is deleted, as the last.
#[tokio::test(start_paused = true)]
async fn the_uninstall_goes_on_when_the_layout_changes_at_the_end() {
    let fake = uninstalled(3);
    fake.before(&format!("DELETE {ADDED}"), |objects| {
        for (path, mut object) in [(ADDED.to_owned(), added(4)), service(3), set(3)] {
            object["metadata"]["uid"] = json!(path);
            object["metadata"]["resourceVersion"] = json!("another");
            objects.insert(path, object);
        }
    });
    fake.store().remove_added().await.unwrap();
    assert_eq!(fake.0.lock().conflicts, [ADDED]);
    for path in [service(3).0, set(3).0, ADDED.to_owned()] {
        assert!(fake.get(&path).is_none(), "{path} is left");
    }
}

/// Two controllers, an API that is slow and fails now and then, and upgrades that raise and lower
/// `partitions` meanwhile. In the end all is there.
#[tokio::test(start_paused = true)]
async fn two_controllers_agree_in_bad_weather() {
    for seed in 1..=150_u64 {
        let fake = Fake::with(2);
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut below = move |n: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % n
        };
        fake.weather(move || {
            let fault = FAULTS.get(below(60) as usize).copied();
            (Duration::from_millis(below(50)), fault)
        });
        let controllers: Vec<_> = (0..2)
            .map(|_| {
                let store = fake.store();
                tokio::spawn(async move {
                    for _ in 0..12 {
                        look(&store, 5).await;
                    }
                })
            })
            .collect();
        for partitions in [3, 4, 2] {
            tokio::time::sleep(Duration::from_millis(300 * (seed % 7))).await;
            // As Helm: first the layout, then what the release has now.
            fake.put(LAYOUT, layout(partitions));
            for number in 2..partitions {
                for (path, object) in [service(number), set(number)] {
                    if fake.get(&path).is_none() {
                        fake.put(&path, object);
                    }
                }
            }
            if partitions == 2 {
                let mut state = fake.0.lock();
                for path in [2, 3].into_iter().flat_map(|p| [service(p).0, set(p).0]) {
                    state.objects.remove(&path);
                }
            }
        }
        for controller in controllers {
            controller.await.unwrap();
        }
        fake.0.lock().weather = None;
        for _ in 0..4 {
            look(&fake.store(), 5).await;
        }
        whole(&fake, 2, 5, &format!("seed {seed}"));
        assert!(fake.get(&set(5).0).is_none(), "seed {seed}: one too many");
        let writes = fake.writes();
        let of_helm = |w: &String| w.ends_with("rel-p0") || w.ends_with("rel-p1");
        assert!(!writes.iter().any(of_helm), "seed {seed}: {writes:?}");
        assert!(!writes.iter().any(|w| w.starts_with("DELETE")), "{seed}");
    }
}

/// The client `Service` of another release, called `rel-p<n>`, in the same namespace.
fn foreign(partition: u32) -> (String, Value) {
    let (path, mut object) = service(partition);
    let name = format!("rel-p{partition}");
    object["metadata"]["labels"] = json!({"app.kubernetes.io/managed-by": "Helm"});
    object["metadata"]["annotations"] = json!({
        "meta.helm.sh/release-name": name, "meta.helm.sh/release-namespace": NAMESPACE,
    });
    object["spec"] = json!({"selector": {"app.kubernetes.io/instance": name}});
    (path, object)
}

/// Release `rel-p2` runs beside release `rel`. Without a `Service` of its own partition 2 can never be
/// reached, so it must not be made, and the log must say why.
#[tokio::test]
async fn a_service_of_another_release_is_not_taken_for_the_partition() {
    let fake = Fake::with(2);
    let (path, object) = foreign(2);
    fake.put(&path, object);
    let store = fake.store();
    add(&store, 2).await;
    let made = store.complete().await;
    assert!(fake.get(&set(2).0).is_none(), "made without its Service");
    let error = made.unwrap_err();
    assert!(error.0.contains("rel-p2"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn the_uninstall_leaves_the_service_of_another_release() {
    let fake = uninstalled(3);
    let (path, object) = foreign(2);
    fake.put(&path, object);
    // Whether it says so by an error is not the point.
    let _ = fake.store().remove_added().await;
    assert!(
        fake.get(&path).is_some(),
        "{path} of release rel-p2 is gone"
    );
}

/// An object without the labels of the partition is not the controller's, whatever its name. It stops
/// neither the other partitions nor the uninstall, and both say which one it is.
#[tokio::test(start_paused = true)]
async fn only_the_labels_say_whose_an_object_is() {
    for labels in [
        Value::Null,
        json!({"app.kubernetes.io/instance": "release"}),
        json!({"app.kubernetes.io/instance": "release", "rations.io/partition": "3"}),
        json!({"app.kubernetes.io/instance": "rel-p2", "rations.io/partition": "2"}),
    ] {
        for ((path, mut object), kind) in [(service(2), "Service"), (set(2), "StatefulSet")] {
            object["metadata"]["labels"] = labels.clone();
            let fake = Fake::with(2);
            fake.put(ADDED, added(4));
            fake.put(&path, object.clone());
            let error = fake.store().complete().await.unwrap_err();
            assert!(error.0.contains(&format!("the {kind} rel-p2")), "{error}");
            assert_eq!(fake.writes(), adds(3), "{labels}");

            let fake = uninstalled(4);
            fake.put(&path, object);
            let said = fake.store().remove_added().await.unwrap();
            assert!(said.contains(&format!("left the {kind} rel-p2")), "{said}");
            assert!(fake.get(&path).is_some(), "{labels}");
            assert!(fake.get(&set(3).0).is_none() && fake.get(ADDED).is_none());
        }
    }
}

/// 60 added partitions, and an API that needs 100 ms for each answer: what is missing is made still.
#[tokio::test(start_paused = true)]
async fn a_slow_api_does_not_stop_a_large_cluster() {
    let fake = Fake::with(2);
    fake.put(SLOTS, slots(62));
    fake.put(ADDED, added(62));
    for number in 2..61 {
        for (path, object) in [service(number), set(number)] {
            fake.put(&path, object);
        }
    }
    fake.weather(|| (Duration::from_millis(100), None));
    let controller = control_blind(fake.store());
    tokio::time::sleep(Duration::from_secs(300)).await;
    controller.abort();
    let missing = [service(61).0, set(61).0];
    let missing = missing.iter().filter(|path| fake.get(path).is_none());
    assert_eq!(missing.count(), 0, "not made within 5 minutes");
}

const TEMPLATE: &str = "configmaps/rel-partition-template";

fn memory(fake: &Fake, partition: u32) -> Value {
    fake.get(&set(partition).0).unwrap()["spec"]["memory"].clone()
}

/// An upgrade with another number of replicas: the layout of the chart and the template change.
fn upgrade(fake: &Fake, memory: &str) {
    let pods = "rel-p0-0:1,rel-p0-1:1;rel-p1-0:1,rel-p1-1:1";
    let data = json!({"partitions": "2", "pods": pods});
    fake.put(LAYOUT, config("rel-layout", data));
    fake.put(TEMPLATE, template_with(memory, 2));
}

/// The new pods write the addresses that they read into the slot table, so the layout goes first.
#[tokio::test]
async fn a_changed_template_reaches_every_added_partition() {
    let fake = grown(2, 5).await;
    let controller = control_blind(fake.store());
    fake.looks().await;
    assert_eq!(fake.writes(), [""; 0], "nothing has changed");

    upgrade(&fake, "2Gi");
    wait_until("the upgrade", || memory(&fake, 4) == "2Gi").await;
    fake.looks().await;
    let mut writes = fake.writes();
    assert_eq!(writes.remove(0), format!("PUT {ADDED}"), "first");
    writes.sort();
    let mut want: Vec<String> = (2..5).flat_map(adds).collect();
    want.sort();
    assert_eq!(writes, want, "each once");
    let pods: Vec<String> = (0..5)
        .map(|p| format!("rel-p{p}-0:1,rel-p{p}-1:1"))
        .collect();
    let told = &fake.get(ADDED).unwrap()["data"];
    assert_eq!(told["pods"], pods.join(";"));
    assert_eq!(told["partitions"], "5");
    for number in 2..5 {
        assert_eq!(memory(&fake, number), "2Gi");
        let object = fake.get(&set(number).0).unwrap();
        assert_eq!(object["spec"]["replicas"], 2);
    }
    controller.abort();
}

/// While the layout cannot be written, no pod may restart with the one of before.
#[tokio::test]
async fn nothing_is_changed_before_the_layout_is() {
    let fake = grown(2, 3).await;
    upgrade(&fake, "2Gi");
    let put = format!("PUT {ADDED}");
    fake.0.lock().refuses = vec![put.clone()];
    fake.store().complete().await.unwrap_err();
    assert_eq!(fake.writes(), [put]);
}

/// The upgrade replaces the controller too. Its next one also changes what an older version made, which
/// says nothing of a template.
#[tokio::test]
async fn a_template_that_changed_while_no_controller_ran_is_applied() {
    let fake = grown(2, 4).await;
    let (path, object) = set(3);
    fake.put(&path, object);
    upgrade(&fake, "2Gi");
    let next = control_blind(fake.store());
    fake.looks().await;
    assert_eq!([2, 3].map(|p| memory(&fake, p)), ["2Gi", "2Gi"]);
    assert_eq!(fake.writes().len(), 5, "{:?}", fake.writes());
    next.abort();
}

#[tokio::test]
async fn a_controller_that_died_between_two_partitions_is_finished_by_the_next() {
    // The layout, and the two objects of each of three partitions.
    for steps in 1..=7 {
        let fake = grown(2, 5).await;
        upgrade(&fake, "2Gi");
        let _ = fake.store_that_dies(steps).complete().await;
        assert_eq!(fake.writes().len(), steps);
        let next = control_blind(fake.store());
        fake.looks().await;
        let mut writes = fake.writes();
        assert_eq!(writes.len(), 7, "after {steps}: {writes:?}");
        writes.sort();
        writes.dedup();
        assert_eq!(writes.len(), 7, "after {steps}: something is written twice");
        for number in 2..5 {
            assert_eq!(memory(&fake, number), "2Gi", "after {steps}");
        }
        next.abort();
    }
}

/// `run_controller` logs what `complete` returns, once (`controller.rs`).
#[tokio::test]
async fn a_refused_change_is_logged_and_the_rest_goes_on() {
    let fake = grown(2, 5).await;
    upgrade(&fake, "2Gi");
    let [_, refused] = adds(3);
    fake.0.lock().refuses = vec![refused.clone()];
    // Partition 4 is not only changed but made again.
    fake.remove(&set(4).0);
    let store = fake.store();
    for _ in 0..2 {
        let said = store.complete().await.unwrap();
        assert_eq!(said, ["the StatefulSet rel-p3: Invalid"]);
        assert_eq!([2, 4].map(|p| memory(&fake, p)), ["2Gi", "2Gi"]);
        assert_eq!(memory(&fake, 3), "1Gi");
    }
    // The cluster still grows.
    add(&store, 5).await;
    assert_eq!(memory(&fake, 5), "2Gi");
    // It is tried again.
    fake.0.lock().refuses.clear();
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(&fake, 3), "2Gi");
}

/// A partition that cannot be made stops neither the changes of the others nor what is said of them.
#[tokio::test]
async fn a_partition_that_cannot_be_made_does_not_stop_the_changes() {
    let fake = grown(2, 5).await;
    upgrade(&fake, "2Gi");
    fake.remove(&set(2).0);
    fake.0.lock().refuses = vec![adds(2)[1].clone(), adds(3)[1].clone()];
    let error = fake.store().complete().await.unwrap_err().0;
    for what in [
        "cannot make the StatefulSet rel-p2",
        "cannot change the StatefulSet rel-p3",
    ] {
        assert!(error.contains(what), "{error}");
    }
    assert_eq!(memory(&fake, 4), "2Gi");
}

/// `helm upgrade` takes the partition over between the look at it and the change.
#[tokio::test]
async fn a_change_never_lands_on_what_helm_has_made() {
    let fake = grown(2, 3).await;
    fake.put(TEMPLATE, template_with("2Gi", 1));
    let (path, mut of_helm) = set(2);
    of_helm["metadata"]["resourceVersion"] = json!("another");
    let (at, now) = (path.clone(), of_helm.clone());
    fake.before(&format!("PATCH {path}"), move |objects| {
        objects.insert(LAYOUT.to_owned(), layout(3));
        objects.insert(at, now);
    });
    let store = fake.store();
    for _ in 0..2 {
        assert_eq!(store.complete().await.unwrap(), [""; 0]);
        assert_eq!(fake.get(&path), Some(of_helm.clone()));
    }
    assert_eq!(fake.0.lock().conflicts, [path]);
}

/// `helm upgrade` hands partition 2 over with a new memory limit and fails or times out, and the next
/// one goes back to the values of before. Helm compares with its last release that succeeded, which
/// does not have partition 2, so it leaves the object as it is, and the partition is the controller's
/// again. `kubectl apply` without `--prune` does the same when a handover is reverted.
#[tokio::test]
async fn a_partition_that_helm_gives_back_follows_the_template_again() {
    let fake = grown(2, 3).await;
    fake.put(LAYOUT, layout(3));
    fake.put(TEMPLATE, template_with("2Gi", 1));
    // Helm changes what its chart has. For it no partition is made from the template.
    let (path, _) = set(2);
    let mut of_helm = fake.get(&path).unwrap();
    of_helm["spec"]["memory"] = json!("2Gi");
    of_helm["metadata"]["annotations"]["rations.io/template-hash"] = json!("");
    fake.put(&path, of_helm);
    let store = fake.store();
    store.complete().await.unwrap();
    assert_eq!(fake.writes(), [""; 0], "Helm looks after it");

    fake.put(LAYOUT, layout(2));
    fake.put(TEMPLATE, template());
    for _ in 0..3 {
        store.complete().await.unwrap();
    }
    assert_eq!(
        memory(&fake, 2),
        "1Gi",
        "it keeps the limit of the handover"
    );
}

/// Each added partition has this memory limit and so many replicas, the layout names their pods, and a
/// controller at rest writes nothing.
async fn upgraded(fake: &Arc<Fake>, from: u32, to: u32, limit: &str, replicas: usize, what: &str) {
    for number in from..to {
        let object = fake.get(&set(number).0).unwrap();
        let service = fake.get(&service(number).0).unwrap();
        for object in [object, service] {
            assert_eq!(object["spec"]["memory"], limit, "{what}: {number}");
            assert_eq!(object["spec"]["replicas"], replicas, "{what}: {number}");
        }
    }
    let told = fake.get(ADDED).unwrap()["data"]["pods"].clone();
    let told: Vec<&str> = told.as_str().unwrap().split(';').collect();
    assert_eq!(told.len(), to as usize, "{what}");
    for (number, pods) in told.iter().enumerate().skip(from as usize) {
        let want: Vec<String> = (0..replicas)
            .map(|pod| format!("rel-p{number}-{pod}:1"))
            .collect();
        assert_eq!(*pods, want.join(","), "{what}");
    }
    let before = fake.writes().len();
    for _ in 0..20 {
        assert_eq!(fake.store().complete().await.unwrap(), [""; 0], "{what}");
    }
    assert_eq!(fake.writes().len(), before, "{what}: it writes at rest");
}

/// The API refuses, hangs or loses its answer at any one request of an upgrade.
#[tokio::test(start_paused = true)]
async fn an_upgrade_arrives_whatever_request_fails() {
    for fault in FAULTS {
        for at in 1..=25 {
            let what = format!("{fault:?} at request {at}");
            let fake = grown(2, 4).await;
            upgrade(&fake, "2Gi");
            fake.fail(at, fault);
            let store = fake.store();
            for _ in 0..3 {
                let _ = store.complete().await;
            }
            fake.0.lock().weather = None;
            upgraded(&fake, 2, 4, "2Gi", 2, &what).await;
            let lost = usize::from(fault == Fault::Loses);
            assert!(fake.writes().len() <= 5 + lost, "{what}");
        }
    }
}

/// The second upgrade comes at any request of a controller that applies the first one, or that is
/// still adding a partition, and that may die there.
#[tokio::test(start_paused = true)]
async fn an_upgrade_at_any_moment_of_another_one_or_of_growth_arrives() {
    for grows in [false, true] {
        for dies in [false, true] {
            for at in 1..=30 {
                let what = format!("grows: {grows}, dies: {dies}, at request {at}");
                let fake = grown(2, 4).await;
                let to = if grows { 5 } else { 4 };
                if !grows {
                    fake.put(TEMPLATE, template_with("2Gi", 3));
                }
                let (changes, mut asked) = (Arc::downgrade(&fake), 0);
                // The fake asks for the weather while it is locked, so another task makes the change.
                let (now, mut comes) = tokio::sync::mpsc::unbounded_channel();
                fake.weather(move || {
                    asked += 1;
                    if asked == at {
                        now.send(()).unwrap();
                    }
                    let fault = (dies && asked > at).then_some(Fault::Refuses(503));
                    (Duration::from_millis(10), fault)
                });
                let helm = tokio::spawn(async move {
                    if comes.recv().await.is_some() {
                        upgrade(&changes.upgrade().unwrap(), "3Gi");
                    }
                });
                look(&fake.store(), to).await;
                helm.abort();
                fake.0.lock().weather = None;
                upgrade(&fake, "3Gi");
                for _ in 0..3 {
                    look(&fake.store(), to).await;
                }
                upgraded(&fake, 2, to, "3Gi", 2, &what).await;
                assert!(fake.get(&set(to).0).is_none(), "{what}: one too many");
            }
        }
    }
}

/// Upgrades and rollbacks one after the other, while two controllers look with an API that is slow and
/// fails, so that they often hold different templates. The last one wins, and then all is at rest.
#[tokio::test(start_paused = true)]
async fn two_controllers_with_different_templates_agree_in_the_end() {
    for seed in 1..=100_u64 {
        let fake = grown(2, 5).await;
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut below = move |n: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % n
        };
        fake.weather(move || {
            let fault = FAULTS.get(below(80) as usize).copied();
            (Duration::from_millis(below(60)), fault)
        });
        let controllers = [(); 2].map(|()| {
            let store = fake.store();
            tokio::spawn(async move {
                for _ in 0..15 {
                    look(&store, 5).await;
                }
            })
        });
        for memory in ["2Gi", "3Gi", "1Gi", "2Gi", "4Gi"] {
            tokio::time::sleep(Duration::from_millis(90 * (seed % 9))).await;
            upgrade(&fake, memory);
        }
        for controller in controllers {
            controller.await.unwrap();
        }
        fake.0.lock().weather = None;
        for _ in 0..2 {
            fake.store().complete().await.unwrap();
        }
        upgraded(&fake, 2, 5, "4Gi", 2, &format!("seed {seed}")).await;
    }
}

/// An upgrade that raises `partitions` and changes the template too, before any write of a controller
/// that is at work on the template of before: it writes nothing on what is Helm's by then but the one
/// write that is under way, and the rest stays the controller's.
#[tokio::test]
async fn a_handover_during_an_upgrade_leaves_the_rest_to_the_controller() {
    for write in (2..5).flat_map(adds) {
        let fake = grown(2, 5).await;
        fake.put(TEMPLATE, template_with("2Gi", 1));
        fake.before(&write, |objects| {
            objects.insert(LAYOUT.to_owned(), layout(4));
            objects.insert(TEMPLATE.to_owned(), template_with("3Gi", 1));
        });
        let store = fake.store();
        let _ = store.complete().await;
        let done = fake.writes().len();
        for _ in 0..3 {
            store.complete().await.unwrap();
        }
        let later = fake.writes().split_off(done);
        assert!(
            later
                .iter()
                .all(|w| w.ends_with("rel-p4") || w.ends_with(ADDED)),
            "{write}: {later:?}"
        );
        assert_eq!(memory(&fake, 4), "3Gi", "{write}");
    }
}

/// Nothing that runs is changed by a template that is broken, whatever is wrong with it, the
/// controller lives, and the next good one is applied.
#[tokio::test]
async fn a_broken_template_changes_no_stateful_set() {
    let other = r#"{"apiVersion":"apps/v1","kind":"StatefulSet","metadata":{"name":"rel-p0"}}"#;
    for bad in [
        "",
        "null",
        "[]",
        "\"x\"",
        "{",
        "{}",
        other,
        "\u{fffd}\u{2603}",
    ] {
        let fake = grown(2, 4).await;
        let before = [2, 3].map(|p| fake.get(&set(p).0));
        let mut broken = template_with("2Gi", 1);
        broken["data"]["statefulset"] = json!(bad);
        fake.put(TEMPLATE, broken);
        let store = fake.store();
        for _ in 0..3 {
            let error = store.complete().await.unwrap_err();
            assert!(error.0.contains("is not valid"), "{bad:?}: {error}");
        }
        assert_eq!([2, 3].map(|p| fake.get(&set(p).0)), before, "{bad:?}");
        assert!(fake.writes().len() <= 2, "{bad:?}: {:?}", fake.writes());
        upgrade(&fake, "3Gi");
        store.complete().await.unwrap();
        upgraded(&fake, 2, 4, "3Gi", 2, bad).await;
    }
    for key in ["pods", "service", "statefulset"] {
        let fake = grown(2, 4).await;
        let mut broken = template_with("2Gi", 1);
        broken["data"].as_object_mut().unwrap().remove(key);
        fake.put(TEMPLATE, broken);
        let error = fake.store().complete().await.unwrap_err();
        assert!(error.0.contains(key), "{error}");
        assert_eq!(fake.writes(), [""; 0], "without {key}");
    }
}

/// Characters of more than one byte, quotes and a large template pass through as they are.
#[tokio::test]
async fn a_large_template_with_any_characters_is_applied_once() {
    let fake = grown(2, 4).await;
    let limit = "\u{2603}\"\\\n\u{1f600}".repeat(20_000);
    fake.put(TEMPLATE, template_with(&limit, 2));
    fake.store().complete().await.unwrap();
    upgraded(&fake, 2, 4, &limit, 2, "large").await;
}

/// Without volumes the keys of a partition are only in its pods. Kubernetes deletes every pod that is not
/// of the newest template as soon as its turn comes, highest number first, even if it is the only one
/// that is ready. So a template that is applied while the pods of the one before still restart can stop
/// the only pod with the keys. `helm upgrade --wait` cannot prevent it: it does not wait for these pods.
#[tokio::test]
async fn a_change_does_not_stop_the_only_pod_that_has_the_keys() {
    let fake = grown(2, 3).await;
    // Pod 1 leads, and pod 0 is in sync or not.
    let in_sync = Arc::new(AtomicBool::new(false));
    let store = fake.store_that_asks(&in_sync, 1);
    upgrade(&fake, "2Gi");
    store.complete().await.unwrap();
    // Pod 1 has the new template and leads. Pod 0 restarts and has not copied the keys yet.
    let (path, _) = set(2);
    let mut rolling = fake.get(&path).unwrap();
    rolling["metadata"]["generation"] = json!(2);
    rolling["status"] = json!({
        "observedGeneration": 2, "replicas": 2, "updatedReplicas": 2, "readyReplicas": 1,
        "availableReplicas": 1, "currentRevision": "a", "updateRevision": "b",
    });
    fake.put(&path, rolling);
    upgrade(&fake, "3Gi");
    for _ in 0..3 {
        let said = store.complete().await.unwrap();
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("StatefulSet rel-p2 yet"), "{said:?}");
    }
    assert_eq!(memory(&fake, 2), "2Gi", "pod 1 is stopped with the keys");

    let mut done = fake.get(&path).unwrap();
    for key in ["readyReplicas", "availableReplicas"] {
        done["status"][key] = json!(2);
    }
    done["status"]["currentRevision"] = json!("b");
    fake.put(&path, done);
    in_sync.store(true, Ordering::SeqCst);
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(&fake, 2), "3Gi", "all its pods are ready");
}

/// Partition 2 with two pods, of which so many are of the newest template and ready, and a template that
/// changes them.
async fn rolling(updated: u32, ready: u32) -> Arc<Fake> {
    let fake = grown(2, 3).await;
    upgrade(&fake, "2Gi");
    fake.store().complete().await.unwrap();
    let (path, _) = set(2);
    let mut object = fake.get(&path).unwrap();
    object["status"] = json!({"replicas": 2, "updatedReplicas": updated, "readyReplicas": ready});
    fake.put(&path, object);
    upgrade(&fake, "3Gi");
    fake
}

/// Pod 1 cannot start with the template of before, and Kubernetes waits for it. Pod 0 has the keys.
#[tokio::test]
async fn a_rollout_that_is_stuck_can_be_corrected() {
    let fake = rolling(1, 1).await;
    let store = fake.store_that_asks(&Arc::default(), 0);
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(&fake, 2), "3Gi");
}

/// Pod 1 is ready, so Kubernetes may be about to stop pod 0, which the master still counts.
#[tokio::test]
async fn a_change_waits_while_the_other_pod_is_about_to_restart() {
    let fake = rolling(1, 2).await;
    let store = fake.store_that_asks(&Arc::new(AtomicBool::new(true)), 0);
    assert_eq!(store.complete().await.unwrap().len(), 1);
    assert_eq!(memory(&fake, 2), "2Gi");
}

/// What Kubernetes does to the pods while the cluster is asked stops the change.
#[tokio::test]
async fn a_change_waits_when_the_pods_change_after_the_look() {
    let fake = rolling(2, 2).await;
    let of = Arc::clone(&fake);
    let store = fake.store().with_status(move || {
        let (path, _) = set(2);
        let mut object = of.get(&path).unwrap();
        object["status"]["readyReplicas"] = json!(1);
        of.put(&path, object);
        async { Some(status_of(1, true)) }
    });
    store.complete().await.unwrap();
    assert_eq!(memory(&fake, 2), "2Gi");
    assert_eq!(fake.0.lock().conflicts, [set(2).0]);
}

#[tokio::test]
async fn without_an_answer_of_the_cluster_only_a_single_pod_is_changed() {
    let fake = rolling(2, 2).await;
    assert_eq!(fake.store().complete().await.unwrap().len(), 1);
    assert_eq!(memory(&fake, 2), "2Gi");
    // The rest of the partition does not wait.
    let service = fake.get(&service(2).0).unwrap();
    assert_eq!(service["spec"]["memory"], "3Gi");

    let (path, _) = set(2);
    let mut single = fake.get(&path).unwrap();
    single["spec"]["replicas"] = json!(1);
    fake.put(&path, single);
    assert_eq!(fake.store().complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(&fake, 2), "3Gi");
}

/// A pod that has the keys may just not be ready, such as a master that could not renew its lease for a
/// moment. Pods that never get ready have none, and their template must be corrected.
#[tokio::test(start_paused = true)]
async fn a_change_waits_for_a_while_when_no_pod_is_ready() {
    let fake = rolling(2, 0).await;
    let store = fake.store();
    for _ in 0..11 {
        assert_eq!(store.complete().await.unwrap().len(), 1);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    assert_eq!(memory(&fake, 2), "2Gi");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(&fake, 2), "3Gi");
}

/// Says that so many pods of partition 2 are ready, and all of the newest template.
fn ready(fake: &Fake, ready: u32) {
    let (path, _) = set(2);
    let mut object = fake.get(&path).unwrap();
    object["status"] = json!({"replicas": 2, "updatedReplicas": 2, "readyReplicas": ready});
    fake.put(&path, object);
}

/// No pod is ready from now on, and a change to 4Gi waits for a whole 60 s, whatever was before.
async fn waits_anew(fake: &Fake, store: &KubePartitionStore, before: &str) {
    ready(fake, 0);
    upgrade(fake, "4Gi");
    for _ in 0..12 {
        let said = store.complete().await.unwrap();
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("StatefulSet rel-p2 yet"), "{said:?}");
        assert_eq!(memory(fake, 2), before);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(fake, 2), "4Gi");
}

/// The wait for one change does not count for the next, which may come while a replica is about to lead.
#[tokio::test(start_paused = true)]
async fn each_change_waits_anew_when_no_pod_is_ready() {
    let fake = rolling(2, 0).await;
    let store = fake.store();
    assert_eq!(store.complete().await.unwrap().len(), 1);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    assert_eq!(memory(&fake, 2), "3Gi");

    ready(&fake, 2);
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    tokio::time::sleep(Duration::from_secs(60)).await;
    waits_anew(&fake, &store, "3Gi").await;
}

/// The next change comes right after the one that was let through, with no look in between.
#[tokio::test(start_paused = true)]
async fn a_change_right_after_the_one_before_waits_anew() {
    let fake = rolling(2, 0).await;
    let store = fake.store();
    assert_eq!(store.complete().await.unwrap().len(), 1);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    waits_anew(&fake, &store, "3Gi").await;
}

#[tokio::test(start_paused = true)]
async fn a_change_that_was_taken_back_does_not_shorten_the_wait_of_the_next() {
    let fake = rolling(2, 0).await;
    let store = fake.store();
    assert_eq!(store.complete().await.unwrap().len(), 1);
    upgrade(&fake, "2Gi");
    assert_eq!(store.complete().await.unwrap(), [""; 0]);
    tokio::time::sleep(Duration::from_secs(60)).await;
    waits_anew(&fake, &store, "2Gi").await;
}

/// It must be an error like any other template that is not valid, not a panic, which ends the controller.
#[tokio::test]
async fn a_template_whose_annotations_are_no_object_is_an_error() {
    let fake = grown(2, 3).await;
    let mut broken = template_with("2Gi", 1);
    broken["data"]["statefulset"] =
        json!(r#"{"metadata":{"name":"rel-p__PARTITION__","annotations":"x"}}"#);
    fake.put(TEMPLATE, broken);
    let store = fake.store();
    let look = tokio::spawn(async move { store.complete().await });
    let error = look.await.expect("the controller panics").unwrap_err();
    assert!(error.0.contains("is not valid"), "{error}");
}
