//! The slot table that the pods of a cluster share: the store in memory and the one on a
//! Kubernetes `ConfigMap`, against a fake Kubernetes API that refuses a write on top of a stale
//! `resourceVersion` with `409 Conflict` and answers a watch when the object changes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{Method, Request, Response, StatusCode};
use k8s_openapi::serde_json::{from_slice, json, Value};
use kube::client::Body;
use kube::Client;
use parking_lot::Mutex;
use rations::db::{Config, Database};
use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::{
    follow_table, join_cluster, serve, KubeSlotStore, MemorySlotStore, Node, Replaced, Router,
    RouterConfig, SlotStore, SlotTable, SLOTS,
};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower_test::mock;

const NAMESPACE: &str = "prod";
const NAME: &str = "rations-slots";

type Edit = Box<dyn FnOnce(&mut Option<Value>) + Send>;

/// What the fake API server holds and has seen.
#[derive(Default)]
struct State {
    object: Option<Value>,
    /// Applied to the object just before the next write, as if another pod had written.
    before_next_write: Option<Edit>,
    /// Every request fails.
    away: bool,
    /// The next watch that sees a change answers this instead of the changed object.
    watch_answer: Option<(u16, Value)>,
    /// Reads that found no object.
    missing: u32,
    creates: u32,
    replaces: u32,
    conflicts: u32,
    watches: u32,
}

/// The fake API server. The channel says the newest `resourceVersion`.
struct Fake {
    state: Mutex<State>,
    version: watch::Sender<u64>,
}

fn status(code: u16, reason: &str) -> (u16, Value) {
    let body = json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure",
        "code": code, "reason": reason, "message": reason,
    });
    (code, body)
}

impl Fake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::default(),
            version: watch::Sender::new(0),
        })
    }

    /// Stores `object` with the next `resourceVersion`.
    fn put(&self, state: &mut State, mut object: Value) -> Value {
        let version = *self.version.borrow() + 1;
        object["metadata"]["resourceVersion"] = json!(version.to_string());
        object["metadata"]["namespace"] = json!(NAMESPACE);
        state.object = Some(object.clone());
        self.version.send_replace(version);
        object
    }

    fn handle(&self, method: &Method, path: &str, body: &[u8]) -> (u16, Value) {
        let collection = format!("/api/v1/namespaces/{NAMESPACE}/configmaps");
        let item = format!("{collection}/{NAME}");
        let mut state = self.state.lock();
        if state.away {
            return status(503, "ServiceUnavailable");
        }
        if matches!(*method, Method::POST | Method::PUT) {
            if let Some(edit) = state.before_next_write.take() {
                let mut object = state.object.take();
                edit(&mut object);
                if let Some(object) = object {
                    self.put(&mut state, object);
                }
            }
        }
        match (method.as_str(), path) {
            ("GET", p) if p == item => match &state.object {
                Some(object) => (200, object.clone()),
                None => {
                    state.missing += 1;
                    status(404, "NotFound")
                }
            },
            ("POST", p) if p == collection => {
                if state.object.is_some() {
                    state.conflicts += 1;
                    return status(409, "AlreadyExists");
                }
                state.creates += 1;
                (201, self.put(&mut state, from_slice(body).unwrap()))
            }
            ("PUT", p) if p == item => {
                let object: Value = from_slice(body).unwrap();
                let version = |o: &Value| o["metadata"]["resourceVersion"].clone();
                if state.object.as_ref().map(version) != Some(version(&object)) {
                    state.conflicts += 1;
                    return status(409, "Conflict");
                }
                state.replaces += 1;
                (200, self.put(&mut state, object))
            }
            _ => status(400, &format!("unexpected {method} {path}")),
        }
    }

    /// Answers a watch once the object is newer than `from`, or with nothing after a second.
    async fn watch(&self, query: &str) -> (u16, String) {
        // Without the selector a Role that names the one object forbids the watch.
        assert!(
            query.contains(&format!("fieldSelector=metadata.name%3D{NAME}")),
            "{query}"
        );
        let from = query
            .split('&')
            .find_map(|p| p.strip_prefix("resourceVersion="));
        let from: u64 = from.unwrap().parse().unwrap();
        self.state.lock().watches += 1;
        let mut versions = self.version.subscribe();
        let changed = versions.wait_for(|&version| version > from);
        if tokio::time::timeout(Duration::from_secs(1), changed)
            .await
            .is_err()
        {
            return (200, String::new());
        }
        let mut state = self.state.lock();
        if state.away {
            let (code, body) = status(503, "ServiceUnavailable");
            return (code, body.to_string());
        }
        if let Some((code, body)) = state.watch_answer.take() {
            return (code, format!("{body}\n"));
        }
        let event = json!({"type": "MODIFIED", "object": state.object});
        (200, format!("{event}\n"))
    }

    /// A store whose API server this is.
    fn store(self: &Arc<Self>) -> KubeSlotStore {
        let (service, mut handle) = mock::pair::<Request<Body>, Response<Body>>();
        let fake = Arc::clone(self);
        tokio::spawn(async move {
            while let Some((request, send)) = handle.next_request().await {
                let fake = Arc::clone(&fake);
                tokio::spawn(async move {
                    let (parts, body) = request.into_parts();
                    let body = body.collect_bytes().await.unwrap();
                    let query = parts.uri.query().unwrap_or_default();
                    let (code, reply) = if query.contains("watch=true") {
                        fake.watch(query).await
                    } else {
                        let (code, reply) = fake.handle(&parts.method, parts.uri.path(), &body);
                        (code, reply.to_string())
                    };
                    send.send_response(
                        Response::builder()
                            .status(StatusCode::from_u16(code).unwrap())
                            .header("content-type", "application/json")
                            .body(Body::from(reply.into_bytes()))
                            .unwrap(),
                    );
                });
            }
        });
        KubeSlotStore::new(Client::new(service, NAMESPACE), NAMESPACE, NAME)
    }
}

/// `replicas` addresses for each of `partitions` partitions.
fn layout(partitions: usize, replicas: usize) -> Vec<Vec<String>> {
    (0..partitions)
        .map(|p| (0..replicas).map(|r| format!("p{p}-{r}:1")).collect())
        .collect()
}

fn table(partitions: usize, replicas: usize) -> SlotTable {
    SlotTable::first(layout(partitions, replicas)).unwrap()
}

/// What the ConfigMap holds for `table`, as another pod would have written it.
fn data(table: &SlotTable) -> Value {
    let slots: Vec<String> = table.slots().iter().map(u32::to_string).collect();
    let pods: Vec<String> = table.pods().iter().map(|pods| pods.join(",")).collect();
    json!({
        "version": table.version().to_string(), "slots": slots.join(","), "pods": pods.join(";"),
    })
}

/// Two pods read the same version and both replace it: one wins, the other sees its table.
async fn one_of_two_writers_wins(a: Arc<dyn SlotStore>, b: Arc<dyn SlotStore>) {
    let first = table(2, 1);
    assert_eq!(a.read().await.unwrap(), None);
    assert_eq!(a.replace(None, &first).await.unwrap(), Replaced::Written);
    assert_eq!(b.read().await.unwrap(), Some(first.clone()));

    let next = [layout(2, 2), layout(2, 3)].map(|pods| first.with_pods(pods).unwrap());
    let [ours, theirs] = next.clone();
    let writers = [(Arc::clone(&a), ours), (Arc::clone(&b), theirs)]
        .map(|(store, next)| tokio::spawn(async move { store.replace(Some(1), &next).await }));
    let mut outcomes = Vec::new();
    for writer in writers {
        outcomes.push(writer.await.unwrap().unwrap());
    }
    let winner = outcomes
        .iter()
        .position(|o| *o == Replaced::Written)
        .unwrap();
    assert_eq!(outcomes[1 - winner], Replaced::Lost(next[winner].clone()));
    for store in [&a, &b] {
        assert_eq!(store.read().await.unwrap().as_ref(), Some(&next[winner]));
    }

    // A table that is no successor is refused, whatever the store holds.
    assert!(a.replace(Some(2), &first).await.is_err());
    assert_eq!(a.read().await.unwrap().as_ref(), Some(&next[winner]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_writers_with_the_same_version_in_memory() {
    let store = Arc::new(MemorySlotStore::default());
    one_of_two_writers_wins(Arc::clone(&store) as _, store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_writers_with_the_same_version_in_kubernetes() {
    let fake = Fake::new();
    one_of_two_writers_wins(Arc::new(fake.store()), Arc::new(fake.store())).await;
}

/// The other pod writes between this pod's read and its write, so the API server refuses it.
#[tokio::test]
async fn a_write_that_kubernetes_refuses_shows_the_winner() {
    let fake = Fake::new();
    let store = fake.store();
    let rival = |table: &SlotTable| {
        let data = data(table);
        let edit = move |object: &mut Option<Value>| {
            let object = object.get_or_insert_with(
                || json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": NAME}}),
            );
            object["data"] = data;
        };
        Some(Box::new(edit) as Edit)
    };
    // Both found no table.
    let first = table(1, 2);
    fake.state.lock().before_next_write = rival(&first);
    let outcome = store.replace(None, &table(1, 1)).await.unwrap();
    assert_eq!(outcome, Replaced::Lost(first.clone()));
    // Both found the first one.
    let winner = first.with_pods(layout(1, 3)).unwrap();
    fake.state.lock().before_next_write = rival(&winner);
    let ours = first.with_pods(layout(1, 1)).unwrap();
    let outcome = store.replace(Some(1), &ours).await.unwrap();
    assert_eq!(outcome, Replaced::Lost(winner.clone()));
    assert_eq!(fake.state.lock().conflicts, 2);

    // A change of something else in the object, a label for example, is no reason to lose.
    let label = |object: &mut Option<Value>| {
        object.as_mut().unwrap()["metadata"]["labels"] = json!({"team": "a"});
    };
    fake.state.lock().before_next_write = Some(Box::new(label));
    let next = winner.with_pods(layout(2, 1)).unwrap();
    let outcome = store.replace(Some(2), &next).await.unwrap();
    assert_eq!(outcome, Replaced::Written);
    assert_eq!(store.read().await.unwrap(), Some(next));
    let state = fake.state.lock();
    assert_eq!((state.conflicts, state.creates), (3, 0));
    let object = state.object.as_ref().unwrap();
    assert_eq!(object["metadata"]["labels"]["team"], "a");
}

#[tokio::test]
async fn an_empty_configmap_holds_no_table_and_a_broken_one_is_an_error() {
    let fake = Fake::new();
    let store = fake.store();
    let set = |data: Value| {
        let object = json!({
            "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": NAME}, "data": data,
        });
        fake.put(&mut fake.state.lock(), object);
    };
    set(json!({}));
    assert_eq!(store.read().await.unwrap(), None);
    let first = table(3, 2);
    assert_eq!(
        store.replace(None, &first).await.unwrap(),
        Replaced::Written
    );
    assert_eq!(store.read().await.unwrap(), Some(first.clone()));

    let good = data(&first);
    for (key, value) in [
        ("version", json!("x")),
        ("slots", json!("0,1")),
        ("pods", json!("a:1")),
        ("pods", json!("")),
    ] {
        let mut bad = good.clone();
        bad[key] = value;
        set(bad);
        let why = store.read().await.unwrap_err().to_string();
        assert!(why.contains(NAME) && why.contains("not valid"), "{why}");
        // Nor is it replaced: nobody knows what it said.
        assert!(store.replace(None, &first).await.is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_pods_that_start_together_one_writes_the_first_table() {
    let fake = Fake::new();
    let starting: Vec<_> = (0..6)
        .map(|pod| {
            let store = fake.store();
            tokio::spawn(async move { join_cluster(&store, pod % 3, &layout(3, 2)).await })
        })
        .collect();
    for pod in starting {
        assert_eq!(pod.await.unwrap().unwrap(), table(3, 2));
    }
    let state = fake.state.lock();
    assert_eq!((state.creates, state.replaces), (1, 0));
}

#[tokio::test]
async fn a_starting_pod_writes_the_addresses_that_changed() {
    let store = MemorySlotStore::default();
    let first = join_cluster(&store, 0, &layout(2, 2)).await.unwrap();
    assert_eq!((first.version(), first.slots()), (1, table(2, 1).slots()));
    // Nothing changed: nothing is written.
    let same = join_cluster(&store, 1, &layout(2, 2)).await.unwrap();
    assert_eq!(same, first);
    // More replicas, then fewer.
    for (version, replicas) in [(2, 3), (3, 1)] {
        let next = join_cluster(&store, 1, &layout(2, replicas)).await.unwrap();
        assert_eq!(next.version(), version);
        assert_eq!(next.pods(), layout(2, replicas));
        assert_eq!(next.slots(), first.slots());
        assert_eq!(store.read().await.unwrap(), Some(next));
    }
}

#[tokio::test]
async fn the_first_pod_of_a_new_partition_adds_it_without_slots() {
    let store = MemorySlotStore::default();
    let first = join_cluster(&store, 0, &layout(2, 1)).await.unwrap();
    // A pod of an old partition leaves that to a pod of the new one.
    let same = join_cluster(&store, 0, &layout(4, 1)).await.unwrap();
    assert_eq!(same, first);
    // The last of two new partitions is the first to start: there is no gap in the table.
    let grown = join_cluster(&store, 3, &layout(4, 1)).await.unwrap();
    assert_eq!((grown.version(), grown.pods()), (2, &layout(4, 1)[..]));
    assert_eq!(
        (grown.slots(), grown.holders()),
        (first.slots(), &[0, 1][..])
    );
    assert_eq!(join_cluster(&store, 2, &layout(4, 1)).await.unwrap(), grown);
    // A pod that was told of fewer partitions removes none.
    let kept = join_cluster(&store, 0, &layout(2, 1)).await.unwrap();
    assert_eq!(kept, grown);
    // A pod nobody knows the address of cannot join.
    let why = join_cluster(&store, 7, &layout(4, 1)).await.unwrap_err().0;
    assert!(why.contains("partition 7"), "{why}");
    let empty = MemorySlotStore::default();
    assert!(join_cluster(&empty, 7, &layout(4, 1)).await.is_err());
    assert!(join_cluster(&empty, 0, &[vec![]]).await.is_err());
    assert_eq!(empty.read().await.unwrap(), None);
}

async fn wait_for(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !done() {
        assert!(Instant::now() < deadline, "{what}: not within {limit:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn without_the_api_a_pod_does_not_start_and_a_running_one_keeps_its_table() {
    let fake = Fake::new();
    fake.state.lock().away = true;
    let store = fake.store();
    let starting = tokio::spawn(async move { join_cluster(&store, 0, &layout(2, 1)).await });
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(!starting.is_finished());
    fake.state.lock().away = false;
    let first = starting.await.unwrap().unwrap();
    assert_eq!(first, table(2, 1));

    let router = Router::new(RouterConfig::of_table(0, &first)).unwrap();
    let router = Arc::new(router);
    let following = tokio::spawn(follow_table(Arc::clone(&router), Arc::new(fake.store())));
    wait_for("a watch", Duration::from_secs(2), || {
        fake.state.lock().watches > 0
    })
    .await;
    fake.state.lock().away = true;
    let next = first.with_pods(layout(2, 2)).unwrap();
    {
        let mut state = fake.state.lock();
        let mut object = state.object.clone().unwrap();
        object["data"] = data(&next);
        fake.put(&mut state, object);
    }
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(*router.table(), first);
    assert!(!following.is_finished());
    // The API is back, and so is the pod up to date.
    fake.state.lock().away = false;
    wait_for("the new table", Duration::from_secs(2), || {
        *router.table() == next
    })
    .await;
    following.abort();
}

/// A watch that started too far back ends with 410, in the stream or as the reply, and one on a
/// deleted object with that event: each time the pod reads the object again.
#[tokio::test]
async fn a_pod_reads_the_table_again_when_its_watch_is_of_no_use() {
    let fake = Fake::new();
    let mut table = join_cluster(&fake.store(), 0, &layout(2, 1)).await.unwrap();
    let router = Arc::new(Router::new(RouterConfig::of_table(0, &table)).unwrap());
    let following = tokio::spawn(follow_table(Arc::clone(&router), Arc::new(fake.store())));
    let (_, gone) = status(410, "Expired");
    let limit = Duration::from_secs(2);
    for (case, answer, deleted) in [
        (
            "ERROR event",
            (200, json!({"type": "ERROR", "object": gone.clone()})),
            false,
        ),
        ("HTTP 410", (410, gone.clone()), false),
        ("DELETED event", (200, json!({"type": "DELETED"})), true),
    ] {
        // A watch that has just started is open when the object changes.
        let watches = fake.state.lock().watches;
        wait_for("a new watch", limit * 2, || {
            fake.state.lock().watches > watches
        })
        .await;
        let next = table.with_pods(layout(2, table.version() as usize + 1));
        let next = next.unwrap();
        let mut object = fake.state.lock().object.clone().unwrap();
        if deleted {
            {
                let mut state = fake.state.lock();
                let (code, mut event) = answer;
                event["object"] = json!(state.object.take());
                state.watch_answer = Some((code, event));
                state.missing = 0;
                fake.version.send_modify(|version| *version += 1);
            }
            wait_for("a read without an object", limit, || {
                fake.state.lock().missing > 0
            })
            .await;
            assert_eq!(*router.table(), table, "{case}");
            object["data"] = data(&next);
            fake.put(&mut fake.state.lock(), object);
        } else {
            let mut state = fake.state.lock();
            state.watch_answer = Some(answer);
            object["data"] = data(&next);
            fake.put(&mut state, object);
        }
        wait_for(case, limit, || *router.table() == next).await;
        assert!(fake.state.lock().watch_answer.is_none(), "{case}: not sent");
        table = next;
    }
    following.abort();
}

struct Running {
    node: Arc<Node>,
    router: Arc<Router>,
}

/// A pod that serves one partition as its only master and follows the table in `store`.
async fn start(listener: TcpListener, partition: u32, store: Arc<dyn SlotStore>) -> Running {
    let table = store.read().await.unwrap().unwrap();
    let router = Arc::new(Router::new(RouterConfig::of_table(partition, &table)).unwrap());
    tokio::spawn(follow_table(Arc::clone(&router), store));
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let node = Node::new(db, format!("p{partition}")).with_router(Arc::clone(&router));
    let node = Arc::new(node);
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    Running { node, router }
}

/// Three running pods, one of a partition without a slot, use a table that moves every slot, and
/// answer by it.
async fn every_pod_uses_the_new_table(stores: Vec<Arc<dyn SlotStore>>) {
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addresses: Vec<String> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect();
    let pods: Vec<Vec<String>> = addresses.iter().map(|a| vec![a.clone()]).collect();
    // As after `partitions` went from 2 to 3.
    let first = SlotTable::first(pods[..2].to_vec()).unwrap();
    let store = Arc::clone(&stores[0]);
    store.replace(None, &first).await.unwrap();
    let grown = join_cluster(store.as_ref(), 2, &pods).await.unwrap();
    let mut nodes = Vec::new();
    for (partition, (listener, store)) in listeners.into_iter().zip(stores).enumerate() {
        nodes.push(start(listener, partition as u32, store).await);
    }
    let mut clients = Vec::new();
    for address in &addresses {
        let client = RationsClient::connect(format!("http://{address}")).await;
        clients.push(client.unwrap());
    }

    // The empty partition gets no key, and its pod knows what the others know.
    let index = pb::CreateIndexRequest {
        name: "docs".into(),
        prefixes: vec!["d:".into()],
        fields: vec![pb::IndexField {
            name: "tag".into(),
            r#type: pb::IndexFieldType::Tag as i32,
            ..Default::default()
        }],
        ..Default::default()
    };
    clients[2].create_index(index).await.unwrap();
    let alias = pb::AliasRequest {
        alias: "current".into(),
        index: "docs".into(),
    };
    clients[2].add_alias(alias).await.unwrap();
    let write = |key: String| pb::HashSetRequest {
        key,
        fields: vec![pb::Field {
            name: "tag".into(),
            value: b"t".to_vec(),
        }],
    };
    for i in 0..30 {
        clients[i % 3]
            .hash_set(write(format!("d:{i}")))
            .await
            .unwrap();
    }
    assert!(nodes[2].node.database().list_collections().is_empty());
    let mut lists = Vec::new();
    for (client, address) in clients.iter_mut().zip(&addresses) {
        let request = pb::SearchRequest {
            index: "current".into(),
            query: "*".into(),
            ..Default::default()
        };
        assert_eq!(client.search(request).await.unwrap().into_inner().total, 30);
        let admin = AdminClient::connect(format!("http://{address}")).await;
        let request = pb::ListCollectionsRequest {};
        let reply = admin.unwrap().list_collections(request).await;
        lists.push(reply.unwrap().into_inner().names);
    }
    assert!(lists.iter().all(|names| *names == ["docs"]), "{lists:?}");

    // Every slot moves to partition 1.
    let slots = vec![1; SLOTS as usize];
    let next = SlotTable::new(grown.version() + 1, slots, pods).unwrap();
    let outcome = store.replace(Some(grown.version()), &next).await.unwrap();
    assert_eq!(outcome, Replaced::Written);
    wait_for("the new table", Duration::from_secs(2), || {
        nodes.iter().all(|pod| *pod.router.table() == next)
    })
    .await;
    let before = nodes[1].node.database().collection("docs").unwrap().len();
    for i in 0..30 {
        clients[i % 3]
            .hash_set(write(format!("d:n{i}")))
            .await
            .unwrap();
    }
    let after = nodes[1].node.database().collection("docs").unwrap().len();
    assert_eq!(after - before, 30);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pods_follow_a_new_table() {
    let memory = Arc::new(MemorySlotStore::default());
    every_pod_uses_the_new_table((0..3).map(|_| Arc::clone(&memory) as _).collect()).await;
    let fake = Fake::new();
    every_pod_uses_the_new_table((0..3).map(|_| Arc::new(fake.store()) as _).collect()).await;
    assert!(fake.state.lock().watches > 0);
}
