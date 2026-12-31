//! A pod whose build lacks the analyzer of an index, with a good index beside it: what it holds and
//! serves meanwhile, and how it goes on once a build with the analyzer takes its place.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use object_store::{ObjectStoreExt, PutPayload};
use rations::analyzer::Features;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations_server::pb;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::sink::{encode_segment, Layout, SinkConfig};
use rations_server::{
    follow_master, restore_database, run_election, serve, ElectionConfig, History, Holder, Intent,
    LeaderElector, MemoryElector, Node,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::Code;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

const BIG_BUFFER: usize = 64 << 20;

fn config(features: Features, log_buffer_bytes: usize) -> Config {
    Config {
        log_enabled: true,
        log_buffer_bytes,
        features,
        ..Config::default()
    }
}

/// A pod; its tasks end with it.
struct Pod {
    node: Arc<Node>,
    addr: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Pod {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

impl Pod {
    async fn start(node: Node) -> Pod {
        let node = Arc::new(node);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = Arc::clone(&node);
        let mut tasks = vec![tokio::spawn(async move {
            serve(serving, listener, std::future::pending())
                .await
                .unwrap();
        })];
        if node.is_replica() {
            tasks.push(tokio::spawn(follow_master(Arc::clone(&node))));
        }
        Pod { node, addr, tasks }
    }

    async fn master(log_buffer_bytes: usize) -> Pod {
        let db = Database::new(config(Features::default(), log_buffer_bytes));
        Pod::start(Node::new(db, "master")).await
    }

    /// A replica that keeps its snapshots in `dir`.
    async fn replica(master: &Pod, features: Features, dir: &Path) -> Pod {
        let history = History::default();
        let db = Database::open(Config {
            snapshot_dir: Some(dir.to_path_buf()),
            snapshot_interval: None,
            snapshot_tag: Some(history.tag()),
            keep_due: true,
            ..config(features, BIG_BUFFER)
        });
        let node = Node::replica(db.unwrap(), "replica", master.addr.to_string());
        Pod::start(node.with_history(history)).await
    }

    async fn client(&self) -> RationsClient<Channel> {
        RationsClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    /// The health service follows the state of the node after a moment.
    async fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.is_ready().await {
            assert!(Instant::now() < deadline, "the pod is not ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_not_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.is_ready().await {
            assert!(Instant::now() < deadline, "the pod is still ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn is_ready(&self) -> bool {
        let channel = Channel::from_shared(format!("http://{}", self.addr)).unwrap();
        let mut health = HealthClient::new(channel.connect().await.unwrap());
        let asked = HealthCheckRequest {
            service: String::new(),
        };
        let status = health.check(asked).await.unwrap().into_inner().status;
        status == ServingStatus::Serving as i32
    }

    /// The number of records in the collection `name`, `None` if there is none.
    fn records(&self, name: &str) -> Option<usize> {
        self.node.database().collection(name).ok().map(|c| c.len())
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_caught_up(master: &Pod, replica: &Pod) {
    wait_until("the replica to catch up", || {
        replica.node.applied_lsn() == master.node.database().latest_lsn()
            && replica.node.is_synced()
    })
    .await;
}

async fn wait_refused(replica: &Pod, index: &str) {
    wait_until("the refusal", || {
        !replica.node.replication_note().is_empty()
    })
    .await;
    let note = replica.node.replication_note();
    for part in [&format!("{index:?}"), "\"chinese\"", "not in this build"] {
        assert!(note.contains(part), "{part} is not in: {note}");
    }
}

fn field(name: &str, analyzer: Option<&str>) -> pb::IndexField {
    pb::IndexField {
        name: name.to_owned(),
        r#type: pb::IndexFieldType::Text.into(),
        analyzer: analyzer.map(str::to_owned),
        ..Default::default()
    }
}

async fn create(pod: &Pod, name: &str, field: pb::IndexField) {
    let index = pb::CreateIndexRequest {
        name: name.to_owned(),
        prefixes: vec![format!("{name}:")],
        fields: vec![field],
        ..Default::default()
    };
    pod.client().await.create_index(index).await.unwrap();
}

async fn put(pod: &Pod, index: &str, range: std::ops::Range<u32>) {
    let mut client = pod.client().await;
    for n in range {
        let field = |name: &str, value: &str| pb::Field {
            name: name.to_owned(),
            value: value.as_bytes().to_vec(),
        };
        let hash = pb::HashSetRequest {
            key: format!("{index}:{n}"),
            fields: vec![field("t", "清华大学图书馆"), field("x", "word")],
        };
        client.hash_set(hash).await.unwrap();
    }
}

async fn alter(pod: &Pod, index: &str) {
    let alter = pb::AlterIndexRequest {
        name: index.to_owned(),
        add_fields: vec![field("t", Some("chinese"))],
    };
    pod.client().await.alter_index(alter).await.unwrap();
}

async fn total(pod: &Pod, index: &str, query: &str) -> Result<u64, tonic::Status> {
    let search = pb::SearchRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        ..Default::default()
    };
    let answer = pod.client().await.search(search).await?;
    Ok(answer.into_inner().total)
}

/// An engine over a copy of `db`.
fn engine_of(db: &Database) -> Rations {
    let mut bytes = Vec::new();
    db.snapshot_to(&mut bytes).unwrap();
    let copy = Database::new(config(Features::default(), BIG_BUFFER));
    copy.restore_bytes(&bytes, &[]).unwrap();
    Rations::over(copy)
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-missing-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// A replica stops at a new Chinese index and keeps the good one; a pod with the analyzer that starts
/// from its snapshot goes on in the log, without a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_stopped_at_a_new_index_goes_on_with_the_analyzer() {
    let dir = scratch("create");
    let master = Pod::master(BIG_BUFFER).await;
    create(&master, "good", field("x", None)).await;
    put(&master, "good", 0..20).await;
    let without = Pod::replica(&master, Features::none(), &dir).await;
    wait_caught_up(&master, &without).await;
    without.wait_ready().await;

    put(&master, "zh", 0..5).await;
    create(&master, "zh", field("t", Some("chinese"))).await;
    put(&master, "good", 20..30).await;
    wait_refused(&without, "zh").await;
    without.wait_not_ready().await;
    assert_eq!(without.records("good"), Some(20));
    assert_eq!(without.records("zh"), None);
    // The master and the good index go on.
    assert_eq!(total(&master, "good", "word").await.unwrap(), 30);
    assert_eq!(total(&master, "zh", "大学").await.unwrap(), 5);

    // Started again as it was, it opens its snapshot and stops at the same place.
    without.node.database().snapshot().unwrap();
    drop(without);
    let without = Pod::replica(&master, Features::none(), &dir).await;
    wait_refused(&without, "zh").await;
    assert_eq!(without.records("good"), Some(20));
    without.node.database().snapshot().unwrap();
    drop(without);

    let with = Pod::replica(&master, Features::default(), &dir).await;
    wait_caught_up(&master, &with).await;
    assert_eq!(with.node.full_syncs(), 0);
    assert_eq!(with.records("good"), Some(30));
    assert_eq!(with.records("zh"), Some(5));
    let engine = engine_of(with.node.database());
    let page = engine.search("zh", "大学", &SearchOptions::new()).unwrap();
    assert_eq!(page.total, 5);
    drop(with);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A good index gets a Chinese field: a replica without the analyzer keeps the index as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_stops_at_an_altered_index_keeps_its_records() {
    let dir = scratch("alter");
    let master = Pod::master(BIG_BUFFER).await;
    create(&master, "shop", field("x", None)).await;
    put(&master, "shop", 0..20).await;
    let without = Pod::replica(&master, Features::none(), &dir).await;
    wait_caught_up(&master, &without).await;
    assert_eq!(without.records("shop"), Some(20));

    alter(&master, "shop").await;
    wait_refused(&without, "shop").await;
    let kept = without.records("shop");
    drop(without);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(kept, Some(20), "the records of the index from before");
}

/// The same alter, and then a pod with the analyzer from the snapshot of the one that stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_stopped_at_an_altered_index_goes_on_with_the_analyzer() {
    let dir = scratch("altered");
    let master = Pod::master(BIG_BUFFER).await;
    create(&master, "good", field("x", None)).await;
    create(&master, "shop", field("x", None)).await;
    put(&master, "good", 0..10).await;
    put(&master, "shop", 0..20).await;
    let without = Pod::replica(&master, Features::none(), &dir).await;
    wait_caught_up(&master, &without).await;
    alter(&master, "shop").await;
    put(&master, "shop", 20..25).await;
    wait_refused(&without, "shop").await;
    without.wait_not_ready().await;
    assert!(!without.node.is_eligible());
    assert_eq!(without.records("good"), Some(10));
    without.node.database().snapshot().unwrap();
    drop(without);

    let with = Pod::replica(&master, Features::default(), &dir).await;
    wait_caught_up(&master, &with).await;
    with.wait_ready().await;
    assert_eq!(with.node.full_syncs(), 0);
    assert_eq!(with.records("shop"), Some(25));
    assert_eq!(with.records("good"), Some(10));
    drop(with);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A pod that was refused a copy holds parts of one while it tries: it answers no read, also not of the
/// good index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_pod_answers_no_read() {
    let dir = scratch("serves");
    // The buffer has rolled over, so the replica is sent a copy each time.
    let master = Pod::master(4096).await;
    create(&master, "good", field("x", None)).await;
    create(&master, "zh", field("t", Some("chinese"))).await;
    put(&master, "good", 0..100).await;
    put(&master, "zh", 0..100).await;
    assert!(master.node.database().log_from(1).is_none());
    let without = Pod::replica(&master, Features::none(), &dir).await;
    let url = format!("http://{}", without.addr);
    let mut data = DataClient::connect(url).await.unwrap();
    let mut read = async |collection: &str| {
        let count = pb::CountRequest {
            collection: collection.to_owned(),
            read_preference: pb::ReadPreference::ReplicaOk.into(),
            ..Default::default()
        };
        data.count(count).await.map_err(|status| status.code())
    };
    wait_refused(&without, "zh").await;
    let end = Instant::now() + Duration::from_secs(2);
    while Instant::now() < end {
        for index in ["good", "zh"] {
            assert_eq!(read(index).await.unwrap_err(), Code::Unavailable, "{index}");
        }
        assert!(!without.is_ready().await);
        assert_eq!(without.node.full_syncs(), 0);
    }
    drop(without);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every pod is lost, and there is no S3. The first one back lacks the analyzer and had stopped at an
/// altered index: the records of that index are not lost with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pod_that_stopped_at_an_altered_index_does_not_lead_without_its_records() {
    let dir = scratch("leads");
    let master = Pod::master(BIG_BUFFER).await;
    create(&master, "shop", field("x", None)).await;
    put(&master, "shop", 0..20).await;
    let without = Pod::replica(&master, Features::none(), &dir).await;
    wait_caught_up(&master, &without).await;
    alter(&master, "shop").await;
    wait_refused(&without, "shop").await;
    without.node.database().snapshot().unwrap();
    drop(without);
    drop(master);

    // The partition had a master, which is gone for good.
    let lease = MemoryElector::new(Duration::from_millis(500));
    let gone = Holder::new("gone", "");
    lease.try_lead(&gone, Intent::Initial).await.unwrap();
    let history = History::default();
    let db = Database::open(Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        snapshot_tag: Some(history.tag()),
        keep_due: true,
        ..config(Features::none(), BIG_BUFFER)
    });
    let node = Arc::new(Node::elected(db.unwrap(), "without").with_history(history));
    let election = tokio::spawn(run_election(
        Arc::clone(&node),
        Arc::clone(&lease) as _,
        Holder::new("without", "127.0.0.1:1"),
        ElectionConfig {
            lease_duration: Duration::from_millis(500),
            renew_interval: Duration::from_millis(50),
            orphan_restore_after: Duration::from_millis(500),
        },
    ));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let leads = node.is_master();
    let records = node.database().collection("shop").map(|c| c.len()).ok();
    election.abort();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        !leads || records == Some(20),
        "it leads with {records:?} of 20 records"
    );
}

/// The store after each step of an index's life, with the newest snapshot damaged or not: a build
/// without the analyzer restores exactly when the data it would use has no Chinese index, and
/// never falls back past one that has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_meets_the_index_wherever_it_is() {
    let plain = |name: &str| {
        let index = IndexDefinition::new(name).prefix(&format!("{name}:"));
        index.field(IndexField::text("x"))
    };
    let chinese = || IndexField::text("t").analyzer("chinese");
    // The step at which each snapshot is taken, and the ones that are damaged.
    for (snapshots, damaged, restores) in [
        // Steps: 0 good, 1 zh made, 2 zh dropped, 3 good altered, 4 good dropped.
        (vec![0], vec![], false),
        (vec![0, 1], vec![], false),
        (vec![0, 1], vec![1], false),
        (vec![1, 2], vec![2], false),
        (vec![0, 4], vec![], true),
        (vec![1, 3, 4], vec![], true),
        (vec![1, 3, 4], vec![4], false),
        (vec![0, 3, 4], vec![3, 4], false),
    ] {
        let case = format!("{snapshots:?} without {damaged:?}");
        let store = InMemory::new();
        let layout = Layout::new(&SinkConfig {
            cluster: "c".into(),
            ..SinkConfig::default()
        });
        let source = Rations::over(Database::new(config(Features::default(), BIG_BUFFER)));
        let mut shipped = 0;
        for step in 0..5 {
            match step {
                0 => source.create_index(&plain("good")),
                1 => source.create_index(&plain("zh").field(chinese())),
                2 => source.drop_index("zh", false),
                3 => source.alter_index("good", &[chinese()]),
                _ => source.drop_index("good", false),
            }
            .unwrap();
            for name in ["good", "zh"] {
                let key = format!("{name}:{step}");
                source
                    .hash_set(&key, &[("t", "大学".as_bytes()), ("x", b"word")])
                    .unwrap();
            }
            let latest = source.db().latest_lsn();
            let entries = source.db().log_from(shipped + 1).unwrap();
            let segment = encode_segment(&entries);
            let path = layout.segment(shipped + 1, latest);
            store.put(&path, segment.into()).await.unwrap();
            shipped = latest;
            if snapshots.contains(&step) {
                let mut bytes = Vec::new();
                source.db().snapshot_to(&mut bytes).unwrap();
                if damaged.contains(&step) {
                    let middle = bytes.len() / 2;
                    bytes[middle] ^= 0xff;
                }
                let bytes = PutPayload::from(bytes);
                store.put(&layout.snapshot(latest), bytes).await.unwrap();
            }
        }
        let node = |features| {
            let db = Database::new(config(features, BIG_BUFFER));
            Arc::new(Node::new(db, "restoring"))
        };
        let without = node(Features::none());
        let result = restore_database(&without, &store, &layout).await;
        match result {
            Ok(report) => {
                assert!(restores, "{case}: {report:?}");
                assert_eq!(report.last_lsn, shipped, "{case}");
            }
            Err(e) => {
                assert!(!restores, "{case}: {e}");
                assert!(e.to_string().contains("not in this build"), "{case}: {e}");
                let left = without.database().list_collections();
                assert!(left.is_empty(), "{case}: {left:?}");
            }
        }
        // The pod with the analyzer has all of it, whichever snapshot it starts from.
        let with = node(Features::default());
        let report = restore_database(&with, &store, &layout).await.unwrap();
        assert_eq!(report.last_lsn, shipped, "{case}");
        let restored = engine_of(with.database());
        for n in 0..5 {
            for name in ["good", "zh"] {
                let key = format!("{name}:{n}");
                assert!(
                    restored.hash_get(&key, "x").unwrap().is_some(),
                    "{case}: {key}"
                );
            }
        }
    }
}
