//! A cluster grows by itself (`run_controller`), with pods in one process: the test starts the pods of
//! a partition when the store says that there is to be one more.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rations_server::pb::{self, admin_client::AdminClient};
use rations_server::reserved::HASHES;
use rations_server::{
    run_controller, GrowConfig, MemoryPartitionStore, MemoryProbe, MemoryUsage, Node,
    PartitionStore, PartitionStoreError, Partitions,
};
use tokio::sync::Barrier;
use tokio::task::JoinHandle;
use tonic::transport::Endpoint;

mod support;

use support::growing::{field, wait_until, Growing, OfNode, Records, LIMIT, RECORD};

/// How long a partition has to be nearly full here. The guard closes above 750 records, so nearly
/// full is above 525.
const HOLD: Duration = Duration::from_secs(2);

fn endpoint<P>(cluster: &Growing<P>) -> Endpoint {
    Endpoint::from_shared(format!("http://{}", cluster.pods[0].grpc)).unwrap()
}

fn control<P>(
    cluster: &Growing<P>,
    store: Arc<dyn PartitionStore>,
    max_partitions: u32,
) -> JoinHandle<()> {
    let config = GrowConfig {
        hold: HOLD,
        ..GrowConfig::new(max_partitions)
    };
    tokio::spawn(run_controller(endpoint(cluster), store, config))
}

async fn partitions<P>(cluster: &Growing<P>) -> Vec<pb::PartitionStatus> {
    let mut admin = AdminClient::connect(endpoint(cluster)).await.unwrap();
    let status = admin.cluster_status(pb::ClusterStatusRequest::default());
    status.await.unwrap().into_inner().partitions
}

async fn wanted(store: &dyn PartitionStore) -> u32 {
    store.read().await.unwrap().wanted
}

/// Waits until there are to be `count` partitions.
async fn wants(store: &dyn PartitionStore, count: u32) {
    let deadline = Instant::now() + LIMIT;
    while wanted(store).await != count {
        assert!(Instant::now() < deadline, "no partition is added");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until all `count` partitions have slots and none has something left to delete.
async fn at_rest<P>(cluster: &Growing<P>, count: usize) {
    let deadline = Instant::now() + LIMIT;
    loop {
        let now = partitions(cluster).await;
        let rests = |p: &pb::PartitionStatus| p.slots > 0 && p.split.is_none() && !p.cleaning;
        if now.len() == count && now.iter().all(rests) {
            return;
        }
        assert!(Instant::now() < deadline, "the split does not end: {now:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_cluster_grows_by_itself() {
    let mut cluster = <Growing>::reserve(1, 1, 3).await;
    let store = Arc::new(MemoryPartitionStore::new(1));
    let controller = control(&cluster, store.clone(), 3);
    let mut keys = cluster.fill(0, 700).await;
    wants(&*store, 2).await;
    cluster.start_next().await;
    at_rest(&cluster, 2).await;

    // Both fill up again; one of them stays nearly full at the end.
    for partition in 0..2 {
        keys.extend(cluster.fill(partition, 650).await);
    }
    keys.sort();
    keys.dedup();
    wants(&*store, 3).await;
    cluster.start_next().await;
    at_rest(&cluster, 3).await;
    let until = Instant::now() + 3 * HOLD;
    while Instant::now() < until {
        assert_eq!(wanted(&*store).await, 3);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let full = |p: &pb::PartitionStatus| {
        (p.memory_used_bytes - p.memory_log_bytes) * 10 > p.memory_guard_bytes * 7
    };
    assert!(partitions(&cluster).await.iter().any(full));
    assert!(!controller.is_finished());

    wait_until("the records to go", || {
        cluster.stored().iter().sum::<u64>() == keys.len() as u64
    })
    .await;
    let mut client = support::typed(&cluster.pods[2]).await;
    let pattern = "*".to_owned();
    let listed = client.list_keys(pb::ListKeysRequest { pattern }).await;
    let mut listed = listed.unwrap().into_inner().keys;
    listed.sort();
    assert_eq!(listed, keys);
    controller.abort();
}

/// What one of two controllers sees of their store. Both have to want one more before either is
/// answered.
struct Shared {
    held: Arc<MemoryPartitionStore>,
    both: Arc<Barrier>,
    reads: AtomicUsize,
    /// Whether each of its writes was done.
    writes: Mutex<Vec<bool>>,
}

#[tonic::async_trait]
impl PartitionStore for Shared {
    async fn read(&self) -> Result<Partitions, PartitionStoreError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.held.read().await
    }

    async fn replace(
        &self,
        read: &Partitions,
        next: &Partitions,
    ) -> Result<bool, PartitionStoreError> {
        self.both.wait().await;
        let written = self.held.replace(read, next).await?;
        self.writes.lock().push(written);
        Ok(written)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_controllers_add_one_partition() {
    let cluster = <Growing>::reserve(1, 1, 1).await;
    cluster.fill(0, 700).await;
    let held = Arc::new(MemoryPartitionStore::new(1));
    let both = Arc::new(Barrier::new(2));
    let stores = [(); 2].map(|()| {
        Arc::new(Shared {
            held: held.clone(),
            both: both.clone(),
            reads: AtomicUsize::new(0),
            writes: Mutex::default(),
        })
    });
    let controllers = stores.clone().map(|store| control(&cluster, store, 5));
    let writes = || {
        let mut all: Vec<bool> = stores
            .iter()
            .flat_map(|s| s.writes.lock().clone())
            .collect();
        all.sort_unstable();
        all
    };
    wait_until("both to add one", || writes().len() == 2).await;
    assert_eq!(writes(), [false, true]);

    let reads = || stores.each_ref().map(|s| s.reads.load(Ordering::SeqCst));
    let before = reads();
    tokio::time::sleep(3 * HOLD).await;
    for (before, after) in before.into_iter().zip(reads()) {
        assert!(after > before + 3, "it does not look any more");
    }
    assert_eq!(writes().len(), 2);
    assert_eq!(wanted(&*held).await, 2);
    assert_eq!(partitions(&cluster).await.len(), 1);
    controllers.iter().for_each(JoinHandle::abort);
}

/// The key of the record that counts as much as a partition that is nearly full.
const HEAVY: &str = "heavy";

/// Counts as [`Records`] does, and [`HEAVY`] as `MORE` more. A pod needs as much as `EMPTY` of them
/// without any.
#[derive(Clone, Debug, Default)]
struct WithHeavy<const MORE: u64 = 600, const EMPTY: u64 = 0>(Records, Arc<OnceLock<Weak<Node>>>);

impl<const MORE: u64, const EMPTY: u64> MemoryProbe for WithHeavy<MORE, EMPTY> {
    fn usage(&self) -> MemoryUsage {
        let mut usage = self.0.usage();
        usage.live_bytes += EMPTY * RECORD;
        let node = self.1.get().and_then(Weak::upgrade);
        let hashes = node.and_then(|node| node.database().collection(HASHES).ok());
        if hashes.is_some_and(|hashes| hashes.get(HEAVY).is_some()) {
            usage.live_bytes += MORE * RECORD;
        }
        usage
    }
}

impl<const MORE: u64, const EMPTY: u64> OfNode for WithHeavy<MORE, EMPTY> {
    fn watch(&self, node: Weak<Node>) {
        self.0.watch(node.clone());
        self.1.set(node).unwrap();
    }
}

/// Stores it. It is the largest one, so its slot stays when the partition is split.
async fn store_heavy<P>(cluster: &Growing<P>) {
    let heavy = pb::HashSetRequest {
        key: HEAVY.into(),
        fields: vec![field("n", "x".repeat(100_000))],
    };
    let mut client = support::typed(&cluster.pods[0]).await;
    client.hash_set(heavy).await.unwrap();
}

/// With the default time there are 5 s between two looks, and a split may begin and end between them.
/// If nobody had seen what the new pod needs without records, it would count as half full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_partition_is_seen_before_its_split_begins() {
    let mut cluster = Growing::<WithHeavy<250, 400>>::reserve(1, 1, 1).await;
    cluster.fill(0, 20).await;
    store_heavy(&cluster).await;
    let store = Arc::new(MemoryPartitionStore::new(2));
    let config = GrowConfig::new(5);
    let controller = tokio::spawn(run_controller(endpoint(&cluster), store.clone(), config));
    // The first look is over, and the next one far away.
    tokio::time::sleep(Duration::from_millis(500)).await;
    cluster.start_next().await;
    at_rest(&cluster, 2).await;
    let deadline = Instant::now() + LIMIT;
    while store.read().await.unwrap().verdicts.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the split counts as one that helped"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    controller.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_loop_remembers_a_split_that_did_not_help() {
    let mut cluster = Growing::<WithHeavy>::reserve(1, 1, 1).await;
    cluster.fill(0, 50).await;
    store_heavy(&cluster).await;

    let store = Arc::new(MemoryPartitionStore::new(1));
    let first = control(&cluster, store.clone(), 5);
    wants(&*store, 2).await;
    cluster.start_next().await;
    let deadline = Instant::now() + LIMIT;
    let judged = loop {
        let held = store.read().await.unwrap();
        if !held.verdicts.is_empty() {
            break held;
        }
        assert!(Instant::now() < deadline, "the split is not judged");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(judged.wanted, 2);
    let slots = judged.verdicts.iter().map(|(p, v)| (*p, v.slots));
    assert_eq!(slots.collect::<Vec<_>>(), [(0, 2520)]);
    first.abort();
    let _ = first.await;

    let second = control(&cluster, store.clone(), 5);
    let until = Instant::now() + 4 * HOLD;
    while Instant::now() < until {
        assert_eq!(store.read().await.unwrap(), judged);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!second.is_finished());
    second.abort();
    // It is only what was remembered that holds it back.
    let forgets = Arc::new(MemoryPartitionStore::new(2));
    let third = control(&cluster, forgets.clone(), 5);
    wants(&*forgets, 3).await;
    third.abort();
}

/// Stands between a controller and a pod, and counts how often the pod is asked: each look connects anew.
async fn counting(pod: std::net::SocketAddr) -> (Endpoint, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut to = tokio::net::TcpStream::connect(pod).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
            });
        }
    });
    (Endpoint::from_shared(address).unwrap(), asked)
}

/// The pods of partition 1 do not come for a while. Until then the controller asks four times a second and
/// adds nothing, though partition 0 is full; once partition 1 has its slots it asks every 5 s again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cluster_is_asked_often_only_while_a_partition_waits_for_slots() {
    let mut cluster = <Growing>::reserve(1, 1, 1).await;
    cluster.fill(0, 700).await;
    let (pods, asked) = counting(cluster.pods[0].grpc).await;
    let store = Arc::new(MemoryPartitionStore::new(2));
    let controller = tokio::spawn(run_controller(pods, store.clone(), GrowConfig::new(5)));

    tokio::time::sleep(Duration::from_secs(7)).await;
    let often = asked.load(Ordering::SeqCst);
    assert!((8..=30).contains(&often), "asked {often} times in 7 s");
    assert_eq!(wanted(&*store).await, 2);

    cluster.start_next().await;
    at_rest(&cluster, 2).await;
    // The pause that is under way, and one status.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = asked.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(8)).await;
    let seldom = asked.load(Ordering::SeqCst) - before;
    assert!((1..=2).contains(&seldom), "asked {seldom} times in 8 s");
    assert!(!controller.is_finished());
    controller.abort();
}
