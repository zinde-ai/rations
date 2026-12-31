//! A cluster of pods that run splits as the server does, with one pod per partition, the store that
//! they share, and a probe that counts records as memory.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rations::db::{Config, Database};
use rations_server::pb;
use rations_server::reserved::copy_mark;
use rations_server::{
    follow_table, run_splits, serve, MemoryProbe, MemorySlotStore, MemoryUsage, Node, Replaced,
    Router, RouterConfig, SlotStore, SlotStoreError, SlotTable,
};
use tokio::net::TcpListener;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};

use super::{typed, Pod};

pub const LIMIT: Duration = Duration::from_secs(60);

pub async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Listens where a killed pod did; what its runtime had goes a little later.
pub async fn bind_again(addr: std::net::SocketAddr) -> std::net::TcpListener {
    let deadline = Instant::now() + LIMIT;
    loop {
        match std::net::TcpListener::bind(addr) {
            Ok(listener) => return listener,
            Err(e) => assert!(Instant::now() < deadline, "{e}"),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A table that is about to give slots to another partition. Nothing is written until the test
/// does it, and the pod that asked waits for the answer the test gives.
pub struct Switch {
    pub read: Option<u64>,
    pub table: SlotTable,
    pub answer: oneshot::Sender<Result<Replaced, SlotStoreError>>,
}

/// The store the pods share.
#[derive(Default)]
pub struct Store {
    pub held: MemorySlotStore,
    /// Gets the changes that move slots; `None`: they are written like the others.
    pub switches: Mutex<Option<mpsc::UnboundedSender<Switch>>>,
    /// Nobody can read or write.
    pub away: AtomicBool,
    /// Every table that a pod wrote.
    pub written: Mutex<Vec<SlotTable>>,
}

impl Store {
    pub fn intercept(&self) -> mpsc::UnboundedReceiver<Switch> {
        let (sender, receiver) = mpsc::unbounded_channel();
        *self.switches.lock() = Some(sender);
        receiver
    }

    pub fn check(&self) -> Result<(), SlotStoreError> {
        match self.away.load(Ordering::SeqCst) {
            true => Err(SlotStoreError("away".into())),
            false => Ok(()),
        }
    }

    pub async fn table(&self) -> SlotTable {
        self.held.read().await.unwrap().unwrap()
    }
}

#[tonic::async_trait]
impl SlotStore for Store {
    async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
        self.check()?;
        self.held.read().await
    }

    async fn newer(&self, version: u64) -> Result<SlotTable, SlotStoreError> {
        let table = self.held.newer(version).await?;
        self.check()?;
        Ok(table)
    }

    async fn replace(
        &self,
        read: Option<u64>,
        table: &SlotTable,
    ) -> Result<Replaced, SlotStoreError> {
        self.check()?;
        let before = self.held.read().await?;
        let moves = before.is_some_and(|before| before.slots() != table.slots());
        let switches = self.switches.lock().clone().filter(|_| moves);
        let Some(switches) = switches else {
            let replaced = self.held.replace(read, table).await;
            if replaced == Ok(Replaced::Written) {
                self.written.lock().push(table.clone());
            }
            return replaced;
        };
        let (answer, answered) = oneshot::channel();
        let table = table.clone();
        let switch = Switch {
            read,
            table,
            answer,
        };
        if let Err(switch) = switches.send(switch) {
            return self.held.replace(read, &switch.0.table).await;
        }
        let gone = |_| SlotStoreError("no answer".into());
        answered.await.map_err(gone)?
    }
}

pub fn field(name: &str, value: impl ToString) -> pb::Field {
    pb::Field {
        name: name.into(),
        value: value.to_string().into_bytes(),
    }
}

/// What a record takes, as [`Records`] counts: so much that the memory decides what is split.
pub const RECORD: u64 = 100_000;
/// The limit leaves this beside the log buffer.
pub const ROOM: u64 = 3000 * RECORD;

/// Counts the records of its node as its memory.
#[derive(Clone, Debug, Default)]
pub struct Records(Arc<OnceLock<Weak<Node>>>);

impl MemoryProbe for Records {
    fn usage(&self) -> MemoryUsage {
        let Some(node) = self.0.get().and_then(Weak::upgrade) else {
            return MemoryUsage::default();
        };
        let db = node.database();
        MemoryUsage {
            live_bytes: records(db) * RECORD + db.log_memory_bytes() as u64,
            process_bytes: 0,
            limit_bytes: db.log_buffer_bytes() as u64 + ROOM,
        }
    }
}

/// How many records of its users `db` stores.
pub fn records(db: &Database) -> u64 {
    let names = db.list_collections();
    let names = names.iter().filter(|name| {
        !name.starts_with("__rations_index")
            && !name.starts_with("__rations_alias")
            && **name != copy_mark(2)
            && **name != copy_mark(3)
    });
    let stored = names.filter_map(|name| db.collection(name).ok());
    stored.map(|c| c.with_leaving().len() as u64).sum()
}

/// A cluster that runs as the server's `main` runs one, with one pod per partition: the first
/// `holders` partitions of `count` have the slots.
pub struct Growing<P = Records> {
    pub store: Arc<Store>,
    pub pods: Vec<Pod>,
    pub addrs: Vec<Vec<String>>,
    /// Of each pod, so that it can be killed.
    pub runtimes: Vec<Option<Runtime>>,
    /// The addresses of the pods that start later.
    pub reserved: std::collections::VecDeque<std::net::TcpListener>,
    /// Counts the memory of each pod.
    pub probe: std::marker::PhantomData<P>,
}

/// A probe that is told the node it is for once that is there.
pub trait OfNode: MemoryProbe + Clone + Default + 'static {
    fn watch(&self, node: Weak<Node>);
}

impl OfNode for Records {
    fn watch(&self, node: Weak<Node>) {
        self.0.set(node).unwrap();
    }
}

impl<P> Drop for Growing<P> {
    fn drop(&mut self) {
        for partition in 0..self.runtimes.len() {
            self.kill(partition);
        }
    }
}

impl<P> Growing<P> {
    /// Ends the pod of `partition` as a killed process ends.
    pub fn kill(&mut self, partition: usize) {
        if let Some(runtime) = self.runtimes[partition].take() {
            runtime.shutdown_background();
        }
    }
}

impl<P: OfNode> Growing<P> {
    pub async fn start(count: usize, holders: usize) -> Self {
        Self::reserve(count, holders, 0).await
    }

    /// As [`start`](Self::start), and the pods of `later` more partitions have an address but do not
    /// run and are not in the slot table: see [`start_next`](Self::start_next).
    pub async fn reserve(count: usize, holders: usize, later: usize) -> Self {
        let mut listeners = Vec::new();
        for _ in 0..count + later {
            listeners.push(std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        }
        let addr = |l: &std::net::TcpListener| vec![l.local_addr().unwrap().to_string()];
        let addrs: Vec<_> = listeners.iter().map(addr).collect();
        let table = SlotTable::first(addrs[..holders].to_vec()).unwrap();
        let store = Arc::new(Store::default());
        store.held.replace(None, &table).await.unwrap();
        let reserved = listeners.split_off(count).into();
        let mut cluster = Self {
            store,
            pods: Vec::new(),
            addrs,
            runtimes: Vec::new(),
            reserved,
            probe: std::marker::PhantomData,
        };
        for (partition, listener) in (0..).zip(listeners) {
            // The new partitions join later.
            let known = match partition < holders as u32 {
                true => table.clone(),
                false => table.with_pods(cluster.addrs[..count].to_vec()).unwrap(),
            };
            let (pod, runtime) = cluster.start_pod(partition, listener, &known);
            cluster.pods.push(pod);
            cluster.runtimes.push(Some(runtime));
        }
        cluster
    }

    /// Starts the pod of the first partition that has none, which joins the slot table.
    pub async fn start_next(&mut self) {
        let listener = self.reserved.pop_front().expect("no address is left");
        let partition = self.pods.len();
        self.list(self.addrs[..=partition].to_vec()).await;
        let table = self.store.table().await;
        let (pod, runtime) = self.start_pod(partition as u32, listener, &table);
        self.pods.push(pod);
        self.runtimes.push(Some(runtime));
    }

    /// Starts an empty pod.
    pub fn start_pod(
        &self,
        partition: u32,
        listener: std::net::TcpListener,
        known: &SlotTable,
    ) -> (Pod, Runtime) {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let guard = runtime.enter();
        let router = Router::new(RouterConfig::of_table(partition, known)).unwrap();
        let router = Arc::new(router.with_store(self.store.clone()));
        let db = Database::new(Config {
            log_enabled: true,
            log_buffer_bytes: 4 << 20,
            // Unused memory is freed shard by shard: as many on every machine, whatever its CPUs.
            shards_per_collection: NonZeroUsize::new(8).unwrap(),
            ..Config::default()
        });
        let probe = P::default();
        let node = Node::new(db, format!("p{partition}"))
            .with_router(Arc::clone(&router))
            .with_memory_probe(probe.clone())
            .with_memory_guard(25);
        let node = Arc::new(node);
        probe.watch(Arc::downgrade(&node));
        let grpc = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let listener = TcpListener::from_std(listener).unwrap();
        drop(guard);
        let serving = Arc::clone(&node);
        runtime.spawn(async move {
            let _ = serve(serving, listener, std::future::pending()).await;
        });
        runtime.spawn(follow_table(router, self.store.clone()));
        runtime.spawn(run_splits(Arc::clone(&node)));
        (Pod { node, grpc }, runtime)
    }

    /// Starts the dead pod of `partition` again at its address, without data.
    pub async fn restart(&mut self, partition: usize) {
        assert!(self.runtimes[partition].is_none());
        let listener = bind_again(self.pods[partition].grpc).await;
        let table = self.store.table().await;
        let (pod, runtime) = self.start_pod(partition as u32, listener, &table);
        self.pods[partition] = pod;
        self.runtimes[partition] = Some(runtime);
    }

    /// Changes the pods that the table lists.
    pub async fn list(&self, pods: Vec<Vec<String>>) {
        loop {
            let table = self.store.table().await;
            let next = table.with_pods(pods.clone()).unwrap();
            let replaced = self.store.held.replace(Some(table.version()), &next).await;
            if replaced == Ok(Replaced::Written) {
                return;
            }
        }
    }

    /// Stores `count` hashes that belong to `partition`.
    pub async fn fill(&self, partition: u32, count: usize) -> Vec<String> {
        let table = self.store.table().await;
        let keys = (0..).map(|i| format!("k{i}"));
        let own = keys.filter(|key| table.partition_of(key) == partition);
        let keys: Vec<String> = own.take(count).collect();
        let entries = keys.iter().map(|key| pb::HashEntry {
            key: key.clone(),
            fields: vec![field("n", 1)],
        });
        let request = pb::HashSetManyRequest {
            entries: entries.collect(),
        };
        let mut client = typed(&self.pods[0]).await;
        client.hash_set_many(request).await.unwrap();
        keys
    }

    pub fn stored(&self) -> Vec<u64> {
        let stored = |pod: &Pod| records(pod.node.database());
        self.pods.iter().map(stored).collect()
    }
}
