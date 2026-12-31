//! Retention of the S3 sink when the last snapshot reaches the store before the segment with the
//! last entries, and no write follows.

use std::collections::BTreeSet;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::sink::{decode_segment, Layout};
use rations_server::{run_sink, Node, SinkConfig};

/// What the sink asked of its store.
#[derive(Debug, Default)]
struct Requests {
    /// The LSN of the first snapshot of the term: it needs no segment.
    baseline: u64,
    /// The last LSN of the newest segment that reached the store.
    shipped: AtomicU64,
    lists: AtomicUsize,
    /// List and delete requests made while the newest snapshot was in the store and the segment
    /// with its last entries was not.
    early_lists: AtomicUsize,
    early_deletes: AtomicUsize,
}

impl Requests {
    async fn segments_are_behind(&self, store: &InMemory) -> bool {
        let shipped = self.shipped.load(Ordering::SeqCst).max(self.baseline);
        let newest = stored(store).await.snapshots.last().copied();
        newest.is_some_and(|lsn| lsn > shipped)
    }

    async fn list(&self, store: &InMemory) {
        self.lists.fetch_add(1, Ordering::SeqCst);
        if self.segments_are_behind(store).await {
            self.early_lists.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// The store of the sink. The tests read `inner` directly, so only the sink's requests count.
#[derive(Debug)]
struct Counting {
    inner: Arc<InMemory>,
    requests: Arc<Requests>,
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counting({})", self.inner)
    }
}

#[tonic::async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let result = self.inner.put_opts(location, payload, opts).await?;
        if let Some((_, last)) = Layout::parse_segment(location) {
            self.requests.shipped.fetch_max(last, Ordering::SeqCst);
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let (inner, requests) = (Arc::clone(&self.inner), Arc::clone(&self.requests));
        let counted = locations.then(move |location| {
            let (inner, requests) = (Arc::clone(&inner), Arc::clone(&requests));
            async move {
                if requests.segments_are_behind(&inner).await {
                    requests.early_deletes.fetch_add(1, Ordering::SeqCst);
                }
                location
            }
        });
        self.inner.delete_stream(counted.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (inner, requests) = (Arc::clone(&self.inner), Arc::clone(&self.requests));
        let prefix = prefix.cloned();
        futures::stream::once(async move {
            requests.list(&inner).await;
            inner.list(prefix.as_ref())
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.requests.list(&self.inner).await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The LSNs of the snapshots and the `(first, last)` of the segments in a store.
#[derive(Debug)]
struct Stored {
    snapshots: BTreeSet<u64>,
    segments: BTreeSet<(u64, u64)>,
}

async fn stored(store: &InMemory) -> Stored {
    let all: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    Stored {
        snapshots: all
            .iter()
            .filter_map(|meta| Layout::parse_snapshot(&meta.location))
            .collect(),
        segments: all
            .iter()
            .filter_map(|meta| Layout::parse_segment(&meta.location))
            .collect(),
    }
}

async fn wait_for(store: &InMemory, what: &str, done: impl Fn(&Stored) -> bool) -> Stored {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let now = stored(store).await;
        if done(&now) {
            return now;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {now:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Snapshots are due long before segments, so they reach the store first.
fn config(kept: usize) -> SinkConfig {
    SinkConfig {
        cluster: "c".into(),
        partition: 0,
        segment_interval: Duration::from_secs(2),
        segment_bytes: 1 << 20,
        snapshot_interval: Duration::from_millis(50),
        snapshots_kept: kept,
        ..SinkConfig::default()
    }
}

/// A master whose sink runs, with the baseline snapshot in the store.
struct Partition {
    node: Arc<Node>,
    store: Arc<InMemory>,
    requests: Arc<Requests>,
    layout: Layout,
    keys: u32,
}

impl Partition {
    async fn start(kept: usize) -> Self {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        db.create_collection("items", Schema::new().numeric("n"))
            .unwrap();
        let node = Arc::new(Node::new(db, "m"));
        let baseline = node.database().latest_lsn();
        let store = Arc::new(InMemory::new());
        let requests = Arc::new(Requests {
            baseline,
            ..Requests::default()
        });
        let counting = Counting {
            inner: Arc::clone(&store),
            requests: Arc::clone(&requests),
        };
        let config = config(kept);
        let layout = Layout::new(&config).epoch(1);
        tokio::spawn(run_sink(Arc::clone(&node), Arc::new(counting), config));
        wait_for(&store, "the baseline", |now| {
            now.snapshots.contains(&baseline)
        })
        .await;
        Self {
            node,
            store,
            requests,
            layout,
            keys: 0,
        }
    }

    /// Writes a few keys, waits until a snapshot holds them, and returns its LSN and what the
    /// store has at that moment.
    async fn write_and_snapshot(&mut self) -> (u64, Stored) {
        let items = self.node.database().collection("items").unwrap();
        for i in self.keys..self.keys + 5 {
            items
                .insert(&format!("k{i}"), &[("n", i.to_string().as_bytes())])
                .unwrap();
        }
        self.keys += 5;
        let latest = self.node.database().latest_lsn();
        let now = wait_for(&self.store, "a snapshot of the last write", |now| {
            now.snapshots.contains(&latest)
        })
        .await;
        (latest, now)
    }

    /// Writes until at least `count` more snapshots are in and the segment with the last entries
    /// is not. Returns the last LSN: nothing is written after it.
    async fn stop_with_segments_behind(&mut self, count: usize) -> u64 {
        for written in 1..=50 {
            let (latest, now) = self.write_and_snapshot().await;
            let behind = now.segments.iter().all(|&(_, last)| last < latest);
            // Not in the store now, and not deleted from it either.
            let behind = behind && self.requests.shipped.load(Ordering::SeqCst) < latest;
            if written >= count && behind {
                return latest;
            }
        }
        panic!("the last snapshot never came before its segment");
    }

    /// Waits for the segment that ends at `latest`, whether or not it is still in the store.
    async fn segment_arrives(&self, latest: u64) {
        let requests = &self.requests;
        wait_for(&self.store, "the last segment", |_| {
            requests.shipped.load(Ordering::SeqCst) >= latest
        })
        .await;
    }

    fn assert_nothing_happened_early(&self) {
        let early = |count: &AtomicUsize| count.load(Ordering::SeqCst);
        assert_eq!(
            early(&self.requests.early_lists),
            0,
            "list requests while the last segment was missing"
        );
        assert_eq!(
            early(&self.requests.early_deletes),
            0,
            "deletions while the last segment was missing"
        );
    }

    /// Rebuilds the data from the snapshot at `lsn` and the segments, and compares it.
    async fn assert_rebuilds_from(&self, lsn: u64, now: &Stored) {
        let mut entries = Vec::new();
        for &(first, last) in &now.segments {
            let bytes = self.read(&self.layout.segment(first, last)).await;
            entries.extend(decode_segment(&bytes).unwrap());
        }
        entries.retain(|entry| entry.lsn > lsn);
        let latest = self.node.database().latest_lsn();
        let lsns: Vec<u64> = entries.iter().map(|entry| entry.lsn).collect();
        assert_eq!(lsns, (lsn + 1..=latest).collect::<Vec<_>>(), "no gap");

        let rebuilt = Database::new(Config::default());
        let snapshot = self.read(&self.layout.snapshot(lsn)).await;
        rebuilt.restore(snapshot.as_ref(), &entries).unwrap();
        let rebuilt = rebuilt.collection("items").unwrap();
        let items = self.node.database().collection("items").unwrap();
        assert_eq!(rebuilt.len(), self.keys as usize);
        for i in 0..self.keys {
            let key = format!("k{i}");
            assert!(items.get(&key).is_some(), "{key}");
            assert_eq!(rebuilt.get(&key), items.get(&key), "{key}");
        }
    }

    async fn read(&self, path: &Path) -> Bytes {
        self.store.get(path).await.unwrap().bytes().await.unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_waits_for_the_segments_of_the_last_snapshot() {
    let mut partition = Partition::start(3).await;
    // One segment that no kept snapshot will need.
    let (old, _) = partition.write_and_snapshot().await;
    partition.segment_arrives(old).await;
    let latest = partition.stop_with_segments_behind(3).await;

    partition.segment_arrives(latest).await;
    partition.assert_nothing_happened_early();
    let now = wait_for(&partition.store, "the clean-up", |now| {
        let oldest = now.snapshots.first().copied().unwrap_or(0);
        now.snapshots.len() <= 3 && now.segments.iter().all(|&(_, last)| last > oldest)
    })
    .await;
    assert_eq!(now.snapshots.len(), 3, "{now:?}");
    assert_eq!(now.snapshots.last(), Some(&latest), "{now:?}");
    let oldest = *now.snapshots.first().unwrap();
    assert!(oldest > old, "{now:?}");
    partition.assert_rebuilds_from(oldest, &now).await;

    // It ran once: an idle partition asks nothing more, and keeps what it has.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let lists = partition.requests.lists.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(partition.requests.lists.load(Ordering::SeqCst), lists);
    let later = stored(&partition.store).await;
    assert_eq!(later.snapshots, now.snapshots);
    assert_eq!(later.segments, now.segments);
    partition.assert_nothing_happened_early();
}

/// The snapshot already holds what the late segment has, so the segment must not stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_one_snapshot_kept_the_late_segment_is_deleted_too() {
    let mut partition = Partition::start(1).await;
    let latest = partition.stop_with_segments_behind(1).await;

    partition.segment_arrives(latest).await;
    partition.assert_nothing_happened_early();
    let now = wait_for(&partition.store, "the clean-up", |now| {
        now.snapshots.len() == 1 && now.segments.is_empty()
    })
    .await;
    assert_eq!(now.snapshots.last(), Some(&latest));
    partition.assert_rebuilds_from(latest, &now).await;
}
