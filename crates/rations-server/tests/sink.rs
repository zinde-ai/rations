//! The S3 sink against the in-memory object store.

use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use rations::db::{Config, Database};
use rations::log::LogEntry;
use rations::schema::Schema;
use rations_server::pb::admin_client::AdminClient;
use rations_server::sink::{apply_retention, decode_segment, Layout};
use rations_server::{pb, run_sink, serve, Node, SinkConfig};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// An in-memory store whose writes, deletes and listings fail while `failing` is set.
#[derive(Debug)]
struct Flaky {
    inner: Arc<InMemory>,
    failing: Arc<AtomicBool>,
    parts: Option<Arc<PartProbe>>,
}

#[derive(Debug, Default)]
struct PartProbe {
    reject_second: AtomicBool,
    aborted: AtomicUsize,
    largest: AtomicUsize,
    completed_parts: AtomicUsize,
    /// Each part upload first waits this long (0: no wait).
    part_delay_ms: AtomicU64,
    /// Multipart uploads started and completed.
    started: AtomicUsize,
    completed: AtomicUsize,
}

#[derive(Debug)]
struct ProbedUpload {
    inner: Box<dyn MultipartUpload>,
    probe: Arc<PartProbe>,
    count: usize,
}

#[tonic::async_trait]
impl MultipartUpload for ProbedUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.count += 1;
        self.probe
            .largest
            .fetch_max(data.content_length(), Ordering::Relaxed);
        if self.count == 2 && self.probe.reject_second.load(Ordering::Relaxed) {
            return Box::pin(async {
                Err(object_store::Error::Generic {
                    store: "Flaky",
                    source: "part two failed".into(),
                })
            });
        }
        let upload = self.inner.put_part(data);
        match self.probe.part_delay_ms.load(Ordering::Relaxed) {
            0 => upload,
            ms => Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                upload.await
            }),
        }
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await?;
        self.probe.aborted.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let result = self.inner.complete().await?;
        self.probe
            .completed_parts
            .store(self.count, Ordering::Relaxed);
        self.probe.completed.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }
}

impl fmt::Display for Flaky {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Flaky({})", self.inner)
    }
}

impl Flaky {
    fn check(&self) -> object_store::Result<()> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(object_store::Error::Generic {
                store: "Flaky",
                source: "the store is down".into(),
            });
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ObjectStore for Flaky {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.check()?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.check()?;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        if let Some(probe) = &self.parts {
            probe.started.fetch_add(1, Ordering::Relaxed);
        }
        match &self.parts {
            Some(probe) => Ok(Box::new(ProbedUpload {
                inner,
                probe: probe.clone(),
                count: 0,
            })),
            None => Ok(inner),
        }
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
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Err(e) = self.check() {
            return Box::pin(futures::stream::once(async move { Err(e) }));
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.check()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.check()?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.check()?;
        self.inner.rename_opts(from, to, options).await
    }
}

fn config(kept: usize) -> SinkConfig {
    SinkConfig {
        cluster: "c".into(),
        partition: 0,
        segment_interval: Duration::from_millis(30),
        segment_bytes: 2048,
        snapshot_interval: Duration::from_millis(150),
        snapshots_kept: kept,
        ..SinkConfig::default()
    }
}

fn master() -> Arc<Node> {
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    db.create_collection("items", Schema::new().text("color").numeric("n"))
        .unwrap();
    Arc::new(Node::new(db, "m"))
}

fn insert(node: &Node, range: Range<u32>) {
    let items = node.database().collection("items").unwrap();
    for i in range {
        items
            .insert(
                &format!("k{i}"),
                &[
                    ("color", b"red".as_slice()),
                    ("n", i.to_string().as_bytes()),
                ],
            )
            .unwrap();
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The partition's status as `ClusterStatus` shows it.
async fn status(addr: SocketAddr) -> pb::PartitionStatus {
    AdminClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .partitions
        .remove(0)
}

/// Serves `node` on a free port.
async fn serve_node(node: &Arc<Node>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let node = Arc::clone(node);
    tokio::spawn(async move {
        let _ = serve(node, listener, std::future::pending()).await;
    });
    addr
}

struct Listing {
    /// Snapshot LSNs.
    snapshots: BTreeSet<u64>,
    /// Segment `(first, last)`, in LSN order.
    segments: Vec<(u64, u64)>,
}

async fn listing(store: &dyn ObjectStore, layout: &Layout) -> Listing {
    let all: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    let mut snapshots = BTreeSet::new();
    let mut segments = Vec::new();
    for meta in &all {
        if let Some(lsn) = Layout::parse_snapshot(&meta.location) {
            snapshots.insert(lsn);
        } else if let Some(range) = Layout::parse_segment(&meta.location) {
            segments.push(range);
        } else if meta.location.filename() != Some("reserved") {
            panic!("unexpected object {}", meta.location);
        }
    }
    segments.sort_unstable();
    // Everything is where the layout says.
    for &(first, last) in &segments {
        assert!(all
            .iter()
            .any(|m| m.location == layout.segment(first, last)));
    }
    Listing {
        snapshots,
        segments,
    }
}

/// Reads and decodes every segment of the listing, in order.
async fn read_entries(store: &dyn ObjectStore, layout: &Layout, list: &Listing) -> Vec<LogEntry> {
    let mut entries = Vec::new();
    for &(first, last) in &list.segments {
        let bytes = store
            .get(&layout.segment(first, last))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let segment = decode_segment(&bytes).unwrap();
        assert_eq!(segment.first().unwrap().lsn, first);
        assert_eq!(segment.last().unwrap().lsn, last);
        entries.extend(segment);
    }
    entries
}

/// Asserts the segments are gapless and cover `after + 1 ..= latest`, entry for entry the
/// node's own log; returns the entries.
async fn assert_covers(
    node: &Node,
    store: &dyn ObjectStore,
    layout: &Layout,
    list: &Listing,
    after: u64,
    latest: u64,
) -> Vec<LogEntry> {
    for pair in list.segments.windows(2) {
        assert_eq!(pair[0].1 + 1, pair[1].0, "gap between {pair:?}");
    }
    let first = list.segments.first().expect("segments").0;
    assert!(first <= after + 1, "first segment starts at {first}");
    assert_eq!(list.segments.last().unwrap().1, latest);
    let entries = read_entries(store, layout, list).await;
    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(entry.lsn, first + i as u64, "entries are consecutive");
    }
    let expected = node.database().log_from(first).unwrap();
    assert_eq!(entries, expected, "segments hold exactly the node's log");
    entries
        .into_iter()
        .filter(|entry| entry.lsn > after)
        .collect()
}

/// Rebuilds a database from a snapshot and the entries after it.
async fn restored(
    store: &dyn ObjectStore,
    layout: &Layout,
    lsn: u64,
    entries: &[LogEntry],
) -> Database {
    let bytes = store
        .get(&layout.snapshot(lsn))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let db = Database::new(Config::default());
    db.restore(bytes.as_ref(), entries).unwrap();
    db
}

fn assert_same_data(a: &Database, b: &Database, keys: u32) {
    let (a, b) = (
        a.collection("items").unwrap(),
        b.collection("items").unwrap(),
    );
    assert_eq!(a.len(), b.len());
    for i in 0..keys {
        assert_eq!(a.get(&format!("k{i}")), b.get(&format!("k{i}")), "k{i}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_workload_the_store_holds_the_expected_snapshots_and_gapless_segments() {
    let node = master();
    let store = Arc::new(InMemory::new());
    let cfg = SinkConfig {
        snapshot_interval: Duration::from_millis(250),
        ..config(3)
    };
    let layout = Layout::new(&cfg).epoch(1);
    let task: JoinHandle<()> =
        tokio::spawn(run_sink(Arc::clone(&node), Arc::clone(&store) as _, cfg));

    // A workload long enough for several snapshots and many segments.
    for chunk in 0..25 {
        insert(&node, chunk * 25..(chunk + 1) * 25);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let latest = node.database().latest_lsn();
    assert!(latest > 500);
    // The sink is done when everything is uploaded and the last snapshot is in.
    wait_until("the uploads to finish", || {
        node.last_uploaded_lsn() == latest
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let list = loop {
        let list = listing(store.as_ref(), &layout).await;
        // Retention deletes the old snapshots first and their segments after.
        let oldest = list.snapshots.first().copied().unwrap_or(0);
        let retained = list.segments.iter().all(|&(_, last)| last > oldest);
        if list.snapshots.last() == Some(&latest) && list.snapshots.len() == 3 && retained {
            break list;
        }
        assert!(
            Instant::now() < deadline,
            "the final snapshot never came, or retention left something: {:?} {:?}",
            list.snapshots,
            list.segments
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    task.abort();

    // Exactly `snapshots_kept` snapshots, the newest at the final LSN.
    assert_eq!(list.snapshots.len(), 3);
    let oldest_kept = *list.snapshots.first().unwrap();
    // Retention deleted nothing newer than the oldest kept snapshot: every segment ends
    // after it, and together they cover every LSN after it with no gap.
    assert!(list.segments.iter().all(|&(_, last)| last > oldest_kept));
    assert!(list.segments.len() >= 2, "{:?}", list.segments);
    let after_oldest =
        assert_covers(&node, store.as_ref(), &layout, &list, oldest_kept, latest).await;
    assert_eq!(after_oldest.first().unwrap().lsn, oldest_kept + 1);

    // Either kept snapshot plus the segments rebuilds exactly the data.
    let from_oldest = restored(store.as_ref(), &layout, oldest_kept, &after_oldest).await;
    assert_same_data(&from_oldest, node.database(), 500);
    let newest = *list.snapshots.last().unwrap();
    let after_newest: Vec<_> = after_oldest
        .iter()
        .filter(|e| e.lsn > newest)
        .cloned()
        .collect();
    let from_newest = restored(store.as_ref(), &layout, newest, &after_newest).await;
    assert_same_data(&from_newest, node.database(), 500);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_snapshot_retries_failed_parts_and_restores_every_record() {
    let node = master();
    let items = node.database().collection("items").unwrap();
    let value = vec![b'x'; 64 * 1024];
    for i in 0..270 {
        items.insert(&format!("k{i}"), &[("body", &value)]).unwrap();
    }
    let memory = Arc::new(InMemory::new());
    let probe = Arc::new(PartProbe::default());
    probe.reject_second.store(true, Ordering::Relaxed);
    let store = Arc::new(Flaky {
        inner: memory.clone(),
        failing: Arc::new(AtomicBool::new(false)),
        parts: Some(probe.clone()),
    });
    let cfg = config(3);
    let layout = Layout::new(&cfg).epoch(1);
    let lsn = node.database().latest_lsn();
    let task = tokio::spawn(run_sink(node.clone(), store, cfg));
    wait_until("the failed upload to abort", || {
        probe.aborted.load(Ordering::Relaxed) > 0
    })
    .await;
    assert!(matches!(
        memory.head(&layout.snapshot(lsn)).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(node.last_uploaded_lsn(), 0);
    probe.reject_second.store(false, Ordering::Relaxed);
    wait_until("the retry to complete", || node.last_uploaded_lsn() == lsn).await;
    task.abort();
    assert_eq!(probe.completed_parts.load(Ordering::Relaxed), 3);
    assert_eq!(probe.largest.load(Ordering::Relaxed), 8 << 20);
    let copy = restored(memory.as_ref(), &layout, lsn, &[]).await;
    assert_same_data(&copy, node.database(), 270);
}

/// T063: while a periodic snapshot uploads slowly, new writes still reach the store as
/// segments within about the segment interval, long before the snapshot is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_keep_shipping_while_a_snapshot_uploads() {
    let node = master();
    let items = node.database().collection("items").unwrap();
    // About 17 MiB, so a snapshot is three 8 MiB parts.
    let value = vec![b'x'; 64 * 1024];
    for i in 0..270 {
        items
            .insert(&format!("big{i}"), &[("body", &value)])
            .unwrap();
    }
    let memory = Arc::new(InMemory::new());
    let probe = Arc::new(PartProbe::default());
    let store = Arc::new(Flaky {
        inner: memory.clone(),
        failing: Arc::new(AtomicBool::new(false)),
        parts: Some(probe.clone()),
    });
    let cfg = SinkConfig {
        snapshot_interval: Duration::from_millis(200),
        ..config(3)
    };
    let layout = Layout::new(&cfg).epoch(1);
    let baseline = node.database().latest_lsn();
    let task = tokio::spawn(run_sink(node.clone(), store, cfg));
    wait_until("the baseline snapshot", || {
        node.last_uploaded_lsn() == baseline
    })
    .await;

    // From now on every snapshot part takes two seconds: the next snapshot needs three.
    probe.part_delay_ms.store(2000, Ordering::Relaxed);
    let started = probe.started.load(Ordering::Relaxed);
    insert(&node, 0..10);
    wait_until("the next snapshot to start", || {
        probe.started.load(Ordering::Relaxed) > started
    })
    .await;
    let completed = probe.completed.load(Ordering::Relaxed);
    let snapshot_lsn = node.database().latest_lsn();

    // Writes made while that snapshot uploads reach the store as segments.
    let shipping = Instant::now();
    insert(&node, 10..40);
    let latest = node.database().latest_lsn();
    wait_until("segments uploaded during the snapshot", || {
        node.last_uploaded_lsn() >= latest
    })
    .await;
    // Segments are due every 30 ms; the snapshot needs about 6 s.
    assert!(
        shipping.elapsed() < Duration::from_secs(3),
        "segments took {:?}",
        shipping.elapsed()
    );
    assert_eq!(
        probe.completed.load(Ordering::Relaxed),
        completed,
        "the snapshot was still uploading"
    );

    // The snapshot completes later, and it plus the segments rebuild the data.
    wait_until("the slow snapshot to complete", || {
        probe.completed.load(Ordering::Relaxed) > completed
    })
    .await;
    task.abort();
    let list = listing(memory.as_ref(), &layout).await;
    let snapshot = *list
        .snapshots
        .iter()
        .filter(|&&lsn| lsn <= snapshot_lsn)
        .max()
        .unwrap();
    assert!(snapshot > baseline, "the slow snapshot is in the store");
    let after = assert_covers(&node, memory.as_ref(), &layout, &list, snapshot, latest).await;
    let copy = restored(memory.as_ref(), &layout, snapshot, &after).await;
    assert_same_data(&copy, node.database(), 40);
}

/// T063: while every periodic snapshot attempt fails (multipart parts are rejected but
/// plain writes work), segments keep reaching the store; the snapshot is retried and gets in
/// once the parts are accepted again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_keep_shipping_while_snapshots_fail() {
    let node = master();
    let items = node.database().collection("items").unwrap();
    // About 17 MiB, so a snapshot has a second part to reject.
    let value = vec![b'x'; 64 * 1024];
    for i in 0..270 {
        items
            .insert(&format!("big{i}"), &[("body", &value)])
            .unwrap();
    }
    let memory = Arc::new(InMemory::new());
    let probe = Arc::new(PartProbe::default());
    let store = Arc::new(Flaky {
        inner: memory.clone(),
        failing: Arc::new(AtomicBool::new(false)),
        parts: Some(probe.clone()),
    });
    let cfg = SinkConfig {
        snapshot_interval: Duration::from_millis(100),
        ..config(3)
    };
    let layout = Layout::new(&cfg).epoch(1);
    let baseline = node.database().latest_lsn();
    let task = tokio::spawn(run_sink(node.clone(), store, cfg));
    wait_until("the baseline snapshot", || {
        node.last_uploaded_lsn() == baseline
    })
    .await;

    probe.reject_second.store(true, Ordering::Relaxed);
    insert(&node, 0..10);
    // Let the retry wait grow (0.1 s doubling): writes must not wait for it.
    wait_until("several failed snapshot attempts", || {
        probe.aborted.load(Ordering::Relaxed) >= 5
    })
    .await;
    for round in 1..4u32 {
        insert(&node, round * 10..(round + 1) * 10);
        let latest = node.database().latest_lsn();
        let shipping = Instant::now();
        wait_until("segments uploaded while snapshots fail", || {
            node.last_uploaded_lsn() >= latest
        })
        .await;
        assert!(
            shipping.elapsed() < Duration::from_secs(1),
            "round {round}: segments took {:?}",
            shipping.elapsed()
        );
    }
    let completed = probe.completed.load(Ordering::Relaxed);
    probe.reject_second.store(false, Ordering::Relaxed);
    wait_until("the retried snapshot", || {
        probe.completed.load(Ordering::Relaxed) > completed
    })
    .await;
    task.abort();
    let list = listing(memory.as_ref(), &layout).await;
    let snapshot = *list.snapshots.last().unwrap();
    assert!(snapshot > baseline, "a periodic snapshot is in the store");
    let latest = node.database().latest_lsn();
    let after = assert_covers(&node, memory.as_ref(), &layout, &list, snapshot, latest).await;
    let copy = restored(memory.as_ref(), &layout, snapshot, &after).await;
    assert_same_data(&copy, node.database(), 40);
}

/// The newest segment end in the store (0 if none).
async fn newest_segment_end(store: &dyn ObjectStore, layout: &Layout) -> u64 {
    listing(store, layout)
        .await
        .segments
        .last()
        .map_or(0, |s| s.1)
}

/// T064: when the write log rolled over before it was uploaded, the snapshot that covers the
/// gap uploads slowly, yet writes made meanwhile reach the store as segments right after the
/// snapshot's LSN, without `lastUploadedLsn` counting them before the snapshot is in; the
/// snapshot plus those segments rebuild the data. With `retry`, the gap snapshot's second part
/// is rejected until the segments are in, so it is retried at a newer LSN.
async fn gap_snapshot_scenario(retry: bool) {
    // A 4 KiB log buffer: a few dozen entries roll it over.
    let db = Database::new(Config {
        log_enabled: true,
        log_buffer_bytes: 4096,
        ..Config::default()
    });
    db.create_collection("items", Schema::new().text("color").numeric("n"))
        .unwrap();
    let node = Arc::new(Node::new(db, "m"));
    let items = node.database().collection("items").unwrap();
    // About 17 MiB, so a snapshot is three 8 MiB parts.
    let value = vec![b'x'; 64 * 1024];
    for i in 0..270 {
        items
            .insert(&format!("big{i}"), &[("body", &value)])
            .unwrap();
    }
    let memory = Arc::new(InMemory::new());
    let probe = Arc::new(PartProbe::default());
    let failing = Arc::new(AtomicBool::new(false));
    let store = Arc::new(Flaky {
        inner: memory.clone(),
        failing: failing.clone(),
        parts: Some(probe.clone()),
    });
    // No periodic snapshot gets in the way.
    let cfg = SinkConfig {
        snapshot_interval: Duration::from_secs(3600),
        ..config(3)
    };
    let layout = Layout::new(&cfg).epoch(1);
    let baseline = node.database().latest_lsn();
    let task = tokio::spawn(run_sink(node.clone(), store, cfg));
    wait_until("the baseline snapshot", || {
        node.last_uploaded_lsn() == baseline
    })
    .await;

    // The store is down while writes roll the log over.
    failing.store(true, Ordering::Relaxed);
    insert(&node, 0..200);
    assert!(
        node.database().log_from(baseline + 1).is_none(),
        "the log rolled over"
    );
    if retry {
        probe.reject_second.store(true, Ordering::Relaxed);
    } else {
        probe.part_delay_ms.store(2000, Ordering::Relaxed);
    }
    let started = probe.started.load(Ordering::Relaxed);
    failing.store(false, Ordering::Relaxed);
    wait_until("the gap snapshot to start", || {
        probe.started.load(Ordering::Relaxed) > started
    })
    .await;
    let completed = probe.completed.load(Ordering::Relaxed);
    let snapshot_lsn = node.database().latest_lsn();

    // Writes made while it uploads reach the store as segments before it is in.
    insert(&node, 200..230);
    let latest = node.database().latest_lsn();
    let deadline = Instant::now() + Duration::from_secs(30);
    while newest_segment_end(memory.as_ref(), &layout).await < latest {
        assert!(
            Instant::now() < deadline,
            "no segments during the gap snapshot"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        probe.completed.load(Ordering::Relaxed),
        completed,
        "the gap snapshot was still uploading"
    );
    assert!(
        node.last_uploaded_lsn() < latest,
        "segments after the hole are not counted before the snapshot is in"
    );
    if retry {
        // Let an attempt start, and fail, after the writes above, so that the one that
        // succeeds reads a newer LSN than the first.
        let attempts = probe.started.load(Ordering::Relaxed);
        wait_until("a gap snapshot attempt after the writes", || {
            probe.started.load(Ordering::Relaxed) > attempts
        })
        .await;
        probe.reject_second.store(false, Ordering::Relaxed);
    }
    wait_until("the gap snapshot to complete", || {
        probe.completed.load(Ordering::Relaxed) > completed
    })
    .await;
    wait_until("the status to count the segments", || {
        node.last_uploaded_lsn() == latest
    })
    .await;
    task.abort();

    let list = listing(memory.as_ref(), &layout).await;
    let snapshot = *list.snapshots.last().unwrap();
    if retry {
        assert!(snapshot > snapshot_lsn, "retried at a newer LSN");
    } else {
        assert_eq!(snapshot, snapshot_lsn);
    }
    assert_eq!(list.segments.first().unwrap().0, snapshot_lsn + 1);
    for pair in list.segments.windows(2) {
        assert_eq!(pair[0].1 + 1, pair[1].0, "gap between {pair:?}");
    }
    assert_eq!(list.segments.last().unwrap().1, latest);
    // Segments before the snapshot are redundant after a retry: restore skips them.
    let entries = read_entries(memory.as_ref(), &layout, &list).await;
    let copy = restored(memory.as_ref(), &layout, snapshot, &entries).await;
    assert_same_data(&copy, node.database(), 230);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_keep_shipping_while_a_gap_snapshot_uploads() {
    gap_snapshot_scenario(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gap_snapshot_retried_at_a_newer_lsn_restores_with_the_segments_shipped_meanwhile() {
    gap_snapshot_scenario(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_that_fails_for_a_while_loses_nothing_and_never_blocks_writes() {
    let node = master();
    let memory = Arc::new(InMemory::new());
    let failing = Arc::new(AtomicBool::new(false));
    let store: Arc<dyn ObjectStore> = Arc::new(Flaky {
        inner: Arc::clone(&memory),
        failing: Arc::clone(&failing),
        parts: None,
    });
    // Snapshots only at the start, so the segments are all there is to fill.
    let cfg = SinkConfig {
        snapshot_interval: Duration::from_secs(3600),
        ..config(3)
    };
    let layout = Layout::new(&cfg).epoch(1);
    let addr = serve_node(&node).await;
    let task = tokio::spawn(run_sink(Arc::clone(&node), store, cfg));

    insert(&node, 0..100);
    wait_until("the first uploads", || {
        node.last_uploaded_lsn() == node.database().latest_lsn()
    })
    .await;
    let before = status(addr).await;
    assert_eq!(before.last_uploaded_lsn, node.database().latest_lsn());
    assert_eq!(before.upload_errors, 0);

    // The store goes down. Writes carry on, fast.
    failing.store(true, Ordering::Relaxed);
    let started = Instant::now();
    for chunk in 0..10 {
        insert(&node, 100 + chunk * 40..100 + (chunk + 1) * 40);
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "writes were held up by the failing store"
    );
    let latest = node.database().latest_lsn();
    wait_until("upload errors to be reported", || node.upload_errors() > 0).await;
    let down = status(addr).await;
    assert!(down.upload_errors > 0);
    assert!(
        down.last_upload_error.contains("the store is down"),
        "{}",
        down.last_upload_error
    );
    assert!(
        down.last_uploaded_lsn < latest,
        "nothing new can be uploaded"
    );

    // The store comes back: uploads resume and fill the gap.
    failing.store(false, Ordering::Relaxed);
    wait_until("the gap to be filled", || {
        node.last_uploaded_lsn() == latest
    })
    .await;
    let up = status(addr).await;
    assert_eq!(up.last_uploaded_lsn, latest);
    task.abort();

    let list = listing(memory.as_ref(), &layout).await;
    let baseline = *list.snapshots.first().unwrap();
    assert_eq!(list.snapshots.len(), 1);
    let entries = assert_covers(&node, memory.as_ref(), &layout, &list, baseline, latest).await;
    let rebuilt = restored(memory.as_ref(), &layout, baseline, &entries).await;
    assert_same_data(&rebuilt, node.database(), 500);
}

#[tokio::test]
async fn retention_deletes_only_objects_older_than_the_oldest_kept_snapshot() {
    let store = InMemory::new();
    let layout = Layout::new(&config(2));
    for lsn in [10, 20, 30, 40] {
        store
            .put(&layout.snapshot(lsn), PutPayload::from_static(b"s"))
            .await
            .unwrap();
    }
    for (first, last) in [(1, 10), (11, 25), (26, 40), (41, 50)] {
        store
            .put(&layout.segment(first, last), PutPayload::from_static(b"g"))
            .await
            .unwrap();
    }
    apply_retention(&store, &layout, 2).await.unwrap();
    let list = listing(&store, &layout).await;
    assert_eq!(list.snapshots, BTreeSet::from([30, 40]));
    // The segment that straddles the oldest kept snapshot (26-40) stays.
    assert_eq!(list.segments, vec![(26, 40), (41, 50)]);
    // Idempotent.
    apply_retention(&store, &layout, 2).await.unwrap();
    assert_eq!(listing(&store, &layout).await.segments.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_master_restores_only_its_own_history_after_lossy_failover() {
    let old = master();
    insert(&old, 0..500);
    let store = Arc::new(InMemory::new());
    let cfg = SinkConfig {
        snapshot_interval: Duration::from_secs(3600),
        ..config(3)
    };
    let root = Layout::new(&cfg);
    let old_lsn = old.database().latest_lsn();
    let mut bytes = Vec::new();
    old.database().snapshot_to(&mut bytes).unwrap();
    store
        .put(&root.snapshot(old_lsn), bytes.into())
        .await
        .unwrap();

    // A leader reserved epoch 1 and died before its atomic baseline PUT completed.
    let reserved = Path::from("c/p0/e00000000000000000001/reserved");
    store.put(&reserved, PutPayload::default()).await.unwrap();
    let mut interrupted = store
        .put_multipart(&root.epoch(1).snapshot(1))
        .await
        .unwrap();
    interrupted
        .put_part(PutPayload::from_static(b"incomplete baseline"))
        .await
        .unwrap();
    let empty = || Arc::new(Node::new(Database::new(Config::default()), "restored"));
    let recovered = empty();
    rations_server::restore_database(&recovered, store.as_ref(), &root)
        .await
        .unwrap();
    assert_same_data(recovered.database(), old.database(), 500);
    interrupted.abort().await.unwrap();

    let new = master();
    let task = tokio::spawn(run_sink(new.clone(), store.clone(), cfg));
    wait_until("baseline below old tip", || new.last_uploaded_lsn() == 1).await;
    insert(&new, 0..5);
    wait_until("new segment", || {
        new.last_uploaded_lsn() == new.database().latest_lsn()
    })
    .await;
    task.abort();
    let recovered = empty();
    let report = rations_server::restore_database(&recovered, store.as_ref(), &root)
        .await
        .unwrap();
    assert_eq!(report.entries_replayed, 5);
    assert_same_data(recovered.database(), new.database(), 5);
    assert!(store.head(&root.snapshot(old_lsn)).await.is_ok());
}

#[tokio::test]
async fn a_replica_uploads_nothing() {
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let node = Arc::new(Node::replica(db, "r", "127.0.0.1:1"));
    let store = Arc::new(InMemory::new());
    let task = tokio::spawn(run_sink(
        Arc::clone(&node),
        Arc::clone(&store) as _,
        config(3),
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;
    task.abort();
    let all: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    assert!(all.is_empty());
    assert_eq!(node.upload_errors(), 0);
}
