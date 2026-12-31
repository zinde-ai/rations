//! The slot table in the S3 store, beside the snapshots, so that a new cluster can load a store that
//! was written after a split.
//!
//! Each change is a new object, `<prefix>/<cluster>/slots/<number>.table`, and the one with the
//! highest number counts. [`TableArchive`] reads and creates them; a restored cluster starts from the
//! newest ([`join_saved_cluster`](crate::join_saved_cluster)).
//!
//! The table in the store must fit the data beside it at any moment. So while slots change owner:
//!
//! 1. the new partition has everything in the store before the cluster's table is replaced
//!    ([`hand_over`](crate::hand_over()));
//! 2. then the master of the new partition saves the table (`keep_saved`). Until it has, the saved
//!    one says that the old partition has the records, and its part of the store still has them;
//! 3. only then the old partition deletes them (`Node::table_is_saved`).
//!
//! A pod of a version that knows splits but no saved table does not wait for step 3. So the first
//! table is saved, and a split begins, only once no pod of the cluster runs one.
//!
//! A number is created only if it does not exist, after its writer has read the number before and
//! then the cluster's table. So a table that comes late never counts more than a newer one.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};

use crate::router::{Router, RouterError};
use crate::sink::{cluster_dir, join_path, report, stored_up_to, SinkConfig, SinkError};
use crate::slots::{SlotTable, FIRST_VERSION};
use crate::split::all_save_tables;
use crate::Node;

/// How often a master looks whether the table has changed.
const POLL: Duration = Duration::from_millis(50);
/// The first and the longest wait before a table that is not saved yet is looked at again.
const RETRY_START: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(5);
/// How long the cluster's table may take to be read, and the partition's data to be uploaded.
const ANSWER: Duration = Duration::from_secs(5);
/// The first line of the object.
const HEADER: &str = "rations slot table 1";

/// What the store keeps of a [`SlotTable`]: all but the addresses of the pods, the version and the
/// split under way.
///
/// ```
/// use rations_server::{SavedTable, SlotTable};
///
/// let pods = |name: &str| vec![vec![format!("{name}-0:1")], vec![format!("{name}-1:1")]];
/// let saved = SavedTable::of(&SlotTable::first(pods("old"))?);
/// assert_eq!(saved.partitions(), 2);
/// let table = saved.table(pods("new"))?;
/// assert_eq!(table.pods(), pods("new"));
/// // A table of another number of partitions cannot be made of it.
/// let error = saved.table(pods("new")[..1].to_vec()).unwrap_err();
/// assert!(error.to_string().contains("set `partitions` to 2"));
/// # Ok::<(), rations_server::RouterError>(())
/// ```
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SavedTable {
    partitions: u32,
    moved: bool,
    slots: Vec<u32>,
}

impl SavedTable {
    /// What is saved of `table`.
    pub fn of(table: &SlotTable) -> Self {
        Self {
            partitions: table.partitions(),
            moved: table.has_moved(),
            slots: table.slots().to_vec(),
        }
    }

    /// The number of partitions, those without a slot included.
    pub fn partitions(&self) -> u32 {
        self.partitions
    }

    /// The first table of a new cluster with these pods per partition, which loads the data beside
    /// this one. Fails, naming the right number, if there are not as many partitions.
    pub fn table(&self, pods: Vec<Vec<String>>) -> Result<SlotTable, RouterError> {
        if pods.len() != self.partitions as usize {
            return Err(RouterError(format!(
                "the S3 store holds the data of a cluster of {} partitions, but this one has {}: \
                 set `partitions` to {}; nothing was changed. To start without that data, use \
                 another prefix or cluster name in the store",
                self.partitions,
                pods.len(),
                self.partitions
            )));
        }
        let table = SlotTable::new(FIRST_VERSION, self.slots.clone(), pods)?;
        Ok(match self.moved {
            true => table.since_moved(),
            false => table,
        })
    }

    /// Whether `partition` holds the same slots here as in `table`.
    fn agrees(&self, table: &SlotTable, partition: u32) -> bool {
        let mut both = self.slots.iter().zip(table.slots());
        both.all(|(&saved, &held)| (saved == partition) == (held == partition))
    }

    fn encode(&self) -> String {
        let slots: Vec<String> = self.slots.iter().map(u32::to_string).collect();
        format!(
            "{HEADER}\npartitions {}\nmoved {}\nslots {}\n",
            self.partitions,
            self.moved,
            slots.join(",")
        )
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut lines = std::str::from_utf8(bytes).ok()?.lines();
        if lines.next()? != HEADER {
            return None;
        }
        let mut value = |key: &str| lines.next()?.strip_prefix(key)?.strip_prefix(' ');
        let partitions = value("partitions")?.parse().ok()?;
        let moved = value("moved")?.parse().ok()?;
        let slots = value("slots")?.split(',').map(|slot| slot.parse().ok());
        let slots = slots.collect::<Option<Vec<u32>>>()?;
        let whole = slots.len() == crate::SLOTS as usize && slots.iter().all(|&p| p < partitions);
        whole.then_some(Self {
            partitions,
            moved,
            slots,
        })
    }
}

/// The saved slot tables of one cluster in the S3 store. See the module docs.
///
/// ```
/// use std::sync::Arc;
/// use rations_server::{SinkConfig, TableArchive};
///
/// # tokio::runtime::Builder::new_current_thread().build()?.block_on(async {
/// let store = Arc::new(object_store::memory::InMemory::new());
/// let archive = TableArchive::new(store, &SinkConfig::default());
/// // No cluster has saved one yet.
/// assert_eq!(archive.newest().await?, None);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
pub struct TableArchive {
    store: Arc<dyn ObjectStore>,
    dir: String,
}

impl TableArchive {
    /// The tables of the cluster that `config` names, whatever its partition.
    pub fn new(store: Arc<dyn ObjectStore>, config: &SinkConfig) -> Self {
        let dir = join_path(&[&cluster_dir(config), "slots"]);
        Self { store, dir }
    }

    /// The table that counts, `None` if none was ever saved. Fails if the store cannot be read or
    /// the table is damaged: an older one would not fit the data.
    pub async fn newest(&self) -> Result<Option<SavedTable>, SinkError> {
        Ok(self.numbered().await?.map(|(_, table)| table))
    }

    fn path(&self, number: u64) -> Path {
        Path::from(format!("{}/{number:020}.table", self.dir))
    }

    async fn numbered(&self) -> Result<Option<(u64, SavedTable)>, SinkError> {
        let error = |e| SinkError(format!("reading the saved slot table: {e}"));
        let dir = Path::from(self.dir.clone());
        let objects: Vec<_> = self
            .store
            .list(Some(&dir))
            .try_collect()
            .await
            .map_err(error)?;
        let number = |path: &Path| path.filename()?.strip_suffix(".table")?.parse().ok();
        let newest = objects.iter().filter_map(|o| number(&o.location)).max();
        let Some(newest) = newest else {
            return Ok(None);
        };
        let path = self.path(newest);
        let bytes = self.store.get(&path).await.map_err(error)?;
        let bytes = bytes.bytes().await.map_err(error)?;
        match SavedTable::decode(&bytes) {
            Some(table) => Ok(Some((newest, table))),
            None => Err(SinkError(format!("{path} is not a valid slot table"))),
        }
    }

    /// Saves `table` under `number`; `false` if there is one with that number.
    async fn create(&self, number: u64, table: &SavedTable) -> Result<bool, SinkError> {
        let payload = PutPayload::from(table.encode());
        let options = PutMode::Create.into();
        match self
            .store
            .put_opts(&self.path(number), payload, options)
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(SinkError(format!("saving the slot table: {e}"))),
        }
    }
}

impl Node {
    /// Whether a restore from the store would look for the records of this partition where they
    /// are now. Always `true` without an S3 sink or a slot table that can change.
    pub(crate) fn table_is_saved(&self) -> bool {
        let Some(router) = self.router.as_ref().filter(|r| r.store().is_some()) else {
            return true;
        };
        if !self.sink.is_on() {
            return true;
        }
        let table = router.table();
        match &*self.sink.saved.lock() {
            Some(saved) => saved.agrees(&table, self.partition),
            // A restore without a saved table takes the first one.
            None => !table.has_moved(),
        }
    }
}

/// Keeps the newest table of the cluster in `archive`, for as long as the future runs, and tells
/// the node what is there ([`Node::table_is_saved`]). Only a master does anything.
pub(crate) async fn keep_saved(node: &Node, archive: &TableArchive) {
    let Some(router) = node.router.as_ref().filter(|r| r.store().is_some()) else {
        return;
    };
    // The table that the waits are about.
    let mut pending = None;
    let mut wait = RETRY_START;
    // The last reason why the first table is not saved, logged once.
    let mut said = String::new();
    loop {
        if !node.is_leading() {
            *node.sink.saved.lock() = None;
        }
        let now = SavedTable::of(&router.table());
        if !node.is_leading()
            || router.gate.in_doubt()
            || node.sink.saved.lock().as_ref() == Some(&now)
        {
            tokio::time::sleep(POLL).await;
            continue;
        }
        if pending.as_ref() != Some(&now) {
            pending = Some(now);
            wait = RETRY_START;
        }
        if let Err(e) = save(node, router, archive, &mut said).await {
            report(node, &e);
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(RETRY_MAX);
    }
}

/// Looks at what is saved, and saves the table of the cluster if that is another one and this is
/// the pod to do it.
async fn save(
    node: &Node,
    router: &Router,
    archive: &TableArchive,
    said: &mut String,
) -> Result<(), SinkError> {
    let term = node.term();
    // In this order: see the module docs.
    let newest = archive.numbered().await?;
    let (number, newest) = newest.map_or((0, None), |(number, table)| (number, Some(table)));
    node.sink.saved.lock().clone_from(&newest);
    let Some(store) = router.store() else {
        return Ok(());
    };
    // If it cannot be read, whoever follows the table says what is wrong.
    let read = || async {
        let answer = tokio::time::timeout(ANSWER, store.read()).await;
        answer.ok()?.ok()?
    };
    let Some(held) = read().await else {
        return Ok(());
    };
    let table = SavedTable::of(&held);
    // New partitions get their slots in the order of their numbers, so the last one with slots is
    // the one whose data the store may still lack.
    if newest.as_ref() == Some(&table) || held.holders().last() != Some(&node.partition) {
        return Ok(());
    }
    // A cluster with the wrong number of partitions refuses the data in the store, but not
    // everywhere. Its table must not be the one that the right number is measured by. And while a pod
    // of an older version may lead, slots can move without a new table: none is better than a wrong one.
    if newest.is_none() {
        if let Err(why) = all_save_tables(router, &held).await {
            if why != *said {
                eprintln!("rations-server: the slot table is not saved in the S3 store yet: {why}");
                *said = why;
            }
            return Ok(());
        }
        said.clear();
    }
    let deadline = Instant::now() + ANSWER;
    if !stored_up_to(node, node.db.latest_lsn(), deadline).await {
        return Ok(());
    }
    // The pods may have taken long to answer, and the store to get the data. The answers and the data
    // are about the table read before.
    if read().await.map(|table| table.version()) != Some(held.version()) {
        return Ok(());
    }
    if !node.is_leading() || node.term() != term {
        return Ok(());
    }
    let number = number
        .checked_add(1)
        .ok_or_else(|| SinkError("no number is left for a slot table".to_owned()))?;
    if archive.create(number, &table).await? {
        *node.sink.saved.lock() = Some(table);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::slot_store::{Replaced, SlotStore, SlotStoreError};
    use crate::RouterConfig;

    fn table() -> SlotTable {
        let pods = |n: u32| (0..n).map(|p| vec![format!("p{p}:1")]).collect::<Vec<_>>();
        let table = SlotTable::first(pods(2)).unwrap().with_pods(pods(3));
        table.unwrap().with_moved(&[0, 4], 2).unwrap()
    }

    #[test]
    fn a_saved_table_reads_back_and_a_damaged_one_does_not() {
        let saved = SavedTable::of(&table());
        let text = saved.encode();
        assert_eq!(SavedTable::decode(text.as_bytes()), Some(saved.clone()));
        let pods = vec![vec!["a:1".to_owned()]; 3];
        let again = saved.table(pods).unwrap();
        assert_eq!(again.slots(), table().slots());
        assert!(again.has_moved());
        for bad in [
            text[..text.len() - 4].to_owned(),
            text.replace("table 1", "table 2"),
            text.replace("partitions 3", "partitions 2"),
            text.replace("moved true", "moved maybe"),
            String::new(),
        ] {
            assert_eq!(SavedTable::decode(bad.as_bytes()), None, "{bad:.60}");
        }
    }

    #[test]
    fn a_partition_agrees_with_a_table_that_moved_only_the_slots_of_others() {
        let before = SavedTable::of(&table());
        let after = table().with_moved(&[2], 2).unwrap();
        assert!(before.agrees(&after, 1));
        assert!(!before.agrees(&after, 0) && !before.agrees(&after, 2));
    }

    #[tokio::test]
    async fn a_number_is_given_once_and_the_highest_counts() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let archive = TableArchive::new(store, &SinkConfig::default());
        let moved = SavedTable::of(&table());
        let first = SavedTable::of(&SlotTable::first(vec![vec!["a:1".to_owned()]]).unwrap());
        assert!(archive.create(9, &first).await.unwrap());
        assert!(archive.create(10, &moved).await.unwrap());
        assert!(!archive.create(10, &first).await.unwrap());
        // One that was on its way for long.
        assert!(archive.create(8, &first).await.unwrap());
        assert_eq!(archive.numbered().await.unwrap(), Some((10, moved)));
    }

    /// Answers the second read, and only that, with the next version of the table.
    struct ChangesOnce {
        table: SlotTable,
        reads: AtomicU32,
    }

    #[tonic::async_trait]
    impl SlotStore for ChangesOnce {
        async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
            let second = self.reads.fetch_add(1, Ordering::Relaxed) == 1;
            let next = || self.table.with_pods(vec![vec!["other:1".to_owned()]]);
            Ok(Some(match second {
                true => next().unwrap(),
                false => self.table.clone(),
            }))
        }

        async fn newer(&self, _: u64) -> Result<SlotTable, SlotStoreError> {
            std::future::pending().await
        }

        async fn replace(&self, _: Option<u64>, _: &SlotTable) -> Result<Replaced, SlotStoreError> {
            Err(SlotStoreError("read only".to_owned()))
        }
    }

    /// The archive has a table already, so no pod is asked: only the wait for the data is long.
    #[tokio::test]
    async fn a_table_that_changes_while_the_store_gets_the_data_is_not_saved() {
        let held = SlotTable::first(vec![vec!["a:1".to_owned()]]).unwrap();
        let store = Arc::new(ChangesOnce {
            table: held.clone(),
            reads: AtomicU32::new(0),
        });
        let router = Router::new(RouterConfig::of_table(0, &held)).unwrap();
        let router = Arc::new(router.with_store(Arc::clone(&store) as _));
        let db = rations::db::Database::new(rations::db::Config {
            log_enabled: true,
            ..Default::default()
        });
        let schema = rations::schema::Schema::new();
        db.create_collection("items", schema).unwrap();
        let node = Node::new(db, "a").with_router(Arc::clone(&router));
        let bucket = Arc::new(object_store::memory::InMemory::new());
        let archive = TableArchive::new(bucket, &SinkConfig::default());
        let other = SavedTable::of(&table());
        assert!(archive.create(1, &other).await.unwrap());

        let mut said = String::new();
        let reads = || store.reads.load(Ordering::Relaxed);
        let upload = async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            // The second read comes only when the store has the data.
            assert_eq!(reads(), 1);
            let written = node.db.latest_lsn();
            assert!(written > 0);
            node.sink
                .last_uploaded_lsn
                .store(written, Ordering::Release);
        };
        let (first, ()) = tokio::join!(save(&node, &router, &archive, &mut said), upload);
        first.unwrap();
        assert_eq!(reads(), 2);
        assert_eq!(archive.numbered().await.unwrap(), Some((1, other)));
        save(&node, &router, &archive, &mut said).await.unwrap();
        let saved = Some((2, SavedTable::of(&held)));
        assert_eq!(archive.numbered().await.unwrap(), saved);
    }

    #[tokio::test]
    async fn a_table_that_changes_while_the_pods_are_asked_is_not_saved() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let table = SlotTable::first(vec![vec![addr]]).unwrap();
        let store = Arc::new(ChangesOnce {
            table: table.clone(),
            reads: AtomicU32::new(0),
        });
        let router = Router::new(RouterConfig::of_table(0, &table)).unwrap();
        let router = Arc::new(router.with_store(Arc::clone(&store) as _));
        let db = rations::db::Database::new(rations::db::Config::default());
        let node = Arc::new(Node::new(db, "a").with_router(Arc::clone(&router)));
        let serving = tokio::spawn(crate::serve(
            Arc::clone(&node),
            listener,
            std::future::pending(),
        ));
        let bucket = Arc::new(object_store::memory::InMemory::new());
        let archive = TableArchive::new(bucket, &SinkConfig::default());

        let mut said = String::new();
        save(&node, &router, &archive, &mut said).await.unwrap();
        // The pods agreed: the table is what held it back.
        assert_eq!(
            (said.as_str(), store.reads.load(Ordering::Relaxed)),
            ("", 2)
        );
        assert_eq!(archive.newest().await.unwrap(), None);
        save(&node, &router, &archive, &mut said).await.unwrap();
        let saved = archive.newest().await.unwrap();
        assert_eq!(saved, Some(SavedTable::of(&table)));
        serving.abort();
    }
}
