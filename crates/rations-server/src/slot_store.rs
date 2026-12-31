//! Where the pods of a cluster keep their one [`SlotTable`], and how a pod gets and follows it.
//!
//! A [`SlotStore`] holds at most one table. Every change is a [`replace`](SlotStore::replace) that
//! names the version it read, so of two pods that change the table at once one wins and the other
//! sees the winner's table. [`KubeSlotStore`] keeps it in a Kubernetes `ConfigMap`,
//! [`MemorySlotStore`] in memory, for tests.
//!
//! A pod starts with [`join_cluster`], which makes sure the table lists it, and then runs
//! [`follow_table`], which gives the pod's router every newer table.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

pub use crate::kube_slots::KubeSlotStore;
use crate::router::{Router, RouterError};
use crate::saved_table::TableArchive;
use crate::slots::SlotTable;

/// How long to wait after the store failed before it is asked again.
const RETRY: Duration = Duration::from_millis(500);

/// The store could not be reached, or what it holds is no slot table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotStoreError(pub String);

impl fmt::Display for SlotStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "slot table: {}", self.0)
    }
}

impl std::error::Error for SlotStoreError {}

/// What became of a [`SlotStore::replace`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Replaced {
    /// The store holds the new table.
    Written,
    /// Nothing was written: the store holds this table, not the one that was read.
    Lost(SlotTable),
}

/// Keeps the slot table of one cluster. See the module docs.
#[tonic::async_trait]
pub trait SlotStore: Send + Sync + 'static {
    /// The table as it is now; `None` if there is none yet.
    async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError>;

    /// Waits until the store holds a table with a version above `version`, and returns it.
    async fn newer(&self, version: u64) -> Result<SlotTable, SlotStoreError>;

    /// Writes `table` if the store still holds the table of version `read` (`None`: still holds
    /// none). Fails if the version of `table` is not above `read`.
    async fn replace(
        &self,
        read: Option<u64>,
        table: &SlotTable,
    ) -> Result<Replaced, SlotStoreError>;
}

/// Fails if `table` is no successor of the table of version `read`.
pub(crate) fn check_successor(read: Option<u64>, table: &SlotTable) -> Result<(), SlotStoreError> {
    match read {
        Some(read) if table.version() <= read => Err(SlotStoreError(format!(
            "version {} cannot replace version {read}",
            table.version()
        ))),
        _ => Ok(()),
    }
}

/// A slot table kept in memory, for the pods of one process.
///
/// ```
/// use rations_server::{MemorySlotStore, Replaced, SlotStore, SlotTable};
///
/// # tokio::runtime::Builder::new_current_thread().build()?.block_on(async {
/// let store = MemorySlotStore::default();
/// let first = SlotTable::first(vec![vec!["a:1".to_owned()]])?;
/// assert_eq!(store.replace(None, &first).await?, Replaced::Written);
/// // Whoever still thinks there is no table loses, and sees the one there is.
/// assert_eq!(store.replace(None, &first).await?, Replaced::Lost(first.clone()));
/// assert_eq!(store.read().await?, Some(first));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct MemorySlotStore {
    table: watch::Sender<Option<SlotTable>>,
}

impl Default for MemorySlotStore {
    fn default() -> Self {
        Self {
            table: watch::Sender::new(None),
        }
    }
}

#[tonic::async_trait]
impl SlotStore for MemorySlotStore {
    async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
        Ok(self.table.borrow().clone())
    }

    async fn newer(&self, version: u64) -> Result<SlotTable, SlotStoreError> {
        let mut changes = self.table.subscribe();
        let found = changes
            .wait_for(|table| table.as_ref().is_some_and(|t| t.version() > version))
            .await
            .map_err(|e| SlotStoreError(e.to_string()))?;
        found
            .clone()
            .ok_or_else(|| SlotStoreError("the table is gone".to_owned()))
    }

    async fn replace(
        &self,
        read: Option<u64>,
        table: &SlotTable,
    ) -> Result<Replaced, SlotStoreError> {
        check_successor(read, table)?;
        let mut outcome = Ok(Replaced::Written);
        self.table.send_if_modified(|held| {
            if held.as_ref().map(SlotTable::version) == read {
                *held = Some(table.clone());
                return true;
            }
            outcome = match held {
                Some(held) => Ok(Replaced::Lost(held.clone())),
                None => Err(SlotStoreError("the table is gone".to_owned())),
            };
            false
        });
        outcome
    }
}

/// The table a starting pod of `partition` uses, which lists the pod from then on.
///
/// `layout` is the cluster as the pod was told it: the addresses of the pods of each partition.
/// The first pod that finds no table writes the first one, made of `layout`. Later:
///
/// * where the addresses of a partition in the table differ from `layout`, the pod writes those of
///   `layout`; the slots stay as they are;
/// * if the pod's own partition is new, the pod adds it, and any before it that are missing, with
///   no slots.
///
/// A partition that only the table has is kept. While the store cannot be read or written, this
/// waits and tries again. Fails if a table cannot be made of `layout`, or if neither the table nor
/// `layout` has `partition`.
pub async fn join_cluster(
    store: &dyn SlotStore,
    partition: u32,
    layout: &[Vec<String>],
) -> Result<SlotTable, RouterError> {
    join(store, None, partition, layout).await
}

/// As [`join_cluster`], for a cluster with an S3 store: the first pod that finds no table makes the
/// first one of the table in `archive`, if there is one, so that it fits the data beside it.
///
/// Fails too, naming the right number, if `layout` does not have as many partitions as that table;
/// nothing is written then. Waits while `archive` cannot be read.
///
/// ```
/// use std::sync::Arc;
/// use rations_server::{join_saved_cluster, MemorySlotStore, SinkConfig, TableArchive};
///
/// # tokio::runtime::Builder::new_current_thread().enable_time().build()?.block_on(async {
/// let s3 = Arc::new(object_store::memory::InMemory::new());
/// let archive = TableArchive::new(s3, &SinkConfig::default());
/// let layout = [vec!["a:1".to_owned()]];
/// // Nothing is saved: as without the archive.
/// let table = join_saved_cluster(&MemorySlotStore::default(), &archive, 0, &layout).await?;
/// assert_eq!(table.holders(), [0]);
/// # Ok::<(), rations_server::RouterError>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn join_saved_cluster(
    store: &dyn SlotStore,
    archive: &TableArchive,
    partition: u32,
    layout: &[Vec<String>],
) -> Result<SlotTable, RouterError> {
    join(store, Some(archive), partition, layout).await
}

async fn join(
    store: &dyn SlotStore,
    archive: Option<&TableArchive>,
    partition: u32,
    layout: &[Vec<String>],
) -> Result<SlotTable, RouterError> {
    // Checked before anything is written.
    let first = SlotTable::first(layout.to_vec())?;
    let mut failures = Failures::default();
    loop {
        let stored = match store.read().await {
            Ok(stored) => stored,
            Err(e) => {
                failures.wait(&e).await;
                continue;
            }
        };
        let next = match &stored {
            Some(table) => match joined(table, partition, layout)? {
                None => return Ok(table.clone()),
                Some(next) => next,
            },
            None => {
                let saved = match archive {
                    Some(archive) => archive.newest().await,
                    None => Ok(None),
                };
                let made = match saved {
                    Ok(Some(saved)) => saved.table(layout.to_vec())?,
                    Ok(None) => first.clone(),
                    Err(e) => {
                        failures.wait(&SlotStoreError(e.0)).await;
                        continue;
                    }
                };
                if partition >= made.partitions() {
                    return Err(unknown_partition(partition));
                }
                made
            }
        };
        let read = stored.as_ref().map(SlotTable::version);
        match store.replace(read, &next).await {
            Ok(Replaced::Written) => return Ok(next),
            // Another pod was faster. Its table may lack what this pod knows.
            Ok(Replaced::Lost(_)) => {}
            Err(e) => failures.wait(&e).await,
        }
    }
}

/// `table` with what a pod of `partition` that was told `layout` adds to it, or `None` if there is
/// nothing to add.
fn joined(
    table: &SlotTable,
    partition: u32,
    layout: &[Vec<String>],
) -> Result<Option<SlotTable>, RouterError> {
    let own = usize::try_from(partition).unwrap_or(usize::MAX);
    let listed = table.pods().len();
    if own >= listed && own >= layout.len() {
        return Err(unknown_partition(partition));
    }
    let mut pods = table.pods().to_vec();
    for (held, told) in pods.iter_mut().zip(layout) {
        held.clone_from(told);
    }
    if own >= listed {
        pods.extend(layout[listed..=own].iter().cloned());
    }
    if pods == table.pods() {
        return Ok(None);
    }
    table.with_pods(pods).map(Some)
}

fn unknown_partition(partition: u32) -> RouterError {
    RouterError(format!(
        "this pod's partition {partition} is neither in the slot table nor among the partitions \
         the pod was given"
    ))
}

/// Gives `router` every newer table of `store`, for as long as the pod runs. While the store cannot
/// be read, the router keeps the table it has.
pub async fn follow_table(router: Arc<Router>, store: Arc<dyn SlotStore>) {
    let mut seen = router.table().version();
    let mut failures = Failures::default();
    loop {
        match store.newer(seen).await {
            Ok(table) => {
                failures = Failures::default();
                // Also when the router refuses it: only a newer one can be better.
                seen = table.version();
                match router.set_table(table) {
                    Ok(_) => eprintln!("rations-server: uses version {seen} of the slot table"),
                    Err(e) => eprintln!(
                        "rations-server: cannot use version {seen} of the slot table, keeps the \
                         one before: {e}"
                    ),
                }
            }
            Err(e) => failures.wait(&e).await,
        }
    }
}

/// Logs a failure once, not at every attempt, and waits before the next one.
#[derive(Default)]
struct Failures {
    last: Option<SlotStoreError>,
}

impl Failures {
    async fn wait(&mut self, error: &SlotStoreError) {
        if self.last.as_ref() != Some(error) {
            eprintln!("rations-server: {error}; trying again");
            self.last = Some(error.clone());
        }
        tokio::time::sleep(RETRY).await;
    }
}
