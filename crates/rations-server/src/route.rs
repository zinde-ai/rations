//! One call, one slot table: a call that one pod forwards or fans out to others uses the same
//! [`SlotTable`](crate::slots::SlotTable) everywhere, also while the pods briefly hold different
//! ones.
//!
//! The pod a client asks takes the table it has now, as a [`Route`], and sends its version with
//! every call to another pod ([`TABLE_VERSION`]). The pod that gets one:
//!
//! * reads the store first if its own table is older ([`Router::catch_up`]);
//! * refuses a key it does not own ([`Router::check_keys`]), whatever the versions;
//! * refuses its part of a call over all keys if its table is another one
//!   ([`Router::check_version`]).
//!
//! A pod that answers a call itself makes the same checks, also when a client asked it directly, and
//! after a read it makes them again. While slots change owner it may be in doubt about its own table;
//! see [`crate::gate`].
//!
//! A refusal is `FAILED_PRECONDITION` with the version of the refusing pod. If that is newer, the
//! asking pod reads the table and tries once more ([`one_table`], [`every_partition`]); refused
//! again, the call fails with `UNAVAILABLE`. A refused call has done nothing, so a write can be
//! sent again.
//!
//! A pod of a version that does not know this sends no version: its keys are checked, its fan-outs
//! are answered.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Request, Status};

use crate::orphan::NO_MASTER;
use crate::router::{Layout, Router, FORWARDED};
use crate::Node;

/// The metadata key of the version of the sender's slot table, in calls between pods and in their
/// refusals.
pub(crate) const TABLE_VERSION: &str = "x-rations-table-version";

/// The slot table that one call uses, and whether another pod refused it as too old.
#[derive(Debug)]
pub(crate) struct Route {
    /// `None`: the node has no router, and is partition 0 of 1.
    layout: Option<Arc<Layout>>,
    /// The newest version of a table that made a pod refuse this one; 0: none did.
    newer: AtomicU64,
}

impl Route {
    pub(crate) fn new(layout: Option<Arc<Layout>>) -> Self {
        Self {
            layout,
            newer: AtomicU64::new(0),
        }
    }

    /// The same table, for a part of the call whose refusal must be told from the others'.
    pub(crate) fn part(&self) -> Self {
        Self::new(self.layout.clone())
    }

    pub(crate) fn layout(&self) -> Option<&Layout> {
        self.layout.as_deref()
    }

    pub(crate) fn version(&self) -> u64 {
        self.layout.as_ref().map_or(0, |l| l.table.version())
    }

    /// The partitions that hold keys, in order: the ones a call over all keys asks.
    pub(crate) fn holders(&self) -> &[u32] {
        self.layout.as_ref().map_or(&[0], |l| l.table.holders())
    }

    /// Whether some partition holds no slot, and so may be about to get some.
    pub(crate) fn has_waiting(&self) -> bool {
        self.layout.as_ref().is_some_and(|l| l.table.has_waiting())
    }

    /// The partition that holds `key`.
    pub(crate) fn partition_of(&self, key: &str) -> u32 {
        self.layout
            .as_ref()
            .map_or(0, |l| l.table.partition_of(key))
    }

    /// Whether a pod refused this table because it has a newer one.
    pub(crate) fn is_stale(&self) -> bool {
        self.newer.load(Ordering::Relaxed) > 0
    }

    /// Notes what `part` was refused for.
    pub(crate) fn note(&self, part: &Self) {
        let newer = part.newer.load(Ordering::Relaxed);
        self.newer.fetch_max(newer, Ordering::Relaxed);
    }

    /// Marks a request as forwarded, by this table: its receiver answers it itself.
    pub(crate) fn mark<T>(&self, request: &mut Request<T>) {
        let metadata = request.metadata_mut();
        metadata.insert(FORWARDED, MetadataValue::from_static("1"));
        metadata.insert(TABLE_VERSION, MetadataValue::from(self.version()));
    }

    /// [`mark`](Self::mark) for a read. `no_master`: no pod answered it as the master, so that a
    /// replica may ([`Router::read`]).
    pub(crate) fn mark_read<T>(&self, request: &mut Request<T>, no_master: bool) {
        self.mark(request);
        if no_master {
            let metadata = request.metadata_mut();
            metadata.insert(NO_MASTER, MetadataValue::from_static("1"));
        }
    }

    /// The error for a call that needs a newer table than this, of `version` or above.
    fn outdated(&self, version: u64) -> Status {
        self.newer.fetch_max(version, Ordering::Relaxed);
        Status::unavailable("the slot table changed during the call; try again")
    }

    /// [`outdated`](Self::outdated) if `status` is the refusal of a pod with a newer table.
    pub(crate) fn refused(&self, status: &Status) -> Option<Status> {
        if status.code() != Code::FailedPrecondition {
            return None;
        }
        let version = version_in(status.metadata()).filter(|&v| v > self.version())?;
        Some(self.outdated(version))
    }
}

/// The version of a slot table in the metadata of a call or a refusal.
pub(crate) fn version_in(metadata: &MetadataMap) -> Option<u64> {
    metadata.get(TABLE_VERSION)?.to_str().ok()?.parse().ok()
}

impl Router {
    /// The table as it is now, for one call.
    pub(crate) fn route(&self) -> Route {
        Route::new(Some(self.layout()))
    }

    /// Before a call from another pod is answered: reads the store if the sender's table is newer
    /// than this pod's. Returns the sender's version, `None` if it sent none.
    pub(crate) async fn catch_up(&self, metadata: &MetadataMap) -> Option<u64> {
        let version = version_in(metadata)?;
        self.refresh(version).await;
        Some(version)
    }

    fn refusal(&self, version: u64, why: String) -> Status {
        let mut metadata = MetadataMap::new();
        metadata.insert(TABLE_VERSION, MetadataValue::from(version));
        Status::with_metadata(Code::FailedPrecondition, why, metadata)
    }

    /// Fails if this pod's partition does not hold one of `keys`: it must not store a key that
    /// nobody would find there, nor say that a key it does not hold is missing.
    pub(crate) fn check_keys<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), Status> {
        let table = self.table();
        let partition = self.partition();
        match keys
            .into_iter()
            .find(|k| table.partition_of(k) != partition)
        {
            None => Ok(()),
            Some(key) => Err(self.refusal(
                table.version(),
                format!("key '{key}' does not belong to partition {partition}"),
            )),
        }
    }

    /// Fails if this pod's table is not the sender's of `version` ([`catch_up`](Self::catch_up)):
    /// for a part of a call over all keys.
    pub(crate) fn check_version(&self, version: Option<u64>) -> Result<(), Status> {
        let own = self.table().version();
        match version {
            Some(version) if version < own => Err(self.refusal(
                own,
                format!("version {version} of the slot table is replaced by version {own}"),
            )),
            Some(version) if version > own => Err(Status::unavailable(format!(
                "this pod has version {own} of the slot table and cannot read version {version}"
            ))),
            _ => Ok(()),
        }
    }

    /// Fails if this pod has another table than `route` by now: for what it does itself in a call
    /// that asks other pods too.
    pub(crate) fn check_route(&self, route: &Route) -> Result<(), Status> {
        let own = self.table().version();
        if own == route.version() {
            Ok(())
        } else {
            Err(route.outdated(own))
        }
    }
}

/// The checks after a read: what was read counts only if the table is still in force. They read the
/// store if this pod is in doubt about that ([`Router::settle`]).
impl Router {
    /// [`check_keys`](Self::check_keys) after a read.
    pub(crate) async fn recheck_keys(&self, keys: &[&str]) -> Result<(), Status> {
        self.settle(Some(keys)).await?;
        self.check_keys(keys.iter().copied())
    }

    /// [`check_version`](Self::check_version) after a read.
    pub(crate) async fn recheck_version(&self, version: Option<u64>) -> Result<(), Status> {
        self.settle(None).await?;
        self.check_version(version)
    }

    /// [`check_route`](Self::check_route) after a read of `keys`; `None`: of all.
    pub(crate) async fn recheck_route(
        &self,
        route: &Route,
        keys: Option<&[&str]>,
    ) -> Result<(), Status> {
        self.settle(keys).await?;
        self.check_route(route)
    }
}

impl Node {
    /// The slot table as it is now, for one call.
    pub(crate) fn route(&self) -> Route {
        match &self.router {
            Some(router) => router.route(),
            None => Route::new(None),
        }
    }

    /// The table to try again with after `route` was refused, read from the store if this pod does
    /// not have it; `None` if `route` was not refused, or there is no newer table to be had.
    pub(crate) async fn newer_route(&self, route: &Route) -> Option<Route> {
        let router = self.router.as_ref().filter(|_| route.is_stale())?;
        router.refresh(route.newer.load(Ordering::Relaxed)).await;
        let next = router.route();
        (next.version() > route.version()).then_some(next)
    }
}

/// Runs `attempt` with one table, and once more from the start if a pod refused that as too old:
/// for a call on one key, and for a read over all keys.
pub(crate) async fn one_table<T, F, Fut>(node: &Node, attempt: F) -> T
where
    F: Fn(Arc<Route>) -> Fut,
    Fut: Future<Output = T>,
{
    let route = Arc::new(node.route());
    let answer = attempt(Arc::clone(&route)).await;
    match node.newer_route(&route).await {
        Some(next) => attempt(Arc::new(next)).await,
        None => answer,
    }
}

/// Runs `change` for every partition that holds keys, side by side: the answers in the order of the
/// partitions. If some refuse the table as too old, only those, and the partitions that the newer
/// table adds, are asked again: the others have made the change.
pub(crate) async fn every_partition<T, F, Fut>(node: &Node, change: F) -> Vec<T>
where
    F: Fn(Arc<Route>, u32) -> Fut,
    Fut: Future<Output = T>,
{
    let ask = |route: &Route, partitions: Vec<u32>| {
        let calls: Vec<_> = partitions
            .into_iter()
            .map(|partition| {
                let part = Arc::new(route.part());
                let call = change(Arc::clone(&part), partition);
                async move { (partition, call.await, part) }
            })
            .collect();
        futures::future::join_all(calls)
    };
    let route = node.route();
    let mut answers = ask(&route, route.holders().to_vec()).await;
    for (_, _, part) in &answers {
        route.note(part);
    }
    if let Some(next) = node.newer_route(&route).await {
        answers.retain(|(_, _, part)| !part.is_stale());
        let done: Vec<u32> = answers.iter().map(|&(partition, _, _)| partition).collect();
        let left = next.holders().iter().filter(|p| !done.contains(p));
        answers.extend(ask(&next, left.copied().collect()).await);
        answers.sort_by_key(|&(partition, _, _)| partition);
    }
    answers.into_iter().map(|(_, answer, _)| answer).collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use super::*;
    use crate::router::RouterConfig;
    use crate::slot_store::{Replaced, SlotStore, SlotStoreError};
    use crate::slots::SlotTable;

    /// A store that is slow and has no answer.
    #[derive(Default)]
    struct Away(AtomicUsize);

    #[tonic::async_trait]
    impl SlotStore for Away {
        async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Err(SlotStoreError("away".to_owned()))
        }

        async fn newer(&self, _: u64) -> Result<SlotTable, SlotStoreError> {
            std::future::pending().await
        }

        async fn replace(&self, _: Option<u64>, _: &SlotTable) -> Result<Replaced, SlotStoreError> {
            Err(SlotStoreError("away".to_owned()))
        }
    }

    fn router() -> Router {
        Router::new(RouterConfig::new(0, vec![vec!["a:1".to_owned()]])).unwrap()
    }

    #[tokio::test]
    async fn calls_that_need_a_newer_table_share_the_reads_of_the_store() {
        let store = Arc::new(Away::default());
        let router = router().with_store(Arc::clone(&store) as _);
        // Not older: nothing to read.
        router.refresh(1).await;
        assert_eq!(store.0.load(Ordering::SeqCst), 0);
        futures::future::join_all((0..50).map(|_| router.refresh(2))).await;
        let reads = store.0.load(Ordering::SeqCst);
        assert!((1..=2).contains(&reads), "{reads}");
        // A later call reads again.
        router.refresh(2).await;
        assert_eq!(store.0.load(Ordering::SeqCst), reads + 1);
    }

    #[tokio::test]
    async fn only_a_refusal_with_a_newer_version_makes_a_route_stale() {
        let router = router();
        let route = router.route();
        let refused = |version| route.refused(&router.refusal(version, "no".to_owned()));
        assert!(refused(1).is_none());
        let plain = Status::failed_precondition("a replica");
        assert!(route.refused(&plain).is_none());
        assert!(!route.is_stale());
        assert_eq!(refused(2).unwrap().code(), Code::Unavailable);
        assert!(route.is_stale());

        // The part of a fan-out: this version, or none.
        assert!(router.check_version(None).is_ok());
        assert!(router.check_version(Some(1)).is_ok());
        let code = |version| router.check_version(Some(version)).unwrap_err().code();
        assert_eq!(code(0), Code::FailedPrecondition);
        assert_eq!(code(2), Code::Unavailable);
    }
}
