//! Every pod gives back the memory that deleted and expired records left behind ([`tend`]), one
//! shard at a time, whenever that is worth it
//! ([`Database::free_unused_memory`](rations::db::Database::free_unused_memory)). Nothing of it goes
//! through the log: master and replicas do it each for itself.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::pb::split_status::Step;
use crate::service::blocking;
use crate::Node;

/// How often a pod looks whether there is memory to give back.
const LOOK: Duration = Duration::from_secs(1);

/// The wait after a shard, before the next one: the writes that waited go on, and the
/// [probe](crate::MemoryProbe) takes a new reading.
const PAUSE: Duration = Duration::from_millis(100);

impl Node {
    /// Whether this pod still has memory to give back, so that its memory in use says more than
    /// its data takes.
    pub(crate) fn has_memory_to_free(&self) -> bool {
        // In this order: a shard that is freed no longer counts, but its old tables go after that.
        self.db.has_unused_memory() || self.freeing.is_locked()
    }

    /// Whether its memory in use is about to fall: it still deletes what its partition handed over,
    /// or has memory to give back.
    pub(crate) fn has_data_to_shed(&self) -> bool {
        self.is_cleaning() || self.has_memory_to_free()
    }

    /// Whether giving memory back must wait: for the end of the deletes after a hand-over, or
    /// because writes wait for a hand-over already or the data is being replaced. Snapshots and
    /// full syncs hold it up by themselves, in the database.
    fn keeps_memory(&self) -> bool {
        let switching = |split: crate::pb::SplitStatus| split.step() == Step::Switching;
        self.loading.load(std::sync::atomic::Ordering::Acquire)
            || self.is_restoring()
            || self.split.lock().is_some_and(switching)
            || self.is_cleaning()
    }

    /// Gives back the unused memory of one shard, if there is one where it is worth it now.
    fn free_memory(&self) -> bool {
        // Looked for before the lock: whoever finds that locked believes that memory is being freed.
        if !self.db.has_unused_memory() || self.keeps_memory() {
            return false;
        }
        let _freeing = self.freeing.lock();
        let freed = self.db.free_unused_memory();
        if freed {
            std::thread::sleep(PAUSE);
        }
        freed
    }
}

/// Gives back unused memory until `stop` turns `true`.
pub(crate) async fn tend(node: Arc<Node>, mut stop: watch::Receiver<bool>) {
    let work = async {
        loop {
            let worker = Arc::clone(&node);
            if !blocking(move || Ok(worker.free_memory()))
                .await
                .unwrap_or(false)
            {
                tokio::time::sleep(LOOK).await;
            }
        }
    };
    tokio::select! {
        () = work => {}
        _ = stop.wait_for(|stopped| *stopped) => {}
    }
}
