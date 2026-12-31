//! What a node tells about its local snapshots: when the last one was written, why the newest try
//! failed, and how many of the interval have failed.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use rations::db::{Database, SnapshotFailed};

/// The most bytes of an error in the status: a replica sends it with every report to its master.
const ERROR_BYTES: usize = 256;

/// Counts the snapshots of the interval that failed. It is shared by the database, which reports
/// them, and the node, whose metrics have the number.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations_server::{Node, SnapshotFailures};
///
/// let failures = SnapshotFailures::default();
/// let config = Config {
///     snapshot_failed: Some(failures.report()),
///     ..Config::default()
/// };
/// let node = Node::new(Database::new(config), "node-0").with_snapshot_failures(failures);
/// # let _ = node;
/// ```
#[derive(Clone, Debug, Default)]
pub struct SnapshotFailures(Arc<AtomicU64>);

impl SnapshotFailures {
    /// For [`rations::db::Config::snapshot_failed`]: counts each failure and prints its error to
    /// stderr.
    #[must_use]
    pub fn report(&self) -> SnapshotFailed {
        let count = Arc::clone(&self.0);
        SnapshotFailed::new(move |error| {
            count.fetch_add(1, Ordering::Relaxed);
            eprintln!("rations-server: snapshot failed: {error}");
        })
    }

    /// How many have failed.
    pub(crate) fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// The last local snapshot of a pod as `ClusterStatus` tells it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct SnapshotNote {
    /// When it was written, in milliseconds since the Unix epoch; 0: none, or unknown.
    pub(crate) unix_ms: u64,
    /// Why the newest try failed; empty if it did not.
    pub(crate) error: String,
}

impl SnapshotNote {
    /// That of `db`; nothing without a snapshot directory.
    pub(crate) fn of(db: &Database) -> Self {
        let last = db.last_snapshot().unwrap_or_default();
        let since = last
            .written
            .and_then(|at| at.duration_since(UNIX_EPOCH).ok());
        Self {
            unix_ms: since.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
            error: cut(last.error.unwrap_or_default()),
        }
    }
}

/// `text`, cut to [`ERROR_BYTES`] between two characters.
fn cut(mut text: String) -> String {
    let mut end = text.len().min(ERROR_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_is_cut_between_two_characters() {
        assert_eq!(cut(String::new()), "");
        assert_eq!(cut("short".to_owned()), "short");
        assert_eq!(cut("a".repeat(256)).len(), 256);
        assert_eq!(cut("a".repeat(257)).len(), 256);
        assert_eq!(cut("a".repeat(255) + "\u{e9}"), "a".repeat(255));
    }
}
