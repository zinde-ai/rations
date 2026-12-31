//! A run of logged record changes, applied on several threads: the shards side by side.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use parking_lot::Mutex;

use crate::collection::Collection;
use crate::db::Database;
use crate::leaving::View;
use crate::lock::ShardWrite;
use crate::log::{LogEntry, LogOp};
use crate::registry::INDEXES;
use crate::shard::Shard;
use crate::{Error, Result};

/// Fewer changes than this are not worth the threads.
const MIN_RUN: usize = 64;
/// The most changes of one run: reads of the shards it touches wait for all of it.
const MAX_RUN: usize = 4096;

/// The CPUs of this process, asked once: the answer is read from files.
fn cpus() -> usize {
    static CPUS: OnceLock<usize> = OnceLock::new();
    *CPUS.get_or_init(|| std::thread::available_parallelism().map_or(1, std::num::NonZero::get))
}

/// Write-locks the shards of `groups`, in their order. While a snapshot holds one of them none is
/// held, or the reads of the others would wait for the snapshot too.
fn lock_all<'a>(collections: &'a [Collection], groups: &[Group]) -> Vec<ShardWrite<'a>> {
    loop {
        let mut locks = Vec::with_capacity(groups.len());
        let mut busy = None;
        for (collection, shard, _) in groups {
            match collections[*collection].lock_shard_unless_snapshot(*shard) {
                Some(lock) => locks.push(lock),
                None => {
                    busy = Some((*collection, *shard));
                    break;
                }
            }
        }
        let Some((collection, shard)) = busy else {
            return locks;
        };
        drop(locks);
        // Waits for the snapshot to be done with it, holding nothing else.
        drop(collections[collection].lock_shard(shard));
    }
}

/// The changes of a run for one shard: their places in the run, in order.
type Group = (usize, usize, Vec<usize>);

impl Database {
    /// Applies the leading entries of `entries` that each change one record, those of different
    /// shards at the same time, and returns how many it applied. The log gets them with the
    /// numbers and in the order they have here, whatever its newest entry was before.
    ///
    /// It is for a replica that is behind. A run ends before an entry that does not follow the one
    /// before by 1, that creates or drops a collection, that changes the collection of the index
    /// definitions, or whose collection is missing. It applies nothing (0) if the run is too short to
    /// pay, on one CPU, while an index is being altered, or while
    /// [`apply_resuming`](Self::apply_resuming) still skips what a snapshot holds: apply the next
    /// entry by itself then. The caller applies nothing else meanwhile.
    ///
    /// The shards it touches stay write-locked until the log has the entries, so a snapshot never
    /// reads a shard that the log is behind. After an entry that fails, with the error of
    /// [`apply`](Self::apply), the number is that of the entries before it, which alone are logged;
    /// later entries of other shards may have been applied too, so apply the log again from there.
    ///
    /// The replica must refuse merges on missing records ([`Database::refuse_missing`]), as a
    /// server does: otherwise such a merge in a run is logged as a merge, not as a new record.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let config = Config { log_enabled: true, ..Config::default() };
    /// let primary = Database::new(config.clone());
    /// let items = primary.create_collection("items", Schema::new())?;
    /// for n in 0..100 {
    ///     items.insert(&format!("k{n}"), &[("name", b"lamp")])?;
    /// }
    /// let entries = primary.log_from(1).unwrap_or_default();
    ///
    /// let replica = Database::new(config);
    /// let mut rest = entries.as_slice();
    /// while let Some(entry) = rest.first() {
    ///     let (applied, result) = replica.apply_run(rest);
    ///     result?;
    ///     if applied == 0 {
    ///         replica.apply(entry)?;
    ///     }
    ///     rest = &rest[applied.max(1)..];
    /// }
    /// assert_eq!(replica.log_from(1), Some(entries));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn apply_run(&self, entries: &[LogEntry]) -> (usize, Result<()>) {
        // Looked at first: it costs nothing to the entries that come one at a time.
        if entries.len() < MIN_RUN {
            return (0, Ok(()));
        }
        let threads = cpus();
        if threads < 2 || self.is_resuming() || self.is_altering() {
            return (0, Ok(()));
        }
        // What did not pay when it was looked at is not read again for each of its entries.
        let first = entries.first().map_or(0, |entry| entry.lsn);
        let (from, to) = *self.no_run.lock();
        if (from..to).contains(&first) {
            return (0, Ok(()));
        }
        let (collections, groups, len) = self.cut_run(entries);
        if len < MIN_RUN || groups.len() < 2 {
            *self.no_run.lock() = (first, first.saturating_add(len as u64));
            return (0, Ok(()));
        }
        let run = &entries[..len];

        let mut locks = lock_all(&collections, &groups);
        let mut work: Vec<_> = locks
            .iter_mut()
            .zip(&groups)
            .map(|(lock, (collection, _, at))| (&mut **lock, *collection, at))
            .collect();
        // The longest is taken first, from the end.
        work.sort_by_key(|(_, _, at)| at.len());
        let threads = threads.min(work.len());
        let queue = Mutex::new(work);
        let failed_at = AtomicUsize::new(len);
        let failure: Mutex<Option<(usize, Error)>> = Mutex::new(None);
        let logs = self.has_log();
        let bodies: Mutex<Vec<(usize, Vec<u8>)>> = Mutex::new(Vec::new());
        let apply_shards = || {
            let mut encoded = Vec::new();
            loop {
                let next = queue.lock().pop();
                let Some((shard, collection, places)) = next else {
                    break;
                };
                for &place in places {
                    // What follows a failure need not be applied.
                    if place > failed_at.load(Ordering::Relaxed) {
                        break;
                    }
                    let op = &run[place].op;
                    if let Err(error) = self.apply_to_shard(&collections[collection], shard, op) {
                        failed_at.fetch_min(place, Ordering::Relaxed);
                        let mut failure = failure.lock();
                        if failure.as_ref().is_none_or(|(first, _)| place < *first) {
                            *failure = Some((place, error));
                        }
                        break;
                    }
                    if logs {
                        encoded.push((place, op.encode_body()));
                    }
                }
            }
            bodies.lock().append(&mut encoded);
        };
        std::thread::scope(|scope| {
            for _ in 1..threads {
                // Without another thread this one does it all.
                if std::thread::Builder::new()
                    .spawn_scoped(scope, apply_shards)
                    .is_err()
                {
                    break;
                }
            }
            apply_shards();
        });

        let (applied, result) = match failure.into_inner() {
            Some((place, error)) => (place, Err(error)),
            None => (len, Ok(())),
        };
        let mut bodies = bodies.into_inner();
        bodies.sort_unstable_by_key(|&(place, _)| place);
        bodies.truncate(applied);
        if let Some(first) = run.first() {
            self.append_log(first.lsn, bodies.iter().map(|(_, body)| body.as_slice()));
        }
        // Only now may a snapshot read these shards.
        drop(queue);
        drop(locks);
        (applied, result)
    }

    /// The collections and the shards of the run at the start of `entries`, and its length.
    fn cut_run(&self, entries: &[LogEntry]) -> (Vec<Collection>, Vec<Group>, usize) {
        let mut collections: Vec<Collection> = Vec::new();
        let mut names: HashMap<&str, usize> = HashMap::new();
        let mut groups: Vec<Group> = Vec::new();
        let mut group_of: HashMap<(usize, usize), usize> = HashMap::new();
        let mut len = 0;
        let mut next = entries.first().map_or(0, |entry| entry.lsn);
        for entry in entries.iter().take(MAX_RUN) {
            let Some((name, key)) = entry.op.target() else {
                break;
            };
            if entry.lsn != next || name == INDEXES {
                break;
            }
            next = next.saturating_add(1);
            let collection = match names.get(name) {
                Some(&at) => at,
                None => {
                    let Ok(collection) = self.collection(name) else {
                        break;
                    };
                    let collection = collection.as_logged();
                    if self.has_log() && !collection.is_logged() {
                        break;
                    }
                    collections.push(collection);
                    names.insert(name, collections.len() - 1);
                    collections.len() - 1
                }
            };
            let shard = collections[collection].shard_index(key);
            let group = *group_of.entry((collection, shard)).or_insert_with(|| {
                groups.push((collection, shard, Vec::new()));
                groups.len() - 1
            });
            groups[group].2.push(len);
            len += 1;
        }
        (collections, groups, len)
    }

    /// Does what [`apply`](Self::apply) does with a change of one record, in its shard, and logs
    /// nothing.
    fn apply_to_shard(&self, collection: &Collection, shard: &mut Shard, op: &LogOp) -> Result<()> {
        collection.remove_due_before_logged_write(shard);
        match op {
            LogOp::Put {
                key,
                fields,
                expires_at,
                ..
            } => {
                shard.insert(key, &borrow(fields))?;
                shard.set_expiry(key, *expires_at);
            }
            LogOp::SetFields { key, fields, .. } => {
                if !shard.exists(key) && self.refuses_missing() {
                    return Err(Error::MissingRecord(key.clone()));
                }
                shard.set_fields(key, &borrow(fields))?;
            }
            LogOp::RemoveFields { key, names, .. } => {
                let names: Vec<&str> = names.iter().map(String::as_str).collect();
                let view = View {
                    now: collection.now(),
                    leaving: false,
                };
                if shard.remove_fields(key, &names) == 0 && shard.expiry_at(key, view).is_none() {
                    return self.found_none(key);
                }
            }
            LogOp::Delete { key, .. } => {
                shard.delete(key);
            }
            LogOp::Expire {
                key, expires_at, ..
            } => {
                if shard.set_expiry(key, Some(*expires_at)).is_none() {
                    return self.found_none(key);
                }
            }
            LogOp::Persist { key, .. } => {
                if shard.set_expiry(key, None).is_none() {
                    return self.found_none(key);
                }
            }
            // `cut_run` takes none.
            LogOp::CreateCollection { .. } | LogOp::DropCollection { .. } => {}
        }
        Ok(())
    }
}

fn borrow(fields: &[(String, Vec<u8>)]) -> Vec<(&str, &[u8])> {
    fields
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_slice()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Config;
    use crate::schema::Schema;

    /// The reads of the shards that a snapshot does not hold go on while a run waits for it.
    #[test]
    fn a_run_that_waits_for_a_snapshot_holds_no_other_shard() -> Result<()> {
        let db = Database::new(Config {
            shards_per_collection: std::num::NonZeroUsize::MIN.saturating_add(1),
            ..Config::default()
        });
        let items = db.create_collection("items", Schema::new())?;
        let collections = [items.clone()];
        let groups = [(0, 0, Vec::new()), (0, 1, Vec::new())];
        let held = items.hold_as_snapshot(1);
        std::thread::scope(|scope| {
            let run = scope.spawn(|| lock_all(&collections, &groups).len());
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(!run.is_finished());
            // Shard 0 is free meanwhile: a read that waited for the run would never end.
            assert_eq!(
                items
                    .scan_keys(0, Default::default(), 1)
                    .expect("page")
                    .0
                    .len(),
                0
            );
            drop(held);
            assert!(matches!(run.join(), Ok(2)));
        });
        Ok(())
    }

    #[test]
    fn a_failure_logs_only_what_is_before_it() -> Result<()> {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        db.create_collection("items", Schema::new().numeric("n"))?;
        let entry = |i: u64, value: &str| LogEntry {
            lsn: i + 2,
            op: LogOp::Put {
                collection: "items".into(),
                key: format!("k{i}"),
                fields: vec![("n".into(), value.into())],
                expires_at: None,
            },
        };
        let run: Vec<_> = (0..200)
            .map(|i| entry(i, if i == 100 { "no number" } else { "1" }))
            .collect();
        let (applied, result) = db.apply_run(&run);
        if cpus() < 2 {
            assert_eq!(applied, 0);
            return Ok(());
        }
        assert!(
            matches!(result, Err(Error::InvalidNumber { .. })),
            "{result:?}"
        );
        assert_eq!(applied, 100);
        assert_eq!(db.log_from(2), Some(run[..100].to_vec()));
        Ok(())
    }

    /// A snapshot that read a shard of a run before the log has the run would take the shard for
    /// older than it is.
    #[test]
    fn the_shards_of_a_run_are_held_until_the_log_has_it() -> Result<()> {
        if cpus() < 2 {
            return Ok(());
        }
        let db = Database::new(Config {
            log_enabled: true,
            shards_per_collection: std::num::NonZeroUsize::MIN.saturating_add(1),
            ..Config::default()
        });
        let items = db.create_collection("items", Schema::new())?;
        let run: Vec<_> = (0..200)
            .map(|i| LogEntry {
                lsn: i + 2,
                op: LogOp::Put {
                    collection: "items".into(),
                    key: format!("k{i}"),
                    fields: Vec::new(),
                    expires_at: None,
                },
            })
            .collect();
        let log = db.hold_log();
        assert!(log.is_some());
        std::thread::scope(|scope| {
            let applying = scope.spawn(|| db.apply_run(&run).0);
            // Time to apply all of them; the run then waits for the log.
            std::thread::sleep(std::time::Duration::from_millis(500));
            let reading: Vec<_> = (0..2)
                .map(|shard| {
                    let items = &items;
                    scope.spawn(move || drop(items.hold_as_snapshot(shard)))
                })
                .collect();
            std::thread::sleep(std::time::Duration::from_millis(100));
            let read = reading.iter().filter(|r| r.is_finished()).count();
            drop(log);
            assert_eq!(read, 0, "a shard was read before the log had its changes");
            assert!(matches!(applying.join(), Ok(200)));
        });
        Ok(())
    }
}
