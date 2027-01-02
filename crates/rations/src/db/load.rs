//! Loads the snapshot file that [`Database::open`] starts from, with several threads that each read
//! and index one shard after the other.

use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Seek};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use parking_lot::Mutex;

use super::{at_load, Database, Loaded, SnapshotShards, LOAD_BATCH, LOAD_BATCH_BYTES};
use crate::collection::Collection;
use crate::expiry::to_millis;
use crate::registry;
use crate::snapshot::{self, Batch, ShardReader, Stored, StoredShard};
use crate::{Error, Result};

/// About the memory of the records that are read but not indexed yet, of all threads together
/// (`ParsedRecord::memory`). Each thread has the same share. Records larger than that are held beside
/// it, by one thread at a time.
const UNINDEXED_BYTES: usize = 32 << 20;

/// A shard of the file to load.
struct Job<'a> {
    name: &'a str,
    collection: &'a Collection,
    shard: &'a StoredShard,
}

/// What the threads share.
struct Work<'a, S> {
    stored: &'a Stored,
    jobs: Vec<Job<'a>>,
    /// The number of the next job.
    next: AtomicUsize,
    /// Set when a thread fails: the others end too.
    failed: AtomicBool,
    source: Mutex<S>,
    /// Held by the thread that holds a large record.
    turn: Mutex<()>,
    /// The records that a thread reads before it indexes them take about this much at most.
    share: usize,
    /// For records that go to other shards than in the file. Not the global pool: its threads may be
    /// the callers that wait for this load.
    pool: Option<rayon::ThreadPool>,
    now: u64,
    removal_time: u64,
}

impl Database {
    /// Loads the snapshot in `source` into this (empty) database, once all of it was checked. After an
    /// error the database may hold a part of it and must be thrown away; no thread loads any more then.
    /// Nothing of it is logged.
    ///
    /// A collection of as many shards as configured keeps the seed of the snapshot, so that each of its
    /// shards is filled from one of the file, by one thread. So does, with the log on, one that reflects
    /// entries past the base LSN, whatever number is configured: each of its shards then holds what a
    /// loaded one did, and a snapshot written before the log gets there can say so
    /// ([`mark_reflected`](Self::mark_reflected)).
    pub(super) fn load_to_resume(
        &self,
        source: &mut (impl Read + Seek + Send),
    ) -> Result<(u64, Loaded)> {
        let _copying = self.copying.snapshot();
        let stored = snapshot::scan(source)?;
        let mut collections = Vec::with_capacity(stored.collections.len());
        let mut spread = false;
        for of_file in &stored.collections {
            let (header, shards) = (&of_file.header, &of_file.shards);
            let configured = self.config.shards_per_collection;
            let count = NonZeroUsize::new(header.shards).filter(|&count| {
                count == configured && stored.has_seeds()
                    || self.config.log_enabled && shards.iter().any(|s| s.lsn > stored.base_lsn)
            });
            let (seed, count) = match count {
                Some(count) => (Some(header.seed), count),
                None => {
                    spread = true;
                    (None, configured)
                }
            };
            let collection = self.create_sharded(&header.name, header.schema(), seed, count)?;
            collection.set_logged(false);
            collections.push(collection.as_logged());
        }

        let jobs: Vec<_> = (stored.collections.iter().zip(&collections))
            .flat_map(|(of_file, collection)| {
                of_file.shards.iter().map(move |shard| Job {
                    name: &of_file.header.name,
                    collection,
                    shard,
                })
            })
            .collect();
        let cpus = rayon::current_num_threads();
        let threads = cpus.min(jobs.len()).max(1);
        let pool = (spread && cpus > 1).then(|| {
            let pool = rayon::ThreadPoolBuilder::new().num_threads(cpus);
            // If the system refuses more threads, those that read index too.
            pool.thread_name(|_| "rations-index".into()).build().ok()
        });
        let now = to_millis(self.config.clock.now());
        let work = Work {
            stored: &stored,
            jobs,
            next: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            source: Mutex::new(source),
            turn: Mutex::new(()),
            share: (UNINDEXED_BYTES / threads).min(LOAD_BATCH_BYTES),
            pool: pool.flatten(),
            now,
            removal_time: self.due.removal_time(now),
        };
        let expired = work.run_on(threads)?;

        for collection in &collections {
            collection.set_logged(true);
        }
        registry::check_analyzers(self)?;
        let mut sources = HashMap::new();
        for of_file in stored.collections {
            let shards = SnapshotShards {
                seed: of_file.header.seed,
                count: of_file.header.shards,
                lsns: of_file.shards.iter().map(|shard| shard.lsn).collect(),
            };
            sources.insert(of_file.header.name, shards);
        }
        let loaded = Loaded {
            sources,
            expired,
            tag: stored.tag,
            copy: false,
        };
        Ok((stored.base_lsn, loaded))
    }
}

impl<S: Read + Seek + Send> Work<'_, S> {
    /// Does all the jobs on `threads` threads and waits until every one has ended. Returns the
    /// collections and keys of the records that had expired.
    fn run_on(&self, threads: usize) -> Result<HashSet<(String, String)>> {
        let results = thread::scope(|scope| {
            let spawn = |_| {
                let thread = thread::Builder::new().name("rations-load".into());
                thread.spawn_scoped(scope, || self.run()).ok()
            };
            let running: Vec<_> = (0..threads).map_while(spawn).collect();
            if running.is_empty() {
                // The system refuses more threads.
                return vec![self.run()];
            }
            let panicked = |_| Err(Error::Io(io::Error::other("a loading thread panicked")));
            let join = |thread: thread::ScopedJoinHandle<'_, _>| thread.join();
            (running.into_iter().map(join))
                .map(|result| result.unwrap_or_else(panicked))
                .collect()
        });
        let mut all = HashSet::new();
        let mut first_error = None;
        for result in results {
            match result {
                Ok(expired) => all.extend(expired),
                // The file changed since it was checked, and that may be why another thread failed.
                Err(e @ Error::CorruptSnapshot(_)) => return Err(e),
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        first_error.map_or(Ok(all), Err)
    }

    /// One thread: does jobs until there are none left or a thread has failed.
    fn run(&self) -> Result<HashSet<(String, String)>> {
        let mut expired = HashSet::new();
        while let Some(job) = self.jobs.get(self.next.fetch_add(1, Ordering::Relaxed)) {
            let done = self.load(job, &mut expired);
            if done.is_err() {
                self.failed.store(true, Ordering::Relaxed);
            }
            done?;
        }
        Ok(expired)
    }

    fn load(&self, job: &Job<'_>, expired: &mut HashSet<(String, String)>) -> Result<()> {
        let Work { source, turn, .. } = self;
        let mut reader = ShardReader::new(source, turn, self.stored, job.shard, self.share)?;
        let mut batch = Batch::default();
        let mut more = true;
        while more && !self.failed.load(Ordering::Relaxed) {
            while more && batch.len() < LOAD_BATCH && batch.memory() < self.share {
                more = reader.next(&mut batch)?;
                let Some((key, expires_at, has_fields)) = batch.last().filter(|_| more) else {
                    break;
                };
                let (had_expired, loaded) =
                    at_load(expires_at, has_fields, self.now, self.removal_time);
                if had_expired {
                    expired.insert((job.name.to_owned(), key.to_owned()));
                }
                if !loaded {
                    batch.drop_last();
                }
            }
            job.collection.restore_batch(&batch, self.pool.as_ref())?;
            batch.clear(self.share);
            reader.give_up_turn();
        }
        Ok(())
    }
}
