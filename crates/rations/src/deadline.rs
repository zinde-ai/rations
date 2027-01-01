//! One monotonic time budget shared by the work of a library query.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::{Error, Result};

/// When the work of a query has to end: a moment to count from, and the time it has. The default is no
/// limit.
#[derive(Clone, Copy, Debug, Default)]
pub struct Deadline(Option<(Instant, Duration)>);

impl Deadline {
    /// The limit that passes `limit` after `start`.
    pub fn after(start: Instant, limit: Duration) -> Self {
        Self(Some((start, limit)))
    }

    pub(crate) fn new(ms: Option<u64>) -> Self {
        // The command parser reports out-of-range values as validation errors.
        Self(
            ms.filter(|&ms| ms > 0 && i64::try_from(ms).is_ok())
                .map(|ms| (Instant::now(), Duration::from_millis(ms))),
        )
    }

    pub(crate) fn limited(self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn remaining(self) -> Result<Option<Duration>> {
        let Some((start, limit)) = self.0 else {
            return Ok(None);
        };
        let elapsed = start.elapsed();
        if elapsed >= limit {
            return Err(self.timeout());
        }
        Ok(Some(limit - elapsed))
    }

    /// Fails with [`Error::QueryTimeout`] once the limit has passed.
    pub fn check(self) -> Result<()> {
        self.remaining().map(|_| ())
    }

    #[inline]
    pub(crate) fn at(self, i: usize) -> Result<()> {
        if self.limited() && i & 4095 == 0 {
            self.check()?;
        }
        Ok(())
    }

    /// Stops an iterator at its first expired check. The caller checks the deadline
    /// after consuming it, before using any of the output.
    #[inline]
    pub(crate) fn walk<I: Iterator>(self, items: I) -> impl Iterator<Item = I::Item> {
        Walk {
            items,
            deadline: self,
            seen: 0,
        }
    }

    pub(crate) fn read<T>(
        self,
        lock: &parking_lot::RwLock<T>,
    ) -> Result<parking_lot::RwLockReadGuard<'_, T>> {
        self.lock_read(lock, false)
    }

    pub(crate) fn lock_read<T>(
        self,
        lock: &parking_lot::RwLock<T>,
        recursive: bool,
    ) -> Result<parking_lot::RwLockReadGuard<'_, T>> {
        match (self.remaining()?, recursive) {
            (None, false) => Ok(lock.read()),
            (None, true) => Ok(lock.read_recursive()),
            (Some(left), recursive) => {
                let guard = if recursive {
                    lock.try_read_recursive_for(left)
                } else {
                    lock.try_read_for(left)
                };
                self.check()?;
                guard.ok_or_else(|| self.timeout())
            }
        }
    }

    pub(crate) fn lock<T>(
        self,
        lock: &parking_lot::Mutex<T>,
    ) -> Result<parking_lot::MutexGuard<'_, T>> {
        let Some(left) = self.remaining()? else {
            return Ok(lock.lock());
        };
        let guard = lock.try_lock_for(left);
        self.check()?;
        guard.ok_or_else(|| self.timeout())
    }

    fn timeout(self) -> Error {
        let ms = self.0.map_or(0, |(_, limit)| limit.as_millis());
        Error::QueryTimeout(u64::try_from(ms).unwrap_or(u64::MAX))
    }

    #[cfg(test)]
    pub(crate) fn expired() -> Self {
        Self::after(
            Instant::now() - Duration::from_secs(1),
            Duration::from_millis(1),
        )
    }
}

/// `work(i)` for each `i` below `n`, in the order of `i`, for a query with a time limit: the
/// calling thread takes indexes itself and pool threads that are free help. A parallel iterator
/// would leave the caller waiting, past any deadline, for a pool that other work keeps busy.
///
/// The caller waits only for indexes that a helper has started, which stop at the deadline on
/// their own, so no work of the query goes on after this returns.
pub(crate) fn fan_out<T, F>(n: usize, work: F) -> Result<Vec<T>>
where
    T: Send + 'static,
    F: Fn(usize) -> Result<T> + Send + Sync + 'static,
{
    let job = Arc::new(FanOut {
        work,
        next: AtomicUsize::new(0),
        done: Mutex::new((std::iter::repeat_with(|| None).take(n).collect(), n)),
        finished: Condvar::new(),
    });
    for _ in 0..rayon::current_num_threads().min(n.saturating_sub(1)) {
        // Weak: a helper still in the queue when the query ends must not keep its data alive.
        let job = Arc::downgrade(&job);
        rayon::spawn(move || {
            if let Some(job) = job.upgrade() {
                job.help();
            }
        });
    }
    job.help();
    let mut done = job.done.lock();
    while done.1 > 0 {
        job.finished.wait(&mut done);
    }
    std::mem::take(&mut done.0)
        .into_iter()
        .flatten()
        .map(|result| result.unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
        .collect()
}

/// The results by index, and how many are still missing.
type Done<T> = (Vec<Option<std::thread::Result<Result<T>>>>, usize);

struct FanOut<T, F> {
    work: F,
    next: AtomicUsize,
    done: Mutex<Done<T>>,
    finished: Condvar,
}

impl<T, F: Fn(usize) -> Result<T>> FanOut<T, F> {
    /// Takes indexes until none are left.
    fn help(&self) {
        let n = self.done.lock().0.len();
        loop {
            let i = self.next.fetch_add(1, Ordering::Relaxed);
            if i >= n {
                return;
            }
            // A panic reaches the caller, as with a parallel iterator.
            let result = catch_unwind(AssertUnwindSafe(|| (self.work)(i)));
            let mut done = self.done.lock();
            if let Some(slot) = done.0.get_mut(i) {
                *slot = Some(result);
            }
            done.1 -= 1;
            if done.1 == 0 {
                self.finished.notify_all();
            }
        }
    }
}

struct Walk<I> {
    items: I,
    deadline: Deadline,
    seen: usize,
}

impl<I: Iterator> Iterator for Walk<I> {
    type Item = I::Item;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.deadline.limited() {
            self.deadline.at(self.seen).ok()?;
            self.seen += 1;
        }
        self.items.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.items.size_hint();
        (if self.deadline.limited() { 0 } else { lo }, hi)
    }

    #[inline]
    fn fold<B, F>(self, mut value: B, mut visit: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        if !self.deadline.limited() {
            return self.items.fold(value, visit);
        }
        for item in self {
            value = visit(value, item);
        }
        value
    }
}

/// Sorts bounded runs and merges them, preserving the input order of ties.
#[inline]
pub(crate) fn sort<T, F>(
    items: &mut Vec<T>,
    limit: usize,
    by: F,
    deadline: Deadline,
    stable: bool,
) -> Result<()>
where
    F: Fn(&T, &T) -> std::cmp::Ordering,
{
    const RUN: usize = 4096;
    if !deadline.limited() || items.len() <= RUN {
        deadline.check()?;
        if items.len() > limit && !stable {
            items.select_nth_unstable_by(limit, &by);
            items.truncate(limit);
        }
        if stable {
            items.sort_by(by);
        } else {
            items.sort_unstable_by(by);
        }
        deadline.check()?;
        return Ok(());
    }

    sort_runs(items, limit, by, deadline, RUN)
}

#[cold]
fn sort_runs<T, F>(
    items: &mut Vec<T>,
    limit: usize,
    by: F,
    deadline: Deadline,
    run_size: usize,
) -> Result<()>
where
    F: Fn(&T, &T) -> std::cmp::Ordering,
{
    use std::cmp::Ordering;
    use std::collections::BinaryHeap;

    struct Head<'a, T, F> {
        run: usize,
        item: T,
        rest: std::vec::IntoIter<T>,
        by: &'a F,
    }

    impl<T, F: Fn(&T, &T) -> Ordering> Ord for Head<'_, T, F> {
        fn cmp(&self, other: &Self) -> Ordering {
            (self.by)(&other.item, &self.item).then_with(|| other.run.cmp(&self.run))
        }
    }

    impl<T, F: Fn(&T, &T) -> Ordering> PartialOrd for Head<'_, T, F> {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl<T, F: Fn(&T, &T) -> Ordering> PartialEq for Head<'_, T, F> {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other).is_eq()
        }
    }

    impl<T, F: Fn(&T, &T) -> Ordering> Eq for Head<'_, T, F> {}

    deadline.check()?;
    let mut pending = std::mem::take(items).into_iter();
    let mut heads = BinaryHeap::new();
    for run in 0..pending.len().div_ceil(run_size) {
        deadline.check()?;
        let mut chunk: Vec<_> = pending.by_ref().take(run_size).collect();
        chunk.sort_by(&by);
        let mut rest = chunk.into_iter();
        if let Some(item) = rest.next() {
            heads.push(Head {
                run,
                item,
                rest,
                by: &by,
            });
        }
    }
    while items.len() < limit {
        deadline.at(items.len())?;
        let Some(Head {
            run,
            item,
            mut rest,
            by,
        }) = heads.pop()
        else {
            break;
        };
        items.push(item);
        if let Some(item) = rest.next() {
            heads.push(Head {
                run,
                item,
                rest,
                by,
            });
        }
    }
    deadline.check()
}
