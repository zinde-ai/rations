//! The cursors of aggregations: the rows of one, kept in memory and handed out in batches.
//!
//! The caller computes the whole result, as it does without a cursor, and [`Cursors::start`]
//! keeps the rows it has not sent yet. As in Redis 8.2.3: a batch holds `count` rows
//! ([`DEFAULT_COUNT`] unless given) and the id is 0 once a batch holds fewer, the cursor then
//! gone; a cursor idle for longer than its idle limit (at most and by default [`MAX_IDLE_MS`])
//! is gone; an index has at most [`INDEX_CURSOR_LIMIT`] cursors open; after the index is
//! dropped the next read of a cursor of that index fails. The totals of each batch follow
//! Redis's ([`Left::next`]).
//!
//! A store may have a limit in bytes ([`Cursors::with_max_bytes`]) on what its cursors still keep:
//! then a new cursor that does not fit is refused, and the open ones go on.
//!
//! The store knows nothing of indexes: the caller says which index a cursor belongs to and,
//! when it reads, which index of that name there is now (`made`, see
//! [`crate::registry::made`]).

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, MutexGuard};

use super::{Outcome, Row, Totals};
use crate::deadline::Deadline;
use crate::expr::Val;
use crate::{Error, Result};

/// Rows in a batch when none is asked for.
pub const DEFAULT_COUNT: u32 = 1000;
/// Redis's `search-cursor-max-idle`: the default and the largest idle limit, in milliseconds.
pub const MAX_IDLE_MS: u32 = 300_000;
/// Redis's `search-index-cursor-limit`: the cursors one index may have open.
pub const INDEX_CURSOR_LIMIT: usize = 128;

/// Why a read found its cursor's index dropped.
pub const DROPPED: &str = "The index was dropped while the cursor was idle";
/// The error of a delete for a cursor that is not there.
pub const NO_SUCH_CURSOR: &str = "Cursor does not exist";

/// The error for a read or delete of cursor `id` through `asked`, an index other than the one
/// that opened it (`own`). The cursor is left as it is. The text names the cursor's own index.
pub fn wrong_index(read: bool, id: i64, asked: &str, own: &str) -> Error {
    let what = if read {
        not_found(id).to_string()
    } else {
        NO_SUCH_CURSOR.to_owned()
    };
    Error::Syntax(format!(
        "{what}: the cursor was opened on index '{own}', not on '{asked}'"
    ))
}

/// The error of a read for an unknown cursor: Redis prints the id's low 32 bits as a signed number.
pub fn not_found(id: i64) -> Error {
    Error::Syntax(format!("Cursor not found, id: {}", id as i32))
}

/// What an index named so is now: the random number its definition got when it was made, or
/// `None` if there is no such index here.
pub type Made<'a> = &'a dyn Fn(&str) -> Option<Vec<u8>>;

/// The cursors one engine (or one pod) keeps.
#[derive(Debug, Default)]
pub struct Cursors {
    open: Mutex<HashMap<i64, Cursor>>,
    /// The most bytes that the open cursors may keep together; `None`: no limit.
    max_bytes: Option<usize>,
}

#[derive(Debug)]
struct Cursor {
    /// The index it was opened on, and which one (`None`: the caller did not know it then, so
    /// a drop goes unnoticed).
    index: String,
    made: Option<Vec<u8>>,
    /// Rows per batch unless a read says otherwise.
    count: usize,
    max_idle: Duration,
    used: Instant,
    state: State,
}

#[derive(Debug)]
enum State {
    /// Its rows are being computed: it holds a place under the index's limit.
    Opening,
    Open(Left),
    /// Its index was dropped and its rows freed: the next read says so.
    Dropped,
    /// Its index was dropped and a read said so: a read no longer finds it, while a delete
    /// still answers `OK` (Redis keeps such a cursor until it is deleted).
    Reported,
}

impl Cursor {
    fn expired(&self, now: Instant) -> bool {
        !matches!(self.state, State::Opening)
            && now.saturating_duration_since(self.used) >= self.max_idle
    }

    /// Whether its index was dropped, by what the index is now (`made`).
    fn dropped(&self, made: Option<&Vec<u8>>) -> bool {
        self.made.as_ref().is_some_and(|then| made != Some(then))
    }
}

/// The rows a cursor has not handed out yet.
#[derive(Debug)]
pub struct Left {
    rows: VecDeque<Row>,
    totals: LeftTotals,
    /// The warnings, shown with the last batch.
    warnings: Vec<String>,
    /// The sum of [`row_bytes`] over `rows`.
    in_rows: usize,
}

/// The bytes that `row` takes beside its place in the list of rows: its names and values.
fn row_bytes(row: &Row) -> usize {
    let of_value = |value: &Val| match value {
        Val::Nil | Val::Num(_) => 0,
        Val::Text(text) => text.capacity(),
        Val::List(items) => {
            let of_items: usize = items.iter().map(Vec::capacity).sum();
            items.capacity() * size_of::<Vec<u8>>() + of_items
        }
    };
    let fields = row.iter();
    let of_fields: usize = fields.map(|(n, v)| n.capacity() + of_value(v)).sum();
    row.capacity() * size_of::<(String, Val)>() + of_fields
}

/// Gives back the room of `list` once more than half of it is unused, so that a cursor that is read
/// takes less and less memory.
fn shrink<T>(list: &mut VecDeque<T>) {
    if list.len() < list.capacity() / 2 {
        list.shrink_to_fit();
    }
}

#[derive(Debug)]
enum LeftTotals {
    /// Groups, or sorted documents: the total, until the first batch shows it.
    Whole(Option<u64>),
    /// Unsorted documents ([`Totals::Read`]): for each row left, the documents read until it;
    /// the documents read when the rows ended; those read until the last row handed out.
    Read {
        at: VecDeque<u64>,
        end: u64,
        before: u64,
    },
}

/// One batch of rows with its totals, and whether it is the last.
#[derive(Debug)]
pub struct Batch {
    /// The rows, each its names and values.
    pub rows: Vec<Row>,
    /// The total counted until the first row.
    pub total: u64,
    /// The total counted until the last row (it differs from `total` on unsorted documents).
    pub total_to_last_row: u64,
    /// Why the rows ended early, shown with the last batch.
    pub warnings: Vec<String>,
    /// Whether this is the last batch (its cursor is gone).
    pub done: bool,
}

impl Left {
    /// The rows of an aggregation, to hand out in batches.
    pub fn new(outcome: Outcome) -> Left {
        let in_rows = outcome.rows.iter().map(row_bytes).sum();
        Self::with_size(outcome, in_rows)
    }

    fn with_size(outcome: Outcome, in_rows: usize) -> Left {
        let totals = match outcome.totals {
            Totals::Whole(total) => LeftTotals::Whole(Some(total)),
            Totals::Read { at, end } => LeftTotals::Read {
                at: at.into(),
                end,
                before: 0,
            },
        };
        Left {
            in_rows,
            rows: outcome.rows.into(),
            totals,
            warnings: outcome.warnings,
        }
    }

    /// About how many bytes of memory these rows take: their names and values, the lists that hold
    /// them, the totals and the warnings.
    pub fn bytes(&self) -> usize {
        let totals = match &self.totals {
            LeftTotals::Whole(_) => 0,
            LeftTotals::Read { at, .. } => at.capacity() * size_of::<u64>(),
        };
        let texts: usize = self.warnings.iter().map(String::capacity).sum();
        let warnings = self.warnings.capacity() * size_of::<String>() + texts;
        self.in_rows + self.rows.capacity() * size_of::<Row>() + totals + warnings
    }

    /// The next `count` rows (all with `None`); the last batch when fewer were left. As in
    /// Redis, a total of groups or sorted documents is shown by the first batch and then 0;
    /// on unsorted documents one total ([`Totals`]) counts the documents read since the previous
    /// batch until the batch's first row, and the other those read until its last row, or until
    /// the rows ended for the last batch. When the rows ended at a row Redis could not read, the
    /// last batch has the warning, also when it has no row.
    pub fn next(&mut self, count: Option<usize>) -> Batch {
        let n = count.unwrap_or(usize::MAX).min(self.rows.len());
        let bytes = self.rows.iter().take(n).map(row_bytes).sum();
        self.take_batch(count, n, bytes)
    }

    fn take_batch(&mut self, count: Option<usize>, n: usize, bytes: usize) -> Batch {
        let done = count.is_none_or(|count| n < count);
        let rows: Vec<Row> = self.rows.drain(..n).collect();
        self.in_rows -= bytes;
        shrink(&mut self.rows);
        let (two, three) = match &mut self.totals {
            LeftTotals::Whole(total) => {
                let total = total.take().unwrap_or(0);
                (total, total)
            }
            LeftTotals::Read { at, end, before } => {
                let read: Vec<u64> = at.drain(..n.min(at.len())).collect();
                shrink(at);
                let first = read.first().copied().unwrap_or(*end);
                let last = if done {
                    *end
                } else {
                    read.last().copied().unwrap_or(*end)
                };
                let totals = (first.saturating_sub(*before), last.saturating_sub(*before));
                if let Some(last) = read.last() {
                    *before = *last;
                }
                totals
            }
        };
        let warnings = if done {
            std::mem::take(&mut self.warnings)
        } else {
            Vec::new()
        };
        Batch {
            rows,
            total: two,
            total_to_last_row: three,
            warnings,
            done,
        }
    }
}

/// The bytes that the `open` cursors keep.
fn kept(open: &HashMap<i64, Cursor>) -> usize {
    open.values()
        .map(|cursor| match &cursor.state {
            State::Open(left) => left.bytes(),
            State::Opening | State::Dropped | State::Reported => 0,
        })
        .sum()
}

impl Cursors {
    /// A store whose open cursors keep at most `max` bytes together
    /// ([`bytes_kept`](Self::bytes_kept)); [`Cursors::default`] has no limit.
    ///
    /// ```
    /// use std::time::Duration;
    /// use rations::aggregate::{cursors::Cursors, Outcome, Totals};
    ///
    /// let cursors = Cursors::with_max_bytes(100);
    /// let rows = vec![Vec::new(); 1000];
    /// let outcome = Outcome { rows, totals: Totals::Whole(1000), warnings: Vec::new() };
    /// let id = cursors.reserve("docs", None, &mut || Ok(7), &|_| None).unwrap();
    /// let refused = cursors.start(id, outcome, 10, Duration::from_secs(60), &|_| None);
    /// assert!(refused.unwrap_err().to_string().starts_with("too many open cursors on this pod"));
    /// ```
    pub fn with_max_bytes(max: usize) -> Cursors {
        Cursors {
            max_bytes: Some(max),
            ..Cursors::default()
        }
    }

    /// Whether `more` bytes fit beside what the `open` cursors keep.
    fn fits(&self, open: &HashMap<i64, Cursor>, more: usize) -> bool {
        self.max_bytes
            .is_none_or(|max| kept(open).saturating_add(more) <= max)
    }

    /// The open cursors, for a new one that needs `more` bytes: if these do not fit, the idle cursors
    /// and those of a dropped index are freed first.
    fn make_room(
        &self,
        more: usize,
        made_of: Made<'_>,
        deadline: Deadline,
    ) -> Result<MutexGuard<'_, HashMap<i64, Cursor>>> {
        let open = deadline.lock(&self.open)?;
        if self.fits(&open, more) {
            return Ok(open);
        }
        // What an index is now is read without holding the cursors.
        drop(open);
        self.sweep(made_of);
        deadline.lock(&self.open)
    }

    /// The error for a cursor that does not fit beside the open ones.
    fn no_room(&self) -> Error {
        Error::Syntax(format!(
            "too many open cursors on this pod: the rows they keep may take at most {} bytes; \
             read cursors to their end or delete them, or ask for fewer rows",
            self.max_bytes.unwrap_or(usize::MAX)
        ))
    }

    /// A place for a new cursor on `index` (which is `made`), under the index's limit. It is
    /// refused too when the cursors keep as many bytes as they may; `made_of` says what an index is
    /// now, so that those of a dropped one are freed before that. `new_id` makes an id; one that is
    /// taken is asked for again.
    pub fn reserve(
        &self,
        index: &str,
        made: Option<Vec<u8>>,
        new_id: &mut dyn FnMut() -> Result<i64>,
        made_of: Made<'_>,
    ) -> Result<i64> {
        self.reserve_until(index, made, new_id, made_of, Deadline::default())
    }

    pub(crate) fn reserve_until(
        &self,
        index: &str,
        made: Option<Vec<u8>>,
        new_id: &mut dyn FnMut() -> Result<i64>,
        made_of: Made<'_>,
        deadline: Deadline,
    ) -> Result<i64> {
        let mut open = self.make_room(1, made_of, deadline)?;
        let now = Instant::now();
        open.retain(|_, cursor| !cursor.expired(now));
        let taken = open
            .values()
            .filter(|c| c.index == index && matches!(c.state, State::Opening | State::Open(_)))
            .filter(|c| c.made.is_none() || made.is_none() || c.made == made)
            .count();
        if taken >= INDEX_CURSOR_LIMIT {
            return Err(Error::Syntax(format!(
                "too many open cursors on one index: at most {INDEX_CURSOR_LIMIT}"
            )));
        }
        if !self.fits(&open, 1) {
            return Err(self.no_room());
        }
        let id = loop {
            deadline.check()?;
            let id = new_id()?;
            if !open.contains_key(&id) {
                break id;
            }
        };
        open.insert(
            id,
            Cursor {
                index: index.to_owned(),
                made,
                count: 0,
                max_idle: Duration::ZERO,
                used: now,
                state: State::Opening,
            },
        );
        Ok(id)
    }

    /// Gives up the place of cursor `id` if its rows were never made.
    pub fn cancel(&self, id: i64) {
        let mut open = self.open.lock();
        if open
            .get(&id)
            .is_some_and(|c| matches!(c.state, State::Opening))
        {
            open.remove(&id);
        }
    }

    /// The first batch of the reserved cursor `id`, with the id to read the next one by (0: it
    /// was the last, and the cursor is gone). The cursor keeps the rest; if that does not fit beside
    /// what the others keep ([`with_max_bytes`](Self::with_max_bytes)), the cursor is refused and
    /// gone. `made_of` is as in [`reserve`](Self::reserve).
    pub fn start(
        &self,
        id: i64,
        outcome: Outcome,
        count: usize,
        max_idle: Duration,
        made_of: Made<'_>,
    ) -> Result<(i64, Batch)> {
        self.start_until(id, outcome, count, max_idle, made_of, Deadline::default())
    }

    pub(crate) fn start_until(
        &self,
        id: i64,
        outcome: Outcome,
        count: usize,
        max_idle: Duration,
        made_of: Made<'_>,
        deadline: Deadline,
    ) -> Result<(i64, Batch)> {
        deadline.check()?;
        let bytes = deadline.walk(outcome.rows.iter()).map(row_bytes).sum();
        deadline.check()?;
        let mut left = Left::with_size(outcome, bytes);
        let n = count.min(left.rows.len());
        let bytes = deadline.walk(left.rows.iter().take(n)).map(row_bytes).sum();
        deadline.check()?;
        let batch = left.take_batch(Some(count), n, bytes);
        if batch.done {
            deadline.lock(&self.open)?.remove(&id);
            return Ok((0, batch));
        }
        {
            let mut open = self.make_room(left.bytes(), made_of, deadline)?;
            if !self.fits(&open, left.bytes()) {
                open.remove(&id);
                // Before `left`, which may take a while to free.
                drop(open);
                return Err(self.no_room());
            }
            let Some(cursor) = open.get_mut(&id) else {
                return Err(Error::InvalidArgument(
                    "the cursor was lost while its rows were made".into(),
                ));
            };
            cursor.count = count;
            cursor.max_idle = max_idle;
            cursor.used = Instant::now();
            cursor.state = State::Open(left);
        }
        Ok((id, batch))
    }

    /// Reads the next batch of cursor `id` and the id for the one after (0: the last),
    /// `count` rows (a negative count: all that are left; 0: as many as before). `index` is the
    /// index the read goes through (an alias already resolved): a cursor is read only through
    /// the index that opened it, otherwise the read fails ([`wrong_index`]) and the cursor
    /// keeps all its rows. `made_of` says what an index is now, so a dropped index is noticed.
    pub fn read(
        &self,
        index: &str,
        id: i64,
        count: i64,
        made_of: Made<'_>,
    ) -> Result<(i64, Batch)> {
        // Which index the cursor's index is now, read without holding the cursors.
        let opened_on = self
            .open
            .lock()
            .get(&id)
            .filter(|cursor| matches!(cursor.state, State::Open(_)))
            .map(|cursor| cursor.index.clone());
        let made_now = opened_on.map(|name| {
            let made = made_of(&name);
            (name, made)
        });
        let now = Instant::now();
        let mut open = self.open.lock();
        let Some(cursor) = open.get_mut(&id) else {
            return Err(not_found(id));
        };
        if cursor.expired(now) {
            open.remove(&id);
            return Err(not_found(id));
        }
        if cursor.index != index && !matches!(cursor.state, State::Opening) {
            return Err(wrong_index(true, id, index, &cursor.index));
        }
        let dropped = match &cursor.state {
            State::Opening | State::Reported => return Err(not_found(id)),
            State::Dropped => true,
            State::Open(_) => match &made_now {
                Some((name, made)) if *name == cursor.index => cursor.dropped(made.as_ref()),
                // It opened in between (a client cannot have its id yet): read it here.
                _ => cursor.dropped(made_of(&cursor.index).as_ref()),
            },
        };
        cursor.used = now;
        if dropped {
            cursor.state = State::Reported;
            return Err(Error::Syntax(DROPPED.into()));
        }
        if count > 0 {
            cursor.count = usize::try_from(count).unwrap_or(usize::MAX);
        }
        let size = (count >= 0).then_some(cursor.count);
        let State::Open(left) = &mut cursor.state else {
            return Err(not_found(id));
        };
        let batch = left.next(size);
        if batch.done {
            open.remove(&id);
            return Ok((0, batch));
        }
        Ok((id, batch))
    }

    /// Deletes: forgets cursor `id`, or fails like Redis for an unknown one. `index` is the index
    /// the delete goes through (an alias already resolved): a cursor is deleted only through
    /// the index that opened it, otherwise the delete fails ([`wrong_index`]) and the cursor
    /// stays.
    pub fn delete(&self, index: &str, id: i64) -> Result<()> {
        let now = Instant::now();
        let mut open = self.open.lock();
        let gone = || Error::Syntax(NO_SUCH_CURSOR.into());
        let Some(cursor) = open.get(&id) else {
            return Err(gone());
        };
        if cursor.expired(now) {
            open.remove(&id);
            return Err(gone());
        }
        if cursor.index != index && !matches!(cursor.state, State::Opening) {
            return Err(wrong_index(false, id, index, &cursor.index));
        }
        match cursor.state {
            State::Opening => Err(gone()),
            State::Reported => Ok(()),
            State::Open(_) | State::Dropped => {
                open.remove(&id);
                Ok(())
            }
        }
    }

    /// Frees the cursors idle for longer than their idle limit, and the rows of those whose
    /// index was dropped. Returns how many cursors went.
    pub fn sweep(&self, made_of: Made<'_>) -> usize {
        // Which index each open cursor's index is now, read without holding the cursors.
        let checked = self.opened_on();
        let mut now_made = HashMap::new();
        for (_, name, _) in &checked {
            now_made
                .entry(name.clone())
                .or_insert_with(|| made_of(name));
        }
        self.free(checked, &now_made)
    }

    /// The open cursors: each one's id, and the index it was opened on (name and `made`).
    pub fn opened_on(&self) -> Vec<(i64, String, Option<Vec<u8>>)> {
        self.open
            .lock()
            .iter()
            .filter(|(_, cursor)| matches!(cursor.state, State::Open(_)))
            .map(|(id, cursor)| (*id, cursor.index.clone(), cursor.made.clone()))
            .collect()
    }

    /// Frees the cursors idle for longer than their idle limit, and the rows of the `checked`
    /// ones whose index is not the one it was, by what each index is `now_made`. Only those
    /// are checked: a cursor opened since may be on an index made since. Returns how many
    /// cursors went.
    pub fn free(
        &self,
        checked: Vec<(i64, String, Option<Vec<u8>>)>,
        now_made: &HashMap<String, Option<Vec<u8>>>,
    ) -> usize {
        let now = Instant::now();
        let mut open = self.open.lock();
        let before = open.len();
        open.retain(|_, cursor| !cursor.expired(now));
        let gone = before - open.len();
        for (id, name, made) in checked {
            let Some(cursor) = open.get_mut(&id) else {
                continue;
            };
            // Still that cursor (an id is reused only once its cursor is gone).
            let same = cursor.index == name && cursor.made == made;
            if same
                && matches!(cursor.state, State::Open(_))
                && now_made
                    .get(&name)
                    .is_some_and(|now| cursor.dropped(now.as_ref()))
            {
                cursor.state = State::Dropped;
            }
        }
        gone
    }

    /// Whether no cursor is kept.
    pub fn is_empty(&self) -> bool {
        self.open.lock().is_empty()
    }

    /// About how many bytes the rows that the cursors keep take.
    pub fn bytes_kept(&self) -> usize {
        kept(&self.open.lock())
    }

    /// How many rows the cursors keep.
    pub fn rows_kept(&self) -> usize {
        self.open
            .lock()
            .values()
            .map(|c| match &c.state {
                State::Open(left) => left.rows.len(),
                _ => 0,
            })
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn rows(n: usize) -> Vec<Row> {
        (0..n)
            .map(|i| vec![("n".to_owned(), Val::Num(i as f64))])
            .collect()
    }

    /// (the two totals, rows, done) of each batch until the last.
    fn batches(outcome: Outcome, count: usize) -> Vec<(u64, u64, usize, bool)> {
        let mut left = Left::new(outcome);
        let mut out = Vec::new();
        loop {
            let batch = left.next(Some(count));
            out.push((
                batch.total,
                batch.total_to_last_row,
                batch.rows.len(),
                batch.done,
            ));
            if batch.done {
                return out;
            }
        }
    }

    #[test]
    fn unknown_ids_print_their_low_32_bits_as_specified() {
        let text = |id: i64| not_found(id).to_string();
        assert_eq!(text(5), "Cursor not found, id: 5");
        assert_eq!(text(3_000_000_000), "Cursor not found, id: -1294967296");
        assert_eq!(text(i64::MAX), "Cursor not found, id: -1");
    }

    #[test]
    fn batches_count_their_totals_as_specified() {
        // Groups: the total in the first batch, then 0; a full last batch is followed by an
        // empty one.
        let grouped = Outcome {
            rows: rows(6),
            totals: Totals::Whole(6),
            warnings: Vec::new(),
        };
        assert_eq!(
            batches(grouped, 3),
            [(6, 6, 3, false), (0, 0, 3, false), (0, 0, 0, true)]
        );
        // 25 unsorted documents, every fourth one kept (Redis 8.2.3 gives 1 4 4 and 9 12 4).
        let every_fourth = Outcome {
            rows: rows(7),
            totals: Totals::Read {
                at: vec![1, 5, 9, 13, 17, 21, 25],
                end: 25,
            },
            warnings: Vec::new(),
        };
        assert_eq!(
            batches(every_fourth, 3),
            [(1, 9, 3, false), (4, 12, 3, false), (4, 4, 1, true)]
        );
        // The first six kept: the empty last batch counts what was left (1 1 19, 3 3 19).
        let first_six = Outcome {
            rows: rows(6),
            totals: Totals::Read {
                at: vec![1, 2, 3, 4, 5, 6],
                end: 25,
            },
            warnings: Vec::new(),
        };
        assert_eq!(
            batches(first_six, 3),
            [(1, 3, 3, false), (1, 3, 3, false), (19, 19, 0, true)]
        );
        // Rows that ended at a row Redis could not read: the warning comes with the last
        // batch, also when that batch has no row.
        let stopped = |count| {
            let mut left = Left::new(Outcome {
                rows: rows(7),
                totals: Totals::Read {
                    at: (1..=7).collect(),
                    end: 8,
                },
                warnings: vec!["no m".to_owned()],
            });
            let mut out = Vec::new();
            loop {
                let batch = left.next(Some(count));
                out.push(format!(
                    "{} {} {:?}",
                    batch.total, batch.total_to_last_row, batch.warnings
                ));
                if batch.done {
                    return out;
                }
            }
        };
        assert_eq!(stopped(3), ["1 3 []", "1 3 []", "1 2 [\"no m\"]"]);
        assert_eq!(stopped(7), ["1 7 []", "1 1 [\"no m\"]"]);
    }

    /// A cursor of `docs` with 4 rows left after its first batch of 2.
    fn open_on_docs(cursors: &Cursors) -> i64 {
        let id = cursors
            .reserve("docs", None, &mut || Ok(7), &|_| None)
            .unwrap();
        let outcome = Outcome {
            rows: rows(6),
            totals: Totals::Whole(6),
            warnings: Vec::new(),
        };
        let (id, batch) = cursors
            .start(id, outcome, 2, Duration::from_secs(60), &|_| None)
            .unwrap();
        assert_eq!((id, batch.rows.len()), (7, 2));
        id
    }

    #[test]
    fn a_cursor_is_read_and_deleted_only_through_the_index_that_opened_it() {
        let cursors = Cursors::default();
        let id = open_on_docs(&cursors);
        let none = |_: &str| None;
        let read = cursors.read("other", id, 0, &none).unwrap_err().to_string();
        assert_eq!(
            read,
            "Cursor not found, id: 7: the cursor was opened on index 'docs', not on 'other'"
        );
        let delete = cursors.delete("other", id).unwrap_err().to_string();
        assert_eq!(
            delete,
            "Cursor does not exist: the cursor was opened on index 'docs', not on 'other'"
        );
        // Nothing was used up or freed.
        let (next, batch) = cursors.read("docs", id, 0, &none).unwrap();
        assert_eq!((next, batch.rows.len()), (id, 2));
        assert!(cursors.delete("docs", id).is_ok());
        assert_eq!(
            cursors.delete("docs", id).unwrap_err().to_string(),
            NO_SUCH_CURSOR
        );
    }

    #[test]
    fn the_bytes_of_a_row_are_those_of_its_names_values_and_lists() {
        let place = size_of::<(String, Val)>();
        let row = |value| vec![("name".to_owned(), value)];
        assert_eq!(row_bytes(&row(Val::Nil)), place + 4);
        assert_eq!(row_bytes(&row(Val::Num(1.0))), place + 4);
        assert_eq!(row_bytes(&row(Val::Text(vec![0; 100]))), place + 4 + 100);
        let list = Val::List(vec![vec![0; 10], vec![0; 20]]);
        let of_list = 2 * size_of::<Vec<u8>>() + 30;
        assert_eq!(row_bytes(&row(list)), place + 4 + of_list);
    }

    /// `n` rows, each with a text of `size` bytes.
    fn texts(n: usize, size: usize) -> Outcome {
        let row = || vec![("t".to_owned(), Val::Text(vec![b'x'; size]))];
        Outcome {
            rows: (0..n).map(|_| row()).collect(),
            totals: Totals::Read {
                at: (1..=n as u64).collect(),
                end: n as u64,
            },
            warnings: Vec::new(),
        }
    }

    /// Opens a cursor of [`texts`] on `index`, which is `made`, for a minute or `idle`.
    fn open_texts(
        cursors: &Cursors,
        id: i64,
        index: &str,
        (n, size, count): (usize, usize, usize),
        idle: Duration,
        made_of: Made<'_>,
    ) -> Result<(i64, Batch)> {
        let id = cursors.reserve(index, made_of(index), &mut || Ok(id), made_of)?;
        cursors.start(id, texts(n, size), count, idle, made_of)
    }

    const MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn idle_cursors_and_those_of_a_dropped_index_make_room_before_a_refusal() {
        let here = |name: &str| Some(name.as_bytes().to_vec());
        let shape = (10, 1000, 1);
        let open = |cursors: &Cursors, id, idle, made: Made<'_>| {
            open_texts(
                cursors,
                id,
                if id == 1 { "a" } else { "b" },
                shape,
                idle,
                made,
            )
        };
        let cursors = Cursors::with_max_bytes(15_000);
        open(&cursors, 1, MINUTE, &here).unwrap();
        let refused = open(&cursors, 2, MINUTE, &here).unwrap_err().to_string();
        assert!(
            refused.starts_with("too many open cursors on this pod"),
            "{refused}"
        );
        // The refused one left nothing, not even its place, and the open one goes on.
        assert_eq!(cursors.open.lock().len(), 1);
        assert_eq!(cursors.read("a", 1, 2, &here).unwrap().1.rows.len(), 2);
        // `a` is dropped: its cursor's rows go.
        let dropped = |name: &str| here(name).filter(|_| name != "a");
        open(&cursors, 2, MINUTE, &dropped).unwrap();
        assert_eq!(cursors.rows_kept(), 9);

        let cursors = Cursors::with_max_bytes(15_000);
        open(&cursors, 1, Duration::ZERO, &here).unwrap();
        open(&cursors, 2, MINUTE, &here).unwrap();
    }

    #[test]
    fn a_result_of_one_batch_is_not_refused_and_a_full_store_refuses_before_any_row() {
        let here = |name: &str| Some(name.as_bytes().to_vec());
        let cursors = Cursors::with_max_bytes(1);
        let whole = open_texts(&cursors, 1, "a", (10, 1000, 11), MINUTE, &here);
        assert_eq!(whole.unwrap().0, 0);
        assert!(cursors.is_empty());
        // Exactly full.
        let probe = Cursors::default();
        open_texts(&probe, 1, "a", (10, 1000, 1), MINUTE, &here).unwrap();
        let cursors = Cursors::with_max_bytes(probe.bytes_kept());
        open_texts(&cursors, 1, "a", (10, 1000, 1), MINUTE, &here).unwrap();
        let refused = cursors.reserve("a", None, &mut || Ok(2), &here);
        assert!(refused.is_err());
        cursors.read("a", 1, 1, &here).unwrap();
        assert!(cursors.reserve("a", None, &mut || Ok(2), &here).is_ok());
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// Opens a cursor on one of three indexes: rows, bytes of each, rows in a batch.
        Open(usize, (usize, usize, usize)),
        /// Reads so many rows of one of the open cursors.
        Read(prop::sample::Index, i64),
        Delete(prop::sample::Index),
        /// Drops an index, makes it again and sweeps.
        Drop(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        let shape = (0..60_usize, 0..300_usize, 1..20_usize);
        prop_oneof![
            4 => (0..3_usize, shape).prop_map(|(index, shape)| Step::Open(index, shape)),
            4 => (any::<prop::sample::Index>(), -1..25_i64).prop_map(|(at, n)| Step::Read(at, n)),
            1 => any::<prop::sample::Index>().prop_map(Step::Delete),
            1 => (0..3_usize).prop_map(Step::Drop),
        ]
    }

    /// What `cursors` keep, counted anew.
    fn counted(cursors: &Cursors) -> usize {
        let open = cursors.open.lock();
        let lefts = open.values().filter_map(|cursor| match &cursor.state {
            State::Open(left) => Some(left),
            _ => None,
        });
        lefts
            .map(|left| {
                let LeftTotals::Read { at, .. } = &left.totals else {
                    panic!("other totals");
                };
                assert_eq!(at.len(), left.rows.len());
                // No more unused room than what is used, so the count falls with every batch.
                assert!(left.rows.capacity() <= 2 * left.rows.len() + 1);
                left.rows.iter().map(row_bytes).sum::<usize>()
                    + left.rows.capacity() * size_of::<Row>()
                    + at.capacity() * size_of::<u64>()
            })
            .sum()
    }

    proptest! {
        #[test]
        fn open_cursors_stay_below_their_bytes(steps in prop::collection::vec(step(), 1..80)) {
            const MAX: usize = 30_000;
            const NAMES: [&str; 3] = ["a", "b", "c"];
            let cursors = Cursors::with_max_bytes(MAX);
            let mut made = [0_u8; 3];
            // Each open cursor: its id and its index.
            let mut open: Vec<(i64, usize)> = Vec::new();
            let mut next = 0;
            for step in steps {
                let now = made;
                let made_of = |name: &str| {
                    NAMES.iter().position(|n| *n == name).map(|i| vec![now[i]])
                };
                let before = cursors.bytes_kept();
                match step {
                    Step::Open(index, shape) => {
                        next += 1;
                        let opened =
                            open_texts(&cursors, next, NAMES[index], shape, MINUTE, &made_of);
                        match opened {
                            Ok((0, _)) => prop_assert_eq!(cursors.bytes_kept(), before),
                            Ok((id, _)) => open.push((id, index)),
                            Err(why) => {
                                prop_assert!(why.to_string().contains("on this pod"), "{}", why);
                                prop_assert_eq!(cursors.bytes_kept(), before);
                            }
                        }
                    }
                    Step::Read(at, count) if !open.is_empty() => {
                        let at = at.index(open.len());
                        let (id, index) = open[at];
                        let (id, batch) = cursors.read(NAMES[index], id, count, &made_of).unwrap();
                        if !batch.rows.is_empty() {
                            prop_assert!(cursors.bytes_kept() < before);
                        }
                        if id == 0 {
                            open.remove(at);
                        }
                    }
                    Step::Delete(at) if !open.is_empty() => {
                        let (id, index) = open.remove(at.index(open.len()));
                        cursors.delete(NAMES[index], id).unwrap();
                    }
                    Step::Read(..) | Step::Delete(_) => {}
                    Step::Drop(index) => {
                        made[index] += 1;
                        let now = made;
                        cursors.sweep(&|name| {
                            NAMES.iter().position(|n| *n == name).map(|i| vec![now[i]])
                        });
                        open.retain(|(_, of)| *of != index);
                    }
                }
                prop_assert_eq!(cursors.bytes_kept(), counted(&cursors));
                prop_assert!(cursors.bytes_kept() <= MAX);
            }
            let now = made;
            let made_of = |name: &str| NAMES.iter().position(|n| *n == name).map(|i| vec![now[i]]);
            for (id, index) in open {
                let (last, _) = cursors.read(NAMES[index], id, -1, &made_of).unwrap();
                prop_assert_eq!(last, 0);
            }
            prop_assert_eq!((cursors.bytes_kept(), cursors.rows_kept()), (0, 0));
        }
    }
}
