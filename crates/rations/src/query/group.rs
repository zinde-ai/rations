//! Grouping query results with `count`, `sum`, `min`, `max` and `avg` reducers.
//!
//! Each shard splits its filter result into groups and keeps one partial aggregate
//! per group; the partials of all shards are then merged exactly:
//!
//! - counts add, and so do sums (with `ExactSum`, so the sum does not depend on the
//!   order or on the number of shards), and min/max combine;
//! - `avg` is the merged sum divided by the merged number of records that have the
//!   field, never an average of averages.
//!
//! A group by one field intersects each dictionary entry's bitmap with the filter
//! result, so a plain `count()` visits no record. Groups by several fields, and the
//! numeric reducers, visit the records of the groups.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use roaring::RoaringBitmap;

use crate::deadline::{self, Deadline};
use crate::dict::RecordSet;
use crate::error::{Error, Result};
use crate::query::sort::{Order, SortIndex, SortValue};
use crate::schema::FieldType;
use crate::shard::Shard;
use crate::value::{FieldId, RecordId, ValueId};

/// One aggregate computed for every group.
///
/// `sum`, `min`, `max`, `avg`, `stddev` and `quantile` read a field's values as numbers: a
/// numeric field's, or a text or tag field's values that read as numbers (T087); records
/// missing the field, or whose value is not a number, are skipped by that reducer. The
/// others read the field's stored values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reducer {
    /// The number of records in the group.
    Count,
    /// The sum of the field over the group's records that have it.
    Sum(String),
    /// The smallest value of the field in the group.
    Min(String),
    /// The largest value of the field in the group.
    Max(String),
    /// The mean of the field over the group's records that have it.
    Avg(String),
    /// The number of distinct values of the field in the group (T087); of a
    /// [`fold_sort`](crate::schema::TagOptions::fold_sort) tag field, of the lower-cased
    /// values it groups by (T107).
    CountDistinct(String),
    /// The sample standard deviation (`n - 1`) of the field's values; 0 below two values.
    StdDev(String),
    /// The value at this fraction of the field's sorted values, by nearest rank: the
    /// `ceil(q * n)`-th, at least the first.
    Quantile(String, Fraction),
    /// The distinct values of the field in the group, in byte order.
    ToList(String),
    /// The field's value in the group's first record: the one with the smallest (`Asc`) or
    /// largest (`Desc`) value of the `by` field, records without it last, ties and no `by`
    /// broken by the smallest key.
    FirstValue(String, Option<(String, Order)>),
    /// Up to this many of the field's values, drawn uniformly at random from the group.
    RandomSample(String, usize),
}

/// A fraction from 0 to 1, as `Reducer::Quantile` takes.
///
/// ```
/// use rations::query::group::Fraction;
///
/// assert_eq!(Fraction::new(0.5)?.get(), 0.5);
/// assert!(Fraction::new(1.5).is_err());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Fraction(f64);

impl Fraction {
    /// The fraction `q`, or [`Error::InvalidNumber`] unless `0 <= q <= 1`.
    pub fn new(q: f64) -> Result<Self> {
        if (0.0..=1.0).contains(&q) {
            Ok(Fraction(q))
        } else {
            Err(Error::InvalidNumber(q.to_string()))
        }
    }

    /// The fraction.
    pub fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for Fraction {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for Fraction {}

impl Reducer {
    /// The number of records in the group.
    pub fn count() -> Self {
        Self::Count
    }

    /// The sum of the numeric field `field`.
    pub fn sum(field: impl Into<String>) -> Self {
        Self::Sum(field.into())
    }

    /// The smallest value of the numeric field `field`.
    pub fn min(field: impl Into<String>) -> Self {
        Self::Min(field.into())
    }

    /// The largest value of the numeric field `field`.
    pub fn max(field: impl Into<String>) -> Self {
        Self::Max(field.into())
    }

    /// The mean of the numeric field `field`.
    pub fn avg(field: impl Into<String>) -> Self {
        Self::Avg(field.into())
    }

    /// The number of distinct values of the field (see [`Reducer::CountDistinct`]).
    pub fn count_distinct(field: impl Into<String>) -> Self {
        Self::CountDistinct(field.into())
    }

    /// The sample standard deviation of the field's values.
    pub fn stddev(field: impl Into<String>) -> Self {
        Self::StdDev(field.into())
    }

    /// The value at fraction `q` of the field's sorted values (nearest rank).
    pub fn quantile(field: impl Into<String>, q: Fraction) -> Self {
        Self::Quantile(field.into(), q)
    }

    /// The distinct values of the field.
    pub fn to_list(field: impl Into<String>) -> Self {
        Self::ToList(field.into())
    }

    /// The field's value in the first record, by `by` (see [`Reducer::FirstValue`]).
    pub fn first_value(field: impl Into<String>, by: Option<(String, Order)>) -> Self {
        Self::FirstValue(field.into(), by)
    }

    /// Up to `size` of the field's values, drawn at random.
    pub fn random_sample(field: impl Into<String>, size: usize) -> Self {
        Self::RandomSample(field.into(), size)
    }
}

/// What groups are sorted by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupKey {
    /// A field named in `group_by`.
    Field(String),
    /// The result of the reducer at this position in `reduce`.
    Reducer(usize),
}

/// The result of one reducer for one group.
#[derive(Clone, Debug, PartialEq)]
pub enum Aggregate {
    /// A count of records (or of distinct values).
    Count(u64),
    /// A sum, minimum, maximum, mean, standard deviation or quantile. A sum beyond the
    /// `f64` range is `±inf`.
    Number(f64),
    /// One stored value (`FirstValue`).
    Value(Vec<u8>),
    /// Stored values (`ToList`, `RandomSample`).
    List(Vec<Vec<u8>>),
    /// The reducer had no input: no record of the group has its field.
    Null,
}

/// One group of a grouped query.
#[derive(Clone, Debug, PartialEq)]
pub struct Group {
    /// The value of each `group_by` field, in `group_by` order. `None` is the
    /// *missing* group: the records that lack the field. Numbers are in canonical form.
    pub values: Vec<Option<Vec<u8>>>,
    /// The result of each reducer, in `reduce` order.
    pub reduced: Vec<Aggregate>,
}

/// A sum of `f64` values that is exact: the result is the correctly rounded true sum,
/// whatever the order of the additions or the way they were split between shards.
///
/// It keeps Shewchuk's non-overlapping partial sums (as Python's `math.fsum`). Values of
/// magnitude at least 2^960 are kept apart, scaled down by 2^64, so that no partial sum
/// can overflow while adding; scaling by a power of two is exact for them.
///
#[derive(Clone, Debug, Default)]
pub(crate) struct ExactSum {
    pub(crate) small: Partials,
    /// Values of magnitude ≥ 1e288, scaled by 2^-64.
    pub(crate) big: Partials,
}

/// Values at or above this magnitude (about 2^958) go to the scaled-down accumulator.
const BIG: f64 = 1.0e288;
/// 2^64.
const TWO_64: f64 = 18_446_744_073_709_551_616.0;

impl ExactSum {
    /// Adds a finite value.
    pub(crate) fn add(&mut self, x: f64) {
        if x.abs() >= BIG {
            self.add_big(x / TWO_64);
        } else {
            self.add_small(x);
        }
    }

    // Small values are below 1e288 and scaled ones below 2^960, so neither accumulator
    // can overflow with fewer than 2^60 additions: the errors cannot happen.
    fn add_small(&mut self, x: f64) {
        let _ = self.small.add(x);
    }

    fn add_big(&mut self, x: f64) {
        let _ = self.big.add(x);
    }

    /// Adds everything `other` holds.
    pub(crate) fn merge(&mut self, other: &ExactSum) {
        for &p in &other.small.parts {
            self.add_small(p);
        }
        for &p in &other.big.parts {
            self.add_big(p);
        }
    }

    /// The correctly rounded sum; `±inf` if it is beyond the `f64` range.
    pub(crate) fn value(&self) -> f64 {
        let mut all = self.small.clone();
        for &p in &self.big.parts {
            let scaled = p * TWO_64;
            if scaled.is_infinite() {
                return scaled;
            }
            if let Err(infinite) = all.add(scaled) {
                return infinite;
            }
        }
        all.round()
    }
}

/// Non-overlapping partial sums whose exact sum is the exact sum of what was added.
#[derive(Clone, Debug, Default)]
pub(crate) struct Partials {
    pub(crate) parts: Vec<f64>,
}

impl Partials {
    /// Adds `x`. Fails with `±inf` (the sign of the overflowed sum) if a partial sum
    /// leaves the `f64` range, which can only happen when the true total does too.
    fn add(&mut self, mut x: f64) -> std::result::Result<(), f64> {
        let mut kept = 0;
        for at in 0..self.parts.len() {
            let mut y = self.parts[at];
            if x.abs() < y.abs() {
                std::mem::swap(&mut x, &mut y);
            }
            let hi = x + y;
            if hi.is_infinite() {
                return Err(hi);
            }
            let lo = y - (hi - x);
            if lo != 0.0 {
                self.parts[kept] = lo;
                kept += 1;
            }
            x = hi;
        }
        self.parts.truncate(kept);
        self.parts.push(x);
        Ok(())
    }

    /// Rounds the exact sum of the partials to the nearest `f64` (ties to even).
    fn round(&self) -> f64 {
        let mut at = self.parts.len();
        if at == 0 {
            return 0.0;
        }
        at -= 1;
        let mut hi = self.parts[at];
        let mut lo = 0.0;
        while at > 0 {
            let x = hi;
            at -= 1;
            let y = self.parts[at];
            hi = x + y;
            lo = y - (hi - x);
            if lo != 0.0 {
                break;
            }
        }
        // A tie between two floats is broken by the sign of what is left below.
        if at > 0
            && ((lo < 0.0 && self.parts[at - 1] < 0.0) || (lo > 0.0 && self.parts[at - 1] > 0.0))
        {
            let y = lo * 2.0;
            let x = hi + y;
            if y == x - hi {
                hi = x;
            }
        }
        hi
    }
}

/// What one shard (and then the merge) knows about one numeric field of one group.
#[derive(Clone, Debug, Default)]
pub(crate) struct FieldAcc {
    /// Records of the group that have the field.
    pub(crate) n: u64,
    pub(crate) sum: ExactSum,
    pub(crate) min: Option<f64>,
    pub(crate) max: Option<f64>,
    /// Welford's running mean and sum of squared deviations, for `StdDev` (T087).
    pub(crate) mean: f64,
    pub(crate) m2: f64,
}

impl FieldAcc {
    fn add(&mut self, x: f64) {
        self.n += 1;
        self.sum.add(x);
        self.min = Some(self.min.map_or(x, |m| m.min(x)));
        self.max = Some(self.max.map_or(x, |m| m.max(x)));
        let delta = x - self.mean;
        self.mean += delta / self.n as f64;
        self.m2 += delta * (x - self.mean);
    }

    fn merge(&mut self, other: &FieldAcc) {
        // Chan's parallel update of the mean and squared deviations.
        let (na, nb) = (self.n as f64, other.n as f64);
        if other.n > 0 {
            if self.n == 0 {
                self.mean = other.mean;
                self.m2 = other.m2;
            } else {
                let n = na + nb;
                let delta = other.mean - self.mean;
                self.mean += delta * nb / n;
                self.m2 += other.m2 + delta * delta * na * nb / n;
            }
        }
        // Saturating: counts of decoded parts are not trusted (T026).
        self.n = self.n.saturating_add(other.n);
        self.sum.merge(&other.sum);
        self.min = match (self.min, other.min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.max = match (self.max, other.max) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
    }
}

/// The record a `FirstValue` reducer keeps so far: its value of the `by` field, its key
/// (which breaks ties) and its value of the reduced field.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct First {
    pub(crate) by: Option<SortValue>,
    pub(crate) key: Vec<u8>,
    pub(crate) value: Option<Vec<u8>>,
}

/// A uniform random sample of a group's values: up to `size` of the `seen` values.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Sample {
    pub(crate) seen: u64,
    pub(crate) items: Vec<Vec<u8>>,
}

/// A group's partial aggregates.
#[derive(Clone, Debug)]
pub(crate) struct GroupAcc {
    pub(crate) count: u64,
    /// One per distinct field the query's reducers read as numbers.
    pub(crate) fields: Vec<FieldAcc>,
    /// The distinct values of each field `CountDistinct` or `ToList` reads (T087).
    pub(crate) distinct: Vec<std::collections::BTreeSet<Vec<u8>>>,
    /// Every number of each field `Quantile` reads.
    pub(crate) values: Vec<Vec<f64>>,
    /// One per `FirstValue` reducer.
    pub(crate) firsts: Vec<Option<First>>,
    /// One per `RandomSample` reducer.
    pub(crate) samples: Vec<Sample>,
}

/// A value as a number, if it is one or reads as one (`Text` values are parsed).
fn as_number(value: Option<SortValue>) -> Option<f64> {
    match value? {
        SortValue::Numeric(n) => Some(n.get()),
        SortValue::Text(bytes) => std::str::from_utf8(&bytes)
            .ok()?
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|x| x.is_finite()),
    }
}

/// A random index below `n` (n > 0), from a per-thread SplitMix64 seeded by the standard
/// library's random hasher keys.
fn random_below(n: u64) -> u64 {
    use std::cell::Cell;
    use std::hash::{BuildHasher, Hasher};
    thread_local! {
        static STATE: Cell<u64> = Cell::new({
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_u64(0x5eed);
            h.finish()
        });
    }
    STATE.with(|state| {
        let mut z = state.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        state.set(z);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    })
}

impl Sample {
    /// Reservoir sampling (algorithm R): every value seen has the same chance to stay.
    fn add(&mut self, value: Vec<u8>, size: usize) {
        self.seen += 1;
        if self.items.len() < size {
            self.items.push(value);
        } else if size > 0 {
            let at = random_below(self.seen);
            if let Some(slot) = usize::try_from(at)
                .ok()
                .and_then(|at| self.items.get_mut(at))
            {
                *slot = value;
            }
        }
    }

    /// Merges two samples so that the result is a uniform sample of both groups' values:
    /// each draw takes from one side with probability its remaining values' share.
    fn merge(&mut self, other: &Sample, size: usize) {
        let (mut left, mut right) = (std::mem::take(&mut self.items), other.items.clone());
        let (mut a, mut b) = (self.seen, other.seen);
        let mut out = Vec::new();
        while out.len() < size && (!left.is_empty() || !right.is_empty()) {
            let take_left = right.is_empty()
                || (!left.is_empty() && random_below(a.saturating_add(b).max(1)) < a);
            let side = if take_left { &mut left } else { &mut right };
            let at = usize::try_from(random_below(side.len() as u64)).unwrap_or(0);
            out.push(side.swap_remove(at));
            if take_left {
                a = a.saturating_sub(1);
            } else {
                b = b.saturating_sub(1);
            }
        }
        self.items = out;
        self.seen = self.seen.saturating_add(other.seen);
    }
}

/// Whether `new` should replace `old` as a `FirstValue`'s record: a `by` value before none,
/// the smaller (`Asc`) or larger (`Desc`) `by` value, then the smaller key.
fn better_first(new: &First, old: &First, order: Option<Order>) -> bool {
    let by = match (&new.by, &old.by) {
        (Some(x), Some(y)) => match order.unwrap_or(Order::Asc) {
            Order::Asc => x.cmp(y),
            Order::Desc => y.cmp(x),
        },
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    };
    by.then_with(|| new.key.cmp(&old.key)) == Ordering::Less
}

impl GroupAcc {
    fn new(plan: &GroupPlan) -> Self {
        Self {
            count: 0,
            fields: vec![FieldAcc::default(); plan.numeric.len()],
            distinct: vec![std::collections::BTreeSet::new(); plan.distinct.len()],
            values: vec![Vec::new(); plan.quantile.len()],
            firsts: vec![None; plan.firsts.len()],
            samples: vec![Sample::default(); plan.samples.len()],
        }
    }

    /// Counts the record `rid` and feeds its values to the accumulators.
    fn add_record(&mut self, shard: &Shard, plan: &GroupPlan, rid: RecordId) {
        self.count += 1;
        for (acc, &field) in self.fields.iter_mut().zip(&plan.numeric) {
            if let Some(x) = as_number(shard.sort_value(rid, field)) {
                acc.add(x);
            }
        }
        for (set, slot) in self.distinct.iter_mut().zip(&plan.distinct) {
            let value = if slot.folded {
                match shard.sort_value(rid, slot.field) {
                    Some(SortValue::Text(folded)) => Some(folded),
                    _ => shard.record_value(rid, slot.field),
                }
            } else {
                shard.record_value(rid, slot.field)
            };
            if let Some(value) = value {
                set.insert(value);
            }
        }
        for (values, &field) in self.values.iter_mut().zip(&plan.quantile) {
            if let Some(x) = as_number(shard.sort_value(rid, field)) {
                values.push(x);
            }
        }
        for (first, &(field, by)) in self.firsts.iter_mut().zip(&plan.firsts) {
            let candidate = First {
                by: by.and_then(|(by, _)| shard.sort_value(rid, by)),
                key: shard
                    .record_key(rid)
                    .map(|k| k.as_bytes().to_vec())
                    .unwrap_or_default(),
                value: shard.record_value(rid, field),
            };
            let order = by.map(|(_, order)| order);
            if first
                .as_ref()
                .is_none_or(|old| better_first(&candidate, old, order))
            {
                *first = Some(candidate);
            }
        }
        for (sample, &(field, size)) in self.samples.iter_mut().zip(&plan.samples) {
            if let Some(value) = shard.record_value(rid, field) {
                sample.add(value, size);
            }
        }
    }

    fn of_bitmap(
        shard: &Shard,
        plan: &GroupPlan,
        records: &RoaringBitmap,
        deadline: Deadline,
    ) -> Result<Self> {
        let mut acc = Self::new(plan);
        if plan.counts_only() {
            acc.count = records.len();
        } else {
            deadline
                .walk(records.iter())
                .for_each(|rid| acc.add_record(shard, plan, RecordId(rid)));
            deadline.check()?;
        }
        Ok(acc)
    }

    fn merge(&mut self, other: &GroupAcc, plan: &GroupPlan, deadline: Deadline) -> Result<()> {
        self.count = self.count.saturating_add(other.count);
        for (mine, theirs) in self.fields.iter_mut().zip(&other.fields) {
            mine.merge(theirs);
        }
        for (mine, theirs) in self.distinct.iter_mut().zip(&other.distinct) {
            mine.extend(deadline.walk(theirs.iter()).cloned());
            deadline.check()?;
        }
        for (mine, theirs) in self.values.iter_mut().zip(&other.values) {
            if deadline.limited() {
                for chunk in theirs.chunks(4096) {
                    deadline.check()?;
                    mine.extend_from_slice(chunk);
                }
            } else {
                mine.extend_from_slice(theirs);
            }
        }
        for ((mine, theirs), &(_, by)) in
            self.firsts.iter_mut().zip(&other.firsts).zip(&plan.firsts)
        {
            if let Some(theirs) = theirs {
                let order = by.map(|(_, order)| order);
                if mine
                    .as_ref()
                    .is_none_or(|old| better_first(theirs, old, order))
                {
                    *mine = Some(theirs.clone());
                }
            }
        }
        for ((mine, theirs), &(_, size)) in self
            .samples
            .iter_mut()
            .zip(&other.samples)
            .zip(&plan.samples)
        {
            mine.merge(theirs, size);
        }
        Ok(())
    }
}

/// The values of the group-by fields of a group, in `group_by` order (`None`: missing).
/// Ordered ascending, with the missing value after every present one.
///
/// A group by one field, the common case, keeps its value inline: the merge compares
/// every shard's groups against the merged ones, and one allocation less per group
/// is one dependent memory read less per comparison (T023). Build it with
/// [`GroupValues::new`] only, so that equal values have one representation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum GroupValues {
    One(Option<SortValue>),
    Many(Vec<Option<SortValue>>),
}

impl GroupValues {
    pub(crate) fn new(mut values: Vec<Option<SortValue>>) -> Self {
        if values.len() == 1 {
            Self::One(values.remove(0))
        } else {
            Self::Many(values)
        }
    }

    pub(crate) fn as_slice(&self) -> &[Option<SortValue>] {
        match self {
            Self::One(value) => std::slice::from_ref(value),
            Self::Many(values) => values,
        }
    }

    fn into_vec(self) -> Vec<Option<SortValue>> {
        match self {
            Self::One(value) => vec![value],
            Self::Many(values) => values,
        }
    }
}

impl PartialOrd for GroupValues {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GroupValues {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::One(a), Self::One(b)) => missing_last(a, b, Ord::cmp),
            _ => {
                let (a, b) = (self.as_slice(), other.as_slice());
                a.iter()
                    .zip(b)
                    .map(|(a, b)| missing_last(a, b, Ord::cmp))
                    .find(|ordering| ordering.is_ne())
                    // Same prefix: the shorter list first, so `cmp` agrees with `==`.
                    .unwrap_or_else(|| a.len().cmp(&b.len()))
            }
        }
    }
}

/// Orders two optional values, the missing one last.
fn missing_last<T>(a: &Option<T>, b: &Option<T>, cmp: impl Fn(&T, &T) -> Ordering) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => cmp(a, b),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

/// How one reducer reads the numeric accumulators.
#[derive(Clone, Copy, Debug)]
enum ReducerPlan {
    Count,
    Sum(usize),
    Min(usize),
    Max(usize),
    Avg(usize),
    StdDev(usize),
    /// Position in `distinct`.
    CountDistinct(usize),
    ToList(usize),
    /// Position in `quantile`, and the fraction.
    Quantile(usize, f64),
    /// Position in `firsts`.
    First(usize),
    /// Position in `samples`.
    Sample(usize),
}

/// What a group sort key reads.
#[derive(Clone, Copy, Debug)]
enum SortPlan {
    Field(usize),
    Reducer(usize),
}

/// One set of distinct values a group keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DistinctSlot {
    field: FieldId,
    /// For `CountDistinct` (`ToList` keeps its own set, of stored values).
    counted: bool,
    /// The values are folded: `CountDistinct` of a
    /// [`fold_sort`](crate::schema::TagOptions::fold_sort) tag field counts the values it
    /// groups by (T107).
    folded: bool,
}

/// A grouped query resolved against a collection's schema.
#[derive(Clone, Debug)]
pub(crate) struct GroupPlan {
    group: Vec<FieldId>,
    /// The distinct fields the reducers read as numbers.
    numeric: Vec<FieldId>,
    /// The fields whose distinct values are kept (`CountDistinct`, `ToList`).
    distinct: Vec<DistinctSlot>,
    /// The distinct fields whose numbers are kept (`Quantile`).
    quantile: Vec<FieldId>,
    /// Per `FirstValue`: the field and the `by` field with its order.
    firsts: Vec<(FieldId, Option<(FieldId, Order)>)>,
    /// Per `RandomSample`: the field and the sample size.
    samples: Vec<(FieldId, usize)>,
    reducers: Vec<ReducerPlan>,
    sort: Vec<(SortPlan, Order)>,
}

impl GroupPlan {
    /// Whether a group needs nothing but its count, so no record is read.
    fn counts_only(&self) -> bool {
        self.numeric.is_empty()
            && self.distinct.is_empty()
            && self.quantile.is_empty()
            && self.firsts.is_empty()
            && self.samples.is_empty()
    }
}

impl GroupPlan {
    /// Resolves and validates a grouped query. Group-by fields must be indexed
    /// ([`Error::UnknownField`]), reducer fields must be numeric
    /// ([`Error::UnknownField`], [`Error::WrongFieldType`]), and a group sort key
    /// must be a `group_by` field or a reducer position ([`Error::UnknownField`]).
    /// With `totals_only`, reducers and the sort are dropped after validation:
    /// only the number of groups is needed.
    pub(crate) fn resolve(
        group_by: &[Arc<str>],
        reducers: &[Reducer],
        sort: &[(GroupKey, Order)],
        lookup: impl Fn(&str) -> Option<(FieldId, FieldType)>,
        totals_only: bool,
    ) -> Result<GroupPlan> {
        let find = |name: &str| lookup(name).ok_or_else(|| Error::UnknownField(name.to_owned()));
        let group = group_by
            .iter()
            .map(|name| find(name).map(|(id, _)| id))
            .collect::<Result<Vec<_>>>()?;
        // The position of `id` in `list`, added if missing.
        let slot = |list: &mut Vec<FieldId>, id: FieldId| {
            list.iter().position(|&f| f == id).unwrap_or_else(|| {
                list.push(id);
                list.len() - 1
            })
        };
        // The position of the set of `field`'s distinct values, added if missing.
        let distinct_slot = |list: &mut Vec<DistinctSlot>,
                             (field, kind): (FieldId, FieldType),
                             counted: bool| {
            let folded = counted && matches!(kind, FieldType::Tag(options) if options.fold_sort);
            let wanted = DistinctSlot {
                field,
                counted,
                folded,
            };
            list.iter().position(|&s| s == wanted).unwrap_or_else(|| {
                list.push(wanted);
                list.len() - 1
            })
        };
        let (mut numeric, mut distinct, mut quantile) = (Vec::new(), Vec::new(), Vec::new());
        let (mut firsts, mut samples) = (Vec::new(), Vec::new());
        let mut plans = Vec::with_capacity(reducers.len());
        for reducer in reducers {
            let plan = match reducer {
                Reducer::Count => ReducerPlan::Count,
                Reducer::Sum(name)
                | Reducer::Min(name)
                | Reducer::Max(name)
                | Reducer::Avg(name)
                | Reducer::StdDev(name) => {
                    // Any indexed field: a text value that reads as a number counts (T087).
                    let at = slot(&mut numeric, find(name)?.0);
                    match reducer {
                        Reducer::Sum(_) => ReducerPlan::Sum(at),
                        Reducer::Min(_) => ReducerPlan::Min(at),
                        Reducer::Max(_) => ReducerPlan::Max(at),
                        Reducer::Avg(_) => ReducerPlan::Avg(at),
                        _ => ReducerPlan::StdDev(at),
                    }
                }
                Reducer::CountDistinct(name) => {
                    ReducerPlan::CountDistinct(distinct_slot(&mut distinct, find(name)?, true))
                }
                Reducer::ToList(name) => {
                    ReducerPlan::ToList(distinct_slot(&mut distinct, find(name)?, false))
                }
                Reducer::Quantile(name, q) => {
                    ReducerPlan::Quantile(slot(&mut quantile, find(name)?.0), q.get())
                }
                Reducer::FirstValue(name, by) => {
                    let by = match by {
                        Some((by, order)) => Some((find(by)?.0, *order)),
                        None => None,
                    };
                    firsts.push((find(name)?.0, by));
                    ReducerPlan::First(firsts.len() - 1)
                }
                Reducer::RandomSample(name, size) => {
                    samples.push((find(name)?.0, *size));
                    ReducerPlan::Sample(samples.len() - 1)
                }
            };
            plans.push(plan);
        }
        let sorts = sort
            .iter()
            .map(|(key, order)| {
                let plan = match key {
                    GroupKey::Field(name) => SortPlan::Field(
                        group_by
                            .iter()
                            .position(|g| g.as_ref() == name)
                            .ok_or_else(|| Error::UnknownField(name.clone()))?,
                    ),
                    GroupKey::Reducer(at) if *at < reducers.len() => SortPlan::Reducer(*at),
                    GroupKey::Reducer(at) => {
                        return Err(Error::UnknownField(format!("reducer {at}")))
                    }
                };
                Ok((plan, *order))
            })
            .collect::<Result<Vec<_>>>()?;
        if totals_only {
            return Ok(GroupPlan {
                group,
                numeric: Vec::new(),
                distinct: Vec::new(),
                quantile: Vec::new(),
                firsts: Vec::new(),
                samples: Vec::new(),
                reducers: Vec::new(),
                sort: Vec::new(),
            });
        }
        Ok(GroupPlan {
            group,
            numeric,
            distinct,
            quantile,
            firsts,
            samples,
            reducers: plans,
            sort: sorts,
        })
    }
}

impl GroupPlan {
    /// The plan of `query` for merging partial groups that come from other databases.
    /// It holds the reducer and sort positions, which depend on the query alone; the
    /// field ids are placeholders (one distinct id per name), as no database is read.
    /// Fields were validated where the partial groups were made.
    pub(crate) fn for_merge(query: &crate::query::Query) -> Result<GroupPlan> {
        let names = std::cell::RefCell::new(Vec::<String>::new());
        let lookup = |name: &str| {
            let mut names = names.borrow_mut();
            let at = names.iter().position(|n| n == name).unwrap_or_else(|| {
                names.push(name.to_owned());
                names.len() - 1
            });
            Some((FieldId(u32::try_from(at).ok()?), FieldType::Numeric))
        };
        GroupPlan::resolve(
            query.group_by.as_deref().unwrap_or(&[]),
            &query.reducers,
            &query.group_sort,
            lookup,
            matches!(query.projection, crate::query::Projection::CountOnly),
        )
    }

    /// Whether a partial group has the shape this plan expects.
    pub(crate) fn fits(&self, values: &GroupValues, acc: &GroupAcc) -> bool {
        values.as_slice().len() == self.group.len()
            && acc.fields.len() == self.numeric.len()
            && acc.distinct.len() == self.distinct.len()
            && acc.values.len() == self.quantile.len()
            && acc.firsts.len() == self.firsts.len()
            && acc.samples.len() == self.samples.len()
    }
}

/// Merges groups with equal values; each group's partial aggregates combine exactly (a
/// random sample, uniformly).
fn combine(
    shards: Vec<Vec<(GroupValues, GroupAcc)>>,
    plan: &GroupPlan,
    deadline: Deadline,
) -> Result<BTreeMap<GroupValues, GroupAcc>> {
    let mut merged: BTreeMap<GroupValues, GroupAcc> = BTreeMap::new();
    for (i, (values, acc)) in shards.into_iter().flatten().enumerate() {
        deadline.at(i)?;
        match merged.get_mut(&values) {
            Some(existing) => existing.merge(&acc, plan, deadline)?,
            None => {
                merged.insert(values, acc);
            }
        }
    }
    Ok(merged)
}

/// Combines the groups of several shards or databases into one list, still partial
/// (not reduced), for sending to a merging node.
pub(crate) fn combine_groups(
    shards: Vec<Vec<(GroupValues, GroupAcc)>>,
    plan: &GroupPlan,
    deadline: Deadline,
) -> Result<Vec<(GroupValues, GroupAcc)>> {
    let groups = deadline
        .walk(combine(shards, plan, deadline)?.into_iter())
        .collect();
    deadline.check()?;
    Ok(groups)
}

/// Splits one shard's matches into groups with their partial aggregates.
pub(crate) fn group_shard(
    shard: &Shard,
    matches: &RoaringBitmap,
    plan: &GroupPlan,
    deadline: Deadline,
) -> Result<Vec<(GroupValues, GroupAcc)>> {
    deadline.check()?;
    match plan.group.as_slice() {
        [] if matches.is_empty() => Ok(Vec::new()),
        [] => Ok(vec![(
            GroupValues::new(Vec::new()),
            GroupAcc::of_bitmap(shard, plan, matches, deadline)?,
        )]),
        [field] => group_by_one(shard, matches, plan, *field, deadline),
        fields => group_by_many(shard, matches, plan, fields, deadline),
    }
}

/// One group-by field: each dictionary entry's bitmap meets the matches, and the
/// records without the field form the missing group.
fn group_by_one(
    shard: &Shard,
    matches: &RoaringBitmap,
    plan: &GroupPlan,
    field: FieldId,
    deadline: Deadline,
) -> Result<Vec<(GroupValues, GroupAcc)>> {
    let Some((index, present)) = shard.sort_index(field) else {
        // No index: every match lacks the field.
        return Ok(vec![(
            GroupValues::One(None),
            GroupAcc::of_bitmap(shard, plan, matches, deadline)?,
        )]);
    };
    let entries = match &index {
        SortIndex::Text(dict) => dict.len(),
        SortIndex::Numeric(dict) => dict.len(),
    };
    // At most one group per entry and per match, plus the missing group: no regrowth
    // while pushing, and no reservation for a selective filter on a unique field.
    let mut groups = Vec::with_capacity(entries.min(matches.len() as usize) + 1);
    let mut push = |value: SortValue, records: &RecordSet| -> Result<()> {
        let acc = if plan.counts_only() {
            // Only a count is needed: no bitmap of the hits is built.
            let count = count_in(records, matches);
            if count == 0 {
                return Ok(());
            }
            let mut acc = GroupAcc::new(plan);
            acc.count = count;
            acc
        } else {
            let hits = records.intersection(matches);
            if hits.is_empty() {
                return Ok(());
            }
            GroupAcc::of_bitmap(
                shard,
                plan,
                &hits,
                if hits.len() > 1 {
                    deadline
                } else {
                    Deadline::default()
                },
            )?
        };
        groups.push((GroupValues::One(Some(value)), acc));
        Ok(())
    };
    match index {
        SortIndex::Text(dict) => {
            for (i, entry) in dict.iter().enumerate() {
                deadline.at(i)?;
                push(SortValue::Text(entry.value.to_vec()), entry.records)?;
            }
        }
        SortIndex::Numeric(dict) => {
            for (i, entry) in dict.iter().enumerate() {
                deadline.at(i)?;
                push(SortValue::Numeric(*entry.value), entry.records)?;
            }
        }
    }
    let missing = matches - present;
    if !missing.is_empty() {
        groups.push((
            GroupValues::One(None),
            GroupAcc::of_bitmap(shard, plan, &missing, deadline)?,
        ));
    }
    deadline.check()?;
    Ok(groups)
}

/// How many ids of `records` are in `matches`, without building the intersection.
fn count_in(records: &RecordSet, matches: &RoaringBitmap) -> u64 {
    if records.len() == 1 {
        records.iter().filter(|&id| matches.contains(id)).count() as u64
    } else {
        records.as_bitmap().intersection_len(matches)
    }
}

/// Several group-by fields: visits each match once and groups it by its value ids.
fn group_by_many(
    shard: &Shard,
    matches: &RoaringBitmap,
    plan: &GroupPlan,
    fields: &[FieldId],
    deadline: Deadline,
) -> Result<Vec<(GroupValues, GroupAcc)>> {
    let mut groups: HashMap<Vec<Option<ValueId>>, GroupAcc> = HashMap::new();
    for (i, rid) in matches.iter().enumerate() {
        deadline.at(i)?;
        let rid = RecordId(rid);
        let ids = shard
            .value_ids(rid, fields)
            .unwrap_or_else(|| vec![None; fields.len()]);
        groups
            .entry(ids)
            .or_insert_with(|| GroupAcc::new(plan))
            .add_record(shard, plan, rid);
    }
    let groups = deadline
        .walk(groups.into_iter())
        .map(|(ids, acc)| {
            let values = ids
                .iter()
                .zip(fields)
                .map(|(id, &field)| id.and_then(|id| shard.value_of(field, id)))
                .collect();
            (GroupValues::new(values), acc)
        })
        .collect();
    deadline.check()?;
    Ok(groups)
}

/// Merges the shards' groups, sorts them, and returns the number of groups and the
/// requested page of them.
pub(crate) fn merge_groups(
    shards: Vec<Vec<(GroupValues, GroupAcc)>>,
    plan: &GroupPlan,
    offset: usize,
    limit: usize,
    deadline: Deadline,
) -> Result<(u64, Vec<Group>)> {
    let merged = combine(shards, plan, deadline)?;
    let total = merged.len() as u64;
    if limit == 0 {
        return Ok((total, Vec::new()));
    }
    // Ascending group values first, so that ties of a stable sort are ordered by them.
    let mut groups: Vec<(GroupValues, Vec<Aggregate>)> = deadline
        .walk(merged.into_iter())
        .map(|(values, acc)| {
            let reduced = plan
                .reducers
                .iter()
                .map(|r| aggregate(*r, &acc, deadline))
                .collect::<Result<_>>()?;
            Ok((values, reduced))
        })
        .collect::<Result<_>>()?;
    deadline.check()?;
    if !plan.sort.is_empty() {
        deadline::sort(
            &mut groups,
            usize::MAX,
            |a, b| {
                plan.sort
                    .iter()
                    .map(|&(key, order)| compare(key, order, a, b))
                    .find(|ordering| ordering.is_ne())
                    .unwrap_or(Ordering::Equal)
            },
            deadline,
            true,
        )?;
    }
    let page = deadline
        .walk(groups.into_iter().skip(offset).take(limit))
        .map(|(values, reduced)| Group {
            values: values
                .into_vec()
                .into_iter()
                .map(|value| {
                    value.map(|value| match value {
                        SortValue::Text(bytes) => bytes,
                        SortValue::Numeric(n) => n.to_string().into_bytes(),
                    })
                })
                .collect(),
            reduced,
        })
        .collect();
    deadline.check()?;
    Ok((total, page))
}

fn aggregate(reducer: ReducerPlan, acc: &GroupAcc, deadline: Deadline) -> Result<Aggregate> {
    let number = |at: usize, read: &dyn Fn(&FieldAcc) -> Option<f64>| {
        read(&acc.fields[at]).map_or(Aggregate::Null, Aggregate::Number)
    };
    let value = match reducer {
        ReducerPlan::Count => Aggregate::Count(acc.count),
        ReducerPlan::Sum(at) => number(at, &|f| (f.n > 0).then(|| f.sum.value())),
        ReducerPlan::Min(at) => number(at, &|f| f.min),
        ReducerPlan::Max(at) => number(at, &|f| f.max),
        ReducerPlan::Avg(at) => number(at, &|f| (f.n > 0).then(|| f.sum.value() / f.n as f64)),
        // Below two values, and without any, the deviation is 0, as in Redis.
        ReducerPlan::StdDev(at) => {
            let f = &acc.fields[at];
            Aggregate::Number(if f.n < 2 {
                0.0
            } else {
                (f.m2.max(0.0) / (f.n - 1) as f64).sqrt()
            })
        }
        ReducerPlan::CountDistinct(at) => Aggregate::Count(acc.distinct[at].len() as u64),
        ReducerPlan::ToList(at) => {
            Aggregate::List(deadline.walk(acc.distinct[at].iter()).cloned().collect())
        }
        ReducerPlan::Quantile(at, q) => {
            let mut values = deadline
                .walk(acc.values[at].iter())
                .copied()
                .collect::<Vec<_>>();
            deadline.check()?;
            if values.is_empty() {
                return Ok(Aggregate::Null);
            }
            deadline::sort(&mut values, usize::MAX, f64::total_cmp, deadline, true)?;
            // Nearest rank: the ceil(q * n)-th value, at least the first.
            let rank = (q * values.len() as f64).ceil() as usize;
            Aggregate::Number(values[rank.clamp(1, values.len()) - 1])
        }
        ReducerPlan::First(at) => match acc.firsts[at].as_ref().and_then(|f| f.value.clone()) {
            Some(value) => Aggregate::Value(value),
            None => Aggregate::Null,
        },
        ReducerPlan::Sample(at) => Aggregate::List(
            deadline
                .walk(acc.samples[at].items.iter())
                .cloned()
                .collect(),
        ),
    };
    deadline.check()?;
    Ok(value)
}

/// Compares two groups by one sort key; missing values and `Null` come last in both
/// directions.
fn compare(
    key: SortPlan,
    order: Order,
    a: &(GroupValues, Vec<Aggregate>),
    b: &(GroupValues, Vec<Aggregate>),
) -> Ordering {
    let directed = |ordering: Ordering| match order {
        Order::Asc => ordering,
        Order::Desc => ordering.reverse(),
    };
    match key {
        SortPlan::Field(at) => missing_last(&a.0.as_slice()[at], &b.0.as_slice()[at], |x, y| {
            directed(x.cmp(y))
        }),
        SortPlan::Reducer(at) => match (&a.1[at], &b.1[at]) {
            (Aggregate::Count(x), Aggregate::Count(y)) => directed(x.cmp(y)),
            (Aggregate::Number(x), Aggregate::Number(y)) => directed(x.total_cmp(y)),
            (Aggregate::Value(x), Aggregate::Value(y)) => directed(x.cmp(y)),
            (Aggregate::Null, Aggregate::Null) => Ordering::Equal,
            (Aggregate::Null, _) => Ordering::Greater,
            (_, Aggregate::Null) => Ordering::Less,
            // One reducer never yields a count for one group and a number for another.
            _ => Ordering::Equal,
        },
    }
}

/// The part of `every_loop_looks_at_the_limit` for the private reducers of a grouped query.
#[cfg(test)]
pub(crate) fn check_reducers_look_at_the_limit() {
    let mut acc = GroupAcc {
        count: 2,
        fields: Vec::new(),
        distinct: vec![Default::default()],
        values: vec![vec![2.0, 1.0]],
        firsts: Vec::new(),
        samples: Vec::new(),
    };
    acc.distinct[0].extend([b"a".to_vec(), b"b".to_vec()]);
    for reducer in [
        ReducerPlan::Count,
        ReducerPlan::ToList(0),
        ReducerPlan::Quantile(0, 0.5),
    ] {
        let result = aggregate(reducer, &acc, Deadline::expired());
        assert!(matches!(result, Err(crate::Error::QueryTimeout(1))));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sum_of(values: &[f64]) -> f64 {
        let mut sum = ExactSum::default();
        for &x in values {
            sum.add(x);
        }
        sum.value()
    }

    #[test]
    fn sums_are_exact_and_independent_of_order_and_splitting() {
        assert_eq!(sum_of(&[]), 0.0);
        assert_eq!(sum_of(&[1e100, 1.0, -1e100]), 1.0);
        let tenths = [0.1; 10];
        assert_eq!(sum_of(&tenths), 1.0); // plain addition gives 0.9999999999999999
        assert_eq!(tenths.iter().sum::<f64>(), 0.999_999_999_999_999_9);

        let values: Vec<f64> = (0..200)
            .map(|i| f64::from(i) * 0.37 - 20.0 + 1e-3 / f64::from(i + 1))
            .collect();
        let whole = sum_of(&values);
        let mut reversed = values.clone();
        reversed.reverse();
        assert_eq!(sum_of(&reversed), whole);
        for parts in [2, 3, 16] {
            let mut merged = ExactSum::default();
            for part in 0..parts {
                let mut piece = ExactSum::default();
                for (i, &x) in values.iter().enumerate() {
                    if i % parts == part {
                        piece.add(x);
                    }
                }
                merged.merge(&piece);
            }
            assert_eq!(merged.value(), whole);
        }
    }

    #[test]
    fn sums_beyond_the_range_are_infinite_not_nan() {
        let mut values = vec![f64::MAX];
        values.extend(std::iter::repeat_n(9e287, 12_000));
        assert_eq!(sum_of(&values), f64::INFINITY);
        let negated: Vec<f64> = values.iter().map(|x| -x).collect();
        assert_eq!(sum_of(&negated), f64::NEG_INFINITY);
        // Merging two halves reaches the same answer.
        let (a, b) = values.split_at(6_000);
        let (mut left, mut right) = (ExactSum::default(), ExactSum::default());
        a.iter().for_each(|&x| left.add(x));
        b.iter().for_each(|&x| right.add(x));
        left.merge(&right);
        assert_eq!(left.value(), f64::INFINITY);
    }

    #[test]
    fn huge_values_do_not_overflow_in_between() {
        assert_eq!(sum_of(&[1e308, 1e308, -1e308]), 1e308);
        assert_eq!(sum_of(&[-1e308, 1e308, 1e308, 1.0]), 1e308);
        assert_eq!(sum_of(&[1e308, 1e308]), f64::INFINITY);
        assert_eq!(sum_of(&[-1e308, -1e308]), f64::NEG_INFINITY);
        assert_eq!(sum_of(&[1e300, 1.0, 1e-300]), 1e300);
    }

    #[test]
    fn missing_values_sort_after_present_ones() {
        let present = GroupValues::new(vec![Some(SortValue::Text(b"z".to_vec()))]);
        let missing = GroupValues::new(vec![None]);
        assert!(present < missing);
        assert!(GroupValues::new(vec![None, None]) == GroupValues::new(vec![None, None]));
    }

    #[test]
    fn one_value_has_one_representation_and_orders_like_a_list() {
        let a = GroupValues::new(vec![Some(SortValue::Text(b"a".to_vec()))]);
        assert_eq!(a, GroupValues::One(Some(SortValue::Text(b"a".to_vec()))));
        assert_eq!(
            a.clone().into_vec(),
            vec![Some(SortValue::Text(b"a".to_vec()))]
        );
        let ab = GroupValues::new(vec![Some(SortValue::Text(b"a".to_vec())), None]);
        assert_eq!(ab.as_slice().len(), 2);
        // A shared prefix orders the shorter list first, so `cmp` agrees with `==`.
        assert_eq!(a.cmp(&ab), Ordering::Less);
        assert!(GroupValues::new(Vec::new()).into_vec().is_empty());
    }

    #[test]
    fn count_in_matches_the_intersection_for_one_and_many_ids() {
        let matches: RoaringBitmap = [1, 2, 3, 10].into_iter().collect();
        for ids in [vec![], vec![2], vec![7], vec![1, 3, 5, 10], vec![4, 5]] {
            let set = RecordSet::from_bitmap(ids.iter().copied().collect());
            assert_eq!(
                count_in(&set, &matches),
                set.intersection(&matches).len(),
                "{ids:?}"
            );
        }
    }
}
