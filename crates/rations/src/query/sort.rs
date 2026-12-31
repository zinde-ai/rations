//! Sorting query results by one or more indexed fields.
//!
//! Each shard walks the first sort field's dictionary in order and emits the records
//! of its filter result, breaking ties on the further sort fields and then by key;
//! records missing the first field come last. Shards stop after `offset + limit`
//! candidates, and their sorted streams are merged (k-way) up to the same bound.
//!
//! A query that continues after a position (`Query::after`) enters the dictionary at the
//! position's value instead of walking up to it, and of the entries it visits only that
//! value's can hold records up to the position. When few records match, the matches are
//! read and compared with the position instead.
//!
//! An order by key alone (`Query::sort_by_key`) is a sort without fields: every match ties,
//! and a shard selects the first keys among all its matches.
//!
//! A shard picks *candidates* (sort values, key, record id) and does not copy rows: with
//! 16 shards, 16 × `offset + limit` candidates are picked for a page of `limit` rows, and
//! copying a row costs about as much as picking a hundred candidates (T019). The
//! collection copies only the rows of the merged page, in a second short read of each
//! shard that supplied one (see `Collection::query`).

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::Arc;

use roaring::RoaringBitmap;

use crate::deadline::{self, Deadline};
use crate::dict::{NumericDict, RecordSet, TextDict};
use crate::error::{Error, Result};
use crate::query::Row;
use crate::shard::{RowFields, Shard};
use crate::value::{FieldId, Number, RecordId};

/// The direction of one sort field.
///
/// Records missing the field sort last in both directions. Ties are broken by the
/// next sort field, and finally by key in ascending byte order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Order {
    /// Smallest value first: numbers by value, text byte-wise.
    Asc,
    /// Largest value first.
    Desc,
}

/// A sort field resolved against a collection's schema.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SortField {
    id: FieldId,
    order: Order,
}

/// Resolves the requested sort fields. Every name must be an indexed field
/// (`lookup` returns its id), otherwise this fails with [`Error::UnknownField`].
pub(crate) fn resolve(
    sort: &[(Arc<str>, Order)],
    lookup: impl Fn(&str) -> Option<FieldId>,
) -> Result<Vec<SortField>> {
    sort.iter()
        .map(|(name, order)| {
            let id = lookup(name).ok_or_else(|| Error::UnknownField(name.to_string()))?;
            Ok(SortField { id, order: *order })
        })
        .collect()
}

/// A shard's dictionary of one indexed field, walked in value order.
pub(crate) enum SortIndex<'a> {
    Text(&'a TextDict),
    Numeric(&'a NumericDict),
}

impl SortIndex<'_> {
    /// The number of distinct values.
    fn len(&self) -> usize {
        match self {
            Self::Text(dict) => dict.len(),
            Self::Numeric(dict) => dict.len(),
        }
    }
}

/// Whether to sort the `matches` records directly instead of walking the dictionary
/// of `entries` values until `take` records are found (T019).
///
/// The walk visits about `take × entries / matches` entries when matches are spread
/// evenly over the values (and at most `entries`, so `take` counts at most `matches`
/// here: an unlimited query is `matches < entries`); sorting costs about `matches`
/// record reads. The choice only affects speed, never the order of the result.
fn prefer_records(matches: u64, entries: usize, take: usize) -> bool {
    let matches = u128::from(matches);
    let take = (take as u128).min(matches);
    matches * matches < take * entries as u128
}

/// One record's value of a sort field. All values of one field have the same variant.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SortValue {
    Text(Vec<u8>),
    Numeric(Number),
}

/// A record chosen for a shard's sorted output, with the sort-field values it was
/// ordered by (`None`: missing). Its row is copied later, or at once on request.
#[derive(Debug)]
pub(crate) struct Candidate {
    pub(crate) values: Vec<Option<SortValue>>,
    pub(crate) key: Arc<str>,
    /// The record's id in the shard it was picked from.
    pub(crate) rid: RecordId,
    /// The copied row, when the shard was asked to copy rows with its picks.
    pub(crate) row: Option<Row>,
}

impl Candidate {
    /// A candidate that comes from another database (a decoded `QueryParts`): it has
    /// no record id here and carries its copied row.
    pub(crate) fn detached(values: Vec<Option<SortValue>>, row: Row) -> Self {
        Self {
            values,
            key: Arc::clone(&row.key),
            rid: RecordId(0),
            row: Some(row),
        }
    }
}

/// A record's place in the sort order: its sort-field values and its key.
pub(crate) type Place<'a> = (&'a [Option<SortValue>], &'a str);

/// Compares two records by their sort-field values (missing last in either
/// direction), then by key ascending.
fn compare(
    fields: &[SortField],
    (a_values, a_key): Place<'_>,
    (b_values, b_key): Place<'_>,
) -> Ordering {
    for ((a, b), field) in a_values.iter().zip(b_values).zip(fields) {
        let ordering = match (a, b) {
            (Some(a), Some(b)) => match field.order {
                Order::Asc => a.cmp(b),
                Order::Desc => b.cmp(a),
            },
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    a_key.cmp(b_key)
}

/// The sort values of record `rid`, and whether it comes after `after` if that is given.
pub(crate) fn place_of(
    shard: &Shard,
    fields: &[SortField],
    rid: RecordId,
    after: Option<Place<'_>>,
) -> Option<(Vec<Option<SortValue>>, bool)> {
    let key = shard.record_key(rid)?;
    let values: Vec<_> = fields
        .iter()
        .map(|field| shard.sort_value(rid, field.id))
        .collect();
    let follows =
        after.is_none_or(|after| compare(fields, (&values, key), after) == Ordering::Greater);
    Some((values, follows))
}

/// Stage 4 for one shard, under its read lock: the first `take` matches in sort
/// order, of those that come after `after` if it is given. Their rows are copied now for
/// `row_fields` if it is `Some`, otherwise left to the caller. `fields` must be resolved
/// against this shard's schema, and `after` must fit them; without fields the order is by
/// key alone.
pub(crate) fn sort_shard(
    shard: &Shard,
    matches: &RoaringBitmap,
    fields: &[SortField],
    after: Option<Place<'_>>,
    take: usize,
    row_fields: Option<&RowFields>,
    deadline: Deadline,
) -> Result<Vec<Candidate>> {
    deadline.check()?;
    if take == 0 {
        return Ok(Vec::new());
    }
    let mut picked = Vec::new();
    let Some(first) = fields.first() else {
        let all = First::Shared(None);
        add_group(
            shard,
            fields,
            all,
            matches,
            after,
            take,
            &mut picked,
            deadline,
        )?;
        return with_rows(shard, picked, row_fields, deadline);
    };
    // Groups before the position are never visited, so of the groups that are, only the
    // one that shares its first value can hold records up to it.
    let first_after = after.and_then(|(values, _)| values.first());
    let within = |value: &Option<SortValue>| after.filter(|_| first_after == Some(value));
    let Some((index, present)) = shard.sort_index(first.id) else {
        // No index for the field: every match lacks it.
        add_group(
            shard,
            fields,
            First::Shared(None),
            matches,
            within(&None),
            take,
            &mut picked,
            deadline,
        )?;
        return with_rows(shard, picked, row_fields, deadline);
    };
    // Matches that have the first field. None of them follows a record that lacks it.
    let having = match first_after {
        Some(None) => 0,
        _ => matches.intersection_len(present),
    };
    let from = first_after.and_then(Option::as_ref);
    // Few matches in a big dictionary (a filtered query): sorting the matches is
    // cheaper than walking dictionary entries that hold none of them. Same order.
    let mut by_record = prefer_records(having, index.len(), take);
    if having > 0 && !by_record {
        // Matches not yet visited: the walk stops once none are left, without visiting
        // the rest of the dictionary. After a position this still counts the matches
        // before it, which is safe but may never reach zero; `visited` bounds that walk.
        let mut remaining = having;
        let mut visited = 0u64;
        let mut outcome = Ok(());
        let mut visit = |value: SortValueRef<'_>, records: &RecordSet, picked: &mut Vec<_>| {
            // Written only on expiry: assigning every time would drop the old value per entry.
            if let Err(error) = deadline.at(visited as usize) {
                outcome = Err(error);
                return true;
            }
            visited += 1;
            let hits = records.intersection(matches);
            if hits.is_empty() {
                // By now reading every match would have cost less: perhaps all that is
                // left of the dictionary holds none.
                by_record = from.is_some() && visited > having;
                return by_record;
            }
            remaining = remaining.saturating_sub(hits.len());
            let value = Some(value.to_owned());
            let after = within(&value);
            let first = First::Shared(value);
            match add_group(shard, fields, first, &hits, after, take, picked, deadline) {
                Ok(full) => full || remaining == 0,
                Err(error) => {
                    outcome = Err(error);
                    true
                }
            }
        };
        let (text, number) = match from {
            Some(SortValue::Text(bytes)) => (Some(bytes.as_slice()), None),
            Some(SortValue::Numeric(number)) => (None, Some(*number)),
            None => (None, None),
        };
        let bound = number.map_or(Bound::Unbounded, Bound::Included);
        match (index, first.order) {
            (SortIndex::Text(dict), Order::Asc) => dict
                .starting_at(text)
                .any(|e| visit(SortValueRef::Text(e.value), e.records, &mut picked)),
            (SortIndex::Text(dict), Order::Desc) => dict
                .up_to(text)
                .rev()
                .any(|e| visit(SortValueRef::Text(e.value), e.records, &mut picked)),
            (SortIndex::Numeric(dict), Order::Asc) => dict
                .range((bound, Bound::Unbounded))
                .any(|e| visit(SortValueRef::Numeric(*e.value), e.records, &mut picked)),
            (SortIndex::Numeric(dict), Order::Desc) => dict
                .range((Bound::Unbounded, bound))
                .rev()
                .any(|e| visit(SortValueRef::Numeric(*e.value), e.records, &mut picked)),
        };
        outcome?;
    }
    if having > 0 && by_record {
        // Also after a walk that was given up: start over from the records.
        picked.clear();
        add_group(
            shard,
            fields,
            First::PerRecord,
            &(matches & present),
            after,
            take,
            &mut picked,
            deadline,
        )?;
    }
    if picked.len() < take {
        add_group(
            shard,
            fields,
            First::Shared(None),
            &(matches - present),
            within(&None),
            take,
            &mut picked,
            deadline,
        )?;
    }
    with_rows(shard, picked, row_fields, deadline)
}

/// Copies the rows of the picked candidates if `row_fields` is given.
fn with_rows(
    shard: &Shard,
    mut picked: Vec<Candidate>,
    row_fields: Option<&RowFields>,
    deadline: Deadline,
) -> Result<Vec<Candidate>> {
    if let Some(row_fields) = row_fields {
        let mut i = 0;
        let mut stopped = false;
        picked.retain_mut(|candidate| {
            stopped |= deadline.at(i).is_err();
            i += 1;
            if stopped {
                return false;
            }
            candidate.row = shard.query_row(candidate.rid, row_fields);
            candidate.row.is_some()
        });
    }
    deadline.check()?;
    Ok(picked)
}

/// A borrowed value of a dictionary entry, copied only for entries with matches.
#[derive(Clone, Copy)]
enum SortValueRef<'a> {
    Text(&'a [u8]),
    Numeric(Number),
}

impl SortValueRef<'_> {
    fn to_owned(self) -> SortValue {
        match self {
            Self::Text(bytes) => SortValue::Text(bytes.to_vec()),
            Self::Numeric(number) => SortValue::Numeric(number),
        }
    }
}

/// The first sort value of the records of a group.
enum First {
    /// All records of the group have this value (`None`: all lack the field).
    Shared(Option<SortValue>),
    /// The records may differ; read each one's value.
    PerRecord,
}

/// Appends the records of `group` (which share `first` as their first sort value,
/// or have it read one by one)
/// in sort order, leaving out those up to `after` and keeping at most `take` picks in
/// total. Returns whether `take` picks were reached.
// The existing sort inputs are shared by all groups, while each group supplies its hits and first value.
#[allow(clippy::too_many_arguments)]
fn add_group(
    shard: &Shard,
    fields: &[SortField],
    first: First,
    group: &RoaringBitmap,
    after: Option<Place<'_>>,
    take: usize,
    picked: &mut Vec<Candidate>,
    deadline: Deadline,
) -> Result<bool> {
    let deadline = if group.len() <= 1 {
        Deadline::default()
    } else {
        deadline
    };
    let room = take.saturating_sub(picked.len());
    let follows = |values: &[Option<SortValue>], key: &str| {
        after.is_none_or(|after| compare(fields, (values, key), after) == Ordering::Greater)
    };
    if let (0 | 1, First::Shared(value)) = (fields.len(), &first) {
        // No sort field, or one and a shared value: the records tie, so only keys decide.
        // Order borrowed keys and build candidates for the chosen ones only (T019).
        let mut keys: Vec<(&Arc<str>, RecordId)> = deadline
            .walk(group.iter())
            .filter_map(|id| Some((shard.record_key(RecordId(id))?, RecordId(id))))
            .filter(|(key, _)| follows(std::slice::from_ref(value), key))
            .collect();
        deadline::sort(&mut keys, room, |a, b| a.0.cmp(b.0), deadline, false)?;
        picked.extend(deadline.walk(keys.into_iter()).map(|(key, rid)| Candidate {
            values: fields.iter().map(|_| value.clone()).collect(),
            key: Arc::clone(key),
            rid,
            row: None,
        }));
        deadline.check()?;
        return Ok(picked.len() >= take);
    }
    if let ([field], First::PerRecord) = (fields, &first) {
        // For a single sort field, keep the value inline and borrow the key.
        // Only the winners need owned candidates for the cross-shard merge.
        let mut values: Vec<_> = deadline
            .walk(group.iter())
            .filter_map(|id| {
                let rid = RecordId(id);
                Some((shard.sort_value(rid, field.id), shard.record_key(rid)?, rid))
            })
            .filter(|(value, key, _)| follows(std::slice::from_ref(value), key))
            .collect();
        deadline::sort(
            &mut values,
            room,
            |a, b| {
                compare(
                    fields,
                    (std::slice::from_ref(&a.0), a.1),
                    (std::slice::from_ref(&b.0), b.1),
                )
            },
            deadline,
            false,
        )?;
        picked.extend(
            deadline
                .walk(values.into_iter())
                .map(|(value, key, rid)| Candidate {
                    values: vec![value],
                    key: Arc::clone(key),
                    rid,
                    row: None,
                }),
        );
        deadline.check()?;
        return Ok(picked.len() >= take);
    }
    let mut candidates: Vec<Candidate> = deadline
        .walk(group.iter())
        .filter_map(|id| {
            let rid = RecordId(id);
            let key = Arc::clone(shard.record_key(rid)?);
            let mut values = Vec::with_capacity(fields.len());
            values.push(match &first {
                First::Shared(value) => value.clone(),
                First::PerRecord => fields.first().and_then(|f| shard.sort_value(rid, f.id)),
            });
            values.extend(fields.iter().skip(1).map(|f| shard.sort_value(rid, f.id)));
            Some(Candidate {
                values,
                key,
                rid,
                row: None,
            })
        })
        .filter(|candidate| follows(&candidate.values, &candidate.key))
        .collect();
    let by =
        |a: &Candidate, b: &Candidate| compare(fields, (&a.values, &a.key), (&b.values, &b.key));
    deadline::sort(&mut candidates, room, by, deadline, false)?;
    picked.extend(candidates);
    Ok(picked.len() >= take)
}

/// Stage 5 with a sort: k-way merges the shards' sorted candidates, stopping after
/// `take`. Each candidate comes back with the index of the shard it was picked from.
#[cfg(test)]
pub(crate) fn merge(
    shards: Vec<Vec<Candidate>>,
    fields: &[SortField],
    take: usize,
) -> Vec<(usize, Candidate)> {
    merge_until(shards, fields, take, Deadline::default()).unwrap_or_default()
}

pub(crate) fn merge_until(
    shards: Vec<Vec<Candidate>>,
    fields: &[SortField],
    take: usize,
    deadline: Deadline,
) -> Result<Vec<(usize, Candidate)>> {
    deadline.check()?;
    let mut streams: Vec<_> = shards.into_iter().map(Vec::into_iter).collect();
    let mut heap = BinaryHeap::with_capacity(streams.len());
    for (shard, stream) in streams.iter_mut().enumerate() {
        if let Some(item) = stream.next() {
            heap.push(Head {
                item,
                shard,
                fields,
            });
        }
    }
    let mut merged = Vec::new();
    while merged.len() < take {
        deadline.at(merged.len())?;
        let Some(Head { item, shard, .. }) = heap.pop() else {
            break;
        };
        if let Some(next) = streams.get_mut(shard).and_then(Iterator::next) {
            heap.push(Head {
                item: next,
                shard,
                fields,
            });
        }
        merged.push((shard, item));
    }
    deadline.check()?;
    Ok(merged)
}

/// The next candidate of one shard's stream, ordered so that the max-heap pops the
/// smallest first.
struct Head<'a> {
    item: Candidate,
    shard: usize,
    fields: &'a [SortField],
}

impl Head<'_> {
    fn ordering(&self, other: &Self) -> Ordering {
        compare(
            self.fields,
            (&self.item.values, &self.item.key),
            (&other.item.values, &other.item.key),
        )
    }
}

impl PartialEq for Head<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.ordering(other) == Ordering::Equal
    }
}

impl Eq for Head<'_> {}

impl PartialOrd for Head<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Head<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ordering(other).reverse()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(order: Order) -> SortField {
        SortField {
            id: FieldId(0),
            order,
        }
    }

    fn num(n: f64) -> Option<SortValue> {
        Number::new(n).ok().map(SortValue::Numeric)
    }

    #[test]
    fn missing_sorts_last_in_both_directions_and_keys_break_ties() {
        for order in [Order::Asc, Order::Desc] {
            let fields = [field(order)];
            let some = [num(1.0)];
            assert_eq!(
                compare(&fields, (&some, "z"), (&[None], "a")),
                Ordering::Less
            );
            assert_eq!(
                compare(&fields, (&[None], "a"), (&[None], "b")),
                Ordering::Less
            );
            assert_eq!(
                compare(&fields, (&some, "b"), (&some, "a")),
                Ordering::Greater
            );
        }
        let desc = [field(Order::Desc)];
        assert_eq!(
            compare(&desc, (&[num(2.0)], "b"), (&[num(1.0)], "a")),
            Ordering::Less
        );
    }

    #[test]
    fn records_are_sorted_directly_only_when_that_is_cheaper_than_the_walk() {
        // A page of 100 from 62 matches among 6 250 values: sort the matches.
        assert!(prefer_records(62, 6250, 100));
        // Everything (no limit) among few values: walk the dictionary.
        assert!(!prefer_records(1_000_000, 10, usize::MAX));
        assert!(!prefer_records(5000, 5000, usize::MAX));
        // Everything among many more values than matches: sort the matches.
        assert!(prefer_records(100, 5000, usize::MAX));
        assert!(!prefer_records(0, 0, 0));
    }

    #[test]
    fn resolve_reports_the_first_unknown_name() {
        let sort: Vec<(Arc<str>, Order)> =
            vec![("a".into(), Order::Asc), ("nope".into(), Order::Desc)];
        let lookup = |name: &str| (name == "a").then_some(FieldId(3));
        match resolve(&sort, lookup) {
            Err(Error::UnknownField(name)) => assert_eq!(name, "nope"),
            other => panic!("unexpected {other:?}"),
        }
        let ok = resolve(&sort[..1], lookup).map(|f| f.len());
        assert_eq!(ok.ok(), Some(1));
    }

    #[test]
    fn merge_interleaves_sorted_streams_and_stops_at_take() {
        let fields = [field(Order::Asc)];
        let stream = |items: &[(f64, &str)]| -> Vec<Candidate> {
            items
                .iter()
                .map(|&(n, key)| Candidate {
                    values: vec![num(n)],
                    key: key.into(),
                    rid: RecordId(0),
                    row: None,
                })
                .collect()
        };
        let shards = vec![
            stream(&[(1.0, "a"), (3.0, "c"), (5.0, "e")]),
            Vec::new(),
            stream(&[(2.0, "b"), (3.0, "b2"), (4.0, "d")]),
        ];
        let keys: Vec<String> = merge(shards, &fields, 5)
            .into_iter()
            .map(|(_, candidate)| candidate.key.to_string())
            .collect();
        assert_eq!(keys, ["a", "b", "b2", "c", "d"]);
    }
}
