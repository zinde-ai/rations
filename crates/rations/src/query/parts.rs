//! Query parts: one database's mergeable share of a query result.
//!
//! A routing node asks every database (partition) for [`QueryParts`] with
//! [`Collection::query_parts`](crate::collection::Collection::query_parts) and merges
//! them with [`QueryParts::merge`], the way a collection merges its shards:
//!
//! - **unsorted**: the total and up to `offset + limit` rows, concatenated in the order
//!   of the parts (row order is unspecified, as for one database);
//! - **sorted**: the total and the first `offset + limit` rows with the sort values
//!   they were ordered by, k-way merged by the same code as the shards' candidates
//!   (after a [`Position`], the first `limit` rows that follow it); a query ordered by
//!   [key](Query::sort_by_key) is a sorted one without sort values;
//! - **grouped**: the partial aggregate of every group (count, sum, min, max per
//!   numeric field), combined by the same code as the shards' groups; `avg` is only
//!   computed at the end, from the merged sum and count.
//!
//! Parts encode to bytes ([`QueryParts::encode`]) and decode back
//! ([`QueryParts::decode`]) so they can cross a network.

use std::sync::Arc;

use crate::collection::RecordFields;
use crate::deadline::Deadline;
use crate::error::{Error, Result};
use crate::query::group::{self, ExactSum, FieldAcc, GroupAcc, GroupPlan, GroupValues};
use crate::query::sort::{self, Candidate, SortValue};
use crate::query::{Position, Projection, Query, QueryResult, Row};
use crate::score::Explain;
use crate::value::{FieldId, Number};

/// The first bytes of encoded parts, with the format version.
/// Version 2 (T087): a group's parts also carry what the newer reducers need.
/// Version 3 (T175): a row also carries its score and the account of it.
const MAGIC: &[u8; 4] = b"RQP\x03";

/// One database's partial result of a query, to be merged with the parts of the other
/// databases by [`QueryParts::merge`]. Make it with
/// [`Collection::query_parts`](crate::collection::Collection::query_parts).
///
/// The contents are opaque; they depend on the query (rows, sorted rows or groups),
/// and `merge` rejects parts that do not fit the query it is given.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::query::{parts::QueryParts, Order, Query};
/// use rations::schema::Schema;
///
/// let query = Query::new().sort_by("n", Order::Asc).keys_only();
/// let mut parts = Vec::new();
/// for records in [[("a", "1"), ("c", "3")], [("b", "2"), ("d", "4")]] {
///     let db = Database::new(Config::default());
///     let items = db.create_collection("items", Schema::new().numeric("n"))?;
///     for (key, n) in records {
///         items.insert(key, &[("n", n.as_bytes())])?;
///     }
///     // Parts cross the network as bytes.
///     parts.push(QueryParts::decode(&items.query_parts(&query)?.encode())?);
/// }
/// let result = QueryParts::merge(parts, &query)?;
/// let keys: Vec<&str> = result.rows.iter().map(|row| row.key.as_ref()).collect();
/// assert_eq!(result.total, 4);
/// assert_eq!(keys, ["a", "b", "c", "d"]);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct QueryParts {
    kind: Kind,
}

#[derive(Debug)]
enum Kind {
    /// An unsorted, ungrouped query.
    Rows { total: u64, rows: Vec<Row> },
    /// A sorted query: rows in sort order with their sort values (none if ordered by key).
    Sorted { total: u64, rows: Vec<SortedRow> },
    /// A grouped query: partial groups.
    Groups(Vec<(GroupValues, GroupAcc)>),
}

/// A row with the values of the sort fields it was ordered by (`None`: missing).
#[derive(Debug)]
struct SortedRow {
    values: Vec<Option<SortValue>>,
    row: Row,
}

impl QueryParts {
    pub(crate) fn rows(total: u64, rows: Vec<Row>) -> Self {
        Self {
            kind: Kind::Rows { total, rows },
        }
    }

    pub(crate) fn sorted(total: u64, candidates: Vec<Candidate>) -> Self {
        let rows = candidates
            .into_iter()
            .filter_map(|c| {
                Some(SortedRow {
                    values: c.values,
                    row: c.row?,
                })
            })
            .collect();
        Self {
            kind: Kind::Sorted { total, rows },
        }
    }

    pub(crate) fn groups(groups: Vec<(GroupValues, GroupAcc)>) -> Self {
        Self {
            kind: Kind::Groups(groups),
        }
    }

    /// Merges the parts of several databases into the result of `query` over all of
    /// them, as if one database held every record. `query` must be the query the
    /// parts were made for, and the parts must come from
    /// [`Collection::query_parts`](crate::collection::Collection::query_parts) (possibly
    /// through `encode` and `decode`): only their shape is checked, not their order or
    /// sums. Fields are not validated again: that happened where the
    /// parts were made.
    ///
    /// Parts do not say which word statistics they were scored with. The position of a page
    /// ordered by score carries those of `query`: of the position it continues after, or else
    /// the ones given with [`ScoreSpec::stats`](crate::query::ScoreSpec::stats).
    ///
    /// Fails with [`Error::InvalidQueryParts`] if the parts do not fit the query (a
    /// different kind of query, or a different number of sort values, group values or
    /// aggregates), and with [`Error::InvalidArgument`] if the query's
    /// [position](Query::after) has another shape than it (the types of its sort values are
    /// checked where the parts are made). No parts give an empty result.
    pub fn merge(
        parts: impl IntoIterator<Item = QueryParts>,
        query: &Query,
    ) -> Result<QueryResult> {
        Self::merge_within(parts, query, usize::MAX)
    }

    /// [`merge`](Self::merge) that fails with [`Error::ReplyTooLarge`] if the rows of the merged
    /// page take more than `max_bytes`, counted as they are encoded in parts (key, field names
    /// and values, sort values, explanation). Groups are not counted: an aggregation has no such
    /// limit.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::{parts::QueryParts, Query};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert("a", &[])?;
    /// let parts = || items.query_parts(&Query::new());
    /// assert!(QueryParts::merge_within([parts()?], &Query::new(), 1000).is_ok());
    /// assert!(QueryParts::merge_within([parts()?], &Query::new(), 1).is_err());
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn merge_within(
        parts: impl IntoIterator<Item = QueryParts>,
        query: &Query,
        max_bytes: usize,
    ) -> Result<QueryResult> {
        let deadline = query.deadline;
        deadline.check()?;
        query.check_after()?;
        let kinds = parts.into_iter().map(|p| p.kind);
        if query.is_grouped() {
            let plan = GroupPlan::for_merge(query)?;
            let mut shards = Vec::new();
            for kind in kinds {
                let Kind::Groups(groups) = kind else {
                    return Err(mismatch("grouped query, parts are not groups"));
                };
                if !deadline
                    .walk(groups.iter())
                    .all(|(values, acc)| plan.fits(values, acc))
                {
                    return Err(mismatch(
                        "groups do not fit the query's group-by and reducers",
                    ));
                }
                deadline.check()?;
                shards.push(groups);
            }
            let (total, groups) =
                group::merge_groups(shards, &plan, query.offset, query.page_limit(), deadline)?;
            return Ok(QueryResult {
                total,
                rows: Vec::new(),
                groups,
                position: None,
            });
        }
        let sort_fields = sort::resolve(&query.sort, |_| Some(FieldId(0)))?;
        let mut total = 0u64;
        if !query.is_sorted() {
            let mut all = Vec::new();
            for kind in kinds {
                let Kind::Rows { total: t, rows } = kind else {
                    return Err(mismatch("unsorted query, parts are not plain rows"));
                };
                total = total.saturating_add(t);
                all.push(rows);
            }
            let mut all: Vec<Row> = deadline.walk(all.into_iter().flatten()).collect();
            if query.score.is_some() {
                crate::collection::rank_rows_until(&mut all, deadline)?;
            }
            let page = query.page(all.into_iter());
            let mut meter = Meter::new(max_bytes);
            for (i, row) in page.iter().enumerate() {
                deadline.at(i)?;
                meter.add(row_bytes(row))?;
            }
            deadline.check()?;
            return Ok(QueryResult {
                total,
                position: Position::of_scored(query, &page, query.given_stats()),
                rows: query.project(page),
                groups: Vec::new(),
            });
        }
        let mut streams = Vec::new();
        for kind in kinds {
            let Kind::Sorted { total: t, rows } = kind else {
                return Err(mismatch("sorted query, parts are not sorted rows"));
            };
            if deadline
                .walk(rows.iter())
                .any(|r| r.values.len() != sort_fields.len())
            {
                return Err(mismatch("sort values do not fit the query's sort fields"));
            }
            total = total.saturating_add(t);
            streams.push(
                deadline
                    .walk(rows.into_iter())
                    .map(|r| Candidate::detached(r.values, r.row))
                    .collect(),
            );
        }
        let merged = sort::merge_until(streams, &sort_fields, query.rows_per_shard(), deadline)?;
        let page = query.page_of(merged.into_iter());
        let mut meter = Meter::new(max_bytes);
        for (i, (_, c)) in page.iter().enumerate() {
            deadline.at(i)?;
            let row = c.row.as_ref().map_or(0, row_bytes);
            meter.add(values_bytes(&c.values) + row)?;
        }
        let position = page
            .last()
            .map(|(_, last)| Position::sorted(&last.values, &last.key));
        let rows = deadline
            .walk(page.into_iter())
            .filter_map(|(_, c)| c.row)
            .collect();
        deadline.check()?;
        Ok(QueryResult {
            total,
            rows: query.project(rows),
            groups: Vec::new(),
            position,
        })
    }

    /// Encodes the parts to bytes, for sending to the node that merges them.
    /// [`decode`](Self::decode) reads them back, exactly.
    pub fn encode(&self) -> Vec<u8> {
        self.encode_until(Deadline::default()).unwrap_or_default()
    }

    pub(crate) fn encode_until(&self, deadline: Deadline) -> Result<Vec<u8>> {
        // Also for the loops that made the parts.
        deadline.check()?;
        let mut out = MAGIC.to_vec();
        match &self.kind {
            Kind::Rows { total, rows } => {
                out.push(0);
                put_u64(&mut out, *total);
                put_len(&mut out, rows.len());
                for (i, row) in rows.iter().enumerate() {
                    deadline.at(i)?;
                    put_row(&mut out, row);
                }
            }
            Kind::Sorted { total, rows } => {
                out.push(1);
                put_u64(&mut out, *total);
                put_len(&mut out, rows.len());
                for (i, r) in rows.iter().enumerate() {
                    deadline.at(i)?;
                    put_len(&mut out, r.values.len());
                    r.values.iter().for_each(|v| put_sort_value(&mut out, v));
                    put_row(&mut out, &r.row);
                }
            }
            Kind::Groups(groups) => {
                out.push(2);
                put_len(&mut out, groups.len());
                for (i, (values, acc)) in groups.iter().enumerate() {
                    deadline.at(i)?;
                    put_len(&mut out, values.as_slice().len());
                    values
                        .as_slice()
                        .iter()
                        .for_each(|v| put_sort_value(&mut out, v));
                    put_acc(&mut out, acc);
                }
            }
        }
        Ok(out)
    }

    /// Decodes parts written by [`encode`](Self::encode). Fails with
    /// [`Error::InvalidQueryParts`] on bytes that are truncated, have trailing bytes,
    /// are in another format version, or hold invalid numbers.
    pub fn decode(bytes: &[u8]) -> Result<QueryParts> {
        Self::decode_until(bytes, Deadline::default())
    }

    pub(crate) fn decode_until(bytes: &[u8], deadline: Deadline) -> Result<QueryParts> {
        let mut r = Reader::new(bytes);
        if r.take(MAGIC.len())? != MAGIC {
            return Err(bad("not query parts, or an unknown version"));
        }
        let kind = match r.u8()? {
            0 => {
                let total = r.u64()?;
                let rows = r.list_until(deadline, Reader::row)?;
                Kind::Rows { total, rows }
            }
            1 => {
                let total = r.u64()?;
                let rows = r.list_until(deadline, |r| {
                    let values = r.list(Reader::sort_value)?;
                    Ok(SortedRow {
                        values,
                        row: r.row()?,
                    })
                })?;
                Kind::Sorted { total, rows }
            }
            2 => Kind::Groups(r.list_until(deadline, |r| {
                let values = GroupValues::new(r.list(Reader::sort_value)?);
                Ok((values, r.acc()?))
            })?),
            _ => return Err(bad("unknown kind")),
        };
        if !r.is_empty() {
            return Err(bad("trailing bytes"));
        }
        Ok(Self { kind })
    }
}

impl Query {
    /// How many groups the page of a grouped query holds at most.
    pub(crate) fn page_limit(&self) -> usize {
        match self.projection {
            Projection::CountOnly => 0,
            _ => self.limit.unwrap_or(usize::MAX),
        }
    }
}

/// Counts the bytes of the rows of a reply against a limit.
pub(crate) struct Meter {
    limit: usize,
    used: usize,
}

impl Meter {
    pub(crate) fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    /// Fails with [`Error::ReplyTooLarge`] once the bytes added are more than the limit.
    pub(crate) fn add(&mut self, bytes: usize) -> Result<()> {
        self.used = self.used.saturating_add(bytes);
        if self.used > self.limit {
            return Err(Error::ReplyTooLarge(self.limit));
        }
        Ok(())
    }
}

/// The bytes `put_row` writes for `row`.
pub(crate) fn row_bytes(row: &Row) -> usize {
    let fields: usize = row
        .fields
        .iter()
        .map(|(name, value)| 16 + name.len() + value.len())
        .sum();
    let score = if row.score.is_some() { 9 } else { 1 };
    let explain = row.explain.as_ref().map_or(0, explain_bytes);
    16 + row.key.len() + fields + score + 1 + explain
}

fn explain_bytes(explain: &Explain) -> usize {
    16 + explain.text.len() + explain.children.iter().map(explain_bytes).sum::<usize>()
}

/// The bytes the sort values of a row take in encoded parts, with their count.
pub(crate) fn values_bytes(values: &[Option<SortValue>]) -> usize {
    let each = values.iter().map(|value| match value {
        None => 1,
        Some(SortValue::Text(bytes)) => 9 + bytes.len(),
        Some(SortValue::Numeric(_)) => 9,
    });
    8 + each.sum::<usize>()
}

fn mismatch(what: &str) -> Error {
    Error::InvalidQueryParts(format!("parts do not fit the query: {what}"))
}

fn bad(what: &str) -> Error {
    Error::InvalidQueryParts(what.to_owned())
}

pub(crate) fn put_u64(out: &mut Vec<u8>, n: u64) {
    out.extend_from_slice(&n.to_le_bytes());
}

pub(crate) fn put_len(out: &mut Vec<u8>, n: usize) {
    put_u64(out, n as u64);
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

pub(crate) fn put_f64(out: &mut Vec<u8>, x: f64) {
    put_u64(out, x.to_bits());
}

fn put_opt_f64(out: &mut Vec<u8>, x: Option<f64>) {
    match x {
        Some(x) => {
            out.push(1);
            put_f64(out, x);
        }
        None => out.push(0),
    }
}

pub(crate) fn put_sort_value(out: &mut Vec<u8>, value: &Option<SortValue>) {
    match value {
        None => out.push(0),
        Some(SortValue::Text(bytes)) => {
            out.push(1);
            put_bytes(out, bytes);
        }
        Some(SortValue::Numeric(n)) => {
            out.push(2);
            put_f64(out, n.get());
        }
    }
}

fn put_row(out: &mut Vec<u8>, row: &Row) {
    put_bytes(out, row.key.as_bytes());
    put_len(out, row.fields.len());
    for (name, value) in &row.fields {
        put_bytes(out, name.as_bytes());
        put_bytes(out, value);
    }
    put_opt_f64(out, row.score);
    match &row.explain {
        Some(explain) => {
            out.push(1);
            put_explain(out, explain);
        }
        None => out.push(0),
    }
}

fn put_explain(out: &mut Vec<u8>, explain: &Explain) {
    put_bytes(out, explain.text.as_bytes());
    put_len(out, explain.children.len());
    explain
        .children
        .iter()
        .for_each(|child| put_explain(out, child));
}

fn put_floats(out: &mut Vec<u8>, floats: &[f64]) {
    put_len(out, floats.len());
    floats.iter().for_each(|&x| put_f64(out, x));
}

fn put_acc(out: &mut Vec<u8>, acc: &GroupAcc) {
    put_u64(out, acc.count);
    put_len(out, acc.fields.len());
    for field in &acc.fields {
        put_u64(out, field.n);
        put_floats(out, &field.sum.small.parts);
        put_floats(out, &field.sum.big.parts);
        put_opt_f64(out, field.min);
        put_opt_f64(out, field.max);
        put_f64(out, field.mean);
        put_f64(out, field.m2);
    }
    put_len(out, acc.distinct.len());
    for set in &acc.distinct {
        put_len(out, set.len());
        set.iter().for_each(|v| put_bytes(out, v));
    }
    put_len(out, acc.values.len());
    for values in &acc.values {
        put_floats(out, values);
    }
    put_len(out, acc.firsts.len());
    for first in &acc.firsts {
        match first {
            None => out.push(0),
            Some(first) => {
                out.push(1);
                put_sort_value(out, &first.by);
                put_bytes(out, &first.key);
                match &first.value {
                    None => out.push(0),
                    Some(value) => {
                        out.push(1);
                        put_bytes(out, value);
                    }
                }
            }
        }
    }
    put_len(out, acc.samples.len());
    for sample in &acc.samples {
        put_u64(out, sample.seen);
        put_len(out, sample.items.len());
        sample.items.iter().for_each(|v| put_bytes(out, v));
    }
}

/// The distinct-value sets of a group's parts.
fn r_list_sets(r: &mut Reader<'_>) -> Result<Vec<std::collections::BTreeSet<Vec<u8>>>> {
    r.list(|r| Ok(r.list(Reader::bytes)?.into_iter().collect()))
}

/// A cursor over encoded parts, or a page token; every read checks the bytes left.
pub(crate) struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, n: usize) -> Result<&[u8]> {
        if n > self.buf.len() {
            return Err(bad("truncated"));
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Ok(head)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        let byte = self.take(1)?.first().copied();
        byte.ok_or_else(|| bad("truncated"))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(bytes))
    }

    /// An element count. Every element takes at least one byte, so a count beyond the
    /// bytes left is corrupt (and must not be allocated).
    fn len(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?)
            .ok()
            .filter(|&n| n <= self.buf.len())
            .ok_or_else(|| bad("length beyond the data"))
    }

    pub(crate) fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.u64()?))
    }

    fn finite(&mut self) -> Result<f64> {
        Number::new(self.f64()?)
            .map(Number::get)
            .map_err(|_| bad("number is not finite"))
    }

    /// An optional score: any float, NaN included.
    fn opt_f64(&mut self) -> Result<Option<f64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.f64().map(Some),
            _ => Err(bad("invalid flag")),
        }
    }

    fn opt_finite(&mut self) -> Result<Option<f64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.finite().map(Some),
            _ => Err(bad("invalid flag")),
        }
    }

    pub(crate) fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.len()?;
        Ok(self.take(n)?.to_vec())
    }

    pub(crate) fn text(&mut self) -> Result<Arc<str>> {
        String::from_utf8(self.bytes()?)
            .map(Arc::from)
            .map_err(|_| bad("text is not UTF-8"))
    }

    pub(crate) fn list<T>(&mut self, read: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        self.list_until(Deadline::default(), read)
    }

    fn list_until<T>(
        &mut self,
        deadline: Deadline,
        mut read: impl FnMut(&mut Self) -> Result<T>,
    ) -> Result<Vec<T>> {
        let n = self.len()?;
        // Grown element by element, so a count is never allocated before its data is.
        let mut items = Vec::new();
        for i in 0..n {
            deadline.at(i)?;
            items.push(read(self)?);
        }
        Ok(items)
    }

    pub(crate) fn sort_value(&mut self) -> Result<Option<SortValue>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(SortValue::Text(self.bytes()?))),
            2 => Ok(Some(SortValue::Numeric(
                Number::new(self.f64()?).map_err(|_| bad("number is not finite"))?,
            ))),
            _ => Err(bad("unknown value tag")),
        }
    }

    fn row(&mut self) -> Result<Row> {
        let key = self.text()?;
        let fields: RecordFields = self.list(|r| Ok((r.text()?, r.bytes()?)))?;
        let score = self.opt_f64()?;
        let explain = match self.u8()? {
            0 => None,
            1 => Some(self.explain(0)?),
            _ => return Err(bad("invalid flag")),
        };
        Ok(Row {
            key,
            fields,
            score,
            explain,
        })
    }

    /// An explanation tree, at most 64 deep so that damaged bytes cannot exhaust the stack.
    fn explain(&mut self, depth: usize) -> Result<Explain> {
        if depth > 64 {
            return Err(bad("explanation nested too deep"));
        }
        Ok(Explain {
            text: String::from_utf8(self.bytes()?).map_err(|_| bad("text is not UTF-8"))?,
            children: self.list(|r| r.explain(depth + 1))?,
        })
    }

    fn acc(&mut self) -> Result<GroupAcc> {
        let count = self.u64()?;
        let fields = self.list(|r| {
            let n = r.u64()?;
            let mut sum = ExactSum::default();
            sum.small.parts = r.list(Reader::finite)?;
            sum.big.parts = r.list(Reader::finite)?;
            Ok(FieldAcc {
                n,
                sum,
                min: r.opt_finite()?,
                max: r.opt_finite()?,
                mean: r.f64()?,
                m2: r.f64()?,
            })
        })?;
        let distinct = r_list_sets(self)?;
        let values = self.list(|r| r.list(Reader::f64))?;
        let firsts = self.list(|r| match r.u8()? {
            0 => Ok(None),
            1 => {
                let by = r.sort_value()?;
                let key = r.bytes()?;
                let value = match r.u8()? {
                    0 => None,
                    1 => Some(r.bytes()?),
                    _ => return Err(bad("invalid flag")),
                };
                Ok(Some(group::First { by, key, value }))
            }
            _ => Err(bad("invalid flag")),
        })?;
        let samples = self.list(|r| {
            Ok(group::Sample {
                seen: r.u64()?,
                items: r.list(Reader::bytes)?,
            })
        })?;
        Ok(GroupAcc {
            count,
            fields,
            distinct,
            values,
            firsts,
            samples,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::group::{Aggregate, Reducer};

    #[test]
    fn the_bytes_counted_are_the_bytes_encoded() {
        let row = || Row {
            key: "key".into(),
            fields: vec![("name".into(), b"value".to_vec())],
            score: Some(1.0),
            explain: Some(Explain {
                text: "a".into(),
                children: vec![Explain {
                    text: "bc".into(),
                    children: Vec::new(),
                }],
            }),
        };
        // Before the rows: the magic, the kind, the total and the count.
        let head = 21;
        let parts = QueryParts::rows(1, vec![row()]);
        assert_eq!(parts.encode().len(), head + row_bytes(&row()));
        let values = vec![
            None,
            Some(SortValue::Text(b"text".to_vec())),
            Number::new(2.0).ok().map(SortValue::Numeric),
        ];
        let parts = QueryParts::sorted(1, vec![Candidate::detached(values.clone(), row())]);
        let counted = values_bytes(&values) + row_bytes(&row());
        assert_eq!(parts.encode().len(), head + counted);
    }

    #[test]
    fn decode_rejects_damaged_bytes() {
        let parts = QueryParts::rows(
            1,
            vec![Row {
                key: "k".into(),
                fields: vec![("f".into(), b"v".to_vec())],
                score: Some(0.5),
                explain: None,
            }],
        );
        let bytes = parts.encode();
        assert!(QueryParts::decode(&bytes).is_ok());
        for cut in 0..bytes.len() {
            assert!(QueryParts::decode(&bytes[..cut]).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(QueryParts::decode(&longer).is_err());
        let mut other_version = bytes.clone();
        other_version[3] = 9;
        assert!(QueryParts::decode(&other_version).is_err());
        let mut bad_kind = bytes;
        bad_kind[4] = 7;
        assert!(QueryParts::decode(&bad_kind).is_err());
    }

    #[test]
    fn decode_does_not_trust_lengths_or_numbers() {
        // A huge row count with no data behind it.
        let mut huge = MAGIC.to_vec();
        huge.push(0);
        put_u64(&mut huge, 0);
        put_u64(&mut huge, u64::MAX);
        assert!(QueryParts::decode(&huge).is_err());
        // A sort value that is NaN.
        let mut nan = MAGIC.to_vec();
        nan.push(1);
        put_u64(&mut nan, 1);
        put_len(&mut nan, 1);
        put_len(&mut nan, 1);
        nan.push(2);
        put_f64(&mut nan, f64::NAN);
        assert!(QueryParts::decode(&nan).is_err());
    }

    #[test]
    fn merge_rejects_parts_of_another_kind_of_query() {
        let rows = QueryParts::rows(0, Vec::new());
        let grouped = Query::new().group_by(["a"]);
        assert!(QueryParts::merge([rows], &grouped).is_err());
        let sorted = QueryParts::sorted(0, Vec::new());
        assert!(QueryParts::merge([sorted], &Query::new()).is_err());
        let empty = QueryParts::merge(Vec::new(), &grouped).map(|r| r.total);
        assert_eq!(empty.ok(), Some(0));
    }

    #[test]
    fn huge_decoded_counts_saturate_instead_of_overflowing() {
        let mut bytes = MAGIC.to_vec();
        bytes.push(2);
        put_len(&mut bytes, 1);
        put_len(&mut bytes, 0);
        put_u64(&mut bytes, u64::MAX);
        put_len(&mut bytes, 0);
        // No distinct values, quantile values, first values or samples (version 2).
        for _ in 0..4 {
            put_len(&mut bytes, 0);
        }
        let query = Query::new().reduce([Reducer::count()]);
        let parts = || QueryParts::decode(&bytes).expect("valid");
        let merged = QueryParts::merge([parts(), parts()], &query).expect("merge");
        assert_eq!(merged.groups.len(), 1);
        assert_eq!(merged.groups[0].reduced, vec![Aggregate::Count(u64::MAX)]);
    }
}
