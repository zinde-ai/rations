//! A query part whose rows may take only so many bytes. A large page is first sized without
//! copying anything, and refused if it is too large. Then, unsorted rows are copied shard after
//! shard; else the shards pick without copying rows, the picks are merged, and only the rows of
//! the merged page are copied. Each row is counted as it is copied.

use std::sync::Arc;

use rayon::prelude::*;

use super::{Collection, ShardRows};
use crate::deadline::fan_out;
use crate::leaving::View;
use crate::lock;
use crate::query::parts::{row_bytes, values_bytes, Meter, QueryParts};
use crate::query::sort::{self, Candidate, SortField};
use crate::query::{Projection, Query, Row};
use crate::score::ScoreStats;
use crate::shard::{RowFields, RowScorer, Shard};
use crate::{RecordId, Result};

/// How many rows are copied before their explanations are made and counted.
const CHUNK: usize = 64;

/// Pages of at most this many rows are not sized before they are built: what is picked for them
/// is bounded by their rows.
const SIZE_FIRST: usize = 1024;

/// How many rows there are of each size, to bound what the smallest of them take.
struct Sizes([u64; 512]);

impl Sizes {
    /// Counts a row of `bytes`, 16 at least. Sizes share a bucket with those up to an eighth
    /// above them.
    fn add(&mut self, bytes: usize) {
        let power = bytes.max(16).ilog2();
        let eighth = (bytes >> (power - 3)) & 7;
        if let Some(count) = self.0.get_mut(power as usize * 8 + eighth) {
            *count += 1;
        }
    }

    /// Not more than the bytes of the `rows` smallest rows.
    fn smallest(&self, rows: usize) -> usize {
        let mut left = rows as u64;
        let mut bytes = 0u64;
        for (bucket, &count) in self.0.iter().enumerate().skip(32) {
            let least = (8 + bucket as u64 % 8) << (bucket / 8 - 3);
            let taken = count.min(left);
            bytes = bytes.saturating_add(taken.saturating_mul(least));
            left -= taken;
        }
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }
}

/// What one shard picked: its matches, its write counter, and its candidates in page order.
struct Picked {
    total: u64,
    epoch: u64,
    candidates: Vec<Candidate>,
}

/// Scores the copied rows of `picks`, adding the bytes this takes to `meter`.
fn score(
    scorer: Option<&RowScorer<'_>>,
    picks: &mut [&mut Candidate],
    meter: &mut Meter,
) -> Result<()> {
    let Some(scorer) = scorer else {
        return Ok(());
    };
    let mut rows: Vec<&mut Row> = picks.iter_mut().filter_map(|c| c.row.as_mut()).collect();
    let before: usize = rows.iter().map(|row| row_bytes(row)).sum();
    scorer.score(rows.iter_mut().map(|row| &mut **row));
    let after: usize = rows.iter().map(|row| row_bytes(row)).sum();
    meter.add(after.saturating_sub(before))
}

/// An ungrouped query that was checked, with what every shard needs to run it.
pub(super) struct Within<'a> {
    collection: &'a Collection,
    query: &'a Query,
    sort_fields: Vec<SortField>,
    view: View,
    max_bytes: usize,
    /// The statistics of a scored query.
    stats: Option<Arc<ScoreStats>>,
}

impl Collection {
    /// [`query_parts`](Self::query_parts) that fails with [`Error::ReplyTooLarge`](crate::Error::ReplyTooLarge) if the rows of
    /// the part take more than `max_bytes`, counted as they are encoded (key, field names and
    /// values, sort values, explanation). The rows are counted as they are copied, over all
    /// shards together, so a part that is too large is never built whole. A part within the limit
    /// holds the same rows as without one. A page of many rows is sized before anything is built.
    /// Groups are not counted: an aggregation has no such limit.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::Query;
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let c = db.create_collection("c", Schema::new())?;
    /// c.insert("a", &[])?;
    /// assert!(c.query_parts_within(&Query::new(), 1000).is_ok());
    /// assert!(matches!(
    ///     c.query_parts_within(&Query::new(), 1),
    ///     Err(rations::Error::ReplyTooLarge(1))
    /// ));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn query_parts_within(&self, query: &Query, max_bytes: usize) -> Result<QueryParts> {
        if query.is_grouped() {
            return self.query_parts(query);
        }
        query.check_after()?;
        // As `query_parts`: the first `offset + limit` rows of this database.
        let mut local = query.clone();
        local.offset = 0;
        local.limit = match query.rows_per_shard() {
            usize::MAX => None,
            take => Some(take),
        };
        let within = self.within(&local, max_bytes)?;
        if local.rows_per_shard() > SIZE_FIRST {
            within.check_size()?;
            if !local.is_sorted() && !within.ranked() {
                return within.in_turn();
            }
        }
        let (total, candidates) = match within.lazy()? {
            Some(page) => page,
            None => within.one_by_one()?,
        };
        let parts = within.parts(total, candidates);
        query.deadline.check()?;
        Ok(parts)
    }

    pub(super) fn within<'a>(&'a self, query: &'a Query, max_bytes: usize) -> Result<Within<'a>> {
        let (_, sort_fields) = self.checked(query)?;
        let stats = query
            .score
            .as_ref()
            .map(|spec| self.stats_of(query, spec))
            .transpose()?;
        Ok(Within {
            collection: self,
            query,
            sort_fields,
            view: self.view(),
            max_bytes,
            stats,
        })
    }
}

impl Within<'_> {
    /// Ordered by score alone.
    fn ranked(&self) -> bool {
        self.query.score.is_some() && !self.query.is_sorted()
    }

    /// Fails if the page can not fit, before any of it is built. Exact for unsorted rows, and
    /// for a page of all matches but for explanations. A page that is a part of the matches in
    /// sort or score order is held to what as many of the smallest rows take.
    pub(super) fn check_size(&self) -> Result<()> {
        let take = self.query.rows_per_shard();
        let ordered = self.query.is_sorted() || self.ranked();
        let fields = self.collection.row_fields(self.query);
        let mut meter = Meter::new(self.max_bytes);
        let mut sizes = Sizes([0; 512]);
        let (mut rows, mut bytes) = (0usize, 0usize);
        for lock in &self.collection.inner.shards {
            let shard = lock.query_read_until(self.query.deadline)?;
            let mut matches = shard.evaluate_until(&self.query.filter, self.query.deadline)?;
            shard.subtract_hidden_until(&mut matches, self.view, self.query.deadline)?;
            if !ordered {
                for (i, rid) in matches.iter().take(take - rows).enumerate() {
                    self.query.deadline.at(i)?;
                    let Some(size) = shard.row_size(RecordId(rid), &fields) else {
                        continue;
                    };
                    meter.add(size)?;
                    rows += 1;
                }
                continue;
            }
            let mut count = |size: usize| -> Result<()> {
                sizes.add(size);
                rows += 1;
                bytes = bytes.saturating_add(size);
                // Without a limit of rows, every match is on the page.
                match take {
                    usize::MAX => meter.add(size),
                    _ => Ok(()),
                }
            };
            let mut outcome = Ok(());
            let score = self.query.score.as_ref();
            // What a score adds to its row. A match may lack an explanation, so none counts
            // before the rows are copied.
            let scored = score.map_or(0, |_| 8);
            let after = self.query.after_score().filter(|_| self.ranked());
            if let (Some(spec), Some(stats), Some((last, last_key))) = (score, &self.stats, after) {
                shard.each_score(self.query, spec, stats, &matches, |rid, score| {
                    let follows = match last.total_cmp(&score) {
                        std::cmp::Ordering::Less => false,
                        std::cmp::Ordering::Greater => true,
                        std::cmp::Ordering::Equal => shard
                            .record_key(rid)
                            .is_some_and(|key| key.as_ref() > last_key),
                    };
                    if let (true, Some(size), true) =
                        (follows, shard.row_size(rid, &fields), outcome.is_ok())
                    {
                        outcome = count(size + scored);
                    }
                })?;
                outcome?;
                continue;
            }
            for (i, rid) in matches.iter().map(RecordId).enumerate() {
                self.query.deadline.at(i)?;
                let Some(mut size) = shard.row_size(rid, &fields) else {
                    continue;
                };
                if self.query.is_sorted() {
                    let after = self.query.after_place();
                    match sort::place_of(&shard, &self.sort_fields, rid, after) {
                        Some((values, true)) => size += values_bytes(&values),
                        _ => continue,
                    }
                }
                count(size + scored)?;
            }
        }
        if ordered {
            let least = match rows <= take {
                true => bytes,
                false => sizes.smallest(take),
            };
            Meter::new(self.max_bytes).add(least)?;
        }
        Ok(())
    }

    /// The part of an unsorted query: each shard's rows copied and counted under one lock.
    fn in_turn(&self) -> Result<QueryParts> {
        let take = self.query.rows_per_shard();
        let fields = self.collection.row_fields(self.query);
        let mut meter = Meter::new(self.max_bytes);
        let (mut total, mut rows) = (0, Vec::new());
        for lock in &self.collection.inner.shards {
            let shard = lock.query_read_until(self.query.deadline)?;
            let mut matches = shard.evaluate_until(&self.query.filter, self.query.deadline)?;
            shard.subtract_hidden_until(&mut matches, self.view, self.query.deadline)?;
            total += matches.len();
            for (i, rid) in matches.iter().take(take - rows.len()).enumerate() {
                self.query.deadline.at(i)?;
                let Some(row) = shard.query_row(RecordId(rid), &fields) else {
                    continue;
                };
                meter.add(row_bytes(&row))?;
                rows.push(row);
            }
        }
        Ok(QueryParts::rows(total, self.query.project(rows)))
    }

    /// The candidates of one shard, without their fields.
    fn pick(&self, shard: &Shard) -> Result<Picked> {
        let take = self.query.rows_per_shard();
        let no_key: Arc<str> = Arc::from("");
        if let (Some(spec), Some(stats), true) = (&self.query.score, &self.stats, self.ranked()) {
            let mut spec = spec.clone();
            // Explanations are made for the rows of the page only.
            spec.explain = false;
            let (total, rows) =
                shard.score_scan(self.query, &spec, stats, &RowFields::None, self.view, take)?;
            let candidates = rows.into_iter().map(|row| Candidate {
                values: Vec::new(),
                key: Arc::clone(&row.key),
                rid: RecordId(0),
                row: Some(row),
            });
            return Ok(Picked {
                total,
                epoch: shard.epoch(),
                candidates: candidates.collect(),
            });
        }
        let ShardRows {
            total,
            sorted,
            ids,
            epoch,
            ..
        } = Collection::query_shard(
            shard,
            self.query,
            &self.sort_fields,
            None,
            &RowFields::None,
            self.view,
            false,
        )?;
        let unsorted = ids.into_iter().map(|rid| Candidate {
            values: Vec::new(),
            key: Arc::clone(&no_key),
            rid,
            row: None,
        });
        Ok(Picked {
            total,
            epoch,
            candidates: sorted.into_iter().chain(unsorted).collect(),
        })
    }

    /// The first `take` candidates of the streams, each with the number of its stream.
    fn merge(&self, streams: Vec<Vec<Candidate>>) -> Result<Vec<(usize, Candidate)>> {
        let take = self.query.rows_per_shard();
        if self.query.is_sorted() {
            return sort::merge_until(streams, &self.sort_fields, take, self.query.deadline);
        }
        let all = streams
            .into_iter()
            .enumerate()
            .flat_map(|(at, stream)| stream.into_iter().map(move |c| (at, c)));
        if !self.ranked() {
            let page = self.query.deadline.walk(all.take(take)).collect();
            self.query.deadline.check()?;
            return Ok(page);
        }
        let mut all: Vec<_> = self.query.deadline.walk(all).collect();
        crate::deadline::sort(
            &mut all,
            usize::MAX,
            |(_, a), (_, b)| {
                let score = |c: &Candidate| {
                    let score = c.row.as_ref().and_then(|row| row.score);
                    score.unwrap_or(f64::NEG_INFINITY)
                };
                score(b)
                    .total_cmp(&score(a))
                    .then_with(|| a.key.cmp(&b.key))
            },
            self.query.deadline,
            true,
        )?;
        all.truncate(take);
        Ok(all)
    }

    /// Copies the rows of `picks`, all of this shard and in page order, adding their bytes to
    /// `meter`. Returns how many were taken up, and the error that stopped it, if any.
    fn copy(
        &self,
        shard: &Shard,
        picks: &mut [&mut Candidate],
        meter: &mut Meter,
    ) -> (usize, Result<()>) {
        if let Err(error) = self.query.deadline.check() {
            return (0, Err(error));
        }
        if picks.is_empty() {
            return (0, Ok(()));
        }
        let fields = self.collection.row_fields(self.query);
        let scorer = match self.scorer(shard, picks) {
            Ok(scorer) => scorer,
            Err(error) => return (0, Err(error)),
        };
        let mut done = 0;
        for (i, chunk) in picks.chunks_mut(CHUNK).enumerate() {
            if let Err(error) = self.query.deadline.at(i * CHUNK) {
                return (done, Err(error));
            }
            let mut reached = 0;
            let mut stopped = Ok(());
            for candidate in chunk.iter_mut() {
                reached += 1;
                match &mut candidate.row {
                    // Ranked by score: the row has its key and score.
                    Some(row) => row.fields = self.fields_of(shard, &row.key, &fields),
                    None if matches!(self.query.projection, Projection::KeysOnly)
                        && self.query.is_sorted() =>
                    {
                        candidate.row = Some(Row {
                            key: Arc::clone(&candidate.key),
                            fields: Vec::new(),
                            score: None,
                            explain: None,
                        });
                    }
                    None => candidate.row = shard.query_row(candidate.rid, &fields),
                }
                let Some(row) = &candidate.row else {
                    continue;
                };
                let values = match self.query.is_sorted() {
                    true => values_bytes(&candidate.values),
                    false => 0,
                };
                if let Err(error) = meter.add(values + row_bytes(row)) {
                    stopped = Err(error);
                    break;
                }
            }
            done += reached;
            // Also after a stop: the rows copied so far may be part of the page.
            let scored = score(scorer.as_ref(), &mut chunk[..reached], meter);
            if let Err(error) = stopped.and(scored) {
                return (done, Err(error));
            }
        }
        (done, self.query.deadline.check())
    }

    /// What gives the rows of `picks` their scores and explanations, if the query is scored and
    /// they lack them.
    fn scorer<'a>(
        &'a self,
        shard: &'a Shard,
        picks: &[&mut Candidate],
    ) -> Result<Option<RowScorer<'a>>> {
        let (Some(spec), Some(stats)) = (self.query.score.as_ref(), self.stats.as_ref()) else {
            return Ok(None);
        };
        if self.ranked() && !spec.explain {
            return Ok(None);
        }
        let keys = picks.iter().map(|candidate| candidate.key.as_ref());
        shard
            .row_scorer(self.query, spec, stats, self.view, keys)
            .map(Some)
    }

    /// The fields of the record `key` that the query returns.
    fn fields_of(&self, shard: &Shard, key: &str, fields: &RowFields) -> super::RecordFields {
        if matches!(fields, RowFields::None) {
            return Vec::new();
        }
        let row = shard.row_at(key, self.view, fields);
        row.map_or_else(Vec::new, |row| row.fields)
    }

    /// The total and the page: the shards pick side by side, and only the rows of the merged
    /// page are copied. `None` if a shard was written to between the two.
    fn lazy(&self) -> Result<Option<(u64, Vec<Candidate>)>> {
        let shards = &self.collection.inner.shards;
        // Inside a write session, as `run_shards`.
        let in_session = lock::in_session();
        let picked: Result<Vec<_>> = if self.query.deadline.limited() && !in_session {
            let (collection, query) = (self.collection.clone(), self.query.clone());
            let (sort_fields, stats) = (self.sort_fields.clone(), self.stats.clone());
            let (view, max_bytes) = (self.view, self.max_bytes);
            fan_out(shards.len(), move |i| {
                let within = Within {
                    collection: &collection,
                    query: &query,
                    sort_fields: sort_fields.clone(),
                    view,
                    max_bytes,
                    stats: stats.clone(),
                };
                let shard = collection.inner.shards[i].query_read_until(query.deadline)?;
                within.pick(&shard)
            })
        } else {
            let run = |shard: &crate::lock::ShardLock| {
                let shard = shard.query_read_until(self.query.deadline)?;
                self.pick(&shard)
            };
            if in_session {
                shards.iter().map(run).collect()
            } else {
                shards.par_iter().map(run).collect()
            }
        };
        let picked = picked?;
        let total = picked.iter().map(|p| p.total).sum();
        let epochs: Vec<u64> = picked.iter().map(|p| p.epoch).collect();
        let mut page = self.merge(picked.into_iter().map(|p| p.candidates).collect())?;
        let mut by_shard: Vec<Vec<&mut Candidate>> = Vec::new();
        by_shard.resize_with(shards.len(), Vec::new);
        for (at, candidate) in &mut page {
            if let Some(picks) = by_shard.get_mut(*at) {
                picks.push(candidate);
            }
        }
        let mut meter = Meter::new(self.max_bytes);
        for ((lock, epoch), mut picks) in shards.iter().zip(epochs).zip(by_shard) {
            if picks.is_empty() {
                continue;
            }
            let shard = lock.query_read_until(self.query.deadline)?;
            if shard.epoch() != epoch {
                return Ok(None);
            }
            self.copy(&shard, &mut picks, &mut meter).1?;
        }
        Ok(Some((total, page.into_iter().map(|(_, c)| c).collect())))
    }

    /// The same from one shard after the other, each picked and copied under one lock: for when
    /// writes came between. What is held is the page so far and the rows of one shard, each
    /// within the limit.
    fn one_by_one(&self) -> Result<(u64, Vec<Candidate>)> {
        let mut total = 0;
        let mut page: Vec<Candidate> = Vec::new();
        for lock in &self.collection.inner.shards {
            let shard = lock.query_read_until(self.query.deadline)?;
            let mut picked = self.pick(&shard)?;
            total += picked.total;
            if !self.query.is_sorted() && !self.ranked() {
                // Rows are concatenated: only those that the page still has room for.
                let room = self.query.rows_per_shard().saturating_sub(page.len());
                picked.candidates.truncate(room);
            }
            let mut picks: Vec<&mut Candidate> = picked.candidates.iter_mut().collect();
            // A shard stops once its rows alone are above the limit: if the page holds all of
            // them it is too large, and else it ends before the first one that is left out.
            let (done, outcome) = self.copy(&shard, &mut picks, &mut Meter::new(self.max_bytes));
            if let Err(error @ crate::Error::QueryTimeout(_)) = outcome {
                return Err(error);
            }
            drop(shard);
            picked.candidates.truncate(done);
            picked.candidates.retain(|c| c.row.is_some());
            let merged = self.merge(vec![page, picked.candidates])?;
            page = merged.into_iter().map(|(_, c)| c).collect();
            let mut meter = Meter::new(self.max_bytes);
            for (i, c) in page.iter().enumerate() {
                self.query.deadline.at(i)?;
                let values = match self.query.is_sorted() {
                    true => values_bytes(&c.values),
                    false => 0,
                };
                let row = c.row.as_ref().map_or(0, row_bytes);
                meter.add(values + row)?;
            }
        }
        Ok((total, page))
    }

    fn parts(&self, total: u64, mut candidates: Vec<Candidate>) -> QueryParts {
        candidates.retain(|c| c.row.is_some());
        if self.query.is_sorted() {
            return QueryParts::sorted(total, candidates);
        }
        let rows = candidates.into_iter().filter_map(|c| c.row).collect();
        QueryParts::rows(total, self.query.project(rows))
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::*;
    use crate::db::{Config, Database};
    use crate::query::{filter::Filter, Order, ScoreSpec};
    use crate::schema::{Schema, TagOptions};
    use crate::{Error, Number};

    /// What a write between the picks and the copy runs gives the same part.
    #[test]
    fn one_shard_after_the_other_gives_the_same_part() -> Result<()> {
        same_part_one_by_one(Config::default())?;
        // One shard, so that it copies more than one chunk of rows.
        same_part_one_by_one(Config {
            shards_per_collection: std::num::NonZeroUsize::MIN,
            ..Config::default()
        })
    }

    fn same_part_one_by_one(config: Config) -> Result<()> {
        let db = Database::new(config);
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new().numeric("n").tag("body", words);
        let c = db.create_collection("c", schema)?;
        for i in 0..200 {
            let body = "fox ".repeat(1 + i % 7);
            let n = (i % 13).to_string();
            c.insert(
                &format!("k{i:03}"),
                &[("n", n.as_bytes()), ("body", body.as_bytes())],
            )?;
        }
        let scored = || {
            Query::new()
                .filter(Filter::eq("body", "fox"))
                .scored(ScoreSpec::new([("body", 1.0)]).explain())
        };
        // The should part matches only some of the records.
        let [zero, three] = [0.0, 3.0].map(|n| Bound::Included(Number::new(n).expect("finite")));
        let low = Filter::range("n", zero, three);
        let should = Filter::and([Filter::eq("body", "fox"), low]).optional();
        let should = Filter::and([Filter::eq("body", "fox"), should]);
        let optional = |spec| Query::new().filter(should.clone()).scored(spec);
        let spec = || ScoreSpec::new([("body", 1.0)]);
        for query in [
            Query::new(),
            Query::new().limit(30),
            Query::new().sort_by("n", Order::Desc),
            Query::new().sort_by("n", Order::Asc).limit(30),
            scored(),
            scored().limit(30).fields(["n"]),
            scored().sort_by("n", Order::Asc).limit(30),
            optional(spec()),
            optional(spec().explain()),
            optional(spec().explain()).sort_by("n", Order::Asc),
        ] {
            let expected = c.query_parts(&query)?.encode();
            let within = c.within(&query, usize::MAX)?;
            let (total, page) = within.one_by_one()?;
            assert_eq!(within.parts(total, page).encode(), expected, "{query:?}");
            assert_eq!(
                c.query_parts_within(&query, usize::MAX)?.encode(),
                expected,
                "{query:?}"
            );
            let small = c.within(&query, 500)?;
            assert!(
                matches!(small.one_by_one(), Err(Error::ReplyTooLarge(500))),
                "{query:?}"
            );
        }
        Ok(())
    }

    /// The sizes counted before a row is copied are those of the rows.
    #[test]
    fn a_row_is_sized_as_it_is_encoded() -> Result<()> {
        let db = Database::new(Config::default());
        let schema = Schema::new().numeric("n").text("t");
        let c = db.create_collection("c", schema)?;
        c.insert(
            "key",
            &[("n", b"-12.50"), ("t", "é".as_bytes()), ("u", b"")],
        )?;
        for query in [
            Query::new(),
            Query::new().keys_only(),
            Query::new().fields(["t", "n", "none"]),
        ] {
            let fields = c.row_fields(&query);
            for lock in &c.inner.shards {
                let shard = lock.query_read();
                for rid in shard.evaluate(&query.filter).iter().map(RecordId) {
                    let row = shard.query_row(rid, &fields).expect("a row");
                    assert_eq!(shard.row_size(rid, &fields), Some(row_bytes(&row)));
                }
            }
        }
        Ok(())
    }

    /// The bound on the smallest rows is never above them, and close below.
    #[test]
    fn the_smallest_rows_are_bounded_from_below() {
        let mut sizes = Sizes([0; 512]);
        (18..1000).for_each(|bytes| sizes.add(bytes));
        for rows in [0, 1, 100, 982, 5000] {
            let real: usize = (18..1000).take(rows).sum();
            let least = sizes.smallest(rows);
            assert!(
                least <= real && least >= real / 9 * 8,
                "{rows}: {least} {real}"
            );
        }
    }

    /// A large page of ordered rows that can not fit is refused, also after a position.
    #[test]
    fn a_large_page_after_a_position_is_sized_too() -> Result<()> {
        let db = Database::new(Config::default());
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new().numeric("n").tag("body", words);
        let c = db.create_collection("c", schema)?;
        for i in 0..3000 {
            let n = (i % 13).to_string();
            c.insert(
                &format!("k{i:04}"),
                &[("n", n.as_bytes()), ("body", b"fox")],
            )?;
        }
        let scored = Query::new()
            .filter(Filter::eq("body", "fox"))
            .scored(ScoreSpec::new([("body", 1.0)]));
        for query in [Query::new().sort_by("n", Order::Asc), scored] {
            let first = c.query(&query.clone().limit(20))?;
            let next = query.after(first.position.expect("a position"));
            for next in [next.clone(), next.limit(2000)] {
                let whole = c.query_parts(&next)?.encode();
                let fits = whole.len() - 21;
                assert_eq!(c.query_parts_within(&next, fits)?.encode(), whole);
                assert!(c.within(&next, fits)?.check_size().is_ok(), "{next:?}");
                assert!(c.within(&next, fits / 2)?.check_size().is_err(), "{next:?}");
            }
        }
        Ok(())
    }

    /// When a shard stops at the limit while the merged page still fits, the rows of that page
    /// carry their scores and explanations like any others.
    #[test]
    fn a_page_that_fits_after_a_shard_stopped_keeps_its_scores() -> Result<()> {
        let db = Database::new(Config {
            shards_per_collection: 4.try_into().expect("four"),
            ..Config::default()
        });
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new()
            .numeric("n")
            .tag("body", words.clone())
            .tag("data", words);
        let c = db.create_collection("c", schema)?;
        let insert = |i: usize, body: &str, data: &str| {
            let n = i.to_string();
            c.insert(
                &format!("k{i:03}"),
                &[
                    ("n", n.as_bytes()),
                    ("body", body.as_bytes()),
                    ("data", data.as_bytes()),
                ],
            )
        };
        for i in 0..200 {
            insert(i, "fox fox fox", "d")?;
        }
        // Only the last shard holds large records, after its share of the first 40 by `n` and
        // by score: the pages of the shards before it stay small.
        let large = "d".repeat(4000);
        for key in c.matching_keys(3, |_| true) {
            let i: usize = key[1..].parse().expect("a number");
            if i >= 40 {
                insert(i, "fox a b c d e f g h", &large)?;
            }
        }
        let scored = |spec: ScoreSpec| Query::new().filter(Filter::eq("body", "fox")).scored(spec);
        let spec = || ScoreSpec::new([("body", 1.0)]);
        let mut wrong = Vec::new();
        for query in [
            scored(spec()).sort_by("n", Order::Asc).limit(40),
            scored(spec().explain()).sort_by("n", Order::Asc).limit(40),
            scored(spec().explain()).limit(40),
        ] {
            let expected = c.query_parts(&query)?.encode();
            let within = c.within(&query, expected.len() + 200)?;
            let (total, page) = within.one_by_one()?;
            let part = within.parts(total, page);
            if part.encode() != expected {
                // The rows of the page, how many lack a score and how many an explanation.
                let rows = QueryParts::merge([part], &query)?.rows;
                let explain = query.score.as_ref().is_some_and(|s| s.explain);
                let unscored = rows.iter().filter(|r| r.score.is_none()).count();
                let unexplained = rows
                    .iter()
                    .filter(|r| explain && r.explain.is_none())
                    .count();
                wrong.push((rows.len(), unscored, unexplained));
            }
        }
        assert!(wrong.is_empty(), "(rows, unscored, unexplained): {wrong:?}");
        Ok(())
    }
}
