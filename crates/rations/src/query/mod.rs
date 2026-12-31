//! Queries: a filter, then sorting, grouping, paging and projection.
//!
//! [`Collection::query`](crate::collection::Collection::query) runs a [`Query`]
//! through these stages, in order:
//!
//! 1. **validate** the filter against the collection's schema;
//! 2. **filter**: each shard evaluates the filter to a bitmap, in parallel, under
//!    its read lock;
//! 3. **expiry**: due records, and those that are leaving, are subtracted from each shard's
//!    bitmap;
//! 4. **sort or group** each shard's matches (T008, T009), by key alone if that is
//!    [asked for](Query::sort_by_key); without any of these, a shard's rows keep its bitmap
//!    order, so overall row order is unspecified;
//! 5. **merge** the shard results, after every read lock is released;
//! 6. **page** with `offset` and `limit`, or `limit` alone after a [`Position`] (then the
//!    shards leave out everything up to it in stage 4);
//! 7. **project** each row to the requested fields, keys only, or nothing.

use std::sync::Arc;

use crate::collection::RecordFields;
use crate::score::{Explain, ScoreStats};

use self::filter::Filter;
use self::group::{Group, GroupKey, Reducer};
pub use self::position::Position;
pub use self::sort::Order;

pub mod filter;
pub mod group;
pub mod parts;
pub(crate) mod position;
pub mod sort;

/// A reusable query builder. The default matches all records, applies no page limit
/// and returns every field of each row.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::query::{filter::Filter, Query};
/// use rations::schema::Schema;
///
/// let db = Database::new(Config::default());
/// let items = db.create_collection("items", Schema::new().text("color"))?;
/// items.insert("a", &[("color", b"red"), ("note", b"x")])?;
/// items.insert("b", &[("color", b"blue")])?;
///
/// let result = items.query(&Query::new().filter(Filter::eq("color", "red")).fields(["note"]))?;
/// assert_eq!(result.total, 1);
/// assert_eq!(result.rows[0].key.as_ref(), "a");
/// assert_eq!(result.rows[0].fields, vec![("note".into(), b"x".to_vec())]);
///
/// assert!(items.query(&Query::new().count_only())?.rows.is_empty());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug)]
pub struct Query {
    pub(crate) deadline: crate::deadline::Deadline,
    pub(crate) filter: Filter,
    pub(crate) sort: Vec<(Arc<str>, Order)>,
    /// Set by [`Query::sort_by_key`]; see [`Query::is_by_key`] for when it counts.
    pub(crate) sort_by_key: bool,
    pub(crate) group_by: Option<Vec<Arc<str>>>,
    pub(crate) reducers: Vec<Reducer>,
    pub(crate) group_sort: Vec<(GroupKey, Order)>,
    pub(crate) offset: usize,
    pub(crate) limit: Option<usize>,
    pub(crate) projection: Projection,
    pub(crate) score: Option<ScoreSpec>,
    pub(crate) after: Option<Position>,
}

/// What each returned row holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Projection {
    /// Every field of the record.
    All,
    /// The named fields the record has, in this order, each name once.
    Fields(Vec<Arc<str>>),
    /// The key with no fields.
    KeysOnly,
    /// No rows; only the total.
    CountOnly,
}

impl Query {
    /// Starts a query over all records, with an offset of zero, no limit and every
    /// field returned.
    pub fn new() -> Self {
        Self {
            deadline: crate::deadline::Deadline::default(),
            filter: Filter::All,
            sort: Vec::new(),
            sort_by_key: false,
            group_by: None,
            reducers: Vec::new(),
            group_sort: Vec::new(),
            offset: 0,
            limit: None,
            projection: Projection::All,
            score: None,
            after: None,
        }
    }

    /// Replaces the filter.
    #[must_use]
    pub fn filter(mut self, filter: Filter) -> Self {
        self.filter = filter;
        self
    }

    /// Adds a sort field. The first call sets the primary order; each further call
    /// breaks the remaining ties. The field must be indexed, or the query fails with
    /// [`Error::UnknownField`](crate::Error::UnknownField).
    ///
    /// Numeric fields sort by number (`9` before `10`), text fields byte-wise.
    /// Records missing the field sort last in both directions, and records tied on
    /// every sort field are ordered by key (ascending), so results are deterministic.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::{Order, Query};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().numeric("price"))?;
    /// items.insert("a", &[("price", b"10")])?;
    /// items.insert("b", &[("price", b"9")])?;
    /// items.insert("c", &[])?;
    ///
    /// let result = items.query(&Query::new().sort_by("price", Order::Desc).keys_only())?;
    /// let keys: Vec<&str> = result.rows.iter().map(|row| row.key.as_ref()).collect();
    /// assert_eq!(keys, ["a", "b", "c"]);
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn sort_by(mut self, field: impl AsRef<str>, order: Order) -> Self {
        self.sort.push((field.as_ref().into(), order));
        self
    }

    /// Lists the rows by key, in ascending byte order, if nothing else orders them. Such a
    /// query has a [position](QueryResult::position) to continue [after](Self::after);
    /// without this call the order of an unsorted query is unspecified, and it has none.
    ///
    /// It changes nothing for a query with a [`sort_by`](Self::sort_by) or a
    /// [score](Self::scored), whatever the order of the calls: those already break their ties
    /// by key. A grouped query ignores it, as it ignores `sort_by`.
    ///
    /// Every shard looks at the keys of all its matches, so a page costs more than one of a
    /// query without an order.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::Query;
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().text("color"))?;
    /// for key in ["b", "a10", "c", "a9"] {
    ///     items.insert(key, &[("color", b"red")])?;
    /// }
    ///
    /// let query = Query::new().sort_by_key().limit(3).keys_only();
    /// let page = items.query(&query)?;
    /// let keys: Vec<&str> = page.rows.iter().map(|row| row.key.as_ref()).collect();
    /// assert_eq!(keys, ["a10", "a9", "b"]);
    ///
    /// let position = page.position.expect("the page has rows");
    /// let next = items.query(&query.after(position))?;
    /// assert_eq!(next.rows[0].key.as_ref(), "c");
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn sort_by_key(mut self) -> Self {
        self.sort_by_key = true;
        self
    }

    /// Groups the matches by the values of the indexed fields `names`, in this order
    /// (T009). Records missing a field form their own *missing* group for it, so the
    /// groups hold every match. An empty list makes one group of all matches (none if
    /// nothing matches). Replaces any earlier `group_by`.
    ///
    /// A grouped query fills [`QueryResult::groups`] instead of `rows`, and `total` is
    /// the number of groups before paging; `offset` and `limit` page the groups.
    /// [`Query::count_only`] returns the total and no groups; [`Query::fields`],
    /// [`Query::keys_only`] and [`Query::sort_by`] are ignored. Without a group sort,
    /// groups come in ascending order of their values (numbers by value, text
    /// byte-wise, the missing value last).
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::{group::{Aggregate, GroupKey, Reducer}, Order, Query};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().text("color").numeric("price"))?;
    /// items.insert("a", &[("color", b"red"), ("price", b"10")])?;
    /// items.insert("b", &[("color", b"red"), ("price", b"20")])?;
    /// items.insert("c", &[("color", b"blue")])?;
    ///
    /// let query = Query::new()
    ///     .group_by(["color"])
    ///     .reduce([Reducer::count(), Reducer::avg("price")])
    ///     .sort_groups_by(GroupKey::Reducer(0), Order::Desc);
    /// let result = items.query(&query)?;
    /// assert_eq!(result.total, 2);
    /// assert_eq!(result.groups[0].values, vec![Some(b"red".to_vec())]);
    /// assert_eq!(result.groups[0].reduced, vec![Aggregate::Count(2), Aggregate::Number(15.0)]);
    /// assert_eq!(result.groups[1].reduced, vec![Aggregate::Count(1), Aggregate::Null]);
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn group_by(mut self, names: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.group_by = Some(names.into_iter().map(|name| name.as_ref().into()).collect());
        self
    }

    /// Sets the reducers computed for every group, in this order (T009). A query with
    /// reducers and no `group_by` is grouped by nothing: one group of all matches.
    /// `sum`, `min`, `max` and `avg` need a numeric field (otherwise the query fails
    /// with `WrongFieldType`, or `UnknownField` for an unknown name). Replaces any
    /// earlier reducers.
    #[must_use]
    pub fn reduce(mut self, reducers: impl IntoIterator<Item = Reducer>) -> Self {
        self.reducers = reducers.into_iter().collect();
        self
    }

    /// Adds a group sort key (T009): a `group_by` field or the position of a reducer,
    /// with a direction. The first call sets the primary key; later calls break ties,
    /// and groups still tied stay in ascending order of their values. The missing
    /// group and `Null` aggregates sort last in both directions. A key that is not a
    /// `group_by` field, or a reducer position out of range, fails the query with
    /// [`Error::UnknownField`](crate::Error::UnknownField).
    #[must_use]
    pub fn sort_groups_by(mut self, key: GroupKey, order: Order) -> Self {
        self.group_sort.push((key, order));
        self
    }

    /// Scores the matches as Redis does (T175): every row of the result carries a
    /// [`Row::score`], and a query without [`sort_by`](Query::sort_by) lists its rows by
    /// score, highest first, then by key ascending. A grouped query ignores it. See
    /// [`ScoreSpec`].
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::{filter::Filter, Query, ScoreSpec};
    /// use rations::schema::{Schema, TagOptions};
    ///
    /// let db = Database::new(Config::default());
    /// let words = TagOptions { words: true, ..TagOptions::default() };
    /// let docs = db.create_collection("docs", Schema::new().tag("body", words))?;
    /// docs.insert("long", &[("body", b"fox and many other words besides")])?;
    /// docs.insert("short", &[("body", b"fox")])?;
    /// docs.insert("none", &[("body", b"dog")])?;
    ///
    /// let query = Query::new()
    ///     .filter(Filter::eq("body", "fox"))
    ///     .scored(ScoreSpec::new([("body", 1.0)]))
    ///     .keys_only();
    /// let result = docs.query(&query)?;
    /// let keys: Vec<&str> = result.rows.iter().map(|row| row.key.as_ref()).collect();
    /// assert_eq!(keys, ["short", "long"]); // the shorter document scores higher
    /// assert!(result.rows[0].score > result.rows[1].score);
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn scored(mut self, spec: ScoreSpec) -> Self {
        self.score = Some(spec);
        self
    }

    /// Whether the query is [scored](Query::scored).
    pub fn is_scored(&self) -> bool {
        self.score.is_some()
    }

    /// Whether the query groups its matches.
    pub(crate) fn is_grouped(&self) -> bool {
        self.group_by.is_some() || !self.reducers.is_empty()
    }

    /// Whether the rows are ordered by key alone: asked for, and nothing else orders them.
    pub(crate) fn is_by_key(&self) -> bool {
        self.sort_by_key && self.sort.is_empty() && self.score.is_none() && !self.is_grouped()
    }

    /// Whether the rows are picked and merged in sort order: by sort fields, or by key alone,
    /// which is a sort without fields. So an empty list of fields does not mean unsorted.
    pub(crate) fn is_sorted(&self) -> bool {
        self.is_by_key() || (!self.sort.is_empty() && !self.is_grouped())
    }

    /// Sets the number of matches to skip before returning rows.
    #[must_use]
    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }

    /// Continues right after `position`, where an earlier page of this query ended
    /// ([`QueryResult::position`]), instead of skipping rows with an
    /// [`offset`](Self::offset). However deep the page, a shard supplies at most `limit`
    /// rows for it. Records inserted, changed or deleted between the pages neither repeat nor
    /// hide a row that did not change; a row whose own sort value or words changed can move
    /// (see [`Position`]).
    /// `total` still counts every match. Replaces any earlier position.
    ///
    /// A query ordered by score is scored with the word statistics the position carries, those
    /// of the page it ended, even if its [`ScoreSpec::stats`] are others. Over the
    /// [parts](parts::QueryParts) of several databases the caller must give `ScoreSpec::stats`,
    /// as comparable scores need it to: the position carries those on, and without them it has
    /// none.
    ///
    /// The query fails with [`Error::InvalidArgument`](crate::Error::InvalidArgument) if it
    /// also has an offset above zero, is grouped, has no order (no sort, no score and no
    /// [`sort_by_key`](Self::sort_by_key)), or if the position does not fit it: one of a query
    /// ordered in another way (by sort fields, by score or by key), or with another number or
    /// type of sort values. See [`Position`] for an example.
    #[must_use]
    pub fn after(mut self, position: Position) -> Self {
        self.after = Some(position);
        self
    }

    /// Sets the maximum number of rows to return. A limit of zero returns no rows.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Returns only the named fields, indexed or not, in the given order.
    ///
    /// A name the record lacks (or that the database has never seen) is left out of
    /// that row; a repeated name appears once, at its first position. An empty list
    /// returns keys with no fields. Replaces any earlier projection.
    #[must_use]
    pub fn fields(mut self, names: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        let mut unique: Vec<Arc<str>> = Vec::new();
        for name in names {
            let name = name.as_ref();
            if !unique.iter().any(|seen| seen.as_ref() == name) {
                unique.push(name.into());
            }
        }
        self.projection = Projection::Fields(unique);
        self
    }

    /// Returns the keys of the page with no fields. Replaces any earlier projection.
    #[must_use]
    pub fn keys_only(mut self) -> Self {
        self.projection = Projection::KeysOnly;
        self
    }

    /// Returns only the total, with no rows, whatever the offset and limit.
    /// Replaces any earlier projection.
    #[must_use]
    pub fn count_only(mut self) -> Self {
        self.projection = Projection::CountOnly;
        self
    }

    /// How many rows, at most, a shard must contribute for the merged page:
    /// every row before the page end can come from a single shard.
    pub(crate) fn rows_per_shard(&self) -> usize {
        match (&self.projection, self.limit) {
            (Projection::CountOnly, _) | (_, Some(0)) => 0,
            (_, Some(limit)) => self.offset.saturating_add(limit),
            (_, None) => usize::MAX,
        }
    }

    /// Whether rows must carry field values out of the shards.
    pub(crate) fn needs_fields(&self) -> bool {
        match &self.projection {
            Projection::All => true,
            Projection::Fields(names) => !names.is_empty(),
            Projection::KeysOnly | Projection::CountOnly => false,
        }
    }

    /// The names chosen with [`Query::fields`], if that is the projection.
    pub(crate) fn projected_names(&self) -> Option<&[Arc<str>]> {
        match &self.projection {
            Projection::Fields(names) => Some(names),
            _ => None,
        }
    }

    /// Stage 6: keeps the rows of the requested page.
    pub(crate) fn page(&self, rows: impl Iterator<Item = Row>) -> Vec<Row> {
        self.page_of(rows)
    }

    /// Stage 6 for any item type: keeps the items of the requested page.
    pub(crate) fn page_of<T>(&self, items: impl Iterator<Item = T>) -> Vec<T> {
        let limit = match self.projection {
            Projection::CountOnly => 0,
            _ => self.limit.unwrap_or(usize::MAX),
        };
        items.skip(self.offset).take(limit).collect()
    }

    /// Stage 7: shapes the paged rows for the projection. Shards already copied
    /// only the projected fields (named ones in requested order) while holding
    /// their locks, so this keeps rows as they are, or drops them for count only.
    pub(crate) fn project(&self, rows: Vec<Row>) -> Vec<Row> {
        match self.projection {
            Projection::CountOnly => Vec::new(),
            Projection::All | Projection::Fields(_) | Projection::KeysOnly => rows,
        }
    }
}

impl Default for Query {
    fn default() -> Self {
        Self::new()
    }
}

/// How a query scores its matches (T175): over which word fields, with which weights, from
/// which statistics.
///
/// A document's words are counted over `fields` only (the word fields of the index, with their
/// `weight`), and its score is `default_score` times the BM25 of the query's words
/// ([`crate::score`]).
#[derive(Clone, Debug)]
pub struct ScoreSpec {
    pub(crate) fields: Vec<(String, f64)>,
    pub(crate) default_score: f64,
    pub(crate) explain: bool,
    pub(crate) stats: Option<Arc<ScoreStats>>,
    /// What the score reads in place of the filter of the query, if only the text of `fields`
    /// counts: a record with none of them is then no document of the statistics.
    pub(crate) words: Option<Filter>,
}

impl ScoreSpec {
    /// Scores over the word fields `fields` (name and weight each), with a default document
    /// score of 1, no explanation, and the statistics of the collection queried.
    pub fn new(fields: impl IntoIterator<Item = (impl Into<String>, f64)>) -> Self {
        Self {
            fields: fields
                .into_iter()
                .map(|(name, weight)| (name.into(), weight))
                .collect(),
            default_score: 1.0,
            explain: false,
            stats: None,
            words: None,
        }
    }

    /// Sets the default score of a document (the index's), which multiplies every score.
    #[must_use]
    pub fn default_score(mut self, score: f64) -> Self {
        self.default_score = score;
        self
    }

    /// Fills [`Row::explain`] with Redis's account of each score.
    #[must_use]
    pub fn explain(mut self) -> Self {
        self.explain = true;
        self
    }

    /// Scores against these statistics instead of the collection's own (but a query ordered by
    /// score that continues [after](Query::after) a position keeps the position's): those of every
    /// partition of an index, added up with [`ScoreStats::merge`], so that a document scores
    /// the same wherever it is stored. Get each partition's with
    /// [`Collection::score_stats_for`](crate::collection::Collection::score_stats_for).
    #[must_use]
    pub fn stats(mut self, stats: Arc<ScoreStats>) -> Self {
        self.stats = Some(stats);
        self
    }

    /// Counts only the records that have one of the fields, and scores by `words`, the part of the
    /// filter that looks in them ([`Filter::only_words_of`]).
    #[must_use]
    pub(crate) fn only_text_of(mut self, words: Filter) -> Self {
        self.words = Some(words);
        self
    }

    /// What the score of `query` reads: its filter, or the part that counts.
    pub(crate) fn filter_of<'q>(&'q self, query: &'q Query) -> &'q Filter {
        self.words.as_ref().unwrap_or(&query.filter)
    }

    pub(crate) fn field_refs(&self) -> Vec<(&str, f64)> {
        self.fields.iter().map(|(n, w)| (n.as_str(), *w)).collect()
    }
}

/// The total matches and returned page of a query.
#[derive(Debug, PartialEq)]
pub struct QueryResult {
    /// Number of records matching the filter before paging; for a grouped query,
    /// the number of groups before paging.
    pub total: u64,
    /// The requested page, in sort order. Without a sort, a score or
    /// [`Query::sort_by_key`], row order is unspecified.
    /// Empty for a grouped query.
    pub rows: Vec<Row>,
    /// The requested page of groups of a grouped query (T009); empty otherwise.
    pub groups: Vec<Group>,
    /// Where the page ended, for a sorted or scored query or one ordered by
    /// [key](Query::sort_by_key): the place of the last of `rows`, to continue after with
    /// [`Query::after`]. `None` if `rows` is empty, and for a query without an order. It does
    /// not tell whether more rows follow.
    pub position: Option<Position>,
}

/// A matching record returned by a query.
#[derive(Debug, PartialEq)]
pub struct Row {
    /// The record's key.
    pub key: Arc<str>,
    /// The record's projected field names and values (numbers in canonical form).
    /// When all fields are returned, their order is unspecified. An explicit
    /// [`Query::fields`] projection follows the requested order.
    pub fields: RecordFields,
    /// The record's BM25 score, for a [scored](Query::scored) query; `None` otherwise.
    pub score: Option<f64>,
    /// Redis's account of the score, if [`ScoreSpec::explain`] asked for it.
    pub explain: Option<Explain>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(key: &str, fields: &[(&str, &str)]) -> Row {
        Row {
            key: key.into(),
            fields: fields
                .iter()
                .map(|&(f, v)| (f.into(), v.as_bytes().to_vec()))
                .collect(),
            score: None,
            explain: None,
        }
    }

    #[test]
    fn projections_replace_each_other_and_dedupe_names() {
        let query = Query::new().count_only().fields(["b", "a", "b", "zz"]);
        let names: Vec<Arc<str>> = vec!["b".into(), "a".into(), "zz".into()];
        assert_eq!(query.projection, Projection::Fields(names));
        assert!(query.needs_fields());
        assert_eq!(query.projected_names().map(<[_]>::len), Some(3));

        let keys = query.clone().keys_only();
        assert!(!keys.needs_fields());
        assert_eq!(keys.projected_names(), None);
        assert_eq!(keys.project(vec![row("k", &[])]), vec![row("k", &[])]);
        assert!(!Query::new().fields(Vec::<&str>::new()).needs_fields());

        let count = keys.limit(5).count_only();
        assert_eq!(count.rows_per_shard(), 0);
        assert!(count.project(vec![row("k", &[])]).is_empty());
    }

    #[test]
    fn rows_per_shard_saturates_and_pages_stop_at_the_limit() {
        assert_eq!(Query::new().rows_per_shard(), usize::MAX);
        assert_eq!(Query::new().offset(3).limit(0).rows_per_shard(), 0);
        assert_eq!(
            Query::new().offset(usize::MAX).limit(2).rows_per_shard(),
            usize::MAX
        );
        let rows = (0..10).map(|i| row(&i.to_string(), &[]));
        let page = Query::new().offset(8).limit(5).page(rows);
        assert_eq!(page, vec![row("8", &[]), row("9", &[])]);
    }
}
