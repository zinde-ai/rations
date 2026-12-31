//! The place of a row in a query's order, to continue a query after it.

use std::sync::Arc;

use crate::error::{Error, Result};
use crate::query::sort::{Place, SortValue};
use crate::query::{Query, Row};
use crate::schema::FieldType;
use crate::score::ScoreStats;

/// Where a page of a sorted or [scored](Query::scored) query, or of one ordered by
/// [key](Query::sort_by_key), ended: the place of its last row in the query's order. A
/// result gives it as [`QueryResult::position`](crate::query::QueryResult::position), and
/// [`Query::after`] continues the same query right after it.
///
/// The contents are opaque: what the row was ordered by (its sort values, or its score and
/// the word statistics it was scored with), if anything, and its key. It names a place, not a
/// record, so it keeps working when that row is changed or deleted.
///
/// Whatever is written between two pages, a row that did not change neither repeats nor goes
/// missing. A row whose own sort value or words changed can move to the other side of the
/// position, and so come twice or not at all.
///
/// Every write changes the word statistics, and with them the score of every record. So the
/// pages after a position are scored with the statistics the first page was scored with, not
/// with the current ones or those of [`ScoreSpec::stats`](crate::query::ScoreSpec::stats).
/// Over the [parts](crate::query::parts::QueryParts) of several databases, give the first page
/// their added-up statistics with `ScoreSpec::stats`, which comparable scores need anyway:
/// without them the position has none to carry, and each database scores the next page with
/// its own current ones.
///
/// Use it with the query it came from; the limit and the returned fields may change. A
/// position that cannot belong to the query is refused, but one from a query with another
/// filter, or sorted by other fields of the same types, is not recognised as foreign.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::query::{Order, Query};
/// use rations::schema::Schema;
///
/// let db = Database::new(Config::default());
/// let items = db.create_collection("items", Schema::new().numeric("price"))?;
/// for (key, price) in [("a", "1"), ("b", "2"), ("c", "2"), ("d", "3")] {
///     items.insert(key, &[("price", price.as_bytes())])?;
/// }
///
/// let query = Query::new().sort_by("price", Order::Asc).limit(2).keys_only();
/// let mut page = items.query(&query)?;
/// let mut keys = Vec::new();
/// while let Some(position) = page.position {
///     keys.extend(page.rows.iter().map(|row| row.key.to_string()));
///     items.delete(&page.rows[0].key); // does not shift the next page
///     page = items.query(&query.clone().after(position))?;
/// }
/// assert_eq!(keys, ["a", "b", "c", "d"]);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct Position {
    pub(crate) by: OrderedBy,
    pub(crate) key: Arc<str>,
}

/// What the row of a [`Position`] was ordered by, before its key.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum OrderedBy {
    /// The values of the sort fields (`None`: missing).
    Sort(Vec<Option<SortValue>>),
    /// The score, and the statistics it was computed with: `None` if they are not known, as
    /// for merged parts whose query was not given any.
    Score {
        score: f64,
        stats: Option<Arc<ScoreStats>>,
    },
    /// Nothing: the key alone gives the place.
    Key,
}

impl Position {
    /// The position of a row with these sort values: none for a query ordered by key.
    pub(crate) fn sorted(values: &[Option<SortValue>], key: &Arc<str>) -> Self {
        Self {
            by: if values.is_empty() {
                OrderedBy::Key
            } else {
                OrderedBy::Sort(values.to_vec())
            },
            key: Arc::clone(key),
        }
    }

    /// The position of the last of `rows`, the page of `query`, if the query has no sort but
    /// ranks its rows by score. `stats` are the statistics the page was scored with.
    pub(crate) fn of_scored(
        query: &Query,
        rows: &[Row],
        stats: Option<&Arc<ScoreStats>>,
    ) -> Option<Self> {
        query.score.as_ref()?;
        let last = rows.last()?;
        Some(Self {
            by: OrderedBy::Score {
                score: last.score?,
                stats: stats.cloned(),
            },
            key: Arc::clone(&last.key),
        })
    }
}

impl Query {
    /// The sort values (none if ordered by key) and key to continue after, for a sorted query.
    pub(crate) fn after_place(&self) -> Option<Place<'_>> {
        match self.after.as_ref()? {
            Position {
                by: OrderedBy::Sort(values),
                key,
            } => Some((values, key)),
            Position {
                by: OrderedBy::Key,
                key,
            } => Some((&[], key)),
            _ => None,
        }
    }

    /// The score and key to continue after, for a query ranked by score.
    pub(crate) fn after_score(&self) -> Option<(f64, &str)> {
        match self.after.as_ref()? {
            Position {
                by: OrderedBy::Score { score, .. },
                key,
            } => Some((*score, key)),
            _ => None,
        }
    }

    /// The statistics the query brings to score with: those of its position, so that its
    /// scores compare with the position's, or else those of its [`ScoreSpec`](super::ScoreSpec).
    pub(crate) fn given_stats(&self) -> Option<&Arc<ScoreStats>> {
        let of_position = match self.after.as_ref().map(|position| &position.by) {
            Some(OrderedBy::Score { stats, .. }) => stats.as_ref(),
            _ => None,
        };
        of_position.or_else(|| self.score.as_ref()?.stats.as_ref())
    }

    /// Fails if the query has a position that does not fit its shape. The types of the sort
    /// values need a schema: see [`check_after_types`](Self::check_after_types).
    pub(crate) fn check_after(&self) -> Result<()> {
        let Some(position) = &self.after else {
            return Ok(());
        };
        if self.is_grouped() {
            return refuse("a grouped query cannot continue after a position");
        }
        if self.offset > 0 {
            return refuse("a position cannot be combined with an offset");
        }
        match &position.by {
            OrderedBy::Key if self.is_by_key() => Ok(()),
            _ if self.is_by_key() => refuse(
                "the position is of a query with another order, but the query is ordered by key",
            ),
            _ if self.sort.is_empty() && self.score.is_none() => {
                refuse("a query without an order cannot continue after a position")
            }
            OrderedBy::Key => {
                refuse("the position is of a query ordered by key, but the query has another order")
            }
            OrderedBy::Sort(_) if self.sort.is_empty() => {
                refuse("the position is of a sorted query, but the query is ordered by score")
            }
            OrderedBy::Score { .. } if !self.sort.is_empty() => {
                refuse("the position is of a query ordered by score, but the query is sorted")
            }
            OrderedBy::Sort(values) if values.len() != self.sort.len() => refuse(&format!(
                "the position has {} sort values, but the query has {} sort fields",
                values.len(),
                self.sort.len()
            )),
            OrderedBy::Sort(_) | OrderedBy::Score { .. } => Ok(()),
        }
    }

    /// Fails if a sort value of the query's position has another type than its sort field.
    pub(crate) fn check_after_types(
        &self,
        type_of: impl Fn(&str) -> Option<FieldType>,
    ) -> Result<()> {
        let Some((values, _)) = self.after_place() else {
            return Ok(());
        };
        for ((name, _), value) in self.sort.iter().zip(values) {
            let fits = match (value, type_of(name)) {
                (None, _) | (_, None) => true,
                (Some(SortValue::Numeric(_)), Some(FieldType::Numeric)) => true,
                (Some(SortValue::Text(_)), Some(FieldType::Text | FieldType::Tag(_))) => true,
                (Some(_), Some(_)) => false,
            };
            if !fits {
                return refuse(&format!(
                    "the position's sort value for field {name:?} is of another type than the field"
                ));
            }
        }
        Ok(())
    }
}

fn refuse(why: &str) -> Result<()> {
    Err(Error::InvalidArgument(why.to_owned()))
}
