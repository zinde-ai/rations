//! `FT.AGGREGATE`: `GROUPBY` with Redis's reducers, then `SORTBY`, `LIMIT`,
//! `APPLY`, `FILTER` and further `GROUPBY` steps, mapped onto Rations' grouped queries.
//!
//! Like `FT.SEARCH`, the pod asked parses the command, has every partition's master run it
//! (`FT._APARTS`) and merges the partial groups, so each group is counted over the whole
//! cluster.

use std::sync::Arc;

use rations::aggregate::{Aggregation, Outcome, Row, Totals};
use rations::expr::{format_number, Val};
use rations::query::parts::QueryParts;
use rations::wire::{encode_parts, limit, outcome_of};

use super::index::{self, IndexDef};
use super::reply::Reply;
use super::search::{self, status};
use crate::query_limit::{apart, QueryLimit};
use crate::reply_limit::search_error;
use crate::route::{one_table, Route};
use crate::Node;

/// Parses a client's `FT.AGGREGATE` (the library's, with its errors as refusals).
pub fn parse(def: &IndexDef, args: &[Vec<u8>]) -> Result<Aggregation, Reply> {
    rations::wire::parse_aggregate(def, args).map_err(Reply::refused)
}

// ------------------------------------------------------------------ running it

/// `FT._APARTS`: this partition's part of an aggregation, for the pod that merges them.
pub(crate) fn parts_local(node: &crate::Node, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let name = String::from_utf8_lossy(args.get(1).map_or(&[][..], |a| a)).into_owned();
    let _lock = node.index_lock.read_recursive();
    let defs = index::held(node)?;
    let def = defs
        .iter()
        .find(|d| d.name == name)
        .ok_or_else(|| search::missing(&name))?;
    // An aggregation has no page tokens: other synonym groups do not matter to it.
    let (args, _) = search::same_definition(def, args)?;
    let mut aggregation = parse(def, &args)?;
    let deadline = QueryLimit::current().deadline();
    limit(&mut aggregation.query, deadline);
    let collection = node
        .db
        .collection(&def.name)
        .map_err(|e| Reply::err(e.to_string()))?;
    let parts = node
        .view(collection)
        .query_parts(&aggregation.query)
        .map_err(search_error)?;
    Ok(Reply::Bulk(encode_parts(&parts, deadline)?))
}

/// Runs a client's `FT.AGGREGATE` on the index `def`, which `args` names. With `same`, fails with
/// [`search::changing`] if a partition holds another definition of it.
pub(crate) async fn run_on(
    node: &Arc<Node>,
    def: &IndexDef,
    args: &[Vec<u8>],
    same: bool,
) -> Reply {
    let mut aggregation = match parse(def, args) {
        Ok(aggregation) => aggregation,
        Err(error) => return error,
    };
    limit(&mut aggregation.query, QueryLimit::current().deadline());
    let command = if same {
        search::with_definition(def, args.to_vec(), false)
    } else {
        args.to_vec()
    };
    match aggregation.cursor {
        // The pod asked keeps the rows and hands them out in batches (T111).
        Some(options) => {
            let asked = Arc::clone(node);
            let rows = Box::pin(async move { outcome(&asked, &aggregation, &command, same).await });
            let rows = async {
                let made = apart(rows).await;
                made.unwrap_or_else(|status| Err(super::keys::status_reply(&status, false)))
            };
            super::cursor::open(node, &def.name, options, rows).await
        }
        None => match outcome(node, &aggregation, &command, same).await {
            Ok(outcome) => outcome.reply(),
            Err(error) => error,
        },
    }
}

/// The rows of an aggregation and how Redis counts them. `args` go to the partitions; with `same`
/// they carry the fingerprint of the definition.
async fn outcome(
    node: &Arc<Node>,
    aggregation: &Aggregation,
    args: &[Vec<u8>],
    same: bool,
) -> Result<Outcome, Reply> {
    one_table(node, |route| async move {
        outcome_by(node, &route, aggregation, args, same).await
    })
    .await
}

/// [`outcome`] with one slot table.
async fn outcome_by(
    node: &Arc<Node>,
    route: &Route,
    aggregation: &Aggregation,
    args: &[Vec<u8>],
    same: bool,
) -> Result<Outcome, Reply> {
    if let Some(plan) = &aggregation.documents {
        return super::documents::run(node, route, plan, same).await;
    }
    let parts = search::gather(node, route, args, b"FT._APARTS").await?;
    let result = QueryParts::merge(parts, &aggregation.query).map_err(search_error)?;
    Ok(outcome_of(&result, aggregation)?)
}

/// The reply of an aggregation's [`Outcome`].
pub(super) trait OutcomeReply {
    /// The reply, as Redis builds it.
    fn reply(self) -> Reply;
}

impl OutcomeReply for Outcome {
    /// The reply without a cursor: RESP2 counts the documents read until the first row,
    /// RESP3 those read until the rows ended. When the rows ended at a row Redis could not
    /// read, the reply has the warning, also when it has no row.
    fn reply(self) -> Reply {
        let (two, three) = match &self.totals {
            Totals::Whole(total) => (*total, *total),
            Totals::Read { at, end } => (at.first().copied().unwrap_or(*end), *end),
        };
        reply_with(two, three, self.rows, self.warnings)
    }
}

// ------------------------------------------------------------------ the reply

/// The reply for a value: a null, a number as Redis prints it, a bulk string or an array.
fn val_reply(val: &Val) -> Reply {
    match val {
        Val::Nil => Reply::Null,
        Val::Num(n) => Reply::text(format_number(*n)),
        Val::Text(t) => Reply::Bulk(t.clone()),
        Val::List(items) => Reply::Array(items.iter().map(|i| Reply::Bulk(i.clone())).collect()),
    }
}

/// A row's names and values as reply items.
pub(super) fn pairs(row: &Row) -> Vec<(Reply, Reply)> {
    row.iter()
        .map(|(name, value)| (Reply::text(name), val_reply(value)))
        .collect()
}

/// The reply for the rows, in both protocols: each protocol has its own total (Redis counts
/// them differently on documents, T093), and RESP3 has warnings.
pub(super) fn reply_with(
    two_total: u64,
    three_total: u64,
    rows: Vec<Row>,
    warnings: Vec<String>,
) -> Reply {
    let rows = rows.iter().map(pairs).collect();
    let (two, three) = shapes(two_total, three_total, rows, warnings);
    Reply::ByProto(Box::new(two), Box::new(three))
}

/// The RESP2 and the RESP3 reply for these totals, rows (as [`pairs`]) and warnings.
pub(super) fn shapes(
    two_total: u64,
    three_total: u64,
    rows: Vec<Vec<(Reply, Reply)>>,
    warnings: Vec<String>,
) -> (Reply, Reply) {
    let mut two = vec![Reply::Integer(two_total as i64)];
    let mut three = Vec::new();
    for pairs in rows {
        two.push(Reply::Array(
            pairs
                .iter()
                .flat_map(|(name, value)| [name.clone(), value.clone()])
                .collect(),
        ));
        three.push(Reply::Map(vec![
            (status("extra_attributes"), Reply::Map(pairs)),
            (status("values"), Reply::Array(Vec::new())),
        ]));
    }
    (
        Reply::Array(two),
        Reply::Map(vec![
            (status("attributes"), Reply::Array(Vec::new())),
            (status("format"), status("STRING")),
            (status("results"), Reply::Array(three)),
            (status("total_results"), Reply::Integer(three_total as i64)),
            (
                status("warning"),
                Reply::Array(warnings.into_iter().map(Reply::text).collect()),
            ),
        ]),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reply_carries_the_row_that_ended_its_rows_as_a_warning() {
        let outcome = |rows: Vec<Row>, warnings: &[&str]| Outcome {
            rows,
            totals: Totals::Read {
                at: vec![1],
                end: 1,
            },
            warnings: warnings.iter().map(|w| (*w).to_owned()).collect(),
        };
        // No row, a warning: an empty reply with the warning.
        assert_eq!(
            outcome(Vec::new(), &["no m"]).reply(),
            reply_with(1, 1, Vec::new(), vec!["no m".to_owned()])
        );
        // Rows before the one that ended them: answered, the warning in RESP3.
        let one = || vec![vec![("n".to_owned(), Val::Num(7.0))]];
        assert_eq!(
            outcome(one(), &["no m"]).reply(),
            reply_with(1, 1, one(), vec!["no m".to_owned()])
        );
        // No row and no warning: an empty reply.
        assert_eq!(
            outcome(Vec::new(), &[]).reply(),
            reply_with(1, 1, Vec::new(), Vec::new())
        );
    }
}
