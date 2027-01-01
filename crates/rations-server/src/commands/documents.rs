//! `FT.AGGREGATE`'s documents' stage: a command with no `GROUPBY`, or with
//! steps before its first one, works on the documents the query matches. The pod asked
//! fetches them from every partition (an internal `FT.SEARCH`, with a leading `SORTBY` and
//! its page pushed down when the sort is the first step), then runs the steps here, as
//! Redis's pipeline does: `LOAD` copies fields into the rows, a `SORTABLE` field read by a
//! step joins the row as Redis keeps it in its sort vector (a number, a tag's folded value),
//! and the first `GROUPBY` turns the rows over to [`super::aggregate::run_steps`].

use std::sync::Arc;

use rations::aggregate::documents::{Doc, Plan, MAX_DOCUMENTS};
use rations::aggregate::Outcome;
use rations::query::parts::QueryParts;
use rations::wire::{limit, stage};

use super::reply::Reply;
use super::search;
use crate::query_limit::QueryLimit;
use crate::reply_limit::search_error;
use crate::route::Route;
use crate::Node;

/// Runs a command whose steps start on documents: its rows and how Redis counts them. With `same`,
/// fails with [`search::changing`] if a partition holds another definition of the index.
pub(crate) async fn run(
    node: &Arc<Node>,
    route: &Route,
    plan: &Plan,
    same: bool,
) -> Result<Outcome, Reply> {
    let mut fetch = rations::wire::documents_search(plan);
    let mut search = if plan.scored() {
        search::parse_search_internal_scored(plan.definition(), &fetch)?
    } else {
        search::parse_search_internal(plan.definition(), &fetch)?
    };
    let deadline = QueryLimit::current().deadline();
    limit(&mut search.query, deadline);
    if same {
        fetch = search::with_definition(plan.definition(), fetch, false);
    }
    // With `ADDSCORES` the documents score as an `FT.SEARCH` of the same query does.
    let (command, _) = search::scored_command(node, route, &search, &fetch).await?;
    let parts: Vec<QueryParts> = search::gather(node, route, &command, b"FT._PARTS").await?;
    let result = QueryParts::merge(parts, &search.query).map_err(search_error)?;
    if !plan.pushes_sort() && result.total > MAX_DOCUMENTS as u64 {
        return Err(search::not_supported(&format!(
            "an aggregation over more than {MAX_DOCUMENTS} documents before its first group_by"
        )));
    }
    let docs: Vec<Doc> = result
        .rows
        .into_iter()
        .map(|row| Doc {
            key: row.key,
            fields: row.fields,
            score: row.score.unwrap_or(1.0),
        })
        .collect();
    stage(plan, &docs, result.total, deadline).map_err(Reply::from)
}
