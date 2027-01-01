//! The encoding the pods of a server use between themselves: an operation as a list of words.
//!
//! This is not an API. It is public only because `rations-server` is another crate, it is hidden
//! from the documentation, and it changes without notice. Everyone else uses the typed calls of
//! [`Rations`](crate::engine::Rations).
//!
//! In every function that takes a whole operation, `args` starts with the operation's name.

use std::sync::Arc;
use std::time::Duration;

use crate::aggregate::cursors::{Batch, Cursors, Made};
use crate::aggregate::documents::{self, Doc, Plan};
use crate::aggregate::{self, Aggregation, Outcome};
use crate::analyzer::AnalyzerDef;
pub use crate::deadline::Deadline;
use crate::index::{self, Attribute, IndexDef};
use crate::query::parts::QueryParts;
use crate::query::{Query, QueryResult};
use crate::score::ScoreStats;
use crate::search::{self, Search};
use crate::suggest::{self, GetOptions};
use crate::{choose, registry, Error, Result};

/// The option of a search with the words that must be found, `text`.
pub const TEXT_WORD: &str = "TEXTQUERY";
/// The option of a search with the words that only raise the score, `should`.
pub const SHOULD_WORD: &str = "SHOULDQUERY";

/// Reads the definition of an index to create.
///
/// ```
/// let words: Vec<Vec<u8>> = "FT.CREATE shop ON HASH PREFIX 1 item: SCHEMA cat TAG"
///     .split(' ')
///     .map(|w| w.as_bytes().to_vec())
///     .collect();
/// let def = rations::wire::parse_create(&words)?;
/// assert!(def.covers("item:1"));
/// # Ok::<(), rations::Error>(())
/// ```
pub fn parse_create(args: &[Vec<u8>]) -> Result<IndexDef> {
    index::parse_create(args)
}

/// The words of the custom analyzers of an index to create, after the word of their clause.
/// [`parse_create`] reads them back.
///
/// ```
/// use rations::analyzer::Analyzer;
///
/// let whole = ("whole".to_owned(), Analyzer::Keyword.definition());
/// let mut words: Vec<Vec<u8>> = vec![b"FT.CREATE".to_vec(), b"shop".to_vec(), b"ANALYZERS".to_vec()];
/// words.extend(rations::wire::analyzer_words(&[whole.clone()]).into_iter().map(String::into_bytes));
/// words.extend("SCHEMA title TEXT ANALYZER whole".split(' ').map(|w| w.as_bytes().to_vec()));
/// assert_eq!(rations::wire::parse_create(&words)?.analyzers, [whole]);
/// # Ok::<(), rations::Error>(())
/// ```
pub fn analyzer_words(analyzers: &[(String, AnalyzerDef)]) -> Vec<String> {
    index::analyzer_words(analyzers)
}

/// An analyzer as the one word that names it in the text of a search, for
/// [`parse_search`]. The definition is checked there.
pub fn encode_analyzer(definition: &AnalyzerDef) -> Vec<u8> {
    index::encode_analyzer(definition)
}

/// The definition of the analyzer that a text field of the index `def` may call `name`, as
/// [`AnalyzerRef::Index`](crate::analyzer::AnalyzerRef::Index) finds it.
pub fn analyzer_named(def: &IndexDef, name: &str) -> Result<AnalyzerDef> {
    def.analyzer_named(name)
}

/// The option of a search that returns `fields`, each with its new name if it has one, for
/// [`parse_search`].
///
/// ```
/// use rations::wire::returned_words;
///
/// let words = returned_words(&[("title", None), ("price", Some("cost"))]);
/// assert_eq!(words, ["RETURN", "4", "title", "price", "AS", "cost"]);
/// ```
pub fn returned_words(fields: &[(&str, Option<&str>)]) -> Vec<String> {
    search::returned_words(fields)
}

/// Reads the name of an index to alter and the fields to add to it.
pub fn parse_alter(args: &[Vec<u8>]) -> Result<(String, Vec<Attribute>)> {
    index::parse_alter(args)
}

/// Reads a client's search on the index `def`.
///
/// ```
/// use rations::db::Config;
/// use rations::engine::{IndexDefinition, IndexField, Rations};
/// use rations::search::Content;
///
/// let engine = Rations::new(Config::default());
/// engine.create_index(
///     &IndexDefinition::new("shop")
///         .field(IndexField::tag("cat"))
///         .field(IndexField::numeric("price").sortable()),
/// )?;
/// let def = engine.definition("shop")?;
/// let words: Vec<Vec<u8>> = "FT.SEARCH shop @cat:{red} SORTBY price LIMIT 0 5 RETURN 1 price"
///     .split(' ')
///     .map(|w| w.as_bytes().to_vec())
///     .collect();
/// let search = rations::wire::parse_search(&def, &words)?;
/// assert_eq!(
///     search.content,
///     Content::Fields(vec![("price".to_owned(), "price".to_owned())])
/// );
/// # Ok::<(), rations::Error>(())
/// ```
pub fn parse_search(def: &IndexDef, args: &[Vec<u8>]) -> Result<Search> {
    search::parse(def, args)
}

/// Reads a search that fetches the documents of an aggregation: it is not scored, and an empty
/// value never fails.
pub fn parse_search_internal(def: &IndexDef, args: &[Vec<u8>]) -> Result<Search> {
    search::parse_internal(def, args)
}

/// [`parse_search_internal`] for an aggregation that asks for the scores of its documents.
pub fn parse_search_internal_scored(def: &IndexDef, args: &[Vec<u8>]) -> Result<Search> {
    search::parse_internal_scored(def, args)
}

/// Reads a partition's part of a client's search, scored against `stats` once the pod that
/// merges the parts has them.
pub fn parse_search_scored(
    def: &IndexDef,
    args: &[Vec<u8>],
    stats: Option<Arc<ScoreStats>>,
) -> Result<Search> {
    search::parse_scored(def, args, stats)
}

/// Reads an aggregation on the index `def`.
pub fn parse_aggregate(def: &IndexDef, args: &[Vec<u8>]) -> Result<Aggregation> {
    aggregate::parse(def, args)
}

/// The words of the search that fetches the documents of `plan`, for
/// [`parse_search_internal`] and the parts of the other partitions.
pub fn documents_search(plan: &Plan) -> Vec<Vec<u8>> {
    plan.fetch()
}

/// Reads the options of a suggestion lookup (`args` is what follows the prefix).
pub fn parse_get_options(args: &[Vec<u8>]) -> Result<GetOptions> {
    suggest::parse_get_options(args)
}

/// The index of `defs` that answers the search `args` over the hashes under the key prefix `prefix`,
/// as [`Rations::search_prefix`](crate::engine::Rations::search_prefix) picks it. The index that
/// `args` names is not read. Fails with [`no_index_over`] if `prefix` is not the one prefix of any.
///
/// ```
/// let words = |line: &str| -> Vec<Vec<u8>> {
///     line.split(' ').map(|w| w.as_bytes().to_vec()).collect()
/// };
/// let defs = [
///     rations::wire::parse_create(&words("FT.CREATE cats PREFIX 1 item: SCHEMA cat TAG"))?,
///     rations::wire::parse_create(&words("FT.CREATE prices PREFIX 1 item: SCHEMA price NUMERIC"))?,
/// ];
/// let search = words("FT.SEARCH _ @cat:{red}");
/// assert_eq!(rations::wire::choose_for_search(&defs, "item:", &search)?.name, "cats");
/// let error = rations::wire::choose_for_search(&defs, "shoe:", &search).unwrap_err();
/// assert_eq!(error.to_string(), rations::wire::no_index_over("shoe:").to_string());
/// # Ok::<(), rations::Error>(())
/// ```
pub fn choose_for_search<'a>(
    defs: &'a [IndexDef],
    prefix: &str,
    args: &[Vec<u8>],
) -> Result<&'a IndexDef> {
    choose::for_search(defs, prefix, args)
}

/// [`choose_for_search`] for the aggregation `args`, without the words of a cursor.
pub fn choose_for_aggregation<'a>(
    defs: &'a [IndexDef],
    prefix: &str,
    args: &[Vec<u8>],
) -> Result<&'a IndexDef> {
    choose::for_aggregation(defs, prefix, args)
}

/// The error for a key prefix that is not the one prefix of any index.
pub fn no_index_over(prefix: &str) -> Error {
    registry::no_index_over(prefix)
}

/// Has every step of `query` end at `deadline`, with [`Error::QueryTimeout`]: its statistics, its
/// parts and their merge. The option of its words is not read for that.
///
/// ```
/// use std::time::{Duration, Instant};
///
/// use rations::query::{parts::QueryParts, Query};
/// use rations::wire::{limit, Deadline};
///
/// let mut query = Query::new();
/// limit(&mut query, Deadline::after(Instant::now(), Duration::ZERO));
/// let late = QueryParts::merge([], &query);
/// assert!(matches!(late, Err(rations::Error::QueryTimeout(0))));
/// ```
pub fn limit(query: &mut Query, deadline: Deadline) {
    query.deadline = deadline;
}

/// [`QueryParts::encode`] that ends at `deadline`.
pub fn encode_parts(parts: &QueryParts, deadline: Deadline) -> Result<Vec<u8>> {
    parts.encode_until(deadline)
}

/// [`QueryParts::decode`] that ends at `deadline`.
pub fn decode_parts(bytes: &[u8], deadline: Deadline) -> Result<QueryParts> {
    QueryParts::decode_until(bytes, deadline)
}

/// What the steps of `aggregation` after its first `group_by` make of the merged groups `result`,
/// under the [`limit`] of its query.
pub fn outcome_of(result: &QueryResult, aggregation: &Aggregation) -> Result<Outcome> {
    aggregate::outcome_of(result, aggregation)
}

/// [`documents::stage`] that ends at `deadline`.
pub fn stage(plan: &Plan, docs: &[Doc], matched: u64, deadline: Deadline) -> Result<Outcome> {
    documents::stage_until(plan, docs, matched, deadline)
}

/// [`Cursors::start`] that ends at `deadline`. If it fails, the place of the cursor may still be taken.
pub fn start_cursor(
    cursors: &Cursors,
    id: i64,
    outcome: Outcome,
    (count, max_idle): (usize, Duration),
    made_of: Made<'_>,
    deadline: Deadline,
) -> Result<(i64, Batch)> {
    cursors.start_until(id, outcome, count, max_idle, made_of, deadline)
}
