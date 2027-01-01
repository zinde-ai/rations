//! `FT.SEARCH`: the query language and options of RediSearch that map onto
//! Rations' exact-match queries, answered in Redis's reply shapes.
//!
//! The client's pod looks the index definition up on the first partition's master, parses the command
//! into a library `Query` and asks every partition's master for its [`QueryParts`] (the
//! internal command `FT._PARTS`, which each partition parses again against its own copy of the
//! definition); the parts are merged here, like the gRPC `Query` does (§13.1).

use std::borrow::Cow;
use std::sync::Arc;

use rations::query::parts::QueryParts;
use rations::query::QueryResult;
use rations::score::{Explain, ScoreStats};
pub use rations::search::Search;
pub(crate) use rations::search::{Content, Scores, SortKey};
use rations::wire::{decode_parts, encode_parts, limit, SHOULD_WORD, TEXT_WORD};
pub(crate) use rations::wire::{
    parse_search, parse_search_internal, parse_search_internal_scored, parse_search_scored,
};

use super::index::{self, IndexDef};
use super::reply::{Reply, REFUSED};
use crate::query_limit::QueryLimit;
use crate::reply_limit::{search_error, LIMITED_PARTS};
use crate::route::{one_table, Route};
use crate::Node;

pub(crate) fn not_supported(what: &str) -> Reply {
    Reply::err(format!("{what} is not supported by Rations"))
}

// ------------------------------------------------------------------ the options

// ------------------------------------------------------------------ running it

/// `FT._PARTS`: this partition's part of a search, for the pod that merges them.
pub(crate) fn parts_local(node: &crate::Node, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let name = String::from_utf8_lossy(args.get(1).map_or(&[][..], |a| a)).into_owned();
    let _lock = node.index_lock.read_recursive();
    let defs = index::held(node)?;
    let def = defs
        .iter()
        .find(|d| d.name == name)
        .ok_or_else(|| missing(&name))?;
    let args_of_call = args.first().map_or(&[][..], |a| a);
    let (args, other_groups) = same_definition(def, args)?;
    // The pod that merges adds the statistics of every partition last (T176).
    let (args, stats) = split_stats(&args);
    let mut search = parse_search_scored(def, args, stats).map_err(Reply::refused)?;
    let deadline = QueryLimit::current().deadline();
    limit(&mut search.query, deadline);
    if other_groups && search.token_definition().is_some() {
        return Err(changing());
    }
    let collection = node
        .db
        .collection(&def.name)
        .map_err(|e| Reply::err(e.to_string()))?;
    let view = node.view(collection);
    // Only a search asks for the limit: an aggregation has none.
    let parts = match args_of_call == LIMITED_PARTS {
        true => node.query_parts_of(&view, &search.query),
        false => view.query_parts(&search.query),
    }
    .map_err(search_error)?;
    Ok(Reply::Bulk(encode_parts(&parts, deadline)?))
}

/// The word before the fingerprint of the definition that the pod that merges read a search with.
/// It stands where the first option of a search does, so no value of a caller is taken for it.
const DEFINITION_MARKER: &[u8] = b"__DEFINITION";
/// Where [`DEFINITION_MARKER`] stands: after the command, the index and the query.
const DEFINITION_AT: usize = 3;

/// The search or aggregation `command` for the partitions, with the fingerprint of the definition
/// `def` it was read with, so that a partition that holds another one refuses it. Only a search
/// that pages by token (`paged`) holds the synonym groups to it: without a token a search may find
/// by other groups on each partition.
pub(crate) fn with_definition(
    def: &IndexDef,
    mut command: Vec<Vec<u8>>,
    paged: bool,
) -> Vec<Vec<u8>> {
    let fingerprint = if paged {
        Search::definition_fingerprint(def)
    } else {
        without_synonyms(def)
    };
    let words = [
        DEFINITION_MARKER.to_vec(),
        fingerprint.to_le_bytes().to_vec(),
    ];
    command.splice(DEFINITION_AT..DEFINITION_AT, words);
    command
}

/// The fingerprint of `def` without its synonym groups.
fn without_synonyms(def: &IndexDef) -> u64 {
    let mut bare = def.clone();
    bare.synonyms = Default::default();
    Search::definition_fingerprint(&bare)
}

/// The error of a partition that holds another definition of the index than the pod that merges.
pub(crate) fn changing() -> Reply {
    Reply::error(
        "TRYAGAIN the definition of the index is changing and is not yet the same on every \
         partition",
    )
}

/// The error reply `text` of a partition, for the client. A pod of an earlier version does not know
/// [`DEFINITION_MARKER`] in every command and refuses it as the first option: the call can be sent
/// again once that pod is upgraded.
fn partition_error(text: Vec<u8>) -> Reply {
    let shown = String::from_utf8_lossy(&text);
    let shown = shown.strip_prefix(REFUSED).unwrap_or(&shown).trim_start();
    if shown == "Unknown argument `__DEFINITION` at position 1 for <main>" {
        return Reply::error(
            "TRYAGAIN a partition runs an earlier version, which cannot answer this call yet",
        );
    }
    Reply::Error(text)
}

/// The arguments without what [`with_definition`] added, and whether this partition's synonym groups
/// may differ from those of the pod that merges.
pub(crate) type Checked<'a> = (Cow<'a, [Vec<u8>]>, bool);

/// `args` without what [`with_definition`] added; fails if this partition holds another definition
/// than the pod that merges, synonym groups aside. The flag says that the groups may differ: a
/// search that pages by token must then be refused too.
pub(crate) fn same_definition<'a>(
    def: &IndexDef,
    args: &'a [Vec<u8>],
) -> Result<Checked<'a>, Reply> {
    if args.get(DEFINITION_AT).map(Vec::as_slice) != Some(DEFINITION_MARKER) {
        return Ok((Cow::Borrowed(args), false));
    }
    let given = args.get(DEFINITION_AT + 1).map(Vec::as_slice);
    let is = |fingerprint: u64| given == Some(&fingerprint.to_le_bytes()[..]);
    // Without the groups first: that is what a search sends, and it is the cheaper to make.
    let other_groups = if is(without_synonyms(def)) {
        !def.synonyms.is_empty()
    } else if is(Search::definition_fingerprint(def)) {
        false
    } else {
        return Err(changing());
    };
    let mut args = args.to_vec();
    args.drain(DEFINITION_AT..DEFINITION_AT + 2);
    Ok((Cow::Owned(args), other_groups))
}

/// The marker before the statistics `FT._PARTS` carries as its last argument.
const STATS_MARKER: &[u8] = b"__STATS";

/// The arguments of a part, and the statistics that came with them.
type SplitArgs<'a> = (&'a [Vec<u8>], Option<Arc<ScoreStats>>);

/// `args` without the statistics the merging pod appended (`__STATS` and the bytes), and them.
/// Without statistics the marker does not stand there, see [`without_stats`]; a pod of an earlier
/// version may send a caller's words there: what does not read as statistics is part of the search.
fn split_stats(args: &[Vec<u8>]) -> SplitArgs<'_> {
    if let [rest @ .., marker, blob] = args {
        if marker == STATS_MARKER {
            if let Some(stats) = ScoreStats::decode(blob) {
                return (rest, Some(Arc::new(stats)));
            }
        }
    }
    (args, None)
}

/// An option that every version reads and that changes nothing, also not the use of a page token.
const NO_CHANGE: &[u8] = b"WITHCOUNT";

/// `command` for the partitions, to which no statistics are added. If a caller's word (a key or the
/// name of a parameter, say) stands where [`split_stats`] looks for the marker, options that change
/// nothing follow, so that a partition of any version takes no word of the caller for it.
fn without_stats(mut command: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    if matches!(&command[..], [.., marker, _] if marker == STATS_MARKER) {
        command.extend([NO_CHANGE.to_vec(), NO_CHANGE.to_vec()]);
    }
    command
}

/// `FT._STATS`: what the scores of a search read from this partition, for the pod that merges
/// them and asks for the parts (T176).
pub(crate) fn stats_local(node: &crate::Node, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let name = String::from_utf8_lossy(args.get(1).map_or(&[][..], |a| a)).into_owned();
    let _lock = node.index_lock.read_recursive();
    let defs = index::held(node)?;
    let def = defs
        .iter()
        .find(|d| d.name == name)
        .ok_or_else(|| missing(&name))?;
    let (args, other_groups) = same_definition(def, args)?;
    let mut search = parse_search_scored(def, &args, None).map_err(Reply::refused)?;
    let deadline = QueryLimit::current().deadline();
    limit(&mut search.query, deadline);
    if other_groups && search.token_definition().is_some() {
        return Err(changing());
    }
    let collection = node
        .db
        .collection(&def.name)
        .map_err(|e| Reply::err(e.to_string()))?;
    let stats = node
        .view(collection)
        .score_stats_for(&search.query)
        .map_err(search_error)?;
    deadline.check()?;
    Ok(Reply::Bulk(stats.encode()))
}

/// The statistics of every partition added up, for the scores of `args` (T176), and their bytes.
async fn gather_stats(
    node: &Arc<Node>,
    route: &Route,
    args: &[Vec<u8>],
) -> Result<(ScoreStats, Vec<u8>), Reply> {
    let mut command = args.to_vec();
    command[0] = b"FT._STATS".to_vec();
    let replies = index::partitions_of(node, route, &command, index::Asks::Read).await;
    work(args, move || {
        let mut total = ScoreStats::new();
        for reply in replies {
            QueryLimit::current().deadline().check()?;
            match reply {
                Reply::Bulk(blob) => total.merge(
                    &ScoreStats::decode(&blob)
                        .ok_or_else(|| Reply::err("the score statistics are damaged"))?,
                ),
                Reply::Error(text) => return Err(partition_error(text)),
                _ => return Err(Reply::err("unexpected reply from a partition")),
            }
        }
        let bytes = total.encode();
        Ok((total, bytes))
    })
    .await
}

pub(crate) fn missing(name: &str) -> Reply {
    Reply::error(format!("No such index {name}"))
}

/// The command to ask every partition for its part of `search`, and the statistics it carries:
/// a scored search reads statistics from every partition first, so that a document scores the
/// same wherever it is stored (T176). An unscored one carries none ([`without_stats`]), and neither
/// does a page after a token that holds the statistics: every partition reads them there.
pub(crate) async fn scored_command(
    node: &Arc<Node>,
    route: &Route,
    search: &Search,
    args: &[Vec<u8>],
) -> Result<(Vec<Vec<u8>>, Option<Arc<ScoreStats>>), Reply> {
    let mut command = args.to_vec();
    if !search.query.is_scored() {
        return Ok((without_stats(command), None));
    }
    if let Some(stats) = search.given_stats() {
        return Ok((without_stats(command), Some(Arc::clone(stats))));
    }
    let (total, bytes) = gather_stats(node, route, args).await?;
    command.push(STATS_MARKER.to_vec());
    command.push(bytes);
    Ok((command, Some(Arc::new(total))))
}

#[cfg(test)]
thread_local! {
    /// How many searches [`parse`] has read on this thread.
    static PARSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Does a step of the search `args`: away from the threads of the calls if it carries a text, of
/// which an analyzer may make many thousands of terms (and compile a pattern first).
pub(super) async fn work<T: Send + 'static>(
    args: &[Vec<u8>],
    step: impl FnOnce() -> Result<T, Reply> + Send + 'static,
) -> Result<T, Reply> {
    // A name or a value that reads like these words costs a thread hand-off, and nothing else.
    let is_text = |word: &Vec<u8>| word == TEXT_WORD.as_bytes() || word == SHOULD_WORD.as_bytes();
    if !args.iter().skip(3).any(is_text) {
        return step();
    }
    crate::service::blocking(move || Ok(step()))
        .await
        .unwrap_or_else(|status| Err(super::keys::status_reply(&status, false)))
}

/// Reads a client's search, to be scored with `stats` if given, under the time limit of the call.
async fn parse(
    def: &IndexDef,
    args: &[Vec<u8>],
    stats: Option<Arc<ScoreStats>>,
) -> Result<Search, Reply> {
    let (def, words) = (def.clone(), args.to_vec());
    work(args, move || {
        #[cfg(test)]
        PARSED.set(PARSED.get() + 1);
        let read = match stats {
            None => parse_search(&def, &words),
            // Accepted before, without them.
            Some(_) => parse_search_scored(&def, &words, stats),
        };
        let mut search = read.map_err(Reply::refused)?;
        limit(&mut search.query, QueryLimit::current().deadline());
        Ok(search)
    })
    .await
}

/// Runs a client's `FT.SEARCH` on the index `def`, which `args` names. With `same`, fails with
/// [`changing`] if a partition holds another definition of it; a search with a page token always does.
pub(crate) async fn run_on(
    node: &Arc<Node>,
    def: &IndexDef,
    args: &[Vec<u8>],
    same: bool,
) -> Reply {
    // The statistics and the parts come from the same partitions.
    one_table(node, |route| async move {
        run_by(node, &route, def, args, same).await
    })
    .await
}

/// [`run_on`] with one slot table.
async fn run_by(
    node: &Arc<Node>,
    route: &Route,
    def: &IndexDef,
    args: &[Vec<u8>],
    same: bool,
) -> Reply {
    let search = match parse(def, args, None).await {
        Ok(search) => search,
        Err(error) => return error,
    };
    let mut command = args.to_vec();
    // A page of partitions that hold different definitions would give a token whose scores move once
    // they agree, and the pages after it would miss rows.
    let paged = search.token_definition().is_some();
    if same || paged {
        // Before the fingerprint goes in: a partition looks for statistics after taking it out.
        command = with_definition(def, without_stats(command), paged);
    }
    let (command, stats) = match scored_command(node, route, &search, &command).await {
        Ok(scored) => scored,
        Err(error) => return error,
    };
    // The merged page carries the statistics in its token, so the query must have them.
    let search = match &stats {
        Some(stats) if search.token_definition().is_some() && search.given_stats().is_none() => {
            match parse(def, args, Some(Arc::clone(stats))).await {
                Ok(search) => search,
                Err(error) => return error,
            }
        }
        _ => search,
    };
    let parts = match gather(node, route, &command, LIMITED_PARTS).await {
        Ok(parts) => parts,
        Err(error) => return error,
    };
    let max = node.reply_limit();
    let answer = work(args, move || {
        QueryParts::merge_within(parts, &search.query, max)
            .map_err(search_error)
            .and_then(|result| render(&search, &result, stats.as_deref()))
    });
    answer.await.unwrap_or_else(|error| error)
}

/// The definition of the index `name`, or the error to answer (`No such index`).
pub(crate) async fn definition(node: &Arc<Node>, name: &str) -> Result<IndexDef, Reply> {
    match index::fetch_def(node, name).await {
        Ok(def) => Ok(def),
        Err(error) if error == index::no_such_index(name) => Err(missing(name)),
        Err(error) => Err(error),
    }
}

/// The part of the query `args` of every partition's master: `args` with `internal` as the
/// command name, run on each partition.
pub(crate) async fn gather(
    node: &Arc<Node>,
    route: &Route,
    args: &[Vec<u8>],
    internal: &[u8],
) -> Result<Vec<QueryParts>, Reply> {
    let mut command = args.to_vec();
    command[0] = internal.to_vec();
    let deadline = QueryLimit::current().deadline();
    let mut parts = Vec::new();
    for reply in index::partitions_of(node, route, &command, index::Asks::Read).await {
        match reply {
            Reply::Bulk(blob) => {
                parts.push(decode_parts(&blob, deadline).map_err(search_error)?);
            }
            Reply::Error(text) => return Err(partition_error(text)),
            _ => return Err(Reply::err("unexpected reply from a partition")),
        }
    }
    Ok(parts)
}

// ------------------------------------------------------------------ the reply

pub(crate) fn status(text: &str) -> Reply {
    Reply::Status(text.to_owned())
}

/// The score of a document: RESP2 a bulk string, RESP3 a double; with
/// `EXPLAINSCORE` an array of the score and an explanation, as Redis nests them. A row with no
/// score (an index without a `TEXT` field) scores 1.
fn score(scores: Scores, row: &rations::query::Row) -> Option<Reply> {
    let value = row.score.unwrap_or(1.0);
    let plain = || {
        Reply::ByProto(
            Box::new(Reply::Bulk(score_text(value).into_bytes())),
            Box::new(Reply::Double(value)),
        )
    };
    match scores {
        Scores::None => None,
        Scores::Plain => Some(plain()),
        Scores::Explained => {
            let explanation = match &row.explain {
                Some(explain) => explain_reply(explain),
                None => Reply::Array(vec![
                    Reply::Simple("Final score : 1.00 (Rations gives every match the score 1)"),
                    Reply::Array(Vec::new()),
                ]),
            };
            Some(Reply::ByProto(
                Box::new(Reply::Array(vec![
                    Reply::Bulk(score_text(value).into_bytes()),
                    explanation.clone(),
                ])),
                Box::new(Reply::Array(vec![Reply::Double(value), explanation])),
            ))
        }
    }
}

/// A double as a module reply gives it: RESP2 a bulk string (`%.17g`), RESP3 a double.
pub(crate) fn double_reply(value: f64) -> Reply {
    Reply::ByProto(
        Box::new(Reply::Bulk(score_text(value).into_bytes())),
        Box::new(Reply::Double(value)),
    )
}

/// A score as RESP2 prints it: `%.17g`, `nan` and `inf` as Redis words them.
fn score_text(value: f64) -> String {
    if value.is_nan() {
        "nan".to_owned()
    } else if value.is_infinite() {
        if value > 0.0 { "inf" } else { "-inf" }.to_owned()
    } else {
        rations::expr::g(value, 17)
    }
}

/// Redis's nesting of an explanation: a node with parts is its text and the list of its parts,
/// a leaf is its text alone; the whole explanation is a node.
fn explain_reply(explain: &Explain) -> Reply {
    Reply::Array(vec![
        Reply::Status(explain.text.clone()),
        Reply::Array(explain.children.iter().map(explain_child).collect()),
    ])
}

fn explain_child(explain: &Explain) -> Reply {
    if explain.children.is_empty() {
        Reply::Status(explain.text.clone())
    } else {
        explain_reply(explain)
    }
}

/// A sort key as Redis shows it: `#` and the number (`%.17g`), `$` and the text, nil when
/// there is no value.
fn sort_key_reply(key: &SortKey) -> Reply {
    match key {
        SortKey::Missing => Reply::Null,
        SortKey::Number(n) => {
            Reply::Bulk([b"#".as_slice(), rations::expr::g(*n, 17).as_bytes()].concat())
        }
        SortKey::Text(text) => Reply::Bulk([b"$".as_slice(), text].concat()),
    }
}

/// The reply of a search. The RESP2 shape, the one the typed call reads, starts with the total; a
/// page with a token starts with an array of the total and the token instead, which no document
/// can be taken for. Fails once the time limit of the call has passed.
fn render(
    search: &Search,
    result: &QueryResult,
    stats: Option<&ScoreStats>,
) -> Result<Reply, Reply> {
    let deadline = QueryLimit::current().deadline();
    let content = &search.content;
    let keys_only = *content == Content::Keys;
    let total = Reply::Integer(result.total as i64);
    let mut two = vec![match search.page_token(result) {
        None => total,
        Some(token) => Reply::Array(vec![total, Reply::Bulk(token.as_bytes().to_vec())]),
    }];
    let mut three = Vec::new();
    for row in &result.rows {
        // For each, as the fragments of one may take long.
        deadline.check()?;
        let key = &row.key;
        // `RETURN`, then `SUMMARIZE` and `HIGHLIGHT` (T168).
        let fields = search.fields_of(row, stats);
        two.push(Reply::Bulk(key.as_bytes().to_vec()));
        let mut map = vec![(status("id"), Reply::Bulk(key.as_bytes().to_vec()))];
        if let Some(score) = score(search.scores, row) {
            two.push(score.clone());
            map.push((status("score"), score));
        }
        if let Some(key) = search.sort_key_of(row) {
            let key = sort_key_reply(&key);
            two.push(key.clone());
            map.push((status("sortkey"), key));
        }
        if !keys_only {
            two.push(Reply::Array(
                fields
                    .iter()
                    .flat_map(|(n, v)| [Reply::Bulk(n.clone()), Reply::Bulk(v.clone())])
                    .collect(),
            ));
            map.push((
                status("extra_attributes"),
                Reply::Map(
                    fields
                        .into_iter()
                        .map(|(n, v)| (Reply::Bulk(n), Reply::Bulk(v)))
                        .collect(),
                ),
            ));
        }
        map.push((status("values"), Reply::Array(Vec::new())));
        three.push(Reply::Map(map));
    }
    Ok(Reply::ByProto(
        Box::new(Reply::Array(two)),
        Box::new(Reply::Map(vec![
            (status("attributes"), Reply::Array(Vec::new())),
            (status("format"), status("STRING")),
            (status("results"), Reply::Array(three)),
            (status("total_results"), Reply::Integer(result.total as i64)),
            (status("warning"), Reply::Array(Vec::new())),
        ])),
    ))
}

#[cfg(test)]
mod tests {
    use super::super::keys;
    use super::*;

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// An index whose `TEXT` field is matched by its whole value, as before T161.
    fn def() -> IndexDef {
        let mut def = index::parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA cat TAG price NUMERIC SORTABLE rank AS r NUMERIC title TEXT note TAG NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        def.attributes.iter_mut().for_each(|a| a.words = false);
        def
    }

    fn outcome(line: &str) -> std::result::Result<Search, Reply> {
        parse_search(&def(), &args(line)).map_err(Reply::from)
    }

    #[test]
    fn scores_and_sort_keys_render_as_specified() {
        let row = |key: &str, price: Option<&str>| rations::query::Row {
            key: Arc::from(key),
            fields: price
                .map(|p| vec![(Arc::from("price"), p.as_bytes().to_vec())])
                .unwrap_or_default(),
            score: None,
            explain: None,
        };
        let result = QueryResult {
            total: 2,
            rows: vec![row("d:1", Some("0.1")), row("d:2", None)],
            groups: Vec::new(),
            position: None,
        };
        let search =
            outcome("FT.SEARCH ix * NOCONTENT WITHSCORES WITHSORTKEYS SORTBY price").unwrap();
        assert_eq!(
            keys::shown(&render(&search, &result, None).unwrap()),
            "[ :2 $d:1 $1 $#0.10000000000000001 $d:2 $1 nil ]"
        );
        // EXPLAINSCORE nests the score with an explanation.
        let explained = outcome("FT.SEARCH ix * NOCONTENT WITHSCORES EXPLAINSCORE").unwrap();
        let two = keys::shown(&render(&explained, &result, None).unwrap());
        assert!(two.starts_with("[ :2 $d:1 [ $1 [ +Final score"), "{two}");
        // WITHSORTKEYS without SORTBY: nil keys.
        let unsorted = outcome("FT.SEARCH ix * NOCONTENT WITHSORTKEYS").unwrap();
        assert!(keys::shown(&render(&unsorted, &result, None).unwrap()).ends_with("$d:2 nil ]"));
    }

    /// [`split_stats`] reads the end of a message as the version before does, so this holds for the
    /// partitions of both.
    #[test]
    fn a_partition_takes_no_word_of_a_caller_for_statistics() {
        let bytes = ScoreStats::new().encode();
        for last in [bytes.clone(), STATS_MARKER.to_vec(), b"d:1".to_vec()] {
            let mut given = args("FT._PARTS ix * SORTBY price INKEYS 2 __STATS");
            given.push(last);
            let sent = without_stats(given.clone());
            let (read, stats) = split_stats(&sent);
            assert!(stats.is_none());
            assert_eq!(read, sent);
            let query = |words| parse_search_scored(&def(), words, None).unwrap().query;
            assert_eq!(format!("{:?}", query(read)), format!("{:?}", query(&given)));
        }
        // Any other message is sent as it is, and statistics are found.
        let plain = args("FT._PARTS ix * INKEYS 2 __STATS a NOCONTENT");
        assert_eq!(without_stats(plain.clone()), plain);
        let scored = [plain.clone(), vec![STATS_MARKER.to_vec(), bytes]].concat();
        let (read, stats) = split_stats(&scored);
        assert!(stats.is_some());
        assert_eq!(read, plain);
    }

    /// The parsers read an unknown first option as those of an earlier version read the marker.
    #[test]
    fn a_partition_of_an_earlier_version_is_unavailable_for_a_checked_call() {
        for line in [
            "FT.SEARCH ix * NOCONTENT",
            "FT.AGGREGATE ix * GROUPBY 1 @cat",
        ] {
            let sent = with_definition(&def(), args(line), false);
            let error = if line.starts_with("FT.SEARCH") {
                parse_search(&def(), &sent).map(|_| ())
            } else {
                rations::wire::parse_aggregate(&def(), &sent).map(|_| ())
            }
            .unwrap_err();
            let text = error.to_string();
            for refused in [Reply::from(error), Reply::error(format!("REFUSED {text}"))] {
                let Reply::Error(refused) = refused else {
                    panic!("{refused:?}");
                };
                let shown = keys::shown(&partition_error(refused));
                assert!(shown.contains("TRYAGAIN a partition runs"), "{shown}");
            }
        }
        // Any other error stays as it is.
        let other = b"No such index __DEFINITION".to_vec();
        assert_eq!(partition_error(other.clone()), Reply::Error(other));
    }

    /// The name of an index and a query of three words in all do not turn into statistics when the
    /// partition takes the fingerprint out.
    #[test]
    fn a_checked_search_without_options_carries_no_statistics() {
        let mut given = args("FT._PARTS __STATS x");
        given[2] = ScoreStats::new().encode();
        let sent = without_stats(with_definition(&def(), without_stats(given.clone()), false));
        let (read, _) = same_definition(&def(), &sent).unwrap();
        let (read, stats) = split_stats(&read);
        assert!(stats.is_none());
        assert_eq!(read[..3], given);
    }

    /// Every other call of the pod waits while a thread of the calls reads a search.
    #[tokio::test]
    async fn a_text_is_read_on_a_blocking_thread() {
        use rations::db::{Config, Database};
        let node = Arc::new(Node::new(Database::new(Config::default()), "m"));
        let create = args("FT.CREATE ix SCHEMA title TEXT");
        let done = index::run(&node, &create).await;
        assert_eq!(done, Some(Reply::Simple("OK")));
        for (line, here) in [
            ("FT.SEARCH ix red", 1),
            ("FT.SEARCH ix red TEXTQUERY hat 0 0", 0),
            ("FT.SEARCH ix red NOCONTENT TEXTQUERY hat 1 title 0", 0),
            ("FT.SEARCH ix red SHOULDQUERY hat 0 0", 0),
        ] {
            let def = definition(&node, "ix").await.unwrap();
            let before = PARSED.get();
            let reply = run_on(&node, &def, &args(line), false).await;
            assert_eq!(keys::shown(&reply), "[ :0 ]", "{line}");
            // This runtime has one thread for the calls: the one of the test.
            assert_eq!(PARSED.get() - before, here, "{line}");
        }
    }
}
