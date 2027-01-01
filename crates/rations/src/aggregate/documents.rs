//! The documents' stage of an aggregation: a pipeline with no `group_by`, or with
//! steps before its first one, works on the documents the query matches. The pod asked
//! fetches them from every partition (an internal search, with a leading `sort_by` and
//! its page pushed down when the sort is the first step), then runs the steps here, as
//! Redis's pipeline does: `load` copies fields into the rows, a `sortable` field read by a
//! step joins the row as Redis keeps it in its sort vector (a number, a tag's folded value),
//! and the first `group_by` turns the rows over to [`super::run_steps`].

use std::sync::Arc;

use super::{Extra, Outcome, Row, Step, Totals};
use crate::collection::Collection;
use crate::deadline::{self, Deadline};
use crate::expr::{Fault, Val};
use crate::index::{Attribute, IndexDef, Kind};
use crate::query::filter::Filter;
use crate::query::parts::QueryParts;
use crate::query::Order;
use crate::search;
use crate::{Error, Result};

/// The most documents the stage reads when it cannot push a sort and page down, as
/// the `limit` of a search allows.
pub const MAX_DOCUMENTS: usize = 1_000_000;

/// A parsed command whose steps start on documents.
#[derive(Debug)]
pub struct Plan {
    def: IndexDef,
    query: Vec<u8>,
    /// The `$name` parameters and their count as given, for the fetch.
    params: Vec<Vec<u8>>,
    dialect: u8,
    /// `verbatim` was given (T164).
    verbatim: bool,
    /// `in_fields` and its names as given, for the fetch; empty when not given.
    in_fields: Vec<Vec<u8>>,
    steps: Vec<Step>,
    /// The names the stage registers as the command is read, in order: a row shows them
    /// first, in this order, then the names `load_all` brought.
    order: Vec<String>,
    /// The query, for `matched_terms()`.
    filter: Filter,
    /// `add_scores`: each row starts with the score of its document as `__score`, and the
    /// documents come in score order (T177).
    scores: bool,
}

impl Plan {
    /// A plan for the steps after a query that starts on documents.
    pub(crate) fn new(
        def: IndexDef,
        query: Vec<u8>,
        params: Vec<Vec<u8>>,
        dialect: u8,
        steps: Vec<Step>,
        order: Vec<String>,
        filter: Filter,
    ) -> Plan {
        Plan {
            def,
            query,
            params,
            dialect,
            verbatim: false,
            in_fields: Vec::new(),
            steps,
            order,
            filter,
            scores: false,
        }
    }

    /// Whether the command had `add_scores` (T177), which the fetch scores for.
    pub fn with_scores(mut self, scores: bool) -> Plan {
        self.scores = scores;
        self
    }

    /// Whether the command had `verbatim` (T164), which the fetch repeats.
    pub fn with_verbatim(mut self, verbatim: bool) -> Plan {
        self.verbatim = verbatim;
        self
    }

    /// The words of the command's `in_fields`, which the fetch repeats.
    pub(crate) fn with_in_fields(mut self, in_fields: Vec<Vec<u8>>) -> Plan {
        self.in_fields = in_fields;
        self
    }

    /// What `matched_terms()` gives for `doc` (T094): the tags of the query's tag terms that
    /// the document has, as the index keeps them (folded, a pattern's matching tags), in the
    /// order of the query; terms under a
    /// negation do not count. Null when there are none.
    fn matched_terms(&self, doc: &Doc) -> Val {
        fn walk(plan: &Plan, filter: &Filter, doc: &Doc, out: &mut Vec<Vec<u8>>) {
            match filter {
                Filter::Eq(field, value) => plan.tags(field, doc, out, |token, options| {
                    options.map_or(value.clone(), |o| o.normalize(value)) == token
                }),
                Filter::In(field, values) => {
                    for value in values {
                        plan.tags(field, doc, out, |token, options| {
                            options.map_or(value.clone(), |o| o.normalize(value)) == token
                        });
                    }
                }
                Filter::Pattern(field, pattern) => {
                    plan.tags(field, doc, out, |token, _| pattern.matches(token))
                }
                Filter::And(children) | Filter::Or(children) => {
                    for child in children {
                        walk(plan, child, doc, out);
                    }
                }
                Filter::Optional(child) => walk(plan, child, doc, out),
                _ => {}
            }
        }
        let mut out = Vec::new();
        walk(self, &self.filter, doc, &mut out);
        if out.is_empty() {
            Val::Nil
        } else {
            Val::List(out)
        }
    }

    /// Adds to `out` the tags of `doc`'s tag field `field` (by identifier) that `pick`
    /// chooses, each once.
    fn tags(
        &self,
        field: &str,
        doc: &Doc,
        out: &mut Vec<Vec<u8>>,
        pick: impl Fn(&[u8], Option<&crate::schema::TagOptions>) -> bool,
    ) {
        let Some(attr) = self
            .def
            .attributes
            .iter()
            .find(|a| a.identifier == field && a.kind == Kind::Tag)
        else {
            return;
        };
        let Some((_, raw)) = doc.fields.iter().find(|(n, _)| n.as_ref() == field) else {
            return;
        };
        let options = attr.tokenized.then(|| attr.tag_options());
        let tokens = match &options {
            Some(o) => o.tokens(raw),
            None => vec![raw.clone()],
        };
        for token in tokens {
            if pick(&token, options.as_ref()) && !out.contains(&token) {
                out.push(token);
            }
        }
    }

    /// Whether a step after `at` needs every row before it can go on (a sort or a group): then
    /// a row an expression cannot read fails the command, as in Redis.
    fn gathers_after(&self, at: usize) -> bool {
        self.steps[at + 1..]
            .iter()
            .enumerate()
            .any(|(k, step)| match step {
                Step::Group { .. } => true,
                Step::Sort { .. } => {
                    super::arrange_at(&self.steps, at + 1 + k).is_some_and(|a| a > at)
                }
                _ => false,
            })
    }

    /// The steps before the first `group_by`.
    fn stage(&self) -> &[Step] {
        let end = self
            .steps
            .iter()
            .position(|s| matches!(s, Step::Group { .. }))
            .unwrap_or(self.steps.len());
        &self.steps[..end]
    }

    /// The single index field the stage sorts by first, before anything else happens to
    /// the rows, with its direction and how many rows the stage keeps: then the partitions
    /// can sort and page.
    fn pushed_sort(&self) -> Option<(String, Order, usize)> {
        let stage = self.stage();
        let Some(Step::Sort { keys, .. }) = stage.first() else {
            return None;
        };
        let [(name, order)] = keys.as_slice() else {
            return None;
        };
        let attr = self.def.attributes.iter().find(|a| &a.alias == name)?;
        // FT.SEARCH sorts a text by its bytes, Redis's sort vector by its lower case.
        if attr.noindex || lowered(attr) {
            return None;
        }
        let (_, page) = super::arrange(stage);
        let (offset, count) = page?;
        Some((attr.alias.clone(), *order, offset.saturating_add(count)))
    }

    /// The index the command runs on.
    pub fn definition(&self) -> &IndexDef {
        &self.def
    }

    /// Whether the documents come with their scores (`add_scores`).
    pub fn scored(&self) -> bool {
        self.scores
    }

    /// Whether the leading sort and page are pushed down to the fetch (else every matching
    /// document is read, up to [`MAX_DOCUMENTS`]).
    pub fn pushes_sort(&self) -> bool {
        self.pushed_sort().is_some()
    }

    /// The search that fetches the documents.
    pub(crate) fn fetch(&self) -> Vec<Vec<u8>> {
        let mut args = vec![
            b"FT.SEARCH".to_vec(),
            self.def.name.clone().into_bytes(),
            self.query.clone(),
        ];
        args.extend(self.params.iter().cloned());
        args.push(b"DIALECT".to_vec());
        args.push(self.dialect.to_string().into_bytes());
        if self.verbatim {
            args.push(b"VERBATIM".to_vec());
        }
        args.extend(self.in_fields.iter().cloned());
        if self.scores {
            args.push(b"WITHSCORES".to_vec());
        }
        let limit = match self.pushed_sort() {
            Some((field, order, keep)) => {
                args.push(b"SORTBY".to_vec());
                args.push(field.into_bytes());
                args.push(if order == Order::Desc {
                    b"DESC".to_vec()
                } else {
                    b"ASC".to_vec()
                });
                keep.min(MAX_DOCUMENTS)
            }
            None => MAX_DOCUMENTS,
        };
        args.extend([
            b"LIMIT".to_vec(),
            b"0".to_vec(),
            limit.to_string().into_bytes(),
        ]);
        args
    }
}

/// A fetched document: its key, its hash fields and its score (1 unless the command scores).
pub struct Doc {
    /// The document's key.
    pub key: Arc<str>,
    /// Its hash fields.
    pub fields: Vec<(Arc<str>, Vec<u8>)>,
    /// Its score.
    pub score: f64,
}

impl Plan {
    /// A field of `doc` as `load` gives it: the key for `__key`, a number for a numeric
    /// field of the index, else the stored bytes; `None` if the document has none.
    fn load(&self, doc: &Doc, name: &str) -> Option<Val> {
        if name == "__key" {
            return Some(Val::Text(doc.key.as_bytes().to_vec()));
        }
        let attr = self.def.attributes.iter().find(|a| a.alias == name);
        let field = attr.map_or(name, |a| a.identifier.as_str());
        let (_, raw) = doc.fields.iter().find(|(n, _)| n.as_ref() == field)?;
        Some(self.typed(attr.map(|a| a.kind), raw))
    }

    fn typed(&self, kind: Option<Kind>, raw: &[u8]) -> Val {
        match kind {
            Some(Kind::Numeric) => std::str::from_utf8(raw)
                .ok()
                .and_then(|t| t.parse().ok())
                .map_or_else(|| Val::Text(raw.to_vec()), Val::Num),
            _ => Val::Text(raw.to_vec()),
        }
    }

    /// An index field read by a step without a `load`: a `sortable` one as Redis's sort
    /// vector holds it (a tag that sorts folded, folded), another as stored. With
    /// `sortable_only`, only `sortable` fields (what `apply` and `filter` can read).
    fn implicit(&self, doc: &Doc, name: &str, sortable_only: bool) -> Option<Val> {
        let attr = self.def.attributes.iter().find(|a| a.alias == name)?;
        if sortable_only && !attr.sortable {
            return None;
        }
        let (_, raw) = doc
            .fields
            .iter()
            .find(|(n, _)| n.as_ref() == attr.identifier)?;
        if attr.sortable && attr.kind == Kind::Tag && attr.tokenized {
            let options = attr.tag_options();
            if options.fold_sort {
                return Some(Val::Text(options.fold(raw)));
            }
        }
        if lowered(attr) {
            // The lower case of a language, where the analyzer has one.
            let options = self.def.field_options(attr);
            if let Some(analyzer) = options.and_then(|options| options.analyzer) {
                return Some(Val::Text(analyzer.lower(raw)));
            }
            return Some(Val::Text(
                String::from_utf8_lossy(raw).to_lowercase().into_bytes(),
            ));
        }
        Some(self.typed(Some(attr.kind), raw))
    }
}

impl Plan {
    /// A row's names in Redis's order: those registered as the command was read, then the
    /// others (from `load_all`) as they came.
    fn ordered(&self, row: Row) -> Row {
        let (mut known, rest): (Row, Row) =
            row.into_iter().partition(|(n, _)| self.order.contains(n));
        known.sort_by_key(|(n, _)| self.order.iter().position(|o| o == n));
        known.extend(rest);
        known
    }
}

/// Whether Redis keeps a field lower-cased in its sort vector: a `sortable` text without
/// `unf`.
fn lowered(attr: &Attribute) -> bool {
    attr.sortable && attr.kind == Kind::Text && !attr.unf
}

/// Sets `name` in `row`: replaced where it is, else added at the end.
fn set(row: &mut Row, name: &str, value: Val) {
    match row.iter_mut().find(|(n, _)| n == name) {
        Some((_, slot)) => *slot = value,
        None => row.push((name.to_owned(), value)),
    }
}

fn has(row: &Row, name: &str) -> bool {
    row.iter().any(|(n, _)| n == name)
}

/// The documents' stage, then the steps after the first `group_by`.
pub fn stage(plan: &Plan, docs: &[Doc], matched: u64) -> Result<Outcome> {
    stage_until(plan, docs, matched, Deadline::default())
}

pub(crate) fn stage_until(
    plan: &Plan,
    docs: &[Doc],
    matched: u64,
    deadline: Deadline,
) -> Result<Outcome> {
    deadline.check()?;
    // Where a row an expression could not read ended the rows (its document), and why.
    let mut stopped: Option<(usize, String)> = None;
    // The step that stopped them, when a sort or group after it needs every row.
    let mut stopped_gathering: Option<usize> = None;
    // How many documents Redis's pager read when the stage's page filled (T126).
    let mut page_end: Option<usize> = None;
    let stage = plan.stage();
    // Each row with the index of its document.
    let mut rows: Vec<(Row, usize)> = deadline
        .walk(0..docs.len())
        .map(|i| {
            let row = if plan.scores {
                vec![(super::SCORE.to_owned(), Val::Num(docs[i].score))]
            } else {
                Vec::new()
            };
            (row, i)
        })
        .collect();
    let arrange_at = stage
        .iter()
        .position(|s| matches!(s, Step::Sort { .. } | Step::Limit { .. }));
    let sort_keys: Vec<String> = stage
        .iter()
        .find_map(|s| match s {
            Step::Sort { keys, .. } => Some(keys.iter().map(|(k, _)| k.clone()).collect()),
            _ => None,
        })
        .unwrap_or_default();
    for (at, step) in stage.iter().enumerate() {
        deadline.check()?;
        if Some(at) == arrange_at {
            // The sort reads the fields it needs; they stay in the rows.
            for (i, (row, doc)) in rows.iter_mut().enumerate() {
                deadline.at(i)?;
                for key in &sort_keys {
                    if !has(row, key) {
                        if let Some(value) = plan.implicit(&docs[*doc], key, false) {
                            row.push((key.clone(), value));
                        }
                    }
                }
            }
            // Redis's pager stops reading once the page is full (T126): a row that the
            // rows before the page's end hid from it never stopped the rows, nor fails a
            // sort or group after it.
            if let (None, Some((offset, count))) = super::arrange(stage) {
                let last = offset.saturating_add(count);
                if count > 0 && rows.len() >= last {
                    stopped = None;
                    stopped_gathering = None;
                    page_end = Some(rows[last - 1].1 + 1);
                }
            }
            if let (Some(_), Some((_, why))) = (stopped_gathering, &stopped) {
                return Err(Error::Syntax(why.clone()));
            }
            rows = super::arranged_until(rows, stage, |(row, _)| row, deadline)?;
        }
        match step {
            Step::Load { fields, all } => {
                for (i, (row, doc)) in rows.iter_mut().enumerate() {
                    deadline.at(i)?;
                    let doc = &docs[*doc];
                    if *all {
                        for (name, _) in &doc.fields {
                            if let Some(value) = plan.load(doc, name) {
                                set(row, name, value);
                            }
                        }
                    }
                    for (source, shown) in fields {
                        if let Some(value) = plan.load(doc, source) {
                            set(row, shown, value);
                        }
                    }
                }
            }
            Step::Apply { expr, .. } | Step::Filter { expr } => {
                let properties = expr.properties();
                let mut kept = Vec::with_capacity(rows.len());
                for (i, (mut row, doc)) in rows.into_iter().enumerate() {
                    deadline.at(i)?;
                    for name in &properties {
                        if !has(&row, name) {
                            if let Some(value) = plan.implicit(&docs[doc], name, true) {
                                row.push((name.clone(), value));
                            }
                        }
                    }
                    let matched = plan.matched_terms(&docs[doc]);
                    let value = expr.eval_in(
                        &|n| {
                            if n == crate::expr::MATCHED_TERMS {
                                &matched
                            } else {
                                crate::aggregate::get(&row, n)
                            }
                        },
                        &|n| has(&row, n),
                    );
                    let value = match value {
                        Ok(value) => value,
                        // Reading a value the row lacks ends Redis's stream of rows there; a
                        // sort or a group after it, which needs them all, fails. A value
                        // the expression does not reach (`exists(@f) && @f`) is not read.
                        Err(fault @ Fault::Missing(_)) => {
                            if plan.gathers_after(at) {
                                // An unsorted page after this step may fill before the row:
                                // the error waits for it (T126).
                                let page_after = arrange_at.is_some_and(|a| a > at)
                                    && matches!(super::arrange(stage), (None, Some(_)));
                                if !page_after {
                                    return Err(Error::Syntax(fault.text()));
                                }
                                stopped_gathering = Some(at);
                            }
                            stopped = Some((doc, fault.text()));
                            break;
                        }
                        Err(Fault::Error(error)) => return Err(Error::Syntax(error)),
                    };
                    match step {
                        Step::Apply { name, .. } => {
                            set(&mut row, name, value);
                            kept.push((row, doc));
                        }
                        _ => {
                            if crate::expr::truthy(&value) {
                                kept.push((row, doc));
                            }
                        }
                    }
                }
                rows = kept;
            }
            Step::Sort { .. } | Step::Limit { .. } | Step::Group { .. } => {}
        }
    }
    let rest = &plan.steps[stage.len()..];
    let Some(Step::Group { fields, reducers }) = rest.first() else {
        // Redis's totals: every match once the rows were sorted. Else it counts the
        // documents it read: until each row, and until the rows ended (a full page, a row it
        // could not read, or the last document).
        let sorted = stage.iter().any(|s| matches!(s, Step::Sort { .. }));
        let totals = if sorted {
            Totals::Whole(matched)
        } else {
            let (_, page) = super::arrange(stage);
            let full_page = page.is_some_and(|(_, count)| count > 0 && rows.len() == count);
            let end = if let Some((doc, _)) = &stopped {
                doc + 1
            } else if let Some(end) = page_end {
                end
            } else if full_page {
                rows.last().map_or(docs.len(), |(_, doc)| doc + 1)
            } else {
                docs.len()
            };
            Totals::Read {
                at: deadline
                    .walk(rows.iter())
                    .map(|(_, doc)| (doc + 1) as u64)
                    .collect(),
                end: end as u64,
            }
        };
        let rows = deadline
            .walk(rows.into_iter())
            .map(|(row, _)| plan.ordered(row))
            .collect();
        deadline.check()?;
        return Ok(Outcome {
            rows,
            totals,
            warnings: stopped.into_iter().map(|(_, why)| why).collect(),
        });
    };
    // The first GROUPBY and its reducers read index fields the rows lack, as stored.
    let mut needed: Vec<&String> = fields.iter().collect();
    for reducer in reducers {
        needed.extend(reducer.field.iter());
        if let Extra::By(by, _) = &reducer.extra {
            needed.push(by);
        }
    }
    let rows: Vec<Row> = deadline
        .walk(rows.into_iter())
        .map(|(mut row, doc)| {
            for name in &needed {
                if !has(&row, name) {
                    if let Some(value) = plan.implicit(&docs[doc], name, false) {
                        row.push(((*name).clone(), value));
                    }
                }
            }
            row
        })
        .collect();
    let (total, rows) = if stage.is_empty() {
        // A command that starts with GROUPBY runs here when Redis reads lower-cased values
        // the grouped query does not (T104). Its groups come in the grouped query's order,
        // by ascending group values (unspecified in Redis too), whatever reads them next.
        let (total, mut groups) = super::run_steps_until(&rest[..1], 0, rows, deadline)?;
        deadline::sort(
            &mut groups,
            usize::MAX,
            |a, b| {
                fields
                    .iter()
                    .map(|f| super::ascending(crate::aggregate::get(a, f), super::get(b, f)))
                    .find(|ordering| ordering.is_ne())
                    .unwrap_or(std::cmp::Ordering::Equal)
            },
            deadline,
            true,
        )?;
        super::run_steps_until(&rest[1..], total, groups, deadline)?
    } else {
        super::run_steps_until(rest, 0, rows, deadline)?
    };
    Ok(Outcome {
        rows,
        totals: Totals::Whole(total),
        warnings: Vec::new(),
    })
}

/// Runs a command whose steps start on documents on one collection: its rows and how Redis
/// counts them (the fetch and the stage of the server's pod, with one partition).
pub fn run(collection: &Collection, plan: &Plan) -> Result<Outcome> {
    run_until(collection, plan, Deadline::default())
}

pub(super) fn run_until(
    collection: &Collection,
    plan: &Plan,
    deadline: Deadline,
) -> Result<Outcome> {
    deadline.check()?;
    let fetch = plan.fetch();
    let def = plan.definition();
    let mut first = if plan.scored() {
        search::parse_internal_scored(def, &fetch)?
    } else {
        search::parse_internal(def, &fetch)?
    };
    first.query.deadline = deadline;
    // With `ADDSCORES` the documents score as an `FT.SEARCH` of the same query does.
    let stats = if first.query.is_scored() {
        Some(Arc::new(collection.own_score_stats_for(&first.query)?))
    } else {
        None
    };
    let mut search = search::parse_scored(def, &fetch, stats)?;
    search.query.deadline = deadline;
    let parts = collection.query_parts(&search.query)?;
    let result = QueryParts::merge([parts], &first.query)?;
    if !plan.pushes_sort() && result.total > MAX_DOCUMENTS as u64 {
        return Err(Error::Unsupported(format!(
            "an aggregation over more than {MAX_DOCUMENTS} documents before its first group_by"
        )));
    }
    let docs: Vec<Doc> = deadline
        .walk(result.rows.into_iter())
        .map(|row| Doc {
            key: row.key,
            fields: row.fields,
            score: row.score.unwrap_or(1.0),
        })
        .collect();
    stage_until(plan, &docs, result.total, deadline)
}

/// The part of `every_loop_looks_at_the_limit` for the stage that reads documents.
#[cfg(test)]
pub(super) fn check_stage_looks_at_the_limit() {
    let args: Vec<Vec<u8>> = "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA n NUMERIC"
        .split(' ')
        .map(|a| a.as_bytes().to_vec())
        .collect();
    let def = crate::index::parse_create(&args).expect("a valid index");
    let args: Vec<Vec<u8>> = "FT.AGGREGATE ix * LOAD 1 @n APPLY @n*2 AS twice"
        .split(' ')
        .map(|a| a.as_bytes().to_vec())
        .collect();
    let plan = crate::aggregate::parse(&def, &args)
        .expect("a valid aggregation")
        .documents
        .expect("a documents' stage");
    let docs: Vec<Doc> = ["d:a", "d:b"]
        .map(|key| Doc {
            key: Arc::from(key),
            fields: vec![(Arc::from("n"), b"1".to_vec())],
            score: 1.0,
        })
        .into();
    let result = stage_until(&plan, &docs, 2, Deadline::expired());
    assert!(matches!(result, Err(Error::QueryTimeout(1))));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|a| a.as_bytes().to_vec()).collect()
    }

    fn plan(steps: &str) -> Plan {
        let def = crate::index::parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA n NUMERIC SORTABLE m NUMERIC",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        let command = format!("FT.AGGREGATE ix * LOAD 2 @n @m {steps}");
        crate::aggregate::parse(&def, &args(&command))
            .unwrap_or_else(|e| panic!("{e:?}"))
            .documents
            .unwrap_or_else(|| panic!("{steps}: no documents' stage"))
    }

    /// `d:a` holds `m`, `d:b` lacks it, in that order.
    fn docs() -> Vec<Doc> {
        let doc = |key: &str, fields: &[(&str, &str)]| Doc {
            key: Arc::from(key),
            fields: fields
                .iter()
                .map(|(n, v)| (Arc::from(*n), v.as_bytes().to_vec()))
                .collect(),
            score: 1.0,
        };
        vec![
            doc("d:a", &[("n", "8"), ("m", "1")]),
            doc("d:b", &[("n", "7")]),
        ]
    }

    #[test]
    fn addscores_puts_each_documents_score_first_in_its_row() {
        let def = crate::index::parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA n NUMERIC SORTABLE m NUMERIC",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        let line = "FT.AGGREGATE ix * ADDSCORES LOAD 1 @n APPLY @__score*2 AS twice";
        let plan = crate::aggregate::parse(&def, &args(line))
            .unwrap_or_else(|e| panic!("{e:?}"))
            .documents
            .unwrap_or_else(|| panic!("no documents' stage"));
        assert!(plan.fetch().contains(&b"WITHSCORES".to_vec()));
        let mut docs = docs();
        docs[0].score = 2.5;
        docs[1].score = 0.25;
        let outcome = stage(&plan, &docs, 2).unwrap_or_else(|e| panic!("{e:?}"));
        let shown: Vec<Vec<&str>> = outcome
            .rows
            .iter()
            .map(|row| row.iter().map(|(name, _)| name.as_str()).collect())
            .collect();
        assert_eq!(shown, vec![["__score", "n", "twice"]; 2]);
        let scores: Vec<&Val> = outcome
            .rows
            .iter()
            .map(|row| crate::aggregate::get(row, "twice"))
            .collect();
        assert_eq!(scores, [&Val::Num(5.0), &Val::Num(0.5)]);
        // Without the option the plan asks for no scores and the rows have none.
        let plain = crate::aggregate::parse(&def, &args("FT.AGGREGATE ix * LOAD 1 @n"))
            .unwrap_or_else(|e| panic!("{e:?}"))
            .documents
            .unwrap_or_else(|| panic!("no documents' stage"));
        assert!(!plain.fetch().contains(&b"WITHSCORES".to_vec()));
    }

    #[test]
    fn a_full_page_before_a_row_it_cannot_read_ends_the_rows_without_a_warning() {
        let docs = docs();
        for steps in [
            "APPLY @m*2 AS d LIMIT 0 1",
            "APPLY @m*2 AS d FILTER @d>0 LIMIT 0 1",
            "FILTER @m>0 LIMIT 0 1",
        ] {
            let outcome = stage(&plan(steps), &docs, 2).unwrap_or_else(|e| panic!("{e:?}"));
            assert_eq!(outcome.rows.len(), 1, "{steps}");
            assert!(outcome.warnings.is_empty(), "{steps}");
            assert_eq!(
                outcome.totals,
                Totals::Read {
                    at: vec![1],
                    end: 1
                },
                "{steps}"
            );
        }
        // The pager read one document, whatever later steps keep of the page.
        let outcome = stage(&plan("APPLY @m*2 AS d LIMIT 0 1 FILTER @d>5"), &docs, 2)
            .unwrap_or_else(|e| panic!("{e:?}"));
        assert!(outcome.rows.is_empty() && outcome.warnings.is_empty());
        assert_eq!(
            outcome.totals,
            Totals::Read {
                at: Vec::new(),
                end: 1
            }
        );
        // A group after the full page never sees the row: it groups the page.
        let grouped = stage(&plan("APPLY @m*2 AS d LIMIT 0 1 GROUPBY 1 @n"), &docs, 2)
            .unwrap_or_else(|e| panic!("{e:?}"));
        assert_eq!(grouped.rows.len(), 1);
        // A page that does not fill before the row still fails the group.
        assert!(stage(&plan("APPLY @m*2 AS d LIMIT 0 2 GROUPBY 1 @n"), &docs, 2).is_err());
        // A page the readable rows do not fill still ends at the row Redis could not read.
        for steps in ["APPLY @m*2 AS d LIMIT 0 2", "APPLY @m*2 AS d LIMIT 1 1"] {
            let outcome = stage(&plan(steps), &docs, 2).unwrap_or_else(|e| panic!("{e:?}"));
            assert_eq!(outcome.warnings.len(), 1, "{steps}");
            assert!(
                matches!(outcome.totals, Totals::Read { end: 2, .. }),
                "{steps}: {:?}",
                outcome.totals
            );
        }
    }
}
