//! Aggregations: `group_by` with Redis's reducers, then `sort_by`, `limit`,
//! `apply`, `filter` and further `group_by` steps, mapped onto Rations' grouped queries.
//!
//! An [`Aggregation`] is the pipeline as read; [`group_rows`] and [`run_steps`] run what comes
//! after the query on the rows. The server merges the partitions' partial groups, so each group
//! is counted over the whole cluster.
//!
//! ```
//! use rations::aggregate::{run_steps, Step};
//! use rations::expr::{Expr, Val};
//! use rations::query::Order;
//!
//! let steps = [
//!     Step::Apply { expr: Expr::parse(b"@n*2").unwrap(), name: "twice".to_owned() },
//!     Step::Sort { keys: vec![("twice".to_owned(), Order::Desc)], max: None },
//! ];
//!
//! // The groups the query gave; the steps after the grouping run on them.
//! let group = |cat: &str, n: f64| vec![("cat".to_owned(), Val::Text(cat.into())), ("n".to_owned(), Val::Num(n))];
//! let (total, rows) = run_steps(&steps, 2, vec![group("a", 1.0), group("b", 3.0)]).unwrap();
//! assert_eq!(total, 2);
//! assert_eq!(rows[0][0].1, Val::Text("b".into()));
//! assert_eq!(rows[0][2], ("twice".to_owned(), Val::Num(6.0)));
//! ```

pub mod cursor;
pub mod cursors;
pub mod documents;

use crate::collection::Collection;
use crate::deadline::{self, Deadline};
use crate::expr::{self, Expr, Val};
use crate::index::{IndexDef, Kind};
use crate::query::group::{Aggregate, Fraction, GroupKey, Reducer};
use crate::query::{Order, Query, QueryResult};
use crate::querystring::{attribute, parse_query_in_fields, Proximity};
use crate::schema::TagOptions;
use crate::search::{self, parse_params, Params};
use crate::{Error, Result};

fn syntax(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}

fn unsupported(what: &str) -> Error {
    Error::Unsupported(what.to_owned())
}

fn upper(arg: &[u8]) -> String {
    String::from_utf8_lossy(arg).to_ascii_uppercase()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Function {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    CountDistinct,
    CountDistinctish,
    StdDev,
    Quantile,
    ToList,
    FirstValue,
    RandomSample,
}

impl Function {
    fn name(self) -> &'static str {
        match self {
            Function::Count => "count",
            Function::Sum => "sum",
            Function::Avg => "avg",
            Function::Min => "min",
            Function::Max => "max",
            Function::CountDistinct => "count_distinct",
            Function::CountDistinctish => "count_distinctish",
            Function::StdDev => "stddev",
            Function::Quantile => "quantile",
            Function::ToList => "tolist",
            Function::FirstValue => "first_value",
            Function::RandomSample => "random_sample",
        }
    }
}

/// A step after the first `group_by`, run on the rows of the step before it (T086).
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// `group_by`: groups the rows by these names.
    Group {
        /// The names the rows are grouped by.
        fields: Vec<String>,
        /// The reducers, over each group's rows.
        reducers: Vec<RowReducer>,
    },
    /// `sort_by`, with the most rows to keep if one is given.
    Sort {
        /// The names sorted by, and their order.
        keys: Vec<(String, Order)>,
        /// The most rows kept.
        max: Option<usize>,
    },
    /// `limit`.
    Limit {
        /// Rows skipped.
        offset: usize,
        /// Rows kept.
        count: usize,
    },
    /// `apply` (T088): sets `name` on every row.
    Apply {
        /// The expression.
        expr: Expr,
        /// The name it is stored under.
        name: String,
    },
    /// `filter` (T088): keeps the rows for which it is true.
    Filter {
        /// The condition.
        expr: Expr,
    },
    /// `load`, `load_as` or `load_all` (T093): document fields into the rows, by the hash
    /// field each reads (`__key` for the key) and the name it is shown under.
    Load {
        /// The hash field each reads, and the name it is shown under.
        fields: Vec<(String, String)>,
        /// `load_all`: every field of the hash.
        all: bool,
    },
}

/// A reducer of a later `group_by`, over the values of the rows it groups.
#[derive(Debug, Clone, PartialEq)]
pub struct RowReducer {
    function: Function,
    /// The name the reducer reads (`None` for `COUNT`).
    pub field: Option<String>,
    /// What else the function takes.
    pub extra: Extra,
    /// The name it is shown under.
    pub name: String,
}

/// The arguments a reducer takes beyond its field (T087).
#[derive(Debug, Clone, PartialEq)]
pub enum Extra {
    /// Nothing else.
    None,
    /// `QUANTILE`'s fraction.
    Quantile(f64),
    /// The field `FIRST_VALUE` sorts by, and the order.
    By(String, Order),
    /// `RANDOM_SAMPLE`'s size.
    Size(usize),
}

/// One reducer as written: the function, its field and other arguments, the name
/// it is shown under and where the next argument is.
pub(crate) struct Clause {
    function: Function,
    pub(crate) field: Option<String>,
    pub(crate) extra: Extra,
    pub(crate) name: String,
    pub(crate) next: usize,
}

/// The largest sample `RANDOM_SAMPLE` takes, as in Redis.
const MAX_SAMPLE: usize = 1000;

/// One reducer as parsed.
struct Spec {
    /// Redis's name for it when no alias is given.
    default: String,
    function: Function,
    alias: Option<String>,
    reducer: Reducer,
    /// How the pod lower-cases the values it returns, as Redis reads them (T105).
    fold: Option<Fold>,
}

/// How Redis keeps a `sortable` value in its sort vector, lower-cased: a tag as its options
/// fold it, a text in Unicode lower case.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Fold {
    Tag(TagOptions),
    Text,
}

impl Fold {
    fn apply(&self, value: &[u8]) -> Vec<u8> {
        match self {
            Fold::Tag(options) => options.fold(value),
            Fold::Text => String::from_utf8_lossy(value).to_lowercase().into_bytes(),
        }
    }
}

/// A parsed aggregation.
#[derive(Debug)]
pub struct Aggregation {
    /// The query every partition runs and the merge applies.
    pub query: Query,
    /// The group-by fields: the name shown, and whether the values are numbers.
    groups: Vec<(String, bool)>,
    /// The reducers: the name shown and the function.
    reducers: Vec<(String, Function)>,
    /// Per reducer: how the pod lower-cases the values it returns (T105).
    folds: Vec<Option<Fold>>,
    /// The steps after the first `group_by` that run here, on the merged groups, in order
    /// (T086); empty when the query itself sorts and pages the groups.
    pub later: Vec<Step>,
    /// With no `group_by`, or steps before it (T093): the documents' stage, run here on rows
    /// fetched from every partition; `query`, `groups` and `reducers` are then unused.
    pub documents: Option<documents::Plan>,
    /// The options of the cursor, if one was asked for (T111): the reply comes in batches.
    pub cursor: Option<cursor::Options>,
}

fn bad(step: &str, why: &str) -> Error {
    syntax(format!("Bad arguments for {step}: {why}"))
}

/// The property `add_scores` adds to each document (T177).
pub const SCORE: &str = "__score";

/// The groups a `sort_by` without a `limit` returns, as in Redis.
const DEFAULT_SORTED_PAGE: usize = 10;

const MISSING_ARGUMENT: &str = "Expected an argument, but none provided";

/// Steps and options of a Redis aggregation that Rations does not have.
const UNSUPPORTED: &[&str] = &["LOADALL", "FORMAT", "WITHCOUNT", "WITHOUTCOUNT"];

/// The count argument at `at` of a step, with Redis's errors.
fn count(args: &[Vec<u8>], at: usize, step: &str) -> Result<usize> {
    let arg = args.get(at).ok_or_else(|| bad(step, MISSING_ARGUMENT))?;
    let n: i64 = std::str::from_utf8(arg)
        .ok()
        .and_then(|t| t.parse().ok())
        .ok_or_else(|| bad(step, "Could not convert argument to expected type"))?;
    usize::try_from(n).map_err(|_| bad(step, "Value is outside acceptable bounds"))
}

/// The property a `@name` argument names, without the `@`.
fn property<'a>(arg: &'a [u8], step: &str) -> Result<std::borrow::Cow<'a, str>> {
    let text = String::from_utf8_lossy(arg);
    match text.strip_prefix('@') {
        Some(_) => Ok(std::borrow::Cow::Owned(text[1..].to_owned())),
        None => Err(bad(
            step,
            &format!("Unknown property `{text}`. Did you mean `@{text}`?"),
        )),
    }
}

/// The property a reducer argument names: Redis takes it with or without the `@`.
pub(crate) fn reducer_property(arg: &[u8]) -> String {
    let text = String::from_utf8_lossy(arg);
    text.strip_prefix('@').unwrap_or(&text).to_owned()
}

/// Parses the words of an aggregation (`args` is the whole message of the wire) against the
/// index's definition.
pub(crate) fn parse(def: &IndexDef, args: &[Vec<u8>]) -> Result<Aggregation> {
    if args.len() < 3 {
        return Err(invalid(
            "wrong number of arguments for 'FT.AGGREGATE' command",
        ));
    }
    let mut groups: Option<Vec<(String, String, bool)>> = None;
    let mut reducers: Vec<Spec> = Vec::new();
    // Redis runs the steps in order, each on the rows of the one before. The first GROUPBY
    // is the grouped query every partition runs; the steps after it are kept in order.
    let mut steps: Vec<Step> = Vec::new();
    let mut dialect = 1u8;
    // `VERBATIM`: a word is looked for as written, not also under its stem (T164).
    let mut verbatim = false;
    // `ADDSCORES`: each document's score is the property `__score` (T177).
    let mut addscores = false;
    // `INFIELDS`: the fields the words of the query are found in, and the option as given, for
    // the documents' fetch.
    let mut in_fields: Option<Vec<String>> = None;
    let mut in_fields_args: Vec<Vec<u8>> = Vec::new();
    let mut params: Option<Params> = None;
    // The raw `PARAMS …` arguments, for the documents' fetch.
    let mut params_args: Vec<Vec<u8>> = Vec::new();
    // Whether the first step is not a GROUPBY: then every step runs on documents' rows here.
    let mut documents = false;
    let mut cursor: Option<cursor::Options> = None;
    let mut i = 3;
    while i < args.len() {
        let option = upper(&args[i]);
        let position = i - 2;
        match option.as_str() {
            "GROUPBY" if groups.is_some() || documents => {
                let n = count(args, i + 1, "GROUPBY")?;
                let names = i
                    .checked_add(2)
                    .and_then(|from| Some(from..from.checked_add(n)?))
                    .and_then(|range| args.get(range))
                    .ok_or_else(|| bad("GROUPBY", MISSING_ARGUMENT))?;
                let fields = names
                    .iter()
                    .map(|arg| property(arg, "GROUPBY").map(|p| p.into_owned()))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                i += 2 + n;
                let mut later = Vec::new();
                while args.get(i).is_some_and(|a| upper(a) == "REDUCE") {
                    let clause = reduce_clause(args, i)?;
                    i = clause.next;
                    later.push(RowReducer {
                        function: clause.function,
                        field: clause.field,
                        extra: clause.extra,
                        name: clause.name,
                    });
                }
                steps.push(Step::Group {
                    fields,
                    reducers: later,
                });
            }
            "GROUPBY" => {
                let n = count(args, i + 1, "GROUPBY")?;
                let names = i
                    .checked_add(2)
                    .and_then(|from| Some(from..from.checked_add(n)?))
                    .and_then(|range| args.get(range))
                    .ok_or_else(|| bad("GROUPBY", MISSING_ARGUMENT))?;
                let mut fields = Vec::new();
                for arg in names {
                    let shown = property(arg, "GROUPBY")?.into_owned();
                    let Some(attr) = attribute(def, &shown) else {
                        // A NOINDEX field is in the schema but cannot be grouped by.
                        return Err(if def.attributes.iter().any(|a| a.alias == shown) {
                            unsupported("grouping by a `no_index` field")
                        } else {
                            def.not_one_field(&shown)
                                .unwrap_or_else(|| syntax(format!("No such property `{shown}`")))
                        });
                    };
                    fields.push((shown, attr.identifier.clone(), attr.kind == Kind::Numeric));
                }
                i += 2 + n;
                let mut clauses = Vec::new();
                let mut specs = Vec::new();
                while args.get(i).is_some_and(|a| upper(a) == "REDUCE") {
                    let clause = reduce_clause(args, i)?;
                    i = clause.next;
                    specs.push(spec(def, &clause)?);
                    clauses.push(clause);
                }
                if reads_folded(def, &fields, &clauses) {
                    // Redis reads these values lower-cased from its sort vector, which the
                    // grouped query does not: the documents' stage here does (T104).
                    documents = true;
                    steps.push(Step::Group {
                        fields: fields.into_iter().map(|(shown, _, _)| shown).collect(),
                        reducers: clauses
                            .into_iter()
                            .map(|clause| RowReducer {
                                function: clause.function,
                                field: clause.field,
                                extra: clause.extra,
                                name: clause.name,
                            })
                            .collect(),
                    });
                } else {
                    groups = Some(fields);
                    reducers.extend(specs);
                }
            }
            "APPLY" | "FILTER" => {
                documents |= groups.is_none();
                let source = args
                    .get(i + 1)
                    .ok_or_else(|| bad("APPLY/FILTER", MISSING_ARGUMENT))?;
                let has_languages = |name: &str| def.has_versions(name);
                let expr =
                    Expr::parse_with_languages(source, &has_languages).map_err(|e| match e {
                        expr::ParseError::Syntax(e) => syntax(e),
                        expr::ParseError::Limit(e) => invalid(e),
                    })?;
                i += 2;
                if option == "FILTER" {
                    steps.push(Step::Filter { expr });
                    continue;
                }
                // Without `AS`, Redis names the value after the expression as written.
                let mut name = String::from_utf8_lossy(source).into_owned();
                if args.get(i).is_some_and(|a| upper(a) == "AS") {
                    let given = args.get(i + 1).ok_or_else(|| syntax("AS needs argument"))?;
                    name = String::from_utf8_lossy(given).into_owned();
                    i += 2;
                }
                steps.push(Step::Apply { expr, name });
            }
            "LOAD" if groups.is_some() || steps.iter().any(|s| matches!(s, Step::Group { .. })) => {
                return Err(syntax("load cannot be applied after group_by"));
            }
            "LOAD" => {
                documents = true;
                let what = args
                    .get(i + 1)
                    .ok_or_else(|| bad("LOAD", MISSING_ARGUMENT))?;
                if what.as_slice() == b"*" {
                    steps.push(Step::Load {
                        fields: Vec::new(),
                        all: true,
                    });
                    i += 2;
                    continue;
                }
                let n: usize = std::str::from_utf8(what)
                    .ok()
                    .and_then(|t| t.parse().ok())
                    .ok_or_else(|| bad("LOAD", "Expected number of fields or `*`"))?;
                let items = args
                    .get(i + 2..i + 2 + n)
                    .ok_or_else(|| bad("LOAD", MISSING_ARGUMENT))?;
                let mut fields: Vec<(String, String)> = Vec::new();
                let mut k = 0;
                while k < items.len() {
                    let source = reducer_property(&items[k]);
                    // One name of a row holds one value, not those of all the languages.
                    if !def.versions(&source).is_empty() {
                        if let Some(error) = def.not_one_field(&source) {
                            return Err(error);
                        }
                    }
                    k += 1;
                    let mut shown = source.clone();
                    if items.get(k).is_some_and(|a| upper(a) == "AS") {
                        if let Some(alias) = items.get(k + 1) {
                            shown = String::from_utf8_lossy(alias).into_owned();
                        }
                        k += 2;
                    }
                    if !fields.iter().any(|(_, s)| *s == shown) {
                        fields.push((source, shown));
                    }
                }
                steps.push(Step::Load { fields, all: false });
                i += 2 + n;
            }
            "REDUCE" => {
                return Err(syntax(
                    "REDUCE must follow GROUPBY: Rations has one GROUPBY step",
                ));
            }
            "SORTBY" => {
                documents |= groups.is_none();
                // One sort per stage: a second SORTBY needs a GROUPBY between them.
                let stage = steps
                    .iter()
                    .rev()
                    .take_while(|s| !matches!(s, Step::Group { .. }));
                if stage.clone().any(|s| matches!(s, Step::Sort { .. })) {
                    return Err(syntax(
                        "Multiple sort_by steps are not allowed. Sort multiple fields in a single step",
                    ));
                }
                let n = count(args, i + 1, "SORTBY")?;
                let tokens = i
                    .checked_add(2)
                    .and_then(|from| Some(from..from.checked_add(n)?))
                    .and_then(|range| args.get(range))
                    .ok_or_else(|| bad("SORTBY", MISSING_ARGUMENT))?;
                let mut t = 0;
                let mut keys = Vec::new();
                while t < tokens.len() {
                    let name = property(&tokens[t], "SORTBY")?.into_owned();
                    t += 1;
                    let order = match tokens.get(t).map(|a| upper(a)).as_deref() {
                        Some("ASC") => {
                            t += 1;
                            Order::Asc
                        }
                        Some("DESC") => {
                            t += 1;
                            Order::Desc
                        }
                        _ => Order::Asc,
                    };
                    keys.push((name, order));
                }
                i += 2 + n;
                let mut max = None;
                if args.get(i).is_some_and(|a| upper(a) == "MAX") {
                    let value = args
                        .get(i + 1)
                        .ok_or_else(|| bad("MAX", MISSING_ARGUMENT))?;
                    let value: i64 = std::str::from_utf8(value)
                        .ok()
                        .and_then(|t| t.parse().ok())
                        .ok_or_else(|| {
                            bad("sort_by max", "Could not convert argument to expected type")
                        })?;
                    let value = usize::try_from(value)
                        .map_err(|_| bad("sort_by max", "Value is outside acceptable bounds"))?;
                    // MAX 0 is no MAX: the default page.
                    max = (value > 0).then_some(value);
                    i += 2;
                }
                steps.push(Step::Sort { keys, max });
            }
            "LIMIT" => {
                documents |= groups.is_none();
                let (Some(from), Some(num)) = (args.get(i + 1), args.get(i + 2)) else {
                    return Err(syntax("LIMIT requires two arguments"));
                };
                let number = |arg: &Vec<u8>| {
                    std::str::from_utf8(arg)
                        .ok()
                        .and_then(|t| t.parse::<i64>().ok())
                        .and_then(|n| usize::try_from(n).ok())
                };
                let (Some(from), Some(num)) = (number(from), number(num)) else {
                    return Err(syntax(
                        "the offset and count of limit must be from 0 to 9223372036854775807",
                    ));
                };
                steps.push(Step::Limit {
                    offset: from,
                    count: num,
                });
                i += 3;
            }
            "TIMEOUT" => {
                search::check_timeout(args, i)?;
                i += 2;
            }
            "PARAMS" => {
                let (given, next) = parse_params(args, i, params.is_some())?;
                params = Some(given);
                params_args = args[i..next].to_vec();
                i = next;
            }
            "DIALECT" => {
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| syntax("Need an argument for DIALECT"))?;
                dialect = Some(value)
                    .and_then(|a| std::str::from_utf8(a).ok())
                    .and_then(|t| t.parse::<u8>().ok())
                    .filter(|d| (1..=4).contains(d))
                    .ok_or_else(|| syntax("dialect must be from 1 to 4"))?;
                i += 2;
            }
            // Redis takes these query options only before the first GROUPBY, APPLY, FILTER
            // or LOAD (after one: the unknown-argument error below). They change nothing in
            // Rations, which has no full-text scoring or stemming (T104); redis-py sends
            // `SCORER TFIDF` with every aggregation.
            "SCORER" | "VERBATIM" | "ADDSCORES" | "INFIELDS"
                if groups.is_none()
                    && steps
                        .iter()
                        .all(|s| matches!(s, Step::Sort { .. } | Step::Limit { .. })) =>
            {
                if option == "SCORER" {
                    search::check_scorer(args, i)?;
                    i += 2;
                } else if option == "INFIELDS" {
                    // A later one replaces it, as in a search.
                    let (fields, next) = search::parse_in_fields(def, args, i)?;
                    in_fields = fields;
                    in_fields_args = args[i..next].to_vec();
                    i = next;
                } else if option == "ADDSCORES" {
                    // The scores are of the documents, so the steps start on them.
                    addscores = true;
                    documents = true;
                    i += 1;
                } else {
                    verbatim = true;
                    i += 1;
                }
            }
            "VERBATIM" | "ADDSCORES" | "INFIELDS" => {
                let option = match option.as_str() {
                    "VERBATIM" => "verbatim",
                    "ADDSCORES" => "add_scores",
                    _ => "in_fields",
                };
                return Err(syntax(format!(
                    "{option} must come before the first group_by, apply, filter or load"
                )));
            }
            // Anywhere, and again: a later COUNT or MAXIDLE wins. They follow WITHCURSOR
            // directly; elsewhere they are unknown arguments, as in Redis.
            "WITHCURSOR" => {
                let options = cursor.get_or_insert_with(Default::default);
                i += 1;
                loop {
                    let name = args.get(i).map(|a| upper(a));
                    let step = match name.as_deref() {
                        Some(step @ ("COUNT" | "MAXIDLE")) => step,
                        _ => break,
                    };
                    let value = args.get(i + 1).ok_or_else(|| bad(step, MISSING_ARGUMENT))?;
                    let option = if step == "COUNT" {
                        "count"
                    } else {
                        "max_idle_ms"
                    };
                    let n = cursor::whole_number(value).map_err(|why| bad(option, why))?;
                    if step == "COUNT" {
                        options.count = Some(n);
                    } else {
                        options.max_idle = Some(n);
                    }
                    i += 2;
                }
            }
            "SUMMARIZE" | "HIGHLIGHT" => {
                let option = option.to_ascii_lowercase();
                return Err(invalid(format!(
                    "an aggregation cannot {option} text: use `search` with `{option}`"
                )));
            }
            other if UNSUPPORTED.contains(&other) => {
                return Err(unsupported(&format!("The option {other}")));
            }
            _ => {
                return Err(syntax(format!(
                    "Unknown argument `{}` at position {position} for <main>",
                    String::from_utf8_lossy(&args[i])
                )));
            }
        }
    }
    let Some(group_fields) = groups else {
        // No GROUPBY, or steps before it: the documents' stage (T093).
        // `__score` is the first name a row has, as Redis registers it first.
        let first = if addscores {
            vec![SCORE.to_owned()]
        } else {
            Vec::new()
        };
        let order = check_steps(Some(def), &steps, first)?;
        // The query must read, with Redis's errors, before anything is fetched.
        let filter = parse_query_in_fields(
            def,
            &args[2],
            dialect,
            params.as_deref().unwrap_or(&[]),
            false,
            verbatim,
            Proximity::default(),
            in_fields.as_deref(),
        )?;
        return Ok(Aggregation {
            query: Query::new(),
            groups: Vec::new(),
            reducers: Vec::new(),
            folds: Vec::new(),
            later: Vec::new(),
            documents: Some(
                documents::Plan::new(
                    def.clone(),
                    args[2].clone(),
                    params_args,
                    dialect,
                    steps,
                    order,
                    filter,
                )
                .with_verbatim(verbatim)
                .with_in_fields(in_fields_args)
                .with_scores(addscores),
            ),
            cursor,
        });
    };
    // Every name a row carries is its own, and a sort names one of them.
    let named: Vec<(String, Function)> = reducers
        .iter()
        .map(|r| {
            (
                r.alias.clone().unwrap_or_else(|| r.default.clone()),
                r.function,
            )
        })
        .collect();
    let mut seen: Vec<&str> = Vec::new();
    for name in group_fields
        .iter()
        .map(|(shown, _, _)| shown.as_str())
        .chain(named.iter().map(|(name, _)| name.as_str()))
    {
        if seen.contains(&name) {
            return Err(syntax(format!(
                "Property `{name}` specified more than once"
            )));
        }
        seen.push(name);
    }
    // Each step reads the names the one before it gives (Redis checks them up front).
    check_steps(None, &steps, seen.iter().map(|n| (*n).to_owned()).collect())?;
    // Redis's FT.AGGREGATE finds nothing for an empty parameter value, without an error.
    let filter = parse_query_in_fields(
        def,
        &args[2],
        dialect,
        params.as_deref().unwrap_or(&[]),
        false,
        verbatim,
        Proximity::default(),
        in_fields.as_deref(),
    )?;
    let folds: Vec<Option<Fold>> = reducers.iter().map(|r| r.fold.clone()).collect();
    let mut query = Query::new()
        .filter(filter)
        .group_by(group_fields.iter().map(|(_, id, _)| id.as_str()))
        .reduce(reducers.into_iter().map(|r| r.reducer));
    // A sort by a value folded here after the merge must run here too (T105).
    let sorts_folded = arrange(&steps).0.is_some_and(|keys| {
        keys.iter().any(|(name, _)| {
            named
                .iter()
                .zip(&folds)
                .any(|((shown, _), fold)| shown == name && fold.is_some())
        })
    });
    // When no other GROUPBY, APPLY or FILTER follows, the first stage's sort and page run in
    // the grouped query itself, so the partitions sort and page the groups; otherwise the
    // steps run here.
    if sorts_folded
        || steps.iter().any(|s| {
            matches!(
                s,
                Step::Group { .. } | Step::Apply { .. } | Step::Filter { .. }
            )
        })
    {
        return Ok(Aggregation {
            query,
            groups: group_fields
                .into_iter()
                .map(|(shown, _, numeric)| (shown, numeric))
                .collect(),
            reducers: named,
            folds,
            later: steps,
            documents: None,
            cursor,
        });
    }
    let (sort, page) = arrange(&steps);
    if let Some((offset, count)) = page {
        query = query.offset(offset).limit(count);
    }
    for (name, order) in sort.unwrap_or_default() {
        let key = if let Some((_, id, _)) = group_fields.iter().find(|(shown, _, _)| shown == name)
        {
            GroupKey::Field(id.clone())
        } else if let Some(at) = named.iter().position(|(shown, _)| shown == name) {
            GroupKey::Reducer(at)
        } else {
            return Err(syntax(format!(
                "Property `{name}` not loaded nor in schema"
            )));
        };
        query = query.sort_groups_by(key, *order);
    }
    Ok(Aggregation {
        query,
        groups: group_fields
            .into_iter()
            .map(|(shown, _, numeric)| (shown, numeric))
            .collect(),
        reducers: named,
        folds,
        later: Vec::new(),
        documents: None,
        cursor,
    })
}

/// Checks that each step reads names the steps before it give, with Redis's errors. With
/// `def`, the steps start on documents (T093): until the first `group_by` a step may also read
/// the index's fields themselves, which then join the rows; `apply` and `filter` only the
/// `sortable` ones, `sort_by`, `group_by` and the reducers any.
/// Returns the names the documents' stage registers, in order (Redis shows a row's names in
/// that order).
fn check_steps(
    def: Option<&IndexDef>,
    steps: &[Step],
    mut names: Vec<String>,
) -> Result<Vec<String>> {
    let mut registered: Option<Vec<String>> = None;
    let mut documents = def;
    // After `LOAD *` any hash field may be in the rows.
    let mut any_name = false;
    let schema = |documents: Option<&IndexDef>, name: &str, sortable_only: bool| {
        documents.is_some_and(|d| {
            d.attributes
                .iter()
                .any(|a| a.alias == name && (a.sortable || !sortable_only))
        })
    };
    // The error for the name of a field with languages, which is not one value of a row.
    let several =
        |documents: Option<&IndexDef>, name: &str| documents.and_then(|d| d.not_one_field(name));
    for (at, step) in steps.iter().enumerate() {
        // A stage sorts where its first `SORTBY` or `LIMIT` is written, so the names it sorts
        // by must exist there.
        if at == arrange_at(steps, at).unwrap_or(usize::MAX) {
            if let Some(keys) = stage_of(steps, at).iter().find_map(|s| match s {
                Step::Sort { keys, .. } => Some(keys),
                _ => None,
            }) {
                for (name, _) in keys {
                    if names.contains(name) {
                        continue;
                    }
                    if !schema(documents, name, false) && !any_name {
                        return Err(several(documents, name).unwrap_or_else(|| {
                            syntax(format!("Property `{name}` not loaded nor in schema"))
                        }));
                    }
                    names.push(name.clone());
                }
            }
        }
        match step {
            Step::Sort { .. } | Step::Limit { .. } => {}
            Step::Load { fields, all } => {
                any_name |= *all;
                for (_, shown) in fields {
                    if !names.contains(shown) {
                        names.push(shown.clone());
                    }
                }
            }
            Step::Apply { expr, .. } | Step::Filter { expr } => {
                for name in expr.properties() {
                    if !names.contains(&name) && schema(documents, &name, true) {
                        names.push(name);
                    }
                }
                // Also after `LOAD *`: a language the field does not have is a mistake, not a name
                // that some documents lack.
                if let Some(error) = documents.and_then(|def| {
                    expr.properties()
                        .iter()
                        .filter(|name| !names.contains(name))
                        .find_map(|name| def.undeclared_in_expression(name))
                }) {
                    return Err(error);
                }
                if !any_name {
                    expr.check(&names).map_err(|why| {
                        // A field with languages needs one of them by name.
                        expr.properties()
                            .iter()
                            .filter(|name| !names.contains(name))
                            .find_map(|name| several(documents, name))
                            .unwrap_or_else(|| syntax(why))
                    })?;
                }
                if let Step::Apply { name, .. } = step {
                    if !names.contains(name) {
                        names.push(name.clone());
                    }
                }
            }
            Step::Group { fields, reducers } => {
                if let Some(field) = fields
                    .iter()
                    .find(|f| !names.contains(f) && !schema(documents, f, false) && !any_name)
                {
                    return Err(several(documents, field)
                        .unwrap_or_else(|| syntax(format!("No such property `{field}`"))));
                }
                if let Some(field) = reducers
                    .iter()
                    .flat_map(|r| {
                        let by = match &r.extra {
                            Extra::By(by, _) => Some(by),
                            _ => None,
                        };
                        r.field.iter().chain(by)
                    })
                    .find(|f| !names.contains(f) && !schema(documents, f, false) && !any_name)
                {
                    return Err(several(documents, field).unwrap_or_else(|| {
                        syntax(format!(
                            "Property is not present in document or pipeline: `{field}`"
                        ))
                    }));
                }
                let mut next: Vec<String> = Vec::new();
                for name in fields.iter().chain(reducers.iter().map(|r| &r.name)) {
                    if next.contains(name) {
                        return Err(syntax(format!(
                            "Property `{name}` specified more than once"
                        )));
                    }
                    next.push(name.clone());
                }
                if registered.is_none() {
                    registered = Some(std::mem::take(&mut names));
                }
                names = next;
                documents = None;
                any_name = false;
            }
        }
    }
    Ok(registered.unwrap_or(names))
}

/// Reads the reducer whose words start at `i`, with Redis's errors.
pub(crate) fn reduce_clause(args: &[Vec<u8>], i: usize) -> Result<Clause> {
    let name = args
        .get(i + 1)
        .ok_or_else(|| bad("REDUCE", MISSING_ARGUMENT))?;
    let upper_name = upper(name);
    let n = count(args, i + 2, "REDUCE")?;
    let operands = i
        .checked_add(3)
        .and_then(|from| Some(from..from.checked_add(n)?))
        .and_then(|range| args.get(range))
        .ok_or_else(|| bad("REDUCE", MISSING_ARGUMENT))?;
    let mut next = i + 3 + n;
    let function = match upper_name.as_str() {
        "COUNT" => Function::Count,
        "SUM" => Function::Sum,
        "AVG" => Function::Avg,
        "MIN" => Function::Min,
        "MAX" => Function::Max,
        "COUNT_DISTINCT" => Function::CountDistinct,
        "COUNT_DISTINCTISH" => Function::CountDistinctish,
        "STDDEV" => Function::StdDev,
        "QUANTILE" => Function::Quantile,
        "TOLIST" => Function::ToList,
        "FIRST_VALUE" => Function::FirstValue,
        "RANDOM_SAMPLE" => Function::RandomSample,
        _ => {
            return Err(syntax(format!(
                "No such reducer: {}",
                String::from_utf8_lossy(name)
            )));
        }
    };
    let text = |arg: &Vec<u8>| String::from_utf8_lossy(arg).into_owned();
    let (field, extra) = match function {
        Function::Count => {
            if n != 0 {
                return Err(syntax("Count accepts 0 values only"));
            }
            (None, Extra::None)
        }
        _ if n == 0 => {
            return Err(syntax(format!("Missing arguments for {upper_name}")));
        }
        Function::Quantile => {
            let q = operands
                .get(1)
                .and_then(|q| std::str::from_utf8(q).ok()?.parse::<f64>().ok())
                .ok_or_else(|| bad("QUANTILE", "Could not convert argument to expected type"))?;
            if !(0.0..=1.0).contains(&q) {
                return Err(syntax("Percentage must be between 0.0 and 1.0"));
            }
            (Some(&operands[0]), Extra::Quantile(q))
        }
        Function::RandomSample => {
            let sample = "<sample size>";
            let size = operands
                .get(1)
                .ok_or_else(|| bad(sample, MISSING_ARGUMENT))?;
            let size: i64 = std::str::from_utf8(size)
                .ok()
                .and_then(|t| t.parse().ok())
                .ok_or_else(|| bad(sample, "Could not convert argument to expected type"))?;
            let size = usize::try_from(size)
                .map_err(|_| bad(sample, "Value is outside acceptable bounds"))?;
            if size > MAX_SAMPLE {
                return Err(syntax("Sample size too large"));
            }
            (Some(&operands[0]), Extra::Size(size))
        }
        Function::FirstValue => {
            let unknown = |at: usize| {
                syntax(format!(
                    "Unknown argument `{}` at position {at} for FIRST_VALUE",
                    text(&operands[at])
                ))
            };
            let extra = match operands.get(1) {
                None => Extra::None,
                Some(word) if upper(word) == "BY" => {
                    let by = operands
                        .get(2)
                        .ok_or_else(|| syntax("Missing arguments for FIRST_VALUE"))?;
                    let by = reducer_property(by);
                    let order = match operands.get(3).map(|a| upper(a)).as_deref() {
                        None | Some("ASC") => Order::Asc,
                        Some("DESC") => Order::Desc,
                        Some(_) => return Err(unknown(3)),
                    };
                    if operands.len() > 4 {
                        return Err(unknown(4));
                    }
                    Extra::By(by, order)
                }
                Some(_) => return Err(unknown(1)),
            };
            (Some(&operands[0]), extra)
        }
        // The other reducers read their first argument and ignore the rest, as Redis does.
        _ => (Some(&operands[0]), Extra::None),
    };
    let field = field.map(|arg| reducer_property(arg));
    // Redis names an unnamed reducer after its function and arguments, lower-cased.
    let default = format!(
        "__generated_alias{}{}",
        function.name(),
        operands
            .iter()
            .map(|a| {
                let a = text(a);
                a.strip_prefix('@').unwrap_or(&a).to_lowercase()
            })
            .collect::<Vec<_>>()
            .join(",")
    );
    let mut alias = None;
    if args.get(next).is_some_and(|a| upper(a) == "AS") {
        let given = args
            .get(next + 1)
            .ok_or_else(|| bad("AS", MISSING_ARGUMENT))?;
        alias = Some(String::from_utf8_lossy(given).into_owned());
        next += 2;
    }
    Ok(Clause {
        function,
        field,
        extra,
        name: alias.unwrap_or(default),
        next,
    })
}

/// How Redis reads a field lower-cased from its sort vector where Rations' grouped query
/// reads the stored value: a `sortable` text field, or a `sortable` tag (since T082)
/// that is neither `unf` nor `case_sensitive`. The grouped query already groups and sorts
/// such a tag by its folded value, and such a text field of an index created since T107,
/// which is a whole-value tag ([`Fold::Tag`]); only an older one is [`Fold::Text`].
fn fold_of(def: &IndexDef, shown: &str) -> Option<Fold> {
    let a = attribute(def, shown).filter(|a| a.sortable && !a.unf)?;
    match (a.kind, def.field_options(a)) {
        (_, Some(options)) => Some(Fold::Tag(options)),
        (Kind::Text, None) => Some(Fold::Text),
        _ => None,
    }
}

/// Whether a first `group_by` needs a value that Redis lower-cases and the grouped query
/// cannot give (T104): on a folded text field of an index created before T107, it groups
/// by it, counts its distinct values (`COUNT_DISTINCT`, `COUNT_DISTINCTISH`), or orders
/// `FIRST_VALUE` by it. The grouped query groups, orders and counts a folded tag (since T107,
/// also a new folded text field) by its folded value, and the values `TOLIST`,
/// `FIRST_VALUE` and `RANDOM_SAMPLE` return are folded here after the merge (T105).
fn reads_folded(def: &IndexDef, fields: &[(String, String, bool)], clauses: &[Clause]) -> bool {
    let text = |shown: &str| fold_of(def, shown) == Some(Fold::Text);
    let by_text = fields.iter().any(|(shown, _, _)| text(shown));
    let by_value = clauses.iter().any(|clause| {
        let counted = matches!(
            clause.function,
            Function::CountDistinct | Function::CountDistinctish
        ) && clause.field.as_deref().is_some_and(text);
        let order = matches!(&clause.extra, Extra::By(by, _) if text(by));
        counted || order
    });
    by_text || by_value
}

/// The reducer the grouped query runs for a reducer of the first `group_by`, over the
/// index's fields.
fn spec(def: &IndexDef, clause: &Clause) -> Result<Spec> {
    let indexed = |shown: &str| {
        attribute(def, shown)
            .map(|a| a.identifier.clone())
            .ok_or_else(|| {
                def.not_one_field(shown).unwrap_or_else(|| {
                    syntax(format!(
                        "Property is not present in document or pipeline: `{shown}`"
                    ))
                })
            })
    };
    let reducer = match &clause.field {
        None => Reducer::count(),
        Some(shown) => {
            let id = indexed(shown)?;
            match (clause.function, &clause.extra) {
                (Function::Sum, _) => Reducer::sum(id),
                (Function::Avg, _) => Reducer::avg(id),
                (Function::Min, _) => Reducer::min(id),
                (Function::Max, _) => Reducer::max(id),
                (Function::StdDev, _) => Reducer::stddev(id),
                // Exact, not approximate.
                (Function::CountDistinct | Function::CountDistinctish, _) => {
                    Reducer::count_distinct(id)
                }
                (Function::ToList, _) => Reducer::to_list(id),
                (Function::Quantile, Extra::Quantile(q)) => Reducer::quantile(
                    id,
                    Fraction::new(*q)
                        .map_err(|_| syntax("Percentage must be between 0.0 and 1.0"))?,
                ),
                (Function::FirstValue, Extra::By(by, order)) => {
                    Reducer::first_value(id, Some((indexed(by)?, *order)))
                }
                (Function::FirstValue, _) => Reducer::first_value(id, None),
                (Function::RandomSample, Extra::Size(size)) => Reducer::random_sample(id, *size),
                _ => Reducer::count(),
            }
        }
    };
    let returns_values = matches!(
        clause.function,
        Function::ToList | Function::FirstValue | Function::RandomSample
    );
    Ok(Spec {
        default: clause.name.clone(),
        function: clause.function,
        alias: None,
        reducer,
        fold: clause
            .field
            .as_deref()
            .filter(|_| returns_values)
            .and_then(|f| fold_of(def, f)),
    })
}

/// What an aggregation gives, before it is sent: its rows, how Redis counts their total,
/// and its warnings.
#[derive(Debug)]
pub struct Outcome {
    /// The rows.
    pub rows: Vec<Row>,
    /// How Redis counts them.
    pub totals: Totals,
    /// Why the rows ended early: the error of the row Redis could not read (T093). It
    /// is shown as a warning, also by a reply or a cursor's last batch that has no row.
    pub warnings: Vec<String>,
}

/// How Redis counts the total of an aggregation's reply.
#[derive(Debug, Clone, PartialEq)]
pub enum Totals {
    /// Groups, or documents once sorted: their number (a cursor shows it in its first batch,
    /// then 0).
    Whole(u64),
    /// Unsorted documents (T093), where Redis counts the documents it read: per row, how
    /// many it had read once it made the row (its document's position + 1), and how many
    /// when the rows ended (a full page, a row it could not read, or the last document).
    Read {
        /// Per row, how many documents had been read.
        at: Vec<u64>,
        /// How many when the rows ended.
        end: u64,
    },
}

/// A row: its names and values, in the order Redis shows them.
pub type Row = Vec<(String, Val)>;

/// The value of `name` in `row`: nil when the row has none.
pub fn get<'a>(row: &'a Row, name: &str) -> &'a Val {
    row.iter()
        .find(|(n, _)| n == name)
        .map_or(&Val::Nil, |(_, v)| v)
}

/// What a reducer shows for a group in which no record has its field, as Redis does.
fn empty(function: Function) -> Val {
    match function {
        Function::Min => Val::Num(f64::INFINITY),
        Function::Max => Val::Num(f64::NEG_INFINITY),
        Function::FirstValue => Val::Nil,
        Function::ToList | Function::RandomSample => Val::List(Vec::new()),
        Function::StdDev => Val::Num(0.0),
        _ => Val::Num(f64::NAN),
    }
}

/// The rows of the merged groups of the first `group_by`, one per group.
pub fn group_rows(result: &QueryResult, aggregation: &Aggregation) -> Vec<Row> {
    group_rows_until(result, aggregation, Deadline::default())
}

fn group_rows_until(
    result: &QueryResult,
    aggregation: &Aggregation,
    deadline: Deadline,
) -> Vec<Row> {
    deadline
        .walk(result.groups.iter())
        .map(|group| {
            let mut row: Row = Vec::new();
            for ((shown, numeric), value) in aggregation.groups.iter().zip(&group.values) {
                let value = match value {
                    None => Val::Nil,
                    Some(bytes) if *numeric => match std::str::from_utf8(bytes)
                        .ok()
                        .and_then(|t| t.parse::<f64>().ok())
                    {
                        Some(n) => Val::Num(n),
                        None => Val::Text(bytes.clone()),
                    },
                    Some(bytes) => Val::Text(bytes.clone()),
                };
                row.push((shown.clone(), value));
            }
            for (((shown, function), result), fold) in aggregation
                .reducers
                .iter()
                .zip(&group.reduced)
                .zip(&aggregation.folds)
            {
                let value = match (result, function, fold) {
                    (Aggregate::Count(n), _, _) => Val::Num(*n as f64),
                    (Aggregate::Number(n), _, _) => Val::Num(*n),
                    (Aggregate::Value(v), _, Some(fold)) => Val::Text(fold.apply(v)),
                    (Aggregate::Value(v), _, None) => Val::Text(v.clone()),
                    // TOLIST's distinct values stay distinct once folded (T105).
                    (Aggregate::List(items), Function::ToList, Some(fold)) => {
                        let folded: std::collections::BTreeSet<Vec<u8>> =
                            deadline.walk(items.iter()).map(|v| fold.apply(v)).collect();
                        Val::List(folded.into_iter().collect())
                    }
                    (Aggregate::List(items), _, Some(fold)) => {
                        Val::List(deadline.walk(items.iter()).map(|v| fold.apply(v)).collect())
                    }
                    (Aggregate::List(items), _, None) => {
                        Val::List(deadline.walk(items.iter()).cloned().collect())
                    }
                    (Aggregate::Null, function, _) => empty(*function),
                };
                row.push((shown.clone(), value));
            }
            row
        })
        .collect()
}

/// Orders two values for a sort: numbers by value before text by bytes; a `nan`, then a
/// missing value, come last whatever the direction, as in the grouped query.
fn compare(a: &Val, b: &Val, order: Order) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let directed = |o: Ordering| if order == Order::Desc { o.reverse() } else { o };
    // 0: a value, 1: nan, 2: missing; the rank does not follow the direction.
    let rank = |v: &Val| match v {
        Val::Nil => 2,
        Val::Num(n) if n.is_nan() => 1,
        _ => 0,
    };
    match rank(a).cmp(&rank(b)) {
        Ordering::Equal if rank(a) > 0 => return Ordering::Equal,
        Ordering::Equal => {}
        other => return other,
    }
    match (a, b) {
        (Val::Nil, _) | (_, Val::Nil) => Ordering::Equal,
        (Val::Num(x), Val::Num(y)) => directed(x.total_cmp(y)),
        (Val::Num(_), Val::Text(_)) => directed(Ordering::Less),
        (Val::Text(_), Val::Num(_)) => directed(Ordering::Greater),
        (Val::Text(x), Val::Text(y)) => directed(x.cmp(y)),
        // Lists sort after single values and between themselves by their items.
        (Val::List(x), Val::List(y)) => directed(x.cmp(y)),
        (Val::List(_), _) => Ordering::Greater,
        (_, Val::List(_)) => Ordering::Less,
    }
}

/// The value a later reducer computes over the rows of one group, as the grouped query
/// computes it over records: numbers are the values that read as numbers (the others are
/// skipped), and the stored values are the values' bytes.
fn reduce_rows(reducer: &RowReducer, rows: &[&Row], deadline: Deadline) -> Result<Val> {
    deadline.check()?;
    let field = reducer.field.as_deref().unwrap_or("");
    let numbers = || {
        deadline
            .walk(rows.iter())
            .filter_map(|row| get(row, field).number())
    };
    let values = || {
        deadline
            .walk(rows.iter())
            .filter_map(|row| get(row, field).bytes())
    };
    let nothing = || empty(reducer.function);
    let value = match reducer.function {
        Function::Count => Val::Num(rows.len() as f64),
        Function::Sum => {
            let mut seen = false;
            let sum = numbers().inspect(|_| seen = true).sum::<f64>();
            if seen {
                Val::Num(sum)
            } else {
                nothing()
            }
        }
        Function::Avg => {
            let (sum, n) = numbers().fold((0.0, 0u64), |(s, n), v| (s + v, n + 1));
            if n == 0 {
                nothing()
            } else {
                Val::Num(sum / n as f64)
            }
        }
        Function::Min => Val::Num(numbers().fold(f64::INFINITY, f64::min)),
        Function::Max => Val::Num(numbers().fold(f64::NEG_INFINITY, f64::max)),
        Function::StdDev => {
            let xs: Vec<f64> = numbers().collect();
            if xs.len() < 2 {
                deadline.check()?;
                return Ok(Val::Num(0.0));
            }
            let mean = deadline.walk(xs.iter()).sum::<f64>() / xs.len() as f64;
            let m2: f64 = deadline
                .walk(xs.iter())
                .map(|x| (x - mean) * (x - mean))
                .sum();
            Val::Num((m2 / (xs.len() - 1) as f64).sqrt())
        }
        Function::CountDistinct | Function::CountDistinctish => {
            Val::Num(values().collect::<std::collections::BTreeSet<_>>().len() as f64)
        }
        Function::ToList => Val::List(
            values()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect(),
        ),
        Function::Quantile => {
            let mut xs: Vec<f64> = numbers().collect();
            if xs.is_empty() {
                deadline.check()?;
                return Ok(nothing());
            }
            deadline::sort(&mut xs, usize::MAX, f64::total_cmp, deadline, true)?;
            let q = match reducer.extra {
                Extra::Quantile(q) => q,
                _ => 0.5,
            };
            let rank = (q * xs.len() as f64).ceil() as usize;
            Val::Num(xs[rank.clamp(1, xs.len()) - 1])
        }
        Function::FirstValue => {
            // The row with the smallest (or largest) BY value, rows without it last; ties and
            // no BY keep the first row.
            let by = match &reducer.extra {
                Extra::By(by, order) => Some((by.as_str(), *order)),
                _ => None,
            };
            let best = deadline
                .walk(rows.iter())
                .enumerate()
                .min_by(|(ia, a), (ib, b)| {
                    let by_order = by.map_or(std::cmp::Ordering::Equal, |(by, order)| {
                        compare(get(a, by), get(b, by), order)
                    });
                    by_order.then(ia.cmp(ib))
                });
            best.map_or(Val::Nil, |(_, row)| get(row, field).clone())
        }
        Function::RandomSample => {
            let size = match reducer.extra {
                Extra::Size(size) => size,
                _ => 0,
            };
            // Every value has the same chance: a shuffle's first `size` values.
            let mut all: Vec<Vec<u8>> = values().collect();
            let mut out = Vec::new();
            while out.len() < size && !all.is_empty() {
                deadline.at(out.len())?;
                let at = random_index(all.len());
                out.push(all.swap_remove(at));
            }
            Val::List(out)
        }
    };
    deadline.check()?;
    Ok(value)
}

/// A random index below `n` (n > 0).
fn random_index(n: usize) -> usize {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_usize(n);
    usize::try_from(h.finish() % n as u64).unwrap_or(0)
}

/// The grouped query's order of group values: missing first, then numbers by value, then
/// text by bytes.
pub fn ascending(a: &Val, b: &Val) -> std::cmp::Ordering {
    let rank = |v: &Val| match v {
        Val::Nil => 0,
        Val::Num(_) => 1,
        Val::Text(_) => 2,
        Val::List(_) => 3,
    };
    match (a, b) {
        (Val::Num(x), Val::Num(y)) => x.total_cmp(y),
        (Val::Text(x), Val::Text(y)) => x.cmp(y),
        (Val::List(x), Val::List(y)) => x.cmp(y),
        _ => rank(a).cmp(&rank(b)),
    }
}

/// A group key: values that are equal as Redis groups them.
#[derive(Hash, PartialEq, Eq)]
enum Key {
    Nil,
    Num(u64),
    Text(Vec<u8>),
    List(Vec<Vec<u8>>),
}

fn key(value: &Val) -> Key {
    match value {
        Val::Nil => Key::Nil,
        // -0 groups with 0; every nan is one group.
        Val::Num(n) if *n == 0.0 => Key::Num(0f64.to_bits()),
        Val::Num(n) if n.is_nan() => Key::Num(f64::NAN.to_bits()),
        Val::Num(n) => Key::Num(n.to_bits()),
        Val::Text(t) => Key::Text(t.clone()),
        Val::List(items) => Key::List(items.clone()),
    }
}

/// How Redis arranges the rows of one stage (the steps between two `group_by`s): sorted by
/// its `sort_by`, whatever the order the steps are written in, then paged by the last
/// `limit` or row limit of the sort written; without either, a sorted stage keeps 10 rows (Redis's default
/// page) and an unsorted one keeps them all.
/// The names a stage sorts by, each with its direction.
pub type SortSpec = [(String, Order)];

/// A page of rows: how many to skip and how many to keep.
pub type Page = (usize, usize);

/// The sort and the page of a stage, where its first `sort_by` or `limit` is written.
pub fn arrange(stage: &[Step]) -> (Option<&SortSpec>, Option<Page>) {
    let mut sort = None;
    let mut page = None;
    for step in stage {
        match step {
            Step::Sort { keys, max } => {
                sort = Some(keys.as_slice());
                if let Some(max) = max {
                    page = Some((0, *max));
                }
            }
            Step::Limit { offset, count } => page = Some((*offset, *count)),
            Step::Group { .. } | Step::Apply { .. } | Step::Filter { .. } | Step::Load { .. } => {}
        }
    }
    if page.is_none() && sort.is_some() {
        page = Some((0, DEFAULT_SORTED_PAGE));
    }
    (sort, page)
}

/// Sorts and pages rows as [`arrange`] says.
pub fn arranged(rows: Vec<Row>, stage: &[Step]) -> Vec<Row> {
    arranged_by(rows, stage, |row| row)
}

/// [`arranged`] for items that each hold a row.
pub fn arranged_by<T>(items: Vec<T>, stage: &[Step], row: impl Fn(&T) -> &Row) -> Vec<T> {
    arranged_until(items, stage, row, Deadline::default()).unwrap_or_default()
}

fn arranged_until<T>(
    mut items: Vec<T>,
    stage: &[Step],
    row: impl Fn(&T) -> &Row,
    deadline: Deadline,
) -> Result<Vec<T>> {
    deadline.check()?;
    let (sort, page) = arrange(stage);
    if let Some(keys) = sort {
        deadline::sort(
            &mut items,
            usize::MAX,
            |a, b| {
                let (a, b) = (row(a), row(b));
                keys.iter()
                    .map(|(name, order)| compare(get(a, name), get(b, name), *order))
                    .find(|o| o.is_ne())
                    // Ties: ascending order of the row's values.
                    .or_else(|| {
                        a.iter()
                            .zip(b.iter())
                            .map(|((_, x), (_, y))| compare(x, y, Order::Asc))
                            .find(|o| o.is_ne())
                    })
                    .unwrap_or(std::cmp::Ordering::Equal)
            },
            deadline,
            true,
        )?;
    }
    Ok(match page {
        Some((offset, count)) => deadline
            .walk(items.into_iter().skip(offset).take(count))
            .collect(),
        None => items,
    })
}

/// The steps of the stage that step `at` belongs to: from the `group_by` before it (or the
/// start) to the next one.
fn stage_of(steps: &[Step], at: usize) -> &[Step] {
    let is_group = |s: &Step| matches!(s, Step::Group { .. });
    let from = steps[..at].iter().rposition(is_group).map_or(0, |g| g + 1);
    let to = steps[at..]
        .iter()
        .position(is_group)
        .map_or(steps.len(), |p| at + p);
    &steps[from..to]
}

/// Where the stage of step `at` sorts and pages its rows: at its first `sort_by` or `limit`, as
/// Redis does (the later ones of the stage join that one).
pub fn arrange_at(steps: &[Step], at: usize) -> Option<usize> {
    let is_group = |s: &Step| matches!(s, Step::Group { .. });
    let from = steps[..at].iter().rposition(is_group).map_or(0, |g| g + 1);
    steps[from..]
        .iter()
        .take_while(|s| !is_group(s))
        .position(|s| matches!(s, Step::Sort { .. } | Step::Limit { .. }))
        .map(|p| from + p)
}

/// Runs one stage's steps in order on its rows; the stage's sort and page run where its first
/// `sort_by` or `limit` is written.
fn run_stage(stage: &[Step], mut rows: Vec<Row>, deadline: Deadline) -> Result<Vec<Row>> {
    deadline.check()?;
    let arrange = stage
        .iter()
        .position(|s| matches!(s, Step::Sort { .. } | Step::Limit { .. }));
    for (at, step) in stage.iter().enumerate() {
        deadline.check()?;
        if Some(at) == arrange {
            rows = arranged_until(rows, stage, |row| row, deadline)?;
        }
        match step {
            Step::Apply { expr, name } => {
                for (i, row) in rows.iter_mut().enumerate() {
                    deadline.at(i)?;
                    let value = expr.eval(&|n| get(row, n)).map_err(syntax)?;
                    match row.iter_mut().find(|(n, _)| n == name) {
                        Some((_, slot)) => *slot = value,
                        None => row.push((name.clone(), value)),
                    }
                }
            }
            Step::Filter { expr } => {
                let mut kept = Vec::with_capacity(rows.len());
                for (i, row) in rows.into_iter().enumerate() {
                    deadline.at(i)?;
                    if expr::truthy(&expr.eval(&|n| get(&row, n)).map_err(syntax)?) {
                        kept.push(row);
                    }
                }
                rows = kept;
            }
            Step::Sort { .. } | Step::Limit { .. } | Step::Group { .. } | Step::Load { .. } => {}
        }
    }
    deadline.check()?;
    Ok(rows)
}

/// Runs the steps after the first `group_by` on its rows, stage by stage; returns the total
/// Redis reports (the rows of the last `group_by`) and the rows.
pub fn run_steps(steps: &[Step], total: u64, rows: Vec<Row>) -> Result<(u64, Vec<Row>)> {
    run_steps_until(steps, total, rows, Deadline::default())
}

pub(crate) fn run_steps_until(
    steps: &[Step],
    mut total: u64,
    mut rows: Vec<Row>,
    deadline: Deadline,
) -> Result<(u64, Vec<Row>)> {
    deadline.check()?;
    let mut stage: Vec<Step> = Vec::new();
    for step in steps {
        let Step::Group { fields, reducers } = step else {
            stage.push(step.clone());
            continue;
        };
        rows = run_stage(&stage, rows, deadline)?;
        stage.clear();
        let mut order: Vec<Vec<Key>> = Vec::new();
        let mut members: std::collections::HashMap<Vec<Key>, Vec<&Row>> =
            std::collections::HashMap::new();
        for (i, row) in rows.iter().enumerate() {
            deadline.at(i)?;
            let k: Vec<Key> = fields.iter().map(|f| key(get(row, f))).collect();
            // Groups come out in the order their first row came in.
            if !members.contains_key(&k) {
                order.push(fields.iter().map(|f| key(get(row, f))).collect());
            }
            members.entry(k).or_default().push(row);
        }
        let grouped: Vec<Row> = deadline
            .walk(order.iter())
            .map(|k| {
                let group = &members[k];
                let mut out: Row = fields
                    .iter()
                    .map(|f| (f.clone(), get(group[0], f).clone()))
                    .collect();
                for reducer in reducers {
                    out.push((reducer.name.clone(), reduce_rows(reducer, group, deadline)?));
                }
                Ok(out)
            })
            .collect::<Result<_>>()?;
        deadline.check()?;
        rows = grouped;
        total = rows.len() as u64;
    }
    Ok((total, run_stage(&stage, rows, deadline)?))
}

/// Runs an aggregation (`args` is the whole message of the wire) on the collection of its index:
/// the rows and how Redis counts them. A cursor is refused here: it keeps the rows
/// ([`cursors::Cursors`]), which `Rations::aggregate_cursor` does with the rows of this call.
pub(crate) fn execute(
    def: &IndexDef,
    collection: &Collection,
    args: &[Vec<u8>],
    deadline: Deadline,
) -> Result<Outcome> {
    let mut aggregation = parse(def, args)?;
    deadline.check()?;
    aggregation.query.deadline = deadline;
    if aggregation.cursor.is_some() {
        return Err(unsupported("WITHCURSOR in the library"));
    }
    run(collection, &aggregation)
}

/// Runs a parsed aggregation on the collection of its index (its cursor options, if it
/// has any, are for the caller).
pub fn run(collection: &Collection, aggregation: &Aggregation) -> Result<Outcome> {
    if let Some(plan) = &aggregation.documents {
        return documents::run_until(collection, plan, aggregation.query.deadline);
    }
    outcome_of(&collection.query(&aggregation.query)?, aggregation)
}

/// What the steps of `aggregation` make of the merged groups of its first `group_by`.
pub(crate) fn outcome_of(result: &QueryResult, aggregation: &Aggregation) -> Result<Outcome> {
    let deadline = aggregation.query.deadline;
    let rows = group_rows_until(result, aggregation, deadline);
    let (total, rows) = run_steps_until(&aggregation.later, result.total, rows, deadline)?;
    Ok(Outcome {
        rows,
        totals: Totals::Whole(total),
        warnings: Vec::new(),
    })
}

/// The part of `every_loop_looks_at_the_limit` for the private reducers and steps.
#[cfg(test)]
pub(crate) fn check_steps_look_at_the_limit() {
    let deadline = Deadline::expired();
    let row = |n: f64| -> Row { vec![("n".to_owned(), Val::Num(n))] };
    let rows = [row(1.0), row(2.0)];
    let borrowed: Vec<&Row> = rows.iter().collect();
    let reducer = |function, extra| RowReducer {
        function,
        field: Some("n".to_owned()),
        extra,
        name: "out".to_owned(),
    };
    for (function, extra) in [
        (Function::Count, Extra::None),
        (Function::StdDev, Extra::None),
        (Function::Quantile, Extra::Quantile(0.5)),
        (Function::ToList, Extra::None),
    ] {
        let result = reduce_rows(&reducer(function, extra), &borrowed, deadline);
        assert!(matches!(result, Err(Error::QueryTimeout(1))));
    }
    let expr = |source: &[u8]| Expr::parse(source).expect("a valid expression");
    let group = Step::Group {
        fields: vec!["n".to_owned()],
        reducers: vec![reducer(Function::Count, Extra::None)],
    };
    for step in [
        Step::Apply {
            expr: expr(b"@n*2"),
            name: "twice".to_owned(),
        },
        Step::Filter {
            expr: expr(b"@n>1"),
        },
        Step::Sort {
            keys: vec![("n".to_owned(), Order::Desc)],
            max: None,
        },
    ] {
        let result = run_stage(std::slice::from_ref(&step), rows.to_vec(), deadline);
        assert!(matches!(result, Err(Error::QueryTimeout(1))));
    }
    let result = run_steps_until(&[group], 2, rows.to_vec(), deadline);
    assert!(matches!(result, Err(Error::QueryTimeout(1))));
    documents::check_stage_looks_at_the_limit();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::{format_number, g};
    use crate::index;

    /// The steps' result, which must not be an error.
    fn ran(steps: &[Step], total: u64, rows: Vec<Row>) -> (u64, Vec<Row>) {
        run_steps(steps, total, rows).unwrap_or_else(|e| panic!("{e:?}"))
    }

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// An index whose text field is matched by its whole value, as before T161: the tests
    /// here are about what a word is not, and a word is refused there.
    fn def() -> IndexDef {
        let mut def = index::parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA cat TAG price NUMERIC SORTABLE rank AS r NUMERIC title TEXT note TAG NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        def.attributes.iter_mut().for_each(|a| a.words = false);
        def
    }

    fn aggregation(line: &str) -> Aggregation {
        parse(&def(), &args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"))
    }

    fn rejected(line: &str) -> String {
        match parse(&def(), &args(line)) {
            Err(Error::Syntax(text)) => text,
            // The server adds `ERR ` to every other error.
            Err(other) => format!("ERR {other}"),
            Ok(other) => panic!("{line}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn numbers_print_as_specified() {
        for (value, text) in [
            (0.0, "0"),
            (1.0, "1"),
            (107.0, "107"),
            (27.5, "27.5"),
            (-3.0, "-3"),
            (9.166_666_666_666_666, "9.16666666667"),
            (0.1 + 0.2, "0.3"),
            (123_456_789_012.0, "123456789012"),
            // Redis prints a whole number in full while it fits 64 bits (T088).
            (1_234_567_890_123.0, "1234567890123"),
            (1_234_567_890_123.5, "1.23456789012e+12"),
            (4_611_686_018_427_387_904.0, "4611686018427387904"),
            (9_223_372_036_854_775_808.0, "9.22337203685e+18"),
            (-9_223_372_036_854_775_808.0, "-9223372036854775808"),
            (-0.0, "0"),
            (-f64::NAN, "-nan"),
            (1e21, "1e+21"),
            (0.0001, "0.0001"),
            (0.000_012_345, "1.2345e-05"),
            (-2.5e-7, "-2.5e-07"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
            (f64::NAN, "nan"),
        ] {
            assert_eq!(format_number(value), text, "{value}");
        }
    }

    #[test]
    fn seventeen_digits_print_like_sort_keys() {
        for (value, text) in [
            (0.1, "0.10000000000000001"),
            (1e20, "1e+20"),
            (20.5, "20.5"),
            (-3.0, "-3"),
            (1.0, "1"),
        ] {
            assert_eq!(g(value, 17), text, "{value}");
        }
    }

    #[test]
    fn a_sorted_grouping_without_limit_returns_ten_groups_as_specified() {
        let sorted =
            aggregation("FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS n SORTBY 2 @n DESC");
        let explicit = aggregation(
            "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS n SORTBY 2 @n DESC LIMIT 0 10",
        );
        assert_eq!(
            format!("{:?}", sorted.query),
            format!("{:?}", explicit.query)
        );
        // An explicit LIMIT wins, and without SORTBY every group comes back.
        let wide = aggregation(
            "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS n SORTBY 2 @n DESC LIMIT 0 50",
        );
        assert_ne!(format!("{:?}", wide.query), format!("{:?}", explicit.query));
        let unsorted = aggregation("FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS n");
        let unlimited = Query::new()
            .filter(crate::query::filter::Filter::All)
            .group_by(["cat"])
            .reduce([Reducer::count()]);
        assert_eq!(format!("{:?}", unsorted.query), format!("{unlimited:?}"));
    }

    #[test]
    fn a_grouping_parses_to_a_grouped_query_with_spec_names() {
        let a = aggregation(
            "FT.AGGREGATE ix * GROUPBY 2 @cat @r REDUCE COUNT 0 REDUCE SUM 1 @price AS total REDUCE avg 1 @price SORTBY 4 @total DESC @cat ASC LIMIT 1 2",
        );
        assert_eq!(
            a.reducers,
            vec![
                ("__generated_aliascount".to_owned(), Function::Count),
                ("total".to_owned(), Function::Sum),
                ("__generated_aliasavgprice".to_owned(), Function::Avg),
            ]
        );
        assert_eq!(
            a.groups,
            vec![("cat".to_owned(), false), ("r".to_owned(), true)]
        );
        let expected = Query::new()
            .filter(crate::query::filter::Filter::All)
            .group_by(["cat", "rank"])
            .reduce([
                Reducer::count(),
                Reducer::sum("price"),
                Reducer::avg("price"),
            ])
            .offset(1)
            .limit(2)
            .sort_groups_by(GroupKey::Reducer(1), Order::Desc)
            .sort_groups_by(GroupKey::Field("cat".into()), Order::Asc);
        assert_eq!(format!("{:?}", a.query), format!("{expected:?}"));
        // GROUPBY 0 is one group of everything.
        let all = aggregation("FT.AGGREGATE ix * GROUPBY 0 REDUCE COUNT 0 AS n");
        assert!(all.groups.is_empty());
    }

    #[test]
    fn bad_commands_fail_with_spec_wording() {
        let cases = [
            (
                "FT.AGGREGATE ix",
                "ERR wrong number of arguments for 'FT.AGGREGATE' command",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @zz REDUCE COUNT 0",
                "No such property `zz`",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 cat REDUCE COUNT 0",
                "Bad arguments for GROUPBY: Unknown property `cat`. Did you mean `@cat`?",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 2 @cat",
                "Bad arguments for GROUPBY: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY x @cat",
                "Bad arguments for GROUPBY: Could not convert argument to expected type",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY",
                "Bad arguments for GROUPBY: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE SUM 1 @zz",
                "Property is not present in document or pipeline: `zz`",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE SUM 0",
                "Missing arguments for SUM",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 1 @price",
                "Count accepts 0 values only",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE FOO 1 @price",
                "No such reducer: FOO",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS",
                "Bad arguments for AS: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS cat",
                "Property `cat` specified more than once",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 REDUCE COUNT 0",
                "Property `__generated_aliascount` specified more than once",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 SORTBY 2 @zz ASC",
                "Property `zz` not loaded nor in schema",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 FOO",
                "Unknown argument `FOO` at position 7 for <main>",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 LIMIT 0",
                "LIMIT requires two arguments",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 LIMIT a 1",
                "the offset and count of limit must be from 0 to 9223372036854775807",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 DIALECT 9",
                "dialect must be from 1 to 4",
            ),
        ];
        for (line, text) in cases {
            assert_eq!(rejected(line), text, "{line}");
        }
    }

    #[test]
    fn what_rations_does_not_have_says_so() {
        for (line, what) in [
            ("FT.AGGREGATE ix * LOADALL", "The option LOADALL"),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @note REDUCE COUNT 0",
                "grouping by a `no_index` field",
            ),
        ] {
            assert_eq!(
                rejected(line),
                format!("ERR {what} is not supported by Rations"),
                "{line}"
            );
        }
        assert!(rejected("FT.AGGREGATE ix hello GROUPBY 0 REDUCE COUNT 0")
            .ends_with("is not supported by Rations"));
    }

    #[test]
    fn withcursor_takes_its_options_as_specified() {
        let options = |line: &str| aggregation(line).cursor;
        let cursor = |count, max_idle| Some(cursor::Options { count, max_idle });
        assert_eq!(options("FT.AGGREGATE ix *"), None);
        assert_eq!(options("FT.AGGREGATE ix * WITHCURSOR"), cursor(None, None));
        // Anywhere, again and again: a later COUNT wins, a bare WITHCURSOR keeps it.
        assert_eq!(
            options("FT.AGGREGATE ix * WITHCURSOR MAXIDLE 1000 COUNT 5 LOAD 1 @price"),
            cursor(Some(5), Some(1000))
        );
        assert_eq!(
            options("FT.AGGREGATE ix * WITHCURSOR COUNT 5 WITHCURSOR COUNT 7"),
            cursor(Some(7), None)
        );
        assert_eq!(
            options("FT.AGGREGATE ix * WITHCURSOR COUNT 5 GROUPBY 1 @cat WITHCURSOR"),
            cursor(Some(5), None)
        );
        assert_eq!(
            options("FT.AGGREGATE ix * WITHCURSOR COUNT 1e3 MAXIDLE 0x10"),
            cursor(Some(1000), Some(16))
        );
        for (line, error) in [
            (
                "FT.AGGREGATE ix * COUNT 5",
                "Unknown argument `COUNT` at position 1 for <main>",
            ),
            (
                "FT.AGGREGATE ix * WITHCURSOR SORTBY 2 @price ASC COUNT 5",
                "Unknown argument `COUNT` at position 6 for <main>",
            ),
            (
                "FT.AGGREGATE ix * WITHCURSOR COUNT",
                "Bad arguments for COUNT: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * WITHCURSOR MAXIDLE",
                "Bad arguments for MAXIDLE: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * WITHCURSOR COUNT 0",
                "Bad arguments for count: Value is outside acceptable bounds",
            ),
            (
                "FT.AGGREGATE ix * WITHCURSOR MAXIDLE 1.5",
                "Bad arguments for max_idle_ms: Could not convert argument to expected type",
            ),
        ] {
            assert_eq!(rejected(line), error, "{line}");
        }
    }

    #[test]
    fn scorer_and_verbatim_are_accepted_where_the_spec_takes_them() {
        // redis-py's AggregateRequest sends `SCORER TFIDF` with every aggregation (T104).
        for line in [
            "FT.AGGREGATE ix * SCORER TFIDF DIALECT 2 GROUPBY 1 @cat REDUCE COUNT 0 AS n",
            "FT.AGGREGATE ix * VERBATIM SCORER BM25 SCORER DISMAX GROUPBY 1 @cat",
            "FT.AGGREGATE ix * SORTBY 2 @price DESC LIMIT 0 1 SCORER BM25 VERBATIM",
        ] {
            assert!(parse(&def(), &args(line)).is_ok(), "{line}");
        }
        for (line, text) in [
            ("FT.AGGREGATE ix * SCORER bm25", "No such scorer bm25"),
            (
                "FT.AGGREGATE ix * SCORER",
                "Bad arguments for SCORER: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat SCORER BM25",
                "Unknown argument `SCORER` at position 4 for <main>",
            ),
            (
                "FT.AGGREGATE ix * LOAD 1 @title VERBATIM",
                "verbatim must come before the first group_by, apply, filter or load",
            ),
            (
                "FT.AGGREGATE ix * FILTER 1 SCORER BM25",
                "Unknown argument `SCORER` at position 3 for <main>",
            ),
        ] {
            assert_eq!(rejected(line), text, "{line}");
        }
    }

    #[test]
    fn addscores_starts_the_steps_on_documents_with_a_score_property() {
        // Taken where `SCORER` and `VERBATIM` are, whatever the first step is.
        for line in [
            "FT.AGGREGATE ix * ADDSCORES",
            "FT.AGGREGATE ix * ADDSCORES GROUPBY 1 @cat REDUCE SUM 1 @__score AS s",
            "FT.AGGREGATE ix * SCORER TFIDF ADDSCORES VERBATIM SORTBY 2 @__score DESC LIMIT 0 3",
            "FT.AGGREGATE ix * ADDSCORES ADDSCORES APPLY @__score*2 AS d",
        ] {
            let parsed = parse(&def(), &args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"));
            assert!(parsed.documents.is_some(), "{line}");
        }
        // The score is a name of the pipeline only with the option.
        assert_eq!(
            rejected("FT.AGGREGATE ix * SORTBY 2 @__score DESC"),
            "Property `__score` not loaded nor in schema"
        );
        for (line, text) in [
            (
                "FT.AGGREGATE ix * LOAD 1 @title ADDSCORES",
                "add_scores must come before the first group_by, apply, filter or load",
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @cat ADDSCORES",
                "add_scores must come before the first group_by, apply, filter or load",
            ),
        ] {
            assert_eq!(rejected(line), text, "{line}");
        }
    }

    #[test]
    fn summarize_and_highlight_are_refused_and_point_to_search() {
        for option in ["summarize", "highlight"] {
            let word = option.to_uppercase();
            for line in [
                format!("FT.AGGREGATE ix * {word}"),
                format!("FT.AGGREGATE ix * {word} FIELDS 1 title LOAD 1 @title"),
                format!("FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 {word}"),
            ] {
                match parse(&def(), &args(&line)) {
                    Err(Error::InvalidArgument(text)) => assert_eq!(
                        text,
                        format!(
                            "an aggregation cannot {option} text: use `search` with `{option}`"
                        )
                    ),
                    other => panic!("{line}: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn in_fields_is_read_as_in_a_search() {
        let mut def = def();
        def.attributes.iter_mut().for_each(|a| a.words = true);
        for rest in [
            "INFIELDS 1 title",
            "INFIELDS 2 cat nosuch",
            "INFIELDS 1 cat INFIELDS 1 title",
            "INFIELDS 0",
        ] {
            let search = search::parse(&def, &args(&format!("FT.SEARCH ix red {rest}")))
                .unwrap_or_else(|e| panic!("{rest}: {e:?}"));
            // On the grouped query, and in the fetch of the documents.
            let line = format!("FT.AGGREGATE ix red {rest} GROUPBY 1 @cat");
            let grouped = parse(&def, &args(&line)).unwrap_or_else(|e| panic!("{line}: {e:?}"));
            assert_eq!(grouped.query.filter, search.query.filter, "{line}");
            let line = format!("FT.AGGREGATE ix red {rest} LOAD 1 @title");
            let plan = parse(&def, &args(&line))
                .unwrap_or_else(|e| panic!("{line}: {e:?}"))
                .documents
                .unwrap_or_else(|| panic!("{line}: no documents' stage"));
            let fetch = search::parse_internal(&def, &plan.fetch())
                .unwrap_or_else(|e| panic!("{line}: {e:?}"));
            assert_eq!(fetch.query.filter, search.query.filter, "{line}");
        }
        for (line, text) in [
            (
                "FT.AGGREGATE ix * INFIELDS 2 title",
                "Bad arguments for INFIELDS: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * LOAD 1 @title INFIELDS 1 title",
                "in_fields must come before the first group_by, apply, filter or load",
            ),
        ] {
            assert_eq!(rejected(line), text, "{line}");
        }
    }

    #[test]
    fn values_lower_cases_are_folded_like_its_sort_vector() {
        let mut def = index::parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA t TEXT SORTABLE u TEXT SORTABLE UNF p TEXT g TAG SORTABLE c TAG CASESENSITIVE SORTABLE h TAG n NUMERIC SORTABLE",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        // Whole-value matching, as of T107 to T160 (a word `TEXT` is tested below).
        def.attributes.iter_mut().for_each(|a| a.words = false);
        let parsed =
            |line: &str| parse(&def, &args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"));
        // A sortable text field of an index created before T107 is plain text: what the
        // grouped query cannot give runs on documents (T104). Since T107 it is a whole-value
        // tag the grouped query groups, orders and counts by its folded value, as a tag.
        let mut legacy = def.clone();
        legacy.attributes[0].tokenized = false;
        for line in [
            "FT.AGGREGATE ix * GROUPBY 1 @t REDUCE COUNT 0 AS k",
            "FT.AGGREGATE ix * GROUPBY 1 @h REDUCE FIRST_VALUE 4 @n BY @t DESC AS k",
            "FT.AGGREGATE ix * GROUPBY 1 @h REDUCE COUNT_DISTINCTISH 1 @t AS k",
            "FT.AGGREGATE ix * GROUPBY 1 @h REDUCE COUNT_DISTINCT 1 @t AS k",
        ] {
            let on_legacy = parse(&legacy, &args(line)).unwrap_or_else(|e| panic!("{e:?}"));
            assert!(on_legacy.documents.is_some(), "{line}");
            assert!(parsed(line).documents.is_none(), "{line}");
        }
        let on_legacy = parse(
            &legacy,
            &args("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE TOLIST 1 @t AS k"),
        )
        .unwrap_or_else(|e| panic!("{e:?}"));
        assert_eq!(on_legacy.folds, vec![Some(Fold::Text)]);
        // The values TOLIST, FIRST_VALUE and RANDOM_SAMPLE return are folded after the merge
        // (T105); the grouped query already sorts a folded tag by its folded value.
        let t = Some(Fold::Tag(TagOptions {
            case_sensitive: true,
            fold_sort: true,
            whole: true,
            ..TagOptions::default()
        }));
        let g = Some(Fold::Tag(TagOptions {
            fold_sort: true,
            ..TagOptions::default()
        }));
        for (line, folds) in [
            ("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE COUNT_DISTINCT 1 @g AS k", vec![None]),
            ("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE TOLIST 1 @t AS k", vec![t.clone()]),
            ("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE TOLIST 1 @g AS k", vec![g.clone()]),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @h REDUCE RANDOM_SAMPLE 2 @g 3 AS k",
                vec![g.clone()],
            ),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @h REDUCE FIRST_VALUE 4 @t BY @g DESC AS k REDUCE COUNT 0 AS c",
                vec![t.clone(), None],
            ),
            ("FT.AGGREGATE ix * GROUPBY 1 @g REDUCE COUNT 0 AS k", vec![None]),
            ("FT.AGGREGATE ix * GROUPBY 1 @u REDUCE TOLIST 1 @p AS k", vec![None]),
            ("FT.AGGREGATE ix * GROUPBY 1 @c REDUCE TOLIST 1 @c AS k", vec![None]),
            ("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE TOLIST 1 @h AS k", vec![None]),
            ("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE MAX 1 @t AS k", vec![None]),
            (
                "FT.AGGREGATE ix * GROUPBY 1 @h REDUCE FIRST_VALUE 3 @n BY @u AS k",
                vec![None],
            ),
        ] {
            let a = parsed(line);
            assert!(a.documents.is_none(), "{line}");
            assert_eq!(a.folds, folds, "{line}");
            assert!(a.later.is_empty(), "{line}");
        }
        // A sort by a value folded here runs here, after the fold.
        let a =
            parsed("FT.AGGREGATE ix * GROUPBY 1 @h REDUCE FIRST_VALUE 1 @t AS k SORTBY 2 @k DESC");
        assert!(a.documents.is_none() && !a.later.is_empty());
        assert_eq!(
            Fold::Text.apply("The Ålamo".as_bytes()),
            "the ålamo".as_bytes()
        );
    }

    #[test]
    fn steps_before_groupby_or_none_work_on_documents() {
        for line in [
            "FT.AGGREGATE ix *",
            "FT.AGGREGATE ix * LOAD 1 @title",
            "FT.AGGREGATE ix * LOAD 3 @title AS t SORTBY 2 @t DESC",
            "FT.AGGREGATE ix * LOAD *",
            "FT.AGGREGATE ix * LOAD 1 @__key",
            "FT.AGGREGATE ix * APPLY @price*2 AS y",
            "FT.AGGREGATE ix * FILTER @price>1",
            "FT.AGGREGATE ix * LIMIT 0 5 GROUPBY 1 @cat REDUCE COUNT 0",
            "FT.AGGREGATE ix * SORTBY 2 @cat ASC GROUPBY 1 @cat REDUCE COUNT 0",
            "FT.AGGREGATE ix * SORTBY 2 @title ASC",
            "FT.AGGREGATE ix * LOAD 1 @extra GROUPBY 1 @extra REDUCE COUNT 0",
            "FT.AGGREGATE ix * LOAD * SORTBY 2 @anything ASC",
        ] {
            assert!(aggregation(line).documents.is_some(), "{line}");
        }
        assert!(
            aggregation("FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0")
                .documents
                .is_none()
        );
        for (line, text) in [
            (
                "FT.AGGREGATE ix * LOAD",
                "Bad arguments for LOAD: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * LOAD 2 @title",
                "Bad arguments for LOAD: Expected an argument, but none provided",
            ),
            (
                "FT.AGGREGATE ix * LOAD x @title",
                "Bad arguments for LOAD: Expected number of fields or `*`",
            ),
            (
                "FT.AGGREGATE ix * SORTBY 2 @extra ASC",
                "Property `extra` not loaded nor in schema",
            ),
            // Only SORTABLE fields can be read without a LOAD by an expression.
            (
                "FT.AGGREGATE ix * APPLY @title AS t",
                "Property `title` not loaded nor in pipeline",
            ),
            (
                "FT.AGGREGATE ix * FILTER @extra",
                "Property `extra` not loaded nor in pipeline",
            ),
            (
                "FT.AGGREGATE ix * FILTER 1 GROUPBY 1 @extra REDUCE COUNT 0",
                "No such property `extra`",
            ),
            (
                "FT.AGGREGATE ix * FILTER 1 GROUPBY 1 @cat REDUCE COUNT 0 LOAD 1 @title",
                "load cannot be applied after group_by",
            ),
        ] {
            assert_eq!(rejected(line), text, "{line}");
        }
    }

    #[test]
    fn later_steps_use_spec_errors() {
        let g = "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS k";
        for (rest, text) in [
            (
                "SORTBY 2 @k DESC LIMIT 0 2 SORTBY 2 @cat ASC",
                "Multiple sort_by steps are not allowed. Sort multiple fields in a single step",
            ),
            ("LOAD 1 @price", "load cannot be applied after group_by"),
            (
                "SORTBY 2 @price ASC",
                "Property `price` not loaded nor in schema",
            ),
            (
                "GROUPBY 1 @nope REDUCE COUNT 0 AS m",
                "No such property `nope`",
            ),
            (
                "GROUPBY 1 @k REDUCE SUM 1 @nope AS m",
                "Property is not present in document or pipeline: `nope`",
            ),
            (
                "GROUPBY 1 @k REDUCE COUNT 0 AS k",
                "Property `k` specified more than once",
            ),
            (
                "SORTBY 2 @k DESC MAX x",
                "Bad arguments for sort_by max: Could not convert argument to expected type",
            ),
            (
                "GROUPBY 1 @k SORTBY 2 @cat ASC",
                "Property `cat` not loaded nor in schema",
            ),
        ] {
            assert_eq!(rejected(&format!("{g} {rest}")), text, "{rest}");
        }
        // A SORTBY after another GROUPBY is a new stage.
        let ok = aggregation(&format!(
            "{g} SORTBY 2 @k DESC GROUPBY 1 @k REDUCE COUNT 0 AS m SORTBY 2 @m DESC"
        ));
        assert_eq!(ok.later.len(), 3);
        // A sort and a page right after the first GROUPBY stay in the grouped query.
        assert!(aggregation(&format!("{g} SORTBY 2 @k DESC MAX 3"))
            .later
            .is_empty());
        assert!(aggregation(&format!("{g} SORTBY 2 @k DESC LIMIT 1 2"))
            .later
            .is_empty());
        // Without a later GROUPBY the whole stage stays in the grouped query.
        assert!(
            aggregation(&format!("{g} LIMIT 0 3 LIMIT 0 1 SORTBY 2 @k ASC"))
                .later
                .is_empty()
        );
    }

    fn row(cat: Option<&str>, k: f64) -> Row {
        vec![
            (
                "cat".to_owned(),
                cat.map_or(Val::Nil, |c| Val::Text(c.as_bytes().to_vec())),
            ),
            ("k".to_owned(), Val::Num(k)),
        ]
    }

    /// The 13 groups by `@cat`, counted as `k`, on the data measured on Redis.
    fn groups() -> Vec<Row> {
        let mut rows: Vec<Row> = (0..9)
            .map(|i| {
                row(
                    Some(&format!("c{i}")),
                    if i == 0 || i == 8 { 166.0 } else { 167.0 },
                )
            })
            .collect();
        rows.extend([
            row(Some("red"), 3.0),
            row(Some("blue"), 2.0),
            row(Some("green"), 1.0),
            row(None, 1.0),
        ]);
        rows
    }

    fn steps(rest: &str) -> Vec<Step> {
        aggregation(&format!(
            "FT.AGGREGATE ix * GROUPBY 1 @cat REDUCE COUNT 0 AS k {rest}"
        ))
        .later
    }

    fn shown(rows: &[Row]) -> Vec<String> {
        rows.iter()
            .map(|r| {
                r.iter()
                    .map(|(n, v)| match v {
                        Val::Nil => format!("{n}=nil"),
                        Val::Num(x) => format!("{n}={}", format_number(*x)),
                        Val::Text(t) => format!("{n}={}", String::from_utf8_lossy(t)),
                        Val::List(items) => format!(
                            "{n}=[{}]",
                            items
                                .iter()
                                .map(|i| String::from_utf8_lossy(i).into_owned())
                                .collect::<Vec<_>>()
                                .join(",")
                        ),
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect()
    }

    #[test]
    fn later_steps_run_as_specified() {
        // The default page of an intermediate SORTBY: only the top 10 groups are regrouped.
        let (total, rows) = ran(
            &steps("SORTBY 2 @k DESC GROUPBY 1 @k REDUCE COUNT 0 AS m SORTBY 2 @k ASC"),
            13,
            groups(),
        );
        assert_eq!(
            (total, shown(&rows)),
            (
                3,
                vec!["k=3 m=1".into(), "k=166 m=2".into(), "k=167 m=7".into()]
            )
        );
        let (total, rows) = ran(
            &steps("SORTBY 2 @k DESC LIMIT 0 3 GROUPBY 1 @k REDUCE COUNT 0 AS m SORTBY 2 @k ASC"),
            13,
            groups(),
        );
        assert_eq!((total, shown(&rows)), (1, vec!["k=167 m=3".into()]));
        // Later reducers over numbers and over text (nan, inf, -inf, as Redis shows them).
        let (total, rows) = ran(
            &steps(
                "GROUPBY 0 REDUCE SUM 1 @k AS total REDUCE COUNT 0 AS groups REDUCE SUM 1 @cat AS s REDUCE MIN 1 @cat AS lo REDUCE MAX 1 @cat AS hi REDUCE AVG 1 @cat AS a",
            ),
            13,
            groups(),
        );
        assert_eq!(
            (total, shown(&rows)),
            (
                1,
                vec!["total=1508 groups=13 s=nan lo=inf hi=-inf a=nan".into()]
            )
        );
        // Every reducer over the counts, sorted by them.
        let (total, rows) = ran(
            &steps("GROUPBY 1 @k REDUCE SUM 1 @k AS s REDUCE AVG 1 @k AS a REDUCE MIN 1 @k AS lo REDUCE MAX 1 @k AS hi REDUCE COUNT 0 AS c SORTBY 2 @k ASC"),
            13,
            groups(),
        );
        assert_eq!(total, 5);
        assert_eq!(shown(&rows)[0], "k=1 s=2 a=1 lo=1 hi=1 c=2");
        assert_eq!(shown(&rows)[4], "k=167 s=1169 a=167 lo=167 hi=167 c=7");
        // Ties: ascending order of the row's values; the missing value last either way.
        // (A lone SORTBY after the first GROUPBY runs in the grouped query; here, by hand.)
        let sort = |name: &str, order: Order, max: Option<usize>| Step::Sort {
            keys: vec![(name.to_owned(), order)],
            max,
        };
        let (_, rows) = ran(&[sort("k", Order::Asc, Some(3))], 13, groups());
        assert_eq!(
            shown(&rows),
            ["cat=green k=1", "cat=nil k=1", "cat=blue k=2"]
        );
        let page = Step::Limit {
            offset: 11,
            count: 2,
        };
        let (_, rows) = ran(&[sort("cat", Order::Desc, None), page], 13, groups());
        assert_eq!(shown(&rows), ["cat=blue k=2", "cat=nil k=1"]);
        // Two LIMITs apply in turn; the total stays the groups of the last GROUPBY.
        let cat_sort = Step::Sort {
            keys: vec![("cat".to_owned(), Order::Asc)],
            max: None,
        };
        let pages = [
            Step::Limit {
                offset: 0,
                count: 5,
            },
            Step::Limit {
                offset: 1,
                count: 2,
            },
        ];
        let stage = [cat_sort, pages[0].clone(), pages[1].clone()];
        let (total, rows) = ran(&stage, 13, groups());
        assert_eq!(
            (total, shown(&rows)),
            (13, vec!["cat=c0 k=166".into(), "cat=c1 k=167".into()])
        );
    }

    #[test]
    fn a_stage_sorts_then_takes_its_last_page_as_specified() {
        let keys = vec![("k".to_owned(), Order::Desc)];
        let sort = |max| Step::Sort {
            keys: keys.clone(),
            max,
        };
        let limit = |offset, count| Step::Limit { offset, count };
        // Measured on Redis 8.2.3: the sort runs first wherever it is written, and the last
        // LIMIT or MAX is the page.
        assert_eq!(arrange(&[sort(None)]).1, Some((0, 10)));
        assert_eq!(
            arrange(&[sort(None), limit(0, 1), limit(2, 1)]).1,
            Some((2, 1))
        );
        assert_eq!(arrange(&[limit(1, 1), sort(None)]).1, Some((1, 1)));
        assert_eq!(arrange(&[limit(0, 2), sort(Some(3))]).1, Some((0, 3)));
        assert_eq!(arrange(&[sort(Some(1)), limit(0, 3)]).1, Some((0, 3)));
        assert_eq!(arrange(&[limit(0, 3), limit(0, 1)]), (None, Some((0, 1))));
        assert_eq!(arrange(&[]), (None, None));
    }

    #[test]
    fn nan_and_missing_values_sort_last_in_both_directions() {
        use std::cmp::Ordering::{Greater, Less};
        for order in [Order::Asc, Order::Desc] {
            assert_eq!(compare(&Val::Num(f64::NAN), &Val::Num(1.0), order), Greater);
            assert_eq!(compare(&Val::Nil, &Val::Num(f64::NAN), order), Greater);
            assert_eq!(compare(&Val::Text(b"a".to_vec()), &Val::Nil, order), Less);
        }
        assert_eq!(
            compare(&Val::Num(1.0), &Val::Num(2.0), Order::Desc),
            Greater
        );
    }
}
