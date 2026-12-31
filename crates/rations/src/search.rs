//! The options of a search: the words of the wire read into a
//! [`Search`], the library [`Query`] it runs and what to show of each document.
//!
//! The query string is read by [`crate::querystring`]; the options are `limit`, `sort_by`,
//! `return_fields`, `filters`, `text`, `should`, `filter`, `in_keys`, `in_fields`, `params`, `scorer`, `with_scores`,
//! `explain_score`, `with_sort_keys`, `summarize`, `highlight`, `slop`, `in_order`, `verbatim`,
//! `dialect`, `with_page_token`, `after` and `timeout_ms`.

use std::collections::HashSet;
use std::sync::Arc;

use crate::analyzer::{CompiledAnalyzer, Features, MAX_TEXT_LEN};
use crate::collection::Collection;
use crate::deadline::Deadline;
use crate::highlight::{self, Cut, Highlight};
use crate::index::{decode_analyzer, IndexDef, Kind};
use crate::query::filter::Filter;
use crate::query::parts::QueryParts;
use crate::query::{Order, Query, QueryResult, ScoreSpec};
use crate::querystring::{
    add_new, attribute, is_value_error, parse_query_marked, Conditions, FieldCondition,
    NumericFilter, Proximity, ReadQuery, TextCondition, TextRole, NOHL, NOOFFSETS,
};
use crate::schema::TagOptions;
use crate::score::{Explain, ScoreStats};
use crate::wire::{SHOULD_WORD, TEXT_WORD};
use crate::{Error, Result};

mod page_token;

pub use page_token::PageToken;
use page_token::PagedSearch;

fn syntax(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}

fn unsupported(what: &str) -> Error {
    Error::Unsupported(what.to_owned())
}

/// What a search returns for each document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Content {
    /// `no_content`, or `return_fields` with no field: keys only.
    Keys,
    /// Every field of the hash.
    All,
    /// `return_fields`: the name to answer under and the hash field it reads.
    Fields(Vec<(String, String)>),
}

/// A parsed search.
#[derive(Debug)]
pub struct Search {
    /// The query every partition runs and the merge applies.
    pub query: Query,
    /// What each document shows.
    pub content: Content,
    /// `with_scores` (and `explain_score`): the scores BM25STD gives on an index with a text
    /// field, else 1 for every document.
    pub scores: Scores,
    /// `with_sort_keys`: how to show each document's sort key.
    pub sort_keys: Option<SortKeys>,
    /// `summarize` and `highlight` (T168), with the fields that can be cut into fragments.
    pub highlight: Highlight,
    /// The fields a text may be cut from: their identifiers, and the options that say how.
    fragmentable: Vec<(String, TagOptions)>,
    /// The name of the index it is on.
    index: String,
    /// What the tokens of its pages belong to, if the search asks for them.
    paged: Option<PagedSearch>,
}

/// Whether a search scores its documents, and against which statistics (T176).
#[derive(Clone, Debug)]
pub enum Scoring {
    /// No scores: the documents of an aggregation, whose fetch keeps its order.
    Off,
    /// Scores on an index with a text field, when the search shows them or lists by them: from
    /// the statistics of this partition, or from the sum of every partition's if given.
    On(Option<Arc<ScoreStats>>),
}

impl Search {
    /// Whether the field shown under `name` is a text field that is matched by words, so that
    /// its value can be cut into fragments (T168): the name is the one `return_as` gave, or
    /// the hash field's.
    pub fn is_fragmentable(&self, name: &[u8]) -> bool {
        self.cut_of(name).is_some()
    }

    /// The text field shown under `name`, if it is one that is matched by words: its identifier
    /// and its options.
    fn cut_of(&self, name: &[u8]) -> Option<&(String, TagOptions)> {
        let read = match &self.content {
            Content::Fields(fields) => fields
                .iter()
                .find(|(shown, _)| shown.as_bytes() == name)
                .map(|(_, read)| read.as_str()),
            _ => std::str::from_utf8(name).ok(),
        };
        let read = read?;
        self.fragmentable.iter().find(|(id, _)| id == read)
    }
}

/// Whether, and how, a document's score comes back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scores {
    /// No score is shown.
    None,
    /// `with_scores`: the score.
    Plain,
    /// `explain_score`: the score and how it came about.
    Explained,
}

/// What `with_sort_keys` shows: the `sort_by` field's value (nil without `sort_by`).
#[derive(Debug)]
pub struct SortKeys {
    /// The field the sort reads, its kind and, for a tag sorted by its folded value, its
    /// options; `None` without `sort_by`.
    pub field: Option<(String, Kind, Option<TagOptions>)>,
}

// ------------------------------------------------------------------ the options

pub(crate) fn upper(arg: &[u8]) -> String {
    String::from_utf8_lossy(arg).to_ascii_uppercase()
}

/// The most documents one page of a search may hold: Redis's default.
const MAX_RESULTS: usize = 1_000_000;

/// Options Redis has and Rations does not.
const UNSUPPORTED: &[&str] = &[
    "WITHPAYLOADS",
    "NOSTOPWORDS",
    "GEOFILTER",
    "EXPANDER",
    "PAYLOAD",
    "FORMAT",
    "ADDSCORES",
];

/// Checks the scorer at `i` with Redis's errors: the name must be one of Redis's scorers.
pub(crate) fn check_scorer(args: &[Vec<u8>], i: usize) -> Result<()> {
    let name = args.get(i + 1).ok_or_else(|| {
        syntax("Bad arguments for SCORER: Expected an argument, but none provided")
    })?;
    let name = String::from_utf8_lossy(name);
    if !SCORERS.contains(&name.as_ref()) {
        return Err(syntax(format!("No such scorer {name}")));
    }
    Ok(())
}

/// Redis's scorers: `scorer` accepts these names (case-sensitive), though every document
/// scores 1 in Rations.
const SCORERS: &[&str] = &[
    "TFIDF",
    "TFIDF.DOCNORM",
    "BM25",
    "BM25STD",
    "BM25STD.NORM",
    "BM25STD.TANH",
    "DISMAX",
    "DOCSCORE",
    "HAMMING",
];

/// A query's `$name` parameters, in the order `params` gives them (T084).
pub type Params = Vec<(String, Vec<u8>)>;

fn bad_params(why: &str) -> Error {
    syntax(format!("Bad arguments for PARAMS: {why}"))
}

/// The `$name` parameters at `args[i]`, with Redis's errors: the parameters and the index
/// of the argument after them. `seen`: a `params` came earlier (Redis allows one).
pub(crate) fn parse_params(args: &[Vec<u8>], i: usize, seen: bool) -> Result<(Params, usize)> {
    if seen {
        return Err(syntax(
            "Multiple params are not allowed. Parameters can be defined only once",
        ));
    }
    let count = args
        .get(i + 1)
        .ok_or_else(|| bad_params("Expected an argument, but none provided"))?;
    let count: i64 = std::str::from_utf8(count)
        .ok()
        .and_then(|t| t.parse().ok())
        .ok_or_else(|| bad_params("Could not convert argument to expected type"))?;
    let count =
        usize::try_from(count).map_err(|_| bad_params("Value is outside acceptable bounds"))?;
    let values = i
        .checked_add(2)
        .and_then(|from| Some(from..from.checked_add(count)?))
        .and_then(|range| args.get(range))
        .ok_or_else(|| bad_params("Expected an argument, but none provided"))?;
    if count == 0 || count % 2 == 1 {
        return Err(syntax(
            "params needs at least one parameter, each with a name and a value",
        ));
    }
    let mut params: Params = Vec::with_capacity(count / 2);
    for pair in values.chunks(2) {
        let name = String::from_utf8_lossy(&pair[0]).into_owned();
        if params.iter().any(|(n, _)| *n == name) {
            return Err(syntax(format!("Duplicate parameter `{name}`")));
        }
        params.push((name, pair[1].clone()));
    }
    Ok((params, i + 2 + count))
}

/// `OPTION n a b …` at `args[i]` with Redis's `Bad arguments for OPTION: …` errors: the
/// `n` arguments and the index of the argument after them.
pub(crate) fn counted<'a>(
    args: &'a [Vec<u8>],
    i: usize,
    option: &str,
) -> Result<(&'a [Vec<u8>], usize)> {
    let bad = |why: &str| syntax(format!("Bad arguments for {option}: {why}"));
    let count = args
        .get(i + 1)
        .ok_or_else(|| bad("Expected an argument, but none provided"))?;
    let count: i64 = std::str::from_utf8(count)
        .ok()
        .and_then(|t| t.parse().ok())
        .ok_or_else(|| bad("Could not convert argument to expected type"))?;
    let count = usize::try_from(count).map_err(|_| bad("Value is outside acceptable bounds"))?;
    let values = i
        .checked_add(2)
        .and_then(|from| Some(from..from.checked_add(count)?))
        .and_then(|range| args.get(range))
        .ok_or_else(|| bad("Expected an argument, but none provided"))?;
    Ok((values, i + 2 + count))
}

/// The `in_fields` at `args[i]` of a search or an aggregation: the identifiers of the fields the
/// words are found in, and where the next option is. The name of a field with languages stands for
/// all its versions, and a language it does not declare is an error. Other names that are no text
/// field add nothing, as in Redis; none at all is no restriction (`None`).
pub(crate) fn parse_in_fields(
    def: &IndexDef,
    args: &[Vec<u8>],
    i: usize,
) -> Result<(Option<Vec<String>>, usize)> {
    let (names, next) = counted(args, i, "INFIELDS")?;
    let mut found = Vec::new();
    // A name given again adds nothing; one name may stand for many versions.
    let mut seen = HashSet::new();
    for name in names.iter().filter(|name| seen.insert(*name)) {
        let name = String::from_utf8_lossy(name);
        if let Some(error) = def.undeclared_language(&name) {
            return Err(error);
        }
        let named = def.fields_named(&name).into_iter();
        add_new(
            &mut found,
            named
                .filter(|a| a.kind == Kind::Text && a.words && !a.noindex)
                .map(|a| a.identifier.clone()),
        );
    }
    let fields = (!names.is_empty()).then_some(found);
    Ok((fields, next))
}

/// Validates the time limit at `args[i]`. Library entry points set the deadline separately.
pub(crate) fn check_timeout(args: &[Vec<u8>], i: usize) -> Result<()> {
    let value = args
        .get(i + 1)
        .ok_or_else(|| syntax("Need argument for TIMEOUT"))?;
    std::str::from_utf8(value)
        .ok()
        .and_then(|t| t.parse::<i64>().ok())
        .filter(|t| *t >= 0)
        .map(|_| ())
        .ok_or_else(|| syntax("timeout_ms must be from 0 to 9223372036854775807"))
}

/// The option for returned fields when one of the names is `as`, which the usual option would read
/// as the word between a field and its new name. After the count of its words, each field is its name, the
/// number of new names it has (0 or 1), and that name. A pod that does not know the option refuses
/// the search, so it never answers under a wrong name.
pub(crate) const RETURN_FIELDS_WORD: &str = "RETURNFIELDS";

/// The option that returns `fields`, each with its new name if it has one. It is the usual
/// option, which every pod reads, unless a name is `as`.
pub(crate) fn returned_words(fields: &[(&str, Option<&str>)]) -> Vec<String> {
    let is_as = |name: &str| name.eq_ignore_ascii_case("as");
    let marked = fields
        .iter()
        .any(|(name, shown)| is_as(name) || shown.is_some_and(is_as));
    let mut names = Vec::new();
    for (name, shown) in fields {
        names.push((*name).to_owned());
        if marked {
            names.push(usize::from(shown.is_some()).to_string());
        } else if shown.is_some() {
            names.push("AS".to_owned());
        }
        names.extend(shown.map(str::to_owned));
    }
    let option = if marked { RETURN_FIELDS_WORD } else { "RETURN" };
    let mut words = vec![option.to_owned(), names.len().to_string()];
    words.append(&mut names);
    words
}

/// A field to return: its name, and the name to answer under if it is another.
pub(crate) type Returned = (String, Option<String>);

/// The fields of the `option` at `args[i]`, the usual one or [`RETURN_FIELDS_WORD`], as
/// [`returned_words`] writes them, and where the next option is.
///
/// The usual option refuses the word `as` (in any case) where a name should be.
pub(crate) fn read_returned(
    args: &[Vec<u8>],
    i: usize,
    option: &str,
) -> Result<(Vec<Returned>, usize)> {
    let (names, next) = counted(args, i, option)?;
    let text = |arg: &Vec<u8>| String::from_utf8_lossy(arg).into_owned();
    let is_as = |arg: &Vec<u8>| arg.eq_ignore_ascii_case(b"AS");
    let mut fields = Vec::new();
    let mut names = names.iter().peekable();
    while let Some(name) = names.next() {
        let shown = if option == RETURN_FIELDS_WORD {
            let bad = || syntax(format!("Bad arguments for {option}"));
            match names.next().map(Vec::as_slice) {
                Some(b"0") => None,
                Some(b"1") => Some(text(names.next().ok_or_else(bad)?)),
                _ => return Err(bad()),
            }
        } else if is_as(name) {
            return Err(unsupported("a returned field named `as`"));
        } else if names.next_if(|word| is_as(word)).is_some() {
            let shown = names
                .next()
                .ok_or_else(|| syntax("return_fields cannot end with a field named `as`"))?;
            if is_as(shown) {
                return Err(unsupported("the name `as` for a returned field"));
            }
            Some(text(shown))
        } else {
            None
        };
        fields.push((text(name), shown));
    }
    Ok((fields, next))
}

/// What a search that returns the fields `names` shows: the name to answer under and the hash field
/// it reads, once for each name. A field with languages is all its versions, each under its own
/// name, so it cannot have another name to answer under.
///
/// Rations refuses one name answered by two different fields.
fn returned_fields(def: &IndexDef, names: Vec<Returned>) -> Result<Vec<(String, String)>> {
    let mut fields: Vec<(String, String)> = Vec::new();
    for (name, new_name) in names {
        let renamed = new_name.is_some();
        let shown = new_name.unwrap_or_else(|| name.clone());
        let versions = def.versions(&name);
        let named = def.fields_named(&name);
        let returned: Vec<(String, String)> = match versions.first() {
            Some(_) if renamed => {
                return Err(def
                    .not_one_field(&name)
                    .unwrap_or_else(|| unsupported("one name for several returned fields")));
            }
            Some(_) => named
                .iter()
                .map(|a| (a.alias.clone(), a.identifier.clone()))
                .collect(),
            None => {
                let read = attribute(def, &name).map_or(name, |a| a.identifier.clone());
                vec![(shown, read)]
            }
        };
        for (shown, read) in returned {
            match fields.iter().find(|(known, _)| *known == shown) {
                None => fields.push((shown, read)),
                // The same name for the same field again is one field, as it always was.
                Some((_, known)) if *known == read => {}
                Some(_) => return Err(unsupported("one name for two returned fields")),
            }
        }
    }
    Ok(fields)
}

/// The names under which a result shows the versions of the field with languages called `name` (or
/// read from the hash field of that name); none for any other field, or if it shows none.
fn shown_versions(def: &IndexDef, content: &Content, name: &str) -> Vec<String> {
    let versions = def
        .attributes
        .iter()
        .filter(|a| a.language.is_some())
        .filter(|a| a.field_name() == name || a.field_identifier() == name)
        .map(|a| a.identifier.as_str());
    match content {
        Content::Fields(fields) if fields.iter().any(|(shown, _)| shown == name) => Vec::new(),
        Content::Fields(fields) => versions
            .flat_map(|id| fields.iter().filter(move |(_, read)| read == id))
            .map(|(shown, _)| shown.clone())
            .collect(),
        Content::All | Content::Keys => versions.map(str::to_owned).collect(),
    }
}

/// `option words n field… m option…` at `args[i]`, `option` being [`TEXT_WORD`] or
/// [`SHOULD_WORD`]: the text and the index of the argument after it. Each option is a name and a
/// value; `ANALYZER` has what `index::encode_analyzer` wrote, and the language is a code.
pub(crate) fn parse_text(
    args: &[Vec<u8>],
    i: usize,
    option: &str,
) -> Result<(TextCondition, usize)> {
    let role = match option {
        SHOULD_WORD => TextRole::Should,
        _ => TextRole::Must,
    };
    let words = args
        .get(i + 1)
        .ok_or_else(|| syntax(format!("{option} requires the words")))?;
    // A gram analyzer makes many terms of each letter.
    if words.len() > MAX_TEXT_LEN {
        return Err(Error::InvalidArgument(format!(
            "the words of {} have {} bytes, more than the limit of {MAX_TEXT_LEN} (4 KiB)",
            role.name(),
            words.len()
        )));
    }
    let (fields, next) = counted(args, i + 1, option)?;
    // `counted` reads the count after the index it is given.
    let (options, next) = counted(args, next - 1, option)?;
    let mut analyzer = None;
    let mut language = None;
    for given in options.chunks(2) {
        match given {
            [name, value] if name == b"ANALYZER" => {
                let definition = decode_analyzer(value).ok_or_else(|| {
                    syntax(format!("Bad arguments for {option}: a damaged analyzer"))
                })?;
                definition.check_rules().map_err(|e| role.name_in(e))?;
                // `parse` checks that it can run here.
                let ready = CompiledAnalyzer::unchecked(definition, &Features::default());
                analyzer = Some(Arc::new(ready));
            }
            [name, code] if name == b"LANGUAGE" => {
                language = Some(String::from_utf8_lossy(code).into_owned());
            }
            _ => {
                return Err(syntax(format!(
                    "Bad arguments for {option}: an unknown option"
                )))
            }
        }
    }
    let text = TextCondition {
        role,
        words: words.clone(),
        fields: fields
            .iter()
            .map(|field| String::from_utf8_lossy(field).into_owned())
            .collect(),
        analyzer,
        language,
    };
    Ok((text, next))
}

/// Parses the words of a search (`args` is the whole message of the wire) against the index's
/// definition.
pub(crate) fn parse(def: &IndexDef, args: &[Vec<u8>]) -> Result<Search> {
    parse_search(def, args, true, Scoring::On(None))
}

/// [`parse`] for a search Rations runs for itself, on a query the pod that took the client's
/// call has already checked: a partition's part or the documents of an aggregation (T093). An empty
/// value then never fails, as in an aggregation (T113); the client's own search was refused earlier
/// if it had to be.
pub(crate) fn parse_internal(def: &IndexDef, args: &[Vec<u8>]) -> Result<Search> {
    parse_search(def, args, false, Scoring::Off)
}

/// [`parse_internal`] for the documents of an aggregation with `add_scores` (T177): the search
/// scores as the client's own would, and lists by score without a `sort_by`.
pub(crate) fn parse_internal_scored(def: &IndexDef, args: &[Vec<u8>]) -> Result<Search> {
    parse_search(def, args, false, Scoring::On(None))
}

/// [`parse_internal`] for a partition's part of a client's search:
/// it scores as the client's search does, against `stats` once the pod that merges has them.
pub(crate) fn parse_scored(
    def: &IndexDef,
    args: &[Vec<u8>],
    stats: Option<Arc<ScoreStats>>,
) -> Result<Search> {
    parse_search(def, args, false, Scoring::On(stats))
}

/// `empty_fails`: an empty value in a field without `index_empty` fails unless the search has a
/// `sort_by`, as in Redis.
fn parse_search(
    def: &IndexDef,
    args: &[Vec<u8>],
    empty_fails: bool,
    scoring: Scoring,
) -> Result<Search> {
    if args.len() < 3 {
        return Err(invalid("wrong number of arguments for 'FT.SEARCH' command"));
    }
    let mut content = Content::All;
    // Redis returns keys only whenever `NOCONTENT` is given, wherever it stands.
    let mut nocontent = false;
    let mut offset = 0usize;
    let mut limit = 10usize;
    let mut sort: Option<(String, Order)> = None;
    let mut dialect = 1u8;
    let mut verbatim = false;
    let mut proximity = Proximity::default();
    let mut params: Option<Params> = None;
    let (mut with_scores, mut explain, mut with_sort_keys) = (false, false, false);
    let mut scorer: Option<String> = None;
    let mut in_keys: Option<Vec<String>> = None;
    let mut clauses = Vec::new();
    let mut infields: Option<Vec<String>> = None;
    let mut sort_kind: Option<(Kind, Option<TagOptions>)> = None;
    let mut filters: Vec<NumericFilter> = Vec::new();
    let mut conditions = Conditions::default();
    let mut with_page_token = false;
    let mut after: Option<PageToken> = None;
    // Every option and where it stands, for the page token.
    let mut options = Vec::new();
    let mut i = 3;
    while i < args.len() {
        let start = i;
        let option = upper(&args[i]);
        // Positions in Redis's errors count from the query.
        let position = i - 2;
        match option.as_str() {
            "WITHSCORES" => {
                with_scores = true;
                i += 1;
            }
            "EXPLAINSCORE" => {
                explain = true;
                i += 1;
            }
            "WITHSORTKEYS" => {
                with_sort_keys = true;
                i += 1;
            }
            "WITHCOUNT" => i += 1,
            "SCORER" => {
                check_scorer(args, i)?;
                scorer = Some(String::from_utf8_lossy(&args[i + 1]).into_owned());
                i += 2;
            }
            // A word is looked for as written, not also under its stem (T164).
            "VERBATIM" => {
                verbatim = true;
                i += 1;
            }
            // The words of the query must stand near each other (T165).
            "SLOP" => {
                let bad = |why: &str| syntax(format!("Bad arguments for SLOP: {why}"));
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| bad("Expected an argument, but none provided"))?;
                let slop = std::str::from_utf8(value)
                    .ok()
                    .and_then(|v| v.parse::<i64>().ok())
                    .ok_or_else(|| bad("Could not convert argument to expected type"))?;
                proximity.slop = Some(
                    u32::try_from(slop).map_err(|_| unsupported("a SLOP below 0 or above 2^32"))?,
                );
                i += 2;
            }
            "INORDER" => {
                proximity.in_order = true;
                i += 1;
            }
            // The language of the query's stems: English is the one there is (T164).
            "LANGUAGE" => {
                let value = args.get(i + 1).map(|a| String::from_utf8_lossy(a));
                match value {
                    Some(v) if v.eq_ignore_ascii_case("english") => i += 2,
                    // Not the language of a text, which is an option of the text.
                    Some(v)
                        if def
                            .attributes
                            .iter()
                            .any(|a| a.language.as_deref() == Some(&*v)) =>
                    {
                        return Err(invalid(format!(
                            "the option `language` of a search is the language of the stems of its query, which is english; to look only in the language `{v}`, set `language` of the text of the search"
                        )));
                    }
                    Some(v) => return Err(unsupported(&format!("the language {v}"))),
                    None => return Err(syntax("Need an argument for LANGUAGE")),
                }
            }
            "TIMEOUT" => {
                check_timeout(args, i)?;
                i += 2;
            }
            "INKEYS" => {
                let (keys, next) = counted(args, i, "INKEYS")?;
                // A later INKEYS replaces an earlier one, as in Redis.
                in_keys = Some(
                    keys.iter()
                        .map(|k| String::from_utf8_lossy(k).into_owned())
                        .collect(),
                );
                i = next;
            }
            "INFIELDS" => {
                (infields, i) = parse_in_fields(def, args, i)?;
            }
            "SUMMARIZE" | "HIGHLIGHT" => {
                let (clause, next) = highlight::parse_clause(args, i, option == "HIGHLIGHT")?;
                clauses.push(clause);
                i = next;
            }
            "PARAMS" => {
                let (given, next) = parse_params(args, i, params.is_some())?;
                params = Some(given);
                i = next;
            }
            "NOCONTENT" => {
                nocontent = true;
                i += 1;
            }
            "FILTER" => {
                let (Some(field), Some(lo), Some(hi)) =
                    (args.get(i + 1), args.get(i + 2), args.get(i + 3))
                else {
                    return Err(syntax("FILTER requires 3 arguments"));
                };
                filters.push(NumericFilter::parse(field, lo, hi)?);
                i += 4;
            }
            // The typed filters and text: the values, the bounds and the words are data.
            "TAGFILTER" => {
                let field = args
                    .get(i + 1)
                    .ok_or_else(|| syntax("TAGFILTER requires a field"))?;
                let (values, next) = counted(args, i + 1, "TAGFILTER")?;
                conditions.filters.push(FieldCondition::Tag {
                    field: String::from_utf8_lossy(field).into_owned(),
                    values: values.to_vec(),
                });
                i = next;
            }
            "RANGEFILTER" => {
                let (Some(field), Some(lo), Some(hi)) =
                    (args.get(i + 1), args.get(i + 2), args.get(i + 3))
                else {
                    return Err(syntax("RANGEFILTER requires 3 arguments"));
                };
                let range = NumericFilter::parse(field, lo, hi)?;
                conditions.filters.push(FieldCondition::Range(range));
                i += 4;
            }
            TEXT_WORD | SHOULD_WORD => {
                let (mut text, next) = parse_text(args, i, &option)?;
                if let Some(analyzer) = &mut text.analyzer {
                    let definition = analyzer.definition().clone();
                    let ready = CompiledAnalyzer::new_in(definition, &def.features);
                    *analyzer = Arc::new(ready.map_err(|e| text.role.name_in(e))?);
                }
                match text.role {
                    TextRole::Must => conditions.text = Some(text),
                    TextRole::Should => conditions.should = Some(text),
                }
                i = next;
            }
            "LIMIT" => {
                let (Some(from), Some(count)) = (args.get(i + 1), args.get(i + 2)) else {
                    return Err(syntax("LIMIT requires two arguments"));
                };
                let number = |arg: &Vec<u8>| {
                    std::str::from_utf8(arg)
                        .ok()
                        .and_then(|t| t.parse::<i64>().ok())
                        .and_then(|n| usize::try_from(n).ok())
                };
                let (Some(from), Some(count)) = (number(from), number(count)) else {
                    return Err(syntax(
                        "the offset and count of limit must be from 0 to 9223372036854775807",
                    ));
                };
                if count > MAX_RESULTS {
                    return Err(syntax(format!(
                        "the count of limit must be at most {MAX_RESULTS}"
                    )));
                }
                (offset, limit) = (from, count);
                i += 3;
            }
            "SORTBY" => {
                let Some(name) = args.get(i + 1) else {
                    return Err(syntax("Bad SORTBY arguments"));
                };
                let name = String::from_utf8_lossy(name).into_owned();
                let Some(attr) = attribute(def, &name) else {
                    return Err(def.not_one_field(&name).unwrap_or_else(|| {
                        syntax(format!("Property `{name}` not loaded nor in schema"))
                    }));
                };
                let mut order = Order::Asc;
                i += 2;
                match args.get(i).map(|a| upper(a)).as_deref() {
                    Some("ASC") => i += 1,
                    Some("DESC") => {
                        order = Order::Desc;
                        i += 1;
                    }
                    _ => {}
                }
                sort = Some((attr.identifier.clone(), order));
                // A tag (or, since T107, a sortable text field) sorted by its folded value
                // shows that value as its sort key.
                let folded = def.field_options(attr).filter(|options| options.fold_sort);
                sort_kind = Some((attr.kind, folded));
            }
            "RETURN" | RETURN_FIELDS_WORD => {
                let (names, next) = read_returned(args, i, &option)?;
                content = if names.is_empty() {
                    Content::Keys
                } else {
                    Content::Fields(returned_fields(def, names)?)
                };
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
            // Asks for the token of the page.
            "PAGETOKEN" => {
                with_page_token = true;
                i += 1;
            }
            // Continues after the page this token came with, and asks for the next one.
            "AFTERTOKEN" => {
                let token = args
                    .get(i + 1)
                    .ok_or_else(|| syntax("AFTERTOKEN requires the token"))?;
                after = Some(PageToken::from_bytes(token)?);
                with_page_token = true;
                i += 2;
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
        options.push((option, start..i));
    }
    let paged = with_page_token.then(|| PagedSearch::new(def, args, options));
    let position = match (&paged, &after) {
        (Some(_), Some(_)) if offset > 0 => {
            return Err(invalid("a page token cannot be combined with an offset"));
        }
        (Some(paged), Some(token)) => Some(paged.position(token)?),
        _ => None,
    };
    if nocontent {
        content = Content::Keys;
    }
    let mut highlight = Highlight::default();
    for mut clause in clauses {
        clause.name_versions(&|name| shown_versions(def, &content, name));
        highlight.add(clause);
    }
    if explain && !with_scores {
        return Err(syntax("EXPLAINSCORE must be accompanied with WITHSCORES"));
    }
    let params = params.as_deref().unwrap_or(&[]);
    let fails = empty_fails && sort.is_none();
    // Redis checks the `FILTER` ranges once the query is parsed and its parameters read,
    // the last one first, and before the query's own ranges and empty values.
    let reversed = filters.iter().rev().find_map(|f| f.reversed(def));
    let ReadQuery {
        mut filter,
        marks,
        scored,
    } = match (
        parse_query_marked(
            def,
            &args[2],
            dialect,
            params,
            fails,
            verbatim,
            proximity,
            infields.as_deref(),
            &conditions,
        ),
        reversed,
    ) {
        (Err(error), Some(reversed)) if is_value_error(&error) => return Err(reversed),
        (Err(error), _) => return Err(error),
        (Ok(_), Some(reversed)) => return Err(reversed),
        (Ok(read), None) => read,
    };
    if !filters.is_empty() {
        filter = Filter::and(std::iter::once(filter).chain(filters.iter().map(|f| f.filter(def))));
    }
    if let Some(keys) = in_keys {
        filter = Filter::and([filter, Filter::Keys(keys)]);
    }
    let fragmentable: Vec<(String, TagOptions)> = def
        .attributes
        .iter()
        .filter(|a| a.kind == Kind::Text && a.words)
        .filter_map(|a| Some((a.identifier.clone(), def.field_options(a)?)))
        .collect();
    // What is looked for in a field with a custom analyzer is in the marks.
    let is_word = |name: &str| {
        fragmentable
            .iter()
            .any(|(id, options)| id == name && options.analyzer.is_none())
    };
    highlight.set_marks(marks);
    highlight.finish(&filter, &is_word, def.options & (NOOFFSETS | NOHL) != 0);
    let sort_field = sort.as_ref().map(|(field, _)| field.clone());
    let scored = scored.map(|fields| (filter.only_words_of(&fields), fields));
    let mut query = Query::new().filter(filter).offset(offset).limit(limit);
    if let Some((field, order)) = sort {
        query = query.sort_by(field, order);
    }
    if paged.is_some() {
        // Counts only for a search without a sort or scores, which has no order to continue in.
        query = query.sort_by_key();
    }
    if let Some(position) = position {
        query = query.after(position);
    }
    // WITHSORTKEYS reads the sort field's value, so it is fetched even when not shown.
    let hidden = sort_field.as_ref().filter(|_| with_sort_keys);
    query = match (&content, hidden) {
        (Content::Keys, None) => query.keys_only(),
        (Content::Keys, Some(field)) => query.fields([field.as_str()]),
        (Content::All, _) => query,
        (Content::Fields(fields), hidden) => {
            let mut read: Vec<&str> = fields.iter().map(|(_, read)| read.as_str()).collect();
            if let Some(field) = hidden {
                if !read.contains(&field.as_str()) {
                    read.push(field);
                }
            }
            query.fields(read)
        }
    };
    // An index with a `TEXT` field scores by BM25STD, the scorer Redis uses unless told another
    // (T176); the others are refused by name (owner decision). Other indexes keep the score 1.
    let words: Vec<(String, f64)> = def
        .attributes
        .iter()
        .filter(|a| a.kind == Kind::Text && a.words)
        .map(|a| (a.identifier.clone(), a.weight))
        .collect();
    if let Scoring::On(stats) = scoring {
        if !words.is_empty() {
            if let Some(name) = scorer.as_deref().filter(|name| *name != "BM25STD") {
                return Err(unsupported(&format!("the scorer {name}")));
            }
            // Without `SORTBY` a search lists by score, shown or not.
            // The words of a highlight weigh as the statistics say (T168).
            if with_scores || sort_field.is_none() || highlight.asked() {
                // With a language, only the text in that language counts.
                let spec = match scored {
                    None => ScoreSpec::new(words),
                    Some((filter, fields)) => {
                        let counted = words.into_iter().filter(|(id, _)| fields.contains(id));
                        ScoreSpec::new(counted).only_text_of(filter)
                    }
                };
                let mut spec = spec.default_score(def.default_score);
                if explain {
                    spec = spec.explain();
                }
                if let Some(stats) = stats {
                    spec = spec.stats(stats);
                }
                query = query.scored(spec);
            }
        }
    }
    let scores = match (with_scores, explain) {
        (false, _) => Scores::None,
        (true, false) => Scores::Plain,
        (true, true) => Scores::Explained,
    };
    let sort_keys = with_sort_keys.then(|| SortKeys {
        field: sort_field
            .zip(sort_kind)
            .map(|(field, (kind, fold))| (field, kind, fold)),
    });
    Ok(Search {
        query,
        content,
        scores,
        sort_keys,
        highlight,
        fragmentable,
        index: def.name.clone(),
        paged,
    })
}

// ------------------------------------------------------------------ the result

/// A document's sort key (`with_sort_keys`): the value of the `sort_by` field.
#[derive(Clone, Debug, PartialEq)]
pub enum SortKey {
    /// No `sort_by`, or the document has no value there.
    Missing,
    /// The value of a numeric field.
    Number(f64),
    /// The value of a text or tag field, folded for a tag that sorts that way.
    Text(Vec<u8>),
}

/// One document of a search result.
#[derive(Debug)]
pub struct Document {
    /// The document's key.
    pub key: String,
    /// Its score, when the search asked for scores (1 on an index without a text field).
    pub score: Option<f64>,
    /// How the score came about, when the search asked for it (`explain_score`).
    pub explanation: Option<Explain>,
    /// Its sort key, when the search asked for it.
    pub sort_key: Option<SortKey>,
    /// The fields it shows, as `return_fields`, `summarize` and `highlight` made them.
    pub fields: Vec<(Vec<u8>, Vec<u8>)>,
}

/// The result of a search: how many documents matched and the page asked for.
#[derive(Debug)]
pub struct SearchResult {
    /// The name of the index that answered. An alias is shown as the index it stands for.
    pub index: String,
    /// How many documents matched, not only those of the page.
    pub total: u64,
    /// The page's documents, in order.
    pub documents: Vec<Document>,
    /// Where the page ended, to continue after it with
    /// [`SearchOptions::after`](crate::engine::SearchOptions::after). `None` if the search did not
    /// ask for it, or if the page is not full: then no document follows. A full page has one even
    /// if it is the last, and the page after it is empty.
    pub page_token: Option<PageToken>,
}

impl Search {
    /// The fields a document shows: those `return_fields` names (all, or none for `no_content`),
    /// then rewritten by `summarize` and `highlight` (T168).
    pub fn fields_of(
        &self,
        row: &crate::query::Row,
        stats: Option<&ScoreStats>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut fields: Vec<(Vec<u8>, Vec<u8>)> = match &self.content {
            Content::Keys => Vec::new(),
            Content::All => row
                .fields
                .iter()
                .map(|(name, value)| (name.as_bytes().to_vec(), value.clone()))
                .collect(),
            Content::Fields(wanted) => wanted
                .iter()
                .filter_map(|(shown, read)| {
                    row.fields
                        .iter()
                        .find(|(name, _)| name.as_ref() == read)
                        .map(|(_, value)| (shown.as_bytes().to_vec(), value.clone()))
                })
                .collect(),
        };
        self.highlight.apply_cut(
            matches!(self.content, Content::Fields(_)),
            &mut fields,
            &|name| match self.cut_of(name) {
                None => Cut::No,
                Some((field, options)) => match &options.analyzer {
                    Some(analyzer) => Cut::Analyzer(field, analyzer),
                    None => Cut::Words(field),
                },
            },
            stats,
        );
        fields
    }

    /// A document's sort key, `None` when the search did not ask for sort keys.
    pub fn sort_key_of(&self, row: &crate::query::Row) -> Option<SortKey> {
        let keys = self.sort_keys.as_ref()?;
        let Some((field, kind, fold)) = &keys.field else {
            return Some(SortKey::Missing);
        };
        let Some((_, value)) = row.fields.iter().find(|(name, _)| name.as_ref() == field) else {
            return Some(SortKey::Missing);
        };
        Some(if *kind == Kind::Numeric {
            SortKey::Number(
                crate::Number::parse(value)
                    .map(crate::Number::get)
                    .unwrap_or(f64::NAN),
            )
        } else {
            SortKey::Text(match fold {
                Some(options) => options.fold(value),
                None => value.clone(),
            })
        })
    }

    /// The token of the page `result`, `None` if the search did not ask for one or the page is not
    /// full. `result` is what [`query`](Search::query) returned, or what the merge of its parts
    /// did. A page ordered by score is only stable across writes if the merged query was given the
    /// statistics (see [`QueryParts::merge`]).
    #[doc(hidden)]
    pub fn page_token(&self, result: &QueryResult) -> Option<PageToken> {
        let paged = self.paged.as_ref()?;
        if self.query.limit != Some(result.rows.len()) {
            return None;
        }
        Some(paged.token(result.position.as_ref()?))
    }

    /// A number that is the same for equal definitions, whatever their names, and differs for
    /// others: what a page token holds of the definition of its index.
    #[doc(hidden)]
    pub fn definition_fingerprint(def: &IndexDef) -> u64 {
        page_token::definition_fingerprint(def)
    }

    /// The [fingerprint](Search::definition_fingerprint) of the definition the search was read
    /// with, if it asked for a page token: the token is only right if every partition used that
    /// definition.
    #[doc(hidden)]
    pub fn token_definition(&self) -> Option<u64> {
        self.paged.as_ref().map(PagedSearch::definition)
    }

    /// The statistics the search brings to score with: those in the token it continues after, or
    /// else those it was read with. With them no partition needs to be asked for its own.
    #[doc(hidden)]
    pub fn given_stats(&self) -> Option<&Arc<ScoreStats>> {
        self.query.given_stats()
    }

    /// The typed result for what the query returned (`stats`: the statistics its scores used).
    pub fn result(&self, result: &QueryResult, stats: Option<&ScoreStats>) -> SearchResult {
        self.make_result(result, stats, Deadline::default())
    }

    fn make_result(
        &self,
        result: &QueryResult,
        stats: Option<&ScoreStats>,
        deadline: Deadline,
    ) -> SearchResult {
        let documents = deadline
            .walk(result.rows.iter())
            .map(|row| Document {
                key: row.key.to_string(),
                score: (self.scores != Scores::None).then(|| row.score.unwrap_or(1.0)),
                explanation: if self.scores == Scores::Explained {
                    row.explain.clone()
                } else {
                    None
                },
                sort_key: self.sort_key_of(row),
                fields: self.fields_of(row, stats),
            })
            .collect();
        SearchResult {
            index: self.index.clone(),
            total: result.total,
            documents,
            page_token: self.page_token(result),
        }
    }
}

/// Runs a search (`args` is the whole message of the wire) on the collection of its index: the
/// documents of the page, scored against this collection's statistics.
pub(crate) fn execute(
    def: &IndexDef,
    collection: &Collection,
    args: &[Vec<u8>],
    deadline: Deadline,
) -> Result<SearchResult> {
    let mut search = parse(def, args)?;
    deadline.check()?;
    search.query.deadline = deadline;
    let (mut search, stats) = if let Some(stats) = search.query.given_stats().cloned() {
        // A page after a token is scored with the statistics of the first page.
        (search, Some(stats))
    } else if search.query.is_scored() {
        // A fragment also weighs the words a pattern finds outside its own field, and a later
        // page may ask for one: its token carries these statistics.
        let stats = Arc::new(if search.highlight.asked() || search.paged.is_some() {
            collection.score_stats_for(&search.query)?
        } else {
            collection.own_score_stats_for(&search.query)?
        });
        (
            parse_scored(def, args, Some(Arc::clone(&stats)))?,
            Some(stats),
        )
    } else {
        (search, None)
    };
    deadline.check()?;
    search.query.deadline = deadline;
    let parts = collection.query_parts(&search.query)?;
    let result = QueryParts::merge([parts], &search.query)?;
    let result = search.make_result(&result, stats.as_deref(), deadline);
    deadline.check()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::parse_create;
    use crate::querystring::Proximity;
    use crate::Number;

    /// A library error as a client of the server sees it: the tests below were written
    /// against replies, and say `Reply::Error` where an error text is read.
    #[derive(Debug, PartialEq)]
    enum Reply {
        Error(Vec<u8>),
    }

    impl From<Error> for Reply {
        fn from(error: Error) -> Reply {
            match error {
                Error::Syntax(text) => Reply::Error(text.into_bytes()),
                other => Reply::Error(format!("ERR {other}").into_bytes()),
            }
        }
    }

    use crate::query::filter::Filter;
    use crate::query::filter::Pattern;
    use crate::query::{Order, Query};
    use std::ops::Bound;

    // The tests below read the parser's errors as the replies a client gets.
    type Parsed = std::result::Result<Filter, Reply>;

    fn parse(def: &IndexDef, args: &[Vec<u8>]) -> std::result::Result<Search, Reply> {
        super::parse(def, args).map_err(Reply::from)
    }

    fn nothing() -> Filter {
        Filter::All.negated()
    }

    fn parse_query(def: &IndexDef, text: &[u8], dialect: u8) -> Parsed {
        crate::querystring::parse_query(def, text, dialect).map_err(Reply::from)
    }

    fn parse_query_with(
        def: &IndexDef,
        text: &[u8],
        dialect: u8,
        params: &[(String, Vec<u8>)],
        empty_param_fails: bool,
    ) -> Parsed {
        crate::querystring::parse_query_with(def, text, dialect, params, empty_param_fails)
            .map_err(Reply::from)
    }

    fn parse_query_verbatim(
        def: &IndexDef,
        text: &[u8],
        dialect: u8,
        params: &[(String, Vec<u8>)],
        empty_param_fails: bool,
        verbatim: bool,
    ) -> Parsed {
        crate::querystring::parse_query_verbatim(
            def,
            text,
            dialect,
            params,
            empty_param_fails,
            verbatim,
        )
        .map_err(Reply::from)
    }

    fn parse_query_proximity(
        def: &IndexDef,
        text: &[u8],
        dialect: u8,
        params: &[(String, Vec<u8>)],
        empty_param_fails: bool,
        verbatim: bool,
        proximity: Proximity,
    ) -> Parsed {
        crate::querystring::parse_query_proximity(
            def,
            text,
            dialect,
            params,
            empty_param_fails,
            verbatim,
            proximity,
        )
        .map_err(Reply::from)
    }

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// An index whose text field is matched by its whole value, as before T161: most tests
    /// here are about the syntax Redis reads and a word Rations refuses there. [`word_def`] has
    /// word fields.
    fn def() -> IndexDef {
        let mut def = word_def();
        def.attributes.iter_mut().for_each(|a| a.words = false);
        def
    }

    fn word_def() -> IndexDef {
        parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA cat TAG price NUMERIC SORTABLE rank AS r NUMERIC title TEXT note TAG NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"))
    }

    fn error(query: &str) -> String {
        match parse_query(&def(), query.as_bytes(), 2) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{query}: expected an error, got {other:?}"),
        }
    }

    fn num(text: &str) -> Number {
        Number::parse(text.as_bytes()).unwrap()
    }

    #[test]
    fn filters_and_with_the_query_on_numeric_fields_only() {
        let search = |line: &str| parse(&def(), &args(line));
        let query = |line: &str| {
            format!(
                "{:?}",
                search(line)
                    .unwrap_or_else(|e| panic!("{line}: {e:?}"))
                    .query
            )
        };
        let expected =
            |filter: Filter| format!("{:?}", Query::new().filter(filter).offset(0).limit(10));
        let err = |line: &str| match search(line) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{line}: {other:?}"),
        };
        let range =
            |field: &str, lo: Bound<Number>, hi: Bound<Number>| Filter::range(field, lo, hi);
        assert_eq!(
            query("FT.SEARCH ix @cat:{a} FILTER price (1 +inf filter r -inf 2"),
            expected(Filter::and([
                Filter::eq("cat", "a"),
                range("price", Bound::Excluded(num("1")), Bound::Unbounded),
                range("rank", Bound::Unbounded, Bound::Included(num("2"))),
            ]))
        );
        // Another field, a NOINDEX one, an alias's hash field or a NaN bound find nothing.
        for line in [
            "FT.SEARCH ix * FILTER cat 1 2",
            "FT.SEARCH ix * FILTER zz 2 1",
            "FT.SEARCH ix * FILTER rank 1 2",
            "FT.SEARCH ix * FILTER price nan 2",
        ] {
            assert_eq!(
                query(line),
                expected(Filter::and([Filter::All, nothing()])),
                "{line}"
            );
        }
        assert_eq!(
            err("FT.SEARCH ix * FILTER price 1"),
            "FILTER requires 3 arguments"
        );
        assert_eq!(
            err("FT.SEARCH ix * FILTER price x 1 LIMIT a b"),
            "Bad lower range: x"
        );
        assert_eq!(
            err("FT.SEARCH ix * FILTER price 2 1 LIMIT a b"),
            "the offset and count of limit must be from 0 to 9223372036854775807"
        );
        assert_eq!(
            err("FT.SEARCH ix * FILTER price 3 2 FILTER r 1 -0"),
            "Invalid numeric range (min > max): @r:[1.000000 -0.000000]"
        );
        assert_eq!(
            err("FT.SEARCH ix @price:[5,4] FILTER price 3 2"),
            "Invalid numeric range (min > max): @price:[3.000000 2.000000]"
        );
        assert_eq!(
            err("FT.SEARCH ix @cat:{$x} FILTER price 3 2 DIALECT 2"),
            "No such parameter `x`"
        );
    }

    /// An index with two word fields (`title`, `body`), a tag and a number.
    fn words_def() -> IndexDef {
        parse_create(&args(
            "FT.CREATE ix ON HASH SCHEMA title TEXT body TEXT cat TAG price NUMERIC old TEXT NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"))
    }

    /// The query as `verbatim` reads it: words as written, not also under their stems.
    fn words_filter(query: &str, dialect: u8) -> Filter {
        parse_query_verbatim(&words_def(), query.as_bytes(), dialect, &[], true, true)
            .unwrap_or_else(|e| panic!("{query}: {e:?}"))
    }

    fn words_error(query: &str, dialect: u8) -> String {
        match parse_query(&words_def(), query.as_bytes(), dialect) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{query}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn a_phrase_is_its_words_next_to_each_other_in_the_fields_in_scope() {
        let phrase = |field: &str, words: &[&str]| Filter::phrase(field, words, Some(0), true);
        let either =
            |words: &[&str]| Filter::or(vec![phrase("title", words), phrase("body", words)]);
        for dialect in [1, 2] {
            // Every word field, or the field named, or a list; case does not matter.
            assert_eq!(
                words_filter("\"Quick brown\"", dialect),
                either(&["quick", "brown"])
            );
            assert_eq!(
                words_filter("@title:\"quick brown fox\"", dialect),
                phrase("title", &["quick", "brown", "fox"])
            );
            assert_eq!(
                words_filter("@title|body:\"a-b, c\"", dialect),
                either(&["b", "c"]).clone()
            );
            // Stopwords are left out; one word is a word, as written; only stopwords is no node.
            assert_eq!(
                words_filter("\"the quick and brown\"", dialect),
                either(&["quick", "brown"])
            );
            assert_eq!(words_filter("@title:\"The\"", dialect), nothing());
            assert_eq!(
                words_filter("@title:\"RUNNING\"", dialect),
                Filter::eq("title", "running")
            );
            // It combines like any term.
            assert_eq!(
                words_filter("@title:\"a b\" -@body:\"c d\"", dialect),
                Filter::and(vec![
                    Filter::eq("title", "b"),
                    phrase("body", &["c", "d"]).negated()
                ])
            );
        }
        // Words that a phrase does not read as written are not stemmed, as `VERBATIM` reads them.
        let stemmed =
            parse_query_verbatim(&words_def(), b"\"running home\"", 2, &[], true, false).unwrap();
        assert_eq!(stemmed, either(&["running", "home"]));
        // An index without a word field refuses a phrase like a word; NOOFFSETS refuses it too.
        assert_eq!(
            error("\"a b\""),
            "ERR full-text search is not supported by Rations"
        );
        let nooffsets =
            parse_create(&args("FT.CREATE ix ON HASH NOOFFSETS SCHEMA t TEXT")).unwrap();
        let refused = parse_query(&nooffsets, b"\"quick brown\"", 2);
        assert!(matches!(&refused, Err(Reply::Error(t))
            if t.starts_with(b"ERR phrase search on an index with the option `no_offsets` is not supported")));
        assert!(parse_query(&nooffsets, b"\"quick\"", 2).is_ok());
        // A quote that is never closed is a syntax error.
        assert!(words_error("\"quick brown", 2).starts_with("Syntax error"));
    }

    #[test]
    fn slop_and_inorder_bring_the_words_of_a_plain_query_near_each_other() {
        let parse = |query: &str, slop: Option<u32>, in_order: bool, verbatim: bool| {
            parse_query_proximity(
                &words_def(),
                query.as_bytes(),
                2,
                &[],
                true,
                verbatim,
                Proximity { slop, in_order },
            )
        };
        let near = |words: &[&str], slop: Option<u32>, in_order: bool| {
            let field = |id: &str| Filter::Phrase {
                field: id.into(),
                terms: words.iter().map(|w| vec![w.as_bytes().to_vec()]).collect(),
                slop,
                in_order,
                verbatim: true,
            };
            Filter::or(vec![field("title"), field("body")])
        };
        assert_eq!(
            parse("quick brown", Some(2), false, true).unwrap(),
            near(&["quick", "brown"], Some(2), false)
        );
        assert_eq!(
            parse("Quick the  brown", None, true, true).unwrap(),
            near(&["quick", "brown"], None, true)
        );
        // A stemmed field also takes the stem, unless VERBATIM.
        let stems = parse("running home", Some(0), false, false).unwrap();
        let Filter::Or(fields) = stems else {
            panic!("{stems:?}")
        };
        assert!(matches!(&fields[0], Filter::Phrase { terms, .. }
            if terms[0] == [b"running".to_vec(), b"+run".to_vec()] && terms[1] == [b"home".to_vec(), b"+home".to_vec()]));
        // Fewer than two words: as usual.
        assert_eq!(
            parse("quick", Some(2), true, true).unwrap(),
            words_filter("quick", 2)
        );
        assert_eq!(
            parse("the quick", Some(2), true, true).unwrap(),
            words_filter("quick", 2)
        );
        // Anything but words, with two terms or more, is refused.
        for query in [
            "quick | brown",
            "quick -brown",
            "@title:quick brown",
            "quick brown*",
            "\"a b\" c",
        ] {
            assert!(
                matches!(parse(query, Some(1), false, true), Err(Reply::Error(t))
                    if t.starts_with(b"ERR slop or in_order with this query is not supported")),
                "{query}"
            );
        }
        // Without them the query reads as before.
        assert_eq!(
            parse("quick brown", None, false, true).unwrap(),
            words_filter("quick brown", 2)
        );
    }

    #[test]
    fn infields_names_are_read_from_the_search_options() {
        let words = |line: &str| {
            parse(&words_def(), &args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"))
        };
        let eq = |field: &str| Filter::eq(field, "x");
        // The query's filter, as its debug text says it.
        let filter = |search: &Search| format!("{:?}", search.query);
        let has = |search: &Search, want: Filter| {
            let (text, want) = (filter(search), format!("{want:?}"));
            assert!(text.contains(&want), "{text} lacks {want}");
        };
        has(
            &words("FT.SEARCH ix @title:x INFIELDS 1 title VERBATIM"),
            eq("title"),
        );
        // Names that are no text field add nothing; an unknown name too. A later INFIELDS
        // replaces the earlier one; INFIELDS 0 is no restriction.
        has(
            &words("FT.SEARCH ix x INFIELDS 3 cat price nosuch VERBATIM"),
            nothing(),
        );
        has(
            &words("FT.SEARCH ix x INFIELDS 1 body INFIELDS 1 title VERBATIM"),
            eq("title"),
        );
        has(
            &words("FT.SEARCH ix x INFIELDS 0 VERBATIM"),
            Filter::or(vec![eq("title"), eq("body")]),
        );
    }

    #[test]
    fn a_word_is_also_looked_for_under_its_stem_unless_verbatim_or_nostem() {
        let def = parse_create(&args(
            "FT.CREATE ix ON HASH SCHEMA title TEXT body TEXT NOSTEM old TEXT NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        let eq = |field: &str, word: &str| Filter::eq(field, word);
        let parse = |query: &str, verbatim: bool| {
            parse_query_verbatim(&def, query.as_bytes(), 2, &[], true, verbatim)
                .unwrap_or_else(|e| panic!("{query}: {e:?}"))
        };
        // Stemmed: the word, or its `+stem` (a word of four bytes or more).
        assert_eq!(
            parse("@title:Running", false),
            Filter::or(vec![eq("title", "running"), eq("title", "+run")])
        );
        // NOSTEM, VERBATIM, a short word and a prefix are looked for as written.
        assert_eq!(parse("@body:running", false), eq("body", "running"));
        assert_eq!(parse("@title:running", true), eq("title", "running"));
        assert_eq!(parse("@title:run", false), eq("title", "run"));
        assert_eq!(
            parse("@title:runn*", false),
            Filter::Pattern("title".into(), Pattern::Prefix(b"runn".to_vec()))
        );
        // A bare word is stemmed in the fields that stem.
        assert_eq!(
            parse("running", false),
            Filter::or(vec![
                Filter::or(vec![eq("title", "running"), eq("title", "+run")]),
                eq("body", "running"),
            ])
        );
        // An index from before T164 does not stem.
        let mut older = def.clone();
        older.attributes.iter_mut().for_each(|a| a.stems = false);
        assert_eq!(
            parse_query_verbatim(&older, b"@title:running", 2, &[], true, false).unwrap(),
            eq("title", "running")
        );
    }

    #[test]
    fn params_options_use_spec_texts() {
        let parse_args = |line: &str| {
            let args: Vec<Vec<u8>> = line.split(' ').map(|w| w.as_bytes().to_vec()).collect();
            match parse(&def(), &args) {
                Ok(_) => "OK".to_owned(),
                Err(Reply::Error(e)) => String::from_utf8(e).unwrap(),
            }
        };
        assert_eq!(
            parse_args("FT.SEARCH ix @cat:{$c} PARAMS 2 c red DIALECT 2"),
            "OK"
        );
        assert_eq!(parse_args("FT.SEARCH ix @cat:{red} PARAMS 2 c red"), "OK");
        for (line, text) in [
            (
                "FT.SEARCH ix * PARAMS",
                "Bad arguments for PARAMS: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * PARAMS x",
                "Bad arguments for PARAMS: Could not convert argument to expected type",
            ),
            (
                "FT.SEARCH ix * PARAMS -2 c red",
                "Bad arguments for PARAMS: Value is outside acceptable bounds",
            ),
            (
                "FT.SEARCH ix * PARAMS 4 c red",
                "Bad arguments for PARAMS: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * PARAMS 3 c red d",
                "params needs at least one parameter, each with a name and a value",
            ),
            (
                "FT.SEARCH ix * PARAMS 0",
                "params needs at least one parameter, each with a name and a value",
            ),
            (
                "FT.SEARCH ix * PARAMS 4 c red c blue",
                "Duplicate parameter `c`",
            ),
            (
                "FT.SEARCH ix * PARAMS 2 c red PARAMS 2 d blue",
                "Multiple params are not allowed. Parameters can be defined only once",
            ),
        ] {
            assert_eq!(parse_args(line), text, "{line}");
        }
    }

    fn outcome(line: &str) -> std::result::Result<Search, String> {
        parse(&def(), &args(line)).map_err(|e| match e {
            Reply::Error(text) => String::from_utf8(text).unwrap(),
        })
    }

    #[test]
    fn score_and_key_options_follow_the_spec() {
        for ok in [
            "FT.SEARCH ix * WITHSCORES SCORER BM25 SCORER TFIDF",
            "FT.SEARCH ix * WITHSCORES EXPLAINSCORE",
            "FT.SEARCH ix * TIMEOUT 0 TIMEOUT 100 WITHCOUNT",
            "FT.SEARCH ix * INKEYS 0",
            "FT.SEARCH ix * INKEYS 1 a INKEYS 2 b c",
            "FT.SEARCH ix * WITHSORTKEYS",
            // No stemming in Rations: VERBATIM changes nothing (T104).
            "FT.SEARCH ix * VERBATIM LIMIT 0 1",
        ] {
            assert!(outcome(ok).is_ok(), "{ok}");
        }
        for (line, text) in [
            ("FT.SEARCH ix * SCORER bm25", "No such scorer bm25"),
            (
                "FT.SEARCH ix * SCORER",
                "Bad arguments for SCORER: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * EXPLAINSCORE",
                "EXPLAINSCORE must be accompanied with WITHSCORES",
            ),
            ("FT.SEARCH ix * TIMEOUT", "Need argument for TIMEOUT"),
            (
                "FT.SEARCH ix * TIMEOUT -1",
                "timeout_ms must be from 0 to 9223372036854775807",
            ),
            (
                "FT.SEARCH ix * TIMEOUT x",
                "timeout_ms must be from 0 to 9223372036854775807",
            ),
            (
                "FT.SEARCH ix * INKEYS",
                "Bad arguments for INKEYS: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * INKEYS 3 a",
                "Bad arguments for INKEYS: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * INKEYS x",
                "Bad arguments for INKEYS: Could not convert argument to expected type",
            ),
        ] {
            assert_eq!(outcome(line).err().as_deref(), Some(text), "{line}");
        }
        // The last INKEYS wins.
        let search = outcome("FT.SEARCH ix * INKEYS 1 a INKEYS 2 b c").unwrap();
        assert!(format!("{:?}", search.query).contains("Keys([\"b\", \"c\"])"));
    }

    #[test]
    fn range_and_field_syntax_errors_follow_the_spec() {
        let def = parse_create(&args(
            "FT.CREATE fe ON HASH PREFIX 1 fe: SCHEMA t TAG n NUMERIC",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        #[derive(Debug)]
        enum Want {
            Ok,
            Err(&'static str),
        }
        use Want::{Err, Ok};
        for (dialect, query, want) in [
            (1, "@n:[1 2", Err("Syntax error at offset 6 near 2")),
            (1, "@n:[1 2 3]", Err("Syntax error at offset 9 near 3")),
            (1, "@n:[1]", Err("Syntax error at offset 5 near 1")),
            (1, "@n:[]", Err("Syntax error at offset 4 near n")),
            (1, "@n:[a b]", Err("Syntax error at offset 4 near a")),
            (1, "@t:[a b]", Err("Syntax error at offset 4 near a")),
            (1, "@n:[1 b]", Err("Syntax error at offset 6 near b")),
            (1, "@n:[a 2]", Err("Syntax error at offset 4 near a")),
            (1, "@n:[1 2] (", Err("Syntax error at offset 9 near 2")),
            (1, "@n:[2 1] (", Err("Syntax error at offset 9 near 1")),
            (1, "(", Err("Syntax error at offset 0 near ")),
            (1, "@t:{a} (", Err("Syntax error at offset 7 near a")),
            (1, "@t:{a} )", Err("Syntax error at offset 7 near a")),
            (1, "@n:[1 2]]", Err("Syntax error at offset 8 near 2")),
            (1, "@a-b:{x}", Err("Syntax error at offset 2 near a")),
            (1, "@a.b:{x}", Err("Syntax error at offset 3 near b")),
            (1, "@a,b:{x}", Err("Syntax error at offset 3 near b")),
            (1, "@n:{%a%}", Err("Syntax error at offset 4 near n")),
            (1, "@t:{x | %a%}", Err("Syntax error at offset 8 near x")),
            (1, "@n @t:{a}", Err("Syntax error at offset 3 near t")),
            (1, "@n", Err("Syntax error at offset 0 near n")),
            (1, "@n:", Err("Syntax error at offset 2 near n")),
            (1, "@n:[", Err("Syntax error at offset 3 near n")),
            (1, "@n:[(1]", Err("Syntax error at offset 6 near 1")),
            (1, "@n:[1 (", Err("Syntax error at offset 6 near 1")),
            (1, "@n:[1 2 3 km]", Ok),
            (1, "@n:[1 2 3 u]", Err("Invalid GeoFilter unit")),
            (1, "@n:[1 2 3 4]", Err("Syntax error at offset 10 near 4")),
            (1, "@n:[1 2 3 4 5]", Err("Syntax error at offset 10 near 4")),
            (
                1,
                "@n:[1 2 3 km]]",
                Err("Syntax error at offset 13 near km"),
            ),
            (1, "@n:[1 2 (3 km]", Ok),
            (1, "@n:[(1 2 3 km]", Ok),
            (1, "@n:[a (b]", Err("Syntax error at offset 4 near a")),
            (1, "@n:[a 2 3]", Err("Syntax error at offset 4 near a")),
            (1, "@n:[a 2 $p]", Err("Syntax error at offset 4 near a")),
            (
                1,
                "@n:[VECTOR_RANGE 2 $p]",
                Err("Syntax error at offset 4 near VECTOR_RANGE"),
            ),
            (1, "@zz:[1 2 3 km]", Ok),
            (1, "@t:[1 2 3 km]", Ok),
            (2, "@n:[1 2", Err("Syntax error at offset 6 near 2")),
            (2, "@n:[1 2 3]", Err("Syntax error at offset 9 near 3")),
            (2, "@n:[1]", Ok),
            (2, "@n:[]", Err("Syntax error at offset 4 near n")),
            (2, "@n:[a b]", Err("Syntax error at offset 6 near b")),
            (2, "@t:[a b]", Err("Syntax error at offset 6 near b")),
            (2, "@n:[1 b]", Err("Syntax error at offset 6 near b")),
            (2, "@n:[a 2]", Err("Syntax error at offset 7 near 2")),
            (2, "@n:[1 2] (", Err("Syntax error at offset 9 near 2")),
            (2, "@n:[2 1] (", Err("Syntax error at offset 9 near 1")),
            (2, "(", Err("Syntax error at offset 0 near ")),
            (2, "@t:{a} (", Err("Syntax error at offset 7 near a")),
            (2, "@t:{a} )", Err("Syntax error at offset 7 near a")),
            (2, "@n:[1 2]]", Err("Syntax error at offset 8 near 2")),
            (2, "@a-b:{x}", Err("Unknown field at offset 0 near a")),
            (2, "@a.b:{x}", Err("Unknown field at offset 0 near a")),
            (2, "@a,b:{x}", Err("Unknown field at offset 0 near a")),
            (2, "@n:{%a%}", Err("Syntax error at offset 4 near n")),
            (2, "@t:{x | %a%}", Err("Syntax error at offset 8 near x")),
            (2, "@n @t:{a}", Err("Syntax error at offset 3 near t")),
            (2, "@n", Err("Syntax error at offset 0 near n")),
            (2, "@n:", Err("Syntax error at offset 2 near n")),
            (2, "@n:[", Err("Syntax error at offset 3 near n")),
            (2, "@n:[(1]", Err("Syntax error at offset 6 near 1")),
            (2, "@n:[1 (", Err("Syntax error at offset 6 near 1")),
            (
                2,
                "@n:[1 2 3 km]",
                Err("Expected a geo field at offset 0 near n"),
            ),
            (
                2,
                "@n:[1 2 3 u]",
                Err("Expected a geo field at offset 0 near n"),
            ),
            (2, "@n:[1 2 3 4]", Err("Invalid GeoFilter unit")),
            (2, "@n:[1 2 3 4 5]", Err("Syntax error at offset 12 near 5")),
            (
                2,
                "@n:[1 2 3 km]]",
                Err("Expected a geo field at offset 0 near n"),
            ),
            (2, "@n:[1 2 (3 km]", Err("Syntax error at offset 8 near 2")),
            (2, "@n:[(1 2 3 km]", Err("Syntax error at offset 9 near 3")),
            (2, "@n:[a (b]", Err("Syntax error at offset 6 near a")),
            (2, "@n:[a 2 3]", Err("Syntax error at offset 8 near 3")),
            (
                2,
                "@n:[a 2 $p]",
                Err("Syntax error: expecting vector similarity range command at offset 4 near a"),
            ),
            (
                2,
                "@n:[VECTOR_RANGE 2 $p]",
                Err("Expected a vector field at offset 0 near n"),
            ),
            (
                2,
                "@zz:[1 2 3 km]",
                Err("Unknown field at offset 0 near zz"),
            ),
            (
                2,
                "@t:[1 2 3 km]",
                Err("Expected a geo field at offset 0 near t"),
            ),
        ] {
            let got = parse_query(&def, query.as_bytes(), dialect);
            match (got, want) {
                (std::result::Result::Ok(_), Ok) => {}
                (std::result::Result::Err(Reply::Error(text)), Err(text2)) => {
                    assert_eq!(
                        String::from_utf8_lossy(&text),
                        text2,
                        "{query} (DIALECT {dialect})"
                    );
                }
                (got, want) => panic!("{query} (DIALECT {dialect}): {got:?}, wanted {want:?}"),
            }
        }
        // `@` that starts no name leaves nothing to read; one bound is a range from DIALECT 2.
        assert_eq!(parse_query(&def, b"@", 1).ok(), Some(nothing()));
        assert_eq!(
            parse_query(&def, b"@t:{a} @", 2).ok(),
            parse_query(&def, b"@t:{a}", 2).ok()
        );
        assert_eq!(
            parse_query(&def, b"@n:[7]", 2).ok(),
            parse_query(&def, b"@n:[7 7]", 2).ok()
        );
    }

    /// `=>` and an unclosed `w'…'` in an open tag fail at the token Redis 8.2.3 stopped at
    /// (T134); the replies are Redis's own.
    #[test]
    fn arrows_and_open_wildcards_in_a_tag_follow_the_spec() {
        let def = parse_create(&args(
            "FT.CREATE fe ON HASH PREFIX 1 fe: SCHEMA t TAG n NUMERIC",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));
        for (dialect, query, want) in [
            (1, "@t:{red =>", "Syntax error at offset 8 near >"),
            (2, "@t:{red =>", "Syntax error at offset 8 near >"),
            (1, "@t:{red =>}", "Syntax error at offset 10 near >}"),
            (2, "@t:{red =>}", "Syntax error at offset 8 near >}"),
            (1, "@t:{red=>x}", "Syntax error at offset 9 near x"),
            (2, "@t:{red=>x}", "Syntax error at offset 7 near >x"),
            (1, "@t:{red=>{", "Syntax error at offset 9 near >{"),
            (
                2,
                "@t:{red=>{$weight:2}",
                "Syntax error at offset 7 near >{",
            ),
            (1, "@t:{=>}", "Syntax error at offset 4 near >}"),
            (1, "@t:{x =>=>", "Syntax error at offset 8 near >"),
            (1, "@t:{x=>$", "Syntax error at offset 5 near >$"),
            (2, "@t:{w'a*'", "Syntax error at offset 6 near a*"),
            (2, "@t:{w'a'", "Syntax error at offset 6 near a"),
            (2, "@t:{w'a*", "Syntax error at offset 6 near a"),
            (2, "@t:{x | w'a*'", "Syntax error at offset 10 near a*"),
            (
                1,
                "@t:{red=>{$weight:2}",
                "ERR query attributes is not supported by Rations",
            ),
        ] {
            match parse_query(&def, query.as_bytes(), dialect) {
                Err(Reply::Error(text)) => {
                    assert_eq!(
                        String::from_utf8_lossy(&text),
                        want,
                        "{query} (DIALECT {dialect})"
                    );
                }
                other => panic!("{query} (DIALECT {dialect}): {other:?}"),
            }
        }
    }

    fn search(line: &str) -> Search {
        parse(&def(), &args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"))
    }

    fn rejected(line: &str) -> String {
        match parse(&def(), &args(line)) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{line}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn returned_fields_are_written_with_the_new_option_only_for_a_name_as() {
        let words = |fields: &[(&str, Option<&str>)]| returned_words(fields).join(" ");
        // What every pod reads, byte for byte.
        assert_eq!(words(&[]), "RETURN 0");
        assert_eq!(
            words(&[("title", None), ("price", Some("p")), ("r", None)]),
            "RETURN 5 title price AS p r"
        );
        // An option that a pod which does not know it refuses.
        for (fields, wanted) in [
            (&[("as", None)][..], "RETURNFIELDS 2 as 0"),
            (&[("title", Some("As"))], "RETURNFIELDS 3 title 1 As"),
            (
                &[("title", None), ("AS", Some("1")), ("price", None)],
                "RETURNFIELDS 7 title 0 AS 1 1 price 0",
            ),
        ] {
            assert_eq!(words(fields), wanted);
            let read = read_returned(&args(wanted), 0, RETURN_FIELDS_WORD).unwrap();
            let given: Vec<Returned> = fields
                .iter()
                .map(|(name, shown)| ((*name).to_owned(), shown.map(str::to_owned)))
                .collect();
            assert_eq!(read, (given, args(wanted).len()));
        }
        for bad in ["1 as", "2 as 2", "2 as 1", "3 as 0 title"] {
            assert_eq!(
                rejected(&format!("FT.SEARCH ix * RETURNFIELDS {bad}")),
                "Bad arguments for RETURNFIELDS",
                "{bad}"
            );
        }
    }

    #[test]
    fn options_set_the_page_the_sort_and_the_content() {
        assert_eq!(search("FT.SEARCH ix *").content, Content::All);
        assert_eq!(search("FT.SEARCH ix * NOCONTENT").content, Content::Keys);
        assert_eq!(search("FT.SEARCH ix * RETURN 0").content, Content::Keys);
        // `NOCONTENT` wins over `RETURN`, whichever comes first.
        for line in [
            "FT.SEARCH ix * NOCONTENT RETURN 1 title",
            "FT.SEARCH ix * RETURN 1 title NOCONTENT",
        ] {
            assert_eq!(search(line).content, Content::Keys, "{line}");
        }
        assert_eq!(
            search("FT.SEARCH ix * RETURN 3 r price zz").content,
            Content::Fields(vec![
                ("r".into(), "rank".into()),
                ("price".into(), "price".into()),
                ("zz".into(), "zz".into())
            ])
        );
        // `AS` (any case) answers a field under another name (T155); the count includes the
        // `AS` and the alias, and an index alias or a field the index lacks can be aliased too.
        assert_eq!(
            search("FT.SEARCH ix * RETURN 12 title as t price AS p r AS rank_alias zz As z")
                .content,
            Content::Fields(vec![
                ("t".into(), "title".into()),
                ("p".into(), "price".into()),
                ("rank_alias".into(), "rank".into()),
                ("z".into(), "zz".into()),
            ])
        );
        // One field under two names, and the same pair twice (one field, as without `AS`).
        assert_eq!(
            search("FT.SEARCH ix * RETURN 9 title AS a title AS b title AS a").content,
            Content::Fields(vec![
                ("a".into(), "title".into()),
                ("b".into(), "title".into())
            ])
        );
        let s = search("FT.SEARCH ix * limit 5 7 sortby r DESC dialect 3");
        let expected = Query::new()
            .filter(Filter::All)
            .offset(5)
            .limit(7)
            .sort_by("rank", Order::Desc);
        assert_eq!(format!("{:?}", s.query), format!("{expected:?}"));
        // The default page, the last of a repeated option, and an order word that is optional.
        let s = search("FT.SEARCH ix * SORTBY price LIMIT 1 1 LIMIT 2 2");
        let expected = Query::new()
            .filter(Filter::All)
            .offset(2)
            .limit(2)
            .sort_by("price", Order::Asc);
        assert_eq!(format!("{:?}", s.query), format!("{expected:?}"));
        let s = search("FT.SEARCH ix *");
        assert_eq!(
            format!("{:?}", s.query),
            format!("{:?}", Query::new().filter(Filter::All).limit(10))
        );
    }

    #[test]
    fn bad_options_fail_with_spec_wording() {
        let cases = [
            ("FT.SEARCH ix * LIMIT 0", "LIMIT requires two arguments"),
            (
                "FT.SEARCH ix * LIMIT -1 5",
                "the offset and count of limit must be from 0 to 9223372036854775807",
            ),
            (
                "FT.SEARCH ix * LIMIT 0 18446744073709551615",
                "the offset and count of limit must be from 0 to 9223372036854775807",
            ),
            (
                "FT.SEARCH ix * LIMIT 0 1000001",
                "the count of limit must be at most 1000000",
            ),
            (
                "FT.SEARCH ix * LIMIT a 5",
                "the offset and count of limit must be from 0 to 9223372036854775807",
            ),
            ("FT.SEARCH ix * SORTBY", "Bad SORTBY arguments"),
            (
                "FT.SEARCH ix * SORTBY other",
                "Property `other` not loaded nor in schema",
            ),
            (
                "FT.SEARCH ix * SORTBY note",
                "Property `note` not loaded nor in schema",
            ),
            (
                "FT.SEARCH ix * SORTBY price ASC DESC",
                "Unknown argument `DESC` at position 4 for <main>",
            ),
            (
                "FT.SEARCH ix * FOO",
                "Unknown argument `FOO` at position 1 for <main>",
            ),
            (
                "FT.SEARCH ix * RETURN",
                "Bad arguments for RETURN: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * RETURN x title",
                "Bad arguments for RETURN: Could not convert argument to expected type",
            ),
            (
                "FT.SEARCH ix * RETURN -1 title",
                "Bad arguments for RETURN: Value is outside acceptable bounds",
            ),
            (
                "FT.SEARCH ix * RETURN 2 title",
                "Bad arguments for RETURN: Expected an argument, but none provided",
            ),
            ("FT.SEARCH ix * DIALECT 9", "dialect must be from 1 to 4"),
            ("FT.SEARCH ix * DIALECT", "Need an argument for DIALECT"),
            (
                "FT.SEARCH ix * RETURN 2 title AS",
                "return_fields cannot end with a field named `as`",
            ),
            (
                "FT.SEARCH ix * RETURN 1 AS",
                "ERR a returned field named `as` is not supported by Rations",
            ),
            (
                "FT.SEARCH ix * RETURN 3 title AS as",
                "ERR the name `as` for a returned field is not supported by Rations",
            ),
            (
                "FT.SEARCH ix * RETURN 6 title AS t price AS t",
                "ERR one name for two returned fields is not supported by Rations",
            ),
            (
                "FT.SEARCH ix * RETURN 4 title AS price price",
                "ERR one name for two returned fields is not supported by Rations",
            ),
        ];
        for (line, text) in cases {
            assert_eq!(rejected(line), text, "{line}");
        }
        // INFIELDS, SUMMARIZE and HIGHLIGHT are read (T168); their arguments are checked.
        for (line, text) in [
            (
                "FT.SEARCH ix * INFIELDS",
                "Bad arguments for INFIELDS: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * INFIELDS 2 price",
                "Bad arguments for INFIELDS: Expected an argument, but none provided",
            ),
            (
                "FT.SEARCH ix * SUMMARIZE FRAGS",
                "Bad arguments for SUMMARIZE",
            ),
            (
                "FT.SEARCH ix * HIGHLIGHT TAGS x",
                "Bad arguments for HIGHLIGHT",
            ),
        ] {
            assert_eq!(rejected(line), text, "{line}");
        }
        assert!(rejected("FT.SEARCH ix @zz:{a} FOO").starts_with("Unknown argument"));
    }

    #[test]
    fn ismissing_follows_the_spec() {
        let def = parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA t AS tag TAG INDEXMISSING n NUMERIC INDEXMISSING x TEXT INDEXMISSING p TAG",
        ))
        .unwrap();
        let parse = |query: &str, dialect: u8| parse_query(&def, query.as_bytes(), dialect);
        let ok = |query: &str| parse(query, 2).unwrap_or_else(|e| panic!("{query}: {e:?}"));
        let error = |query: &str, dialect: u8| match parse(query, dialect) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{query}: expected an error, got {other:?}"),
        };
        // The field by its alias, in any case of the function's name, alone or combined.
        assert_eq!(ok("ismissing(@tag)"), Filter::missing("t"));
        assert_eq!(ok("ISMISSING ( @tag )"), Filter::missing("t"));
        assert_eq!(ok("-ismissing(@n)"), Filter::missing("n").negated());
        assert_eq!(
            ok("ismissing(@tag) | ismissing(@x)"),
            Filter::or([Filter::missing("t"), Filter::missing("x")])
        );
        assert_eq!(
            ok("(ismissing(@tag) @p:{a})"),
            Filter::and([Filter::missing("t"), Filter::eq("p", "a")])
        );
        assert_eq!(parse("ismissing(@n)", 3).unwrap(), Filter::missing("n"));
        // Redis's errors, from DIALECT 2 on: the field must exist and have INDEXMISSING.
        assert_eq!(
            error("ismissing(@t)", 2),
            "Unknown field at offset 10 near t"
        );
        assert_eq!(
            error("@p:{a} ismissing(@p)", 2),
            "'ismissing' requires defining the field with 'index_missing' at offset 17 near p"
        );
        // Malformed calls, in both dialects: the offset of the token Redis stopped at and the
        // last word or name it read.
        for dialect in [1, 2] {
            for (query, why) in [
                ("ismissing(@tag", "Syntax error at offset 10 near tag"),
                ("ismissing(", "Syntax error at offset 9 near ismissing"),
                ("ismissing(@", "Syntax error at offset 9 near ismissing"),
                ("ismissing()", "Syntax error at offset 10 near ismissing"),
                ("ismissing($f)", "Syntax error at offset 10 near f"),
                ("ismissing(@$f)", "Syntax error at offset 11 near f"),
                ("ismissing(@tag-x)", "Syntax error at offset 14 near tag"),
            ] {
                assert_eq!(error(query, dialect), why, "{query} DIALECT {dialect}");
            }
        }
        for (query, why) in [
            ("ismissing", "Syntax error at offset 0 near ismissing"),
            ("ismissing @tag", "Syntax error at offset 10 near tag"),
            ("ismissing(tag)", "Syntax error at offset 10 near tag"),
            (
                "ismissing((@tag))",
                "Syntax error at offset 10 near ismissing",
            ),
            ("ismissing(@ tag)", "Syntax error at offset 12 near tag"),
            ("ismissing(@tag:{a})", "Syntax error at offset 14 near tag"),
        ] {
            assert_eq!(error(query, 2), why, "{query}");
        }
        // DIALECT 1 reads `ismissing` as a word: a call fails at its `)`, other forms are
        // full-text search.
        assert_eq!(
            error("ismissing(@tag)", 1),
            "Syntax error at offset 14 near tag"
        );
        assert_eq!(
            error("-ismissing( @n )", 1),
            "Syntax error at offset 15 near n"
        );
        assert_eq!(
            error("ismissing(@zz)", 1),
            "Syntax error at offset 13 near zz"
        );
        for query in ["ismissing", "ismissing(tag)", "ismissing(@tag:{a})"] {
            assert_eq!(
                error(query, 1),
                "ERR full-text search is not supported by Rations",
                "{query}"
            );
        }
        // A longer word is not the function.
        // ... a word, then a field name and a stray `)`, a syntax error there as in Redis.
        assert_eq!(
            error("ismissingx(@tag)", 2),
            "Syntax error at offset 15 near tag"
        );
        // A `\` before a letter is a separator (T136): `ismissing` then the word `x`.
        assert_eq!(
            error("ismissing\\x(@tag)", 2),
            "Syntax error at offset 10 near x"
        );
        // Names as Redis's lexer reads them: any byte outside ASCII punctuation, `_`, and
        // escapes; some punctuation is skipped like a space.
        let def = parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA prénom TAG INDEXMISSING my-f TAG INDEXMISSING t_1 NUMERIC INDEXMISSING",
        ))
        .unwrap();
        let parse = |query: &str, dialect: u8| parse_query(&def, query.as_bytes(), dialect);
        let error = |query: &str, dialect: u8| match parse(query, dialect) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{query}: expected an error, got {other:?}"),
        };
        for (query, field) in [
            ("ismissing(@prénom)", "prénom"),
            ("ismissing(@my\\-f)", "my-f"),
            ("ismissing(, @t_1 ,.)", "t_1"),
            ("ismissing(@t_1!)", "t_1"),
        ] {
            assert_eq!(parse(query, 2), Ok(Filter::missing(field)), "{query}");
        }
        // From DIALECT 2 an unknown field fails as soon as its name is read; one without
        // INDEXMISSING only once the call is whole.
        for (query, dialect, why) in [
            ("ismissing(@my-f)", 2, "Unknown field at offset 10 near my"),
            (
                "ismissing(@zz:{a})",
                2,
                "Unknown field at offset 10 near zz",
            ),
            ("ismissing(@zz", 2, "Unknown field at offset 10 near zz"),
            ("ismissing(@zz", 1, "Syntax error at offset 10 near zz"),
            (
                "ismissing(@t_1,@prénom)",
                2,
                "Syntax error at offset 15 near prénom",
            ),
            ("ismissing(@t_1.x)", 1, "Syntax error at offset 15 near x"),
            ("ismissing(@t_1;)", 2, "Syntax error at offset 14 near t_1"),
            ("ismissing(@,t_1)", 2, "Syntax error at offset 12 near t_1"),
            (
                "ismissing(@prénom)",
                1,
                "Syntax error at offset 18 near prénom",
            ),
            (
                "ismissing(@t_1 ,,)",
                1,
                "Syntax error at offset 17 near t_1",
            ),
        ] {
            assert_eq!(error(query, dialect), why, "{query} DIALECT {dialect}");
        }
    }

    #[test]
    fn indexempty_follows_the_spec() {
        let def = parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA t AS tag TAG INDEXEMPTY x TEXT INDEXEMPTY u TAG y TEXT n NUMERIC z TAG INDEXEMPTY NOINDEX v TEXT NOINDEX w TAG NOINDEX",
        ))
        .unwrap();
        let params = [
            ("e".to_owned(), Vec::new()),
            ("a".to_owned(), b"a".to_vec()),
        ];
        // `fails`: FT.SEARCH without SORTBY, where an empty value fails without INDEXEMPTY.
        let parse = |query: &str, dialect: u8, fails: bool| {
            parse_query_with(&def, query.as_bytes(), dialect, &params, fails)
        };
        let ok = |query: &str, fails: bool| {
            parse(query, 2, fails).unwrap_or_else(|e| panic!("{query}: {e:?}"))
        };
        let error = |query: &str, dialect: u8, fails: bool| match parse(query, dialect, fails) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{query}: expected an error, got {other:?}"),
        };
        let empty =
            "Use `index_empty` in field creation in order to index and query for empty strings";
        for fails in [true, false] {
            // The empty tag: `""`, `''` or one empty parameter alone, spaces around allowed.
            for query in [
                "@tag:{\"\"}",
                "@tag:{''}",
                "@tag:{ \"\" }",
                "@tag:{$e}",
                "@tag:{ $e }",
            ] {
                assert_eq!(ok(query, fails), Filter::eq("t", ""), "{query}");
            }
            assert_eq!(
                ok("@tag:{\"\" | a}", fails),
                Filter::one_of("t", [b"".to_vec(), b"a".to_vec()])
            );
            assert_eq!(ok("-@tag:{$e}", fails), Filter::eq("t", "").negated());
            // An empty parameter with anything else in the tag, or an empty wildcard, finds
            // nothing, as in Redis.
            for query in [
                "@tag:{$e $e}",
                "@tag:{a$e}",
                "@tag:{$e*}",
                "@tag:{*$e}",
                "@tag:{w''}",
                "@tag:{w'$e'}",
            ] {
                assert_eq!(ok(query, fails), nothing(), "{query}");
            }
            // The empty value of a TEXT field.
            for query in ["@x:\"\"", "@x:''", "@x : \"\"", "@x:$e"] {
                assert_eq!(ok(query, fails), Filter::eq("x", ""), "{query}");
            }
            // A TEXT field without INDEXEMPTY fails in every command; a NOINDEX field finds nothing.
            assert_eq!(error("@y:\"\"", 2, fails), empty);
            assert_eq!(error("@x:\"\" | @y:$e", 2, fails), empty);
            assert_eq!(ok("@z:{\"\"}", fails), nothing());
            // NOINDEX without INDEXEMPTY: a TEXT fails, a TAG as any TAG without it.
            assert_eq!(error("@v:\"\"", 2, fails), empty);
            // A tag query on another type fails as such, its empty parameter or not.
            for query in ["@x:{$e}", "@n:{$e}", "@y:{$e}"] {
                let field = &query[1..2];
                assert_eq!(
                    error(query, 2, fails),
                    format!("Expected a tag field at offset 0 near {field}"),
                    "{query}"
                );
            }
            // A `*` after the quotes: Redis's syntax error.
            assert_eq!(
                error("@x:\"\"*", 2, fails),
                "Syntax error at offset 5 near "
            );
            assert_eq!(
                error("@tag:{\"\"*}", 2, fails),
                "Syntax error at offset 8 near "
            );
            // Redis's errors for the other types and an unknown field.
            assert_eq!(
                error("@tag:\"\"", 2, fails),
                "Expected a text field at offset 0 near tag"
            );
            assert_eq!(
                error("@n:$e", 2, fails),
                "Expected a text field at offset 0 near n"
            );
            assert_eq!(
                error("@zz:\"\"", 2, fails),
                "Unknown field at offset 0 near zz"
            );
            assert_eq!(
                error("@x:{\"\"}", 2, fails),
                "Expected a tag field at offset 0 near x"
            );
            // Quoted text in a TEXT field is a phrase (T165); a stopword alone is no node.
            assert_eq!(ok("@x:\"a\"", fails), nothing());
            // `""` with other words in a tag (T120): nothing with INDEXEMPTY; without it,
            // Redis's error where an empty value fails.
            assert_eq!(ok("@tag:{\"\" a}", fails), nothing());
            if fails {
                assert_eq!(error("@u:{a \"\"}", 2, fails), empty);
            } else {
                assert_eq!(ok("@u:{a \"\"}", fails), nothing());
            }
            // DIALECT 1 has no empty values: Redis's syntax errors.
            assert_eq!(
                error("@tag:{\"\"}", 1, fails),
                "Syntax error at offset 6 near tag"
            );
            assert_eq!(
                error("@x:\"\"", 1, fails),
                "Syntax error at offset 4 near x"
            );
        }
        // A TAG without INDEXEMPTY: Redis's error where an empty parameter fails, else nothing.
        assert_eq!(error("@u:{\"\"}", 2, true), empty);
        assert_eq!(error("@u:{$e}", 2, true), empty);
        assert_eq!(ok("@u:{\"\"}", false), nothing());
        assert_eq!(ok("@u:{$e}", false), nothing());
        assert_eq!(error("@w:{\"\"}", 2, true), empty);
        assert_eq!(ok("@w:{\"\"}", false), nothing());
        // DIALECT 1 names the last word it read before the quote.
        assert_eq!(
            error("@tag:{a | \"b\"}", 1, true),
            "Syntax error at offset 10 near a"
        );
    }
}
