//! `suggest_add`, `suggest_get`, `suggest_delete` and `suggest_len` (T169): auto-complete
//! suggestion dictionaries.
//!
//! The ranking is RediSearch's (the owner allowed reading its public source for how it scores
//! and orders suggestions, `docs/DECISIONS.md`); nothing is copied from it. A dictionary is
//! named by a Redis key and holds strings, each with a score (a 32-bit float, as Redis keeps
//! it) and an optional payload. `suggest_get` finds the strings that start with a prefix, folded
//! to lower case, or, with `fuzzy`, that start with something one edit from it; they come back
//! best score first, each score cut by how much longer the string is than the prefix.
//!
//! Storage: the reserved collection [`SUGGESTIONS`] holds one record for each string, keyed by
//! the length of the dictionary's name, the name and the string, with the dictionary and the
//! folded string as tag fields (so a prefix is an index lookup), the score and the payload.
//!
//! A dictionary is a Redis key (T180): the collection [`DICTS`] holds one record named like it,
//! which is what the key calls of the server (delete, exists, list, expire) see, and why a hash
//! call on it fails. The strings of a dictionary carry the expiry of that
//! record, so they go with it.

use crate::collection::Collection;
use crate::query::filter::{Filter, Pattern};
use crate::query::Query;
use crate::schema::{Schema, TagOptions};

use crate::{Error, Result};

fn syntax(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

/// The collection holding the suggestion strings of every dictionary.
pub const SUGGESTIONS: &str = "__rations_suggestions";
/// The collection with one record for each dictionary: the dictionary as a Redis key.
pub const DICTS: &str = "__rations_suggestion_keys";
/// The type of a dictionary's key: the name of the module type RediSearch keeps it in
/// (not checked against a running Redis, `docs/DECISIONS.md`, T180).
pub const TYPE_NAME: &str = "trietype0";
/// The field of a dictionary's record, which has to hold something.
const MARK: &str = "d";
/// The tag field with the name of the dictionary.
const DICT: &str = "__sug_dict";
/// The tag field with the string folded to lower case.
const FOLDED: &str = "__sug_folded";
/// The field with the score, as the four bytes of a little-endian float.
const SCORE: &str = "__sug_score";
/// The field with the payload, absent without one.
const PAYLOAD: &str = "__sug_payload";

/// The longest string, in characters, that a dictionary keeps (Redis ignores a longer one).
const MAX_STRING: usize = 255;
/// The longest prefix, in characters, that `suggest_get` reads.
const MAX_PREFIX: usize = 100;
/// The shortest prefix, in bytes, that `suggest_get` takes (Redis's default).
const MIN_PREFIX: usize = 2;
/// `suggest_get` finds at most this many strings when no `max` says otherwise.
const DEFAULT_MAX: usize = 5;
/// `trim` drops the results that score less than this fraction of the best.
const TRIM_FACTOR: f64 = 10.0;

/// The schema of [`SUGGESTIONS`]: the dictionary and the folded string, each a whole tag.
pub fn schema() -> Schema {
    let whole = TagOptions {
        separator: b',',
        case_sensitive: true,
        fold_sort: false,
        whole: true,
        keep_empty: true,
        words: false,
        stem: false,
        analyzer: None,
    };
    Schema::new().tag(DICT, whole.clone()).tag(FOLDED, whole)
}

/// The record key of `text` in the dictionary `dict`.
fn record_key(dict: &str, text: &str) -> String {
    format!("{}:{dict}{text}", dict.len())
}

/// The dictionary that the record `key` of [`SUGGESTIONS`] belongs to; `None` for a key that is
/// not one of a suggestion string.
///
/// ```
/// use rations::suggest::dictionary_of;
///
/// assert_eq!(dictionary_of("5:nameshello"), Some("names"));
/// assert_eq!(dictionary_of("names"), None);
/// ```
pub fn dictionary_of(key: &str) -> Option<&str> {
    let (len, rest) = key.split_once(':')?;
    rest.get(..len.parse().ok()?)
}

/// `text` as Redis folds it to match: each character to its lower case, when that is one
/// character (Redis folds code point by code point).
fn fold(text: &str) -> String {
    text.chars().map(fold_char).collect()
}

/// A prefix folded the way the dictionary folds its strings.
pub fn fold_prefix(prefix: &str) -> String {
    fold(prefix)
}

fn fold_char(c: char) -> char {
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some(one), None) => one,
        _ => c,
    }
}

/// How many strings the dictionary `dict` holds.
pub fn size(suggestions: Option<&Collection>, dict: &str) -> Result<usize> {
    let Some(collection) = suggestions else {
        return Ok(0);
    };
    let query = Query::new().filter(Filter::eq(DICT, dict)).count_only();
    collection.query(&query).map(|result| result.total as usize)
}

/// A string to add to a dictionary.
pub struct Addition<'a> {
    /// The string.
    pub text: &'a str,
    /// Its score, or what to add to the score it has.
    pub score: f32,
    /// `true`: the score is added to the one the string has.
    pub incr: bool,
    /// The payload to keep with the string, if any.
    pub payload: Option<&'a [u8]>,
}

/// Adds a string to the dictionary `dict` (or changes it), and gives the LSN of the write. A
/// string that is empty or longer than `MAX_STRING` characters is not added (as in Redis).
/// The dictionary's record is created with its first string, and a string takes the expiry the
/// dictionary has.
pub fn add(
    dicts: &Collection,
    suggestions: &Collection,
    dict: &str,
    addition: &Addition<'_>,
) -> Result<Option<u64>> {
    let text = addition.text;
    if text.is_empty() || text.chars().count() > MAX_STRING {
        return Ok(None);
    }
    // What is stored decides what is written, also when it is leaving.
    let mut lsn = None;
    let expiry = match dicts.with_leaving().ttl(dict) {
        Some(left) => left,
        None => {
            // A new dictionary: strings left by one that expired are not part of it.
            lsn = purge(suggestions, dict)?;
            let created = dicts.insert_lsn(dict, &[(MARK, b"1")])?;
            lsn = lsn.max(created);
            None
        }
    };
    let key = record_key(dict, text);
    let existing = suggestions.with_leaving().get(&key);
    let stored = |name: &str| {
        existing
            .as_ref()
            .and_then(|fields| fields.iter().find(|(n, _)| &**n == name))
            .map(|(_, value)| value.clone())
    };
    let old =
        stored(SCORE).and_then(|bytes| <[u8; 4]>::try_from(bytes).ok().map(f32::from_le_bytes));
    let score = match (addition.incr, old) {
        (true, Some(old)) => old + addition.score,
        _ => addition.score,
    };
    // A new payload replaces the old one; none keeps it.
    let payload = addition
        .payload
        .filter(|p| !p.is_empty())
        .map(<[u8]>::to_vec)
        .or_else(|| stored(PAYLOAD));
    let folded = fold(text);
    let score_bytes = score.to_le_bytes();
    let mut fields: Vec<(&str, &[u8])> = vec![
        (DICT, dict.as_bytes()),
        (FOLDED, folded.as_bytes()),
        (SCORE, &score_bytes),
    ];
    if let Some(payload) = payload.as_deref() {
        fields.push((PAYLOAD, payload));
    }
    let written = match expiry {
        Some(left) => suggestions.insert_with_ttl_lsn(&key, &fields, left),
        None => suggestions.insert_lsn(&key, &fields),
    }?;
    Ok(lsn.max(written))
}

/// The record keys of the strings of `dict`, for a write: also of those that are leaving.
fn record_keys(suggestions: &Collection, dict: &str) -> Result<Vec<String>> {
    let query = Query::new()
        .filter(Filter::eq(DICT, dict))
        .fields([SCORE])
        .limit(1 << 30);
    let result = suggestions.with_leaving().query(&query)?;
    Ok(result
        .rows
        .into_iter()
        .map(|row| row.key.to_string())
        .collect())
}

/// Deletes the strings of `dict`; the LSN of the last write.
fn purge(suggestions: &Collection, dict: &str) -> Result<Option<u64>> {
    let mut lsn = None;
    for key in record_keys(suggestions, dict)? {
        lsn = lsn.max(suggestions.delete_lsn(&key).1);
    }
    Ok(lsn)
}

/// Deletes the dictionary `dict` with its strings: whether there was one, and the LSN of the
/// last write.
pub fn delete(
    dicts: Option<&Collection>,
    suggestions: Option<&Collection>,
    dict: &str,
) -> (bool, Option<u64>) {
    let Some(dicts) = dicts else {
        return (false, None);
    };
    let (gone, mut lsn) = dicts.delete_lsn(dict);
    if let Some(suggestions) = suggestions {
        // Strings that stay (a failed read) are swept when a dictionary of the name is made.
        if let Ok(purged) = purge(suggestions, dict) {
            lsn = lsn.max(purged);
        }
    }
    (gone, lsn)
}

/// Gives the strings of `dict` the expiry `at`, or none: the dictionary's record has it already
/// (it was set to expire, or made to stay). The LSN of the last write.
pub fn mirror_expiry(
    suggestions: Option<&Collection>,
    dict: &str,
    at: Option<std::time::SystemTime>,
) -> Option<u64> {
    let suggestions = suggestions?;
    let mut lsn = None;
    for key in record_keys(suggestions, dict).unwrap_or_default() {
        let at = match at {
            Some(at) => suggestions.expire_at_lsn(&key, at).1,
            None => suggestions.persist_lsn(&key).1,
        };
        lsn = lsn.max(at);
    }
    lsn
}

/// Removes a string from the dictionary: whether it was there, and the LSN of the write.
pub fn remove(suggestions: Option<&Collection>, dict: &str, text: &str) -> (bool, Option<u64>) {
    suggestions.map_or((false, None), |c| c.delete_lsn(&record_key(dict, text)))
}

/// A string of a dictionary, as it is stored.
#[derive(Clone, Debug, PartialEq)]
pub struct Candidate {
    /// The string.
    pub text: String,
    /// Its score.
    pub score: f32,
    /// Its payload, if it has one.
    pub payload: Option<Vec<u8>>,
}

/// The strings of `dict` that may match: those whose folded form starts with `prefix`, or
/// every one when `prefix` is `None` (a fuzzy search reads them all).
pub fn candidates(
    suggestions: Option<&Collection>,
    dict: &str,
    prefix: Option<&str>,
) -> Result<Vec<Candidate>> {
    let Some(collection) = suggestions else {
        return Ok(Vec::new());
    };
    let mut filter = Filter::eq(DICT, dict);
    if let Some(prefix) = prefix {
        filter = Filter::and([
            filter,
            Filter::Pattern(
                FOLDED.to_owned(),
                Pattern::Prefix(prefix.as_bytes().to_vec()),
            ),
        ]);
    }
    let query = Query::new()
        .filter(filter)
        .fields([SCORE, PAYLOAD])
        .limit(1 << 30);
    let result = collection.query(&query)?;
    let head = format!("{}:{dict}", dict.len());
    Ok(result
        .rows
        .iter()
        .filter_map(|row| {
            let text = row.key.strip_prefix(head.as_str())?.to_owned();
            let field = |name: &str| {
                row.fields
                    .iter()
                    .find(|(n, _)| &**n == name)
                    .map(|(_, v)| v.clone())
            };
            let score = <[u8; 4]>::try_from(field(SCORE)?)
                .ok()
                .map(f32::from_le_bytes)?;
            Some(Candidate {
                text,
                score,
                payload: field(PAYLOAD),
            })
        })
        .collect())
}

/// A state of Redis's Levenshtein automaton: the cells of the edit-distance row that cost at
/// most the allowed edits, as (position in the query, cost), by position.
type State = Vec<(usize, usize)>;

/// The state after reading `c` (Redis's `SparseAutomaton_Step`).
fn step(query: &[char], max: usize, state: &State, c: char) -> State {
    let mut next: State = Vec::with_capacity(state.len() + 1);
    if let Some(&(0, cost)) = state.first() {
        if cost < max {
            next.push((0, cost + 1));
        }
    }
    for (j, &(at, cost)) in state.iter().enumerate() {
        if at == query.len() {
            break;
        }
        let mut cost = cost;
        if query[at] != c {
            cost += 1;
        }
        if let Some(&(last_at, last_cost)) = next.last() {
            if last_at == at {
                cost = cost.min(last_cost + 1);
            }
        }
        if let Some(&(following, following_cost)) = state.get(j + 1) {
            if following == at + 1 {
                cost = cost.min(following_cost + 1);
            }
        }
        if cost <= max {
            next.push((at + 1, cost));
        }
    }
    next
}

fn accepts(query: &[char], state: &State) -> bool {
    state.last().is_some_and(|&(at, _)| at == query.len())
}

fn cost_of(state: &State) -> usize {
    state.last().map_or(usize::MAX, |&(_, cost)| cost)
}

/// Whether a string starts with something within `max` edits of `query` (both folded), and the
/// cost Redis reports for it: the least, over the states the automaton passes through, of the
/// cost in the last cell of its row (so a string that starts like the query costs 0).
fn matches(query: &[char], max: usize, string: &[char]) -> Option<usize> {
    let mut state: Option<State> = Some(
        (0..=max)
            .filter(|&i| i <= query.len())
            .map(|i| (i, i))
            .collect(),
    );
    let mut path_min = max + 1;
    let mut dist = max + 1;
    let mut matched = false;
    for &c in string {
        let Some(current) = state.take() else {
            // The prefix was accepted earlier: the rest of the string comes along.
            matched = true;
            continue;
        };
        matched = accepts(query, &current);
        if matched {
            dist = cost_of(&current).min(path_min);
        }
        let next = step(query, max, &current, c);
        if next.is_empty() {
            if !matched {
                return None;
            }
            state = None;
            continue;
        }
        if accepts(query, &next) {
            matched = true;
            dist = cost_of(&next).min(path_min);
        }
        path_min = path_min.min(cost_of(&next));
        state = Some(next);
    }
    matched.then_some(dist)
}

/// A string `suggest_get` found, and the score it ranks by.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    /// The string.
    pub text: String,
    /// Its score.
    pub score: f32,
    /// Its payload, if it has one.
    pub payload: Option<Vec<u8>>,
}

/// What `suggest_get` asks for besides the prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GetOptions {
    /// `fuzzy`: also strings within one edit of the prefix.
    pub fuzzy: bool,
    /// `with_scores`: the scores come back with the strings.
    pub with_scores: bool,
    /// `trim`: drop the strings that score far below the best.
    pub trim: bool,
    /// `with_payloads`: the payloads come back with the strings.
    pub with_payloads: bool,
    /// `max`: at most this many strings (five without it).
    pub max: Option<usize>,
}

/// The best `max` of `candidates` for `prefix`, best first, as Redis ranks them:
/// a string whose characters up to its length (and so to the prefix's) equal the folded prefix
/// scores as the biggest integer, one with fuzzy matching loses `e^-2` for each edit, and one
/// longer than the prefix is divided by the square root of one plus the difference in length.
/// `None` for a prefix longer than 100 characters.
pub fn rank(prefix: &str, candidates: Vec<Candidate>, options: &GetOptions) -> Option<Vec<Hit>> {
    let query: Vec<char> = prefix.chars().map(fold_char).collect();
    if query.len() > MAX_PREFIX {
        return None;
    }
    let max = usize::from(options.fuzzy);
    let units = |chars: &[char]| -> Vec<u8> {
        chars
            .iter()
            .flat_map(|&c| (c as u32 as u16).to_le_bytes())
            .collect()
    };
    let query_units = units(&query);
    let mut found: Vec<Hit> = Vec::new();
    for candidate in candidates {
        let stored: Vec<char> = candidate.text.chars().collect();
        let folded: Vec<char> = stored.iter().map(|&c| fold_char(c)).collect();
        let Some(dist) = matches(&query, max, &folded) else {
            continue;
        };
        let length = stored.len();
        // Redis compares as many bytes as the string has characters (not as many characters).
        let same = length == query.len()
            && query_units[..length.min(query_units.len())]
                == units(&stored)[..length.min(query_units.len())];
        let mut score = if same {
            i32::MAX as f32
        } else {
            candidate.score
        };
        if max > 0 {
            score = (f64::from(score) * (-(2.0 * dist as f64)).exp()) as f32;
        }
        let longer = length.abs_diff(prefix.len());
        score = (f64::from(score) / (1.0 + longer as f64).sqrt()) as f32;
        found.push(Hit {
            text: candidate.text,
            score,
            payload: candidate.payload,
        });
    }
    // Best first; strings that score alike by their bytes (Redis keeps the order of its trie).
    found.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.text.cmp(&b.text))
    });
    found.truncate(options.max.unwrap_or(DEFAULT_MAX));
    if options.trim {
        let mut best = 0.0f32;
        let mut keep = found.len();
        for (i, hit) in found.iter().enumerate() {
            if best != 0.0 && f64::from(hit.score) < f64::from(best) / TRIM_FACTOR {
                keep = i;
                break;
            }
            best = best.max(hit.score);
        }
        found.truncate(keep);
    }
    Some(found)
}

/// The `suggest_get` options after the prefix, with Redis's errors.
pub(crate) fn parse_get_options(args: &[Vec<u8>]) -> Result<GetOptions> {
    let mut options = GetOptions::default();
    let mut i = 0;
    while i < args.len() {
        let name = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        match name.as_str() {
            "FUZZY" => options.fuzzy = true,
            "WITHSCORES" => options.with_scores = true,
            "WITHPAYLOADS" => options.with_payloads = true,
            "TRIM" => options.trim = true,
            // Accepted, with no effect: Redis's walk of its trie is not one here.
            "OPTIMIZE" => {}
            "MAX" => {
                let bad = |why: &str| syntax(format!("MAX: {why}"));
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| bad("Expected an argument, but none provided"))?;
                let number = std::str::from_utf8(value)
                    .ok()
                    .and_then(|t| t.parse::<i64>().ok())
                    .ok_or_else(|| bad("Could not convert argument to expected type"))?;
                options.max = Some(
                    usize::try_from(number)
                        .ok()
                        .filter(|&n| n >= 1)
                        .ok_or_else(|| syntax("max must be at least 1"))?,
                );
                i += 1;
            }
            _ => {
                return Err(syntax(format!(
                    "Unrecognized argument: {}",
                    String::from_utf8_lossy(&args[i])
                )))
            }
        }
        i += 1;
    }
    Ok(options)
}

/// The error for a prefix `suggest_get` does not take, or `None` if it takes it.
pub fn check_prefix(prefix: &[u8]) -> Option<Error> {
    if prefix.len() > MAX_PREFIX * 2 {
        return Some(syntax("Invalid query length"));
    }
    if prefix.len() < MIN_PREFIX {
        return Some(syntax(format!(
            "Prefix is too short: '{}' has fewer than {MIN_PREFIX} characters",
            String::from_utf8_lossy(prefix)
        )));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(text: &str, score: f32) -> Candidate {
        Candidate {
            text: text.to_owned(),
            score,
            payload: None,
        }
    }

    fn chars(text: &str) -> Vec<char> {
        text.chars().collect()
    }

    fn words(hits: &[Hit]) -> Vec<&str> {
        hits.iter().map(|h| h.text.as_str()).collect()
    }

    #[test]
    fn the_automaton_accepts_prefixes_within_the_edits_and_costs_what_the_spec_reports() {
        let q = chars("hello");
        // Exact prefixes cost nothing, whatever follows.
        assert_eq!(matches(&q, 0, &chars("hello")), Some(0));
        assert_eq!(matches(&q, 0, &chars("hello world")), Some(0));
        assert_eq!(matches(&q, 0, &chars("help")), None);
        assert_eq!(matches(&q, 0, &chars("hell")), None);
        // One edit: a missing, an extra and a wrong letter.
        assert!(matches(&q, 1, &chars("hellp")).is_some());
        assert!(matches(&q, 1, &chars("helo")).is_some());
        assert!(matches(&q, 1, &chars("heello")).is_some());
        assert_eq!(matches(&q, 1, &chars("hxxlo")), None);
        // The cost is the least, along the path, of the last cell of the automaton's row.
        assert_eq!(matches(&q, 1, &chars("hello")), Some(0));
        assert_eq!(matches(&q, 1, &chars("hellox")), Some(0));
        assert_eq!(matches(&q, 1, &chars("helo")), Some(1));
        assert_eq!(matches(&q, 1, &chars("jello")), Some(1));
        assert_eq!(matches(&q, 1, &chars("hell")), Some(1));
        assert_eq!(matches(&q, 1, &chars("ello")), Some(1));
    }

    #[test]
    fn suggestions_rank_by_score_shortened_by_how_much_longer_they_are() {
        let all = vec![
            cand("hello", 1.0),
            cand("help", 3.0),
            cand("helicopter", 10.0),
            cand("other", 100.0),
        ];
        let hits = rank("hel", all.clone(), &GetOptions::default()).unwrap();
        // 10 / sqrt(8), 3 / sqrt(2), 1 / sqrt(3).
        assert_eq!(words(&hits), ["helicopter", "help", "hello"]);
        assert!((f64::from(hits[0].score) - 10.0 / 8f64.sqrt()).abs() < 1e-5);
        assert!((f64::from(hits[1].score) - 3.0 / 2f64.sqrt()).abs() < 1e-5);
        // The prefix is folded; MAX cuts; an exact string outranks every score.
        let hits = rank(
            "HELP",
            all.clone(),
            &GetOptions {
                max: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(words(&hits), ["help"]);
        assert_eq!(hits[0].score, i32::MAX as f32);
        // TRIM drops what scores a tenth of the best or less.
        let hits = rank(
            "hel",
            all,
            &GetOptions {
                trim: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(words(&hits), ["helicopter", "help", "hello"]);
        let skewed = vec![cand("help", 100.0), cand("hello", 1.0)];
        let hits = rank(
            "hel",
            skewed,
            &GetOptions {
                trim: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(words(&hits), ["help"]);
        // Ties come by the bytes of the string.
        let tied = vec![cand("hex", 1.0), cand("hey", 1.0), cand("hed", 1.0)];
        let hits = rank("he", tied, &GetOptions::default()).unwrap();
        assert_eq!(words(&hits), ["hed", "hex", "hey"]);
        // A prefix that is too long is no query.
        assert!(rank(&"a".repeat(101), vec![], &GetOptions::default()).is_none());
    }

    #[test]
    fn fuzzy_search_divides_by_e_to_twice_the_cost() {
        let all = vec![cand("hello", 1.0), cand("jello", 1.0)];
        let fuzzy = GetOptions {
            fuzzy: true,
            ..Default::default()
        };
        let hits = rank("hello", all, &fuzzy).unwrap();
        // "hello" is the prefix itself: the biggest integer. "jello" costs 1: e^-2.
        assert_eq!(words(&hits), ["hello", "jello"]);
        assert!((f64::from(hits[1].score) - (-2.0f64).exp()).abs() < 1e-6);
    }

    #[test]
    fn options_read_as_specified() {
        let args = |line: &str| -> Vec<Vec<u8>> {
            line.split(' ')
                .filter(|s| !s.is_empty())
                .map(|s| s.as_bytes().to_vec())
                .collect()
        };
        let options =
            parse_get_options(&args("fuzzy WITHSCORES WITHPAYLOADS max 3 TRIM OPTIMIZE")).unwrap();
        assert_eq!(
            options,
            GetOptions {
                fuzzy: true,
                with_scores: true,
                trim: true,
                with_payloads: true,
                max: Some(3)
            }
        );
        let error = |line: &str| match parse_get_options(&args(line)) {
            Err(Error::Syntax(text)) => text,
            other => panic!("{line}: {other:?}"),
        };
        assert_eq!(error("MAX"), "MAX: Expected an argument, but none provided");
        assert_eq!(
            error("MAX x"),
            "MAX: Could not convert argument to expected type"
        );
        assert_eq!(error("MAX 0"), "max must be at least 1");
        assert_eq!(error("MAX -1"), "max must be at least 1");
        assert_eq!(error("BOGUS"), "Unrecognized argument: BOGUS");
        assert!(check_prefix(b"a").is_some());
        assert!(check_prefix(b"ab").is_none());
        assert!(check_prefix(&[b'a'; 201]).is_some());
    }

    #[test]
    fn a_dictionary_keeps_scores_payloads_and_counts_in_its_collection() {
        let db = crate::db::Database::new(crate::db::Config::default());
        let collection = db.create_collection(SUGGESTIONS, schema()).unwrap();
        let dicts = db.create_collection(DICTS, Schema::new()).unwrap();
        let add_it = |dict: &str, text: &str, score: f32, incr: bool, payload: Option<&[u8]>| {
            add(
                &dicts,
                &collection,
                dict,
                &Addition {
                    text,
                    score,
                    incr,
                    payload,
                },
            )
            .unwrap();
        };
        add_it("d", "Hello", 1.0, false, Some(b"p1"));
        add_it("d", "help", 2.0, false, None);
        add_it("other", "hello", 5.0, false, None);
        // Empty and over-long strings are left out.
        add_it("d", "", 1.0, false, None);
        add_it("d", &"x".repeat(256), 1.0, false, None);
        assert_eq!(size(Some(&collection), "d").unwrap(), 2);
        assert_eq!(size(Some(&collection), "other").unwrap(), 1);
        assert_eq!(size(Some(&collection), "none").unwrap(), 0);
        assert_eq!(size(None, "d").unwrap(), 0);
        // INCR adds to the score and keeps the payload; a plain add replaces the score.
        add_it("d", "Hello", 0.5, true, None);
        let found = candidates(Some(&collection), "d", Some("hel")).unwrap();
        let mut found: Vec<(String, f32, Option<Vec<u8>>)> = found
            .into_iter()
            .map(|c| (c.text, c.score, c.payload))
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            found,
            [
                ("Hello".to_owned(), 1.5, Some(b"p1".to_vec())),
                ("help".to_owned(), 2.0, None)
            ]
        );
        add_it("d", "Hello", 9.0, false, Some(b"p2"));
        let found = candidates(Some(&collection), "d", Some("hello")).unwrap();
        assert_eq!(
            found,
            [Candidate {
                text: "Hello".into(),
                score: 9.0,
                payload: Some(b"p2".to_vec())
            }]
        );
        // Strings are case-sensitive entries; the prefix is not.
        add_it("d", "hello", 1.0, false, None);
        assert_eq!(size(Some(&collection), "d").unwrap(), 3);
        // Deleting needs the exact string.
        assert!(!remove(Some(&collection), "d", "HELLO").0);
        assert!(remove(Some(&collection), "d", "hello").0);
        assert!(!remove(Some(&collection), "d", "hello").0);
        assert_eq!(size(Some(&collection), "d").unwrap(), 2);
        // A fuzzy search reads the whole dictionary.
        assert_eq!(candidates(Some(&collection), "d", None).unwrap().len(), 2);
    }
}
