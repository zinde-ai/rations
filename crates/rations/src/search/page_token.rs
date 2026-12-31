//! Page tokens: the place where a page of a search ended, as bytes, bound to that search.
//!
//! A token is `RPT`, a version byte, the name of the index, the fingerprints of the search and of
//! the definition of the index, the [`Position`] of the page's last row, and a CRC-32 of all that.
//! The checksum finds damage, not forgery: a made-up position must still fit the query, which
//! [`Query::after`] checks.
//!
//! [`Query::after`]: crate::query::Query::after

use std::ops::Range;
use std::sync::Arc;

use crate::index::{encode, IndexDef};
use crate::query::parts::{put_bytes, put_f64, put_len, put_sort_value, put_u64, Reader};
use crate::query::position::OrderedBy;
use crate::query::Position;
use crate::score::ScoreStats;
use crate::{Error, Result};

/// The first bytes of a token; the format version follows them.
const MAGIC: &[u8] = b"RPT";
/// The version of the format. The fingerprints are part of it: a change to how one is computed
/// needs a new version too.
const VERSION: u8 = 1;
/// The bytes of the checksum at the end.
const CHECKSUM: usize = 4;

/// The options that only say which part of the result comes back and how it is shown, so they may
/// change from page to page. Every other option is in the fingerprint: a new one is, until it is
/// listed here.
const MAY_CHANGE: &[&str] = &[
    "LIMIT",
    "RETURN",
    super::RETURN_FIELDS_WORD,
    "NOCONTENT",
    "WITHSCORES",
    "EXPLAINSCORE",
    "WITHSORTKEYS",
    "WITHCOUNT",
    "SUMMARIZE",
    "HIGHLIGHT",
    "TIMEOUT",
    "PAGETOKEN",
    "AFTERTOKEN",
];

/// Where a page of a search ended. [`SearchResult::page_token`](super::SearchResult::page_token)
/// gives one if the search asked for it with
/// [`with_page_token`](crate::engine::SearchOptions::with_page_token), and
/// [`after`](crate::engine::SearchOptions::after) returns the documents that follow.
///
/// It is opaque bytes: keep them as they are, send them anywhere, and read them back with
/// [`from_bytes`](PageToken::from_bytes). They are not encrypted. They hold the key of the last
/// document and what it was ordered by: its sort value, or its score and the word statistics
/// behind it, which are large for a pattern that matches many words.
///
/// A token belongs to its index (not to the alias the search named) and its search. The page size
/// and what is returned of each document may change between pages; the query and the options that
/// choose or order the documents must be given again as they were. A change of the definition of the
/// index ends the use of its tokens, as it can change every score.
///
/// ```
/// use rations::db::Config;
/// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
/// use rations::query::Order;
/// use rations::search::PageToken;
///
/// let engine = Rations::new(Config::default());
/// engine.create_index(
///     &IndexDefinition::new("shop").field(IndexField::numeric("price").sortable()),
/// )?;
/// for (key, price) in [("a", "1"), ("b", "2"), ("c", "2"), ("d", "3"), ("e", "4")] {
///     engine.hash_set(key, &[("price", price.as_bytes())])?;
/// }
///
/// let search = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 2);
/// let mut page = engine.search("shop", "*", &search.clone().with_page_token())?;
/// let mut keys = Vec::new();
/// loop {
///     keys.extend(page.documents.iter().map(|document| document.key.clone()));
///     let Some(token) = &page.page_token else { break };
///     // The token can leave the program and come back.
///     let token = PageToken::from_bytes(token.as_bytes())?;
///     page = engine.search("shop", "*", &search.clone().after(&token))?;
/// }
/// assert_eq!(keys, ["a", "b", "c", "d", "e"]);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PageToken {
    bytes: Vec<u8>,
    index: String,
}

impl PageToken {
    /// The token as bytes, for [`from_bytes`](Self::from_bytes).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Reads a token from its bytes. Fails with [`Error::InvalidArgument`] if they are damaged,
    /// cut short or of a version this build does not know. Whether the token fits a search is
    /// checked by the search.
    ///
    /// ```
    /// use rations::search::PageToken;
    /// use rations::Error;
    ///
    /// assert!(matches!(PageToken::from_bytes(b"x"), Err(Error::InvalidArgument(_))));
    /// ```
    pub fn from_bytes(bytes: &[u8]) -> Result<PageToken> {
        let rest = bytes.strip_prefix(MAGIC).ok_or_else(damaged)?;
        let version = *rest.first().ok_or_else(damaged)?;
        if version != VERSION {
            return Err(Error::InvalidArgument(
                "the page token has an unknown version".to_owned(),
            ));
        }
        let (body, sum) = bytes.split_last_chunk::<CHECKSUM>().ok_or_else(damaged)?;
        if crc32fast::hash(body) != u32::from_le_bytes(*sum) {
            return Err(damaged());
        }
        let index = contents(body)?.text().map_err(|_| damaged())?.to_string();
        Ok(PageToken {
            bytes: bytes.to_vec(),
            index,
        })
    }

    /// The name of the index the token belongs to.
    #[doc(hidden)]
    pub fn index(&self) -> &str {
        &self.index
    }

    /// The fingerprints of the token's search and of its index's definition, and its position.
    fn decode(&self) -> Result<(u64, u64, Position)> {
        let body = self
            .bytes
            .len()
            .checked_sub(CHECKSUM)
            .and_then(|end| self.bytes.get(..end))
            .ok_or_else(damaged)?;
        let mut reader = contents(body)?;
        let mut read = || {
            reader.text()?;
            let (fingerprint, definition) = (reader.u64()?, reader.u64()?);
            let position = read_position(&mut reader)?;
            Ok::<_, Error>((fingerprint, definition, position))
        };
        let decoded = read().map_err(|_| damaged())?;
        if !reader.is_empty() {
            return Err(damaged());
        }
        Ok(decoded)
    }
}

fn damaged() -> Error {
    Error::InvalidArgument("the page token is damaged".to_owned())
}

/// What follows the version in `body`, a token without its checksum.
fn contents(body: &[u8]) -> Result<Reader<'_>> {
    let rest = body.get(MAGIC.len() + 1..).ok_or_else(damaged)?;
    Ok(Reader::new(rest))
}

/// The search a token belongs to.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct PagedSearch {
    /// The name of the index, not of an alias.
    index: String,
    /// Of the query and the options.
    fingerprint: u64,
    /// The fingerprint of the definition of the index.
    definition: u64,
}

impl PagedSearch {
    /// The search with the words `args` on the index `def`; `options` are the names of its options
    /// and where each stands in `args`.
    pub(super) fn new(
        def: &IndexDef,
        args: &[Vec<u8>],
        mut options: Vec<(String, Range<usize>)>,
    ) -> Self {
        options.retain(|(name, _)| !MAY_CHANGE.contains(&name.as_str()));
        // The order of different options says nothing; the order of one given twice can.
        options.sort_by(|(a, _), (b, _)| a.cmp(b));
        let mut hash = Fingerprint::new();
        hash.add(args.get(2).map_or(&[][..], Vec::as_slice));
        for (name, at) in options {
            let values = args.get(at.start + 1..at.end).unwrap_or_default();
            hash.add(name.as_bytes());
            hash.add(&(values.len() as u64).to_le_bytes());
            values.iter().for_each(|value| hash.add(value));
        }
        Self {
            index: def.name.clone(),
            fingerprint: hash.0,
            definition: definition_fingerprint(def),
        }
    }

    /// The fingerprint of the definition of the index.
    pub(super) fn definition(&self) -> u64 {
        self.definition
    }

    /// The token for a page of this search that ended at `position`.
    pub(super) fn token(&self, position: &Position) -> PageToken {
        let mut bytes = MAGIC.to_vec();
        bytes.push(VERSION);
        put_bytes(&mut bytes, self.index.as_bytes());
        put_u64(&mut bytes, self.fingerprint);
        put_u64(&mut bytes, self.definition);
        put_position(&mut bytes, position);
        let sum = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&sum.to_le_bytes());
        PageToken {
            bytes,
            index: self.index.clone(),
        }
    }

    /// The position in `token`; fails if the token is of another search.
    pub(super) fn position(&self, token: &PageToken) -> Result<Position> {
        if token.index != self.index {
            return Err(Error::InvalidArgument(
                "the page token belongs to another index".to_owned(),
            ));
        }
        let (fingerprint, definition, position) = token.decode()?;
        if fingerprint != self.fingerprint {
            return Err(Error::InvalidArgument(
                "the page token belongs to another search: the query, the sort and the options \
                 that choose the documents must be those of the first page"
                    .to_owned(),
            ));
        }
        if definition != self.definition {
            return Err(Error::InvalidArgument(
                "the definition of the index has changed since the page token was made: start \
                 again from the first page"
                    .to_owned(),
            ));
        }
        Ok(position)
    }
}

/// The fingerprint of all of `def` but its name: the fields with their options, the analyzers, the
/// default score and what else decides which documents match, their scores and their order. It is
/// of the bytes the definition is stored as, which every pod and later build reads and writes the
/// same.
pub(super) fn definition_fingerprint(def: &IndexDef) -> u64 {
    let mut hash = Fingerprint::new();
    hash.add(&encode(def));
    hash.0
}

/// FNV-1a over byte strings, 64 bits. Written out here because a token crosses builds and
/// platforms, and the hashers of the standard library promise no fixed value.
struct Fingerprint(u64);

impl Fingerprint {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    /// Adds one string: its length first, so that moving a byte to the next string counts.
    fn add(&mut self, bytes: &[u8]) {
        for byte in (bytes.len() as u64).to_le_bytes().iter().chain(bytes) {
            self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

fn put_position(out: &mut Vec<u8>, position: &Position) {
    match &position.by {
        OrderedBy::Key => out.push(0),
        OrderedBy::Sort(values) => {
            out.push(1);
            put_len(out, values.len());
            values.iter().for_each(|value| put_sort_value(out, value));
        }
        OrderedBy::Score { score, stats } => {
            out.push(2);
            put_f64(out, *score);
            match stats {
                None => out.push(0),
                Some(stats) => {
                    out.push(1);
                    put_bytes(out, &stats.encode());
                }
            }
        }
    }
    put_bytes(out, position.key.as_bytes());
}

fn read_position(reader: &mut Reader<'_>) -> Result<Position> {
    let by = match reader.u8()? {
        0 => OrderedBy::Key,
        1 => OrderedBy::Sort(reader.list(Reader::sort_value)?),
        2 => OrderedBy::Score {
            score: reader.f64()?,
            stats: match reader.u8()? {
                0 => None,
                1 => {
                    let stats = ScoreStats::decode(&reader.bytes()?).ok_or_else(damaged)?;
                    Some(Arc::new(stats))
                }
                _ => return Err(damaged()),
            },
        },
        _ => return Err(damaged()),
    };
    Ok(Position {
        by,
        key: reader.text()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::{decode, parse_create};
    use crate::query::sort::SortValue;
    use crate::value::Number;

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    /// The definition of the index `ix` with `schema`, the words of its fields.
    fn def(schema: &str) -> IndexDef {
        let line = format!("FT.CREATE ix ON HASH PREFIX 1 i: SCHEMA {schema}");
        parse_create(&args(&line)).unwrap()
    }

    fn paged() -> PagedSearch {
        PagedSearch::new(&def("title TEXT"), &args("FT.SEARCH ix *"), Vec::new())
    }

    fn positions() -> Vec<Position> {
        let mut stats = ScoreStats::new();
        stats.add_documents(3, 12);
        stats.add_term(b"fox", 1);
        stats.add_term(b"+run", 2);
        let score = |stats| OrderedBy::Score { score: 0.25, stats };
        [
            OrderedBy::Key,
            OrderedBy::Sort(vec![
                None,
                Some(SortValue::Text(b"a\0\xff".to_vec())),
                Some(SortValue::Numeric(Number::new(-1.5).unwrap())),
            ]),
            score(None),
            score(Some(Arc::new(stats))),
        ]
        .map(|by| Position {
            by,
            key: "clé".into(),
        })
        .to_vec()
    }

    /// `body` with the checksum it needs.
    fn sealed(mut body: Vec<u8>) -> Vec<u8> {
        let sum = crc32fast::hash(&body);
        body.extend_from_slice(&sum.to_le_bytes());
        body
    }

    /// Reads bytes as a search does: the token, then its position.
    fn read(bytes: &[u8]) -> Result<Position> {
        paged().position(&PageToken::from_bytes(bytes)?)
    }

    fn assert_refused(bytes: &[u8], what: &str) {
        let read = read(bytes);
        assert!(
            matches!(read, Err(Error::InvalidArgument(_))),
            "{what}: {read:?}"
        );
    }

    #[test]
    fn a_token_reads_back_as_it_was_made() {
        for position in positions() {
            let token = paged().token(&position);
            let back = PageToken::from_bytes(token.as_bytes()).unwrap();
            assert_eq!((&back, back.index()), (&token, "ix"));
            assert_eq!(paged().position(&back).unwrap(), position);
        }
    }

    #[test]
    fn damaged_bytes_are_refused_with_and_without_a_right_checksum() {
        for position in positions() {
            let bytes = paged().token(&position).as_bytes().to_vec();
            let body = &bytes[..bytes.len() - CHECKSUM];
            for cut in 0..bytes.len() {
                assert_refused(&bytes[..cut], "cut");
            }
            for cut in 0..body.len() {
                assert_refused(&sealed(body[..cut].to_vec()), "cut and sealed");
            }
            assert_refused(&[&bytes[..], b"x"].concat(), "trailing");
            assert_refused(&sealed([body, b"x"].concat()), "trailing and sealed");
            for at in 0..bytes.len() {
                for flip in [0x01, 0x80, 0xff] {
                    let mut bad = bytes.clone();
                    bad[at] ^= flip;
                    assert_refused(&bad, "flipped");
                    // Sealed again it may be a token of another place, but never a panic.
                    if at < body.len() {
                        bad.truncate(body.len());
                        let _ = read(&sealed(bad));
                    }
                }
            }
        }
        let mut other = paged().token(&positions()[0]).as_bytes().to_vec();
        other[MAGIC.len()] = VERSION + 1;
        let error = PageToken::from_bytes(&other).unwrap_err().to_string();
        assert!(error.contains("unknown version"), "{error}");
    }

    /// A made-up token with the right index, fingerprint and checksum: the query checks its
    /// position, and no position makes the search panic.
    #[test]
    fn a_forged_position_is_refused_by_the_query_or_harmless() {
        use crate::db::Config;
        use crate::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
        use crate::query::Order;

        let engine = Rations::new(Config::default());
        let index = IndexDefinition::new("ix")
            .field(IndexField::text("title"))
            .field(IndexField::numeric("price").sortable());
        engine.create_index(&index).unwrap();
        for key in ["a", "b", "c"] {
            let fields = [("title", &b"red fox"[..]), ("price", b"1")];
            engine.hash_set(key, &fields).unwrap();
        }
        for options in [
            SearchOptions::new().limit(0, 1),
            SearchOptions::new()
                .limit(0, 1)
                .sort_by("price", Order::Asc),
        ] {
            let search = |token: &PageToken| {
                let options = options.clone().with_scores().after(token);
                engine.search("ix", "red", &options)
            };
            let first = options.clone().with_page_token();
            let token = engine.search("ix", "red", &first).unwrap().page_token;
            let token = token.unwrap();
            assert!(search(&token).is_ok());
            let (fingerprint, definition, _) = token.decode().unwrap();
            let paged = PagedSearch {
                index: "ix".to_owned(),
                fingerprint,
                definition,
            };
            // Another order, or a sort by another number or type of values.
            for position in positions().iter().take(2) {
                let forged = search(&paged.token(position));
                assert!(
                    matches!(forged, Err(Error::InvalidArgument(_))),
                    "{forged:?}"
                );
            }
            let text = Position {
                by: OrderedBy::Sort(vec![Some(SortValue::Text(b"1".to_vec()))]),
                key: "a".into(),
            };
            assert!(search(&paged.token(&text)).is_err());
            let body = &token.as_bytes()[..token.as_bytes().len() - CHECKSUM];
            for at in 0..body.len() {
                for flip in [0x01, 0x80, 0xff] {
                    let mut bad = body.to_vec();
                    bad[at] ^= flip;
                    let refused = match PageToken::from_bytes(&sealed(bad)) {
                        Ok(token) => search(&token).err(),
                        Err(error) => Some(error),
                    };
                    assert!(matches!(refused, None | Some(Error::InvalidArgument(_))));
                }
            }
        }
    }

    #[test]
    fn a_count_beyond_the_data_is_refused() {
        let mut body = MAGIC.to_vec();
        body.push(VERSION);
        put_bytes(&mut body, b"ix");
        put_u64(&mut body, paged().fingerprint);
        put_u64(&mut body, paged().definition);
        body.push(1);
        put_u64(&mut body, u64::MAX);
        assert_refused(&sealed(body), "count");
    }

    /// The options of `line`, one argument each.
    fn of(line: &str) -> u64 {
        let args = args(line);
        let options = (3..args.len())
            .step_by(2)
            .map(|i| (String::from_utf8_lossy(&args[i]).into_owned(), i..i + 2))
            .collect();
        PagedSearch::new(&def("title TEXT"), &args, options).fingerprint
    }

    #[test]
    fn the_fingerprint_covers_every_option_not_known_to_be_harmless() {
        let base = of("FT.SEARCH ix * DIALECT 2 FILTER a");
        assert_eq!(base, of("FT.SEARCH ix * FILTER a DIALECT 2"));
        assert_eq!(base, of("FT.SEARCH ix * DIALECT 2 TIMEOUT 5 FILTER a"));
        for other in [
            "FT.SEARCH ix x DIALECT 2 FILTER a",
            "FT.SEARCH ix * DIALECT 2 FILTER b",
            "FT.SEARCH ix * DIALECT 2",
            "FT.SEARCH ix * DIALECT 2 FILTER a NEWOPTION x",
        ] {
            assert_ne!(base, of(other), "{other}");
        }
        // One option twice: the last may count, so the order does.
        assert_ne!(
            of("FT.SEARCH ix * SORTBY a SORTBY b"),
            of("FT.SEARCH ix * SORTBY b SORTBY a")
        );
    }

    /// The definition a pod reads back from its store has the fingerprint of the one created, and
    /// every part but the name counts.
    #[test]
    fn the_fingerprint_covers_the_definition_of_the_index() {
        let base = def("title TEXT price NUMERIC SORTABLE");
        let of = definition_fingerprint;
        let stored = decode("other", &encode(&base)).unwrap();
        assert_eq!(of(&stored), of(&base));
        for schema in [
            "title TEXT",
            "title TEXT price NUMERIC",
            "price NUMERIC SORTABLE title TEXT",
            "title TEXT NOSTEM price NUMERIC SORTABLE",
            "title TEXT WEIGHT 2 price NUMERIC SORTABLE",
            "title TAG price NUMERIC SORTABLE",
            "title TEXT price NUMERIC SORTABLE body TEXT",
        ] {
            assert_ne!(of(&def(schema)), of(&base), "{schema}");
        }
        let mut scored = base.clone();
        scored.default_score = 0.5;
        let mut prefixed = base.clone();
        prefixed.prefixes.push("j:".to_owned());
        let mut options = base.clone();
        options.options = 1;
        for other in [scored, prefixed, options] {
            assert_ne!(of(&other), of(&base), "{other:?}");
        }
        // The languages of a field, their analyzers and their order.
        let versions = [
            "en english es standard",
            "en english es english",
            "en english pt standard",
            "es standard en english",
        ]
        .map(|languages| of(&def(&format!("title TEXT LANGUAGEVERSIONS 2 {languages}"))));
        for (i, version) in versions.iter().enumerate() {
            assert!(!versions[..i].contains(version), "{i}");
        }
        // A version is not a plain field of that name.
        let one = def("title TEXT LANGUAGEVERSIONS 1 en english");
        assert_ne!(of(&one), of(&def("title.en TEXT ANALYZER english")));
        // Another definition of an analyzer with the same name.
        let ngram = |max| {
            let mut def = base.clone();
            let tokenizer = crate::analyzer::Tokenizer::Ngram { min: 2, max };
            let filters = Vec::new();
            let analyzer = crate::analyzer::AnalyzerDef { tokenizer, filters };
            def.analyzers.push(("grams".to_owned(), analyzer));
            of(&def)
        };
        assert_ne!(ngram(3), ngram(4));
    }

    /// Tokens outlive a build: if one of these values changes, the version must too.
    #[test]
    fn the_fingerprint_is_the_same_on_every_build() {
        let mut hash = Fingerprint::new();
        hash.0 = (hash.0 ^ u64::from(b'a')).wrapping_mul(0x0000_0100_0000_01b3);
        assert_eq!(hash.0, 0xaf63_dc4c_8601_ec8c, "FNV-1a of `a`");
        assert_eq!(of("FT.SEARCH ix * DIALECT 2"), 0x9370_5628_31d4_6bb5);
        let def = def("title TEXT WEIGHT 2 price NUMERIC SORTABLE");
        assert_eq!(definition_fingerprint(&def), 0x8211_89c5_d2ea_0977);
    }
}
