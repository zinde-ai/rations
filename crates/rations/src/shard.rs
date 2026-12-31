//! Shards: a slice of a collection holding its records and the index over exactly those records.
//!
//! A [`Shard`] keeps the records and the value dictionaries of its indexed fields in one
//! structure. Every write compares the record's old and new values and updates the
//! dictionaries in the same call, so when a write returns the index is exact:
//! there are no stale entries and nothing is left for a background job.
//!
//! There is no locking here: the collection that owns a shard synchronises access.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use roaring::RoaringBitmap;

use crate::analyzer::Language;
use crate::collection::RecordInput;
use crate::deadline::{self, Deadline};
use crate::dict::{NumericDict, PlainValues, RecordSet, TextDict};
use crate::error::{Error, Result};
use crate::leaving::{Leaving, LeavingRule, View};
use crate::memory::{self, make_room, MemoryEstimate, FEW, SAMPLE};
use crate::query::filter::{Filter, Pattern};
use crate::query::sort::{SortIndex, SortValue};
use crate::query::{Query, Row, ScoreSpec};
use crate::schema::{FieldNames, FieldType, ResolvedSchema, TagOptions};
use crate::score::{DocTerms, DocWords, Explain, ScoreNode, ScoreStats};
use crate::score_tree::{Form, ScoreTree, Writing};
use crate::value::{FieldId, Number, RecordId, ValueId};
use crate::word_counts::{CountedToken, Occurrences, TokenCount, WordCounts};

mod copy;
mod scores;

pub(crate) use copy::Room;

/// The index of one indexed field: its dictionary and the records that have the field.
#[derive(Debug)]
struct FieldIndex {
    dict: Dict,
    /// Records that have this field (for `Exists` / `Missing`).
    present: RoaringBitmap,
    /// For a [`FieldType::Tag`] field: its tokens, which `Eq` and `In` match. The stored
    /// value stays in `dict`, which sorting and grouping use.
    tags: Option<TagIndex>,
}

impl FieldIndex {
    /// The folded values of a [`fold_sort`](TagOptions::fold_sort) tag field.
    fn folded(&self) -> Option<&TextDict> {
        self.tags.as_ref().and_then(|tags| tags.folded.as_ref())
    }

    /// The records whose value matches `value`: by token for a tag field.
    fn matching_bitmap(&self, value: &[u8]) -> Result<Option<&RecordSet>> {
        match &self.tags {
            Some(tags) => Ok(tags.matching(value, self.token_dict())),
            None => self.dict.matching_bitmap(value),
        }
    }

    /// The tokens of a tag field with the records holding each: its own token index, or
    /// for a field whose tokens are its stored values, the value dictionary.
    fn token_dict(&self) -> Option<&TextDict> {
        match (&self.tags, &self.dict) {
            (
                Some(TagIndex {
                    tokens: Some(tokens),
                    ..
                }),
                _,
            ) => Some(tokens),
            (Some(_), Dict::Text(dict)) => Some(dict),
            _ => None,
        }
    }
}

impl FieldIndex {
    /// About how much memory the field takes: the stored values are data, all else is index.
    fn memory_estimate(&self) -> MemoryEstimate {
        let mut estimate = match &self.dict {
            Dict::Text(dict) => dict.memory_estimate(),
            Dict::Numeric(dict) => dict.memory_estimate(),
        };
        estimate += MemoryEstimate::new(0, memory::bitmap(&self.present));
        let tags = self.tags.iter();
        for dict in tags.flat_map(|tags| tags.tokens.iter().chain(&tags.folded)) {
            estimate += dict.memory_estimate().as_index();
        }
        if let Some(counts) = self.tags.as_ref().and_then(|tags| tags.counts.as_ref()) {
            estimate += counts.memory_estimate();
        }
        estimate
    }
}

/// The expiry time of a record that has none; snapshots write the same.
const NEVER: u64 = u64::MAX;

/// What a score makes of a part of a filter that adds nothing.
const FLAT: ScoreTree<'static> = ScoreTree::Fixed(ScoreNode::Flat);

/// A field matched by words, as a score reads it.
struct ScoredField<'a> {
    id: FieldId,
    index: &'a FieldIndex,
    options: &'a TagOptions,
}

impl<'a> ScoredField<'a> {
    /// The documents with any of `tokens`, as the field stores them: a word, a word and its
    /// stem, a stem alone, or several words.
    fn any_of(&self, tokens: &[Vec<u8>]) -> ScoreTree<'a> {
        match tokens {
            // The analyzer dropped the word as a stopword, but not its stem.
            [stem] if self.has_stems() && stem.starts_with(b"+") => self.word(None, Some(stem)),
            [word] => self.word(Some(word), None),
            _ => self.stemmed(tokens).unwrap_or_else(|| {
                let one = |token| self.word(Some(token), None);
                ScoreTree::each(tokens.iter().map(one).collect())
            }),
        }
    }

    /// The word and stem that `tokens` are, if the field has stems.
    fn stemmed(&self, tokens: &[Vec<u8>]) -> Option<ScoreTree<'a>> {
        let [word, stem] = tokens else {
            return None;
        };
        (self.has_stems() && stem.starts_with(b"+") && !word.starts_with(b"+"))
            .then(|| self.word(Some(word), Some(stem)))
    }

    fn has_stems(&self) -> bool {
        self.options.stem
            || (self.options.analyzer.as_ref()).is_some_and(|analyzer| analyzer.stems())
    }

    fn word(&self, word: Option<&Vec<u8>>, stem: Option<&Vec<u8>>) -> ScoreTree<'a> {
        let dict = self.index.token_dict();
        let holders = word
            .into_iter()
            .chain(stem)
            .filter_map(|token| dict?.bitmap(token))
            .collect();
        ScoreTree::word(
            self.id,
            Form {
                word: word.cloned(),
                stem: stem.cloned(),
                stemmer: match &self.options.analyzer {
                    Some(analyzer) => analyzer.stemmer(),
                    None => self.options.stem.then_some(Language::English),
                },
                writing: Writing::of(self.options),
                holders,
            },
        )
    }
}

/// The token index of one tag field: each token of its values, with the records holding it.
#[derive(Debug)]
struct TagIndex {
    options: TagOptions,
    /// `None` for a case-sensitive whole-value field: its only token is the stored value
    /// itself, so the field's value dictionary serves as its token index (T108).
    tokens: Option<TextDict>,
    /// For a [`fold_sort`](TagOptions::fold_sort) field: each folded whole value with the
    /// records holding it, which sorting and grouping use instead of the stored values.
    folded: Option<TextDict>,
    /// For a word field (T167): how many words its values hold together, a word counted each
    /// time it occurs, stopwords left out. A value adds its words when a record takes it and
    /// takes them off when the record lets it go, so the count is of the stored values.
    length: u64,
    /// For a word field: the length of each stored value and how often its tokens occur in it, by
    /// the value's id in the value dictionary. `None` for any other field.
    counts: Option<WordCounts>,
}

impl TagIndex {
    fn new(options: TagOptions) -> Self {
        let tokens = (!(options.whole && options.case_sensitive)).then(TextDict::new);
        TagIndex {
            counts: (options.words && tokens.is_some()).then(WordCounts::default),
            tokens,
            folded: options.fold_sort.then(TextDict::new),
            options,
            length: 0,
        }
    }

    /// Adds `record` under the folded form of `value` unless it is already there (an
    /// update to a value that folds the same). Returns whether it was added.
    fn add_folded(&mut self, value: &[u8], record: RecordId) -> Result<bool> {
        let Some(folded) = &mut self.folded else {
            return Ok(false);
        };
        let key = self.options.fold(value);
        if folded
            .bitmap(&key)
            .is_some_and(|records| records.contains(record.0))
        {
            return Ok(false);
        }
        folded.add(&key, record)?;
        Ok(true)
    }

    fn remove_folded(&mut self, value: &[u8], keep: Option<&[u8]>, record: RecordId) {
        let Some(folded) = &mut self.folded else {
            return;
        };
        let key = self.options.fold(value);
        if keep.is_some_and(|k| self.options.fold(k) == key) {
            return;
        }
        if let Some(id) = folded.id(&key) {
            folded.remove(id, record);
        }
    }

    /// How many words the stored value `id`, which is `value`, has: 0 in a field that is not
    /// matched by words.
    fn word_count(&self, id: ValueId, value: &[u8]) -> u64 {
        match &self.counts {
            Some(counts) => u64::from(counts.length(id)),
            None => self.options.word_count(value),
        }
    }

    /// Adds `record` under every token of the stored value `id`, which is `value`, that it is not
    /// already under (a record that is being updated is still under its old value's tokens), or
    /// under none of them if one cannot be added. Keeps the word counts of a value that is new.
    fn add(&mut self, id: ValueId, value: &[u8], record: RecordId) -> Result<()> {
        let folded = self.add_folded(value, record)?;
        if let Err(e) = self.add_tokens(id, value, record) {
            if folded {
                self.remove_folded(value, None, record);
            }
            return Err(e);
        }
        self.length += self.word_count(id, value);
        Ok(())
    }

    fn add_tokens(&mut self, id: ValueId, value: &[u8], record: RecordId) -> Result<()> {
        let Some(tokens) = &mut self.tokens else {
            return Ok(());
        };
        let analysis = self.options.analysis(value);
        let mut added: Vec<ValueId> = Vec::new();
        let mut listed = Vec::new();
        for (token, occurs) in &analysis.tokens {
            let known = tokens.id(token).filter(|&known| {
                let records = tokens.records(known);
                records.is_some_and(|records| records.contains(record.0))
            });
            let token_id = match known.map_or_else(|| tokens.add(token, record), Ok) {
                Ok(token_id) => token_id,
                Err(e) => {
                    for token in added {
                        tokens.remove(token, record);
                    }
                    return Err(e);
                }
            };
            if known.is_none() {
                added.push(token_id);
            }
            if *occurs != Occurrences::once(token) {
                listed.push(TokenCount {
                    token: token_id,
                    occurs: *occurs,
                });
            }
        }
        if let Some(counts) = self.counts.as_mut().filter(|counts| !counts.has(id)) {
            counts.set(id, analysis.length, listed);
        }
        Ok(())
    }

    /// Removes `record` from the tokens of the stored value `id`, which is `value`, that `keep`, the
    /// record's other value of this field (the new value of an update, or the old one when a write
    /// is undone), does not have.
    fn remove(&mut self, id: ValueId, value: &[u8], keep: Option<&[u8]>, record: RecordId) {
        self.length = self.length.saturating_sub(self.word_count(id, value));
        self.remove_folded(value, keep, record);
        if self.tokens.is_none() {
            return;
        }
        let kept = keep.map(|k| self.options.tokens(k)).unwrap_or_default();
        for token in self.options.tokens(value) {
            if kept.binary_search(&token).is_err() {
                self.remove_token(&token, record);
            }
        }
    }

    fn remove_token(&mut self, token: &[u8], record: RecordId) {
        if let Some(tokens) = &mut self.tokens {
            if let Some(id) = tokens.id(token) {
                tokens.remove(id, record);
            }
        }
    }

    /// The records under the token `value` normalizes to, looked up in `tokens`, the
    /// field's [token dictionary](FieldIndex::token_dict).
    fn matching<'a>(&self, value: &[u8], tokens: Option<&'a TextDict>) -> Option<&'a RecordSet> {
        tokens?.bitmap(&self.options.normalize(value))
    }
}

#[derive(Debug)]
enum Dict {
    Text(TextDict),
    Numeric(NumericDict),
}

impl Dict {
    fn matching_bitmap(&self, value: &[u8]) -> Result<Option<&RecordSet>> {
        Ok(match self {
            Self::Text(dict) => dict.bitmap(value),
            Self::Numeric(dict) => dict.bitmap(Number::parse(value)?),
        })
    }
}

/// One stored record.
#[derive(Debug)]
struct Record {
    key: Arc<str>,
    /// `(field, value)` pairs sorted by field id, each field at most once.
    fields: Box<[(FieldId, ValueId)]>,
}

/// A field value borrowed from a shard, as stored.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum StoredValue<'a> {
    /// A text or unindexed value: its bytes.
    Bytes(&'a [u8]),
    /// A numeric value. Its bytes are its canonical form, `Number`'s `Display`.
    Number(Number),
}

impl StoredValue<'_> {
    /// The length of [`to_bytes`](Self::to_bytes), found without allocating.
    pub(crate) fn len(self) -> usize {
        struct Count(usize);
        impl std::fmt::Write for Count {
            fn write_str(&mut self, s: &str) -> std::fmt::Result {
                self.0 += s.len();
                Ok(())
            }
        }
        match self {
            StoredValue::Bytes(bytes) => bytes.len(),
            StoredValue::Number(n) => {
                let mut count = Count(0);
                // Counting does not fail.
                let _ = std::fmt::Write::write_fmt(&mut count, format_args!("{n}"));
                count.0
            }
        }
    }

    /// The value's bytes, as `get` and queries return them.
    pub(crate) fn to_bytes(self) -> Vec<u8> {
        match self {
            StoredValue::Bytes(bytes) => bytes.to_vec(),
            StoredValue::Number(n) => n.to_string().into_bytes(),
        }
    }
}

/// One record handed out by [`Shard::export`], borrowed from the shard.
pub(crate) struct ExportedRecord<'a> {
    /// The record's key.
    pub(crate) key: &'a str,
    /// Its expiry time in milliseconds since the Unix epoch, if it has one.
    pub(crate) expires_at: Option<u64>,
    fields: &'a [(FieldId, ValueId)],
    names: &'a [Option<Arc<str>>],
    shard: &'a Shard,
}

impl<'a> ExportedRecord<'a> {
    /// The record's fields as `(name, value)` pairs, in field id order.
    pub(crate) fn fields(&self) -> impl Iterator<Item = (&'a str, StoredValue<'a>)> + '_ {
        self.fields.iter().filter_map(|&(field, value)| {
            let name = self.names.get(usize::try_from(field.0).ok()?)?.as_deref()?;
            Some((name, self.shard.stored_value(field, value)?))
        })
    }
}

/// How a pattern reads the dictionary of a field.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PatternScan {
    /// The pattern as the words of the field are written: in lower case unless the field keeps
    /// the case.
    pattern: Pattern,
    /// Whether the empty token is no match.
    skip_empty: bool,
    /// Whether `+stem` tokens are no match.
    skip_stems: bool,
}

impl PatternScan {
    /// Calls `visit` with every entry of `dict` that the pattern matches.
    fn run<'a>(
        &self,
        dict: &'a TextDict,
        deadline: Deadline,
        mut visit: impl FnMut(crate::dict::EntryRef<'a, [u8]>),
    ) -> Result<()> {
        deadline.check()?;
        // Values sort byte-wise, so only those that start with the pattern's
        // literal prefix are read; a suffix or contains pattern reads them all.
        for (i, entry) in dict.with_prefix(&self.pattern.literal_prefix()).enumerate() {
            deadline.at(i)?;
            let skipped = match entry.value.first() {
                None => self.skip_empty,
                Some(first) => self.skip_stems && *first == b'+',
            };
            if !skipped && self.pattern.matches(entry.value) {
                visit(entry);
            }
        }
        deadline.check()
    }
}

/// Which fields a query copies out of a shard for each row.
pub(crate) enum RowFields {
    /// Every field of the record.
    All,
    /// No fields.
    None,
    /// These fields, in this order, with their names resolved once per query.
    Named(Vec<(FieldId, Arc<str>)>),
}

/// A value checked and ready to be written.
#[derive(Debug, Clone)]
enum Val {
    Text(Vec<u8>),
    Numeric(Number),
    Plain(Vec<u8>),
}

/// The checked fields of one write.
#[derive(Debug, Default)]
struct Prepared<'a> {
    /// Fields whose names already have an id.
    known: BTreeMap<FieldId, Val>,
    /// Fields whose names are not interned yet, each name once, in order of first
    /// appearance, with its last value. Schema fields are always interned, so these
    /// are all plain (unindexed) fields. They are interned only when nothing else in
    /// the write can fail, so a failed write adds no name.
    new: Vec<(&'a str, Vec<u8>)>,
}

/// A slice of a collection: its records and the index over exactly those records.
///
/// ```
/// use std::sync::Arc;
/// use rations::schema::{FieldNames, Schema};
/// use rations::shard::Shard;
///
/// let names = Arc::new(FieldNames::new());
/// let schema = Schema::new().text("color").numeric("price").resolve(&names)?;
/// let mut shard = Shard::new(schema, names);
///
/// shard.insert("car:1", &[("color", b"red"), ("price", b"10.50"), ("note", b"new")])?;
/// assert!(shard.exists("car:1"));
/// let fields = shard.get("car:1").unwrap();
/// assert!(fields.contains(&("price".into(), b"10.5".to_vec()))); // canonical number
///
/// // A bad number rejects the whole write.
/// assert!(shard.set_fields("car:1", &[("price", b"cheap")]).is_err());
/// assert!(shard.delete("car:1"));
/// assert_eq!(shard.len(), 0);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct Shard {
    names: Arc<FieldNames>,
    schema: ResolvedSchema,
    keys: HashMap<Arc<str>, RecordId>,
    records: Vec<Option<Record>>,
    free: Vec<u32>,
    live: RoaringBitmap,
    indexes: BTreeMap<FieldId, FieldIndex>,
    plain: PlainValues,
    /// The expiry time (milliseconds since the Unix epoch) of each record by its id, or [`NEVER`].
    /// Empty until the shard gets its first expiry, and no longer than the highest id that had one.
    expires: Vec<u64>,
    /// The same expiries ordered by `(expires_at, RecordId)`. Due records
    /// are read from its front; nothing else ever scans it.
    queue: BTreeSet<(u64, RecordId)>,
    /// The records that reads leave out, if the collection has a rule for them.
    leaving: Option<Box<Leaving>>,
    /// Bumped by every public write entry point. A reader that saw epoch `e` under a
    /// read lock and finds `e` again under a later read lock knows the shard did not
    /// change in between (T019: sorted queries copy rows in a second step).
    epoch: u64,
    /// How often a copy took the place of the shard, which gave its records new ids.
    numbering: u64,
    /// Whether a new record gets an id after all others, instead of a free one.
    appends: bool,
    /// Present while the shard is [copied](Shard::begin_copy).
    copying: Option<Box<copy::Copying>>,
    /// Tests only: pretend the record id space ends here, to reach
    /// `DictionaryFull("records")` cheaply.
    #[cfg(test)]
    record_limit: Option<u32>,
}

/// Scores rows of one query that a shard holds.
pub(crate) struct RowScorer<'a> {
    shard: &'a Shard,
    spec: &'a ScoreSpec,
    stats: &'a ScoreStats,
    view: View,
    node: ScoreTree<'a>,
    reader: scores::ScoreReader<'a>,
}

impl RowScorer<'_> {
    /// Fills in the score (and explanation) of `rows`, all of them among the keys that the scorer
    /// was made for; a row whose record is gone or not seen by the view keeps none.
    pub(crate) fn score<'r>(&self, rows: impl Iterator<Item = &'r mut Row>) {
        let default_score = self.spec.default_score;
        for row in rows {
            let Some(&rid) = self.shard.keys.get(row.key.as_ref()) else {
                continue;
            };
            if self.shard.hidden(rid, self.view) {
                continue;
            }
            row.score = Some(
                self.reader
                    .score(rid, &self.node, self.stats, default_score),
            );
            if self.spec.explain {
                row.explain = (self.reader).explain(rid, &self.node, self.stats, default_score);
            }
        }
    }
}

impl Shard {
    /// An empty shard for `schema`, whose field ids come from `names`.
    pub fn new(schema: ResolvedSchema, names: Arc<FieldNames>) -> Shard {
        let indexes = empty_indexes(&schema);
        Shard {
            names,
            schema,
            keys: HashMap::new(),
            records: Vec::new(),
            free: Vec::new(),
            live: RoaringBitmap::new(),
            indexes,
            plain: PlainValues::new(),
            expires: Vec::new(),
            queue: BTreeSet::new(),
            leaving: None,
            epoch: 0,
            numbering: 0,
            appends: false,
            copying: None,
            #[cfg(test)]
            record_limit: None,
        }
    }

    /// Inserts the record `key` with exactly `fields`, replacing any record already
    /// stored under `key`. If a field name appears more than once, the last value wins.
    ///
    /// Fails, leaving the shard unchanged, if a value of a `Numeric` field is not a
    /// valid number ([`Error::InvalidNumber`]), if its new field names do not all fit
    /// under the database's field-name cap ([`Error::TooManyFields`]), or if the shard
    /// has no room for the record or one of its values ([`Error::DictionaryFull`]).
    /// A failed write adds no field name.
    pub fn insert(&mut self, key: &str, fields: &[(&str, &[u8])]) -> Result<()> {
        self.touch();
        let sets = self.prepare(fields)?;
        self.write(key, sets, &[], true)
    }

    /// Inserts many records under one exclusive borrow (one lock acquisition by the
    /// caller), with the same result as calling [`Shard::insert`] for each record in
    /// order. Returns one outcome per record in input order; a rejected record does not
    /// stop the rest, and for repeated keys the last accepted record wins. One
    /// difference: a record rejected with [`Error::DictionaryFull`] can leave its new
    /// field names interned, where `insert` adds none.
    ///
    /// When the shard has never held a record, the dictionaries and bitmaps are built
    /// in bulk, in sorted order, instead of record by record.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use rations::schema::{FieldNames, Schema};
    /// use rations::shard::Shard;
    ///
    /// let names = Arc::new(FieldNames::new());
    /// let schema = Schema::new().text("color").numeric("price").resolve(&names)?;
    /// let mut shard = Shard::new(schema, names);
    ///
    /// let outcomes = shard.insert_batch(&[
    ///     ("a", &[("color", b"red"), ("price", b"10.50")]),
    ///     ("b", &[("price", b"cheap")]),
    /// ]);
    /// assert!(outcomes[0].is_ok());
    /// assert!(outcomes[1].is_err()); // bad number: only this record is rejected
    /// assert_eq!(shard.len(), 1);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn insert_batch(&mut self, records: &[RecordInput<'_>]) -> Vec<Result<()>> {
        self.touch();
        // Only a shard that never held a record: one emptied by deletes keeps vacant
        // slots that the normal path reuses, so building afresh would differ.
        if self.records.is_empty() && fits_bulk_build(records) {
            if let Some(outcomes) = self.bulk_build(records) {
                return outcomes;
            }
        }
        self.insert_each(records)
    }

    /// Interns the record's new field names as [`Shard::insert`] would on success,
    /// without writing the record: nothing happens if every name is known, or if a
    /// value is rejected first. A bulk load calls this for each record in input order before
    /// loading shards in parallel, so field ids (which order a record's fields) are
    /// assigned in input order, as with one-by-one inserts. Errors are ignored here;
    /// the later write reports them.
    pub(crate) fn intern_new_names<N: AsRef<str>, V: AsRef<[u8]>>(&self, fields: &[(N, V)]) {
        if fields
            .iter()
            .all(|(name, _)| self.names.get(name.as_ref()).is_some())
        {
            return;
        }
        let fields: Vec<(&str, &[u8])> = fields
            .iter()
            .map(|(name, value)| (name.as_ref(), value.as_ref()))
            .collect();
        let _ = self.prepare_interned(&fields);
    }

    /// The normal path: one ordinary insert per record.
    fn insert_each(&mut self, records: &[RecordInput<'_>]) -> Vec<Result<()>> {
        records
            .iter()
            .map(|&(key, fields)| self.insert(key, fields))
            .collect()
    }

    /// The fast path for a never-used shard: checks every record, keeps the last accepted
    /// version of each key, then builds the records, the sorted dictionaries and the
    /// bitmaps in one pass each. Record ids are assigned in the order keys are first
    /// accepted, as consecutive inserts into an empty shard would.
    ///
    /// Returns `None`, with the shard unchanged, if a store would overflow; the caller
    /// then falls back to the normal path, which reports such errors per record.
    /// [`fits_bulk_build`] rules this out in practice.
    fn bulk_build(&mut self, records: &[RecordInput<'_>]) -> Option<Vec<Result<()>>> {
        let mut outcomes = Vec::with_capacity(records.len());
        let mut slots: Vec<(&str, BTreeMap<FieldId, Val>)> = Vec::new();
        let mut slot_of: HashMap<&str, usize> = HashMap::new();
        for &(key, fields) in records {
            match self.prepare_interned(fields) {
                Ok(sets) => {
                    match slot_of.entry(key) {
                        Entry::Occupied(slot) => slots[*slot.get()].1 = sets,
                        Entry::Vacant(slot) => {
                            slot.insert(slots.len());
                            slots.push((key, sets));
                        }
                    }
                    outcomes.push(Ok(()));
                }
                Err(e) => outcomes.push(Err(e)),
            }
        }

        // Group record ids by value. Ids ascend, so every set is built by appending.
        let mut text: HashMap<FieldId, BTreeMap<&[u8], RecordSet>> = HashMap::new();
        let mut numeric: HashMap<FieldId, BTreeMap<Number, RecordSet>> = HashMap::new();
        let mut present: HashMap<FieldId, RoaringBitmap> = HashMap::new();
        for (rid, (_, sets)) in (0u32..).zip(&slots) {
            for (&field, val) in sets {
                let index_bitmap = match val {
                    Val::Text(bytes) => text
                        .entry(field)
                        .or_default()
                        .entry(bytes.as_slice())
                        .or_default(),
                    Val::Numeric(number) => numeric
                        .entry(field)
                        .or_default()
                        .entry(*number)
                        .or_default(),
                    Val::Plain(_) => continue,
                };
                if !index_bitmap.push(rid) {
                    return None;
                }
                present.entry(field).or_default().try_push(rid).ok()?;
            }
        }

        let mut indexes = empty_indexes(&self.schema);
        for (field, index) in &mut indexes {
            match &mut index.dict {
                Dict::Text(dict) => {
                    let entries = text.remove(field).unwrap_or_default();
                    *dict = TextDict::from_sorted(
                        entries
                            .into_iter()
                            .map(|(value, records)| (Arc::from(value), records)),
                    )
                    .ok()?;
                }
                Dict::Numeric(dict) => {
                    let entries = numeric.remove(field).unwrap_or_default();
                    *dict = NumericDict::from_sorted(entries).ok()?;
                }
            }
            index.present = present.remove(field).unwrap_or_default();
        }
        // Tag fields: group record ids by token, in ascending record order as above.
        for (field, index) in &mut indexes {
            let Some(tags) = &mut index.tags else {
                continue;
            };
            if let Some(tokens) = &mut tags.tokens {
                let mut by_token: BTreeMap<Vec<u8>, RecordSet> = BTreeMap::new();
                let mut length = 0u64;
                let Dict::Text(values) = &index.dict else {
                    return None;
                };
                if let Some(counts) = &mut tags.counts {
                    counts.reserve(values.len(), &WordCounts::default());
                }
                // The values with tokens to list, which have no id before all are known.
                let mut listed: Vec<(ValueId, Vec<CountedToken>)> = Vec::new();
                for (rid, (_, sets)) in (0u32..).zip(&slots) {
                    if let Some(Val::Text(bytes)) = sets.get(field) {
                        let analysis = tags.options.analysis(bytes);
                        length += u64::from(analysis.length);
                        if let Some(counts) = &mut tags.counts {
                            let id = values.id(bytes)?;
                            if !counts.has(id) {
                                counts.set(id, analysis.length, Vec::new());
                                let tokens = analysis.tokens.iter();
                                let list: Vec<_> = tokens
                                    .filter(|(token, n)| *n != Occurrences::once(token))
                                    .cloned()
                                    .collect();
                                if !list.is_empty() {
                                    listed.push((id, list));
                                }
                            }
                        }
                        for (token, _) in analysis.tokens {
                            if !by_token.entry(token).or_default().push(rid) {
                                return None;
                            }
                        }
                    }
                }
                tags.length = length;
                *tokens = TextDict::from_sorted(
                    by_token
                        .into_iter()
                        .map(|(token, records)| (Arc::from(token.as_slice()), records)),
                )
                .ok()?;
                if let Some(counts) = &mut tags.counts {
                    for (id, list) in listed {
                        let count = |(token, occurs): CountedToken| {
                            let token = tokens.id(&token)?;
                            Some(TokenCount { token, occurs })
                        };
                        let list = list.into_iter().map(count).collect::<Option<_>>()?;
                        counts.set(id, counts.length(id), list);
                    }
                }
            }
            if tags.folded.is_some() {
                let mut by_fold: BTreeMap<Vec<u8>, RecordSet> = BTreeMap::new();
                for (rid, (_, sets)) in (0u32..).zip(&slots) {
                    if let Some(Val::Text(bytes)) = sets.get(field) {
                        if !by_fold
                            .entry(tags.options.fold(bytes))
                            .or_default()
                            .push(rid)
                        {
                            return None;
                        }
                    }
                }
                tags.folded = Some(
                    TextDict::from_sorted(
                        by_fold
                            .into_iter()
                            .map(|(value, records)| (Arc::from(value.as_slice()), records)),
                    )
                    .ok()?,
                );
            }
        }

        let mut plain = PlainValues::new();
        let mut keys = HashMap::with_capacity(slots.len());
        let mut built = Vec::with_capacity(slots.len());
        for (rid, (key, sets)) in (0u32..).zip(&slots) {
            let mut fields = Vec::with_capacity(sets.len());
            for (&field, val) in sets {
                let id = match (indexes.get(&field).map(|index| &index.dict), val) {
                    (Some(Dict::Text(dict)), Val::Text(bytes)) => dict.id(bytes)?,
                    (Some(Dict::Numeric(dict)), Val::Numeric(number)) => dict.id(*number)?,
                    (None, Val::Plain(bytes)) => plain.add(bytes).ok()?,
                    _ => return None,
                };
                fields.push((field, id));
            }
            let key: Arc<str> = Arc::from(*key);
            keys.insert(Arc::clone(&key), RecordId(rid));
            built.push(Some(Record {
                key,
                fields: fields.into_boxed_slice(),
            }));
        }

        let mut live = RoaringBitmap::new();
        live.insert_range(0..u32::try_from(built.len()).ok()?);
        self.keys = keys;
        self.records = built;
        self.free.clear();
        self.live = live;
        self.indexes = indexes;
        self.plain = plain;
        if let Some(leaving) = self.leaving.take() {
            self.mark_leaving(leaving.rule);
        }
        Some(outcomes)
    }

    /// Sets `fields` on the record `key`, keeping its other fields (a merge). Creates the
    /// record if it does not exist. If a field name appears more than once, the last
    /// value wins.
    ///
    /// Fails, leaving the shard unchanged, if a value of a `Numeric` field is not a
    /// valid number ([`Error::InvalidNumber`]), if its new field names do not all fit
    /// under the database's field-name cap ([`Error::TooManyFields`]), or if the shard
    /// has no room for the record or one of its values ([`Error::DictionaryFull`]).
    /// A failed write adds no field name.
    pub fn set_fields(&mut self, key: &str, fields: &[(&str, &[u8])]) -> Result<()> {
        self.touch();
        let sets = self.prepare(fields)?;
        self.write(key, sets, &[], false)
    }

    /// Removes the fields `names` from the record `key` and returns how many were
    /// present. The record itself stays, even with no fields left. Returns `0` if there
    /// is no record `key`.
    pub fn remove_fields(&mut self, key: &str, names: &[&str]) -> usize {
        self.touch();
        let Some(&rid) = self.keys.get(key) else {
            return 0;
        };
        let mut ids: Vec<FieldId> = names.iter().filter_map(|n| self.names.get(n)).collect();
        ids.sort_unstable();
        ids.dedup();
        let present = self
            .record(rid)
            .map(|r| ids.iter().filter(|f| r.has(**f)).count())
            .unwrap_or(0);
        // Removing values never allocates a value id, so this cannot fail.
        if self.write(key, Prepared::default(), &ids, false).is_err() {
            return 0;
        }
        present
    }

    /// Deletes the record `key`. Returns `false` if there was none.
    pub fn delete(&mut self, key: &str) -> bool {
        self.touch();
        let Some(rid) = self.keys.remove(key) else {
            return false;
        };
        let Some(record) = self.records.get_mut(rid.0 as usize).and_then(Option::take) else {
            return false;
        };
        self.note_change(rid);
        self.clear_expiry(rid);
        for &(field, value) in &record.fields {
            self.release(field, value, rid, None);
        }
        self.unmark_leaving(rid);
        self.live.remove(rid.0);
        self.free.push(rid.0);
        true
    }

    /// The fields of the record `key` as `(name, value)` pairs, or `None` if there is no
    /// such record. Numbers are returned in canonical form (`"10.50"` as `"10.5"`).
    pub fn get(&self, key: &str) -> Option<Vec<(Arc<str>, Vec<u8>)>> {
        let rid = *self.keys.get(key)?;
        Some(self.record_fields(self.record(rid)?))
    }

    /// Calls `visit` with every stored record that is not due at `now`, for snapshots
    ///. The record is borrowed from the shard: nothing is copied, allocated or
    /// formatted per record or per value, so the caller's read lock is held as briefly as
    /// the caller's own encoding allows (T061). Field names are resolved once per name
    /// and export, not once per value. Looks at every `step`-th record slot (1: all of
    /// them; larger: an evenly spread sample).
    pub(crate) fn export(&self, now: u64, step: usize, mut visit: impl FnMut(&ExportedRecord<'_>)) {
        // Names never change once interned, and every name a stored record uses was
        // interned before the record was stored, so a lazily filled cache is exact.
        let mut names: Vec<Option<Arc<str>>> = Vec::new();
        let check_expiry = !self.queue.is_empty();
        for (i, slot) in self.records.iter().enumerate().step_by(step.max(1)) {
            let Some(record) = slot else { continue };
            let expires_at = if check_expiry {
                u32::try_from(i)
                    .ok()
                    .and_then(|rid| self.expiry_of(RecordId(rid)))
            } else {
                None
            };
            if expires_at.is_some_and(|at| at <= now) {
                continue;
            }
            for &(field, _) in record.fields.iter() {
                let Ok(at) = usize::try_from(field.0) else {
                    continue;
                };
                if names.len() <= at {
                    names.resize(at + 1, None);
                }
                if names[at].is_none() {
                    names[at] = self.names.name(field);
                }
            }
            visit(&ExportedRecord {
                key: &record.key,
                expires_at,
                fields: &record.fields,
                names: &names,
                shard: self,
            });
        }
    }

    /// The step that makes [`export`](Self::export) look at about `samples` record slots.
    pub(crate) fn sample_step(&self, samples: usize) -> usize {
        (self.records.len() / samples.max(1)).max(1)
    }

    /// About how much memory the shard takes. It reads at most [`SAMPLE`] records, and as many
    /// entries of each dictionary.
    pub(crate) fn memory_estimate(&self) -> MemoryEstimate {
        let slots = self.records.len();
        let at = |slot: usize| self.records.get(slot)?.as_ref();
        let mut records: Vec<&Record> = Vec::new();
        if self.keys.len() > SAMPLE {
            records = memory::sampled(slots, self.keys.len(), at);
        }
        if records.len() < FEW {
            // Few records, or slots that are nearly all vacant: go by the ids in use instead.
            let live = memory::sample(self.live.len() as usize, SAMPLE);
            let ids = live.filter_map(|n| self.live.select(n as u32));
            records = ids.filter_map(|rid| self.record(RecordId(rid))).collect();
        }
        let held = records.iter().map(|record| {
            let fields = memory::list::<(FieldId, ValueId)>(record.fields.len());
            (memory::shared(record.key.len()) + fields) as f64
        });
        // A table tells less than its capacity after deletes, but every slot had a key once.
        let keys = self.keys.capacity().max(slots);
        let leaving = self.leaving.as_ref();
        let data = memory::table::<(Arc<str>, RecordId)>(keys)
            + memory::list::<Option<Record>>(self.records.capacity())
            + memory::scaled(held.collect(), self.keys.len())
            + memory::list::<u32>(self.free.capacity())
            + memory::bitmap(&self.live)
            + leaving.map_or(0, |leaving| memory::bitmap(&leaving.ids))
            + memory::list::<u64>(self.expires.capacity())
            + memory::tree::<(u64, RecordId), ()>(self.queue.len());
        let mut estimate = MemoryEstimate::new(data, 0);
        estimate += self.plain.memory_estimate();
        for index in self.indexes.values() {
            estimate += index.memory_estimate();
        }
        estimate
    }

    /// The old, allocating export: owned names and value bytes per record (tests only,
    /// as the reference the borrowed export is checked against).
    #[cfg(test)]
    pub(crate) fn export_owned(
        &self,
        now: u64,
        mut visit: impl FnMut(&str, Vec<(Arc<str>, Vec<u8>)>, Option<u64>),
    ) {
        for (i, slot) in self.records.iter().enumerate() {
            let Some(record) = slot else { continue };
            let expires_at = u32::try_from(i)
                .ok()
                .and_then(|rid| self.expiry_of(RecordId(rid)));
            if expires_at.is_some_and(|at| at <= now) {
                continue;
            }
            visit(&record.key, self.record_fields(record), expires_at);
        }
    }

    /// The query row for a live record id: its key and the selected fields.
    pub(crate) fn query_row(&self, rid: RecordId, fields: &RowFields) -> Option<Row> {
        let record = self.record(rid)?;
        let fields = match fields {
            RowFields::All => self.record_fields(record),
            RowFields::None => Vec::new(),
            RowFields::Named(named) => named
                .iter()
                .filter_map(|(field, name)| {
                    let at = record
                        .fields
                        .binary_search_by_key(field, |&(f, _)| f)
                        .ok()?;
                    let value = self.value_bytes(*field, record.fields[at].1)?;
                    Some((Arc::clone(name), value))
                })
                .collect(),
        };
        Some(Row {
            key: Arc::clone(&record.key),
            fields,
            score: None,
            explain: None,
        })
    }

    /// The bytes [`query_row`](Self::query_row) takes in encoded parts, without a score and an
    /// explanation, found without copying the row.
    pub(crate) fn row_size(&self, rid: RecordId, fields: &RowFields) -> Option<usize> {
        let record = self.record(rid)?;
        let field = |field: FieldId, name: &str, id: ValueId| {
            let value = self.stored_value(field, id)?;
            Some(16 + name.len() + value.len())
        };
        let fields: usize = match fields {
            RowFields::All => record
                .fields
                .iter()
                .filter_map(|&(f, v)| field(f, &self.names.name(f)?, v))
                .sum(),
            RowFields::None => 0,
            RowFields::Named(named) => named
                .iter()
                .filter_map(|(f, name)| {
                    let at = record.fields.binary_search_by_key(f, |&(f, _)| f).ok()?;
                    field(*f, name, record.fields[at].1)
                })
                .sum(),
        };
        // The lengths of the key and of the field list, and the two flags.
        Some(16 + record.key.len() + fields + 2)
    }

    /// The row of the record `key`, or `None` if there is none that `view` sees.
    pub(crate) fn row_at(&self, key: &str, view: View, fields: &RowFields) -> Option<Row> {
        let rid = *self.keys.get(key)?;
        if self.hidden(rid, view) {
            return None;
        }
        self.query_row(rid, fields)
    }

    /// Calls `visit` with each of `matches` and its score, as [`score_scan`](Self::score_scan)
    /// gives it.
    pub(crate) fn each_score(
        &self,
        query: &Query,
        spec: &ScoreSpec,
        stats: &ScoreStats,
        matches: &RoaringBitmap,
        mut visit: impl FnMut(RecordId, f64),
    ) -> Result<()> {
        let deadline = query.deadline;
        let node = self.score_node_until(spec.filter_of(query), matches, deadline)?;
        let reader = self.reader_of(&node, &spec.field_refs(), deadline)?;
        for rid in query.deadline.walk(matches.iter()).map(RecordId) {
            visit(rid, reader.score(rid, &node, stats, spec.default_score));
        }
        query.deadline.check()
    }

    fn record_fields(&self, record: &Record) -> Vec<(Arc<str>, Vec<u8>)> {
        record
            .fields
            .iter()
            .filter_map(|&(f, v)| Some((self.names.name(f)?, self.value_bytes(f, v)?)))
            .collect()
    }

    // ---- expiry ----

    /// Sets (`Some`) or clears (`None`) the expiry time of the record `key`, in
    /// milliseconds since the Unix epoch (`u64::MAX`, which also means none, clears too). Returns the previous expiry, or `None` if
    /// there is no record `key` (nothing is changed then). The outer `Option` is the
    /// presence of the record; the inner is its expiry.
    pub(crate) fn set_expiry(&mut self, key: &str, expires_at: Option<u64>) -> Option<Option<u64>> {
        self.touch();
        let rid = *self.keys.get(key)?;
        self.note_change(rid);
        let previous = self.clear_expiry(rid);
        if let Some(at) = expires_at.filter(|&at| at != NEVER) {
            let slot = rid.0 as usize;
            if slot >= self.expires.len() {
                // A sixty-fourth of spare room: with few expiries the list costs little more
                // than 8 bytes a record.
                make_room(&mut self.expires, slot + 1, 64);
                self.expires.resize(slot + 1, NEVER);
            }
            self.expires[slot] = at;
            self.queue.insert((at, rid));
        }
        Some(previous)
    }

    /// The expiry time of the record `key` in milliseconds since the Unix epoch:
    /// `None` if there is no such record, `Some(None)` if it never expires. Does not
    /// look at the clock: an already-due record is still reported.
    pub(crate) fn expiry(&self, key: &str) -> Option<Option<u64>> {
        let rid = self.keys.get(key)?;
        Some(self.expiry_of(*rid))
    }

    /// The expiry time of the record `rid`, if it has one.
    fn expiry_of(&self, rid: RecordId) -> Option<u64> {
        let at = *self.expires.get(rid.0 as usize)?;
        (at != NEVER).then_some(at)
    }

    fn clear_expiry(&mut self, rid: RecordId) -> Option<u64> {
        let at = self.expiry_of(rid)?;
        self.expires[rid.0 as usize] = NEVER;
        self.queue.remove(&(at, rid));
        Some(at)
    }

    /// The ids of the records due at `now` (expiry time `<= now`), read from the front
    /// of the expiry queue. This never looks at a dictionary or a record.
    fn due(&self, now: u64) -> impl Iterator<Item = RecordId> + '_ {
        self.queue
            .iter()
            .take_while(move |&&(at, _)| at <= now)
            .map(|&(_, rid)| rid)
    }

    /// The records due at `now` that are still stored, as a bitmap. Costs one comparison
    /// when nothing is due.
    fn due_bitmap(&self, now: u64) -> RoaringBitmap {
        self.due(now).map(|rid| rid.0).collect()
    }

    /// Removes up to `limit` records due at `now`, through the normal delete path,
    /// and returns how many were removed. Reads only the front of the expiry queue.
    pub(crate) fn remove_due(&mut self, now: u64, limit: usize) -> usize {
        if self.has_due(now) {
            self.touch();
        }
        let mut removed = 0;
        while removed < limit {
            let Some(&(at, rid)) = self.queue.first() else {
                break;
            };
            if at > now {
                break;
            }
            let key = self.record(rid).map(|record| Arc::clone(&record.key));
            match key {
                Some(key) => {
                    self.delete(&key);
                }
                // Cannot happen (a delete clears the expiry); drop the stale entry.
                None => {
                    self.clear_expiry(rid);
                }
            }
            removed += 1;
        }
        removed
    }

    // ---- leaving ----

    /// Leaves the records whose key matches `rule` out of the reads that do not ask for
    /// them, now and as they are written; `None` leaves out none.
    pub(crate) fn set_leaving(&mut self, rule: Option<LeavingRule>) {
        self.touch();
        self.leaving = None;
        if let Some(rule) = rule {
            self.mark_leaving(rule);
        }
    }

    /// The rule that marks records as leaving, if there is one.
    pub(crate) fn leaving_rule(&self) -> Option<LeavingRule> {
        self.leaving.as_ref().map(|l| Arc::clone(&l.rule))
    }

    /// Marks the stored records that match `rule`.
    fn mark_leaving(&mut self, rule: LeavingRule) {
        let mut leaving = Box::new(Leaving::new(rule));
        for rid in &self.live {
            let rid = RecordId(rid);
            let Some(record) = self.record(rid).filter(|r| (leaving.rule)(&r.key)) else {
                continue;
            };
            leaving.ids.insert(rid.0);
            for &(field, value) in &record.fields {
                let tags = self.indexes.get(&field).and_then(|i| i.tags.as_ref());
                let Some(tags) = tags.filter(|tags| tags.options.words) else {
                    continue;
                };
                if let Some(StoredValue::Bytes(bytes)) = self.stored_value(field, value) {
                    leaving.add_words(field, rid, || tags.word_count(value, bytes));
                }
            }
        }
        self.leaving = Some(leaving);
    }

    /// Forgets that `rid` is leaving, once its values are released.
    fn unmark_leaving(&mut self, rid: RecordId) {
        if let Some(leaving) = &mut self.leaving {
            leaving.ids.remove(rid.0);
        }
    }

    /// Whether a stored record is leaving.
    pub(crate) fn has_leaving(&self) -> bool {
        self.leaving.as_ref().is_some_and(|l| !l.ids.is_empty())
    }

    /// The keys of at most `limit` records that are leaving.
    pub(crate) fn leaving_keys(&self, limit: usize) -> Vec<Arc<str>> {
        self.leaving
            .iter()
            .flat_map(|leaving| &leaving.ids)
            .take(limit)
            .filter_map(|rid| self.record_key(RecordId(rid)).cloned())
            .collect()
    }

    /// The marks that a read with `view` leaves out: `None` without a rule or when the read
    /// sees the marked records.
    fn left_out(&self, view: View) -> Option<&Leaving> {
        self.leaving.as_deref().filter(|_| !view.leaving)
    }

    /// Whether a read with `view` does not see the stored record `rid`.
    fn hidden(&self, rid: RecordId, view: View) -> bool {
        self.expiry_of(rid).is_some_and(|at| at <= view.now)
            || self
                .left_out(view)
                .is_some_and(|leaving| leaving.ids.contains(rid.0))
    }

    /// The stored records that a read with `view` does not see, or `None` if it sees all.
    fn hidden_bitmap(&self, view: View) -> Option<Cow<'_, RoaringBitmap>> {
        let due = self.has_due(view.now).then(|| self.due_bitmap(view.now));
        match (self.left_out(view), due) {
            (None, None) => None,
            (None, Some(due)) => Some(Cow::Owned(due)),
            (Some(leaving), None) => Some(Cow::Borrowed(&leaving.ids)),
            (Some(leaving), Some(due)) => Some(Cow::Owned(due | &leaving.ids)),
        }
    }

    /// Takes the records that a read with `view` does not see out of `matches`: query stage 3.
    /// Costs two comparisons when there are none.
    pub(crate) fn subtract_hidden(&self, matches: &mut RoaringBitmap, view: View) {
        if self.has_due(view.now) {
            *matches -= self.due_bitmap(view.now);
        }
        if let Some(leaving) = self.left_out(view) {
            *matches -= &leaving.ids;
        }
    }

    pub(crate) fn subtract_hidden_until(
        &self,
        matches: &mut RoaringBitmap,
        view: View,
        deadline: Deadline,
    ) -> Result<()> {
        if !deadline.limited() {
            self.subtract_hidden(matches, view);
            return Ok(());
        }
        deadline.check()?;
        if self.has_due(view.now) {
            let due: RoaringBitmap = deadline.walk(self.due(view.now)).map(|rid| rid.0).collect();
            deadline.check()?;
            *matches -= due;
        }
        if let Some(leaving) = self.left_out(view) {
            *matches -= &leaving.ids;
        }
        deadline.check()
    }

    /// Marks the shard as changed. Called first by every public write entry point.
    fn touch(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// The write counter: equal values read under two read locks mean no write
    /// happened in between (T019).
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Changes when the records get new ids: until then a record keeps its id as long as it is
    /// stored.
    pub(crate) fn numbering(&self) -> u64 {
        self.numbering
    }

    /// Whether the shard holds a record due at `now` that has not been removed yet.
    pub(crate) fn has_due(&self, now: u64) -> bool {
        self.queue.first().is_some_and(|&(at, _)| at <= now)
    }

    /// [`Shard::get`] through `view`: a record it does not see reads as missing.
    pub(crate) fn get_at(&self, key: &str, view: View) -> Option<Vec<(Arc<str>, Vec<u8>)>> {
        let rid = *self.keys.get(key)?;
        if self.hidden(rid, view) {
            return None;
        }
        Some(self.record_fields(self.record(rid)?))
    }

    /// The field of a visible record, borrowing its value when stored as bytes.
    pub(crate) fn field_at(
        &self,
        key: &str,
        field: Option<FieldId>,
        view: View,
    ) -> Option<Option<StoredValue<'_>>> {
        let rid = *self.keys.get(key)?;
        if self.hidden(rid, view) {
            return None;
        }
        let record = self.record(rid)?;
        Some(field.and_then(|field| self.stored_value(field, record.value(field)?)))
    }

    /// The keys of the live records whose id is `from` or more, in id order: at most
    /// `limit` records are looked at (one at least), those `view` does not see are skipped. Also
    /// returns the id to continue from, or `None` when no live record is left after them.
    pub(crate) fn scan_keys_at(
        &self,
        from: u32,
        limit: usize,
        view: View,
    ) -> (Vec<Arc<str>>, Option<u32>) {
        let mut ids = self.live.range(from..);
        let mut keys = Vec::new();
        for rid in ids.by_ref().take(limit.max(1)) {
            let rid = RecordId(rid);
            if self.hidden(rid, view) {
                continue;
            }
            if let Some(key) = self.record_key(rid) {
                keys.push(Arc::clone(key));
            }
        }
        (keys, ids.next())
    }

    /// [`Shard::exists`] through `view`: a record it does not see reads as missing.
    pub(crate) fn exists_at(&self, key: &str, view: View) -> bool {
        self.keys
            .get(key)
            .is_some_and(|&rid| !self.hidden(rid, view))
    }

    /// The expiry time of the record `key` if `view` sees the record, the inner `None` for one
    /// that never expires.
    pub(crate) fn expiry_at(&self, key: &str, view: View) -> Option<Option<u64>> {
        let &rid = self.keys.get(key)?;
        (!self.hidden(rid, view)).then(|| self.expiry_of(rid))
    }

    /// The number of records that `view` sees.
    pub(crate) fn len_at(&self, view: View) -> usize {
        let Some(leaving) = self.left_out(view) else {
            return self.keys.len() - self.due(view.now).count();
        };
        self.live
            .len()
            .saturating_sub(leaving.ids.union_len(&self.due_bitmap(view.now)))
            .try_into()
            .unwrap_or(usize::MAX)
    }

    /// Whether a record `key` exists.
    pub fn exists(&self, key: &str) -> bool {
        self.keys.contains_key(key)
    }

    /// The number of records.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// Whether the shard holds no records.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Returns the live record ids matching a filter within this shard.
    ///
    /// If any subexpression is invalid, the whole filter matches nothing, but an optional part,
    /// which decides nothing, is not looked at. Use
    /// [`Filter::validate`] against the collection schema for typed errors.
    pub fn evaluate(&self, filter: &Filter) -> RoaringBitmap {
        self.evaluate_until(filter, Deadline::default())
            .unwrap_or_default()
    }

    pub(crate) fn evaluate_until(
        &self,
        filter: &Filter,
        deadline: Deadline,
    ) -> Result<RoaringBitmap> {
        let found = self.evaluate_checked(filter, deadline).map(Cow::into_owned);
        deadline.check()?;
        // Untyped evaluation treats a bad filter as matching nothing.
        Ok(found.unwrap_or_default())
    }

    fn evaluate_checked(
        &self,
        filter: &Filter,
        deadline: Deadline,
    ) -> Result<Cow<'_, RoaringBitmap>> {
        deadline.check()?;
        let matches = match filter {
            Filter::Eq(field, value) => self
                .filter_index(field)?
                .matching_bitmap(value)?
                .map_or_else(Cow::default, RecordSet::as_bitmap),
            Filter::In(field, values) => {
                let index = self.filter_index(field)?;
                let mut matches = RoaringBitmap::new();
                for (i, value) in values.iter().enumerate() {
                    deadline.at(i)?;
                    if let Some(records) = index.matching_bitmap(value)? {
                        records.union_into(&mut matches);
                    }
                }
                Cow::Owned(matches)
            }
            Filter::Range { field, min, max } => {
                let Dict::Numeric(dict) = &self.filter_index(field)?.dict else {
                    return Err(Error::WrongFieldType(field.clone()));
                };
                Cow::Owned(dict.range_records_until((*min, *max), deadline)?)
            }
            Filter::Pattern(field, pattern) => {
                let mut matches = RoaringBitmap::new();
                self.each_pattern_entry(field, pattern, deadline, |entry| {
                    entry.records.union_into(&mut matches);
                })?;
                Cow::Owned(matches)
            }
            Filter::Phrase {
                field,
                terms,
                slop,
                in_order,
                verbatim,
            } => {
                Cow::Owned(self.phrase(field, terms, *slop, *in_order, *verbatim, None, deadline)?)
            }
            Filter::Keys(keys) => Cow::Owned(
                deadline
                    .walk(keys.iter())
                    .filter_map(|key| self.keys.get(key.as_str()))
                    .map(|rid| rid.0)
                    .collect(),
            ),
            Filter::Exists(field) => Cow::Borrowed(&self.filter_index(field)?.present),
            Filter::Missing(field) => Cow::Owned(&self.live - &self.filter_index(field)?.present),
            Filter::And(children) => {
                // Evaluate every child before short-circuiting intersections: an
                // empty result must not hide an error from an enclosing Not.
                let mut bitmaps = children
                    .iter()
                    .filter(|child| !matches!(child, Filter::Optional(_)))
                    .map(|child| self.evaluate_checked(child, deadline))
                    .collect::<Result<Vec<_>>>()?;
                bitmaps.sort_unstable_by_key(|bitmap| bitmap.len());
                let mut bitmaps = bitmaps.into_iter();
                match bitmaps.next() {
                    Some(mut matches) => {
                        for (i, bitmap) in bitmaps.enumerate() {
                            deadline.at(i)?;
                            if matches.is_empty() {
                                break;
                            }
                            *matches.to_mut() &= bitmap.as_ref();
                        }
                        matches
                    }
                    None => Cow::Borrowed(&self.live),
                }
            }
            Filter::Or(children) => {
                let mut matches = RoaringBitmap::new();
                for child in children {
                    matches |= self.evaluate_checked(child, deadline)?.as_ref();
                }
                Cow::Owned(matches)
            }
            Filter::Not(child) => {
                Cow::Owned(&self.live - self.evaluate_checked(child, deadline)?.as_ref())
            }
            Filter::Optional(_) | Filter::All => Cow::Borrowed(&self.live),
        };
        deadline.check()?;
        Ok(matches)
    }

    /// The records of `found`, all of them live, that match `filter`. The texts of other records
    /// are not read.
    fn matching_among(
        &self,
        filter: &Filter,
        found: &RoaringBitmap,
        deadline: Deadline,
    ) -> Result<RoaringBitmap> {
        Ok(match filter {
            Filter::Phrase {
                field,
                terms,
                slop,
                in_order,
                verbatim,
            } => self.phrase(
                field,
                terms,
                *slop,
                *in_order,
                *verbatim,
                Some(found),
                deadline,
            )?,
            Filter::Pattern(field, pattern) => {
                let mut matches = RoaringBitmap::new();
                self.each_pattern_entry(field, pattern, deadline, |entry| {
                    matches |= entry.records.as_bitmap().as_ref() & found;
                })?;
                matches
            }
            Filter::And(children) => {
                let mut matches = found.clone();
                for child in children {
                    matches = self.matching_among(child, &matches, deadline)?;
                }
                matches
            }
            Filter::Or(children) => {
                let mut matches = RoaringBitmap::new();
                for child in children {
                    matches |= self.matching_among(child, found, deadline)?;
                }
                matches
            }
            Filter::Not(child) => found - self.matching_among(child, found, deadline)?,
            Filter::Optional(_) | Filter::All => found.clone(),
            Filter::Eq(..)
            | Filter::In(..)
            | Filter::Range { .. }
            | Filter::Keys(_)
            | Filter::Exists(_)
            | Filter::Missing(_) => self.evaluate_checked(filter, deadline)?.as_ref() & found,
        })
    }

    /// The distinct tokens of the tag field `name` that a record `view` sees holds,
    /// in byte-wise order (T116). Fails with [`Error::UnknownField`] for a field that is
    /// not indexed and [`Error::WrongFieldType`] for one that is not a tag field.
    pub(crate) fn tag_tokens_at(&self, name: &str, view: View) -> Result<Vec<Vec<u8>>> {
        let index = self.filter_index(name)?;
        let Some(tokens) = index.tags.as_ref().and(index.token_dict()) else {
            return Err(Error::WrongFieldType(name.to_owned()));
        };
        // Records that are due or leaving still hold their tokens: leave out a token
        // held by such records only, as queries leave out the records.
        let hidden = self.hidden_bitmap(view);
        Ok(tokens
            .iter()
            .filter(|entry| match &hidden {
                None => entry.count > 0,
                Some(hidden) => entry.records.iter().any(|rid| !hidden.contains(rid)),
            })
            .map(|entry| entry.value.to_vec())
            .collect())
    }

    /// Calls `visit` with every entry of the field's token (or value) dictionary that
    /// `pattern` matches.
    fn each_pattern_entry<'a>(
        &'a self,
        field: &str,
        pattern: &Pattern,
        deadline: Deadline,
        visit: impl FnMut(crate::dict::EntryRef<'a, [u8]>),
    ) -> Result<()> {
        let (dict, scan) = self.pattern_scan(field, pattern)?;
        scan.run(dict, deadline, visit)
    }

    /// The token (or value) dictionary of `field`, and how `pattern` reads it by the rules of
    /// the field.
    fn pattern_scan(&self, field: &str, pattern: &Pattern) -> Result<(&TextDict, PatternScan)> {
        let index = self.filter_index(field)?;
        let (dict, pattern) = match (&index.tags, index.token_dict(), &index.dict) {
            (Some(tags), Some(tokens), _) => {
                (tokens, pattern.folded(|b| tags.options.query_form(b)))
            }
            (None, _, Dict::Text(dict)) => (dict, pattern.clone()),
            _ => return Err(Error::WrongFieldType(field.to_owned())),
        };
        // A word field also holds `+stem` tokens and, with `INDEXEMPTY`, the empty
        // token (T164, T113): they are no words, so only a prefix of one reads them. The terms of
        // an analyzer that makes no stems may start with a `+` of their own.
        let options = index.tags.as_ref().map(|tags| &tags.options);
        let skip_empty =
            options.is_some_and(|options| options.words) && !matches!(pattern, Pattern::Prefix(_));
        let stems = options
            .and_then(|options| options.analyzer.as_ref())
            .is_none_or(|analyzer| analyzer.stems());
        let scan = PatternScan {
            pattern,
            skip_empty,
            skip_stems: skip_empty && stems,
        };
        Ok((dict, scan))
    }

    /// What a score makes of `filter` on this shard (T175): the words it looks for, a prefix or
    /// fuzzy term as the words of this shard it expands to, joined as the filter joins them.
    /// Tags, numbers, keys and negations add nothing; `*` scores by length alone. What a record
    /// scores depends on its own words and the filter, not on the other words of the shard.
    /// `found` are the records to score: the optional parts are checked for these only.
    #[cfg(test)]
    fn score_node(&self, filter: &Filter, found: &RoaringBitmap) -> ScoreTree<'_> {
        self.score_node_until(filter, found, Deadline::default())
            .unwrap_or(FLAT)
    }

    fn score_node_until(
        &self,
        filter: &Filter,
        found: &RoaringBitmap,
        deadline: Deadline,
    ) -> Result<ScoreTree<'_>> {
        let node = self.score_parts(filter, found, deadline)?.settled();
        deadline.check()?;
        Ok(node)
    }

    /// [`score_node`](Self::score_node) before it is settled: a part can still be joined with the
    /// same part over another field.
    fn score_parts(
        &self,
        filter: &Filter,
        found: &RoaringBitmap,
        deadline: Deadline,
    ) -> Result<ScoreTree<'_>> {
        deadline.check()?;
        let node = match filter {
            Filter::Eq(field, value) => {
                return Ok(self.scored_field(field).map_or(FLAT, |scored| {
                    scored.any_of(&[scored.options.normalize(value)])
                }))
            }
            Filter::In(field, values) => {
                return Ok(self.scored_field(field).map_or(FLAT, |scored| {
                    let one = |value: &Vec<u8>| scored.any_of(&[scored.options.normalize(value)]);
                    ScoreTree::each(values.iter().map(one).collect())
                }))
            }
            Filter::Pattern(field, pattern) => {
                let Some(ScoredField { id, options, .. }) = self.scored_field(field) else {
                    return Ok(FLAT);
                };
                let mut found = BTreeMap::new();
                // An error here is the field's, which evaluation reports.
                let _ = self.each_pattern_entry(field, pattern, deadline, |entry| {
                    found.insert(entry.value, vec![(Writing::of(options), entry.records)]);
                });
                deadline.check()?;
                let folded = pattern.folded(|b| options.query_form(b));
                return Ok(ScoreTree::pattern(id, folded, Writing::of(options), found));
            }
            Filter::Phrase { field, terms, .. } => {
                return Ok(self.scored_field(field).map_or(FLAT, |scored| {
                    ScoreTree::all(terms.iter().map(|tokens| scored.any_of(tokens)).collect())
                }))
            }
            Filter::And(children) => {
                let parts = children
                    .iter()
                    .map(|c| self.score_parts(c, found, deadline));
                return Ok(ScoreTree::all(parts.collect::<Result<_>>()?));
            }
            Filter::Or(children) => {
                if let Some(word) = self.stemmed_word(children) {
                    return Ok(word);
                }
                let parts = children
                    .iter()
                    .map(|c| self.score_parts(c, found, deadline));
                return ScoreTree::any_until(parts.collect::<Result<_>>()?, deadline);
            }
            Filter::Optional(child) => {
                // No records to score: only the words are asked for. Not looked for deeper in
                // the filter, where an empty result could hide an error from a negation.
                let holders = if found.is_empty() {
                    RoaringBitmap::new()
                } else {
                    // An error here is a field's, which validation reports.
                    self.matching_among(child, found, deadline)
                        .unwrap_or_default()
                };
                let child = Box::new(self.score_parts(child, &holders, deadline)?);
                return Ok(ScoreTree::Optional { holders, child });
            }
            Filter::All => ScoreNode::Wildcard { weight: 1.0 },
            Filter::Range { .. }
            | Filter::Keys(_)
            | Filter::Exists(_)
            | Filter::Missing(_)
            | Filter::Not(_) => ScoreNode::Flat,
        };
        Ok(ScoreTree::Fixed(node))
    }

    /// The field `name` as a score reads it, if it is matched by words.
    fn scored_field(&self, name: &str) -> Option<ScoredField<'_>> {
        let id = self.names.get(name)?;
        let index = self.indexes.get(&id)?;
        let options = &index.tags.as_ref()?.options;
        options.words.then_some(ScoredField { id, index, options })
    }

    /// The word that the children of an OR look for in one field, as written and by its stem.
    fn stemmed_word(&self, children: &[Filter]) -> Option<ScoreTree<'_>> {
        let [Filter::Eq(field, word), Filter::Eq(stem_field, stem)] = children else {
            return None;
        };
        let scored = self.scored_field(field).filter(|_| field == stem_field)?;
        let forms = [word, stem].map(|token| scored.options.normalize(token));
        scored.stemmed(&forms)
    }

    /// The matches of `query` ranked by score, highest first and then by key (T175): the total,
    /// and the best `take` rows (after the query's position, if it has one) with their scores
    /// (and explanations if the spec asks for them).
    pub(crate) fn score_scan(
        &self,
        query: &Query,
        spec: &ScoreSpec,
        stats: &ScoreStats,
        fields: &RowFields,
        view: View,
        take: usize,
    ) -> Result<(u64, Vec<Row>)> {
        let deadline = query.deadline;
        let mut matches = self.evaluate_until(&query.filter, deadline)?;
        self.subtract_hidden_until(&mut matches, view, deadline)?;
        let total = matches.len();
        if take == 0 || total == 0 {
            return Ok((total, Vec::new()));
        }
        let node = self.score_node_until(spec.filter_of(query), &matches, deadline)?;
        let reader = self.reader_of(&node, &spec.field_refs(), deadline)?;
        let after = query.after_score();
        // Whether a record comes after the position, in the order ranked by below.
        let follows = |score: f64, key: &str| {
            after.is_none_or(|(last, last_key)| match last.total_cmp(&score) {
                Ordering::Less => false,
                Ordering::Greater => true,
                Ordering::Equal => key > last_key,
            })
        };
        // One score for all, if no words count in it.
        let shared = node.scores_nothing().then(|| {
            let doc = DocTerms::new();
            let node = node.for_record(RecordId(0), &doc, deadline);
            crate::score::score_value(&node, &doc, stats, spec.default_score).unwrap_or(0.0)
        });
        let mut ranked: Vec<(f64, &str, RecordId)> = deadline
            .walk(matches.iter())
            .map(RecordId)
            .filter_map(|rid| {
                let key: &str = self.record_key(rid)?;
                let score =
                    shared.unwrap_or_else(|| reader.score(rid, &node, stats, spec.default_score));
                follows(score, key).then_some((score, key, rid))
            })
            .collect();
        deadline::sort(
            &mut ranked,
            take,
            |a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)),
            deadline,
            false,
        )?;
        let rows = deadline
            .walk(ranked.into_iter())
            .filter_map(|(score, _, rid)| {
                let mut row = self.query_row(rid, fields)?;
                row.score = Some(score);
                if spec.explain {
                    row.explain = reader.explain(rid, &node, stats, spec.default_score);
                }
                Some(row)
            })
            .collect();
        deadline.check()?;
        Ok((total, rows))
    }

    /// The score of record `rid` for `node`, as a scan gives it.
    #[cfg(test)]
    fn score_of(
        &self,
        rid: RecordId,
        node: &ScoreTree<'_>,
        fields: &[(&str, f64)],
        stats: &ScoreStats,
        default_score: f64,
    ) -> f64 {
        let reader = self
            .reader_of(node, fields, Deadline::default())
            .expect("unlimited scoring");
        reader.score(rid, node, stats, default_score)
    }

    #[cfg(test)]
    fn explain_of(
        &self,
        rid: RecordId,
        node: &ScoreTree<'_>,
        fields: &[(&str, f64)],
        stats: &ScoreStats,
        default_score: f64,
    ) -> Option<Explain> {
        let reader = self
            .reader_of(node, fields, Deadline::default())
            .expect("unlimited scoring");
        reader.explain(rid, node, stats, default_score)
    }

    /// Fills in the score (and explanation) of the rows of `query` that this shard holds, found
    /// by key; a row whose record is gone or not seen by `view` keeps none.
    pub(crate) fn score_rows(
        &self,
        query: &Query,
        spec: &ScoreSpec,
        stats: &ScoreStats,
        view: View,
        rows: &mut [&mut Row],
    ) -> Result<()> {
        let keys = rows.iter().map(|row| row.key.as_ref());
        let scorer = self.row_scorer(query, spec, stats, view, keys)?;
        scorer.score(query.deadline.walk(rows.iter_mut()).map(|row| &mut **row));
        query.deadline.check()
    }

    /// What scores the rows of `query` with the keys `keys`, in as many steps as the caller likes:
    /// the filter is read once, here.
    pub(crate) fn row_scorer<'a, 'k>(
        &'a self,
        query: &Query,
        spec: &'a ScoreSpec,
        stats: &'a ScoreStats,
        view: View,
        keys: impl Iterator<Item = &'k str>,
    ) -> Result<RowScorer<'a>> {
        let filter = spec.filter_of(query);
        let mut found = RoaringBitmap::new();
        if filter.has_optional() {
            found.extend(
                query
                    .deadline
                    .walk(keys)
                    .filter_map(|key| self.keys.get(key))
                    .map(|rid| rid.0),
            );
        }
        let node = self.score_node_until(filter, &found, query.deadline)?;
        let reader = self.reader_of(&node, &spec.field_refs(), query.deadline)?;
        Ok(RowScorer {
            shard: self,
            spec,
            stats,
            view,
            node,
            reader,
        })
    }

    /// The words every record of this shard may be scored on, for the statistics of `query`
    /// (T175): the tokens its score tree names on this shard.
    #[cfg(test)]
    fn score_tokens(&self, filter: &Filter) -> Vec<Vec<u8>> {
        self.score_tokens_until(filter, Deadline::default())
            .unwrap_or_default()
    }

    pub(crate) fn score_tokens_until(
        &self,
        filter: &Filter,
        deadline: Deadline,
    ) -> Result<Vec<Vec<u8>>> {
        let mut tokens = Vec::new();
        self.score_node_until(filter, &RoaringBitmap::new(), deadline)?
            .tokens(&mut tokens, deadline)?;
        deadline.check()?;
        Ok(tokens)
    }

    /// The words of the scored `fields` that the patterns of `filter` match, without those that
    /// [`score_tokens`](Self::score_tokens) reads. Another partition may find such a word in the
    /// field of the pattern, and its statistics count the documents that hold it in any scored
    /// field.
    #[cfg(test)]
    fn other_field_tokens(&self, filter: &Filter, fields: &[(&str, f64)]) -> Vec<Vec<u8>> {
        self.other_field_tokens_until(filter, fields, Deadline::default())
            .unwrap_or_default()
    }

    pub(crate) fn other_field_tokens_until(
        &self,
        filter: &Filter,
        fields: &[(&str, f64)],
        deadline: Deadline,
    ) -> Result<Vec<Vec<u8>>> {
        deadline.check()?;
        let mut tokens = Vec::new();
        for (dict, scan) in self.other_field_scans(filter, fields) {
            scan.run(dict, deadline, |entry| tokens.push(entry.value.to_vec()))?;
        }
        deadline.check()?;
        Ok(tokens)
    }

    /// The dictionaries [`other_field_tokens`](Self::other_field_tokens) reads, and how: each
    /// pair once, and none that the score tree of `filter` reads. So a pattern looked for in
    /// every scored field, by the same rules in each, adds nothing.
    fn other_field_scans(
        &self,
        filter: &Filter,
        fields: &[(&str, f64)],
    ) -> Vec<(&TextDict, PatternScan)> {
        let mut patterns = Vec::new();
        self.word_patterns(filter, &mut patterns);
        let mut seen: HashSet<(&str, PatternScan)> = patterns.iter().cloned().collect();
        let distinct: HashSet<PatternScan> = patterns.into_iter().map(|(_, scan)| scan).collect();
        let mut scans = Vec::new();
        for &(holder, _) in fields {
            if !self.is_word_field(holder) {
                continue;
            }
            let Some(dict) = self
                .filter_index(holder)
                .ok()
                .and_then(FieldIndex::token_dict)
            else {
                continue;
            };
            for scan in &distinct {
                if seen.insert((holder, scan.clone())) {
                    scans.push((dict, scan.clone()));
                }
            }
        }
        scans
    }

    /// Adds the patterns over word fields that a score reads from `filter`, each with its field.
    fn word_patterns<'f>(&self, filter: &'f Filter, out: &mut Vec<(&'f str, PatternScan)>) {
        match filter {
            Filter::And(children) | Filter::Or(children) => {
                for child in children {
                    self.word_patterns(child, out);
                }
            }
            Filter::Optional(child) => self.word_patterns(child, out),
            Filter::Pattern(field, pattern) if self.is_word_field(field) => {
                // The field exists and holds words, so there is no error to report.
                if let Ok((_, scan)) = self.pattern_scan(field, pattern) {
                    out.push((field, scan));
                }
            }
            _ => {}
        }
    }

    /// Whether `name` is an indexed field matched by words.
    fn is_word_field(&self, name: &str) -> bool {
        self.filter_index(name)
            .is_ok_and(|index| index.tags.as_ref().is_some_and(|tags| tags.options.words))
    }

    /// The words of record `rid` over the word fields `fields` (each with its weight), as
    /// Redis counts them for a score (T167), all read from its texts: a score itself reads those
    /// it needs from the index. `None` if the record does not exist. A field
    /// the record lacks, or that is not a word field, adds nothing.
    fn doc_terms_of(&self, rid: RecordId, fields: &[(&str, f64)]) -> Option<DocTerms> {
        let record = self.record(rid)?;
        let mut terms = DocTerms::new();
        for &(name, weight) in fields {
            let Some(id) = self.names.get(name) else {
                continue;
            };
            let Some(options) = self
                .indexes
                .get(&id)
                .and_then(|index| index.tags.as_ref())
                .map(|tags| &tags.options)
            else {
                continue;
            };
            let value = record.value(id);
            let value = value.and_then(|value| self.stored_value(id, value));
            if let Some(StoredValue::Bytes(bytes)) = value {
                terms.add_field(options, bytes, weight);
            }
        }
        Some(terms)
    }

    /// The words of the record stored under `key`, for scoring (T167). `None` if `view` sees no
    /// such record.
    pub(crate) fn doc_terms_at(
        &self,
        key: &str,
        fields: &[(&str, f64)],
        view: View,
    ) -> Option<DocTerms> {
        let rid = *self.keys.get(key)?;
        if self.hidden(rid, view) {
            return None;
        }
        self.doc_terms_of(rid, fields)
    }

    /// What a score needs from this shard (T167): its live documents and their
    /// lengths over the word fields `fields` (each with its weight). To `holders` it adds how many
    /// documents hold each of `tokens` in any of those fields. Records that `view` does not see
    /// count for nothing, as in queries. With `holders_only` a record without any of `fields` is
    /// no document either.
    pub(crate) fn score_stats_at(
        &self,
        fields: &[(&str, f64)],
        tokens: &[Vec<u8>],
        holders_only: bool,
        view: View,
        holders: &mut [u64],
        deadline: Deadline,
    ) -> Result<ScoreStats> {
        deadline.check()?;
        let hidden = if deadline.limited() {
            let mut hidden: RoaringBitmap =
                deadline.walk(self.due(view.now)).map(|rid| rid.0).collect();
            if let Some(leaving) = self.left_out(view) {
                hidden |= &leaving.ids;
            }
            deadline.check()?;
            (!hidden.is_empty()).then_some(Cow::Owned(hidden))
        } else {
            self.hidden_bitmap(view)
        };
        let leaving = self.left_out(view);
        let mut stats = ScoreStats::new();
        let mut total = 0u64;
        let mut docs = 0u64;
        let mut live = self.live.clone();
        if let Some(hidden) = &hidden {
            live -= hidden.as_ref();
        }
        if holders_only {
            let mut having = RoaringBitmap::new();
            for (name, _) in fields {
                if let Ok(index) = self.filter_index(name) {
                    having |= &index.present;
                }
            }
            live &= having;
        }
        docs += live.len();
        // The maintained word count of each field, weighted, minus the hidden records'.
        let mut per_field = Vec::new();
        for &(name, weight) in fields {
            let Some((id, tags)) = self
                .names
                .get(name)
                .and_then(|id| Some((id, self.indexes.get(&id)?.tags.as_ref()?)))
            else {
                continue;
            };
            if tags.options.words {
                let left_out = leaving.map_or(0, |leaving| leaving.words(id));
                total += tags.length.saturating_sub(left_out)
                    * u64::from(crate::schema::word_increment(weight));
                per_field.push((name, tags));
            }
        }
        // The words of the leaving records are counted already; those of the due ones are not.
        let lengths = self.score_reader(fields, Vec::new(), deadline)?;
        for (i, rid) in self.due(view.now).enumerate() {
            deadline.at(i)?;
            if leaving.is_some_and(|leaving| leaving.ids.contains(rid.0)) {
                continue;
            }
            if let Some(terms) = lengths.words(rid) {
                total = total.saturating_sub(u64::from(terms.length()));
            }
        }
        // `add_document` takes one length at a time; the totals are added in one step.
        stats.add_documents(docs, total);
        for (i, (token, count)) in tokens.iter().zip(holders).enumerate() {
            deadline.at(i)?;
            let mut found = RoaringBitmap::new();
            for (name, _) in &per_field {
                let Some(index) = self.names.get(name).and_then(|id| self.indexes.get(&id)) else {
                    continue;
                };
                if let Some(set) = index.token_dict().and_then(|dict| dict.bitmap(token)) {
                    set.union_into(&mut found);
                }
            }
            if let Some(hidden) = &hidden {
                found -= hidden.as_ref();
            }
            *count += found.len();
        }
        deadline.check()?;
        Ok(stats)
    }

    /// The records of the word field `field` that hold the `terms` near each other (T165): the
    /// records that have every term, narrowed by reading each one's stored value.
    // The parsed phrase, candidate set and deadline are independent inputs to the read.
    #[allow(clippy::too_many_arguments)]
    fn phrase(
        &self,
        field: &str,
        terms: &[Vec<Vec<u8>>],
        slop: Option<u32>,
        in_order: bool,
        verbatim: bool,
        among: Option<&RoaringBitmap>,
        deadline: Deadline,
    ) -> Result<RoaringBitmap> {
        let index = self.filter_index(field)?;
        let options = match &index.tags {
            Some(tags) if tags.options.words => &tags.options,
            _ => return Err(Error::WrongFieldType(field.to_owned())),
        };
        let alternatives: Vec<Vec<Vec<u8>>> = terms
            .iter()
            .map(|term| term.iter().map(|t| options.normalize(t)).collect())
            .collect();
        let mut candidates: Option<RoaringBitmap> = None;
        for term in &alternatives {
            let mut found = RoaringBitmap::new();
            for token in term {
                if let Some(records) = index.matching_bitmap(token)? {
                    records.union_into(&mut found);
                }
            }
            candidates = Some(match candidates {
                Some(so_far) => so_far & found,
                None => found,
            });
        }
        let Some(mut candidates) = candidates else {
            return Ok(RoaringBitmap::new());
        };
        if let Some(among) = among {
            candidates &= among;
        }
        let Some(id) = self.names.get(field) else {
            return Ok(RoaringBitmap::new());
        };
        let found = deadline
            .walk(candidates.iter())
            .filter(|&rid| {
                #[cfg(test)]
                tests::PHRASE_TEXTS.set(tests::PHRASE_TEXTS.get() + 1);
                let Some(record) = self.record(RecordId(rid)) else {
                    return false;
                };
                let Ok(at) = record.fields.binary_search_by_key(&id, |&(f, _)| f) else {
                    return false;
                };
                let Some(StoredValue::Bytes(value)) = self.stored_value(id, record.fields[at].1)
                else {
                    return false;
                };
                let mut found: Vec<Vec<u32>> = vec![Vec::new(); alternatives.len()];
                for (position, tokens) in options.positions_for(value, verbatim) {
                    for (list, term) in found.iter_mut().zip(&alternatives) {
                        if term.iter().any(|alt| tokens.contains(alt)) {
                            list.push(position);
                        }
                    }
                }
                crate::schema::within_slop(&found, slop, in_order)
            })
            .collect();
        deadline.check()?;
        Ok(found)
    }

    fn filter_index(&self, name: &str) -> Result<&FieldIndex> {
        self.names
            .get(name)
            .and_then(|id| self.indexes.get(&id))
            .ok_or_else(|| Error::UnknownField(name.to_owned()))
    }

    /// Sorting (T008): the dictionary of the indexed field `field` and the records
    /// that have it, or `None` if `field` is not indexed.
    pub(crate) fn sort_index(&self, field: FieldId) -> Option<(SortIndex<'_>, &RoaringBitmap)> {
        let index = self.indexes.get(&field)?;
        let dict = match (&index.dict, index.folded()) {
            (_, Some(folded)) => SortIndex::Text(folded),
            (Dict::Text(dict), None) => SortIndex::Text(dict),
            (Dict::Numeric(dict), None) => SortIndex::Numeric(dict),
        };
        Some((dict, &index.present))
    }

    /// Sorting (T008): the value of the indexed field `field` in a live record, or
    /// `None` if the record lacks it.
    pub(crate) fn sort_value(&self, rid: RecordId, field: FieldId) -> Option<SortValue> {
        let record = self.record(rid)?;
        let at = record
            .fields
            .binary_search_by_key(&field, |&(f, _)| f)
            .ok()?;
        let id = record.fields[at].1;
        let index = self.indexes.get(&field)?;
        match &index.dict {
            Dict::Text(dict) => dict.get(id).map(|bytes| match &index.tags {
                Some(tags) if tags.folded.is_some() => SortValue::Text(tags.options.fold(bytes)),
                _ => SortValue::Text(bytes.to_vec()),
            }),
            Dict::Numeric(dict) => dict.get(id).map(SortValue::Numeric),
        }
    }

    /// Grouping (T087): the stored value of `field` in a live record, as `get` returns it
    /// (numbers in canonical form), or `None` if the record lacks it.
    pub(crate) fn record_value(&self, rid: RecordId, field: FieldId) -> Option<Vec<u8>> {
        let record = self.record(rid)?;
        let at = record
            .fields
            .binary_search_by_key(&field, |&(f, _)| f)
            .ok()?;
        self.value_bytes(field, record.fields[at].1)
    }

    /// Grouping (T009): the value ids of the indexed `fields` in a live record
    /// (`None` for a field it lacks), or `None` if the record does not exist.
    pub(crate) fn value_ids(
        &self,
        rid: RecordId,
        fields: &[FieldId],
    ) -> Option<Vec<Option<ValueId>>> {
        let record = self.record(rid)?;
        Some(
            fields
                .iter()
                .map(|field| {
                    let at = record
                        .fields
                        .binary_search_by_key(field, |&(f, _)| f)
                        .ok()?;
                    let id = record.fields[at].1;
                    // A folded tag field groups by its folded value: name the entry there.
                    match self.indexes.get(field) {
                        Some(FieldIndex {
                            dict: Dict::Text(dict),
                            tags: Some(tags),
                            ..
                        }) => match &tags.folded {
                            Some(folded) => folded.id(&tags.options.fold(dict.get(id)?)),
                            None => Some(id),
                        },
                        _ => Some(id),
                    }
                })
                .collect(),
        )
    }

    /// Grouping (T009): the value of the indexed field `field` that `id` names.
    pub(crate) fn value_of(&self, field: FieldId, id: ValueId) -> Option<SortValue> {
        let index = self.indexes.get(&field)?;
        if let Some(folded) = index.folded() {
            return folded.get(id).map(|bytes| SortValue::Text(bytes.to_vec()));
        }
        match &index.dict {
            Dict::Text(dict) => dict.get(id).map(|bytes| SortValue::Text(bytes.to_vec())),
            Dict::Numeric(dict) => dict.get(id).map(SortValue::Numeric),
        }
    }

    /// Sorting (T008): the key of a live record.
    pub(crate) fn record_key(&self, rid: RecordId) -> Option<&Arc<str>> {
        self.record(rid).map(|record| &record.key)
    }

    /// The keys of the live records matching `filter`, sorted. For tests only.
    #[cfg(test)]
    pub(crate) fn matching_keys(&self, filter: &Filter) -> Vec<String> {
        let mut keys: Vec<String> = self
            .evaluate(filter)
            .iter()
            .filter_map(|rid| self.record(RecordId(rid)).map(|r| r.key.to_string()))
            .collect();
        keys.sort_unstable();
        keys
    }

    /// Rebuilds the index from the records and compares it with the live index.
    /// Returns a description of the first mismatch. Also checks that no dictionary holds
    /// a value no record refers to. For tests and debug builds only.
    #[cfg(any(test, debug_assertions))]
    pub fn check_invariants(&self) -> std::result::Result<(), String> {
        let mut live = RoaringBitmap::new();
        let mut present: BTreeMap<FieldId, RoaringBitmap> = BTreeMap::new();
        let mut indexed: BTreeMap<FieldId, BTreeMap<ValueId, RoaringBitmap>> = BTreeMap::new();
        let mut plain: BTreeMap<ValueId, u64> = BTreeMap::new();
        let mut vacant = Vec::new();
        for (i, slot) in self.records.iter().enumerate() {
            let rid = u32::try_from(i).map_err(|_| "record id overflow".to_string())?;
            let Some(record) = slot else {
                vacant.push(rid);
                continue;
            };
            live.insert(rid);
            if self.keys.get(&record.key) != Some(&RecordId(rid)) {
                return Err(format!("key {:?} does not map to record {rid}", record.key));
            }
            if !record.fields.windows(2).all(|w| w[0].0 < w[1].0) {
                return Err(format!("record {rid} fields not sorted/unique"));
            }
            for &(f, v) in &record.fields {
                if self.indexes.contains_key(&f) {
                    present.entry(f).or_default().insert(rid);
                    indexed
                        .entry(f)
                        .or_default()
                        .entry(v)
                        .or_default()
                        .insert(rid);
                } else {
                    *plain.entry(v).or_default() += 1;
                }
            }
        }
        if self.keys.len() as u64 != live.len() {
            return Err("key map and records disagree".into());
        }
        if live != self.live {
            return Err("live bitmap wrong".into());
        }
        let mut free = self.free.clone();
        free.sort_unstable();
        if free != vacant {
            return Err("free list does not match vacant slots".into());
        }
        for (f, index) in &self.indexes {
            let empty = RoaringBitmap::new();
            if index.present != *present.get(f).unwrap_or(&empty) {
                return Err(format!("presence bitmap of field {f:?} wrong"));
            }
            let expected = indexed.remove(f).unwrap_or_default();
            let actual: BTreeMap<ValueId, (u64, RoaringBitmap)> = match &index.dict {
                Dict::Text(d) => d
                    .iter()
                    .map(|e| (e.id, (e.count, e.records.to_bitmap())))
                    .collect(),
                Dict::Numeric(d) => d
                    .iter()
                    .map(|e| (e.id, (e.count, e.records.to_bitmap())))
                    .collect(),
            };
            if actual.len() != expected.len() {
                return Err(format!(
                    "field {f:?}: dictionary holds unused or missing values"
                ));
            }
            for (id, bitmap) in &expected {
                match actual.get(id) {
                    Some((count, b)) if b == bitmap && *count == bitmap.len() => {}
                    _ => return Err(format!("field {f:?} value {id:?}: entry wrong")),
                }
            }
            if let (Some(tags), Dict::Text(d)) = (&index.tags, &index.dict) {
                // Every token of every stored value, and nothing else.
                let mut tokens: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
                for (id, records) in &expected {
                    let value = d.get(*id).ok_or("tag value missing")?;
                    for token in tags.options.tokens(value) {
                        *tokens.entry(token).or_default() |= records;
                    }
                }
                let actual: BTreeMap<Vec<u8>, (u64, RoaringBitmap)> = index
                    .token_dict()
                    .ok_or("tag field without tokens")?
                    .iter()
                    .map(|e| (e.value.to_vec(), (e.count, e.records.to_bitmap())))
                    .collect();
                if actual.len() != tokens.len()
                    || tokens.iter().any(|(token, records)| {
                        actual.get(token) != Some(&(records.len(), records.clone()))
                    })
                {
                    return Err(format!("field {f:?}: tag tokens wrong"));
                }
                // The maintained word count is that of every record's value, once per record.
                let mut length = 0u64;
                for (id, records) in &expected {
                    let value = d.get(*id).ok_or("tag value missing")?;
                    length += tags.options.word_count(value) * records.len();
                }
                if length != tags.length {
                    return Err(format!(
                        "field {f:?}: word count {} but values hold {length}",
                        tags.length
                    ));
                }
                // The counts of every value are those of its text, and there are no others.
                if let Some(counts) = &tags.counts {
                    if counts.check() != Ok(expected.len()) {
                        return Err(format!("field {f:?}: counts {:?}", counts.check()));
                    }
                    for id in expected.keys() {
                        let value = d.get(*id).ok_or("tag value missing")?;
                        let analysis = tags.options.analysis(value);
                        let mut listed = Vec::new();
                        for (token, occurs) in analysis.tokens {
                            if occurs != Occurrences::once(&token) {
                                let token = index.token_dict().and_then(|dict| dict.id(&token));
                                let token = token.ok_or("a listed token is missing")?;
                                listed.push(TokenCount { token, occurs });
                            }
                        }
                        listed.sort_unstable_by_key(|count| count.token);
                        if !counts.has(*id)
                            || counts.length(*id) != analysis.length
                            || counts.tokens(*id) != listed
                        {
                            return Err(format!("field {f:?} value {id:?}: counts wrong"));
                        }
                    }
                }
                if let Some(folded) = &tags.folded {
                    let mut want: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
                    for (id, records) in &expected {
                        let value = d.get(*id).ok_or("tag value missing")?;
                        *want.entry(tags.options.fold(value)).or_default() |= records;
                    }
                    let have: BTreeMap<Vec<u8>, (u64, RoaringBitmap)> = folded
                        .iter()
                        .map(|e| (e.value.to_vec(), (e.count, e.records.to_bitmap())))
                        .collect();
                    if have.len() != want.len()
                        || want.iter().any(|(value, records)| {
                            have.get(value) != Some(&(records.len(), records.clone()))
                        })
                    {
                        return Err(format!("field {f:?}: folded values wrong"));
                    }
                }
            }
        }
        if self.expires.len() > self.records.len() {
            return Err("expiry list longer than the records".into());
        }
        let queued: BTreeSet<(u64, RecordId)> = (0u32..)
            .zip(&self.expires)
            .filter(|&(_, &at)| at != NEVER)
            .map(|(rid, &at)| (at, RecordId(rid)))
            .collect();
        if queued != self.queue {
            return Err("expiry queue and expiry list disagree".into());
        }
        if queued.iter().any(|(_, rid)| !live.contains(rid.0)) {
            return Err("expiry set for a record that does not exist".into());
        }
        if let Some(leaving) = &self.leaving {
            let mut words: BTreeMap<FieldId, u64> = BTreeMap::new();
            let mut ids = RoaringBitmap::new();
            for (rid, record) in (0u32..).zip(&self.records) {
                let Some(record) = record.as_ref().filter(|r| (leaving.rule)(&r.key)) else {
                    continue;
                };
                ids.insert(rid);
                for &(field, value) in &record.fields {
                    let tags = self.indexes.get(&field).and_then(|i| i.tags.as_ref());
                    if let (Some(tags), Some(bytes)) = (tags, self.value_bytes(field, value)) {
                        *words.entry(field).or_default() += tags.options.word_count(&bytes);
                    }
                }
            }
            if ids != leaving.ids {
                return Err("leaving bitmap wrong".into());
            }
            if self
                .indexes
                .keys()
                .any(|f| leaving.words(*f) != words.get(f).copied().unwrap_or(0))
            {
                return Err("words of the leaving records wrong".into());
            }
        }
        if self.plain.len() != plain.len() {
            return Err("plain values hold unused or missing values".into());
        }
        for (id, count) in &plain {
            if self.plain.count(*id) != Some(*count) {
                return Err(format!("plain value {id:?}: count wrong"));
            }
        }
        Ok(())
    }

    // ---- internals ----

    fn record(&self, rid: RecordId) -> Option<&Record> {
        self.records.get(rid.0 as usize).and_then(Option::as_ref)
    }

    /// Checks every value and resolves the names that already have an id. Interns
    /// nothing: new names are left to [`Shard::write`]. Fails early with
    /// `TooManyFields` (the first new name that does not fit) if the new names cannot
    /// all fit under the cap now; `write` still interns them all or none, which also
    /// covers names added by other shards in the meantime.
    fn prepare<'a>(&self, fields: &[(&'a str, &[u8])]) -> Result<Prepared<'a>> {
        let mut prepared = Prepared::default();
        let mut new_at: HashMap<&str, usize> = HashMap::new();
        for &(name, bytes) in fields {
            // Decide known-or-new once per name, so a name interned by another shard
            // part-way through this loop does not end up on both sides.
            if let Some(&i) = new_at.get(name) {
                if let Some(slot) = prepared.new.get_mut(i) {
                    slot.1 = bytes.to_vec();
                }
                continue;
            }
            match self.names.get(name) {
                Some(id) => {
                    let val = match self.schema.field_type(id) {
                        Some(FieldType::Text | FieldType::Tag(_)) => Val::Text(bytes.to_vec()),
                        Some(FieldType::Numeric) => Val::Numeric(Number::parse(bytes)?),
                        None => Val::Plain(bytes.to_vec()),
                    };
                    prepared.known.insert(id, val);
                }
                None => {
                    new_at.insert(name, prepared.new.len());
                    prepared.new.push((name, bytes.to_vec()));
                }
            }
        }
        // Count only names still missing now: another shard may have added some.
        let room = self.names.max().saturating_sub(self.names.len());
        let mut missing = prepared
            .new
            .iter()
            .filter(|&&(name, _)| self.names.get(name).is_none());
        if let Some(&(name, _)) = missing.nth(room) {
            return Err(Error::TooManyFields(name.to_owned()));
        }
        Ok(prepared)
    }

    /// [`Shard::prepare`], then interns the new names at once (all or none) and returns
    /// every field by id. For the bulk-load paths, which assign field ids in input
    /// order before writing; unlike [`Shard::write`], the names stay interned even if
    /// the record is not written afterwards.
    fn prepare_interned(&self, fields: &[(&str, &[u8])]) -> Result<BTreeMap<FieldId, Val>> {
        let Prepared { mut known, new } = self.prepare(fields)?;
        if !new.is_empty() {
            let names: Vec<&str> = new.iter().map(|&(name, _)| name).collect();
            let ids = self.names.intern_all(&names)?;
            known.extend(
                ids.into_iter()
                    .zip(new.into_iter().map(|(_, v)| Val::Plain(v))),
            );
        }
        Ok(known)
    }

    /// Writes record `key`: with `replace` its fields become exactly `sets`; otherwise
    /// `removes` are dropped and `sets` are merged into the existing fields.
    ///
    /// On failure no name is interned and the shard's records, values, counts and
    /// bitmaps are as before (a dictionary's internal slot layout may differ): the
    /// new names of `sets` are interned (all or none) last, once the record id and
    /// every value have been secured, and everything is rolled back if that fails.
    fn write(
        &mut self,
        key: &str,
        sets: Prepared<'_>,
        removes: &[FieldId],
        replace: bool,
    ) -> Result<()> {
        let existing = self.keys.get(key).copied();
        let rid = match existing {
            Some(rid) => rid,
            None => self.next_id()?,
        };
        let old: Vec<(FieldId, ValueId)> = existing
            .and_then(|r| self.record(r))
            .map(|r| r.fields.to_vec())
            .unwrap_or_default();
        // Marked before its values are added, which count its words; `undo` takes it back.
        if existing.is_none() {
            if let Some(leaving) = &mut self.leaving {
                if (leaving.rule)(key) {
                    leaving.ids.insert(rid.0);
                }
            }
        }

        // Target layout: (field, Keep(old id) | Set(new value)).
        let mut target: BTreeMap<FieldId, std::result::Result<ValueId, Val>> = BTreeMap::new();
        if !replace {
            for &(f, v) in &old {
                if !removes.contains(&f) {
                    target.insert(f, Ok(v));
                }
            }
        }
        for (f, val) in sets.known {
            let unchanged = old
                .iter()
                .find(|&&(of, _)| of == f)
                .filter(|&&(_, ov)| self.same_value(f, ov, &val))
                .map(|&(_, ov)| ov);
            target.insert(f, unchanged.ok_or(val));
        }

        // Add new values first; roll back on failure so the shard is unchanged.
        let mut fields = Vec::with_capacity(target.len() + sets.new.len());
        let mut added: Vec<(FieldId, ValueId)> = Vec::new();
        for (f, t) in target {
            let id = match t {
                Ok(id) => id,
                Err(val) => match self.acquire(f, &val, rid) {
                    Ok(id) => {
                        added.push((f, id));
                        id
                    }
                    Err(e) => {
                        self.undo(&added, &[], &old, rid);
                        return Err(e);
                    }
                },
            };
            fields.push((f, id));
        }
        if !sets.new.is_empty() {
            // New names are never schema fields, so their values are plain.
            let mut plain_added = Vec::with_capacity(sets.new.len());
            for (_, bytes) in &sets.new {
                match self.plain.add(bytes) {
                    Ok(id) => plain_added.push(id),
                    Err(e) => {
                        self.undo(&added, &plain_added, &old, rid);
                        return Err(e);
                    }
                }
            }
            // Nothing below can fail, so this is the point to intern.
            let names: Vec<&str> = sets.new.iter().map(|&(name, _)| name).collect();
            let ids = match self.names.intern_all(&names) {
                Ok(ids) => ids,
                Err(e) => {
                    self.undo(&added, &plain_added, &old, rid);
                    return Err(e);
                }
            };
            fields.extend(ids.into_iter().zip(plain_added));
            fields.sort_unstable_by_key(|&(f, _)| f);
        }
        // Release old values that are no longer referenced by this record.
        for &(f, v) in &old {
            if !fields.contains(&(f, v)) {
                let keep = fields.iter().find(|&&(nf, _)| nf == f).map(|&(_, nv)| nv);
                self.release(f, v, rid, keep);
            }
        }
        // Presence bitmaps for fields that still exist (release clears removed ones).
        for &(f, _) in &fields {
            if let Some(index) = self.indexes.get_mut(&f) {
                index.present.insert(rid.0);
            }
        }

        let record = Record {
            key: match existing.and_then(|r| self.record(r)) {
                Some(r) => r.key.clone(),
                None => Arc::from(key),
            },
            fields: fields.into_boxed_slice(),
        };
        let slot = rid.0 as usize;
        if slot >= self.records.len() {
            make_room(&mut self.records, slot + 1, 4);
            self.records.resize_with(slot + 1, || None);
        } else if existing.is_none() {
            self.free.pop();
        }
        if existing.is_none() {
            self.keys.insert(record.key.clone(), rid);
            self.live.insert(rid.0);
        }
        self.records[slot] = Some(record);
        self.note_change(rid);
        if replace {
            self.clear_expiry(rid);
        }
        Ok(())
    }

    /// Reverses the value acquisitions of a failed write: `added` (field, value) pairs
    /// and the `plain` values of new names. Restores the presence bits of the record's
    /// `old` fields, which releasing clears.
    fn undo(
        &mut self,
        added: &[(FieldId, ValueId)],
        plain: &[ValueId],
        old: &[(FieldId, ValueId)],
        rid: RecordId,
    ) {
        // Newest first, so reused ids go back on the free lists in their old order
        // (slots created by the failed write stay, as vacant slots).
        for &v in plain.iter().rev() {
            self.plain.remove(v);
        }
        for &(f, v) in added.iter().rev() {
            let keep = old.iter().find(|&&(of, _)| of == f).map(|&(_, ov)| ov);
            self.release(f, v, rid, keep);
        }
        for &(of, _) in old {
            if let Some(index) = self.indexes.get_mut(&of) {
                index.present.insert(rid.0);
            }
        }
        if self.record(rid).is_none() {
            self.unmark_leaving(rid);
        }
    }

    /// Picks a free record id (or a new one) without consuming it until commit.
    fn next_id(&self) -> Result<RecordId> {
        if let Some(&id) = self.free.last().filter(|_| !self.appends) {
            return Ok(RecordId(id));
        }
        let full = || Error::DictionaryFull("records".into());
        let id = u32::try_from(self.records.len()).map_err(|_| full())?;
        #[cfg(test)]
        if self.record_limit.is_some_and(|limit| id >= limit) {
            return Err(full());
        }
        Ok(RecordId(id))
    }

    fn same_value(&self, field: FieldId, id: ValueId, val: &Val) -> bool {
        match (self.indexes.get(&field).map(|i| &i.dict), val) {
            (Some(Dict::Text(d)), Val::Text(b)) => d.get(id) == Some(b.as_slice()),
            (Some(Dict::Numeric(d)), Val::Numeric(n)) => d.get(id) == Some(*n),
            (None, Val::Plain(b)) => self.plain.get(id) == Some(b.as_slice()),
            _ => false,
        }
    }

    fn acquire(&mut self, field: FieldId, val: &Val, rid: RecordId) -> Result<ValueId> {
        match (self.indexes.get_mut(&field), val) {
            (Some(index), Val::Text(b)) => {
                let FieldIndex { dict, tags, .. } = index;
                let Dict::Text(d) = dict else {
                    return Err(Error::WrongFieldType(field.0.to_string()));
                };
                let id = d.add(b, rid)?;
                if let Some(tags) = tags {
                    // All or nothing: a write that fails here is undone by its caller,
                    // which releases only what `acquire` returned.
                    if let Err(e) = tags.add(id, b, rid) {
                        d.remove(id, rid);
                        return Err(e);
                    }
                    if let Some(leaving) = &mut self.leaving {
                        leaving.add_words(field, rid, || tags.word_count(id, b));
                    }
                }
                Ok(id)
            }
            (Some(index), Val::Numeric(n)) => match &mut index.dict {
                Dict::Numeric(d) => d.add(*n, rid),
                Dict::Text(_) => Err(Error::WrongFieldType(field.0.to_string())),
            },
            (None, Val::Plain(b)) => self.plain.add(b),
            _ => Err(Error::WrongFieldType(field.0.to_string())),
        }
    }

    /// Releases value `id` of `field` held by `rid`. `keep`: the value of the same field
    /// the record still holds, if any, whose tag tokens must stay.
    fn release(&mut self, field: FieldId, id: ValueId, rid: RecordId, keep: Option<ValueId>) {
        match self.indexes.get_mut(&field) {
            Some(index) => {
                let FieldIndex {
                    dict,
                    present,
                    tags,
                } = index;
                match dict {
                    Dict::Text(d) => {
                        if let (Some(tags), Some(value)) = (tags.as_mut(), d.get(id)) {
                            tags.remove(id, value, keep.and_then(|k| d.get(k)), rid);
                            if let Some(leaving) = &mut self.leaving {
                                leaving.remove_words(field, rid, || tags.word_count(id, value));
                            }
                        }
                        let removed = d.remove(id, rid);
                        if let Some(tags) = tags.as_mut().filter(|_| d.get(id).is_none()) {
                            if let Some(counts) = &mut tags.counts {
                                counts.remove(id);
                            }
                        }
                        removed
                    }
                    Dict::Numeric(d) => d.remove(id, rid),
                };
                present.remove(rid.0);
            }
            None => {
                self.plain.remove(id);
            }
        }
    }

    fn value_bytes(&self, field: FieldId, id: ValueId) -> Option<Vec<u8>> {
        self.stored_value(field, id).map(StoredValue::to_bytes)
    }

    /// The stored value `id` of `field`, borrowed.
    fn stored_value(&self, field: FieldId, id: ValueId) -> Option<StoredValue<'_>> {
        match self.indexes.get(&field).map(|i| &i.dict) {
            Some(Dict::Text(d)) => d.get(id).map(StoredValue::Bytes),
            Some(Dict::Numeric(d)) => d.get(id).map(StoredValue::Number),
            None => self.plain.get(id).map(StoredValue::Bytes),
        }
    }
}

/// Empty indexes for every field of `schema`.
fn empty_indexes(schema: &ResolvedSchema) -> BTreeMap<FieldId, FieldIndex> {
    schema
        .fields()
        .map(|(id, field_type)| {
            let (dict, tags) = match field_type {
                FieldType::Text => (Dict::Text(TextDict::new()), None),
                FieldType::Numeric => (Dict::Numeric(NumericDict::new()), None),
                FieldType::Tag(options) => {
                    (Dict::Text(TextDict::new()), Some(TagIndex::new(options)))
                }
            };
            (
                id,
                FieldIndex {
                    dict,
                    present: RoaringBitmap::new(),
                    tags,
                },
            )
        })
        .collect()
}

/// Whether the fast path can never overflow a store: at most `u32::MAX` records and
/// at most `u32::MAX` field values in total (so no store needs more ids than that).
fn fits_bulk_build(records: &[RecordInput<'_>]) -> bool {
    let limit = u64::from(u32::MAX);
    let values: u64 = records.iter().map(|(_, fields)| fields.len() as u64).sum();
    (records.len() as u64) <= limit && values <= limit
}

impl Record {
    fn has(&self, field: FieldId) -> bool {
        self.fields.iter().any(|&(f, _)| f == field)
    }

    /// Its value of `field`, if it has the field.
    fn value(&self, field: FieldId) -> Option<ValueId> {
        let at = self.fields.binary_search_by_key(&field, |&(f, _)| f).ok()?;
        Some(self.fields[at].1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::position::{OrderedBy, Position};
    use crate::schema::Schema;
    use proptest::prelude::*;

    thread_local! {
        /// How many texts this thread has read to look for a phrase.
        pub(super) static PHRASE_TEXTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Of 40 records with the phrase of a should part, only the 3 that the rest finds are looked at,
    /// and none of them to find the records.
    #[test]
    fn a_should_part_is_checked_only_for_the_records_found() -> Result<()> {
        let names = Arc::new(FieldNames::new());
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new().tag("title", words).resolve(&names)?;
        let mut s = Shard::new(schema, names);
        for i in 0..40 {
            let title = match i {
                0 | 1 => "red shoes rare",
                2 => "shoes red rare",
                _ => "red shoes",
            };
            s.insert(&format!("k{i}"), &[("title", title.as_bytes())])?;
        }
        let phrase = Filter::phrase("title", ["red", "shoes"], Some(0), true);
        let rare = Filter::eq("title", "rare");
        let query = Query::new().filter(Filter::and([rare, phrase.clone().optional()]));
        let spec = ScoreSpec::new([("title", 1.0)]);
        let view = View {
            now: 0,
            leaving: false,
        };
        let mut stats = ScoreStats::new();
        stats.add_documents(40, 83);
        for token in ["red", "shoes"] {
            stats.add_term(token.as_bytes(), 40);
        }
        stats.add_term(b"rare", 3);

        PHRASE_TEXTS.set(0);
        assert_eq!(s.evaluate(&query.filter).len(), 3);
        s.score_tokens(&query.filter);
        assert_eq!(PHRASE_TEXTS.get(), 0);
        let (total, mut rows) = s.score_scan(&query, &spec, &stats, &RowFields::None, view, 9)?;
        assert_eq!((total, PHRASE_TEXTS.get()), (3, 3));
        let keys: Vec<&str> = rows.iter().map(|row| &*row.key).collect();
        assert_eq!(keys, ["k0", "k1", "k2"]);
        assert!(rows[1].score > rows[2].score);

        // A page of a sort: the rows of the page only.
        PHRASE_TEXTS.set(0);
        let scores: Vec<_> = rows.iter().map(|row| row.score).collect();
        rows.iter_mut().for_each(|row| row.score = None);
        let mut page: Vec<&mut Row> = rows.iter_mut().skip(1).collect();
        s.score_rows(&query, &spec, &stats, view, &mut page)?;
        assert_eq!(PHRASE_TEXTS.get(), 2);
        assert_eq!(
            rows[1..].iter().map(|r| r.score).collect::<Vec<_>>(),
            scores[1..]
        );
        // Without the part before them, all are read.
        s.evaluate(&phrase);
        assert_eq!(PHRASE_TEXTS.get(), 42);
        Ok(())
    }

    fn shard() -> Shard {
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .text("color")
            .numeric("price")
            .resolve(&names)
            .expect("schema");
        Shard::new(schema, names)
    }

    /// T108: a case-sensitive whole tag keeps no token index of its own, after single
    /// writes and after a bulk build; a plain or lower-cased whole tag still does.
    #[test]
    fn only_a_case_sensitive_whole_tag_shares_its_value_dictionary() -> Result<()> {
        let whole = TagOptions {
            case_sensitive: true,
            fold_sort: true,
            whole: true,
            ..TagOptions::default()
        };
        let lower = TagOptions {
            case_sensitive: false,
            ..whole.clone()
        };
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .tag("w", whole)
            .tag("l", lower)
            .tag("t", TagOptions::default())
            .resolve(&names)?;
        let own_tokens = |s: &Shard, field: &str| {
            let id = s.names.get(field).expect("field");
            s.indexes[&id].tags.as_ref().map(|t| t.tokens.is_some())
        };
        let mut bulk = Shard::new(schema.clone(), Arc::clone(&names));
        let fields: &[(&str, &[u8])] = &[("w", b"Red"), ("l", b"Red"), ("t", b"Red")];
        assert!(bulk
            .insert_batch(&[("a", fields)])
            .iter()
            .all(Result::is_ok));
        let mut single = Shard::new(schema, names);
        single.insert("a", fields)?;
        for s in [&bulk, &single] {
            assert_eq!(own_tokens(s, "w"), Some(false));
            assert_eq!(own_tokens(s, "l"), Some(true));
            assert_eq!(own_tokens(s, "t"), Some(true));
            assert_eq!(s.evaluate(&Filter::eq("w", "Red")).len(), 1);
            assert_eq!(s.evaluate(&Filter::eq("w", "red")).len(), 0);
            assert_eq!(s.evaluate(&Filter::eq("l", "red")).len(), 1);
            s.check_invariants().map_err(Error::CorruptSnapshot)?;
        }
        Ok(())
    }

    #[test]
    fn every_write_entry_point_moves_the_epoch_and_reads_do_not() {
        let mut s = shard();
        let mut seen = s.epoch();
        let mut moved = |s: &Shard| {
            let now = s.epoch();
            let changed = now != seen;
            seen = now;
            changed
        };
        assert!(s.insert("a", &[("color", b"red")]).is_ok());
        assert!(moved(&s), "insert");
        let _ = s.get("a");
        let _ = s.evaluate(&crate::query::filter::Filter::All);
        assert!(!moved(&s), "reads leave the epoch alone");
        assert!(s.insert_batch(&[("b", &[("price", b"1")])])[0].is_ok());
        assert!(moved(&s), "insert_batch");
        assert!(s.set_fields("a", &[("price", b"2")]).is_ok());
        assert!(moved(&s), "set_fields");
        assert_eq!(s.remove_fields("a", &["price"]), 1);
        assert!(moved(&s), "remove_fields");
        assert!(s.set_expiry("a", Some(5)).is_some());
        assert!(moved(&s), "set_expiry");
        assert!(!s.has_due(4));
        assert_eq!(s.remove_due(4, 10), 0);
        assert!(!moved(&s), "nothing due: no change");
        assert_eq!(s.remove_due(5, 10), 1);
        assert!(moved(&s), "remove_due");
        s.set_leaving(Some(Arc::new(|key| key == "b")));
        assert!(moved(&s), "set_leaving");
        s.set_leaving(None);
        assert!(moved(&s), "set_leaving to none");
        assert!(s.delete("b"));
        assert!(moved(&s), "delete");
    }

    #[test]
    fn the_marks_of_leaving_records_follow_every_write() -> Result<()> {
        let names = Arc::new(FieldNames::new());
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new().tag("body", words).numeric("n");
        let mut s = Shard::new(schema.resolve(&names)?, names);
        s.set_leaving(Some(Arc::new(|key| key.starts_with("old"))));
        // The bulk build of an empty shard marks too.
        let outcomes = s.insert_batch(&[
            ("old:1", &[("body", b"a red fox")]),
            ("new:1", &[("body", b"dog")]),
        ]);
        assert!(outcomes.iter().all(Result::is_ok));
        assert_eq!(s.check_invariants(), Ok(()));
        assert_eq!(s.leaving_keys(10), ["old:1".into()]);

        s.insert("old:2", &[("body", b"one two"), ("n", b"1")])?;
        s.set_fields("old:1", &[("body", b"fox")])?;
        s.remove_fields("old:2", &["body"]);
        assert_eq!(s.check_invariants(), Ok(()));

        // A write that fails for want of room marks nothing.
        s.record_limit = Some(3);
        assert!(s.insert("old:3", &[("body", b"three")]).is_err());
        assert!(s.insert("old:2", &[("n", b"x")]).is_err());
        assert_eq!(s.check_invariants(), Ok(()));
        s.record_limit = None;

        // A record id taken over by a visible record is not marked.
        assert!(s.delete("old:1"));
        s.insert("new:2", &[("body", b"cat")])?;
        assert_eq!(s.check_invariants(), Ok(()));
        assert_eq!(s.leaving_keys(10), ["old:2".into()]);
        s.set_leaving(None);
        assert!(!s.has_leaving());
        Ok(())
    }

    /// A shard with the word fields `title` and `body`, holding `(key, title, body)`; an empty
    /// text is left out.
    fn texts(records: &[(&str, &str, &str)]) -> Result<Shard> {
        let words = TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .tag("title", words.clone())
            .tag("body", words)
            .resolve(&names)?;
        let mut s = Shard::new(schema, names);
        for &(key, title, body) in records {
            let fields: Vec<(&str, &[u8])> = [("title", title), ("body", body)]
                .into_iter()
                .filter(|(_, text)| !text.is_empty())
                .map(|(name, text)| (name, text.as_bytes()))
                .collect();
            s.insert(key, &fields)?;
        }
        Ok(s)
    }

    /// Patterns that differ in case alone are one over two fields of which one folds the case, and
    /// two in a field, or over fields, that keep it.
    #[test]
    fn patterns_that_differ_in_case_are_one_over_other_fields_only() -> Result<()> {
        let options = |case_sensitive| TagOptions {
            words: true,
            case_sensitive,
            ..TagOptions::default()
        };
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .tag("title", options(true))
            .tag("body", options(false))
            .tag("notes", options(true))
            .resolve(&names)?;
        let mut s = Shard::new(schema, names);
        s.insert(
            "a",
            &[("title", b"fox"), ("body", b"fox"), ("notes", b"fox")],
        )?;
        let (once, _) = fixed_score(&s, "a", &Filter::eq("body", "fox"));
        let cased = |word: &str| Filter::or([fuzzy("title", word), fuzzy("body", "fox")]);
        // `Fox` and `fox` are each at most one edit from `fox`.
        for (filter, count) in [
            (cased("Fox"), 1.0),
            (
                Filter::or([fuzzy("title", "Fox"), fuzzy("title", "fox")]),
                2.0,
            ),
            (Filter::or([cased("Fox"), cased("fox")]), 2.0),
            // Neither field folds the case, so these are two patterns, also next to one that does.
            (
                Filter::or([fuzzy("title", "Fox"), fuzzy("notes", "fox")]),
                2.0,
            ),
            (
                Filter::or([
                    fuzzy("title", "Fox"),
                    fuzzy("body", "fox"),
                    fuzzy("notes", "fox"),
                ]),
                2.0,
            ),
            (
                Filter::or([fuzzy("title", "fox"), fuzzy("notes", "fox")]),
                1.0,
            ),
            // `fox` in the body goes with `fox` in the title, not with `Fo*`, which finds nothing.
            (
                Filter::or([
                    prefix("title", "Fo"),
                    prefix("title", "fo"),
                    prefix("body", "fo"),
                ]),
                1.0,
            ),
        ] {
            let (score, _) = fixed_score(&s, "a", &filter);
            assert!((score - count * once).abs() < 1e-12, "{filter:?}: {score}");
        }
        Ok(())
    }

    /// The words of the other scored fields are those a pattern would match in its own field, as
    /// that field spells them.
    #[test]
    fn other_field_tokens_name_the_words_of_the_other_scored_fields() -> Result<()> {
        let s = texts(&[("a", "dog", "fox running"), ("b", "fig", "bar")])?;
        let both = [("title", 1.0), ("body", 1.0)];
        let filter = Filter::and([prefix("title", "FO"), prefix("title", "fo")]);
        assert!(s.score_tokens(&filter).is_empty());
        assert_eq!(s.other_field_tokens(&filter, &both), [b"fox"], "once");
        assert!(s.other_field_tokens(&filter, &both[..1]).is_empty());
        let infix = pattern("title", Pattern::Contains(b"run".to_vec()));
        assert_eq!(s.other_field_tokens(&infix, &both), [b"running"], "no stem");
        assert!(s.other_field_tokens(&infix.negated(), &both).is_empty());
        Ok(())
    }

    /// A dictionary is read once for each pattern as its fields fold it, and not again where the
    /// score tree reads it: a pattern over every field adds no scan.
    #[test]
    fn a_pattern_over_every_field_reads_no_dictionary_twice() -> Result<()> {
        const FIELDS: [&str; 6] = ["f0", "f1", "f2", "f3", "cased0", "cased1"];
        let names = Arc::new(FieldNames::new());
        let schema = FIELDS.iter().fold(Schema::new(), |schema, name| {
            let options = TagOptions {
                words: true,
                case_sensitive: name.starts_with("cased"),
                ..TagOptions::default()
            };
            schema.tag(name, options)
        });
        let mut s = Shard::new(schema.resolve(&names)?, names);
        s.insert("a", &FIELDS.map(|name| (name, &b"fox"[..])))?;
        let scored = FIELDS.map(|name| (name, 1.0));
        let over = |fields: &[&str], word: &str| {
            let infix = Pattern::Contains(word.into());
            Filter::or(fields.iter().map(|f| pattern(f, infix.clone())))
        };
        for (filter, scans) in [
            (over(&FIELDS, "ox"), 0),
            (over(&FIELDS[..1], "ox"), 5),
            (over(&FIELDS[..4], "ox"), 2),
            // `OX` and `ox`: twelve pairs, six of them in the score tree.
            (over(&FIELDS, "OX"), 6),
            (Filter::or([over(&FIELDS, "ox"), over(&FIELDS, "ox")]), 0),
            (Filter::and([over(&FIELDS, "ox"), over(&FIELDS, "fo")]), 0),
            (
                Filter::and([over(&FIELDS[..1], "ox"), over(&FIELDS[1..2], "ox")]),
                4,
            ),
        ] {
            let found = s.other_field_scans(&filter, &scored);
            assert_eq!(found.len(), scans, "{filter:?}");
        }
        assert_eq!(s.score_tokens(&over(&FIELDS, "ox")), [b"fox"]);
        Ok(())
    }

    proptest! {
        /// The best rows of a scored query are those of scoring every match and sorting them all.
        #[test]
        fn score_scan_equals_a_full_sort(
            records in prop::collection::btree_map("[a-c]{1,3}", (0usize..4, 0usize..5), 0..25),
            take in prop_oneof![0usize..8, Just(usize::MAX)],
            default_score in prop::sample::select(vec![1.0, 0.5, 0.0, -1.0]),
            after in prop::option::of(0usize..25),
        ) {
            const TITLES: [&str; 4] = ["", "fox", "fox running far", "fig foo fox fox"];
            const TAGS: [&str; 5] = ["", "red", "blue", "red,blue", "green"];
            let names = Arc::new(FieldNames::new());
            let words = TagOptions { words: true, stem: true, ..TagOptions::default() };
            let schema = Schema::new()
                .tag("title", words)
                .tag("cat", TagOptions::default())
                .resolve(&names)?;
            let mut s = Shard::new(schema, names);
            for (key, &(title, tag)) in &records {
                let fields = [("title", TITLES[title].as_bytes()), ("cat", TAGS[tag].as_bytes())];
                s.insert(key, &fields)?;
            }
            let view = View { now: 0, leaving: false };
            let spec = ScoreSpec::new([("title", 1.0)]).default_score(default_score).explain();
            let refs = spec.field_refs();
            let red = || Filter::eq("cat", "red");
            let fox = || Filter::eq("title", "fox");
            for filter in [
                red(),
                red().negated(),
                Filter::or([red(), Filter::eq("cat", "blue")]),
                fox(),
                prefix("title", "fo"),
                Filter::All,
                Filter::and([red(), fox()]),
                Filter::or([red(), fox()]),
                Filter::and([red(), Filter::All]),
                Filter::and([fox(), Filter::and([red(), prefix("title", "f")]).optional()]),
                Filter::or([red(), fox().optional()]),
            ] {
                let tokens = s.score_tokens(&filter);
                let mut holders = vec![0; tokens.len()];
                let mut stats = s.score_stats_at(&refs, &tokens, false, view, &mut holders, Deadline::default())?;
                for (token, docs) in tokens.iter().zip(holders) {
                    stats.add_term(token, docs);
                }
                let mut query = Query::new().filter(filter.clone());
                let node = s.score_node(&filter, &s.evaluate(&filter));
                let mut all: Vec<(f64, String, Option<Explain>)> = s
                    .evaluate(&filter)
                    .iter()
                    .map(RecordId)
                    .map(|rid| (
                        s.score_of(rid, &node, &refs, &stats, default_score),
                        s.record_key(rid).expect("a match").to_string(),
                        s.explain_of(rid, &node, &refs, &stats, default_score),
                    ))
                    .collect();
                all.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                let total = all.len() as u64;
                if let Some(at) = after.filter(|&at| at < all.len()) {
                    let (score, key, _) = &all[at];
                    query = query.after(Position {
                        by: OrderedBy::Score { score: *score, stats: None },
                        key: key.as_str().into(),
                    });
                    all.drain(..=at);
                }
                all.truncate(take);
                let (found, rows) =
                    s.score_scan(&query, &spec, &stats, &RowFields::None, view, take)?;
                prop_assert_eq!(found, total);
                let bits = |score: f64| score.to_bits();
                let rows: Vec<_> = rows
                    .into_iter()
                    .map(|row| (row.score.map(bits), row.key.to_string(), row.explain))
                    .collect();
                let all: Vec<_> = all
                    .into_iter()
                    .map(|(score, key, explain)| (Some(bits(score)), key, explain))
                    .collect();
                prop_assert_eq!(rows, all, "{:?}", filter);
            }
        }
    }

    /// The score and explanation of `key` for `filter`, with statistics that never change.
    fn fixed_score(s: &Shard, key: &str, filter: &Filter) -> (f64, Option<Explain>) {
        let mut stats = ScoreStats::new();
        stats.add_documents(100, 400);
        for (docs, word) in (1..).zip(["fox", "foo", "fig", "+run", "running", "bar"]) {
            stats.add_term(word.as_bytes(), docs * 3);
        }
        let spec = ScoreSpec::new([("title", 1.0), ("body", 1.0)]).explain();
        let query = Query::new().filter(filter.clone());
        let (_, rows) = s
            .score_scan(
                &query,
                &spec,
                &stats,
                &RowFields::None,
                View {
                    now: 0,
                    leaving: false,
                },
                usize::MAX,
            )
            .expect("unlimited scoring");
        let row = rows
            .into_iter()
            .find(|row| &*row.key == key)
            .expect("the record matches");
        (row.score.expect("a scored row"), row.explain)
    }

    fn pattern(field: &str, pattern: Pattern) -> Filter {
        Filter::Pattern(field.into(), pattern)
    }

    fn prefix(field: &str, word: &str) -> Filter {
        pattern(field, Pattern::Prefix(word.into()))
    }

    fn fuzzy(field: &str, word: &str) -> Filter {
        let word = word.into();
        pattern(field, Pattern::Fuzzy { word, edits: 1 })
    }

    fn in_both(make: impl Fn(&str) -> Filter) -> Filter {
        Filter::or([make("title"), make("body")])
    }

    /// Records whose words come close to those of the patterns below.
    const OTHERS: [(&str, &str, &str); 5] = [
        ("o1", "fig", ""),
        ("o2", "foo", "fig"),
        ("o3", "", "foo box"),
        ("o4", "fax runner", "running"),
        ("o5", "bar", "bard fox"),
    ];

    /// Two patterns joined by OR, or a pattern and a word list, each count, whether or not
    /// they find the same words of the shard.
    #[test]
    fn an_or_of_patterns_scores_apart_from_other_words() -> Result<()> {
        let mut s = texts(&[("a", "", "fox")])?;
        let (once, _) = fixed_score(&s, "a", &Filter::eq("body", "fox"));
        let ors = [
            Filter::or([prefix("body", "f"), prefix("body", "fo")]),
            Filter::or([prefix("body", "fo"), Filter::one_of("body", ["fox"])]),
            Filter::or([prefix("body", "fo"), fuzzy("body", "fox")]),
            Filter::or([
                pattern("body", Pattern::Suffix(b"ox".to_vec())),
                pattern("body", Pattern::Contains(b"o".to_vec())),
            ]),
        ];
        let before: Vec<_> = ors.iter().map(|or| fixed_score(&s, "a", or)).collect();
        for (score, _) in &before {
            assert_eq!(*score, once + once);
        }
        for (key, title, body) in OTHERS {
            s.insert(
                key,
                &[("title", title.as_bytes()), ("body", body.as_bytes())],
            )?;
            for (or, before) in ors.iter().zip(&before) {
                assert_eq!(&fixed_score(&s, "a", or), before, "{or:?} after {key}");
            }
        }
        // The same pattern twice is one, also when written in another case.
        let twice = Filter::or([prefix("body", "fo"), prefix("body", "FO")]);
        assert_eq!(fixed_score(&s, "a", &twice).0, once);
        Ok(())
    }

    /// One pattern in several fields is one term: a word counts once, whichever of the fields
    /// hold it and whatever else they hold.
    #[test]
    fn a_pattern_over_several_fields_counts_a_word_once() -> Result<()> {
        use crate::query::filter::Glob;
        let wildcard = vec![Glob::Byte(b'f'), Glob::One, Glob::Byte(b'x')];
        let patterns = [
            Pattern::Prefix(b"fo".to_vec()),
            Pattern::Suffix(b"ox".to_vec()),
            Pattern::Contains(b"o".to_vec()),
            Pattern::Wildcard(wildcard),
            Pattern::Fuzzy {
                word: b"fox".to_vec(),
                edits: 1,
            },
        ];
        for (title, body) in [("fox", ""), ("", "fox"), ("fox", "fox")] {
            for others in [&OTHERS[..0], &OTHERS[1..2], &OTHERS[2..3], &OTHERS] {
                let mut records = vec![("a", title, body)];
                records.extend(others);
                let s = texts(&records)?;
                let (once, _) = fixed_score(&s, "a", &in_both(|f| Filter::eq(f, "fox")));
                for p in &patterns {
                    let or = in_both(|field| pattern(field, p.clone()));
                    let (score, _) = fixed_score(&s, "a", &or);
                    assert_eq!(score, once, "{p:?} in {title:?}, {body:?} with {others:?}");
                }
            }
        }
        Ok(())
    }

    /// A record scores for any filter as it does alone in its shard: nested ORs and ANDs, stems,
    /// negations, and a pattern on one field whose words another field of the record holds.
    #[test]
    fn a_record_scores_as_if_alone_in_its_shard() -> Result<()> {
        let stem = |field: &str| Filter::or([Filter::eq(field, "run"), Filter::eq(field, "+run")]);
        let each = |a: Filter, b: Filter| Filter::and([a, b]);
        let filters = [
            prefix("title", "fo"),
            Filter::or([prefix("title", "fo"), Filter::eq("body", "bar").negated()]),
            Filter::or([in_both(|f| prefix(f, "fo")), in_both(|f| prefix(f, "f"))]),
            Filter::or([prefix("title", "fo"), in_both(|f| prefix(f, "fo"))]),
            Filter::and([in_both(|f| prefix(f, "fo")), in_both(|f| fuzzy(f, "bar"))]),
            in_both(|f| each(prefix(f, "fo"), Filter::All)),
            in_both(|f| Filter::or([prefix(f, "ru"), stem(f)])),
            Filter::or([in_both(stem), in_both(|f| prefix(f, "+ru"))]),
        ];
        let records = [
            ("a", "fox", "foo bar"),
            ("b", "foo", "running fox"),
            ("c", "fox running", "running bar"),
        ];
        for filter in &filters {
            for record in records {
                let alone = texts(&[record])?;
                if alone.evaluate(filter).is_empty() {
                    continue;
                }
                let mut all = OTHERS.to_vec();
                all.extend(records);
                let expected = fixed_score(&alone, record.0, filter);
                let found = fixed_score(&texts(&all)?, record.0, filter);
                assert_eq!(found, expected, "{filter:?} for {record:?}");
            }
        }
        Ok(())
    }

    const WORD_FIELDS: [&str; 6] = ["plain", "stems", "case", "grams", "edges", "english"];

    /// A shard with a field for each way to make words of a text, and a tag field.
    fn word_fields() -> Shard {
        use crate::analyzer::{Analyzer, AnalyzerDef, Filter, Tokenizer};
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let stems = TagOptions {
            stem: true,
            keep_empty: true,
            ..words.clone()
        };
        let case = TagOptions {
            case_sensitive: true,
            ..stems.clone()
        };
        let analyzed = |tokenizer| {
            let filters = vec![Filter::Lowercase, Filter::Stem(Language::English)];
            TagOptions::analyzed(AnalyzerDef { tokenizer, filters }).unwrap()
        };
        let english = Analyzer::from_name("english").unwrap().definition();
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .tag("plain", words)
            .tag("stems", stems)
            .tag("case", case)
            .tag("grams", analyzed(Tokenizer::Ngram { min: 2, max: 3 }))
            .tag("edges", analyzed(Tokenizer::EdgeNgram { min: 1, max: 4 }))
            .tag("english", TagOptions::analyzed(english).unwrap())
            .tag("cat", TagOptions::default())
            .resolve(&names)
            .unwrap();
        Shard::new(schema, names)
    }

    /// Every record of `s` has the words, scores and explanations in the index that its texts give.
    fn check_scores(s: &Shard, weights: &[f64]) -> std::result::Result<(), TestCaseError> {
        prop_assert_eq!(s.check_invariants(), Ok(()));
        let weights = weights.iter().copied().chain([1.0]);
        let fields: Vec<_> = WORD_FIELDS
            .into_iter()
            .chain(["cat"])
            .zip(weights)
            .collect();
        let filters = WORD_FIELDS.into_iter().flat_map(|field| {
            [
                Filter::or([Filter::eq(field, "run"), Filter::eq(field, "+run")]),
                Filter::one_of(field, ["fox", "Fox", "ox", "nope"]),
                prefix(field, "r"),
                prefix(field, "+"),
            ]
        });
        let mut filters: Vec<Filter> = filters.collect();
        filters.push(Filter::All);
        let over_all = |word| Filter::or(WORD_FIELDS.map(|field| Filter::eq(field, word)));
        filters.push(Filter::and([over_all("runs"), over_all("fox")]));
        filters.push(Filter::or(WORD_FIELDS.map(|field| prefix(field, "ru"))));
        for filter in &filters {
            for fields in [&fields[..], &fields[..6], &fields[1..2]] {
                let node = s.score_node(filter, &s.evaluate(filter));
                let tokens = s.score_tokens(filter);
                let mut stats = ScoreStats::new();
                stats.add_documents(100, 431);
                for (docs, token) in (1..).zip(&tokens) {
                    stats.add_term(token, docs % 50);
                }
                let reader = s.score_reader(fields, tokens.clone(), Deadline::default())?;
                for rid in s.live.iter().map(RecordId) {
                    let doc = s.doc_terms_of(rid, fields).unwrap();
                    let words = reader.words(rid).unwrap();
                    prop_assert_eq!(words.length(), doc.length());
                    for token in &tokens {
                        prop_assert_eq!(words.freq(token), doc.freq(token), "{:?}", token);
                    }
                    let tree = node.for_record(rid, &doc, Deadline::default());
                    let want = crate::score::score(&tree, &doc, &stats, 0.7);
                    let score = want.as_ref().map_or(0.0, |scored| scored.score);
                    let found = s.score_of(rid, &node, fields, &stats, 0.7);
                    prop_assert_eq!(found.to_bits(), score.to_bits(), "{:?}", filter);
                    let explain = s.explain_of(rid, &node, fields, &stats, 0.7);
                    prop_assert_eq!(explain, want.map(|scored| scored.explain));
                }
            }
        }
        // The statistics leave out the words of the records that are due.
        for now in [0, 5] {
            let view = View {
                now,
                leaving: false,
            };
            let stats =
                s.score_stats_at(&fields[..6], &[], false, view, &mut [], Deadline::default())?;
            let seen = s
                .live
                .iter()
                .map(RecordId)
                .filter(|rid| !s.hidden(*rid, view));
            let lengths = seen.map(|rid| s.doc_terms_of(rid, &fields[..6]).unwrap().length());
            prop_assert_eq!(stats.total_length(), lengths.map(u64::from).sum::<u64>());
        }
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum TextOp {
        Insert(usize, Vec<(usize, String)>),
        Set(usize, usize, String),
        Remove(usize, usize),
        Delete(usize),
        Expire(usize),
        Copy,
    }

    fn a_text() -> impl Strategy<Value = String> {
        let word = prop::sample::select(vec![
            "fox", "Fox", "run", "runs", "running", "the", "\\+run", "ox", "banana", "x,y",
        ]);
        prop::collection::vec(word, 0..7).prop_map(|words| words.join(" "))
    }

    fn some_texts() -> impl Strategy<Value = Vec<(usize, String)>> {
        prop::collection::vec((0..7usize, a_text()), 0..7)
    }

    fn text_op() -> impl Strategy<Value = TextOp> {
        prop_oneof![
            5 => (0..6usize, some_texts()).prop_map(|(k, t)| TextOp::Insert(k, t)),
            4 => (0..6usize, 0..7usize, a_text()).prop_map(|(k, f, t)| TextOp::Set(k, f, t)),
            1 => (0..6usize, 0..7usize).prop_map(|(k, f)| TextOp::Remove(k, f)),
            2 => (0..6usize).prop_map(TextOp::Delete),
            1 => (0..6usize).prop_map(TextOp::Expire),
            1 => Just(TextOp::Copy),
        ]
    }

    /// Puts a copy in the place of `s`, which first gets the room that makes it worth one.
    fn copied(s: &mut Shard) {
        let gone: Vec<String> = (0..300).map(|i| format!("gone{i} gone{i}")).collect();
        for text in &gone {
            s.insert(text, &[("plain", text.as_bytes())]).unwrap();
        }
        for text in &gone {
            s.delete(text);
        }
        let copy = s.begin_copy().expect("worth it");
        copy.finish(s).unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        #[test]
        fn scores_from_the_index_equal_those_from_the_text(
            loaded in prop::collection::vec(some_texts(), 0..6),
            ops in prop::collection::vec(text_op(), 0..20),
            weights in prop::collection::vec(prop::sample::select(vec![0.5, 1.0, 2.5, 5.0, 12.0]), 6),
        ) {
            let name = |field: usize| WORD_FIELDS.get(field).copied().unwrap_or("cat");
            fn borrowed(
                texts: &[(usize, String)],
                name: impl Fn(usize) -> &'static str,
            ) -> Vec<(&'static str, &[u8])> {
                texts.iter().map(|(field, text)| (name(*field), text.as_bytes())).collect()
            }
            let mut s = word_fields();
            let keys: Vec<String> = (0..6).map(|key| key.to_string()).collect();
            let records: Vec<_> = loaded.iter().map(|texts| borrowed(texts, name)).collect();
            let records: Vec<RecordInput<'_>> =
                keys.iter().zip(&records).map(|(k, f)| (k.as_str(), f.as_slice())).collect();
            prop_assert!(s.insert_batch(&records).iter().all(|r| r.is_ok()));
            check_scores(&s, &weights)?;
            for op in &ops {
                match op {
                    TextOp::Insert(key, texts) => s.insert(&keys[*key], &borrowed(texts, name))?,
                    TextOp::Set(key, field, text) => {
                        s.set_fields(&keys[*key], &[(name(*field), text.as_bytes())])?;
                    }
                    TextOp::Remove(key, field) => {
                        s.remove_fields(&keys[*key], &[name(*field)]);
                    }
                    TextOp::Delete(key) => {
                        s.delete(&keys[*key]);
                    }
                    TextOp::Expire(key) => {
                        s.set_expiry(&keys[*key], Some(5));
                    }
                    TextOp::Copy => copied(&mut s),
                }
                prop_assert_eq!(s.check_invariants(), Ok(()));
            }
            check_scores(&s, &weights)?;
        }
    }

    /// The id of a value that is gone names the next new value, which has none of the counts of
    /// the old one; also when a write that made a value is undone.
    #[test]
    fn a_reused_value_id_has_its_own_counts() -> Result<()> {
        let mut s = texts(&[("a", "fox fox box", ""), ("b", "other", "")])?;
        let title = s.names.get("title").expect("title");
        let id = |s: &Shard, key: &str| {
            let record = s.record(s.keys[key]).expect("a record");
            record.value(title).expect("a title")
        };
        let counts = |s: &Shard, key: &str| {
            let counts = s.indexes[&title]
                .tags
                .as_ref()
                .and_then(|t| t.counts.as_ref());
            let counts = counts.expect("a word field");
            let id = id(s, key);
            (counts.length(id), counts.tokens(id).len())
        };
        // `fox` occurs twice.
        assert_eq!(counts(&s, "a"), (3, 1));
        let old = id(&s, "a");
        assert!(s.delete("a"));
        s.insert("c", &[("title", b"fox")])?;
        assert_eq!((id(&s, "c"), counts(&s, "c")), (old, (1, 0)));
        s.check_invariants().map_err(Error::CorruptSnapshot)?;

        // The last value of the write does not fit, so its title is undone.
        s.plain.set_entry_limit(Some(0));
        let write = [("title", &b"red red red"[..]), ("note", b"n")];
        assert!(s.insert("d", &write).is_err());
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        s.plain.set_entry_limit(None);
        // Nor does one of its words.
        let limit = |s: &mut Shard, limit| {
            let tags = s.indexes.get_mut(&title).and_then(|i| i.tags.as_mut());
            let tokens = tags.and_then(|tags| tags.tokens.as_mut());
            tokens.expect("a word field").set_entry_limit(limit);
        };
        let tokens = s.indexes[&title].token_dict().map_or(0, TextDict::len);
        limit(&mut s, Some(tokens + 1));
        assert!(s.insert("d", &[("title", b"red red blue")]).is_err());
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        limit(&mut s, None);
        s.insert("d", &[("title", b"one two")])?;
        assert_eq!(counts(&s, "d"), (2, 0));
        s.check_invariants().map_err(Error::CorruptSnapshot)
    }

    fn get(s: &Shard, key: &str) -> Vec<(String, String)> {
        s.get(key)
            .expect("record")
            .into_iter()
            .map(|(n, v)| (n.to_string(), String::from_utf8(v).expect("utf8")))
            .collect()
    }

    fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
        v.iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    }

    fn text_bitmap(s: &Shard, value: &[u8]) -> Option<Vec<u32>> {
        let f = s.names.get("color")?;
        match &s.indexes.get(&f)?.dict {
            Dict::Text(d) => d.bitmap(value).map(|b| b.iter().collect()),
            Dict::Numeric(_) => None,
        }
    }

    #[test]
    fn insert_get_exists_len() -> Result<()> {
        let mut s = shard();
        assert!(s.is_empty());
        s.insert(
            "a",
            &[("color", b"red"), ("price", b"10.50"), ("note", b"x")],
        )?;
        assert!(s.exists("a"));
        assert!(!s.exists("b"));
        assert_eq!(s.len(), 1);
        assert_eq!(
            get(&s, "a"),
            pairs(&[("color", "red"), ("price", "10.5"), ("note", "x")])
        );
        assert_eq!(s.get("b"), None);
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn insert_replaces_and_overwrite_changes_value() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[("color", b"red"), ("note", b"x")])?;
        s.insert("a", &[("color", b"blue")])?;
        assert_eq!(get(&s, "a"), pairs(&[("color", "blue")]));
        assert_eq!(text_bitmap(&s, b"red"), None);
        assert_eq!(text_bitmap(&s, b"blue"), Some(vec![0]));
        assert!(s.plain.is_empty());
        assert_eq!(s.len(), 1);
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn set_fields_merges_and_creates() -> Result<()> {
        let mut s = shard();
        s.set_fields("a", &[("color", b"red")])?;
        s.set_fields("a", &[("price", b"3"), ("color", b"green")])?;
        assert_eq!(get(&s, "a"), pairs(&[("color", "green"), ("price", "3")]));
        // Setting the same value again keeps one reference.
        s.set_fields("a", &[("color", b"green")])?;
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn duplicate_names_last_wins() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[("color", b"red"), ("color", b"blue")])?;
        assert_eq!(get(&s, "a"), pairs(&[("color", "blue")]));
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn remove_fields_keeps_record() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[("color", b"red"), ("price", b"1"), ("note", b"n")])?;
        assert_eq!(s.remove_fields("a", &["color", "note", "nope", "color"]), 2);
        assert_eq!(get(&s, "a"), pairs(&[("price", "1")]));
        assert_eq!(s.remove_fields("a", &["price"]), 1);
        assert!(s.exists("a"));
        assert_eq!(get(&s, "a"), vec![]);
        assert_eq!(s.remove_fields("missing", &["price"]), 0);
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn shared_value_survives_one_delete() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[("color", b"red"), ("note", b"same")])?;
        s.insert("b", &[("color", b"red"), ("note", b"same")])?;
        assert_eq!(text_bitmap(&s, b"red"), Some(vec![0, 1]));
        assert!(s.delete("a"));
        assert!(!s.delete("a"));
        assert_eq!(text_bitmap(&s, b"red"), Some(vec![1]));
        assert_eq!(get(&s, "b"), pairs(&[("color", "red"), ("note", "same")]));
        assert!(s.delete("b"));
        assert_eq!(text_bitmap(&s, b"red"), None);
        assert!(s.plain.is_empty());
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn deleted_ids_are_reused() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[])?;
        s.insert("b", &[])?;
        s.delete("a");
        s.insert("c", &[("color", b"x")])?;
        assert_eq!(text_bitmap(&s, b"x"), Some(vec![0]));
        assert_eq!(s.records.len(), 2);
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn write_over_field_name_cap_changes_nothing() -> Result<()> {
        // Cap 4: "color" and "price" from the schema, room for two more names.
        let names = Arc::new(FieldNames::with_max(4));
        let schema = Schema::new()
            .text("color")
            .numeric("price")
            .resolve(&names)?;
        let mut s = Shard::new(schema, Arc::clone(&names));
        s.insert("a", &[("color", b"red"), ("price", b"1"), ("note", b"n")])?;
        assert_eq!(names.len(), 3);
        for result in [
            s.insert("a", &[("color", b"blue"), ("x", b"1"), ("y", b"2")]),
            s.set_fields("a", &[("price", b"2"), ("x", b"1"), ("y", b"2")]),
            s.insert("b", &[("color", b"blue"), ("x", b"1"), ("y", b"2")]),
            s.set_fields("c", &[("x", b"1"), ("note", b"m"), ("y", b"2")]),
        ] {
            assert!(
                matches!(&result, Err(Error::TooManyFields(name)) if name == "y"),
                "{result:?}"
            );
        }
        assert_eq!(names.len(), 3, "no name of a rejected write is interned");
        assert_eq!(names.get("x"), None);
        assert_eq!(
            get(&s, "a"),
            pairs(&[("color", "red"), ("price", "1"), ("note", "n")])
        );
        assert!(!s.exists("b"));
        assert!(!s.exists("c"));
        assert_eq!(s.len(), 1);
        assert_eq!(text_bitmap(&s, b"blue"), None);
        assert!(s.free.is_empty());
        s.check_invariants().map_err(Error::CorruptSnapshot)?;

        // Exactly at the limit: one new name fits (even repeated), then known names
        // keep working and only new ones fail.
        s.set_fields("a", &[("x", b"1"), ("x", b"2")])?;
        assert_eq!(names.len(), 4);
        s.insert(
            "b",
            &[
                ("color", b"blue"),
                ("price", b"3"),
                ("x", b"4"),
                ("note", b"o"),
            ],
        )?;
        s.set_fields("a", &[("price", b"5")])?;
        assert!(matches!(
            s.set_fields("a", &[("z", b"1")]),
            Err(Error::TooManyFields(name)) if name == "z"
        ));
        assert_eq!(
            get(&s, "a"),
            pairs(&[("color", "red"), ("price", "5"), ("note", "n"), ("x", "2")])
        );
        assert_eq!(s.remove_fields("a", &["x", "z"]), 1);
        assert_eq!(names.len(), 4, "removed names stay counted (no reclaiming)");
        assert!(matches!(
            s.insert("c", &[("z", b"1")]),
            Err(Error::TooManyFields(name)) if name == "z"
        ));
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn rejected_number_leaves_no_trace() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[("color", b"red"), ("price", b"1")])?;
        let names_before = s.names.len();
        for result in [
            s.insert("a", &[("color", b"blue"), ("new", b"x"), ("price", b"abc")]),
            s.set_fields("a", &[("color", b"blue"), ("price", b"NaN")]),
            s.insert("b", &[("color", b"blue"), ("price", b"1e400")]),
        ] {
            assert!(matches!(result, Err(Error::InvalidNumber(_))));
        }
        assert_eq!(get(&s, "a"), pairs(&[("color", "red"), ("price", "1")]));
        assert!(!s.exists("b"));
        assert_eq!(s.len(), 1);
        assert_eq!(text_bitmap(&s, b"blue"), None);
        assert_eq!(s.names.len(), names_before);
        assert!(s.free.is_empty());
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn failed_acquisition_preserves_record_slots_and_index() -> Result<()> {
        let mut s = shard();
        let color = s.names.get("color").expect("color field");
        let price = s.names.get("price").expect("price field");
        let attempt = |s: &mut Shard, key| {
            // Inject a failure at the second dictionary acquisition. Public writes
            // validate field types before reaching this path.
            let sets = Prepared {
                known: BTreeMap::from([
                    (color, Val::Text(b"blue".to_vec())),
                    (price, Val::Text(b"bad".to_vec())),
                ]),
                new: Vec::new(),
            };
            assert!(matches!(
                s.write(key, sets, &[], false),
                Err(Error::WrongFieldType(_))
            ));
            assert_eq!(text_bitmap(s, b"blue"), None);
            assert_eq!(s.check_invariants(), Ok(()));
        };
        attempt(&mut s, "new");
        assert!(s.is_empty());
        s.insert("existing", &[("color", b"red")])?;
        attempt(&mut s, "existing");
        assert_eq!(text_bitmap(&s, b"red"), Some(vec![0]));
        assert!(s.delete("existing"));
        attempt(&mut s, "reused");
        assert_eq!(s.free, vec![0]);
        // A record that is never stored is not left marked as leaving.
        s.set_leaving(Some(Arc::new(|_| true)));
        attempt(&mut s, "leaving");
        assert!(!s.has_leaving());
        Ok(())
    }

    /// Every `DictionaryFull` failure (records, text, plain) after names were checked
    /// leaves the field-name table and the shard unchanged.
    #[test]
    fn dictionary_full_interns_no_name() -> Result<()> {
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .text("color")
            .numeric("price")
            .resolve(&names)?;
        let mut s = Shard::new(schema, Arc::clone(&names));
        s.insert("a", &[("color", b"red"), ("price", b"1"), ("note", b"n")])?;
        let color = names.get("color").expect("color field");

        let check_unchanged = |s: &Shard, what: &str| -> Result<()> {
            assert_eq!(names.len(), 3, "{what}: no name interned");
            assert_eq!(names.get("x"), None, "{what}");
            assert_eq!(names.get("y"), None, "{what}");
            assert_eq!(
                get(s, "a"),
                pairs(&[("color", "red"), ("price", "1"), ("note", "n")]),
                "{what}"
            );
            assert!(!s.exists("b"), "{what}");
            assert_eq!(s.len(), 1, "{what}");
            assert_eq!(s.records.len(), 1, "{what}");
            assert!(s.free.is_empty(), "{what}");
            assert_eq!(s.plain.len(), 1, "{what}: only \"n\" is stored");
            assert_eq!(text_bitmap(s, b"red"), Some(vec![0]), "{what}");
            assert_eq!(text_bitmap(s, b"blue"), None, "{what}");
            s.check_invariants().map_err(Error::CorruptSnapshot)
        };
        let full = |result: Result<()>, kind: &str| {
            assert!(
                matches!(&result, Err(Error::DictionaryFull(k)) if k == kind),
                "{result:?}"
            );
        };

        // No free record id: new keys fail, with or without new names.
        s.record_limit = Some(1);
        full(s.insert("b", &[("x", b"1"), ("color", b"blue")]), "records");
        full(s.set_fields("b", &[("note", b"m"), ("y", b"2")]), "records");
        check_unchanged(&s, "records")?;
        s.record_limit = None;

        // Full plain store: the new names' values do not fit.
        s.plain.set_entry_limit(Some(1));
        full(s.insert("a", &[("color", b"blue"), ("x", b"1")]), "plain");
        full(
            s.set_fields("a", &[("price", b"2"), ("x", b"1"), ("y", b"2")]),
            "plain",
        );
        full(s.insert("b", &[("x", b"1"), ("note", b"n")]), "plain");
        check_unchanged(&s, "plain")?;
        // A value already stored still fits; a new name with it is interned.
        s.set_fields("a", &[("x", b"n")])?;
        assert_eq!(names.len(), 4);
        assert_eq!(
            get(&s, "a"),
            pairs(&[("color", "red"), ("price", "1"), ("note", "n"), ("x", "n")])
        );
        assert_eq!(s.remove_fields("a", &["x"]), 1);
        s.plain.set_entry_limit(None);

        // Full text dictionary: an indexed value of the same write does not fit.
        let Some(Dict::Text(dict)) = s.indexes.get_mut(&color).map(|i| &mut i.dict) else {
            panic!("color is a text field");
        };
        dict.set_entry_limit(Some(1));
        full(s.insert("a", &[("y", b"1"), ("color", b"blue")]), "text");
        full(
            s.set_fields("b", &[("y", b"1"), ("color", b"blue")]),
            "text",
        );
        assert_eq!(names.len(), 4);
        assert_eq!(names.get("y"), None);
        assert_eq!(
            get(&s, "a"),
            pairs(&[("color", "red"), ("price", "1"), ("note", "n")])
        );
        assert!(!s.exists("b"));
        assert_eq!(text_bitmap(&s, b"blue"), None);
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    /// A name that `prepare` saw as new but another shard interned before `write`
    /// gets its existing id, once.
    #[test]
    fn name_interned_between_prepare_and_write() -> Result<()> {
        let mut s = shard();
        s.insert("a", &[("color", b"red"), ("zz", b"1")])?;
        let fields: [(&str, &[u8]); 4] =
            [("x", b"1"), ("color", b"blue"), ("b", b"2"), ("x", b"3")];
        let prepared = s.prepare(&fields)?;
        assert_eq!(prepared.new.len(), 2);
        let before = s.names.len();
        let x = s.names.intern("x")?; // another shard, meanwhile
        s.write("a", prepared, &[], false)?;
        assert_eq!(s.names.len(), before + 2, "only x and b were added");
        assert_eq!(s.names.get("x"), Some(x));
        assert_eq!(
            get(&s, "a"),
            pairs(&[("color", "blue"), ("zz", "1"), ("x", "3"), ("b", "2")])
        );
        s.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    /// Everything observable about a shard except value ids, which are internal:
    /// key → (record id, fields), each index entry with its count and bitmap, the
    /// presence bitmaps, the live set and the free list.
    #[allow(clippy::type_complexity)] // A throwaway comparison tuple for tests.
    fn view(
        s: &Shard,
    ) -> (
        BTreeMap<String, (u32, Vec<(String, String)>)>,
        Vec<(FieldId, Vec<(Vec<u8>, u64, Vec<u32>)>, Vec<u32>)>,
        Vec<u32>,
        Vec<u32>,
    ) {
        let records = s
            .keys
            .iter()
            .map(|(key, rid)| (key.to_string(), (rid.0, get(s, key))))
            .collect();
        let indexes = s
            .indexes
            .iter()
            .map(|(&field, index)| {
                let entries = match &index.dict {
                    Dict::Text(d) => d
                        .iter()
                        .map(|e| (e.value.to_vec(), e.count, e.records.iter().collect()))
                        .collect(),
                    Dict::Numeric(d) => d
                        .iter()
                        .map(|e| {
                            let value = e.value.to_string().into_bytes();
                            (value, e.count, e.records.iter().collect())
                        })
                        .collect(),
                };
                (field, entries, index.present.iter().collect())
            })
            .collect();
        let mut free = s.free.clone();
        free.sort_unstable();
        (records, indexes, s.live.iter().collect(), free)
    }

    type Batch = Vec<(String, Vec<(&'static str, &'static [u8])>)>;

    fn batch() -> impl Strategy<Value = Batch> {
        let fields = prop::collection::vec((0usize..4, 0usize..5), 0..4).prop_map(|f| {
            f.into_iter()
                .map(|(n, v)| (FIELDS[n], VALUES[v].as_bytes()))
                .collect::<Vec<_>>()
        });
        prop::collection::vec(((0u8..10).prop_map(|k| k.to_string()), fields), 0..40)
    }

    fn borrowed(batch: &Batch) -> Vec<RecordInput<'_>> {
        batch
            .iter()
            .map(|(key, fields)| (key.as_str(), fields.as_slice()))
            .collect()
    }

    fn outcome_strings(outcomes: &[Result<()>]) -> Vec<std::result::Result<(), String>> {
        outcomes
            .iter()
            .map(|o| o.as_ref().map(|_| ()).map_err(Error::to_string))
            .collect()
    }

    #[test]
    fn batch_on_empty_shard_takes_fast_path() -> Result<()> {
        let mut fast = shard();
        let outcomes = fast.insert_batch(&[
            (
                "b",
                &[("color", b"red"), ("price", b"10.50"), ("note", b"x")],
            ),
            ("a", &[("price", b"nope")]),
            ("a", &[("color", b"blue"), ("price", b"9")]),
            ("b", &[("color", b"red"), ("note", b"x"), ("tag", b"x")]),
        ]);
        assert_eq!(
            outcome_strings(&outcomes),
            vec![
                Ok(()),
                Err(r#"invalid number: "nope""#.to_string()),
                Ok(()),
                Ok(())
            ]
        );
        // Record ids follow first acceptance: b = 0, a = 1; b's last version wins.
        assert_eq!(fast.keys.get("b"), Some(&RecordId(0)));
        assert_eq!(fast.keys.get("a"), Some(&RecordId(1)));
        assert_eq!(
            get(&fast, "b"),
            pairs(&[("color", "red"), ("note", "x"), ("tag", "x")])
        );
        assert_eq!(text_bitmap(&fast, b"red"), Some(vec![0]));
        // Fast-path dictionaries assign ids in sorted value order.
        let color = fast.names.get("color").expect("color");
        let Some(FieldIndex {
            dict: Dict::Text(d),
            ..
        }) = fast.indexes.get(&color)
        else {
            panic!("color is a text field");
        };
        assert_eq!(d.id(b"blue"), Some(ValueId(0)));
        assert_eq!(d.id(b"red"), Some(ValueId(1)));
        fast.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn batch_on_emptied_shard_matches_inserts() -> Result<()> {
        let mut batched = shard();
        let mut single = shard();
        for s in [&mut batched, &mut single] {
            s.insert("old", &[("color", b"red"), ("note", b"n")])?;
            s.insert("older", &[("color", b"green")])?;
            assert!(s.delete("old") && s.delete("older"));
            assert!(s.is_empty());
        }
        let records: [RecordInput<'_>; 2] = [
            ("new", &[("color", b"red")]),
            ("newer", &[("color", b"blue")]),
        ];
        let outcomes = batched.insert_batch(&records);
        let expected = single.insert_each(&records);
        assert_eq!(outcome_strings(&outcomes), outcome_strings(&expected));
        // Freed ids are reused most recent first, as by one-by-one inserts.
        assert_eq!(batched.keys.get("new"), Some(&RecordId(1)));
        assert_eq!(view(&batched), view(&single));
        batched.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    #[test]
    fn batch_on_non_empty_shard_matches_inserts() -> Result<()> {
        let records: [RecordInput<'_>; 3] = [
            ("a", &[("color", b"blue")]),
            ("c", &[("price", b"x")]),
            ("d", &[("color", b"red"), ("price", b"1")]),
        ];
        let mut batched = shard();
        let mut single = shard();
        for s in [&mut batched, &mut single] {
            s.insert("a", &[("color", b"red")])?;
            s.insert("b", &[("price", b"2")])?;
            s.delete("b");
        }
        let outcomes = batched.insert_batch(&records);
        let expected: Vec<Result<()>> = records
            .iter()
            .map(|&(key, fields)| single.insert(key, fields))
            .collect();
        assert_eq!(outcome_strings(&outcomes), outcome_strings(&expected));
        assert_eq!(view(&batched), view(&single));
        batched.check_invariants().map_err(Error::CorruptSnapshot)?;
        Ok(())
    }

    proptest! {
        #[test]
        fn fast_path_matches_normal_path(batch in batch()) {
            let records = borrowed(&batch);
            let mut fast = shard();
            let mut normal = shard();
            let fast_outcomes = fast.insert_batch(&records);
            let normal_outcomes = normal.insert_each(&records);
            prop_assert_eq!(outcome_strings(&fast_outcomes), outcome_strings(&normal_outcomes));
            prop_assert_eq!(fast.check_invariants(), Ok(()));
            prop_assert_eq!(normal.check_invariants(), Ok(()));
            prop_assert_eq!(view(&fast), view(&normal));
        }

        #[test]
        fn batches_after_writes_match_inserts(first in batch(), second in batch()) {
            let mut batched = shard();
            let mut single = shard();
            for batch in [&first, &second] {
                let records = borrowed(batch);
                let outcomes = batched.insert_batch(&records);
                let expected: Vec<Result<()>> = records
                    .iter()
                    .map(|&(key, fields)| single.insert(key, fields))
                    .collect();
                prop_assert_eq!(outcome_strings(&outcomes), outcome_strings(&expected));
                prop_assert_eq!(batched.check_invariants(), Ok(()));
                prop_assert_eq!(view(&batched), view(&single));
            }
        }
    }

    #[derive(Debug, Clone)]
    enum Op {
        Insert(u8, Vec<(u8, u8)>),
        Set(u8, Vec<(u8, u8)>),
        Remove(u8, Vec<u8>),
        Delete(u8),
    }

    const FIELDS: [&str; 4] = ["color", "price", "note", "tag"];
    const VALUES: [&str; 5] = ["1", "1.0", "red", "2", "x"];

    fn op() -> impl Strategy<Value = Op> {
        let key = 0u8..6;
        let kv = prop::collection::vec((0u8..4, 0u8..5), 0..4);
        prop_oneof![
            (key.clone(), kv.clone()).prop_map(|(k, f)| Op::Insert(k, f)),
            (key.clone(), kv).prop_map(|(k, f)| Op::Set(k, f)),
            (key.clone(), prop::collection::vec(0u8..4, 0..3)).prop_map(|(k, f)| Op::Remove(k, f)),
            key.prop_map(Op::Delete),
        ]
    }

    proptest! {
        #[test]
        fn random_ops_keep_index_exact(ops in prop::collection::vec(op(), 0..60)) {
            let mut s = shard();
            for op in ops {
                let fields = |f: &[(u8, u8)]| -> Vec<(&str, &[u8])> {
                    f.iter()
                        .map(|&(n, v)| (FIELDS[n as usize], VALUES[v as usize].as_bytes()))
                        .collect()
                };
                // Errors (bad numbers) are allowed; the invariants must hold either way.
                match op {
                    Op::Insert(k, f) => { let _ = s.insert(&k.to_string(), &fields(&f)); }
                    Op::Set(k, f) => { let _ = s.set_fields(&k.to_string(), &fields(&f)); }
                    Op::Remove(k, f) => {
                        let names: Vec<&str> = f.iter().map(|&n| FIELDS[n as usize]).collect();
                        s.remove_fields(&k.to_string(), &names);
                    }
                    Op::Delete(k) => { s.delete(&k.to_string()); }
                }
                prop_assert_eq!(s.check_invariants(), Ok(()));
            }
        }
    }

    /// An operation on a few keys, so that ids are freed and used again.
    #[derive(Clone, Debug)]
    enum Expiring {
        Insert(u8),
        Delete(u8),
        Set(u8, Option<u64>),
        Sweep(u64),
    }

    fn expiring() -> impl Strategy<Value = Expiring> {
        let at = prop_oneof![1u64..20, Just(u64::MAX)];
        prop_oneof![
            (0u8..12).prop_map(Expiring::Insert),
            (0u8..12).prop_map(Expiring::Delete),
            (0u8..12, proptest::option::of(at)).prop_map(|(key, at)| Expiring::Set(key, at)),
            (0u64..20).prop_map(Expiring::Sweep),
        ]
    }

    proptest! {
        #[test]
        fn expiry_list_and_queue_agree(
            ops in proptest::collection::vec(expiring(), 1..60),
            copy_at in 0usize..60,
        ) {
            let mut s = shard();
            let fields: &[(&str, &[u8])] = &[("color", b"red")];
            // Enough records deleted that a copy is worth it.
            for i in 0..200 {
                s.insert(&format!("fill:{i}"), fields).unwrap();
            }
            for i in 0..200 {
                s.delete(&format!("fill:{i}"));
            }
            let mut want: HashMap<String, Option<u64>> = HashMap::new();
            let mut copy = None;
            for (step, op) in ops.into_iter().enumerate() {
                if step == copy_at {
                    copy = s.begin_copy();
                }
                if let Some(copy) = &mut copy {
                    copy.step(&s, std::time::Duration::ZERO).unwrap();
                }
                match op {
                    Expiring::Insert(key) => {
                        s.insert(&key.to_string(), fields).unwrap();
                        want.insert(key.to_string(), None);
                    }
                    Expiring::Delete(key) => {
                        s.delete(&key.to_string());
                        want.remove(&key.to_string());
                    }
                    Expiring::Set(key, at) => {
                        s.set_expiry(&key.to_string(), at);
                        if let Some(expiry) = want.get_mut(&key.to_string()) {
                            *expiry = at.filter(|&at| at != u64::MAX);
                        }
                    }
                    Expiring::Sweep(now) => {
                        s.remove_due(now, usize::MAX);
                        want.retain(|_, at| at.is_none_or(|at| at > now));
                    }
                }
                prop_assert_eq!(s.check_invariants(), Ok(()));
            }
            if let Some(copy) = copy {
                copy.finish(&mut s).unwrap();
                prop_assert_eq!(s.check_invariants(), Ok(()));
            }
            prop_assert_eq!(s.len(), want.len());
            for (key, at) in want {
                prop_assert_eq!(s.expiry(&key), Some(at));
            }
        }
    }

    #[test]
    fn a_shard_without_expiries_keeps_no_list() {
        let mut s = shard();
        let fields: &[(&str, &[u8])] = &[("color", b"red")];
        for i in 0..400 {
            s.insert(&i.to_string(), fields).unwrap();
        }
        s.set_expiry("1", None);
        s.set_expiry("2", Some(u64::MAX));
        for i in 0..200 {
            s.delete(&i.to_string());
        }
        assert_eq!(s.expires.capacity(), 0);
        let copy = s.begin_copy().expect("room to free");
        copy.finish(&mut s).unwrap();
        assert_eq!(s.expires.capacity(), 0);
        s.set_expiry("300", Some(5));
        assert!(!s.expires.is_empty() && s.expires.len() <= s.records.len());
    }
}
