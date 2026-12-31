//! The words of a record as a score reads them: from the index of the shard, not from the text.

use super::*;
use crate::score::DocWords;
use crate::word_counts::{Occurrences, WordCounts};

/// A field whose word counts the index keeps.
struct Counted<'a> {
    id: FieldId,
    counts: &'a WordCounts,
    weight: f64,
}

/// A token as one of the counted fields holds it.
struct Held<'a> {
    /// The field, by its place in [`ScoreReader::counted`].
    field: usize,
    token: ValueId,
    records: &'a RecordSet,
}

/// Reads the words of the records of a shard for one score: those over some fields, each with its
/// weight, and of them only the tokens that the score names.
pub(super) struct ScoreReader<'a> {
    shard: &'a Shard,
    counted: Vec<Counted<'a>>,
    /// The fields without counts, which are not matched by words: their text is read.
    texts: Vec<(FieldId, &'a TagOptions, f64)>,
    tokens: BTreeMap<Vec<u8>, Vec<Held<'a>>>,
    /// The time limit of the query that reads.
    deadline: Deadline,
}

/// The words of one record.
pub(super) struct RecordWords<'a> {
    reader: &'a ScoreReader<'a>,
    rid: RecordId,
    record: &'a Record,
    length: u32,
    /// The words of the fields without counts.
    texts: DocTerms,
}

impl Shard {
    /// A reader of what the score `node` asks for, over `fields`.
    pub(super) fn reader_of(
        &self,
        node: &ScoreTree<'_>,
        fields: &[(&str, f64)],
        deadline: Deadline,
    ) -> Result<ScoreReader<'_>> {
        let mut tokens = Vec::new();
        node.tokens(&mut tokens, deadline)?;
        self.score_reader(fields, tokens, deadline)
    }

    /// A reader of the counts of `tokens`, and of the length, over `fields`.
    pub(super) fn score_reader(
        &self,
        fields: &[(&str, f64)],
        tokens: Vec<Vec<u8>>,
        deadline: Deadline,
    ) -> Result<ScoreReader<'_>> {
        deadline.check()?;
        let mut counted = Vec::new();
        let mut dicts = Vec::new();
        let mut texts = Vec::new();
        for &(name, weight) in fields {
            let found = self.names.get(name);
            let Some((id, index)) = found.and_then(|id| Some((id, self.indexes.get(&id)?))) else {
                continue;
            };
            let Some(tags) = &index.tags else {
                continue;
            };
            match (&tags.counts, &tags.tokens) {
                (Some(counts), Some(dict)) => {
                    counted.push(Counted { id, counts, weight });
                    dicts.push(dict);
                }
                _ => texts.push((id, &tags.options, weight)),
            }
        }
        let held = |token: Vec<u8>| {
            let fields = dicts.iter().enumerate();
            let held = fields.filter_map(|(field, dict)| {
                let token = dict.id(&token)?;
                let records = dict.records(token)?;
                Some(Held {
                    field,
                    token,
                    records,
                })
            });
            let held = held.collect();
            (token, held)
        };
        let tokens = deadline.walk(tokens.into_iter()).map(held).collect();
        deadline.check()?;
        Ok(ScoreReader {
            shard: self,
            tokens,
            counted,
            texts,
            deadline,
        })
    }
}

impl ScoreReader<'_> {
    /// The words of record `rid`, or `None` if there is no such record. A field the record lacks
    /// adds nothing.
    pub(super) fn words(&self, rid: RecordId) -> Option<RecordWords<'_>> {
        let record = self.shard.record(rid)?;
        let mut length = 0u32;
        for field in &self.counted {
            if let Some(value) = record.value(field.id) {
                let words = field.counts.length(value);
                let word = crate::schema::word_increment(field.weight);
                length = length.saturating_add(words.saturating_mul(word));
            }
        }
        let mut texts = DocTerms::new();
        for &(field, options, weight) in &self.texts {
            let value = record.value(field);
            let value = value.and_then(|value| self.shard.stored_value(field, value));
            if let Some(StoredValue::Bytes(text)) = value {
                texts.add_field(options, text, weight);
            }
        }
        Some(RecordWords {
            reader: self,
            rid,
            record,
            length: length.saturating_add(texts.length()),
            texts,
        })
    }

    /// The score of record `rid` for `node`: 0 for a record the tree does not recognise (it
    /// matched the filter some other way).
    pub(super) fn score(
        &self,
        rid: RecordId,
        node: &ScoreTree<'_>,
        stats: &ScoreStats,
        default_score: f64,
    ) -> f64 {
        self.words(rid)
            .and_then(|doc| {
                crate::score::value_of(
                    &node.for_record(rid, &doc, self.deadline),
                    &doc,
                    stats,
                    default_score,
                )
            })
            .unwrap_or(0.0)
    }

    pub(super) fn explain(
        &self,
        rid: RecordId,
        node: &ScoreTree<'_>,
        stats: &ScoreStats,
        default_score: f64,
    ) -> Option<Explain> {
        let doc = self.words(rid)?;
        crate::score::score_of(
            &node.for_record(rid, &doc, self.deadline),
            &doc,
            stats,
            default_score,
        )
        .map(|scored| scored.explain)
    }
}

impl DocWords for RecordWords<'_> {
    fn freq(&self, token: &[u8]) -> u32 {
        let held = self.reader.tokens.get(token);
        debug_assert!(held.is_some(), "a score reads a token it did not name");
        let mut sum = self.texts.freq(token);
        for held in held.into_iter().flatten() {
            if !held.records.contains(self.rid.0) {
                continue;
            }
            let field = &self.reader.counted[held.field];
            if let Some(value) = self.record.value(field.id) {
                let occurs = field.counts.occurs(value, held.token);
                let occurs = occurs.unwrap_or_else(|| Occurrences::once(token));
                sum = sum.saturating_add(occurs.weighted(field.weight));
            }
        }
        sum
    }

    fn length(&self) -> u32 {
        self.length
    }
}
