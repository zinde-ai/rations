//! Query filters: `Eq`, `In`, `Range`, `Pattern`, `Keys`, `Exists`/`Missing`, `And`/`Or`/`Not`, `Optional` and `All`, evaluated as bitmap operations.

use std::collections::BTreeSet;
use std::ops::Bound;

use crate::schema::{FieldType, Schema};
use crate::{Error, Number, Result};

/// A filter expression over indexed fields of a collection.
///
/// Text comparisons use whole byte strings. For numeric fields, `Eq` and `In`
/// parse the supplied bytes as numbers using the same rules as record writes.
///
/// ```
/// use std::ops::Bound::{Included, Unbounded};
/// use rations::Number;
/// use rations::query::filter::Filter;
/// use rations::schema::Schema;
///
/// let schema = Schema::new().text("color").numeric("price");
/// let filter = Filter::and([
///     Filter::one_of("color", ["red", "green"]),
///     Filter::range("price", Included(Number::parse(b"10")?), Unbounded),
/// ]);
/// filter.validate(&schema)?;
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Filter {
    /// The field equals the given value.
    Eq(String, Vec<u8>),
    /// The field equals one of the given values.
    In(String, Vec<Vec<u8>>),
    /// The numeric field lies within the given range.
    Range {
        /// Name of the indexed numeric field.
        field: String,
        /// Lower bound, or unbounded.
        min: Bound<Number>,
        /// Upper bound, or unbounded.
        max: Bound<Number>,
    },
    /// The field holds a value matching the pattern: one of its tags for a tag field (the
    /// pattern folded like the field), its whole value for a text field.
    Pattern(String, Pattern),
    /// The words of a word field stand near each other (T165): `terms` are the words of a
    /// phrase, each given as the tokens it may be (a word, or a word and its `+stem`). With
    /// `in_order` they stand in that order; `slop` is how many other words may stand between the
    /// first and the last (`None`: any number). Only a field made of
    /// [words](crate::schema::TagOptions::words) has them.
    Phrase {
        /// Name of the indexed word field.
        field: String,
        /// The terms, each the tokens that count as it.
        terms: Vec<Vec<Vec<u8>>>,
        /// The most words allowed between the first and the last term, or no limit.
        slop: Option<u32>,
        /// Whether the terms must stand in the order given.
        in_order: bool,
        /// Whether only the words as written count for the distance, as in a phrase. A field
        /// whose analyzer stems a word and then drops it as a stopword keeps its `+stem` alone:
        /// that is no word here, and one where stems are looked for (`false`).
        verbatim: bool,
    },
    /// The record's key is one of these (Redis's `in_keys`, T085).
    Keys(Vec<String>),
    /// The field is present on the record.
    Exists(String),
    /// The field is absent from the record.
    Missing(String),
    /// All children match.
    And(Vec<Filter>),
    /// At least one child matches.
    Or(Vec<Filter>),
    /// The child does not match.
    Not(Box<Filter>),
    /// Every record matches, and one that matches the child gets the score of its words on top: a
    /// should part (`~red`).
    Optional(Box<Filter>),
    /// Every record matches.
    All,
}

impl Filter {
    /// Matches a field against a single value.
    pub fn eq(field: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        Self::Eq(field.into(), value.as_ref().to_vec())
    }

    /// Matches a field against any of the supplied values.
    pub fn one_of(
        field: impl Into<String>,
        values: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Self {
        Self::In(
            field.into(),
            values.into_iter().map(|v| v.as_ref().to_vec()).collect(),
        )
    }

    /// Matches words that stand near each other in a word field (T165): each of `terms` is
    /// one word, found in the order given when `in_order`, with at most `slop` words between
    /// the first and the last (`None`: no limit). A phrase is `Some(0)` and `true`. A field
    /// whose analyzer is `keyword` or cuts grams has no words in order: the query fails with
    /// [`Error::WrongFieldType`].
    pub fn phrase(
        field: impl Into<String>,
        terms: impl IntoIterator<Item = impl AsRef<[u8]>>,
        slop: Option<u32>,
        in_order: bool,
    ) -> Self {
        Self::Phrase {
            field: field.into(),
            terms: terms
                .into_iter()
                .map(|term| vec![term.as_ref().to_vec()])
                .collect(),
            slop,
            in_order,
            verbatim: true,
        }
    }

    /// Matches a numeric field against inclusive, exclusive, or unbounded endpoints.
    pub fn range(field: impl Into<String>, min: Bound<Number>, max: Bound<Number>) -> Self {
        Self::Range {
            field: field.into(),
            min,
            max,
        }
    }

    /// Matches records with the field.
    pub fn exists(field: impl Into<String>) -> Self {
        Self::Exists(field.into())
    }

    /// Matches records without the field.
    pub fn missing(field: impl Into<String>) -> Self {
        Self::Missing(field.into())
    }

    /// Matches records satisfying all the child filters.
    pub fn and(children: impl IntoIterator<Item = Self>) -> Self {
        Self::And(children.into_iter().collect())
    }

    /// Matches records satisfying at least one child filter.
    pub fn or(children: impl IntoIterator<Item = Self>) -> Self {
        Self::Or(children.into_iter().collect())
    }

    /// Matches records that do not satisfy this filter.
    pub fn negated(self) -> Self {
        Self::Not(Box::new(self))
    }

    /// Matches every record, and raises the score of those that satisfy this filter.
    ///
    /// ```
    /// use rations::query::filter::Filter;
    ///
    /// let red_first = Filter::and([Filter::eq("title", "shoes"), Filter::eq("title", "red").optional()]);
    /// assert!(matches!(red_first, Filter::And(parts) if matches!(parts[1], Filter::Optional(_))));
    /// ```
    pub fn optional(self) -> Self {
        Self::Optional(Box::new(self))
    }

    /// Whether it is made of [optional](Filter::Optional) parts only.
    pub(crate) fn only_optional(&self) -> bool {
        match self {
            Self::Optional(_) => true,
            Self::And(children) | Self::Or(children) => {
                !children.is_empty() && children.iter().all(Self::only_optional)
            }
            _ => false,
        }
    }

    /// Whether a score has an [optional](Filter::Optional) part of it to check.
    pub(crate) fn has_optional(&self) -> bool {
        match self {
            Self::Optional(_) => true,
            Self::And(children) | Self::Or(children) => children.iter().any(Self::has_optional),
            _ => false,
        }
    }

    /// What a score reads of this filter when only the words of `fields` count: every other part
    /// scores nothing, whether or not it matches, so a record found by it keeps the score of the
    /// rest. It is not for finding records.
    pub(crate) fn only_words_of(&self, fields: &BTreeSet<String>) -> Self {
        let unscored = || Self::Keys(Vec::new());
        let each = |children: &[Self]| -> Option<Vec<Self>> {
            let children: Vec<Self> = children.iter().map(|c| c.only_words_of(fields)).collect();
            let scores = children.iter().any(|c| !matches!(c, Self::Keys(_)));
            scores.then_some(children)
        };
        match self {
            Self::Eq(field, _)
            | Self::In(field, _)
            | Self::Pattern(field, _)
            | Self::Phrase { field, .. }
                if fields.contains(field) =>
            {
                self.clone()
            }
            Self::All => Self::All,
            Self::And(children) => each(children).map_or_else(unscored, Self::And),
            Self::Or(children) => each(children).map_or_else(unscored, Self::Or),
            Self::Optional(child) => match child.only_words_of(fields) {
                Self::Keys(_) => unscored(),
                _ => child.words_outside_unscored(fields).optional(),
            },
            _ => unscored(),
        }
    }

    /// The same records, but only the words of `fields` score: what is optional is matched for the
    /// score, so its other parts must still match as they are. Under a negation nothing scores.
    fn words_outside_unscored(&self, fields: &BTreeSet<String>) -> Self {
        let each = |children: &[Self]| -> Vec<Self> {
            let children = children.iter();
            children.map(|c| c.words_outside_unscored(fields)).collect()
        };
        match self {
            Self::Eq(field, _)
            | Self::In(field, _)
            | Self::Pattern(field, _)
            | Self::Phrase { field, .. }
                if !fields.contains(field) =>
            {
                self.clone().negated().negated()
            }
            Self::And(children) => Self::And(each(children)),
            Self::Or(children) => Self::Or(each(children)),
            Self::Optional(child) => child.words_outside_unscored(fields).optional(),
            _ => self.clone(),
        }
    }

    /// Whether a [`Pattern`](Filter::Pattern) is anywhere in it.
    pub(crate) fn has_pattern(&self) -> bool {
        match self {
            Self::Pattern(..) => true,
            Self::And(children) | Self::Or(children) => children.iter().any(Self::has_pattern),
            Self::Not(child) | Self::Optional(child) => child.has_pattern(),
            _ => false,
        }
    }

    /// Checks the entire expression against the collection's schema.
    ///
    /// Returns [`Error::UnknownField`] for an undeclared field, [`Error::WrongFieldType`]
    /// for ranges on text fields, or [`Error::InvalidNumber`] for an invalid operand
    /// of `Eq` or `In` on a numeric field.
    pub fn validate(&self, schema: &Schema) -> Result<()> {
        self.validate_fields(&|name| {
            schema
                .fields()
                .find(|&(field, _)| field == name)
                .map(|(_, kind)| kind)
        })
    }

    pub(crate) fn validate_fields(
        &self,
        lookup: &impl Fn(&str) -> Option<FieldType>,
    ) -> Result<()> {
        let field_type =
            |name: &str| lookup(name).ok_or_else(|| Error::UnknownField(name.to_owned()));
        match self {
            Self::Eq(field, value) => {
                if field_type(field)? == FieldType::Numeric {
                    Number::parse(value)?;
                }
            }
            Self::In(field, values) => {
                if field_type(field)? == FieldType::Numeric {
                    for value in values {
                        Number::parse(value)?;
                    }
                }
            }
            Self::Range { field, .. } => {
                if field_type(field)? != FieldType::Numeric {
                    return Err(Error::WrongFieldType(field.clone()));
                }
            }
            Self::Pattern(field, _) => {
                if field_type(field)? == FieldType::Numeric {
                    return Err(Error::WrongFieldType(field.clone()));
                }
            }
            Self::Phrase { field, .. } => {
                let FieldType::Tag(options) = field_type(field)? else {
                    return Err(Error::WrongFieldType(field.clone()));
                };
                // One term for a whole value, or several for each word, are not words in order.
                let ordered = options.analyzer.is_none_or(|a| a.keeps_word_order());
                if !options.words || !ordered {
                    return Err(Error::WrongFieldType(field.clone()));
                }
            }
            Self::Exists(field) | Self::Missing(field) => {
                field_type(field)?;
            }
            Self::Keys(_) => {}
            Self::And(children) | Self::Or(children) => {
                for child in children {
                    child.validate_fields(lookup)?;
                }
            }
            Self::Not(child) | Self::Optional(child) => child.validate_fields(lookup)?,
            Self::All => {}
        }
        Ok(())
    }
}

/// A pattern over the values, or tags, of a text or tag field (T083).
///
/// ```
/// use rations::query::filter::{Glob, Pattern};
///
/// assert!(Pattern::Prefix(b"re".to_vec()).matches(b"red"));
/// assert!(Pattern::Suffix(b"ed".to_vec()).matches(b"bred"));
/// assert!(Pattern::Contains(b"dd".to_vec()).matches(b"reddish"));
/// let r_d = Pattern::Wildcard(vec![Glob::Byte(b'r'), Glob::One, Glob::Byte(b'd')]);
/// assert!(r_d.matches(b"red") && !r_d.matches(b"reed"));
/// let any = Pattern::Wildcard(vec![Glob::Any, Glob::Byte(b'd')]);
/// assert!(any.matches(b"d") && any.matches(b"bred") && !any.matches(b"dr"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Pattern {
    /// Values that start with these bytes.
    Prefix(Vec<u8>),
    /// Values that end with these bytes.
    Suffix(Vec<u8>),
    /// Values that contain these bytes.
    Contains(Vec<u8>),
    /// Values that match the whole glob.
    Wildcard(Vec<Glob>),
    /// Values at most `edits` single-character insertions, deletions or substitutions away
    /// from `word` (Levenshtein distance, T166); characters for valid UTF-8, else bytes.
    Fuzzy {
        /// The word looked for.
        word: Vec<u8>,
        /// The most edits allowed.
        edits: u8,
    },
}

/// One element of a [`Pattern::Wildcard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Glob {
    /// This byte.
    Byte(u8),
    /// Any run of bytes, empty included (`*`).
    Any,
    /// Exactly one byte (`?`).
    One,
}

impl Pattern {
    /// Whether `value` matches the pattern.
    pub fn matches(&self, value: &[u8]) -> bool {
        match self {
            Pattern::Prefix(p) => value.starts_with(p),
            Pattern::Suffix(s) => value.ends_with(s),
            Pattern::Contains(c) => {
                c.is_empty() || value.windows(c.len()).any(|window| window == c.as_slice())
            }
            Pattern::Wildcard(globs) => glob_matches(globs, value),
            Pattern::Fuzzy { word, edits } => within_edits(word, value, usize::from(*edits)),
        }
    }

    /// The bytes every match starts with, which bound a scan of sorted values.
    pub(crate) fn literal_prefix(&self) -> Vec<u8> {
        match self {
            Pattern::Prefix(p) => p.clone(),
            Pattern::Wildcard(globs) => globs
                .iter()
                .map_while(|g| match g {
                    Glob::Byte(b) => Some(*b),
                    Glob::Any | Glob::One => None,
                })
                .collect(),
            Pattern::Suffix(_) | Pattern::Contains(_) | Pattern::Fuzzy { .. } => Vec::new(),
        }
    }

    /// The pattern with each run of literal bytes passed through `fold` (case folding).
    pub(crate) fn folded(&self, fold: impl Fn(&[u8]) -> Vec<u8>) -> Pattern {
        match self {
            Pattern::Prefix(p) => Pattern::Prefix(fold(p)),
            Pattern::Suffix(s) => Pattern::Suffix(fold(s)),
            Pattern::Contains(c) => Pattern::Contains(fold(c)),
            Pattern::Fuzzy { word, edits } => Pattern::Fuzzy {
                word: fold(word),
                edits: *edits,
            },
            Pattern::Wildcard(globs) => {
                let mut out = Vec::with_capacity(globs.len());
                let mut run = Vec::new();
                for glob in globs {
                    match glob {
                        Glob::Byte(b) => run.push(*b),
                        other => {
                            out.extend(fold(&run).into_iter().map(Glob::Byte));
                            run.clear();
                            out.push(*other);
                        }
                    }
                }
                out.extend(fold(&run).into_iter().map(Glob::Byte));
                Pattern::Wildcard(out)
            }
        }
    }
}

/// Whether `a` and `b` are at most `max` edits apart (T166): the Levenshtein distance, over the
/// characters of two valid UTF-8 values and over bytes otherwise. A transposition is two edits.
///
/// ```
/// use rations::query::filter::Pattern;
///
/// let fuzzy = Pattern::Fuzzy { word: b"hello".to_vec(), edits: 1 };
/// assert!(fuzzy.matches(b"hello") && fuzzy.matches(b"hallo") && fuzzy.matches(b"hell"));
/// assert!(fuzzy.matches(b"helloo") && !fuzzy.matches(b"hlelo") && !fuzzy.matches(b"help"));
/// ```
pub(crate) fn within_edits(a: &[u8], b: &[u8], max: usize) -> bool {
    fn distance<T: PartialEq>(a: &[T], b: &[T], max: usize) -> bool {
        if a.len().abs_diff(b.len()) > max {
            return false;
        }
        // One row of the table at a time; stop once every cell of a row is above `max`.
        let mut row: Vec<usize> = (0..=b.len()).collect();
        for (i, x) in a.iter().enumerate() {
            let mut diagonal = row[0];
            row[0] = i + 1;
            let mut smallest = row[0];
            for (j, y) in b.iter().enumerate() {
                let above = row[j + 1];
                row[j + 1] = (diagonal + usize::from(x != y))
                    .min(above + 1)
                    .min(row[j] + 1);
                diagonal = above;
                smallest = smallest.min(row[j + 1]);
            }
            if smallest > max {
                return false;
            }
        }
        row[b.len()] <= max
    }
    match (std::str::from_utf8(a), std::str::from_utf8(b)) {
        (Ok(a), Ok(b)) => {
            let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
            distance(&a, &b, max)
        }
        _ => distance(a, b, max),
    }
}

/// A glob match over bytes, backtracking only to the last `*` (linear for most patterns).
fn glob_matches(globs: &[Glob], value: &[u8]) -> bool {
    let (mut g, mut v) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while v < value.len() {
        match globs.get(g) {
            Some(Glob::Any) => {
                star = Some((g, v));
                g += 1;
            }
            Some(Glob::One) => {
                g += 1;
                v += 1;
            }
            Some(Glob::Byte(b)) if *b == value[v] => {
                g += 1;
                v += 1;
            }
            _ => match star {
                Some((sg, sv)) => {
                    g = sg + 1;
                    v = sv + 1;
                    star = Some((sg, sv + 1));
                }
                None => return false,
            },
        }
    }
    globs[g.min(globs.len())..]
        .iter()
        .all(|glob| *glob == Glob::Any)
}

#[cfg(test)]
mod tests {
    use super::*;
    use Bound::{Excluded, Included, Unbounded};

    #[test]
    fn a_part_that_looks_in_another_field_scores_nothing() {
        let (en, es) = (Filter::eq("en", "a"), Filter::eq("es", "a"));
        let flat = || Filter::Keys(Vec::new());
        let only = |filter: Filter| filter.only_words_of(&BTreeSet::from(["en".to_owned()]));
        assert_eq!(only(en.clone()), en);
        assert_eq!(only(es.clone()), flat());
        assert_eq!(only(en.clone().negated()), flat());
        assert_eq!(only(Filter::or([es.clone(), es.clone()])), flat());
        // The part stays as one that adds nothing, so the AND around it still holds.
        let either = Filter::or([en.clone(), es.clone()]);
        assert_eq!(
            only(Filter::and([either, es.clone(), Filter::All])),
            Filter::and([Filter::or([en.clone(), flat()]), flat(), Filter::All])
        );
        // What is optional still matches as a whole, though only `en` scores.
        assert_eq!(only(es.clone().optional()), flat());
        assert_eq!(
            only(Filter::and([en.clone(), es.clone()]).optional()),
            Filter::and([en, es.negated().negated()]).optional()
        );
    }

    #[test]
    fn accepts_nested_filters_and_exact_byte_values() -> Result<()> {
        let schema = Schema::new().text("color").numeric("price").text("");
        let filter = Filter::and([
            Filter::or([Filter::eq("color", [0xff]), Filter::missing("")]),
            Filter::range(
                "price",
                Included(Number::parse(b"10")?),
                Excluded(Number::parse(b"20")?),
            ),
            Filter::one_of("price", ["10", "10.0", "1e1"]),
            Filter::exists("color").negated().negated(),
            Filter::All,
        ]);
        filter.validate(&schema)
    }

    #[test]
    fn rejects_invalid_operands_even_in_branches_that_cannot_change_the_result() {
        let schema = Schema::new().text("color").numeric("price");
        for filter in [
            Filter::eq("unknown", "x"),
            Filter::one_of("unknown", std::iter::empty::<&str>()),
            Filter::range("unknown", Unbounded, Unbounded),
            Filter::exists("unknown"),
            Filter::missing("unknown").negated(),
            Filter::eq("unknown", "x").optional(),
        ] {
            assert!(matches!(
                Filter::or([Filter::All, filter]).validate(&schema),
                Err(Error::UnknownField(field)) if field == "unknown"
            ));
        }
        assert!(matches!(
            Filter::range("color", Unbounded, Unbounded).validate(&schema),
            Err(Error::WrongFieldType(field)) if field == "color"
        ));
        for filter in [
            Filter::eq("price", "NaN"),
            Filter::one_of("price", ["10", "NaN"]).negated(),
        ] {
            assert!(matches!(
                filter.validate(&schema),
                Err(Error::InvalidNumber(value)) if value == "NaN"
            ));
        }
    }
}
