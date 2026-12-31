//! What a score makes of a filter on one shard, before a record is looked at.
//!
//! A [`ScoreNode`] names words, but a pattern of a filter stands for whatever words a record
//! holds. A [`ScoreTree`] keeps the pattern, with the words of the shard it finds and the
//! records that hold each, and gives every record a tree of its own words
//! ([`ScoreTree::for_record`]). Which children of an OR are repeats is decided by the patterns
//! ([`ScoreTree::any`]). So the other words a shard holds never change a record's score.
//!
//! A word is kept the same way, with the form each field looks for: `running` in a plain field,
//! `running` or its stem in one that stems, `Fox` where the case is kept and `fox` where it is
//! folded. A field that stems and then drops stopwords looks for the stem alone. A record is
//! scored on one of the forms, so the word counts once.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use roaring::RoaringBitmap;

use crate::analyzer::fold_accents;
use crate::analyzer::Language;
use crate::deadline::Deadline;
use crate::dict::RecordSet;
use crate::query::filter::Pattern;
use crate::schema::{lower, TagOptions};
use crate::score::{DocWords, ScoreNode};
use crate::value::{FieldId, RecordId};
use crate::Result;

/// A filter as the score sees it, on one shard.
#[derive(Debug)]
pub(crate) enum ScoreTree<'a> {
    /// A part that is the same for every record.
    Fixed(ScoreNode),
    /// A word, looked for in one field or, after [`ScoreTree::any`], in several.
    Word {
        /// The fields it is looked for in, each with the word as the field looks for it.
        forms: BTreeMap<FieldId, Form<'a>>,
    },
    /// A pattern, looked for in one field or, after [`ScoreTree::any`], in several.
    Pattern {
        /// The fields it is looked for in, each with the pattern as the field spells it.
        fields: BTreeMap<FieldId, Spelled>,
        /// The words of the shard it finds, each with the records that hold it: one set for
        /// each field that has the word, and how that field writes its words.
        words: BTreeMap<&'a [u8], Vec<(Writing, &'a RecordSet)>>,
    },
    /// Parts joined by AND (`all`) or OR, a pattern among them.
    Sum {
        /// Whether every child must match.
        all: bool,
        /// The children.
        children: Vec<ScoreTree<'a>>,
    },
    /// A should part.
    Optional {
        /// The records that match it, of those that are scored.
        holders: RoaringBitmap,
        /// What it scores.
        child: Box<ScoreTree<'a>>,
    },
}

/// The case rule of a field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Case {
    /// The field keeps the case.
    Kept,
    /// Its words are in lower case.
    Lower,
    /// Its words are in the lower case of Turkish, where `I` is `ı` and `İ` is `i`.
    Turkish,
}

impl Case {
    /// The rule of a field with `options`.
    pub(crate) fn of(options: &TagOptions) -> Case {
        let language = options
            .analyzer
            .as_ref()
            .map(|analyzer| analyzer.language());
        match language {
            _ if options.case_sensitive => Case::Kept,
            Some(Language::Turkish) => Case::Turkish,
            _ => Case::Lower,
        }
    }

    /// `text` as a word of a field with this rule is written.
    fn write(self, text: &[u8]) -> Vec<u8> {
        match self {
            Case::Kept => text.to_vec(),
            Case::Lower => lower(text),
            Case::Turkish => Language::Turkish.lower(text),
        }
    }

    /// `text`, as a field with this rule writes it, in a form that is the same for one word of a
    /// query in a field with this rule and in one with `other`, as far as the case goes.
    fn common(self, other: Case, text: &[u8]) -> Vec<u8> {
        match (self, other) {
            (Case::Kept, folds) | (folds, Case::Kept) => folds.write(text),
            _ if self == other => text.to_vec(),
            // `ISPARTA` is `isparta` in one and `ısparta` in the other, `İZMİR` `i̇zmi̇r` and `izmir`.
            _ => match std::str::from_utf8(text) {
                Ok(text) => (text.replace("i\u{307}", "i").replace('ı', "i")).into_bytes(),
                Err(_) => text.to_vec(),
            },
        }
    }
}

/// How a field writes its words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Writing {
    /// The case rule of the field.
    pub(crate) case: Case,
    /// Whether it writes its words without accents.
    pub(crate) folds_accents: bool,
}

impl Writing {
    /// How a field with `options` writes its words.
    pub(crate) fn of(options: &TagOptions) -> Writing {
        Writing {
            case: Case::of(options),
            folds_accents: options.folds_accents(),
        }
    }

    /// `text`, as a field that writes like this has it, in a form that is the same for one word
    /// of a query in such a field and in one that writes like `other`. If either of the two
    /// drops the accents, the form has none.
    fn common(self, other: Writing, text: &[u8]) -> Vec<u8> {
        let mut common = self.case.common(other.case, text);
        if self.folds_accents || other.folds_accents {
            fold_accents(&mut common);
        }
        common
    }
}

/// A word as one field looks for it.
#[derive(Debug)]
pub(crate) struct Form<'a> {
    /// The word, in lower case unless the field keeps the case; `None` if the field is searched
    /// for the stem alone.
    pub(crate) word: Option<Vec<u8>>,
    /// Its `+stem`, if the field is searched for that too.
    pub(crate) stem: Option<Vec<u8>>,
    /// The language of the stems of the field, if it has them.
    pub(crate) stemmer: Option<Language>,
    /// How the field writes its words.
    pub(crate) writing: Writing,
    /// The records that hold the word or the stem in the field.
    pub(crate) holders: Vec<&'a RecordSet>,
}

impl Form<'_> {
    /// Whether this form in `field` and `other` in `other_field` can be one word of a query. In
    /// one field that is the same form; two fields may differ in the stem, and in the case or
    /// the accents if one of them folds it.
    fn fits(&self, field: FieldId, other: &Self, other_field: FieldId) -> bool {
        if field == other_field {
            return self.is(other);
        }
        let common = |text: &Vec<u8>| self.writing.common(other.writing, text);
        match (&self.word, &other.word) {
            (Some(a), Some(b)) => a == b || common(a) == common(b),
            (Some(word), None) => other.is_stem_of(word, self.writing),
            (None, Some(word)) => self.is_stem_of(word, other.writing),
            (None, None) => {
                self.stem == other.stem
                    || self.stem.as_ref().map(common) == other.stem.as_ref().map(common)
            }
        }
    }

    /// Whether the stem is the one of `word`, which a field that writes like `writing` looks for,
    /// or that very token.
    fn is_stem_of(&self, word: &[u8], writing: Writing) -> bool {
        let stem_token = |word: &[u8]| self.stemmer?.stem_token(word);
        self.stem.as_ref().is_some_and(|stem| {
            stem == word
                || stem_token(word).as_ref() == Some(stem)
                || stem_token(&self.writing.common(writing, word))
                    .is_some_and(|of_word| of_word == self.writing.common(writing, stem))
        })
    }

    /// Whether both look for the same tokens.
    fn is(&self, other: &Self) -> bool {
        self.word == other.word && self.stem == other.stem
    }

    /// Whether what `other` looks for is among what this form looks for.
    fn covers(&self, other: &Self) -> bool {
        (other.word.is_none() || self.word == other.word)
            && (other.stem.is_none() || self.stem == other.stem)
    }

    fn node(&self) -> ScoreNode {
        match (&self.word, &self.stem) {
            (Some(word), Some(stem)) => {
                ScoreNode::any(vec![ScoreNode::term(word), ScoreNode::term(stem)])
            }
            (Some(one), None) | (None, Some(one)) => ScoreNode::term(one),
            (None, None) => ScoreNode::Flat,
        }
    }

    fn is_held_by(&self, rid: RecordId) -> bool {
        self.holders.iter().any(|set| set.contains(rid.0))
    }

    /// Whether `doc` has the word or the stem, in whichever field.
    fn is_in(&self, doc: &impl DocWords) -> bool {
        let mut tokens = self.word.iter().chain(&self.stem);
        tokens.any(|token| doc.freq(token) > 0)
    }
}

/// A pattern as the words of one field are written.
#[derive(Debug, PartialEq)]
pub(crate) struct Spelled {
    /// The pattern, in lower case unless the field keeps the case.
    pattern: Pattern,
    /// How the field writes its words.
    writing: Writing,
}

impl Spelled {
    /// Whether this pattern in `field` and `other` in `other_field` can be one pattern of a query:
    /// they are spelled the same, or they are in two fields and differ only in the case or the
    /// accents.
    fn fits(&self, field: FieldId, other: &Self, other_field: FieldId) -> bool {
        let common = |of: &Self| {
            of.pattern
                .folded(|text| self.writing.common(other.writing, text))
        };
        self.pattern == other.pattern || (field != other_field && common(self) == common(other))
    }
}

impl<'a> ScoreTree<'a> {
    /// The word that `field` looks for in the form `form`.
    pub(crate) fn word(field: FieldId, form: Form<'a>) -> Self {
        Self::Word {
            forms: BTreeMap::from([(field, form)]),
        }
    }

    /// The pattern `folded`, as the words of `field` are written, that finds `words` there.
    /// `writing` is how the field writes its words.
    pub(crate) fn pattern(
        field: FieldId,
        folded: Pattern,
        writing: Writing,
        words: BTreeMap<&'a [u8], Vec<(Writing, &'a RecordSet)>>,
    ) -> Self {
        Self::Pattern {
            fields: BTreeMap::from([(
                field,
                Spelled {
                    pattern: folded,
                    writing,
                },
            )]),
            words,
        }
    }

    /// An AND of `children`.
    pub(crate) fn all(children: Vec<Self>) -> Self {
        Self::sum(true, children)
    }

    /// An OR of `children`. A word or pattern looked for in every field is one term in Redis,
    /// found in whichever fields hold it, though the filter has one child for each: children
    /// that differ only in their fields are joined, and count once.
    ///
    /// A query folds a word or pattern for each field before it gets here, so `A1` over a field
    /// that keeps the case and one that does not is `A1` and `a1`: those of different fields are
    /// one when they differ in case alone and one of the fields folds it, and so it is with
    /// accents. So are a word and the same word with its stem. A child joins one spelled the
    /// same before that.
    #[cfg(test)]
    pub(crate) fn any(children: Vec<Self>) -> Self {
        Self::any_until(children, Deadline::default()).expect("unlimited scoring")
    }

    pub(crate) fn any_until(children: Vec<Self>, deadline: Deadline) -> Result<Self> {
        let mut distinct = Distinct::default();
        for (i, child) in children.into_iter().enumerate() {
            deadline.at(i)?;
            distinct.add(child, deadline)?;
        }
        deadline.check()?;
        Ok(Self::sum(false, distinct.parts))
    }

    /// An OR of `children` as they are, though some may be the same.
    pub(crate) fn each(children: Vec<Self>) -> Self {
        Self::sum(false, children)
    }

    /// The finished tree, to which nothing is joined any more: the words that are looked for in
    /// one form only, or in one that covers the others, become [fixed](Self::Fixed) parts.
    pub(crate) fn settled(self) -> Self {
        match self {
            Self::Word { forms } => {
                let mut distinct: BTreeMap<FieldId, Form<'a>> = BTreeMap::new();
                for (field, form) in forms {
                    match distinct
                        .values_mut()
                        .find(|known| known.covers(&form) || form.covers(known))
                    {
                        Some(known) => {
                            known.word = known.word.take().or(form.word);
                            known.stem = known.stem.take().or(form.stem);
                            if known.writing.case == Case::Kept {
                                known.writing.case = form.writing.case;
                            }
                            known.writing.folds_accents |= form.writing.folds_accents;
                            known.holders.extend(form.holders);
                        }
                        None => {
                            distinct.insert(field, form);
                        }
                    }
                }
                let mut left = distinct.values();
                match (left.next(), left.next()) {
                    (Some(only), None) => Self::Fixed(only.node()),
                    _ => Self::Word { forms: distinct },
                }
            }
            Self::Sum { all, children } => {
                Self::sum(all, children.into_iter().map(Self::settled).collect())
            }
            Self::Optional { holders, child } => match child.settled() {
                child if child.scores_nothing() => Self::Fixed(ScoreNode::Flat),
                child => Self::Optional {
                    holders,
                    child: Box::new(child),
                },
            },
            other => other,
        }
    }

    fn sum(all: bool, children: Vec<Self>) -> Self {
        let fixed: Option<Vec<ScoreNode>> = children
            .iter()
            .map(|child| match child {
                Self::Fixed(node) => Some(node.clone()),
                _ => None,
            })
            .collect();
        match fixed {
            Some(nodes) => Self::Fixed(sum_node(all, nodes)),
            None => Self::Sum { all, children },
        }
    }

    /// Whether both look for the same words and patterns, in whichever fields. The words the
    /// patterns find do not matter. Two that share a field must be the same in it; those of
    /// different fields may differ in case or accents if one of the two folds them, and words in
    /// the stem.
    /// With `exact` two of the fields must look for the same.
    fn same_terms(&self, other: &Self, exact: bool) -> bool {
        match (self, other) {
            (Self::Fixed(a), Self::Fixed(b)) => a == b,
            (Self::Word { forms }, Self::Word { forms: others }) => {
                forms
                    .iter()
                    .all(|(f, a)| others.iter().all(|(g, b)| a.fits(*f, b, *g)))
                    && (!exact || forms.values().any(|a| others.values().any(|b| a.is(b))))
            }
            (Self::Pattern { fields, .. }, Self::Pattern { fields: others, .. }) => {
                fields
                    .iter()
                    .all(|(f, a)| others.iter().all(|(g, b)| a.fits(*f, b, *g)))
                    && (!exact
                        || fields
                            .values()
                            .any(|a| others.values().any(|b| a.pattern == b.pattern)))
            }
            (
                Self::Sum { all, children },
                Self::Sum {
                    all: other_all,
                    children: others,
                },
            ) => {
                all == other_all
                    && children.len() == others.len()
                    && children
                        .iter()
                        .zip(others)
                        .all(|(a, b)| a.same_terms(b, exact))
            }
            (Self::Optional { child, .. }, Self::Optional { child: other, .. }) => {
                child.same_terms(other, exact)
            }
            _ => false,
        }
    }

    /// Adds the fields of `other`, which has the [same terms](Self::same_terms).
    fn join(&mut self, other: Self, deadline: Deadline) -> Result<()> {
        match (self, other) {
            (Self::Word { forms }, Self::Word { forms: others }) => forms.extend(others),
            (
                Self::Pattern { fields, words, .. },
                Self::Pattern {
                    fields: others,
                    words: more,
                    ..
                },
            ) => {
                fields.extend(others);
                for (i, (word, holders)) in more.into_iter().enumerate() {
                    deadline.at(i)?;
                    words.entry(word).or_default().extend(holders);
                }
            }
            (Self::Sum { children, .. }, Self::Sum { children: more, .. }) => {
                for (child, other) in children.iter_mut().zip(more) {
                    child.join(other, deadline)?;
                }
            }
            (
                Self::Optional { holders, child },
                Self::Optional {
                    holders: more,
                    child: other,
                },
            ) => {
                *holders |= more;
                child.join(*other, deadline)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// The tree to score record `rid` with, whose words are `doc`. A pattern is an OR of the
    /// words it finds in the record's own fields. A word is one of its forms: one that a field
    /// of the record holds before one that no field looked in does, then one with a stem, then
    /// one in lower case, then one without accents. So a record scores as when the field that
    /// stems, or folds the case or the accents, is searched alone, or as the other one if only
    /// that has the word.
    ///
    /// A pattern may find as many words as the shard has, so the loops over them watch
    /// `deadline`: once it expires they stop short, and the caller's next check discards the tree.
    pub(crate) fn for_record(
        &self,
        rid: RecordId,
        doc: &impl DocWords,
        deadline: Deadline,
    ) -> Cow<'_, ScoreNode> {
        match self {
            Self::Fixed(node) => Cow::Borrowed(node),
            Self::Word { forms } => Cow::Owned(
                forms
                    .values()
                    .max_by_key(|form| {
                        (
                            form.is_held_by(rid),
                            form.is_in(doc),
                            form.stem.is_some(),
                            form.writing.case != Case::Kept,
                            !form.word.iter().chain(&form.stem).any(|t| has_accent(t)),
                        )
                    })
                    .map_or(ScoreNode::Flat, Form::node),
            ),
            Self::Pattern { fields, words } => {
                let turkish = turkish_words(fields, words, rid, deadline);
                let unaccented = unaccented_words(fields, words, rid, deadline);
                Cow::Owned(ScoreNode::any(
                    deadline
                        .walk(words.iter())
                        .filter(|(word, holders)| {
                            holders.iter().any(|(_, set)| set.contains(rid.0))
                                && !counts_in_lower_case(words, word, holders, rid)
                                && !counts_in_turkish(&turkish, word, holders, rid)
                                && !counts_without_accents(&unaccented, fields, word, holders, rid)
                        })
                        .map(|(word, _)| ScoreNode::term(word))
                        .collect(),
                ))
            }
            Self::Sum { all, children } => Cow::Owned(sum_node(
                *all,
                deadline
                    .walk(children.iter())
                    .map(|child| child.for_record(rid, doc, deadline).into_owned())
                    .collect(),
            )),
            Self::Optional { holders, child } => Cow::Owned(match holders.contains(rid.0) {
                true => {
                    ScoreNode::Optional(Box::new(child.for_record(rid, doc, deadline).into_owned()))
                }
                false => ScoreNode::Flat,
            }),
        }
    }

    /// Whether the tree is [fixed](Self::Fixed) and holds neither a word nor `*`: every record
    /// has the same score, whatever its words.
    pub(crate) fn scores_nothing(&self) -> bool {
        matches!(self, Self::Fixed(node) if node.scores_nothing())
    }

    /// Every word a record of the shard may be scored on, for the statistics of a query.
    pub(crate) fn tokens(&self, out: &mut Vec<Vec<u8>>, deadline: Deadline) -> Result<()> {
        deadline.check()?;
        match self {
            Self::Fixed(node) => node.tokens(out),
            Self::Word { forms } => {
                for form in deadline.walk(forms.values()) {
                    form.node().tokens(out);
                }
            }
            Self::Pattern { words, .. } => {
                out.extend(deadline.walk(words.keys()).map(|word| word.to_vec()))
            }
            Self::Sum { children, .. } => {
                for child in children {
                    child.tokens(out, deadline)?;
                }
            }
            Self::Optional { child, .. } => child.tokens(out, deadline)?,
        }
        deadline.check()
    }
}

/// The parts of an OR that differ from each other, as they are added one by one. A part is compared
/// only with those it may be the same as, so that the words of many synonyms are not all compared
/// with each other.
#[derive(Default)]
struct Distinct<'a> {
    /// The parts, in the order they came in.
    parts: Vec<ScoreTree<'a>>,
    /// Where the parts with a [`Lead::Word`] are, by it.
    words: HashMap<Key, Vec<usize>>,
    /// Where the parts with a [`Lead::Stem`] are.
    stems: Vec<usize>,
    /// Where the parts with [`Lead::None`] are.
    others: Vec<usize>,
}

/// The first word of a part, down its first children: two parts that are
/// [the same](ScoreTree::same_terms) agree in it.
enum Lead {
    /// A word, to find the part by.
    Word(Key),
    /// A stem alone. A stemmer decides what it is the same as, so there is no key for it.
    Stem,
    /// No word, as in a pattern.
    None,
}

/// The parts around the first word of a part, from the inside out (a sum with its kind and length,
/// `None` for an optional part), and the [`lookup_key`] of that word.
type Key = (Vec<Option<(bool, usize)>>, Vec<u8>);

impl Lead {
    fn of(part: &ScoreTree<'_>) -> Lead {
        let (lead, around) = match part {
            // All forms of two words must fit, so any one of each is enough to compare.
            ScoreTree::Word { forms } => {
                let word = forms.values().find_map(|form| form.word.as_deref());
                return word.map_or(Lead::Stem, |word| {
                    Lead::Word((Vec::new(), lookup_key(word)))
                });
            }
            ScoreTree::Sum { all, children } => match children.first() {
                Some(first) => (Lead::of(first), Some((*all, children.len()))),
                None => return Lead::None,
            },
            ScoreTree::Optional { child, .. } => (Lead::of(child), None),
            ScoreTree::Fixed(_) | ScoreTree::Pattern { .. } => return Lead::None,
        };
        match lead {
            Lead::Word((mut path, word)) => {
                path.push(around);
                Lead::Word((path, word))
            }
            other => other,
        }
    }
}

impl<'a> Distinct<'a> {
    /// Joins `part` to the first one that is spelled the same, else to the first one it can be the
    /// same as; adds it if there is neither.
    fn add(&mut self, part: ScoreTree<'a>, deadline: Deadline) -> Result<()> {
        let lead = Lead::of(&part);
        let found = [true, false].into_iter().find_map(|exact| {
            let same = |at: &usize| self.parts[*at].same_terms(&part, exact);
            match &lead {
                // Both lists are in order: the earlier of their first matches is the first one.
                Lead::Word(key) => {
                    let mut alike = self.words.get(key).into_iter().flatten().copied();
                    let mut stems = self.stems.iter().copied();
                    let first = [alike.find(same), stems.find(same)];
                    first.into_iter().flatten().min()
                }
                // A stem alone may be the same as any word.
                Lead::Stem => (0..self.parts.len()).find(same),
                Lead::None => self.others.iter().copied().find(same),
            }
        });
        if let Some(at) = found {
            return self.parts[at].join(part, deadline);
        }
        let at = self.parts.len();
        match lead {
            Lead::Word(key) => self.words.entry(key).or_default().push(at),
            Lead::Stem => self.stems.push(at),
            Lead::None => self.others.push(at),
        }
        self.parts.push(part);
        Ok(())
    }
}

/// What two words of different fields have in common whenever [`Form::fits`] takes them for one,
/// however the fields write their words: `word` without its case, the Turkish letters, the dot
/// above and accents. Other words may have the same key.
fn lookup_key(word: &[u8]) -> Vec<u8> {
    let lowered = lower(word);
    let mut key = match std::str::from_utf8(&lowered) {
        Ok(text) => text.replace('ı', "i").replace('\u{307}', "").into_bytes(),
        Err(_) => lowered,
    };
    fold_accents(&mut key);
    key
}

/// Whether record `rid` holds `word`, found by a pattern, only in fields that keep the case, and
/// the same word in lower case, one of `words`, in a field that folds it: that one is counted.
fn counts_in_lower_case(
    words: &BTreeMap<&[u8], Vec<(Writing, &RecordSet)>>,
    word: &[u8],
    holders: &[(Writing, &RecordSet)],
    rid: RecordId,
) -> bool {
    // Every word of a field that folds the case is in lower case already.
    if holders
        .iter()
        .any(|(writing, _)| writing.case != Case::Kept)
    {
        return false;
    }
    [Case::Lower, Case::Turkish].into_iter().any(|folds| {
        let lowered = folds.write(word);
        lowered != word
            && words
                .get(lowered.as_slice())
                .is_some_and(|holders| is_held_as(folds, holders, rid))
    })
}

/// The words of `words` that record `rid` holds in a Turkish field, in the form they share with
/// those of a field in the other lower case ([`Case::common`]). Empty if `fields` has only one of
/// the two kinds.
fn turkish_words(
    fields: &BTreeMap<FieldId, Spelled>,
    words: &BTreeMap<&[u8], Vec<(Writing, &RecordSet)>>,
    rid: RecordId,
    deadline: Deadline,
) -> BTreeSet<Vec<u8>> {
    let has = |case| fields.values().any(|spelled| spelled.writing.case == case);
    if !has(Case::Lower) || !has(Case::Turkish) {
        return BTreeSet::new();
    }
    deadline
        .walk(words.iter())
        .filter(|(_, holders)| is_held_as(Case::Turkish, holders, rid))
        .map(|(word, _)| Case::Turkish.common(Case::Lower, word))
        .collect()
}

/// Whether record `rid` holds `word`, found by a pattern, in a field in the lower case of most
/// languages, and the same word in another spelling in a Turkish field, one of `turkish`
/// ([`turkish_words`]): that one is counted.
fn counts_in_turkish(
    turkish: &BTreeSet<Vec<u8>>,
    word: &[u8],
    holders: &[(Writing, &RecordSet)],
    rid: RecordId,
) -> bool {
    !turkish.is_empty()
        && is_held_as(Case::Lower, holders, rid)
        && !is_held_as(Case::Turkish, holders, rid)
        && turkish.contains(&Case::Lower.common(Case::Turkish, word))
}

/// The words that record `rid` holds in fields that drop accents, each as it is compared with
/// those of every field that keeps them ([`Writing::common`]). Empty if `fields` has only one of
/// the two kinds.
fn unaccented_words(
    fields: &BTreeMap<FieldId, Spelled>,
    words: &BTreeMap<&[u8], Vec<(Writing, &RecordSet)>>,
    rid: RecordId,
    deadline: Deadline,
) -> BTreeSet<Vec<u8>> {
    let keeping = || {
        let writings = fields.values().map(|spelled| spelled.writing);
        writings.filter(|writing| !writing.folds_accents)
    };
    let mut found = BTreeSet::new();
    if keeping().next().is_none() {
        return found;
    }
    for (word, holders) in deadline.walk(words.iter()) {
        for (writing, set) in holders {
            if writing.folds_accents && set.contains(rid.0) {
                found.extend(keeping().map(|other| writing.common(other, word)));
            }
        }
    }
    found
}

/// Whether `word` has an accent, or a letter that is written without one in another way.
fn has_accent(word: &[u8]) -> bool {
    let mut folded = word.to_vec();
    fold_accents(&mut folded);
    folded != word
}

/// Whether record `rid` holds `word`, found by a pattern, only in fields that keep accents, and
/// the same word without them, one of `unaccented` ([`unaccented_words`]), in a field that drops
/// them: that one is counted.
fn counts_without_accents(
    unaccented: &BTreeSet<Vec<u8>>,
    fields: &BTreeMap<FieldId, Spelled>,
    word: &[u8],
    holders: &[(Writing, &RecordSet)],
    rid: RecordId,
) -> bool {
    let held = || holders.iter().filter(|(_, set)| set.contains(rid.0));
    !unaccented.is_empty()
        && !held().any(|(writing, _)| writing.folds_accents)
        // A word that has no accent is the one that is counted.
        && has_accent(word)
        && held().any(|(writing, _)| {
            fields
                .values()
                .filter(|other| other.writing.folds_accents)
                .any(|other| unaccented.contains(&writing.common(other.writing, word)))
        })
}

/// Whether record `rid` is in a set of `holders` whose field has the rule `case`.
fn is_held_as(case: Case, holders: &[(Writing, &RecordSet)], rid: RecordId) -> bool {
    holders
        .iter()
        .any(|(writing, set)| writing.case == case && set.contains(rid.0))
}

fn sum_node(all: bool, children: Vec<ScoreNode>) -> ScoreNode {
    if all {
        ScoreNode::all(children)
    } else {
        ScoreNode::any(children)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_tree_without_words_scores_nothing() {
        let part = |node| ScoreTree::Fixed(node);
        // What a tag, a range and a negation are to a score.
        let flat = || part(ScoreNode::Flat);
        let word = || part(ScoreNode::term("fox"));
        let star = || part(ScoreNode::Wildcard { weight: 1.0 });
        let pattern = || {
            let prefix = Pattern::Prefix(b"fo".to_vec());
            ScoreTree::pattern(FieldId(0), prefix, writing(Case::Lower), BTreeMap::new())
        };
        let nested = ScoreTree::all(vec![flat(), ScoreTree::each(vec![flat(), flat()])]);
        for tree in [flat(), ScoreTree::any(vec![flat(), flat()]), nested] {
            assert!(tree.settled().scores_nothing());
        }
        for tree in [
            word(),
            star(),
            pattern(),
            ScoreTree::all(vec![flat(), word()]),
            ScoreTree::all(vec![flat(), star()]),
            ScoreTree::each(vec![flat(), pattern()]),
        ] {
            let shown = format!("{tree:?}");
            assert!(!tree.settled().scores_nothing(), "{shown}");
        }
    }

    use proptest::prelude::*;

    fn writing(case: Case) -> Writing {
        Writing {
            case,
            folds_accents: false,
        }
    }

    /// [`ScoreTree::any`] as it is defined: each part is compared with all that are there.
    fn any_by_scan(children: Vec<ScoreTree<'static>>) -> ScoreTree<'static> {
        let mut distinct: Vec<ScoreTree<'static>> = Vec::new();
        for child in children {
            let find = |exact| {
                let same = |known: &ScoreTree<'static>| known.same_terms(&child, exact);
                distinct.iter().position(same)
            };
            match find(true).or_else(|| find(false)) {
                Some(at) => distinct[at]
                    .join(child, Deadline::default())
                    .expect("unlimited scoring"),
                None => distinct.push(child),
            }
        }
        ScoreTree::sum(false, distinct)
    }

    /// A part of an OR, to build the same tree from more than once.
    #[derive(Clone, Debug)]
    enum Part {
        Word(u32, Option<&'static str>, Option<&'static str>),
        Pattern(u32, &'static str),
        Fixed(&'static str),
        All(Vec<Part>),
        Any(Vec<Part>),
        Optional(Box<Part>),
    }

    /// The fields by id: one keeps the case, one folds it, one stems, two are Turkish, and two
    /// drop accents, of which one stems. The flag says whether a field drops them.
    const FIELDS: [(Case, bool, Option<Language>); 7] = [
        (Case::Kept, false, None),
        (Case::Lower, false, None),
        (Case::Lower, false, Some(Language::English)),
        (Case::Turkish, false, None),
        (Case::Turkish, false, Some(Language::Turkish)),
        (Case::Lower, true, None),
        (Case::Lower, true, Some(Language::English)),
    ];

    impl Part {
        fn tree(&self) -> ScoreTree<'static> {
            let trees = |parts: &[Part]| parts.iter().map(Part::tree).collect();
            let bytes = |text: &str| text.as_bytes().to_vec();
            match self {
                Part::Word(field, word, stem) => {
                    let (case, folds_accents, stemmer) = FIELDS[*field as usize];
                    let form = Form {
                        word: word.map(bytes),
                        stem: stem.map(bytes),
                        stemmer,
                        writing: Writing {
                            case,
                            folds_accents,
                        },
                        holders: Vec::new(),
                    };
                    ScoreTree::word(FieldId(*field), form)
                }
                Part::Pattern(field, prefix) => {
                    let (case, folds_accents, _) = FIELDS[*field as usize];
                    let writing = Writing {
                        case,
                        folds_accents,
                    };
                    let prefix = Pattern::Prefix(bytes(prefix));
                    ScoreTree::pattern(FieldId(*field), prefix, writing, BTreeMap::new())
                }
                Part::Fixed(word) => ScoreTree::Fixed(ScoreNode::term(word)),
                Part::All(parts) => ScoreTree::all(trees(parts)),
                Part::Any(parts) => any_by_scan(trees(parts)),
                Part::Optional(part) => ScoreTree::Optional {
                    holders: RoaringBitmap::new(),
                    child: Box::new(part.tree()),
                },
            }
        }
    }

    /// Words that are one in some fields and not in others.
    fn a_word() -> impl Strategy<Value = &'static str> {
        prop::sample::select(vec![
            "car",
            "Car",
            "CAR",
            "cars",
            "run",
            "running",
            "RUNNING",
            "izmir",
            "İZMİR",
            "ızmır",
            "IZMIR",
            "i\u{307}zmi\u{307}r",
            "ΟΔΟΣ",
            "οδοσ",
            "οδος",
            "cár",
            "CÁR",
            "rún",
        ])
    }

    fn a_stem() -> impl Strategy<Value = &'static str> {
        prop::sample::select(vec!["+car", "+Car", "+cár", "+run", "+izmir", "+ızmır"])
    }

    fn a_part() -> impl Strategy<Value = Part> {
        let field = 0..FIELDS.len() as u32;
        let word = (
            field.clone(),
            prop::option::of(a_word()),
            prop::option::of(a_stem()),
        )
            .prop_filter("a word or a stem", |(_, word, stem)| {
                word.is_some() || stem.is_some()
            })
            .prop_map(|(field, word, stem)| Part::Word(field, word, stem));
        let leaf = prop_oneof![
            8 => word,
            1 => (field, a_word()).prop_map(|(field, word)| Part::Pattern(field, word)),
            1 => a_word().prop_map(Part::Fixed),
        ];
        leaf.prop_recursive(2, 16, 4, |part| {
            let parts = prop::collection::vec(part.clone(), 1..4);
            prop_oneof![
                parts.clone().prop_map(Part::All),
                parts.prop_map(Part::Any),
                part.prop_map(|part| Part::Optional(Box::new(part))),
            ]
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        #[test]
        fn an_or_joins_the_parts_that_a_scan_of_all_would(
            parts in prop::collection::vec(a_part(), 0..24),
        ) {
            let trees = || parts.iter().map(Part::tree).collect::<Vec<_>>();
            let joined = format!("{:?}", ScoreTree::any(trees()));
            prop_assert_eq!(joined, format!("{:?}", any_by_scan(trees())));
        }
    }
}
