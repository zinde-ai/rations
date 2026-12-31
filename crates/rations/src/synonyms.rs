//! The synonym groups of an index: stored in its definition, applied where a query word is read.

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use crate::analyzer::{AnalyzerDef, CompiledAnalyzer, QueryTerm, QueryWord, Tokenizer};
use crate::schema::raw_word_spans;
use crate::{Error, Result};

/// The most groups an index has.
pub(crate) const MAX_GROUPS: usize = 1000;
/// The most words a group has.
pub(crate) const MAX_WORDS: usize = 100;

/// How many analyzers have their lookup kept. A text may name an analyzer of its own, so the
/// number of them has no other bound.
const MAX_LOOKUPS: usize = 32;

type GroupData = (String, Vec<String>);

/// The synonym groups of an index. [`Rations::set_synonym_group`] makes them.
///
/// [`Rations::set_synonym_group`]: crate::engine::Rations::set_synonym_group
#[derive(Clone, Debug, Default)]
pub struct Synonyms {
    /// In the order of their names, each name once.
    groups: Arc<Vec<Arc<Group>>>,
    listed: Arc<OnceLock<Vec<GroupData>>>,
    /// Where the words of the groups are, as each analyzer that has read them reads them.
    lookups: Arc<Lookups<Lookup>>,
}

impl PartialEq for Synonyms {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.groups, &other.groups)
            || self
                .groups
                .iter()
                .map(|g| &g.data)
                .eq(other.groups.iter().map(|g| &g.data))
    }
}

/// A stored group and the work that stays valid when another group changes.
#[derive(Debug)]
pub(crate) struct Group {
    pub(crate) data: GroupData,
    pub(crate) encoded: Vec<u8>,
    lookups: Lookups<GroupLookup>,
}

impl Group {
    pub(crate) fn new(data: GroupData, encoded: Vec<u8>) -> Self {
        Self {
            data,
            encoded,
            lookups: Mutex::default(),
        }
    }

    fn lookup(&self, analyzer: &CompiledAnalyzer) -> Arc<GroupLookup> {
        lookup(&self.lookups, analyzer, || {
            let mut found = GroupLookup::default();
            for (member, word) in (0u32..).zip(&self.data.1) {
                count_member_analysis();
                found
                    .words
                    .push((analyzer.synonym_key(word.as_bytes()).into(), member));
                if cuts_grams(analyzer) {
                    continue;
                }
                // By the whole member and by its first part, as a field that splits it reads it.
                let part = raw_word_spans(word.as_bytes())
                    .into_iter()
                    .next()
                    .map(|span| span.word);
                for read in std::iter::once(word.as_bytes()).chain(part.as_deref()) {
                    count_member_analysis();
                    let QueryWord::Terms(terms) = analyzer.query_word(read, false) else {
                        continue;
                    };
                    for form in terms.first().into_iter().flat_map(meeting_forms) {
                        found.terms.push((Arc::from(form), member));
                    }
                }
            }
            found
        })
    }
}

/// Analyzer results for one group, ready to be added to the index-wide lookup.
#[derive(Debug, Default)]
struct GroupLookup {
    words: Vec<(Arc<[u8]>, u32)>,
    terms: Vec<(Arc<[u8]>, u32)>,
}

/// Candidate member positions, by the folded word and each form of its first term.
type Positions = HashMap<Arc<[u8]>, Vec<(u32, u32)>>;

#[derive(Debug, Default)]
struct Lookup {
    words: Positions,
    terms: Positions,
}

type Lookups<T> = Mutex<HashMap<AnalyzerDef, Arc<T>>>;

fn lookup<T>(kept: &Lookups<T>, analyzer: &CompiledAnalyzer, build: impl FnOnce() -> T) -> Arc<T> {
    let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = kept.get(analyzer.definition()) {
        return Arc::clone(found);
    }
    let found = Arc::new(build());
    if kept.len() >= MAX_LOOKUPS {
        if let Some(other) = kept.keys().next().cloned() {
            kept.remove(&other);
        }
    }
    kept.insert(analyzer.definition().clone(), Arc::clone(&found));
    found
}

thread_local! {
    static MEMBER_ANALYSES: Cell<Option<usize>> = const { Cell::new(None) };
}

fn count_member_analysis() {
    MEMBER_ANALYSES.with(|count| {
        if let Some(n) = count.get() {
            count.set(Some(n + 1));
        }
    });
}

/// A gram is what many words are read as, so a gram field compares the words themselves.
fn cuts_grams(analyzer: &CompiledAnalyzer) -> bool {
    matches!(
        analyzer.definition().tokenizer,
        Tokenizer::Ngram { .. } | Tokenizer::EdgeNgram { .. }
    )
}

/// The forms of a term by which words meet: its own, and each stem also without its mark, as a
/// short word is its own stem and is not given one (`car` meets `cars`).
fn meeting_forms(term: &QueryTerm) -> impl Iterator<Item = &[u8]> {
    term.any.iter().enumerate().flat_map(|(i, form)| {
        let bare = form.strip_prefix(b"+").filter(|_| term.is_stem(i));
        std::iter::once(form.as_slice()).chain(bare)
    })
}

/// Whether the two words meet: term by term, they have a form or a stem in common.
fn meet(a: &[QueryTerm], b: &[QueryTerm]) -> bool {
    !a.is_empty()
        && a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| meeting_forms(a).any(|form| meeting_forms(b).any(|f| f == form)))
}

/// Whether the two words are looked for as one: term by term, they have the same forms. A common
/// stem is not enough, as the other forms score on their own (`running` and `runs`).
fn read_alike(a: &[QueryTerm], b: &[QueryTerm]) -> bool {
    !a.is_empty() && a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.any == b.any)
}

impl Synonyms {
    /// The groups, each its name and its words, in the order of the names.
    pub fn groups(&self) -> &[(String, Vec<String>)] {
        self.listed
            .get_or_init(|| self.groups.iter().map(|group| group.data.clone()).collect())
    }

    /// Whether there are any groups.
    #[doc(hidden)]
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Counts synonym member inputs to the analyzer on this thread while running a test.
    #[doc(hidden)]
    pub fn count_member_analyses(run: impl FnOnce()) -> usize {
        struct Reset(Option<usize>);
        impl Drop for Reset {
            fn drop(&mut self) {
                MEMBER_ANALYSES.set(self.0);
            }
        }
        let _reset = Reset(MEMBER_ANALYSES.replace(Some(0)));
        run();
        MEMBER_ANALYSES.get().unwrap_or_default()
    }

    pub(crate) fn entries(&self) -> &[Arc<Group>] {
        &self.groups
    }

    pub(crate) fn position(&self, name: &str) -> std::result::Result<usize, usize> {
        self.groups
            .binary_search_by(|group| group.data.0.as_str().cmp(name))
    }

    /// Whether the named group exists.
    #[doc(hidden)]
    pub fn contains_group(&self, name: &str) -> bool {
        self.position(name).is_ok()
    }

    /// Whether both keep what they found of the words in one place: copies of one do.
    #[doc(hidden)]
    pub fn shares_lookups(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.lookups, &other.lookups)
    }

    /// Sets the group `name` to `words`, in place of the words it had. Refuses, and changes
    /// nothing, without words, with a word that is empty or has white space, with more than
    /// [`MAX_WORDS`] words, and with a new group over [`MAX_GROUPS`].
    pub(crate) fn check_set(
        &self,
        name: &str,
        words: &[String],
    ) -> Result<std::result::Result<usize, usize>> {
        let refused = |why: String| {
            Err(Error::InvalidArgument(format!(
                "the synonym group `{name}` {why}"
            )))
        };
        if words.is_empty() {
            return refused("has no words; delete the group to remove it".to_owned());
        }
        if words.len() > MAX_WORDS {
            return refused(format!(
                "has {} words, more than the limit of {MAX_WORDS}",
                words.len()
            ));
        }
        if let Some(word) = words
            .iter()
            .find(|w| w.is_empty() || w.contains(char::is_whitespace))
        {
            return refused(format!(
                "has the member {word:?}: a member is one word, not empty and without white space"
            ));
        }
        let at = self.position(name);
        if at.is_err() && self.groups.len() >= MAX_GROUPS {
            return refused(format!(
                "is over the limit of {MAX_GROUPS} groups of an index"
            ));
        }
        Ok(at)
    }

    /// Sets the group to the given words after validation.
    pub(crate) fn set(&mut self, name: &str, words: Vec<String>) -> Result<()> {
        let at = self.check_set(name, &words)?;
        if at.is_ok_and(|at| self.groups[at].data.1 == words) {
            return Ok(());
        }
        let encoded = crate::index::encode_group(name, &words);
        let group = Arc::new(Group::new((name.to_owned(), words), encoded));
        let mut groups = self.groups.to_vec();
        match at {
            Ok(at) => groups[at] = group,
            Err(at) => groups.insert(at, group),
        }
        *self = Self::stored(groups);
        Ok(())
    }

    /// Deletes the group by name, or returns an error if it is missing.
    pub(crate) fn delete(&mut self, name: &str) -> Result<()> {
        let at = self
            .position(name)
            .map_err(|_| Error::InvalidArgument(format!("no synonym group `{name}`")))?;
        let mut groups = self.groups.to_vec();
        groups.remove(at);
        *self = Self::stored(groups);
        Ok(())
    }

    /// The groups as they were stored, in the order of their names.
    pub(crate) fn stored(groups: Vec<Arc<Group>>) -> Self {
        Self {
            groups: Arc::new(groups),
            ..Self::default()
        }
    }

    /// The members that `word` of a query gets in a field whose words `analyzer` reads: those of
    /// every group that has a member `word` meets, each with whether it is read as `word` is, so
    /// that it adds nothing in this field. `read` gives what the field makes of a member, `asked`
    /// is that of `word`, and `typed` is what is looked for of `word` itself.
    pub(crate) fn added(
        &self,
        analyzer: &CompiledAnalyzer,
        word: &[u8],
        asked: &[QueryTerm],
        typed: &[QueryTerm],
        read: impl Fn(&[u8]) -> Vec<QueryTerm>,
    ) -> Vec<(&str, bool)> {
        if self.groups.is_empty() {
            return Vec::new();
        }
        let lookup = self.lookup(analyzer);
        let (folded, grams) = (analyzer.synonym_key(word), cuts_grams(analyzer));
        let by_word = lookup.words.get(folded.as_slice()).into_iter();
        let forms = asked.first().into_iter().flat_map(meeting_forms);
        let by_term = forms.filter_map(|form| lookup.terms.get(form));
        let read_member = |member| {
            count_member_analysis();
            read(member)
        };
        let mut met = BTreeSet::new();
        for &(group, member) in by_word.chain(by_term).flatten() {
            let member = self.groups[group as usize].data.1[member as usize].as_bytes();
            count_member_analysis();
            if analyzer.synonym_key(member) == folded
                || (!grams && meet(asked, &read_member(member)))
            {
                met.insert(group);
            }
        }
        let mut seen = BTreeSet::new();
        met.into_iter()
            .flat_map(|group| &self.groups[group as usize].data.1)
            .map(String::as_str)
            .filter(|member| seen.insert(*member))
            .map(|member| (member, read_alike(typed, &read_member(member.as_bytes()))))
            .collect()
    }

    /// The lookup for `analyzer`, made when it is first asked for.
    fn lookup(&self, analyzer: &CompiledAnalyzer) -> Arc<Lookup> {
        fn merge(into: &mut Positions, from: &[(Arc<[u8]>, u32)], group: u32) {
            for (form, member) in from {
                into.entry(Arc::clone(form))
                    .or_default()
                    .push((group, *member));
            }
        }

        lookup(&self.lookups, analyzer, || {
            let mut found = Lookup::default();
            for (position, group) in (0u32..).zip(self.groups.iter()) {
                let members = group.lookup(analyzer);
                merge(&mut found.words, &members.words, position);
                merge(&mut found.terms, &members.terms, position);
            }
            found
        })
    }
}
