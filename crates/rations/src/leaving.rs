//! Records that no read sees while they wait to be deleted, chosen by a rule on the key.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use roaring::RoaringBitmap;

use crate::value::{FieldId, RecordId};

/// Whether the record under a key is leaving.
pub(crate) type LeavingRule = Arc<dyn Fn(&str) -> bool + Send + Sync>;

type OfNameAndKey = dyn Fn(&str, &str) -> bool + Send + Sync;

/// Whether the record under a key of a named collection is leaving: a rule for a whole database.
#[derive(Clone)]
pub(crate) struct DatabaseRule(pub(crate) Arc<OfNameAndKey>);

impl DatabaseRule {
    /// The rule for the collection `name`.
    pub(crate) fn of(&self, name: &str) -> LeavingRule {
        let (rule, name) = (Arc::clone(&self.0), name.to_owned());
        Arc::new(move |key| rule(&name, key))
    }
}

impl fmt::Debug for DatabaseRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DatabaseRule")
    }
}

/// What a read sees: the records not due at `now` and, only if `leaving` is set, those the
/// collection's rule marks as leaving.
#[derive(Clone, Copy, Debug)]
pub(crate) struct View {
    /// The time of the read, in milliseconds since the Unix epoch.
    pub(crate) now: u64,
    /// Whether the read sees the records that are leaving.
    pub(crate) leaving: bool,
}

/// The records of one shard that the rule marks, kept up to date by every write.
pub(crate) struct Leaving {
    pub(crate) rule: LeavingRule,
    pub(crate) ids: RoaringBitmap,
    /// How many words the marked records hold in each word field, so that the statistics
    /// behind scores leave them out without reading them.
    words: BTreeMap<FieldId, u64>,
}

impl Leaving {
    pub(crate) fn new(rule: LeavingRule) -> Self {
        Leaving {
            rule,
            ids: RoaringBitmap::new(),
            words: BTreeMap::new(),
        }
    }

    /// Counts the words of a value that `record` takes, if the record is marked.
    pub(crate) fn add_words(
        &mut self,
        field: FieldId,
        record: RecordId,
        count: impl FnOnce() -> u64,
    ) {
        if self.ids.contains(record.0) {
            *self.words.entry(field).or_default() += count();
        }
    }

    /// Takes off the words of a value that `record` lets go, if the record is marked.
    pub(crate) fn remove_words(
        &mut self,
        field: FieldId,
        record: RecordId,
        count: impl FnOnce() -> u64,
    ) {
        if self.ids.contains(record.0) {
            if let Some(words) = self.words.get_mut(&field) {
                *words = words.saturating_sub(count());
            }
        }
    }

    /// The words the marked records hold in `field`.
    pub(crate) fn words(&self, field: FieldId) -> u64 {
        self.words.get(&field).copied().unwrap_or(0)
    }
}

impl fmt::Debug for Leaving {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Leaving")
            .field("ids", &self.ids)
            .field("words", &self.words)
            .finish_non_exhaustive()
    }
}
