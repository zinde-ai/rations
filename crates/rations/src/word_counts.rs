//! How often the words of each value of a word field occur in it, kept beside the field's value
//! dictionary so that a score need not read the text.
//!
//! The counts belong to a value: records with the same text share them. A value whose tokens all
//! occur once needs its length only.

use crate::memory::{self, MemoryEstimate, FEW};
use crate::schema::{stem_increment, word_increment};
use crate::shard::Room;
use crate::value::ValueId;

/// How often a token occurs in a text: as a word, and as the stem of one. A field's weight counts
/// for the two differently, and it comes with the query.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Occurrences {
    pub(crate) words: u32,
    pub(crate) stems: u32,
}

impl Occurrences {
    /// One word.
    pub(crate) const WORD: Self = Occurrences { words: 1, stems: 0 };
    /// One stem.
    pub(crate) const STEM: Self = Occurrences { words: 0, stems: 1 };

    /// What `token` counts in a text that does not list it: once, as a stem if it looks like one.
    pub(crate) fn once(token: &[u8]) -> Self {
        if token.starts_with(b"+") {
            Self::STEM
        } else {
            Self::WORD
        }
    }

    pub(crate) fn add(&mut self, other: Self) {
        self.words = self.words.saturating_add(other.words);
        self.stems = self.stems.saturating_add(other.stems);
    }

    /// The count in a field of weight `weight`.
    pub(crate) fn weighted(self, weight: f64) -> u32 {
        let words = self.words.saturating_mul(word_increment(weight));
        words.saturating_add(self.stems.saturating_mul(stem_increment(weight)))
    }
}

/// A token of a text and how often it occurs there.
pub(crate) type CountedToken = (Vec<u8>, Occurrences);

/// The counts of one token of a text, by the token's id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TokenCount {
    /// The token's id in the token dictionary of the field.
    pub(crate) token: ValueId,
    pub(crate) occurs: Occurrences,
}

/// A text with tokens that do not occur just once.
#[derive(Debug)]
struct Listed {
    length: u32,
    /// Those tokens, sorted by id.
    tokens: Box<[TokenCount]>,
}

/// A slot from here on is a place in the lists, below it is a length.
const LISTED: u32 = 1 << 31;
/// The slot of an id that no value has.
const VACANT: u32 = u32::MAX;

/// The word counts of the values of one field, by [`ValueId`].
#[derive(Debug, Default)]
pub(crate) struct WordCounts {
    /// For each value its length, or [`LISTED`] and the place of its [`Listed`]. Most short texts
    /// repeat no word, so they take these four bytes only.
    slots: Vec<u32>,
    lists: Vec<Option<Listed>>,
    /// The vacant places of `lists`.
    free: Vec<u32>,
}

impl WordCounts {
    fn slot(&self, id: ValueId) -> Option<u32> {
        let slot = self.slots.get(id.0 as usize).copied();
        slot.filter(|&slot| slot != VACANT)
    }

    fn listed(&self, slot: u32) -> Option<&Listed> {
        let place = slot.checked_sub(LISTED)?;
        self.lists.get(place as usize)?.as_ref()
    }

    /// Whether the counts of the value `id` are here.
    pub(crate) fn has(&self, id: ValueId) -> bool {
        self.slot(id).is_some()
    }

    /// Keeps the counts of the value `id`, in place of any it had: its length, and the tokens that
    /// do not occur [once](Occurrences::once).
    pub(crate) fn set(&mut self, id: ValueId, length: u32, mut tokens: Vec<TokenCount>) {
        self.remove(id);
        let at = id.0 as usize;
        if at >= self.slots.len() {
            self.slots.resize(at + 1, VACANT);
        }
        if tokens.is_empty() && length < LISTED {
            self.slots[at] = length;
            return;
        }
        tokens.sort_unstable_by_key(|count| count.token);
        let listed = Some(Listed {
            length,
            tokens: tokens.into_boxed_slice(),
        });
        let place = match self.free.pop() {
            Some(place) => {
                self.lists[place as usize] = listed;
                place
            }
            None => {
                self.lists.push(listed);
                // Every list takes 24 bytes and more: memory ends long before the places do.
                (self.lists.len() - 1) as u32
            }
        };
        self.slots[at] = LISTED | place;
    }

    /// Forgets the value `id`, whose id can then be another value's.
    pub(crate) fn remove(&mut self, id: ValueId) {
        let Some(slot) = self.slots.get_mut(id.0 as usize) else {
            return;
        };
        let slot = std::mem::replace(slot, VACANT);
        if slot != VACANT && slot >= LISTED {
            let place = slot - LISTED;
            self.lists[place as usize] = None;
            self.free.push(place);
        }
    }

    /// How many words the value `id` has; 0 for no value.
    pub(crate) fn length(&self, id: ValueId) -> u32 {
        match self.slot(id) {
            Some(slot) if slot < LISTED => slot,
            Some(slot) => self.listed(slot).map_or(0, |listed| listed.length),
            None => 0,
        }
    }

    /// The tokens of the value `id` that do not occur once, sorted by id.
    pub(crate) fn tokens(&self, id: ValueId) -> &[TokenCount] {
        let listed = self.slot(id).and_then(|slot| self.listed(slot));
        listed.map_or(&[], |listed| &listed.tokens)
    }

    /// How often `token`, which the value `id` has, occurs in it, or `None` if that is once.
    pub(crate) fn occurs(&self, id: ValueId, token: ValueId) -> Option<Occurrences> {
        let tokens = self.tokens(id);
        let at = tokens.binary_search_by_key(&token, |count| count.token);
        Some(tokens[at.ok()?].occurs)
    }

    /// Makes room for `values` more values, of which as many as in `from` have a list.
    pub(crate) fn reserve(&mut self, values: usize, from: &WordCounts) {
        self.slots.reserve_exact(values);
        let lists = from.lists.len() - from.free.len();
        self.lists.reserve_exact(lists + lists / 8);
    }

    /// The bytes of its slots, `values` of which are in use, and of its lists' places.
    pub(crate) fn room(&self, values: usize) -> [Room; 2] {
        let slots = self.slots.len();
        let lists = size_of::<Option<Listed>>();
        [
            Room::new(slots, slots.saturating_sub(values), size_of::<u32>()),
            Room::new(self.lists.len(), self.free.len(), lists),
        ]
    }

    /// About how much memory the counts take: all of it is index.
    pub(crate) fn memory_estimate(&self) -> MemoryEstimate {
        let live = self.lists.len() - self.free.len();
        let at = |place: usize| self.lists.get(place)?.as_ref();
        let mut sample = memory::sampled(self.lists.len(), live, at);
        if sample.len() < FEW {
            // Few lists, or places that are nearly all vacant: take the first ones instead.
            sample = self.lists.iter().flatten().take(FEW).collect();
        }
        let held = |listed: &Listed| memory::list::<TokenCount>(listed.tokens.len()) as f64;
        let index = memory::list::<u32>(self.slots.capacity())
            + memory::list::<Option<Listed>>(self.lists.capacity())
            + memory::list::<u32>(self.free.capacity())
            + memory::scaled(sample.into_iter().map(held).collect(), live);
        MemoryEstimate::new(0, index)
    }

    /// How many values have counts, after a check that each list belongs to one of them.
    #[cfg(any(test, debug_assertions))]
    pub(crate) fn check(&self) -> std::result::Result<usize, String> {
        let used = self.slots.iter().filter(|&&slot| slot != VACANT);
        let mut places: Vec<u32> = used
            .clone()
            .filter_map(|slot| slot.checked_sub(LISTED))
            .collect();
        places.sort_unstable();
        let held: Vec<u32> = (0u32..)
            .zip(&self.lists)
            .filter_map(|(place, listed)| listed.as_ref().map(|_| place))
            .collect();
        if places != held || held.len() + self.free.len() != self.lists.len() {
            return Err("lists without a value, or lost places".into());
        }
        Ok(used.count())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn twice(token: u32) -> TokenCount {
        TokenCount {
            token: ValueId(token),
            occurs: Occurrences { words: 2, stems: 0 },
        }
    }

    #[test]
    fn counts_are_set_replaced_and_removed() {
        let mut counts = WordCounts::default();
        counts.set(ValueId(2), 5, vec![twice(9), twice(3)]);
        assert!(!counts.has(ValueId(0)) && counts.has(ValueId(2)));
        assert_eq!(counts.length(ValueId(2)), 5);
        assert_eq!(counts.tokens(ValueId(2)), [twice(3), twice(9)]);
        assert_eq!(counts.occurs(ValueId(2), ValueId(9)), Some(twice(9).occurs));
        assert_eq!(counts.occurs(ValueId(2), ValueId(4)), None);
        counts.set(ValueId(2), 1, Vec::new());
        assert_eq!((counts.length(ValueId(2)), counts.free.len()), (1, 1));
        // The place of the old list is used again, also by a text too long for a slot.
        counts.set(ValueId(0), LISTED + 7, Vec::new());
        assert_eq!(counts.length(ValueId(0)), LISTED + 7);
        assert_eq!((counts.lists.len(), counts.check()), (1, Ok(2)));
        counts.remove(ValueId(0));
        counts.remove(ValueId(0));
        counts.remove(ValueId(7));
        assert_eq!((counts.length(ValueId(0)), counts.check()), (0, Ok(1)));
    }

    #[test]
    fn a_weight_counts_for_words_and_stems_apart() {
        let both = Occurrences { words: 3, stems: 2 };
        assert_eq!(both.weighted(1.0), 5);
        assert_eq!(both.weighted(10.0), 34);
        assert_eq!(both.weighted(f64::INFINITY), u32::MAX);
        assert_eq!(Occurrences::once(b"+run"), Occurrences::STEM);
        assert_eq!(Occurrences::once(b"run"), Occurrences::WORD);
    }

    #[test]
    fn the_estimate_has_the_lists() {
        let mut counts = WordCounts::default();
        for id in 0..2000 {
            let tokens = (0..100).map(twice).collect();
            counts.set(ValueId(id), 200, tokens);
        }
        let real = 2000 * 100 * size_of::<TokenCount>() as u64;
        let estimate = counts.memory_estimate();
        assert_eq!(estimate.data_bytes, 0);
        assert!((real..real * 5 / 4).contains(&estimate.index_bytes));
    }
}
