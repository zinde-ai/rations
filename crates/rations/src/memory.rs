//! How much memory the parts of a collection take, estimated when somebody asks.
//!
//! Nothing is counted on writes. Lists and tables are known from their capacity, trees from their
//! length, and what the entries of a slab hold from a sample of at most [`SAMPLE`] of them.

use std::ops::AddAssign;

use roaring::RoaringBitmap;

use crate::log::allocation;

/// About how much memory a collection takes: see
/// [`Collection::memory_estimate`](crate::collection::Collection::memory_estimate).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryEstimate {
    /// The keys, the values (each stored once per shard) and what finds a record or a value.
    pub data_bytes: u64,
    /// What only searches use: record sets, words, tags and number ranges.
    pub index_bytes: u64,
}

impl MemoryEstimate {
    pub(crate) fn new(data: usize, index: usize) -> Self {
        MemoryEstimate {
            data_bytes: data as u64,
            index_bytes: index as u64,
        }
    }

    /// The same memory, all of it data.
    pub(crate) fn as_data(self) -> Self {
        MemoryEstimate {
            data_bytes: self.data_bytes + self.index_bytes,
            index_bytes: 0,
        }
    }

    /// The same memory, all of it used by searches only.
    pub(crate) fn as_index(self) -> Self {
        MemoryEstimate {
            data_bytes: 0,
            index_bytes: self.data_bytes + self.index_bytes,
        }
    }
}

impl AddAssign for MemoryEstimate {
    fn add_assign(&mut self, other: Self) {
        self.data_bytes += other.data_bytes;
        self.index_bytes += other.index_bytes;
    }
}

/// The most entries of one slab or tree that an estimate reads.
pub(crate) const SAMPLE: usize = 1024;

/// A sample of a slab with fewer entries than this says too little about more than [`SAMPLE`].
pub(crate) const FEW: usize = SAMPLE / 4;

/// The most slots of a slab, or entries of a tree, that an estimate passes to find its sample.
pub(crate) const PASSED: usize = 16 * SAMPLE;

/// The most entries of a sample that are taken for rare ones: see [`scaled`].
const RARE: usize = 2;

/// At most `count` of the positions below `len`, in ascending order: one from each of as many
/// equal parts, at a place that differs from part to part, so that values which repeat at a
/// fixed distance are not all met or all missed.
pub(crate) fn sample(len: usize, count: usize) -> impl Iterator<Item = usize> {
    let parts = len.min(count);
    (0..parts).map(move |part| {
        let start = part * len / parts;
        let end = (part + 1) * len / parts;
        // Multiples of the golden ratio modulo 1 are spread evenly; here in units of 1/65536.
        // They start in the middle: the first position often holds an unusual value.
        let place = (part * 40503 + 0x8000) & 0xffff;
        start + ((place * (end - start)) >> 16)
    })
}

/// At most [`SAMPLE`] of the `live` entries that `at` finds in a slab of `slots`, from all over it.
/// Vacant slots are made up for by looking at more, up to [`PASSED`]; in a slab that is vacant
/// but for a few in a hundred slots the sample is small or empty all the same.
pub(crate) fn sampled<T>(slots: usize, live: usize, at: impl Fn(usize) -> Option<T>) -> Vec<T> {
    let looks = (SAMPLE * slots / live.max(1)).clamp(SAMPLE, PASSED);
    let mut found: Vec<Option<T>> = sample(slots, looks)
        .map(at)
        .filter(Option::is_some)
        .collect();
    let kept = sample(found.len(), SAMPLE);
    kept.filter_map(|i| found.get_mut(i)?.take()).collect()
}

/// The bytes that `all` entries take, from the bytes of each entry of a sample.
///
/// One entry that is far larger than the others would count for as many as the sample is scaled
/// by. So one or two entries are taken for rare if the smallest of them takes more than an eighth
/// of all the others together and more than twice the next one: they count once, and only the
/// others are scaled. Three or more large entries of about the same size are all scaled. So the
/// result can be too low if one or two entries in a thousand are very large.
pub(crate) fn scaled(mut sample: Vec<f64>, all: usize) -> usize {
    let seen = sample.len();
    if seen == 0 {
        return 0;
    }
    sample.sort_unstable_by(|a, b| b.total_cmp(a));
    let sum = |bytes: &[f64]| bytes.iter().sum::<f64>();
    // In a small sample every entry is a large part of the whole.
    let is_rare = |&n: &usize| {
        let (least, others) = (sample[n - 1], &sample[n..]);
        least * 8.0 > sum(others) && least > 2.0 * others[0]
    };
    let rare = (1..=RARE.min(seen / 64)).rev().find(is_rare).unwrap_or(0);
    let (rare, others) = sample.split_at(rare);
    let scale = all.saturating_sub(rare.len()) as f64 / others.len() as f64;
    (sum(rare) + sum(others) * scale) as usize
}

/// Makes room in `list` for `len` items. A list that has to grow takes a `part`th more than it
/// had room for, not twice as much as the list would by itself: with a `part` of 4, at most a fifth
/// of a long list is spare.
pub(crate) fn make_room<T>(list: &mut Vec<T>, len: usize, part: usize) {
    let had = list.capacity();
    if len > had {
        let room = len.max(had + (had / part).max(4));
        list.reserve_exact(room - list.len());
    }
}

/// The memory of a list with room for `capacity` items.
pub(crate) fn list<T>(capacity: usize) -> usize {
    allocation(capacity * size_of::<T>())
}

/// The memory of `len` bytes behind an `Arc`, with its two counters.
pub(crate) fn shared(len: usize) -> usize {
    allocation(2 * size_of::<usize>() + len)
}

/// The memory of a `HashMap` that tells `capacity`, with `T` its key and value. It has a power of
/// two of slots with a control byte each, and fills at most 7 of 8.
pub(crate) fn table<T>(capacity: usize) -> usize {
    let slots = match capacity {
        0 => return 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (capacity * 8 / 7).next_power_of_two(),
    };
    allocation(slots * (size_of::<T>() + 1) + 16)
}

/// The memory of a `BTreeMap` with `len` entries, its nodes three quarters full. A node has room
/// for 11 entries, a pointer and two short numbers, and an inner one for 12 children too.
pub(crate) fn tree<K, V>(len: usize) -> usize {
    const ROOM: usize = 11;
    let leaf = (ROOM * (size_of::<K>() + size_of::<V>()) + 12).next_multiple_of(8);
    if len == 0 {
        return 0;
    }
    if len <= ROOM {
        return allocation(leaf);
    }
    let nodes = (len * 4).div_ceil(3 * ROOM);
    // Every node but the root is one of the 9.25 children of an inner node.
    let inner = (nodes * 4).div_ceil(37);
    let children = (ROOM + 1) * size_of::<usize>();
    nodes.saturating_sub(inner) * allocation(leaf) + inner * allocation(leaf + children)
}

/// The memory of a bitmap, without the bitmap itself: a list of containers, each with a list of
/// ids, a list of runs, or 65,536 bits.
pub(crate) fn bitmap(bitmap: &RoaringBitmap) -> usize {
    /// The size of a container of roaring, which is private.
    const CONTAINER: usize = 40;
    let stats = bitmap.statistics();
    let containers = stats.n_containers as usize;
    if containers == 0 {
        return 0;
    }
    // The statistics take an id of an array for 4 bytes; it has 2.
    let arrays = stats.n_array_containers as usize;
    let array_bytes = stats.n_bytes_array_containers as usize / 2;
    allocation(containers.next_power_of_two().max(4) * CONTAINER)
        + arrays * allocation(array_bytes.checked_div(arrays).unwrap_or(0))
        + stats.n_bytes_run_containers as usize
        + stats.n_bitset_containers as usize * 8192
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sample_is_spread_over_all_positions() {
        assert_eq!(sample(0, SAMPLE).count(), 0);
        assert!(sample(5, SAMPLE).eq(0..5));
        assert!(sample(SAMPLE, SAMPLE).eq(0..SAMPLE));
        for len in [SAMPLE + 1, 12_345, 1_000_000] {
            let all: Vec<usize> = sample(len, SAMPLE).collect();
            assert_eq!(all.len(), SAMPLE);
            assert!(all.windows(2).all(|w| w[0] < w[1]), "{len}");
            assert!(all.last().is_some_and(|&last| last < len));
        }
        // One position in 100 is met about once in 100, although the parts are 12 wide.
        let met = sample(12_500, SAMPLE).filter(|i| i % 100 == 0).count();
        assert!((5..=16).contains(&met), "{met}");
    }

    #[test]
    fn what_holds_nothing_takes_nothing() {
        assert_eq!(list::<u64>(0), 0);
        assert_eq!(table::<u64>(0), 0);
        assert_eq!(tree::<u64, u32>(0), 0);
        assert_eq!(bitmap(&RoaringBitmap::new()), 0);
        assert_eq!(scaled(Vec::new(), 10), 0);
        assert_eq!(scaled(vec![0.0; 1000], 10_000), 0);
    }

    #[test]
    fn a_rare_huge_entry_counts_once() {
        let huge = 1e6;
        // Three small ones stand for ten, and what is all there counts as it is.
        assert_eq!(scaled(vec![10.0, 5.0, 15.0], 10), 100);
        assert_eq!(scaled(vec![huge, 5.0, 15.0], 3), 1_000_020);
        for rare in [1, 2] {
            for at in [0, 500, 1000] {
                let mut sample = vec![20.0; SAMPLE];
                sample[at..at + rare].fill(huge);
                let real = rare * 1_000_000 + (100_000 - rare) * 20;
                assert!(scaled(sample, 100_000).abs_diff(real) <= 1);
            }
        }
        // One that is not huge can at most add an eighth of the others.
        let mut sample = vec![20.0; SAMPLE];
        sample[7] = 2500.0;
        assert!(scaled(sample, 100_000) < 2_000_000 * 9 / 8);
        // Three or more of a thousand are no accident.
        for alike in [3, 5, 9, 10] {
            let mut sample = vec![0.0; 1000];
            sample[300..300 + alike].fill(huge);
            assert_eq!(scaled(sample, 100_000), alike * 100_000_000, "{alike}");
        }
    }

    #[test]
    fn vacant_slots_are_made_up_for() {
        let every = |step: usize| {
            let looks = std::cell::Cell::new(0);
            let live = 1_000_000 / step;
            let found = sampled(1_000_000, live, |i| {
                looks.set(looks.get() + 1);
                i.is_multiple_of(step).then_some(i)
            });
            assert!(found.windows(2).all(|w| w[0] < w[1]));
            assert!(looks.get() <= PASSED);
            found.len()
        };
        assert_eq!(every(1), SAMPLE);
        assert!((900..=SAMPLE).contains(&every(10)), "{}", every(10));
        assert!(every(50) >= FEW, "{}", every(50));
        assert_eq!(sampled(0, 0, Some).len(), 0);
    }

    #[test]
    fn a_bitmap_counts_its_arrays_and_its_bits() {
        let few: RoaringBitmap = (0..100).map(|i| i * 3).collect();
        assert!((160 + 200..=160 + 512).contains(&bitmap(&few)));
        let many: RoaringBitmap = (0..30_000).map(|i| i * 2).collect();
        assert_eq!(bitmap(&many), 160 + 8192);
    }
}
