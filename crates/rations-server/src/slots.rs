//! Slots: a key belongs to one of [`SLOTS`] slots, and a [`SlotTable`] says which partition
//! holds each slot and which pods each partition has.
//!
//! The first table of a cluster of `P` partitions gives slot `s` to partition `s mod P`. For a
//! `P` that divides [`SLOTS`] (1 to 10, 12, 14, 15, 16 and more) that is partition
//! `crc32(key) mod P`, where servers without a table keep the key. For any other `P` keys are
//! elsewhere. Data that was placed for other partitions is refused ([`SlotTable::check_keys`]).

use rations::collection::KeyPosition;
use rations::db::Database;
use rations::log::LogOp;
use rations::suggest::{dictionary_of, SUGGESTIONS};

use crate::reserved::{copy_mark, ALIASES, INDEXES};
use crate::router::RouterError;

/// How many slots there are, and so the most partitions a cluster can have.
pub const SLOTS: u32 = 5040;

/// The version of the first table of a cluster.
pub(crate) const FIRST_VERSION: u64 = 1;

/// The slot of `key`: `crc32(key bytes) mod 5040`.
///
/// ```
/// use rations_server::slots::{slot_of, SLOTS};
///
/// // CRC-32 of "123456789" is 0xCBF43926.
/// assert_eq!(slot_of("123456789"), 0xCBF4_3926 % SLOTS);
/// ```
pub fn slot_of(key: &str) -> u32 {
    crc32fast::hash(key.as_bytes()) % SLOTS
}

/// Slots on their way to a new partition, as the [`SlotTable`] tells every pod.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Split {
    /// The partition that holds the slots.
    pub from: u32,
    /// The partition that gets them, which holds none.
    pub to: u32,
    /// The slots.
    pub slots: Vec<u32>,
}

/// Which partition holds each slot, and the pods of each partition.
///
/// ```
/// use rations_server::slots::{slot_of, SlotTable};
///
/// let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
/// let table = SlotTable::first(pods)?;
/// assert_eq!(table.partitions(), 2);
/// assert_eq!(table.partition_of("lamp"), slot_of("lamp") % 2);
/// # Ok::<(), rations_server::RouterError>(())
/// ```
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotTable {
    version: u64,
    /// The partition of each slot; [`SLOTS`] long.
    slots: Vec<u32>,
    /// The addresses of the pods of each partition.
    pods: Vec<Vec<String>>,
    /// The partitions that hold at least one slot, in order.
    holders: Vec<u32>,
    /// See [`has_moved`](Self::has_moved).
    moved: bool,
    /// See [`split`](Self::split).
    split: Option<Split>,
}

impl SlotTable {
    /// The first table of a cluster with these pods per partition: slot `s` is in partition
    /// `s mod P`. Fails as [`new`](Self::new) does.
    pub fn first(pods: Vec<Vec<String>>) -> Result<Self, RouterError> {
        let partitions = count(&pods)?;
        let slots = (0..SLOTS).map(|slot| slot % partitions).collect();
        Self::new(FIRST_VERSION, slots, pods)
    }

    /// A table from the partition of each slot and the pods of each partition.
    ///
    /// Fails if there is no partition or more than [`SLOTS`], if a partition has no pod, if
    /// `slots` does not name a partition for each slot, or if it names one that does not exist.
    pub fn new(version: u64, slots: Vec<u32>, pods: Vec<Vec<String>>) -> Result<Self, RouterError> {
        let partitions = count(&pods)?;
        if let Some(partition) = pods.iter().position(Vec::is_empty) {
            return Err(RouterError(format!("partition {partition} has no pods")));
        }
        if slots.len() != SLOTS as usize {
            return Err(RouterError(format!(
                "a slot table has {SLOTS} slots, not {}",
                slots.len()
            )));
        }
        if let Some(bad) = slots.iter().find(|&&p| p >= partitions) {
            return Err(RouterError(format!(
                "a slot is in partition {bad}, but there are {partitions} partitions"
            )));
        }
        let mut holders = slots.clone();
        holders.sort_unstable();
        holders.dedup();
        // The first table gives every partition it has a slot.
        let first = u32::try_from(holders.len()).unwrap_or(SLOTS).max(1);
        let first_slots = (0..).zip(&slots).all(|(slot, &p)| p == slot % first);
        Ok(Self {
            version,
            slots,
            pods,
            holders,
            moved: !first_slots,
            split: None,
        })
    }

    /// This table, but of a cluster whose slots have changed owner, wherever they are now.
    pub(crate) fn since_moved(mut self) -> Self {
        self.moved = true;
        self
    }

    /// Whether slots have changed owner since the first table of the cluster. A partition may then
    /// have records of slots that it no longer holds, also if the slots are where a first table of
    /// as many partitions puts them.
    pub(crate) fn has_moved(&self) -> bool {
        self.moved
    }

    /// The version of the table: a table that replaces another has a higher one.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The next version of this table: the same slots, with these pods per partition. There may be
    /// new partitions at the end, which hold no slot. A split goes on. Fails as [`new`](Self::new)
    /// does.
    ///
    /// ```
    /// use rations_server::slots::SlotTable;
    ///
    /// let table = SlotTable::first(vec![vec!["a:1".to_owned()]])?;
    /// let next = table.with_pods(vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]])?;
    /// assert_eq!((next.version(), next.partitions()), (2, 2));
    /// assert_eq!(next.holders(), [0]);
    /// # Ok::<(), rations_server::RouterError>(())
    /// ```
    pub fn with_pods(&self, pods: Vec<Vec<String>>) -> Result<Self, RouterError> {
        let next = self.next(self.slots.clone(), pods)?;
        match &self.split {
            Some(split) => next.splitting(split.clone()),
            None => Ok(next),
        }
    }

    /// The next version of this table, in which the partition `to` holds `slots` and no split is
    /// under way. Fails if one of the slots or the partition does not exist.
    ///
    /// ```
    /// use rations_server::slots::SlotTable;
    ///
    /// let table = SlotTable::first(vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]])?;
    /// let next = table.with_moved(&[0, 2], 1)?;
    /// assert_eq!((next.version(), &next.slots()[..5]), (2, &[1, 1, 1, 1, 0][..]));
    /// # Ok::<(), rations_server::RouterError>(())
    /// ```
    pub fn with_moved(&self, slots: &[u32], to: u32) -> Result<Self, RouterError> {
        let mut all = self.slots.clone();
        for &slot in slots {
            match all.get_mut(slot as usize) {
                Some(partition) => *partition = to,
                None => return Err(RouterError(format!("there is no slot {slot}"))),
            }
        }
        self.next(all, self.pods.clone())
    }

    /// The next version of this table, which tells the pods to do `split`. Fails if one is under
    /// way, if its slots are not all in the partition `from`, if that would keep none, or if `to`
    /// holds some or does not exist.
    ///
    /// ```
    /// use rations_server::slots::{SlotTable, Split};
    ///
    /// let table = SlotTable::first(vec![vec!["a:1".to_owned()]])?;
    /// let table = table.with_pods(vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]])?;
    /// let split = Split { from: 0, to: 1, slots: vec![0, 2] };
    /// let next = table.with_split(split.clone())?;
    /// assert_eq!((next.version(), next.split()), (3, Some(&split)));
    /// // The slots move later.
    /// assert_eq!(next.holders(), [0]);
    /// assert_eq!(next.with_moved(&split.slots, 1)?.split(), None);
    /// # Ok::<(), rations_server::RouterError>(())
    /// ```
    pub fn with_split(&self, split: Split) -> Result<Self, RouterError> {
        if self.split.is_some() {
            return Err(RouterError("another split is under way".into()));
        }
        self.next(self.slots.clone(), self.pods.clone())?
            .splitting(split)
    }

    /// This table, with `split` under way. Fails as [`with_split`](Self::with_split) does.
    pub(crate) fn splitting(mut self, split: Split) -> Result<Self, RouterError> {
        if split.slots.is_empty() || self.has_moved_to(split.from, split.to, &split.slots)? {
            return Err(RouterError("a split without slots to move".into()));
        }
        self.split = Some(split);
        Ok(self)
    }

    /// The split that is under way: until the slots have moved, the pods of the two partitions work
    /// on it, and no other one begins.
    pub fn split(&self) -> Option<&Split> {
        self.split.as_ref()
    }

    /// Whether the partition `to` holds all of `slots`; fails if it can never get them from the
    /// partition `from`.
    pub(crate) fn has_moved_to(
        &self,
        from: u32,
        to: u32,
        slots: &[u32],
    ) -> Result<bool, RouterError> {
        let owner = |slot: u32| self.slots.get(slot as usize).copied();
        if to != from && slots.iter().all(|&slot| owner(slot) == Some(to)) {
            return Ok(true);
        }
        if to == from || to >= self.partitions() || self.is_holder(to) {
            return Err(RouterError(format!(
                "partition {to} cannot get slots: only another one that holds none can"
            )));
        }
        if let Some(slot) = slots.iter().find(|&&slot| owner(slot) != Some(from)) {
            return Err(RouterError(format!(
                "slot {slot} is not in partition {from}"
            )));
        }
        if !self.with_moved(slots, to)?.is_holder(from) {
            return Err(RouterError(format!("partition {from} would keep no slot")));
        }
        Ok(false)
    }

    fn next(&self, slots: Vec<u32>, pods: Vec<Vec<String>>) -> Result<Self, RouterError> {
        let moved = self.moved || slots != self.slots;
        let next = Self::new(self.version.saturating_add(1), slots, pods)?;
        Ok(if moved { next.since_moved() } else { next })
    }

    /// Whether some partition holds no slot, and so may be about to get some.
    pub(crate) fn has_waiting(&self) -> bool {
        self.holders.len() < self.pods.len()
    }

    /// The slots that `partition` does not hold.
    pub(crate) fn foreign_to(&self, partition: u32) -> SlotSet {
        SlotSet(self.slots.iter().map(|&p| p != partition).collect())
    }

    /// The number of partitions, those without a slot included.
    pub fn partitions(&self) -> u32 {
        u32::try_from(self.pods.len()).unwrap_or(u32::MAX)
    }

    /// The partitions that hold at least one slot, in order: the ones that have keys.
    pub fn holders(&self) -> &[u32] {
        &self.holders
    }

    /// How many slots `partition` holds.
    pub(crate) fn slots_of(&self, partition: u32) -> u32 {
        let held = self.slots.iter().filter(|&&p| p == partition).count();
        u32::try_from(held).unwrap_or(SLOTS)
    }

    /// Whether `partition` holds a slot.
    pub(crate) fn is_holder(&self, partition: u32) -> bool {
        self.holders.binary_search(&partition).is_ok()
    }

    /// The partition of each slot.
    pub fn slots(&self) -> &[u32] {
        &self.slots
    }

    /// The addresses of the pods of each partition.
    pub fn pods(&self) -> &[Vec<String>] {
        &self.pods
    }

    /// The partition that holds `key`.
    pub fn partition_of(&self, key: &str) -> u32 {
        // The table has every slot, so the default is never used.
        self.slots
            .get(slot_of(key) as usize)
            .copied()
            .unwrap_or_default()
    }

    /// The partition that holds the record `key` of `collection`; `None` for what every partition
    /// has.
    pub(crate) fn owner(&self, collection: &str, key: &str) -> Option<u32> {
        match collection {
            INDEXES | ALIASES => None,
            SUGGESTIONS => dictionary_of(key).map(|name| self.partition_of(name)),
            _ => Some(self.partition_of(key)),
        }
    }

    /// Fails, saying why, if `database`, loaded from a snapshot for `partition`, holds a key of
    /// another partition: a server without a slot table wrote it, or a cluster of another number
    /// of partitions.
    ///
    /// Reads every key while the slots are where the first table put them (3 to 5% of the time that
    /// loading them took). Once slots have moved, nothing is read: the partition may have records
    /// left that it is still to delete. A partition without a slot may hold any key if its data is
    /// marked as a copy of slots it is to get ([`copy_mark`]); any other data there is refused.
    pub fn check_keys(&self, database: &Database, partition: u32) -> Result<(), RouterError> {
        // A partition that holds every slot has no key of another one.
        if self.moved || self.holders == [partition] || self.is_copy(database, partition) {
            return Ok(());
        }
        for name in database.list_collections() {
            let Ok(collection) = database.collection(&name) else {
                continue;
            };
            for shard in 0..collection.shard_count() {
                let mut from = Some(KeyPosition::default());
                while let Some(at) = from {
                    // The only error is an outdated position, after memory was freed: begin the
                    // shard again. Checking a key twice does no harm.
                    let Ok((keys, next)) = collection.scan_keys(shard, at, 4096) else {
                        from = Some(KeyPosition::default());
                        continue;
                    };
                    for key in &keys {
                        self.check_key(&name, key, partition)?;
                    }
                    from = next;
                }
            }
        }
        Ok(())
    }

    /// As [`check_keys`](Self::check_keys), for a change that `partition` is about to apply from
    /// another pod's log to `database`.
    pub(crate) fn check_change(
        &self,
        database: &Database,
        change: &LogOp,
        partition: u32,
    ) -> Result<(), RouterError> {
        match change {
            // The changes that can add a record.
            LogOp::Put {
                collection, key, ..
            }
            | LogOp::SetFields {
                collection, key, ..
            } if !self.moved && !self.is_copy(database, partition) => {
                self.check_key(collection, key, partition)
            }
            _ => Ok(()),
        }
    }

    /// Whether what `partition` has in `database` is a copy of slots that it does not hold yet.
    fn is_copy(&self, database: &Database, partition: u32) -> bool {
        !self.is_holder(partition) && database.collection(&copy_mark(partition)).is_ok()
    }

    fn check_key(&self, collection: &str, key: &str, partition: u32) -> Result<(), RouterError> {
        // Every partition holds all definitions and aliases, and a suggestion lives with its
        // dictionary, whose own record is checked.
        let owner = self.partition_of(key);
        if owner == partition || [INDEXES, ALIASES, SUGGESTIONS].contains(&collection) {
            return Ok(());
        }
        let holders = self.holders.len();
        // Without a slot table a key was in `crc32(key) mod P`: the same place if `P` divides.
        let why = if (SLOTS as usize).is_multiple_of(holders) {
            format!(
                "the data was placed for another number of partitions than {holders}: it has key \
                 '{key}' of partition {owner} in partition {partition}; keep the snapshots and go \
                 back to the number of partitions that wrote them (and remove the slot table made \
                 for {holders})"
            )
        } else {
            format!(
                "the data is of an older version that placed keys differently, or of another \
                 number of partitions: it has key '{key}' of partition {owner} in partition \
                 {partition} ({holders} partitions do not divide the {SLOTS} slots); keep the \
                 snapshots and go back to the previous version"
            )
        };
        Err(RouterError(format!(
            "{why}, or load the data into a new cluster from its source. If partitions were ever \
             added to the cluster that wrote the data, no number of partitions is right without \
             its slot table, which an S3 store has beside the snapshots, but not volumes or a store \
             that only older versions wrote: there the number from before they were added starts \
             with no error, but without the keys that moved to them; use its slot table, or load \
             the data from its source"
        )))
    }
}

/// A choice of slots, and so of the records that belong to them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SlotSet(Vec<bool>);

impl SlotSet {
    /// The set of `slots`. Fails if there is none, or one that does not exist.
    pub(crate) fn new(slots: &[u32]) -> Result<Self, RouterError> {
        if slots.is_empty() {
            return Err(RouterError("no slots to copy".into()));
        }
        let mut set = vec![false; SLOTS as usize];
        for &slot in slots {
            match set.get_mut(slot as usize) {
                Some(chosen) => *chosen = true,
                None => return Err(RouterError(format!("there is no slot {slot}"))),
            }
        }
        Ok(Self(set))
    }

    /// Whether the record `key` of `collection` belongs to these slots. Every partition has all
    /// index definitions and aliases, and a suggestion goes with its dictionary.
    pub(crate) fn holds(&self, collection: &str, key: &str) -> bool {
        [INDEXES, ALIASES].contains(&collection) || self.places(collection, key)
    }

    /// Whether the record `key` of `collection` is where it is because of one of these slots: as
    /// [`holds`](Self::holds), but not for what every partition has.
    pub(crate) fn places(&self, collection: &str, key: &str) -> bool {
        match collection {
            INDEXES | ALIASES => false,
            SUGGESTIONS => dictionary_of(key).is_some_and(|name| self.has_key(name)),
            _ => self.has_key(key),
        }
    }

    /// Whether the slot of `key` is one of these.
    pub(crate) fn has_key(&self, key: &str) -> bool {
        self.0.get(slot_of(key) as usize).is_some_and(|&held| held)
    }

    /// As [`holds`](Self::holds), for a change; a collection made or dropped belongs to all.
    pub(crate) fn holds_change(&self, change: &LogOp) -> bool {
        change
            .target()
            .is_none_or(|(collection, key)| self.holds(collection, key))
    }
}

/// The pods of each partition from a text like `a:1,b:1;c:1`: partitions separated by `;`, pods
/// by `,`.
pub(crate) fn parse_pods(text: &str) -> Vec<Vec<String>> {
    let pods = |group: &str| {
        let pods = group.split(',').map(str::trim);
        pods.filter(|pod| !pod.is_empty())
            .map(str::to_owned)
            .collect()
    };
    text.split(';').map(pods).collect()
}

/// The text [`parse_pods`] reads.
pub(crate) fn format_pods(pods: &[Vec<String>]) -> String {
    let groups: Vec<String> = pods.iter().map(|group| group.join(",")).collect();
    groups.join(";")
}

/// The number of partitions, or why there cannot be so many.
fn count(pods: &[Vec<String>]) -> Result<u32, RouterError> {
    match u32::try_from(pods.len()) {
        Ok(0) => Err(RouterError("a cluster has at least one partition".into())),
        Ok(partitions) if partitions <= SLOTS => Ok(partitions),
        _ => Err(RouterError(format!(
            "a cluster has at most {SLOTS} partitions, not {}",
            pods.len()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rations::db::Config;
    use rations::schema::Schema;

    fn pods(partitions: u32) -> Vec<Vec<String>> {
        (0..partitions).map(|p| vec![format!("p{p}:1")]).collect()
    }

    #[test]
    fn keys_stay_where_they_were_when_the_partitions_divide_the_slots() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let keys: Vec<String> = (0..100_000)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                format!("{:x}", state >> (state % 40))
            })
            .collect();
        let divisors: Vec<u32> = (1..=SLOTS).filter(|p| SLOTS.is_multiple_of(*p)).collect();
        for p in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 15, 16] {
            assert!(divisors.contains(&p), "{p}");
        }
        for p in divisors {
            let table = SlotTable::first(pods(p)).unwrap();
            for key in &keys {
                let before = crc32fast::hash(key.as_bytes()) % p;
                assert_eq!(table.partition_of(key), before, "{key} of {p}");
            }
        }
    }

    #[test]
    fn a_table_that_does_not_fit_is_refused() {
        let error = |table: Result<SlotTable, RouterError>| table.unwrap_err().0;
        assert!(SlotTable::first(pods(SLOTS)).is_ok());
        assert!(error(SlotTable::first(pods(SLOTS + 1))).contains("at most 5040 partitions"));
        assert!(error(SlotTable::first(vec![])).contains("at least one"));
        assert!(error(SlotTable::first(vec![vec![]])).contains("no pods"));
        assert!(error(SlotTable::new(1, vec![0; 7], pods(1))).contains("not 7"));
        let slots = vec![2; SLOTS as usize];
        assert!(error(SlotTable::new(1, slots, pods(2))).contains("in partition 2"));
    }

    #[test]
    fn a_partition_without_a_slot_is_not_a_holder() {
        let mut slots = vec![2; SLOTS as usize];
        slots[slot_of("lamp") as usize] = 0;
        let table = SlotTable::new(7, slots, pods(3)).unwrap();
        assert_eq!((table.version(), table.partitions()), (7, 3));
        assert_eq!(table.holders(), [0, 2]);
        assert_eq!(table.partition_of("lamp"), 0);
        assert_eq!(table.pods(), pods(3));
    }

    #[test]
    fn a_set_of_slots_holds_its_keys_and_what_every_partition_has() {
        for bad in [&[][..], &[1, SLOTS]] {
            assert!(SlotSet::new(bad).is_err());
        }
        let set = SlotSet::new(&[slot_of("lamp")]).unwrap();
        assert!(set.holds("items", "lamp") && !set.holds("items", "desk"));
        for name in [INDEXES, ALIASES] {
            assert!(set.holds(name, "desk") && !set.places(name, "lamp"));
        }
        assert!(set.places("items", "lamp") && !set.places("items", "desk"));
        let foreign = SlotTable::first(pods(2)).unwrap().foreign_to(1);
        assert!(foreign.0.iter().step_by(2).all(|&f| f) && !foreign.0[1]);
        // The slot of the dictionary, not of the string or of the record's key.
        assert!(set.holds(SUGGESTIONS, "4:lampdesk") && !set.holds(SUGGESTIONS, "4:desklamp"));
        let drop = LogOp::DropCollection {
            name: "desk".into(),
        };
        assert!(set.holds_change(&drop));
    }

    /// A database with one record in the collection `name`.
    fn holding(name: &str, key: &str) -> Database {
        let db = Database::new(Config::default());
        let collection = db.create_collection(name, Schema::new()).unwrap();
        collection.insert(key, &[("f", b"1".as_slice())]).unwrap();
        db
    }

    #[test]
    fn only_a_moved_key_is_refused() {
        // 11 does not divide the slots: this key was in another partition before.
        let table = SlotTable::first(pods(11)).unwrap();
        let key = (0..)
            .map(|i| format!("k{i}"))
            .find(|k| crc32fast::hash(k.as_bytes()) % 11 != table.partition_of(k))
            .unwrap();
        let (old, new) = (
            crc32fast::hash(key.as_bytes()) % 11,
            table.partition_of(&key),
        );
        let db = holding("items", &key);
        let why = table.check_keys(&db, old).unwrap_err().0;
        assert!(why.contains("older version") && why.contains(&key), "{why}");
        // It names the way back, and nothing that would close it.
        assert!(why.contains("go back to the previous version"), "{why}");
        assert!(why.contains("keep the snapshots"), "{why}");
        assert!(!why.contains("delete"), "{why}");
        table.check_keys(&db, new).unwrap();
        // What every partition holds, and suggestions, are not placed by their key.
        for name in [INDEXES, ALIASES, SUGGESTIONS] {
            table.check_keys(&holding(name, &key), old).unwrap();
        }
        // Other addresses, or a new partition without a slot, change nothing.
        let mut more = table.pods().to_vec();
        more[0].push("p0-1:1".to_owned());
        more.push(vec!["p11:1".to_owned()]);
        let grown = table.with_pods(more).unwrap();
        assert_eq!((grown.version(), grown.partitions()), (2, 12));
        let why = grown.check_keys(&db, old).unwrap_err().0;
        assert!(why.contains("(11 partitions"), "{why}");
        grown.check_keys(&db, new).unwrap();
        // The new partition holds no slot: it may only have a copy.
        assert!(grown.check_keys(&db, 11).is_err());
        db.create_collection(&copy_mark(11), Schema::new()).unwrap();
        grown.check_keys(&db, 11).unwrap();
        // The mark says nothing of another partition, nor of one that holds slots.
        assert!(grown.check_keys(&db, old).is_err());
        more = grown.pods().to_vec();
        more.push(vec!["p12:1".to_owned()]);
        let more = grown.with_pods(more).unwrap();
        assert!(more.check_keys(&db, 12).is_err());
        // Slots that have moved since are not the first ones, whatever the version.
        let mut slots = table.slots.clone();
        slots.swap(0, 1);
        for version in [1, 2] {
            let custom = SlotTable::new(version, slots.clone(), pods(11)).unwrap();
            custom.check_keys(&db, old).unwrap();
        }
    }

    /// The odd slots of one partition are where the first table of two puts them. Until the first
    /// partition has deleted their records, its pods load and replicate them all the same.
    #[test]
    fn what_a_hand_over_left_is_not_refused() {
        let one = SlotTable::first(pods(1)).unwrap().with_pods(pods(2));
        let odd: Vec<u32> = (0..SLOTS).filter(|slot| slot % 2 == 1).collect();
        let moved = one.unwrap().with_moved(&odd, 1).unwrap();
        let first = SlotTable::first(pods(2)).unwrap();
        assert_eq!(moved.slots(), first.slots());
        let key = (0..).map(|i| format!("k{i}"));
        let key = key.into_iter().find(|k| first.partition_of(k) == 1);
        let key = key.unwrap();
        let db = holding("items", &key);
        let put = LogOp::SetFields {
            collection: "items".into(),
            key: key.as_str().into(),
            fields: Vec::new(),
        };
        assert!(first.check_keys(&db, 0).is_err() && first.check_change(&db, &put, 0).is_err());
        for table in [&moved, &moved.with_pods(pods(3)).unwrap()] {
            assert!(table.has_moved());
            table.check_keys(&db, 0).unwrap();
            table.check_change(&db, &put, 0).unwrap();
        }
        assert!(!first.has_moved() && !first.with_moved(&odd, 1).unwrap().has_moved());
    }

    /// The pods' addresses change, or a new master makes sure of the table.
    #[test]
    fn a_split_goes_on_when_the_pods_change() {
        let table = SlotTable::first(pods(2)).unwrap().with_pods(pods(3));
        let split = Split {
            from: 1,
            to: 2,
            slots: vec![1, 5],
        };
        let table = table.unwrap().with_split(split.clone()).unwrap();
        let mut moved = pods(4);
        moved[1] = vec!["p1-1:1".to_owned(), "p1-0:1".to_owned()];
        for pods in [pods(3), moved] {
            let next = table.with_pods(pods.clone()).unwrap();
            assert_eq!(next.split(), Some(&split));
            assert!(next.version() > table.version());
            assert_eq!((next.pods(), next.slots()), (&pods[..], table.slots()));
        }
    }

    #[test]
    fn data_placed_by_2_partitions_is_refused_by_a_first_table_of_3() {
        let [two, three] = [2, 3].map(|p| SlotTable::first(pods(p)).unwrap());
        let key = (0..)
            .map(|i| format!("k{i}"))
            .find(|k| two.partition_of(k) == 0 && three.partition_of(k) != 0)
            .unwrap();
        let db = holding("items", &key);
        let why = three.check_keys(&db, 0).unwrap_err().0;
        assert!(why.contains("another number of partitions"), "{why}");
        // The number from before a split is refused by nothing, so the message has to warn.
        assert!(
            why.contains("If partitions were ever added") && why.contains("its slot table"),
            "{why}"
        );
        assert!(
            why.contains(&key) && why.contains("keep the snapshots"),
            "{why}"
        );
        // As a replica gets it from the log of an old master.
        let put = LogOp::SetFields {
            collection: "items".into(),
            key: key.as_str().into(),
            fields: Vec::new(),
        };
        assert!(three.check_change(&db, &put, 0).is_err());
        // A third partition that joined the table of 2 has no slot, so every key stays.
        let grown = two.with_pods(pods(3)).unwrap();
        for table in [&two, &grown] {
            table.check_keys(&db, 0).unwrap();
            table.check_change(&db, &put, 0).unwrap();
        }
        assert!(grown.check_change(&db, &put, 2).is_err());
        db.create_collection(&copy_mark(2), Schema::new()).unwrap();
        grown.check_change(&db, &put, 2).unwrap();
    }
}
