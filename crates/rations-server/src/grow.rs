//! When a cluster needs another partition: [`Grow`], the decision without Kubernetes and without a
//! clock of its own. [`run_controller`](crate::run_controller) feeds it.
//!
//! A partition is a reason to add one when its data stays above a share of what its memory guard
//! allows for a whole time ([`GrowConfig::hold`]). Partitions are added one at a time: nothing is
//! added before the one before has its slots, its split is over and the memory of what moved is free.
//!
//! **A split that did not help.** A partition with one heavy slot stays nearly full after every split,
//! and the new partition gets little. So a split that was watched to its end gets a [`Verdict`] if the
//! old partition was above the threshold at every look since its slots went, and the new one then holds
//! less than half as much. What a pod needs without any records is taken off both first. The verdict
//! raises the threshold of that one partition, until it is seen below the ordinary one or gives slots
//! away. A split that was not watched is not judged, because a wrong verdict could stop the growth.
//!
//! **What threads keep.** The guard counts freed memory that the threads of a master keep for their next
//! allocations (`memory_cached_bytes`), so that counts towards the threshold too. It is still there for
//! some seconds after a split has made room. So a partition that is below the threshold without it when
//! its split is over has to be above for the whole time again, and one that is not gets the next
//! partition at once. Two partitions are compared without it.
//!
//! **Looks that say nothing.** A status that cannot be read, a partition whose guard is unknown, a
//! master that restores, and a status by an older slot table are neither above nor below. A partition
//! only ever gives slots away once it has some, so a status in which it has more again is older. If all
//! are like that for the whole time, the slot table was made anew, and so everything is forgotten.
//!
//! Known limits:
//! - A heavy slot that swings around the threshold adds one partition per swing: each look below it
//!   ends the verdict.
//! - With a verdict at 90% or more the raised threshold is out of reach, because the guard refuses
//!   writes first. Growth then goes on when another partition is about as full, or after a look below
//!   the threshold.
//! - A heavy partition that is more than a tenth above its guard (its limit was lowered) keeps a full
//!   one beside it waiting.
//! - The first look after a start may be of an older slot table. A split that is long over then looks
//!   like one that was watched. A wrong verdict from that ends like any other.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::pb;
use crate::split::{about_fullest, pick, Candidate};

/// A verdict raises the threshold of its partition to the data it had then and one part in so many of
/// `memory_guard_bytes`. A full sync takes less than that for a moment.
const RAISED_BY_PART: u64 = 10;

/// That the last split of a partition did not help it, and what it had left at the end of that.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Verdict {
    /// The slots it had left. With fewer the verdict is over.
    pub slots: u32,
    /// Its data in bytes, without the write log.
    pub data_bytes: u64,
}

/// The partitions that their last split did not help.
pub type Verdicts = BTreeMap<u32, Verdict>;

/// When to add a partition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GrowConfig {
    /// The most partitions there may be.
    pub max_partitions: u32,
    /// A partition is nearly full above this percentage of `memory_guard_bytes`.
    pub threshold_percent: u32,
    /// How long a partition has to be nearly full. If no look told how full it is for more than half
    /// of it, the time starts again.
    pub hold: Duration,
}

impl GrowConfig {
    /// At most `max_partitions`, and the defaults: above 70% for 60 s.
    pub fn new(max_partitions: u32) -> Self {
        Self {
            max_partitions,
            threshold_percent: 70,
            hold: Duration::from_secs(60),
        }
    }

    /// Whether two looks so far apart still count as one time.
    fn joins(&self, earlier: Instant, later: Instant) -> bool {
        later.saturating_duration_since(earlier) <= self.hold / 2
    }

    fn is_above(&self, status: &pb::PartitionStatus, bytes: u64) -> bool {
        u128::from(bytes) * 100
            > u128::from(status.memory_guard_bytes) * u128::from(self.threshold_percent)
    }
}

fn data_bytes(status: &pb::PartitionStatus) -> u64 {
    status
        .memory_used_bytes
        .saturating_sub(status.memory_log_bytes)
}

/// The data without the freed memory that threads keep, which is no reason to split and does not
/// tell how much a partition has beside another one.
fn held_bytes(status: &pb::PartitionStatus) -> u64 {
    data_bytes(status).saturating_sub(status.memory_cached_bytes)
}

/// Whether the look tells how full the partition is. What a master has loaded so far does not.
fn is_known(status: &pb::PartitionStatus) -> bool {
    status.memory_guard_bytes > 0 && !status.restoring
}

/// Whether the look tells how many slots the partition has. That of an older version does not.
fn tells_slots(status: &pb::PartitionStatus) -> bool {
    status.slots > 0 || status.memory_guard_bytes > 0
}

/// Whether nothing moves and nothing is left to delete or to free.
fn rests(status: &pb::PartitionStatus) -> bool {
    status.split.is_none() && !status.cleaning
}

/// What [`Grow::look`] says.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    /// Add one partition, so that there are `partitions`.
    Add {
        /// How many partitions there are to be.
        partitions: u32,
        /// The nearly full partition that is the reason.
        because: u32,
    },
    /// Add nothing, and why. The text stays the same while the reason does.
    Wait(String),
}

/// The slots of each partition, as last known.
type Slots = BTreeMap<u32, u32>;

/// What the looks that told how full a partition is have shown.
#[derive(Clone, Debug)]
struct Seen {
    /// The last of them, and the slots of all partitions then.
    at: Instant,
    slots: Arc<Slots>,
    /// Since when it has been above its threshold; `None`: it is not.
    above_since: Option<Instant>,
    /// The verdict that raised that threshold.
    raised_by: Option<Verdict>,
    /// Its last split, until that is judged.
    split: Option<Watched>,
}

/// A split whose slots are gone. The old partition was never below the threshold since.
#[derive(Clone, Debug)]
struct Watched {
    /// The slots of all partitions at the look before they went.
    before: Arc<Slots>,
    /// The partition that got them; `None` while no look has listed it.
    new: Option<u32>,
}

/// Decides from one look after another whether a partition has to be added. See the module docs.
///
/// ```
/// use std::time::{Duration, Instant};
/// use rations_server::{pb, Decision, Grow, GrowConfig};
///
/// let mut grow = Grow::new(GrowConfig::new(4));
/// let full = pb::PartitionStatus {
///     memory_used_bytes: 90,
///     memory_guard_bytes: 100,
///     slots: 5040,
///     ..Default::default()
/// };
/// let status = pb::ClusterStatusResponse { partitions: vec![full] };
/// let start = Instant::now();
/// for seconds in (0..60).step_by(5) {
///     let now = start + Duration::from_secs(seconds);
///     assert!(matches!(grow.look(now, Some(&status), 1), Decision::Wait(_)));
/// }
/// let decision = grow.look(start + Duration::from_secs(60), Some(&status), 1);
/// assert_eq!(decision, Decision::Add { partitions: 2, because: 0 });
/// ```
#[derive(Clone, Debug)]
pub struct Grow {
    config: GrowConfig,
    slots: Arc<Slots>,
    seen: BTreeMap<u32, Seen>,
    /// The slots with which each partition was last seen at or below the ordinary threshold.
    below: Slots,
    /// The data of each partition at the first look that showed it without slots. `None`: it may have
    /// had copied records by then, so what it needs without any stays unknown.
    empty: BTreeMap<u32, Option<u64>>,
    /// The first and the last look of those by an older slot table, if none since was good.
    outdated: Option<(Instant, Instant)>,
    verdicts: Verdicts,
}

impl Grow {
    /// Has seen nothing yet.
    pub fn new(config: GrowConfig) -> Self {
        Self {
            config,
            slots: Arc::default(),
            seen: BTreeMap::new(),
            below: Slots::new(),
            empty: BTreeMap::new(),
            outdated: None,
            verdicts: Verdicts::new(),
        }
    }

    /// The splits that did not help, which must outlast a restart: see
    /// [`remember`](Self::remember).
    pub fn verdicts(&self) -> &Verdicts {
        &self.verdicts
    }

    /// Goes on with `verdicts`, those of an earlier run or of another controller, instead of its own.
    /// The next look forgets one for a partition that was seen below the threshold with as many slots.
    pub fn remember(&mut self, verdicts: Verdicts) {
        self.verdicts = verdicts;
    }

    /// Whether one of the `wanted` partitions has no slots yet, in a cluster that tells of slots.
    pub(crate) fn awaits_slots(&self, wanted: u32) -> bool {
        let has_slots = |partition| self.slots.get(&partition).is_some_and(|&slots| slots > 0);
        self.slots.values().any(|&slots| slots > 0) && !(0..wanted).all(has_slots)
    }

    /// The partitions that were seen before they had slots, with the bytes that they held then.
    pub(crate) fn empty(&self) -> impl Iterator<Item = (u32, u64)> + '_ {
        let known = |(&partition, &bytes): (&u32, &Option<u64>)| Some((partition, bytes?));
        self.empty.iter().filter_map(known)
    }

    /// Takes one look at the cluster: its `status` at `now`, `None` if it could not be read, and how
    /// many partitions are `wanted`, whether their pods run or not.
    pub fn look(
        &mut self,
        now: Instant,
        status: Option<&pb::ClusterStatusResponse>,
        wanted: u32,
    ) -> Decision {
        let below = &self.below;
        self.verdicts
            .retain(|partition, verdict| below.get(partition) != Some(&verdict.slots));
        let Some(status) = status else {
            return Decision::Wait("the status of the cluster cannot be read".to_owned());
        };
        let partitions = &status.partitions;
        if partitions.iter().any(|p| self.is_outdated(p)) {
            if !self.is_made_anew(now) {
                return Decision::Wait("the status is by an older slot table".to_owned());
            }
            *self = Self::new(self.config);
        }
        self.note_slots(partitions);
        for partition in partitions.iter().filter(|p| is_known(p)) {
            self.see(now, partition, partitions);
        }
        match self.reason(now, partitions, wanted) {
            Ok((partitions, because)) => Decision::Add {
                partitions,
                because,
            },
            Err(why) => Decision::Wait(why),
        }
    }

    /// Whether the partition had fewer slots already, or some and now none.
    fn is_outdated(&self, status: &pb::PartitionStatus) -> bool {
        if !tells_slots(status) {
            return false;
        }
        let known = self.slots.get(&status.partition).copied();
        let judged = self.verdicts.get(&status.partition).map(|v| v.slots);
        let mut had = known.into_iter().chain(judged).filter(|&had| had > 0);
        had.any(|had| status.slots > had || status.slots == 0)
    }

    /// Notes a look by an older slot table. True if there were only such for the whole time.
    fn is_made_anew(&mut self, now: Instant) -> bool {
        let run = self
            .outdated
            .filter(|&(_, last)| self.config.joins(last, now));
        let first = run.map_or(now, |(first, _)| first);
        self.outdated = Some((first, now));
        now.saturating_duration_since(first) >= self.config.hold
    }

    /// Notes the slots of all partitions, and what those need that have none.
    fn note_slots(&mut self, partitions: &[pb::PartitionStatus]) {
        self.note_empty(partitions);
        let slots = Arc::make_mut(&mut self.slots);
        for status in partitions.iter().filter(|p| tells_slots(p)) {
            self.outdated = None;
            slots.insert(status.partition, status.slots);
        }
    }

    /// Notes what the partitions without slots need without any records. A split copies the records
    /// before the slots go, so one that has no slots while a split may be under way is never noted.
    fn note_empty(&mut self, partitions: &[pb::PartitionStatus]) {
        let listed = |number: &u32| partitions.iter().any(|p| p.partition == *number);
        let has_lost = |status: &pb::PartitionStatus| {
            let had = self.slots.get(&status.partition);
            tells_slots(status) && had.is_some_and(|&had| status.slots < had)
        };
        let splits = partitions.iter().any(|p| p.split.is_some() || has_lost(p))
            || !self.slots.keys().all(listed);
        let cleaning = partitions.iter().any(|p| p.cleaning);
        for status in partitions.iter().filter(|p| p.slots == 0) {
            // Without its master nobody tells that a partition is being split. That the new one has
            // none yet is how it starts.
            let mut others = partitions
                .iter()
                .filter(|p| p.partition != status.partition);
            let empty = self.empty.entry(status.partition);
            if splits || others.any(|other| !is_known(other)) {
                empty.or_insert(None);
            } else if is_known(status) && !cleaning {
                empty.or_insert_with(|| Some(held_bytes(status)));
            }
        }
    }

    /// Notes how full a partition is, and judges its last split if that is over. The slots of this
    /// look are noted already.
    fn see(
        &mut self,
        now: Instant,
        status: &pb::PartitionStatus,
        partitions: &[pb::PartitionStatus],
    ) {
        let partition = status.partition;
        let slots_in = |slots: &Slots| slots.get(&partition).copied().unwrap_or(0);
        let above = self.config.is_above(status, data_bytes(status));
        if !above {
            self.below.insert(partition, status.slots);
        }
        let verdict = self.verdicts.get(&partition);
        if !above || verdict.is_some_and(|verdict| status.slots < verdict.slots) {
            self.verdicts.remove(&partition);
        }

        // After a long gap, or once it got slots, it is as if seen for the first time.
        let before = self.seen.remove(&partition).filter(|seen| {
            self.config.joins(seen.at, now) && status.slots <= slots_in(&seen.slots)
        });
        let mut split = None;
        if let Some(seen) = &before {
            split = match status.slots < slots_in(&seen.slots) {
                true => Some(Watched {
                    before: Arc::clone(&seen.slots),
                    new: None,
                }),
                false => seen.split.clone(),
            };
        }
        let split = split
            .filter(|_| above)
            .and_then(|split| self.follow(split, partition));
        let new = split.as_ref().and_then(|split| split.new);
        let new = new.and_then(|new| partitions.iter().find(|p| p.partition == new));
        let ends = new.filter(|new| rests(status) && is_known(new) && rests(new));
        if ends.is_some_and(|new| !self.has_helped(status, new)) {
            let verdict = Verdict {
                slots: status.slots,
                data_bytes: data_bytes(status),
            };
            // Another controller may have judged this split already: its data was saved, and holds.
            self.verdicts.entry(partition).or_insert(verdict);
        }

        let raised_by = self.verdicts.get(&partition).copied();
        let above = above
            && raised_by.is_none_or(|verdict| {
                let more = status.memory_guard_bytes / RAISED_BY_PART;
                data_bytes(status) > verdict.data_bytes.saturating_add(more)
            });
        let same = before.filter(|seen| seen.raised_by == raised_by);
        let since = same.and_then(|seen| seen.above_since).unwrap_or(now);
        // Its slots are gone and that made room: only what threads keep still holds it above.
        let made_room = split.is_some() && !self.config.is_above(status, held_bytes(status));
        let seen = Seen {
            at: now,
            slots: Arc::clone(&self.slots),
            above_since: (above && !made_room).then_some(since),
            raised_by,
            split: split.filter(|_| ends.is_none()),
        };
        self.seen.insert(partition, seen);
    }

    /// Finds the partition that got the slots `old` gave away. `None` if they went elsewhere too, or if
    /// one of the two has given some away since: then the split is not judged.
    fn follow(&self, split: Watched, old: u32) -> Option<Watched> {
        let slots = |slots: &Slots, partition| slots.get(&partition).copied().unwrap_or(0);
        let gone = slots(&split.before, old).checked_sub(slots(&self.slots, old))?;
        if let Some(new) = split.new {
            return (slots(&self.slots, new) == gone).then_some(split);
        }
        let others = self.slots.iter().filter(|&(&other, _)| other != old);
        let mut changed = others.filter(|&(&other, &now)| slots(&split.before, other) != now);
        let new = match (changed.next(), changed.next()) {
            (None, _) => None,
            (Some((&new, &got)), None) if got == gone && slots(&split.before, new) == 0 => {
                Some(new)
            }
            _ => return None,
        };
        Some(Watched { new, ..split })
    }

    /// Whether the new partition of a split holds at least half as much as the old one, which was
    /// above the threshold all the time.
    fn has_helped(&self, old: &pb::PartitionStatus, new: &pb::PartitionStatus) -> bool {
        let empty = self.empty.get(&new.partition).copied().flatten();
        let empty = empty.unwrap_or(0);
        let records = |status| held_bytes(status).saturating_sub(empty);
        records(new).saturating_mul(2) >= records(old)
    }

    /// How many partitions there are to be and the partition that is the reason, or why none is
    /// added.
    fn reason(
        &self,
        now: Instant,
        partitions: &[pb::PartitionStatus],
        wanted: u32,
    ) -> Result<(u32, u32), String> {
        let listed = |number: &u32| partitions.iter().any(|p| p.partition == *number);
        if let Some(missing) = (0..wanted).find(|number| !listed(number)) {
            return Err(format!("waits for partition {missing}"));
        }
        for status in partitions {
            let what = if status.restoring {
                "still loads its data"
            } else if status.memory_guard_bytes == 0 {
                "does not tell when it is full: it has no master, no memory guard, no known \
                 memory limit, or an older version"
            } else if status.slots == 0 {
                "has no slots yet"
            } else if status.split.is_some() {
                "is being split"
            } else if status.cleaning {
                "still deletes what it handed over, or frees memory"
            } else {
                continue;
            };
            return Err(format!("waits: partition {} {what}", status.partition));
        }

        let threshold = self.config.threshold_percent;
        // One slot cannot be split.
        let is_reason = |partition: u32| {
            let since = self.seen.get(&partition).and_then(|seen| seen.above_since);
            self.slots.get(&partition).is_some_and(|&slots| slots > 1)
                && since
                    .is_some_and(|since| now.saturating_duration_since(since) >= self.config.hold)
        };
        let mut reasons = partitions.iter().map(|p| p.partition);
        let Some(because) = reasons.find(|&partition| is_reason(partition)) else {
            return Err(match self.verdicts.keys().next() {
                Some(partition) => format!(
                    "partition {partition} stays above {threshold}% of its memory guard, but its \
                     last split did not help, so another one would not either"
                ),
                None => format!(
                    "no partition has been above {threshold}% of its memory guard for {:?}",
                    self.config.hold
                ),
            });
        };
        let count = u32::try_from(partitions.len()).unwrap_or(u32::MAX);
        let count = count.max(wanted);
        if count >= self.config.max_partitions {
            return Err(format!(
                "partition {because} is nearly full, but there are {count} partitions and the \
                 maximum is {}",
                self.config.max_partitions
            ));
        }
        let candidates: Vec<_> = partitions
            .iter()
            .map(|status| Candidate {
                partition: status.partition,
                slots: status.slots,
                data_bytes: held_bytes(status),
                guard_bytes: status.memory_guard_bytes,
            })
            .collect();
        let in_vain = |next: &u32| self.verdicts.contains_key(next) && !is_reason(*next);
        let Some(next) = pick(&candidates).filter(in_vain) else {
            return Ok((count + 1, because));
        };
        // Once `next` has fewer slots than a reason that is about as full, the split takes that one.
        let mut about = about_fullest(&candidates).into_iter().map(|p| p.partition);
        match about.find(|&partition| is_reason(partition)) {
            Some(because) => Ok((count + 1, because)),
            None => Err(format!(
                "partition {because} is nearly full, but the next split would take partition \
                 {next}, which its last split did not help"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: u64 = 5;

    /// `(slots, percent of the guard)` of a partition at rest.
    fn part((slots, percent): (u32, u64)) -> pb::PartitionStatus {
        pb::PartitionStatus {
            slots,
            // The log does not count.
            memory_used_bytes: percent * 10 + 5000,
            memory_log_bytes: 5000,
            memory_guard_bytes: 1000,
            ..Default::default()
        }
    }

    fn cleaning(of: (u32, u64)) -> pb::PartitionStatus {
        pb::PartitionStatus {
            cleaning: true,
            ..part(of)
        }
    }

    fn splitting(of: (u32, u64)) -> pb::PartitionStatus {
        pb::PartitionStatus {
            split: Some(pb::SplitStatus::default()),
            ..part(of)
        }
    }

    /// The only verdict: partition 0 had these slots and this percentage of the guard.
    fn verdict((slots, percent): (u32, u64)) -> Verdicts {
        let data_bytes = percent * 10;
        Verdicts::from([(0, Verdict { slots, data_bytes })])
    }

    /// A cluster that is looked at every [`EVERY`] seconds.
    struct Looks {
        grow: Grow,
        now: Instant,
        wanted: u32,
    }

    impl Looks {
        fn new(wanted: u32, max: u32) -> Self {
            Self {
                grow: Grow::new(GrowConfig::new(max)),
                now: Instant::now(),
                wanted,
            }
        }

        fn at(&mut self, partitions: &[pb::PartitionStatus]) -> Decision {
            self.now += Duration::from_secs(EVERY);
            let mut partitions = partitions.to_vec();
            for (number, status) in (0..).zip(&mut partitions) {
                status.partition = number;
            }
            let status = pb::ClusterStatusResponse { partitions };
            let decision = self.grow.look(self.now, Some(&status), self.wanted);
            if let Decision::Add { partitions, .. } = decision {
                self.wanted = partitions;
            }
            decision
        }

        /// How many looks it takes until one is added; at most an hour.
        fn until_added(&mut self, partitions: &[pb::PartitionStatus]) -> Option<u64> {
            (1..=3600 / EVERY).find(|_| matches!(self.at(partitions), Decision::Add { .. }))
        }

        #[track_caller]
        fn never(&mut self, partitions: &[pb::PartitionStatus], why: &str) {
            assert_eq!(self.until_added(partitions), None);
            self.waits(partitions, why);
        }

        #[track_caller]
        fn waits(&mut self, partitions: &[pb::PartitionStatus], why: &str) {
            match self.at(partitions) {
                Decision::Wait(said) if said.contains(why) => {}
                other => panic!("{other:?}, not {why}"),
            }
        }

        fn away(&mut self, seconds: u64) {
            let until = self.now + Duration::from_secs(seconds - EVERY);
            while self.now < until {
                self.now += Duration::from_secs(EVERY);
                let decision = self.grow.look(self.now, None, self.wanted);
                assert!(matches!(decision, Decision::Wait(why) if why.contains("read")));
            }
        }

        /// The controller restarts, with what it had saved.
        fn restart(&mut self) {
            let verdicts = self.grow.verdicts().clone();
            self.grow = Grow::new(self.grow.config);
            self.grow.remember(verdicts);
        }
    }

    /// The first look and one every 5 s for 60 s.
    const WHOLE: Option<u64> = Some(1 + 60 / EVERY);

    #[test]
    fn a_partition_above_the_threshold_for_the_whole_time_adds_one() {
        let mut looks = Looks::new(2, 9);
        for _ in 0..12 {
            looks.waits(&[part((2520, 10)), part((2520, 71))], "no partition");
        }
        let add = Decision::Add {
            partitions: 3,
            because: 1,
        };
        assert_eq!(looks.at(&[part((2520, 10)), part((2520, 71))]), add);

        // A dip starts the time again, also one to the threshold itself.
        let mut looks = Looks::new(1, 9);
        for _ in 0..12 {
            looks.waits(&[part((5040, 90))], "no partition");
        }
        looks.waits(&[part((5040, 70))], "no partition");
        assert_eq!(looks.until_added(&[part((5040, 90))]), WHOLE);
    }

    #[test]
    fn waits_for_a_partition_that_the_status_does_not_list() {
        let mut looks = Looks::new(3, 9);
        let full = [part((2520, 90)), part((2520, 90))];
        looks.never(&full, "waits for partition 2");
    }

    #[test]
    fn nothing_is_added_while_a_split_or_its_cleanup_goes_on() {
        let full = part((2520, 90));
        let unknown = pb::PartitionStatus {
            memory_guard_bytes: 0,
            ..full.clone()
        };
        for (other, why) in [
            (splitting((2520, 90)), "partition 1 is being split"),
            (cleaning((2520, 90)), "partition 1 still deletes"),
            (part((0, 0)), "partition 1 has no slots"),
            (unknown, "partition 1 does not tell"),
        ] {
            let mut looks = Looks::new(2, 9);
            looks.never(&[full.clone(), other], why);
            // The time of the other one went on.
            let rest = [full.clone(), part((2520, 10))];
            assert_eq!(looks.until_added(&rest), Some(1), "{why}");
        }
    }

    #[test]
    fn a_long_time_without_a_status_starts_the_times_again() {
        let full = [part((5040, 90))];
        let unknown = [pb::PartitionStatus {
            memory_guard_bytes: 0,
            ..full[0].clone()
        }];
        // 30 s between two good looks still count, 35 s do not.
        for (gap, want) in [(30, Some(1)), (35, WHOLE)] {
            let mut looks = Looks::new(1, 9);
            for _ in 0..12 {
                looks.at(&full);
            }
            looks.away(gap);
            assert_eq!(looks.until_added(&full), want, "{gap} s");

            let mut looks = Looks::new(1, 9);
            for _ in 0..12 {
                looks.at(&full);
            }
            for _ in 0..gap / EVERY - 1 {
                looks.waits(&unknown, "does not tell");
            }
            assert_eq!(
                looks.until_added(&full),
                want,
                "{gap} s without a threshold"
            );
        }
    }

    #[test]
    fn never_more_than_the_maximum() {
        let full = [part((1680, 90)), part((1680, 90)), part((1680, 90))];
        for wanted in [2, 3] {
            let mut looks = Looks::new(wanted, 3);
            looks.never(&full, "the maximum is 3");
        }
        let mut looks = Looks::new(2, 4);
        assert_eq!(looks.until_added(&full), WHOLE);
        assert_eq!(looks.wanted, 4);
        // More is wanted already than there may be.
        let mut looks = Looks::new(3, 2);
        looks.never(&full, "the maximum is 2");
    }

    #[test]
    fn partitions_that_are_all_full_are_relieved_one_after_the_other() {
        let mut looks = Looks::new(2, 9);
        let full = part((2520, 80));
        let both = [full.clone(), full.clone()];
        assert_eq!(looks.until_added(&both), WHOLE);
        looks.never(&both, "waits for partition 2");
        looks.waits(&[full.clone(), full.clone(), part((0, 0))], "no slots");
        looks.waits(
            &[splitting((2520, 80)), full.clone(), part((0, 0))],
            "partition 0 is being split",
        );
        let half = part((1260, 40));
        let first = [cleaning((1260, 60)), full.clone(), half.clone()];
        looks.waits(&first, "partition 0 still deletes");
        // The other one was above it all along.
        let rest = [half.clone(), full.clone(), half.clone()];
        assert_eq!(looks.until_added(&rest), Some(1));
        assert_eq!(looks.wanted, 4);
        looks.waits(
            &[
                half.clone(),
                splitting((2520, 80)),
                half.clone(),
                part((0, 0)),
            ],
            "being split",
        );
        looks.never(
            &[half.clone(), half.clone(), half.clone(), half],
            "no partition",
        );
    }

    /// Partition 0 has given half of its slots away and is still at 90%.
    fn not_helped() -> Looks {
        let mut looks = Looks::new(1, 9);
        assert_eq!(looks.until_added(&[part((5040, 90))]), WHOLE);
        looks.waits(&[splitting((5040, 90)), part((0, 0))], "being split");
        looks.waits(&[cleaning((2520, 90)), part((2520, 1))], "still deletes");
        looks
    }

    #[test]
    fn a_split_that_does_not_help_is_not_repeated() {
        let heavy = part((2520, 90));
        let mut looks = not_helped();
        assert!(looks.grow.verdicts().is_empty(), "it is not over");
        looks.never(&[heavy.clone(), part((2520, 1))], "did not help");
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));
        for _ in 0..2 {
            // Another one is nearly full, but the split would take the heavy one again and again.
            let other = [heavy.clone(), part((2520, 75))];
            looks.never(&other, "the next split would take partition 0");
            looks.restart();
            looks.never(&[heavy.clone(), part((2520, 1))], "did not help");
        }
        // One that is so much fuller is what the split takes.
        let before = looks.grow.clone();
        assert_eq!(
            looks.until_added(&[part((2520, 75)), part((2520, 95))]),
            WHOLE
        );
        looks.wanted = 2;
        looks.grow = before;
        // It counts again once it was seen below.
        looks.waits(&[part((2520, 60)), part((2520, 1))], "no partition");
        assert!(looks.grow.verdicts().is_empty());
        assert_eq!(looks.until_added(&[heavy, part((2520, 1))]), WHOLE);
    }

    #[test]
    fn an_added_partition_is_judged_by_its_own_split() {
        let mut looks = Looks::new(1, 9);
        assert_eq!(looks.until_added(&[part((5040, 90))]), WHOLE);
        looks.at(&[splitting((5040, 90)), part((0, 0))]);
        looks.at(&[cleaning((2520, 60)), part((2520, 90))]);
        let rest = part((2520, 10));
        assert_eq!(
            looks.until_added(&[rest.clone(), part((2520, 90))]),
            Some(1 + 60 / EVERY - 1)
        );
        looks.at(&[rest.clone(), splitting((2520, 90)), part((0, 0))]);
        looks.at(&[rest.clone(), cleaning((1260, 90)), part((1260, 1))]);
        looks.never(&[rest, part((1260, 90)), part((1260, 1))], "did not help");
        assert_eq!(looks.wanted, 3);
    }

    #[test]
    fn a_partition_that_fills_again_after_its_split_adds_one() {
        let mut looks = not_helped();
        for percent in [75, 65, 55] {
            looks.waits(&[cleaning((2520, percent)), part((2520, 40))], "deletes");
        }
        let again = [part((2520, 80)), part((2520, 40))];
        assert_eq!(looks.until_added(&again), WHOLE);
        assert_eq!(looks.wanted, 3);
    }

    /// What a partition at rest shows whose threads keep `cached` percent of the guard.
    fn keeping(of: (u32, u64), cached: u64) -> pb::PartitionStatus {
        pb::PartitionStatus {
            memory_cached_bytes: cached * 10,
            ..part(of)
        }
    }

    #[test]
    fn data_that_still_falls_after_a_split_adds_nothing() {
        // The cleanup is over, and what threads keep falls below the threshold within 15 s.
        let new = part((2520, 40));
        for cleans in [0, 2] {
            let mut looks = Looks::new(1, 9);
            assert_eq!(looks.until_added(&[part((5040, 90))]), WHOLE);
            looks.waits(&[splitting((5040, 90)), part((0, 0))], "being split");
            for _ in 0..cleans {
                looks.waits(&[cleaning((2520, 85)), new.clone()], "deletes");
            }
            for cached in [38, 36, 33] {
                let old = keeping((2520, 40 + cached), cached);
                looks.waits(&[old, new.clone()], "no partition has been above");
            }
            looks.never(
                &[keeping((2520, 65), 25), new.clone()],
                "no partition has been above",
            );
            assert_eq!(looks.wanted, 2);
        }
    }

    #[test]
    fn a_partition_that_its_split_left_full_gets_the_next_one_at_once() {
        for cached in [0, 5] {
            let mut looks = Looks::new(1, 9);
            assert_eq!(looks.until_added(&[part((5040, 95))]), WHOLE);
            looks.waits(&[splitting((5040, 95)), part((0, 0))], "being split");
            let new = part((2520, 75));
            looks.waits(&[cleaning((2520, 85)), new.clone()], "deletes");
            let old = keeping((2520, 80), cached);
            assert_eq!(looks.until_added(&[old, new]), Some(1), "{cached}");
        }
    }

    #[test]
    fn what_threads_keep_counts_as_the_guard_counts_it() {
        // Nothing was split: the guard is near, whatever takes the memory.
        let mut looks = Looks::new(1, 9);
        let full = [keeping((5040, 75), 30)];
        assert_eq!(looks.until_added(&full), WHOLE);
        // After a split too, if it stays.
        let mut looks = Looks::new(1, 9);
        assert_eq!(looks.until_added(&[part((5040, 90))]), WHOLE);
        looks.waits(&[splitting((5040, 90)), part((0, 0))], "being split");
        let after = [keeping((2520, 80), 35), part((2520, 45))];
        looks.waits(&after, "no partition has been above");
        assert_eq!(looks.until_added(&after), WHOLE);
    }

    #[test]
    fn a_split_that_was_not_watched_is_not_judged() {
        let after = [part((2520, 90)), part((2520, 10))];
        // A week between two looks.
        let mut looks = Looks::new(2, 9);
        looks.at(&[part((5040, 90)), part((0, 0))]);
        looks.now += Duration::from_secs(7 * 24 * 3600);
        assert_eq!(looks.until_added(&after), WHOLE);

        // The end was not watched, for a gap or because the controller restarted.
        for restarts in [false, true] {
            let mut looks = not_helped();
            match restarts {
                true => looks.restart(),
                false => looks.away(40),
            }
            looks.waits(&[cleaning((2520, 90)), part((2520, 10))], "deletes");
            assert_eq!(looks.until_added(&after), Some(60 / EVERY), "{restarts}");
        }

        // What was remembered is about the slots it had before.
        let mut looks = Looks::new(2, 9);
        looks.grow.remember(verdict((5040, 90)));
        assert_eq!(looks.until_added(&after), WHOLE);
        assert!(looks.grow.verdicts().is_empty());
    }

    #[test]
    fn one_slot_is_no_reason() {
        let mut looks = Looks::new(2, 9);
        looks.never(&[part((1, 99)), part((5039, 10))], "no partition");
        let mut looks = Looks::new(2, 9);
        assert_eq!(looks.until_added(&[part((2, 99)), part((5038, 10))]), WHOLE);
    }

    /// Its master loads the data, so the little it has says nothing.
    fn restoring(of: (u32, u64)) -> pb::PartitionStatus {
        pb::PartitionStatus {
            restoring: true,
            ..part(of)
        }
    }

    #[test]
    fn nothing_is_added_while_a_master_restores() {
        let mut looks = Looks::new(2, 9);
        let full = part((2520, 90));
        looks.never(&[full.clone(), restoring((2520, 5))], "partition 1");
        // The time of the other one went on.
        assert_eq!(looks.until_added(&[full, part((2520, 10))]), Some(1));
    }

    #[test]
    fn a_master_that_restores_is_not_below_the_threshold() {
        // As without a known threshold: 30 s between two good looks still count, 35 s do not.
        for (gap, want) in [(30, Some(1)), (35, WHOLE)] {
            let mut looks = Looks::new(1, 9);
            for _ in 0..12 {
                looks.at(&[part((5040, 90))]);
            }
            for _ in 0..gap / EVERY - 1 {
                let decision = looks.at(&[restoring((5040, 5))]);
                assert!(matches!(decision, Decision::Wait(_)), "{decision:?}");
            }
            assert_eq!(looks.until_added(&[part((5040, 90))]), want, "{gap} s");
        }
    }

    #[test]
    fn a_split_that_did_not_help_is_remembered_while_the_master_restores() {
        let after = [part((2520, 90)), part((2520, 1))];
        let restores = [restoring((2520, 5)), part((2520, 1))];
        // After the verdict, and before it.
        let mut looks = not_helped();
        looks.at(&after);
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));
        looks.at(&restores);
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));
        looks.never(&after, "did not help");
        // A new controller has only what was saved.
        looks.restart();
        looks.at(&restores);
        looks.never(&after, "did not help");

        let mut looks = not_helped();
        looks.at(&restores);
        looks.never(&after, "did not help");
    }

    /// Writes go on while the old partition deletes what it handed over, so it is above the threshold
    /// again before that is gone. Both halves are full of ordinary records: another partition helps.
    #[test]
    fn a_partition_that_fills_faster_than_it_is_cleaned_still_counts() {
        let mut looks = Looks::new(1, 9);
        assert_eq!(looks.until_added(&[part((5040, 100))]), WHOLE);
        looks.waits(&[splitting((5040, 100)), part((0, 0))], "being split");
        for (old, new) in [(100, 50), (95, 60), (85, 70)] {
            looks.waits(&[cleaning((2520, old)), part((2520, new))], "deletes");
        }
        let both = [part((2520, 80)), part((2520, 80))];
        assert_eq!(looks.until_added(&both), Some(1), "the time went on");
        assert!(looks.grow.verdicts().is_empty());
    }

    /// One look is answered by a pod that does not know yet that the slots have moved.
    #[test]
    fn an_older_slot_table_is_not_taken_for_a_split() {
        let mut looks = not_helped();
        for percent in [65, 45] {
            looks.waits(&[cleaning((2520, percent)), part((2520, 45))], "deletes");
        }
        let again = [part((2520, 80)), part((2520, 60))];
        looks.waits(&again, "no partition");
        looks.at(&[part((5040, 80)), part((0, 60))]);
        assert!(looks.until_added(&again).is_some(), "it never grows again");

        // The first look after a restart is by the older one: what was remembered still holds.
        let mut looks = not_helped();
        let after = [part((2520, 90)), part((2520, 1))];
        looks.at(&after);
        looks.restart();
        looks.waits(&[part((5040, 90)), part((0, 1))], "older slot table");
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));
        looks.never(&after, "did not help");

        // The new partition had slots already, in a look that did not list it since.
        let mut looks = Looks::new(1, 9);
        looks.at(&after);
        looks.at(&after[..1]);
        looks.waits(&[part((2520, 90)), part((0, 1))], "older slot table");
    }

    #[test]
    fn an_older_version_is_not_an_older_slot_table() {
        let mut looks = Looks::new(1, 9);
        for _ in 0..12 {
            looks.at(&[part((5040, 90))]);
        }
        looks.waits(&[pb::PartitionStatus::default()], "does not tell");
        assert_eq!(looks.until_added(&[part((5040, 90))]), Some(1));
    }

    #[test]
    fn a_slot_table_made_anew_is_taken_after_the_whole_time() {
        let anew = [part((5040, 90))];
        let start = || {
            let mut looks = Looks::new(1, 9);
            looks.at(&[part((2520, 90))]);
            looks.grow.remember(verdict((2520, 90)));
            looks
        };
        let mut looks = start();
        for _ in 0..12 {
            looks.waits(&anew, "older slot table");
        }
        // Everything is forgotten, and the time starts with this look.
        looks.waits(&anew, "no partition");
        assert!(looks.grow.verdicts().is_empty());
        assert_eq!(looks.until_added(&anew), Some(60 / EVERY));

        // Two looks that are a week apart are not enough, nor is a run that a good look ends.
        let mut looks = start();
        looks.waits(&anew, "older slot table");
        looks.now += Duration::from_secs(7 * 24 * 3600);
        for _ in 0..12 {
            looks.waits(&anew, "older slot table");
        }
        looks.waits(&[part((2520, 90))], "did not help");
        for _ in 0..12 {
            looks.waits(&anew, "older slot table");
        }
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));
    }

    /// Partition 0 gives half of its slots to partition 1, which had `empty` percent before that and
    /// has some more during the split. It stays at 90%.
    fn split_to_one_that_had(empty: u64) -> Looks {
        let mut looks = Looks::new(2, 2);
        looks.at(&[part((5040, 90)), part((0, empty))]);
        looks.at(&[splitting((5040, 90)), part((0, empty + 30))]);
        looks.at(&[cleaning((2520, 90)), part((2520, empty + 30))]);
        looks
    }

    #[test]
    fn a_split_is_judged_by_what_the_new_partition_holds() {
        for (empty, new, judged) in [
            (0, 44, true),
            (0, 45, false),
            (45, 50, true),
            (45, 80, false),
        ] {
            let mut looks = split_to_one_that_had(empty);
            looks.at(&[part((2520, 90)), part((2520, new))]);
            let got = !looks.grow.verdicts().is_empty();
            assert_eq!(got, judged, "{new}% and {empty}% before");
        }

        // It waits until the new one is known and at rest.
        let unknown = pb::PartitionStatus {
            memory_guard_bytes: 0,
            ..part((2520, 1))
        };
        for new in [cleaning((2520, 1)), restoring((2520, 1)), unknown] {
            let mut looks = split_to_one_that_had(0);
            for _ in 0..20 {
                looks.at(&[part((2520, 90)), new.clone()]);
                assert!(looks.grow.verdicts().is_empty(), "{new:?}");
            }
            looks.at(&[part((2520, 90)), part((2520, 1))]);
            assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)), "{new:?}");
        }

        // The new one gives slots away before.
        let mut looks = split_to_one_that_had(0);
        looks.at(&[cleaning((2520, 90)), part((1260, 1)), part((1260, 1))]);
        looks.at(&[part((2520, 90)), part((1260, 1)), part((1260, 1))]);
        assert!(looks.grow.verdicts().is_empty());

        // Two partitions lose slots between the same two looks.
        let mut looks = Looks::new(2, 2);
        let empty = part((0, 0));
        looks.at(&[
            part((2520, 90)),
            part((2520, 90)),
            empty.clone(),
            empty.clone(),
        ]);
        let low = part((1260, 1));
        looks.at(&[part((1260, 90)), part((1260, 90)), low.clone(), low]);
        assert!(looks.grow.verdicts().is_empty());

        // A look at which the slots are gone does not list the new one yet.
        let mut looks = Looks::new(1, 2);
        looks.at(&[part((5040, 90))]);
        looks.at(&[cleaning((2520, 90))]);
        looks.at(&[part((2520, 90)), part((2520, 1))]);
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));

        // The copy ended without the slots, or the look is odd: what the new one has at 0 slots after
        // a look during the split is copied records, not what it needs without any.
        for third in [part((5040, 90)), cleaning((2520, 90))] {
            let mut looks = Looks::new(1, 2);
            looks.at(&[part((5040, 90))]);
            looks.at(&[splitting((5040, 90)), part((0, 45))]);
            looks.at(&[third.clone(), part((0, 45))]);
            looks.at(&[cleaning((2520, 90)), part((2520, 45))]);
            looks.at(&[part((2520, 90)), part((2520, 60))]);
            assert_eq!(looks.grow.verdicts(), &Verdicts::new(), "{third:?}");
        }

        // A new one starts without a master, and what it needs is noted once it has one.
        let mut looks = Looks::new(1, 2);
        let starts = pb::PartitionStatus {
            memory_guard_bytes: 0,
            ..part((0, 0))
        };
        looks.at(&[part((5040, 90)), starts]);
        looks.at(&[part((5040, 90)), part((0, 45))]);
        looks.at(&[cleaning((2520, 90)), part((2520, 50))]);
        looks.at(&[part((2520, 90)), part((2520, 50))]);
        assert_eq!(looks.grow.verdicts(), &verdict((2520, 90)));
    }

    #[test]
    fn a_verdict_ends_when_the_partition_has_grown() {
        for restarts in [false, true] {
            let mut looks = Looks::new(2, 9);
            looks.at(&[part((5040, 80)), part((0, 0))]);
            looks.at(&[cleaning((2520, 80)), part((2520, 20))]);
            let after = [part((2520, 80)), part((2520, 20))];
            looks.never(&after, "did not help");
            assert_eq!(looks.grow.verdicts(), &verdict((2520, 80)));
            if restarts {
                looks.restart();
            }
            // A tenth of the guard more is not enough, nor is one look.
            looks.never(&[part((2520, 90)), part((2520, 20))], "did not help");
            let grown = [part((2520, 95)), part((2520, 35))];
            looks.waits(&grown, "did not help");
            looks.never(&after, "did not help");
            if restarts {
                // The time starts again.
                looks.waits(&grown, "did not help");
                looks.restart();
            }
            assert_eq!(looks.until_added(&grown), WHOLE, "{restarts}");
        }
        let mut looks = not_helped();
        looks.never(&[part((2520, 90)), part((2520, 1))], "did not help");
    }

    /// Partition 0 has a verdict and stays at 90% whatever it gives away, partition 1 fills to 95% of
    /// ordinary records. Runs the splits for an hour after the last addition, and returns which
    /// partitions they took.
    fn splits_beside_a_heavy_one(heavy: u32, other: u32) -> Vec<u32> {
        let mut looks = Looks::new(2, 50);
        looks.grow.remember(verdict((heavy, 90)));
        let mut parts = vec![(heavy, 90), (other, 95)];
        let mut taken = Vec::new();
        loop {
            let rest: Vec<_> = parts.iter().copied().map(part).collect();
            if looks.until_added(&rest).is_none() {
                return taken;
            }
            let candidates: Vec<_> = (0..)
                .zip(&parts)
                .map(|(partition, &(slots, percent))| Candidate {
                    partition,
                    slots,
                    data_bytes: percent * 10,
                    guard_bytes: 1000,
                })
                .collect();
            let from = pick(&candidates).unwrap();
            taken.push(from);
            let mut during = rest.clone();
            during[from as usize].split = Some(pb::SplitStatus::default());
            during.push(part((0, 0)));
            looks.waits(&during, "being split");
            let (slots, percent) = parts[from as usize];
            let (left, new) = match from {
                0 => (percent, 1),
                _ => (percent / 2, percent / 2),
            };
            parts[from as usize] = (slots - slots / 2, left);
            parts.push((slots / 2, new));
            let mut after: Vec<_> = parts.iter().copied().map(part).collect();
            after[from as usize].cleaning = true;
            looks.waits(&after, "still deletes");
        }
    }

    #[test]
    fn a_full_partition_beside_a_heavy_one_is_relieved() {
        assert_eq!(splits_beside_a_heavy_one(2520, 2520), [0, 1]);
        assert_eq!(splits_beside_a_heavy_one(4480, 560), [0, 0, 0, 0, 1]);
    }

    /// The first look that lists the new partition falls into the copy: the old one tells of the split
    /// by its slot table, whatever the hand-over does.
    #[test]
    fn a_first_look_during_the_copy_takes_no_copied_records_for_the_empty_size() {
        let mut looks = Looks::new(2, 9);
        looks.waits(&[splitting((5040, 90)), part((0, 45))], "being split");
        looks.waits(&[splitting((5040, 90)), part((0, 45))], "being split");
        looks.waits(&[cleaning((2520, 90)), part((2520, 45))], "still deletes");
        // Both halves are full of ordinary records again.
        looks.at(&[part((2520, 90)), part((2520, 60))]);
        assert_eq!(looks.grow.verdicts(), &Verdicts::new());
    }

    /// The first look that lists the new partition falls into the copy, while the old one has no
    /// master: nobody tells that a split is under way, and the new one has records already.
    #[test]
    fn what_a_new_partition_was_sent_is_not_what_it_needs_when_empty() {
        let mut looks = Looks::new(1, 9);
        assert_eq!(looks.until_added(&[part((5040, 100))]), WHOLE);
        let no_master = pb::PartitionStatus {
            memory_guard_bytes: 0,
            ..part((5040, 0))
        };
        looks.waits(&[no_master, part((0, 40))], "partition 0 does not tell");
        looks.waits(&[splitting((5040, 100)), part((0, 45))], "being split");
        looks.waits(&[cleaning((2520, 100)), part((2520, 50))], "still deletes");
        // Both halves are full of ordinary records again.
        looks.at(&[part((2520, 90)), part((2520, 60))]);
        assert_eq!(looks.grow.verdicts(), &Verdicts::new());
    }
}
