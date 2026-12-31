//! A cluster slot by slot: every pod needs some memory without any records, a new partition holds
//! what was copied to it before it has a slot, and heavy slots lie anywhere.

use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;
use crate::grow::Verdict;
use crate::split::{pick, Candidate};

const GUARD: u64 = 10_000;
const SLOTS: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    Nothing,
    NoStatus,
    /// The pod that was asked is a replica of the partition that is being split, and that has no
    /// master now: nobody tells its guard, nor that it is being split.
    SourceAway,
    Restart,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Rest,
    PodsStart(u32),
    Waits(u32),
    Copies { from: usize, looks: u32 },
    Cleans { from: usize, looks: u32 },
}

/// How many looks each phase takes.
#[derive(Clone, Copy, Debug)]
struct Pace {
    pods: u32,
    waits: u32,
    copies: u32,
    cleans: u32,
}

struct Model {
    /// The partition of each slot.
    owner: Vec<usize>,
    light: Vec<u64>,
    heavy: Vec<u64>,
    /// What a pod needs without records.
    base: u64,
    /// Slots that a partition handed over and did not delete yet, or was sent and does not hold yet.
    extra: Vec<u64>,
    phase: Phase,
    pace: Pace,
    now: Instant,
    store: Arc<MemoryPartitionStore>,
    controllers: Vec<Controller>,
    config: GrowConfig,
    /// The most a slot has of ordinary records, and how much is written between two looks.
    target: u64,
    rate: u64,
    /// The partition of each split.
    split: Vec<usize>,
}

impl Model {
    fn new(
        max: u32,
        base: u64,
        heavy: Vec<u64>,
        light: u64,
        pace: Pace,
        controllers: usize,
    ) -> Self {
        let store = Arc::new(MemoryPartitionStore::new(1));
        let config = GrowConfig::new(max);
        let controllers = (0..controllers).map(|_| Self::controller(&store, config));
        Self {
            owner: vec![0; SLOTS],
            light: vec![light; SLOTS],
            heavy,
            base,
            extra: vec![0],
            phase: Phase::Rest,
            pace,
            now: Instant::now(),
            controllers: controllers.collect(),
            store,
            config,
            target: light,
            rate: 0,
            split: Vec::new(),
        }
    }

    fn controller(store: &Arc<MemoryPartitionStore>, config: GrowConfig) -> Controller {
        Controller {
            store: store.clone(),
            grow: Grow::new(config),
            held: Partitions::default(),
            refused: Vec::new(),
            told: BTreeMap::new(),
        }
    }

    fn held(&self) -> Partitions {
        self.store.0.lock().clone()
    }

    fn count(&self) -> usize {
        self.extra.len()
    }

    fn slots(&self, partition: usize) -> Vec<usize> {
        (0..SLOTS).filter(|&s| self.owner[s] == partition).collect()
    }

    fn weight(&self, slot: usize) -> u64 {
        self.light[slot] + self.heavy[slot]
    }

    fn data(&self, partition: usize) -> u64 {
        let own: u64 = self.slots(partition).iter().map(|&s| self.weight(s)).sum();
        self.base + own + self.extra[partition]
    }

    fn all_data(&self) -> Vec<(usize, u64)> {
        (0..self.count())
            .map(|p| (self.slots(p).len(), self.data(p)))
            .collect()
    }

    /// As `lighter_half` of `split.rs`.
    fn half(&self, partition: usize) -> Vec<usize> {
        let mut sorted = self.slots(partition);
        sorted.sort_by_key(|&s| (std::cmp::Reverse(self.weight(s)), s));
        let (mut stays, mut goes, mut half) = (0, 0, Vec::new());
        for pair in sorted.as_chunks::<2>().0 {
            let (kept, given) = match stays <= goes {
                true => (pair[0], pair[1]),
                false => (pair[1], pair[0]),
            };
            stays += self.weight(kept);
            goes += self.weight(given);
            half.push(given);
        }
        half
    }

    fn goes_on(&mut self) {
        let full: Vec<bool> = (0..self.count()).map(|p| self.data(p) >= GUARD).collect();
        for slot in 0..SLOTS {
            if !full[self.owner[slot]] {
                self.light[slot] =
                    (self.light[slot] + self.rate).min(self.target.max(self.light[slot]));
            }
        }
        self.phase = match self.phase {
            Phase::Rest if self.count() < self.held().wanted as usize => {
                Phase::PodsStart(self.pace.pods)
            }
            Phase::Rest => Phase::Rest,
            Phase::PodsStart(0) => {
                self.extra.push(0);
                Phase::Waits(self.pace.waits)
            }
            Phase::Waits(0) => {
                let candidates: Vec<_> = (0..self.count())
                    .map(|p| Candidate {
                        partition: p as u32,
                        slots: self.slots(p).len() as u32,
                        data_bytes: self.data(p),
                        guard_bytes: GUARD,
                    })
                    .filter(|c| c.slots > 0)
                    .collect();
                let from = pick(&candidates).unwrap() as usize;
                self.split.push(from);
                Phase::Copies {
                    from,
                    looks: self.pace.copies,
                }
            }
            Phase::Copies { from, looks: 0 } => {
                let (to, half) = (self.count() - 1, self.half(from));
                self.extra[to] = 0;
                self.extra[from] = half.iter().map(|&s| self.weight(s)).sum();
                for slot in half {
                    self.owner[slot] = to;
                }
                Phase::Cleans {
                    from,
                    looks: self.pace.cleans,
                }
            }
            Phase::Cleans { from, looks: 0 } => {
                self.extra[from] = 0;
                Phase::Rest
            }
            Phase::PodsStart(looks) => Phase::PodsStart(looks - 1),
            Phase::Waits(looks) => Phase::Waits(looks - 1),
            Phase::Copies { from, looks } => Phase::Copies {
                from,
                looks: looks - 1,
            },
            Phase::Cleans { from, looks } => Phase::Cleans {
                from,
                looks: looks - 1,
            },
        };
        if let Phase::Copies { from, .. } = self.phase {
            let to = self.count() - 1;
            self.extra[to] = self.half(from).iter().map(|&s| self.weight(s)).sum();
        }
    }

    fn status(&self, fault: Fault) -> Option<pb::ClusterStatusResponse> {
        if fault == Fault::NoStatus {
            return None;
        }
        let one = |p: usize| {
            let copies = matches!(self.phase, Phase::Copies { from, .. } if from == p);
            let slots = self.slots(p).len() as u32;
            if copies && fault == Fault::SourceAway {
                return pb::PartitionStatus {
                    partition: p as u32,
                    slots,
                    ..Default::default()
                };
            }
            pb::PartitionStatus {
                partition: p as u32,
                slots,
                memory_used_bytes: self.data(p) + 77,
                memory_log_bytes: 77,
                memory_guard_bytes: GUARD,
                split: copies.then(pb::SplitStatus::default),
                cleaning: matches!(self.phase, Phase::Cleans { from, .. } if from == p),
                ..Default::default()
            }
        };
        let partitions = (0..self.count()).map(one).collect();
        Some(pb::ClusterStatusResponse { partitions })
    }

    /// One look 5 s after the last. `true` if a partition was added.
    async fn step(&mut self, who: usize, fault: Fault) -> bool {
        self.now += Duration::from_secs(5);
        self.goes_on();
        let who = who % self.controllers.len();
        if fault == Fault::Restart {
            self.controllers[who] = Self::controller(&self.store, self.config);
        }
        let (rests, before) = (self.phase == Phase::Rest, self.held().wanted);
        let status = (self.now, self.status(fault));
        self.controllers[who].look(async { status }).await;
        let added = self.held().wanted - before;
        assert!(
            added == 0 || (added == 1 && rests),
            "added during {:?}",
            self.phase
        );
        added == 1
    }

    /// Partitions that refuse writes though another split must still be possible: they have no
    /// verdict, or one that leaves room to grow out of.
    fn stuck(&self) -> Vec<usize> {
        let verdicts = self.held().verdicts;
        let may = |p: usize| match verdicts.get(&(p as u32)) {
            None => true,
            Some(Verdict { data_bytes, .. }) => data_bytes + GUARD / 10 < GUARD,
        };
        (0..self.count())
            .filter(|&p| self.data(p) >= GUARD && self.slots(p).len() > 1 && may(p))
            .collect()
    }
}

fn run<T>(test: impl Future<Output = T>) -> T {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_time().build().unwrap().block_on(test)
}

fn pace() -> impl Strategy<Value = Pace> {
    // The new partition is seen without slots before its split.
    (0..4_u32, 1..4_u32, 0..6_u32, 0..6_u32).prop_map(|(pods, waits, copies, cleans)| Pace {
        pods,
        waits,
        copies,
        cleans,
    })
}

/// Up to three heavy slots.
fn heavy() -> impl Strategy<Value = Vec<u64>> {
    prop::collection::vec((0..SLOTS, 1_000..9_500_u64), 1..4).prop_map(|of| {
        let mut heavy = vec![0; SLOTS];
        for (slot, weight) in of {
            heavy[slot] = weight;
        }
        heavy
    })
}

fn fault() -> impl Strategy<Value = Fault> {
    prop_oneof![
        8 => Just(Fault::Nothing),
        1 => Just(Fault::NoStatus),
        1 => Just(Fault::SourceAway),
        1 => Just(Fault::Restart),
    ]
}

/// What the controller asks between two looks while a new partition has no slots; `answered` says
/// whether it gets a status then, `None` that it does not ask.
#[derive(Default)]
struct Glances {
    made: usize,
    answered: Option<bool>,
}

impl Glances {
    /// Those between the look that was just made and the next.
    fn make(&mut self, model: &mut Model) {
        let Some(answered) = self.answered else {
            return;
        };
        let status = model.status(Fault::Nothing).filter(|_| answered);
        for glance in 1..20 {
            let now = model.now + Duration::from_millis(250 * glance);
            for controller in &mut model.controllers {
                if controller.grow.awaits_slots(controller.held.wanted) {
                    controller.glance((now, status.clone()));
                    self.made += 1;
                }
            }
        }
    }
}

const QUICK: Pace = Pace {
    pods: 1,
    waits: 1,
    copies: 2,
    cleans: 2,
};

/// One heavy slot, much memory without records, and a restart at any one look: that costs one more
/// partition at most.
#[test]
fn a_restart_at_any_point_costs_one_partition_at_most() {
    for base in [0, 1_000, 4_500] {
        for restart in 0..60 {
            let mut heavy = vec![0; SLOTS];
            heavy[5] = 9_000 - base;
            let mut model = Model::new(50, base, heavy, 1, QUICK, 1);
            for look in 0..500 {
                let fault = match look == restart {
                    true => Fault::Restart,
                    false => Fault::Nothing,
                };
                run(model.step(0, fault));
            }
            let added = model.count() - 1;
            assert!((1..=2).contains(&added), "{added}, {base}, look {restart}");
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    /// Whatever stays as it is needs no partition after a while.
    #[test]
    fn a_cluster_that_does_not_change_stops_growing(
        heavy in heavy(),
        light in 0..200_u64,
        base in 0..4_500_u64,
        pace in pace(),
        controllers in 1..3_usize,
    ) {
        run(async move {
            let mut model = Model::new(200, base, heavy, light, pace, controllers);
            let mut last = 0;
            for look in 0..4_000 {
                if model.step(look, Fault::Nothing).await {
                    last = look;
                }
            }
            prop_assert!(last < 3_000, "{:?} {:?}", model.split, model.all_data());
            Ok(())
        })?;
    }

    /// No partition refuses writes for good while the maximum has room, but for the known limit of a
    /// verdict near the guard.
    #[test]
    fn no_partition_stays_full_beside_heavy_ones(
        heavy in heavy(),
        light in 0..60_u64,
        target in 100..1_200_u64,
        rate in 1..40_u64,
        base in 0..4_000_u64,
        pace in pace(),
        controllers in 1..3_usize,
    ) {
        run(async move {
            // It starts below the guard: far above it is a known limit.
            let room = GUARD - base - light * SLOTS as u64;
            let all = heavy.iter().sum::<u64>().max(room);
            let heavy = heavy.iter().map(|weight| weight * room / all).collect();
            let mut model = Model::new(40, base, heavy, light, pace, controllers);
            (model.target, model.rate) = (target, rate);
            let mut since = 0;
            for look in 0..3_000 {
                model.step(look, Fault::Nothing).await;
                let stuck = model.stuck();
                if model.phase != Phase::Rest || stuck.is_empty() || model.held().wanted >= 40 {
                    since = look;
                }
                prop_assert!(
                    look - since < 60,
                    "{stuck:?} stay full: {:?}, {:?}, {:?}",
                    model.all_data(), model.held(), model.split
                );
            }
            Ok(())
        })?;
    }

    /// Ordinary records in every slot alike: no split of them is one that did not help.
    #[test]
    fn equal_halves_are_never_a_split_that_did_not_help(
        faults in prop::collection::vec((0..2_usize, fault()), 100..300),
        base in 0..4_000_u64,
        pace in pace(),
    ) {
        run(async move {
            let mut model = Model::new(6, base, vec![0; SLOTS], 80, pace, 2);
            (model.target, model.rate) = (1_000, 5);
            for (who, fault) in faults {
                model.step(who, fault).await;
                let held = model.held().verdicts;
                prop_assert!(held.is_empty(), "{held:?}, {:?}", model.all_data());
            }
            Ok(())
        })?;
    }

    /// One heavy slot costs one partition, and one more for each time that the controller restarts or
    /// is without a status for too long.
    #[test]
    fn a_heavy_slot_costs_no_more_than_what_went_wrong(
        faults in prop::collection::vec(fault(), 300..600),
        base in 0..4_500_u64,
        slot in 0..SLOTS,
        pace in pace(),
    ) {
        run(async move {
            let mut heavy = vec![0; SLOTS];
            heavy[slot] = 9_000 - base;
            let mut model = Model::new(100, base, heavy, 1, pace, 1);
            let (mut excused, mut unknown) = (0, 0);
            for fault in faults {
                model.step(0, fault).await;
                unknown = match fault {
                    Fault::NoStatus | Fault::SourceAway => unknown + 1,
                    _ => 0,
                };
                excused += usize::from(fault == Fault::Restart || unknown == 6);
                let added = model.count() - 1;
                prop_assert!(added <= 1 + excused, "{added}, {excused}, {:?}", model.all_data());
            }
            Ok(())
        })?;
    }

    /// If nothing changes between two looks, asking then changes nothing either, with or without an
    /// answer: partitions are added at the same looks, and the same splits get a verdict.
    #[test]
    fn glances_between_the_looks_do_not_change_the_times(
        heavy in heavy(),
        light in 0..100_u64,
        rate in 0..20_u64,
        base in 0..4_000_u64,
        pace in pace(),
    ) {
        run(async move {
            let mut outcomes = Vec::new();
            let mut made = Vec::new();
            for answered in [None, Some(true), Some(false)] {
                let mut glances = Glances { made: 0, answered };
                let mut model = Model::new(12, base, heavy.clone(), light, pace, 1);
                (model.target, model.rate) = (400, rate);
                let mut outcome = Vec::new();
                for look in 0..600 {
                    let added = model.step(0, Fault::Nothing).await;
                    let held = model.held();
                    if added || outcome.last().is_some_and(|(_, last)| *last != held) {
                        outcome.push((look, held));
                    }
                    glances.make(&mut model);
                }
                made.push(glances.made);
                outcomes.push((outcome, model.split.clone()));
            }
            prop_assert_eq!(made[0], 0);
            prop_assert_eq!(outcomes[0].0.is_empty(), made[1] == 0);
            prop_assert_eq!(&outcomes[0], &outcomes[1]);
            prop_assert_eq!(&outcomes[0], &outcomes[2]);
            Ok(())
        })?;
    }
}
