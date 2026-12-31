//! Random sequences of looks at a model of a cluster, against rules that must always hold.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;
use crate::split::{pick, Candidate};

const GUARD: u64 = 1000;
/// Above this a partition is nearly full.
const NEARLY: u64 = 700;
/// What the one heavy slot takes.
const HEAVY: u64 = 850;

/// What goes wrong at one look.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    Nothing,
    NoStatus,
    /// The master of this partition does not tell its guard.
    Unknown(usize),
    /// The pod that was asked is of an older version.
    OldVersion,
    /// The pod that was asked still has the slot table of before the last change.
    OldTable,
    /// The status leaves out this partition.
    Missing(usize),
    ReadFails,
    ReplaceFails,
    /// The store writes, but the answer does not arrive.
    AnswerLost,
    /// The controller starts anew before it looks.
    Restart,
    /// It does so between the write and the next look, without having heard the answer.
    DiesAfterWrite,
}

#[derive(Clone, Copy, Debug)]
struct Step {
    /// Which of the controllers looks.
    who: usize,
    fault: Fault,
    /// Since the last look.
    seconds: u64,
    /// How full the partitions become.
    fill: u64,
}

fn fault(with_old_table: bool) -> impl Strategy<Value = Fault> {
    prop_oneof![
        12 => Just(Fault::Nothing),
        1 => Just(Fault::NoStatus),
        1 => (0..4_usize).prop_map(Fault::Unknown),
        1 => Just(Fault::OldVersion),
        1 => Just(if with_old_table { Fault::OldTable } else { Fault::Nothing }),
        1 => (0..4_usize).prop_map(Fault::Missing),
        1 => Just(Fault::ReadFails),
        1 => Just(Fault::ReplaceFails),
        1 => Just(Fault::AnswerLost),
        1 => Just(Fault::Restart),
        1 => Just(Fault::DiesAfterWrite),
    ]
}

fn steps(with_old_table: bool) -> impl Strategy<Value = Vec<Step>> {
    let seconds = prop_oneof![
        20 => Just(5_u64),
        3 => 0..30_u64,
        1 => 31..70_u64,
        1 => Just(7 * 24 * 3600_u64),
    ];
    // Full for most of the time, or nothing would ever be added.
    let fill = prop_oneof![6 => 750..1100_u64, 1 => 0..750_u64];
    let step = (0..2_usize, fault(with_old_table), seconds, fill);
    let step = step.prop_map(|(who, fault, seconds, fill)| Step {
        who,
        fault,
        seconds,
        fill,
    });
    prop::collection::vec(step, 1..250)
}

/// A store that fails as it is told.
struct Faulty {
    held: MemoryPartitionStore,
    fault: Mutex<Fault>,
}

impl Faulty {
    fn error() -> PartitionStoreError {
        PartitionStoreError("lost".to_owned())
    }
}

#[tonic::async_trait]
impl PartitionStore for Faulty {
    async fn read(&self) -> Result<Partitions, PartitionStoreError> {
        let fault = *self.fault.lock();
        match fault {
            Fault::ReadFails => Err(Self::error()),
            _ => self.held.read().await,
        }
    }

    async fn replace(
        &self,
        read: &Partitions,
        next: &Partitions,
    ) -> Result<bool, PartitionStoreError> {
        let fault = *self.fault.lock();
        if fault == Fault::ReplaceFails {
            return Err(Self::error());
        }
        let written = self.held.replace(read, next).await?;
        match fault {
            Fault::AnswerLost | Fault::DiesAfterWrite => Err(Self::error()),
            _ => Ok(written),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Part {
    slots: u32,
    light: u64,
    heavy: u64,
    /// Of slots that it handed over.
    left: u64,
}

impl Part {
    fn data(&self) -> u64 {
        self.light + self.heavy + self.left
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Work {
    Rest,
    Split { from: usize, looks: u32 },
    Clean { from: usize, looks: u32 },
}

/// A cluster with its store and two controllers.
struct Model {
    parts: Vec<Part>,
    /// The slots by the table before the present one.
    old_table: Vec<u32>,
    work: Work,
    /// How many looks a split, its cleanup and the start of a pod take.
    slow: u32,
    pods_start: u32,
    now: Instant,
    store: Arc<Faulty>,
    controllers: Vec<Controller>,
    config: GrowConfig,
    /// How often the number was raised.
    added: AtomicU32,
}

impl Model {
    fn new(max: u32, slow: u32, controllers: usize, heavy: u64) -> Self {
        let store = Arc::new(Faulty {
            held: MemoryPartitionStore::new(1),
            fault: Mutex::new(Fault::Nothing),
        });
        let config = GrowConfig::new(max);
        let first = Part {
            slots: 5040,
            heavy,
            ..Part::default()
        };
        let controllers = (0..controllers).map(|_| Self::controller(&store, config));
        Self {
            parts: vec![first],
            old_table: vec![5040],
            work: Work::Rest,
            slow,
            pods_start: 0,
            now: Instant::now(),
            controllers: controllers.collect(),
            store,
            config,
            added: AtomicU32::new(0),
        }
    }

    fn controller(store: &Arc<Faulty>, config: GrowConfig) -> Controller {
        Controller {
            store: store.clone(),
            grow: Grow::new(config),
            held: Partitions::default(),
            refused: Vec::new(),
            told: BTreeMap::new(),
        }
    }

    fn held(&self) -> Partitions {
        self.store.held.0.lock().clone()
    }

    fn table(&self) -> Vec<u32> {
        self.parts.iter().map(|p| p.slots).collect()
    }

    fn at_rest(&self) -> bool {
        self.work == Work::Rest
            && self.parts.len() == self.held().wanted as usize
            && self.parts.iter().all(|p| p.slots > 0)
    }

    /// The pods and `run_splits` go on, and the users write.
    fn goes_on(&mut self, fill: u64) {
        if self.parts.len() < self.held().wanted as usize {
            self.pods_start += 1;
            if self.pods_start > self.slow {
                self.pods_start = 0;
                self.old_table = self.table();
                self.parts.push(Part::default());
            }
        }
        match self.work {
            Work::Rest => {
                let waits = self.parts.iter().any(|p| p.slots == 0);
                let candidates: Vec<_> = (0..)
                    .zip(&self.parts)
                    .map(|(partition, p)| Candidate {
                        partition,
                        slots: p.slots,
                        data_bytes: p.data(),
                        guard_bytes: GUARD,
                    })
                    .collect();
                if let Some(from) = pick(&candidates).filter(|_| waits) {
                    self.work = Work::Split {
                        from: from as usize,
                        looks: self.slow,
                    };
                }
            }
            Work::Split { from, looks: 0 } => {
                self.old_table = self.table();
                let to = self.parts.iter().position(|p| p.slots == 0).unwrap();
                let (slots, light) = (self.parts[from].slots / 2, self.parts[from].light / 2);
                self.parts[from].slots -= slots;
                self.parts[from].light -= light;
                self.parts[from].left = light;
                self.parts[to].slots = slots;
                self.parts[to].light = light;
                self.work = Work::Clean {
                    from,
                    looks: self.slow,
                };
            }
            Work::Clean { from, looks: 0 } => {
                self.parts[from].left = 0;
                self.work = Work::Rest;
            }
            Work::Split { ref mut looks, .. } | Work::Clean { ref mut looks, .. } => *looks -= 1,
        }
        for part in self.parts.iter_mut().filter(|p| p.slots > 0) {
            // Deletes at once and writes slowly, also while one is cleaned up.
            part.light = (part.light + 60).min(fill.saturating_sub(part.heavy));
        }
    }

    fn status(&self, fault: Fault) -> Option<pb::ClusterStatusResponse> {
        if fault == Fault::NoStatus {
            return None;
        }
        let table = match fault {
            Fault::OldTable => self.old_table.clone(),
            _ => self.table(),
        };
        let parts = (0_usize..).zip(self.parts.iter().zip(table));
        let status = parts.map(|(number, (part, slots))| {
            let split = matches!(self.work, Work::Split { from, .. } if from == number);
            let cleaning = matches!(self.work, Work::Clean { from, .. } if from == number);
            let full = pb::PartitionStatus {
                partition: number as u32,
                slots,
                memory_used_bytes: part.data() + 77,
                memory_log_bytes: 77,
                memory_guard_bytes: GUARD,
                split: split.then(pb::SplitStatus::default),
                cleaning,
                ..Default::default()
            };
            match fault {
                Fault::OldVersion => pb::PartitionStatus {
                    slots: 0,
                    memory_guard_bytes: 0,
                    split: None,
                    cleaning: false,
                    ..full
                },
                Fault::Unknown(p) if p == number => pb::PartitionStatus {
                    memory_guard_bytes: 0,
                    split: None,
                    cleaning: false,
                    ..full
                },
                _ => full,
            }
        });
        let partitions = status
            .filter(|s| fault != Fault::Missing(s.partition as usize))
            .collect();
        Some(pb::ClusterStatusResponse { partitions })
    }

    /// Takes one step and checks what must hold after each.
    async fn step(&mut self, step: Step) -> Result<String, TestCaseError> {
        self.now += Duration::from_secs(step.seconds);
        self.goes_on(step.fill);
        let who = step.who % self.controllers.len();
        if step.fault == Fault::Restart {
            self.controllers[who] = Self::controller(&self.store, self.config);
        }
        let (rests, before) = (self.at_rest(), self.held());
        *self.store.fault.lock() = step.fault;
        let status = (self.now, self.status(step.fault));
        let says = self.controllers[who].look(async { status }).await;
        *self.store.fault.lock() = Fault::Nothing;
        if step.fault == Fault::DiesAfterWrite {
            self.controllers[who] = Self::controller(&self.store, self.config);
        }
        let after = self.held();
        prop_assert!(after.wanted <= self.config.max_partitions, "{after:?}");
        if after.wanted != before.wanted {
            prop_assert_eq!(after.wanted, before.wanted + 1);
            prop_assert!(rests, "added while {:?}, {:?}", self.work, self.parts);
            self.added.fetch_add(1, Ordering::Relaxed);
        }
        Ok(says)
    }

    /// Nothing goes wrong any more, and one controller looks.
    async fn calm(&mut self, looks: u32, fill: u64) -> Result<String, TestCaseError> {
        let mut says = String::new();
        for _ in 0..looks {
            let step = Step {
                who: 0,
                fault: Fault::Nothing,
                seconds: 5,
                fill,
            };
            says = self.step(step).await?;
        }
        Ok(says)
    }
}

fn run(test: impl Future<Output = Result<(), TestCaseError>>) -> Result<(), TestCaseError> {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_time().build().unwrap().block_on(test)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

    /// Never above the maximum, never two additions without a finished split between them (both are
    /// checked at every step), and in the end a cluster that fills up again and again grows.
    #[test]
    fn whatever_went_wrong_a_full_cluster_grows_one_by_one_to_the_maximum(
        steps in steps(true),
        max in 1..7_u32,
        slow in 0..8_u32,
    ) {
        run(async move {
            let mut model = Model::new(max, slow, 2, 0);
            for step in steps {
                model.step(step).await?;
            }
            // Whatever is under way ends, and every partition is seen below.
            model.calm(4 * (slow + 2), 300).await?;
            let says = model.calm(max * (60 / 5 + 2 + 20 + 4 * (slow + 2)), 900).await?;
            prop_assert_eq!(model.held().wanted, max, "{}: {:?}", says, model.parts);
            Ok(())
        })?;
    }

    /// One heavy slot: each split that no controller could judge may cost one more, no other.
    #[test]
    fn a_heavy_slot_never_causes_a_series(steps in steps(true), slow in 0..8_u32) {
        run(async move {
            let mut model = Model::new(50, slow, 2, HEAVY);
            // The splits after which something kept a controller from watching to the end.
            let mut excused = std::collections::BTreeSet::new();
            let mut gaps = [0; 2];
            // Whether each controller died since its last good look. If the slots go meanwhile, it sees
            // them for the first time after that, so the split was not watched.
            let mut died = [false; 2];
            for step in steps {
                // Only the heavy slot counts: the others never fill a partition.
                let step = Step { fill: HEAVY + 40, ..step };
                for part in model.parts.iter_mut().skip(1) {
                    part.light = part.light.min(100);
                }
                let who = step.who;
                gaps.iter_mut().for_each(|gap| *gap += step.seconds);
                model.step(step).await?;
                let restarts = matches!(step.fault, Fault::Restart | Fault::DiesAfterWrite);
                let slots = model.parts[0].slots;
                let unjudged = slots < 5040 && !model.held().verdicts.contains_key(&0);
                if unjudged && (restarts || died[who] || gaps[who] > 30) {
                    excused.insert(slots);
                }
                let store = [Fault::ReplaceFails, Fault::AnswerLost, Fault::ReadFails];
                if restarts || step.fault == Fault::Nothing || store.contains(&step.fault) {
                    gaps[who] = 0;
                    died[who] = false;
                }
                died[who] |= step.fault == Fault::DiesAfterWrite;
                let added = model.added.load(Ordering::Relaxed) as usize;
                prop_assert!(
                    added <= 1 + excused.len(),
                    "{added} additions, {excused:?}, {:?}",
                    model.parts
                );
            }
            Ok(())
        })?;
    }

    /// A partition that was seen below the threshold after its split is not kept from counting.
    #[test]
    fn a_split_that_was_seen_to_help_gets_no_verdict(
        steps in steps(false),
        slow in 0..8_u32,
        // The smaller one lets a partition fall below the threshold and rise again.
        heavy in prop_oneof![Just(0), Just(500), Just(HEAVY)],
    ) {
        run(async move {
            let mut model = Model::new(7, slow, 1, heavy);
            let mut helped = std::collections::BTreeMap::new();
            for step in steps {
                // The store works; see `controller::tests` for what is lost if it does not.
                let store = [Fault::ReadFails, Fault::ReplaceFails, Fault::AnswerLost];
                let step = match store.contains(&step.fault) {
                    true => Step { fault: Fault::Nothing, ..step },
                    false => step,
                };
                model.step(step).await?;
                let blind = [Fault::NoStatus, Fault::OldVersion, Fault::DiesAfterWrite];
                for (number, part) in (0_u32..).zip(&model.parts) {
                    let hidden = [
                        Fault::Unknown(number as usize),
                        Fault::Missing(number as usize),
                    ];
                    let seen = !blind.contains(&step.fault) && !hidden.contains(&step.fault);
                    if seen && part.data() <= NEARLY {
                        helped.insert(number, part.slots);
                    }
                }
                for (partition, verdict) in model.held().verdicts {
                    prop_assert_ne!(helped.get(&partition), Some(&verdict.slots), "{:?}", model.parts);
                }
            }
            Ok(())
        })?;
    }

    /// Records that divide never stop the growth, however fast they fill the partitions again.
    #[test]
    fn without_a_heavy_slot_no_split_gets_a_verdict(steps in steps(true), slow in 0..8_u32) {
        run(async move {
            let mut model = Model::new(7, slow, 2, 0);
            // A known limit: the first look after a start may be of an older slot table.
            let mut started = [true; 2];
            for mut step in steps {
                if step.fault == Fault::Restart {
                    started[step.who] = true;
                }
                if step.fault == Fault::OldTable && started[step.who] {
                    step.fault = Fault::Nothing;
                }
                model.step(step).await?;
                match step.fault {
                    Fault::Nothing => started[step.who] = false,
                    Fault::DiesAfterWrite => started[step.who] = true,
                    _ => {}
                }
                let verdicts = model.held().verdicts;
                prop_assert!(verdicts.is_empty(), "{verdicts:?}, {:?}", model.parts);
            }
            Ok(())
        })?;
    }
}
