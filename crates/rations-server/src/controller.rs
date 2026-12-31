//! Lets a cluster grow by itself: [`run_controller`] asks for the `ClusterStatus` every few seconds,
//! and when [`Grow`] says so it raises the number of partitions in a [`PartitionStore`]. Whoever
//! implements that creates the pods; the split of [`run_splits`](crate::run_splits) fills them.
//!
//! The store also keeps which splits did not help. That and the number are replaced together, only on
//! top of what was read. So of two controllers one adds a partition, and none is added while what has
//! to outlast a restart is not saved.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use parking_lot::Mutex;
use tonic::transport::Endpoint;

use crate::grow::{Decision, Grow, GrowConfig, Verdicts};
use crate::kube_partitions::KubePartitionStore;
use crate::pb::{self, admin_client::AdminClient};

/// The longest wait between two looks; shorter if [`GrowConfig::hold`] is short.
const EVERY: Duration = Duration::from_secs(5);
/// The shortest.
const EVERY_MIN: Duration = Duration::from_millis(50);
/// The wait while a new partition has no slots. Its split may begin less than a second after its pods
/// answer, and only before that can be seen what they need without any records.
const EVERY_SOON: Duration = Duration::from_millis(250);
/// How long the cluster or the store has to answer.
const ANSWER: Duration = Duration::from_secs(10);

/// Settings of the `rations-controller` binary, which the Helm chart starts with `autoGrow.enabled`.
///
/// ```
/// use clap::Parser;
/// use rations_server::controller::{ControllerCommand, ControllerConfig};
///
/// let run = ControllerConfig::parse_from(["rations-controller", "--max-partitions", "8"]);
/// assert_eq!((run.max_partitions, run.for_seconds), (Some(8), 60));
/// let remove = ControllerConfig::parse_from(["rations-controller", "remove-added"]);
/// assert_eq!(remove.command, Some(ControllerCommand::RemoveAdded));
/// ```
#[derive(Clone, Debug, Parser)]
#[command(
    name = "rations-controller",
    version,
    about = "adds partitions to a rations cluster that is nearly full",
    // The text above is for rustdoc.
    long_about = None,
    subcommand_negates_reqs = true
)]
pub struct ControllerConfig {
    /// What the names of the release's objects begin with, as in `<name>-p0`.
    #[arg(long, global = true, default_value = "rations")]
    pub name: String,

    /// The Helm release, so that Helm can take over an added partition; `--name` if not set.
    #[arg(long, global = true)]
    pub release: Option<String>,

    /// Namespace of the release; the pod's own if not set.
    #[arg(long, global = true)]
    pub namespace: Option<String>,

    /// Where the status of the cluster is asked for; `http://<name>:50051`, the client Service, if
    /// not set.
    #[arg(long)]
    pub endpoint: Option<String>,

    /// The most partitions there may be.
    #[arg(long, required = true, value_parser = clap::value_parser!(u32).range(1..=5040))]
    pub max_partitions: Option<u32>,

    /// Percent of its memory guard's threshold above which a partition is nearly full.
    #[arg(long, default_value_t = 70, value_parser = clap::value_parser!(u32).range(1..=100))]
    pub threshold_percent: u32,

    /// Seconds for which a partition has to be nearly full before one is added.
    #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
    pub for_seconds: u64,

    /// What to do instead of watching the cluster.
    #[command(subcommand)]
    pub command: Option<ControllerCommand>,
}

/// What `rations-controller` does besides watching the cluster.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Subcommand)]
pub enum ControllerCommand {
    /// Delete the added partitions, after `helm uninstall`. Does nothing while the cluster runs.
    RemoveAdded,
}

impl ControllerConfig {
    /// Does what the flags say: adds partitions for as long as it is polled, or removes the added
    /// ones.
    pub async fn run(&self) -> Result<(), Box<dyn std::error::Error>> {
        let client = kube::Client::try_default().await?;
        let namespace = self.namespace.clone();
        let namespace = namespace.unwrap_or_else(|| client.default_namespace().to_owned());
        let release = self.release.as_ref().unwrap_or(&self.name);
        let store = KubePartitionStore::new(client, &namespace, &self.name, release);
        let pods = self.endpoint.clone();
        let pods = pods.unwrap_or_else(|| format!("http://{}:50051", self.name));
        let pods = Endpoint::from_shared(pods)?;
        let of = pods.clone();
        let store = store.with_status(move || {
            let pods = of.clone();
            async move { status(&pods).await.1 }
        });
        if self.command == Some(ControllerCommand::RemoveAdded) {
            eprintln!("rations-controller: {}", store.remove_added().await?);
            return Ok(());
        }
        let config = GrowConfig {
            max_partitions: self.max_partitions.ok_or("--max-partitions is missing")?,
            threshold_percent: self.threshold_percent,
            hold: Duration::from_secs(self.for_seconds),
        };
        eprintln!(
            "rations-controller: watches {} for partitions above {}% of their memory guard, up to {}",
            self.name, config.threshold_percent, config.max_partitions
        );
        run_controller(pods, Arc::new(store), config).await;
        Ok(())
    }
}

/// The store could not be read or written.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PartitionStoreError(pub String);

impl fmt::Display for PartitionStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "partitions: {}", self.0)
    }
}

impl std::error::Error for PartitionStoreError {}

/// What a [`PartitionStore`] holds.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Partitions {
    /// How many partitions there are to be, whether their pods run or not.
    pub wanted: u32,
    /// The splits that did not help ([`Grow::verdicts`]).
    pub verdicts: Verdicts,
}

/// Keeps how many partitions a cluster is to have, and creates what is missing.
/// [`KubePartitionStore`] does so in Kubernetes.
#[tonic::async_trait]
pub trait PartitionStore: Send + Sync + 'static {
    /// What it holds now.
    async fn read(&self) -> Result<Partitions, PartitionStoreError>;

    /// Writes `next`, all of it or nothing, if the store still holds `read`; `false` if it does not:
    /// another controller was faster. After an error `next` may have been written or not.
    async fn replace(
        &self,
        read: &Partitions,
        next: &Partitions,
    ) -> Result<bool, PartitionStoreError>;

    /// Creates what is missing of the partitions that it holds and changes what is out of date, also
    /// what a controller that died left undone. Asked at every look, with no time limit, because it may
    /// have much to do: it must end by itself. A store that creates nothing has nothing to do.
    ///
    /// Returns the changes that were refused or have to wait, as what and why. They do not stop the cluster from
    /// growing, as an error does: the partitions are all there.
    async fn complete(&self) -> Result<Vec<String>, PartitionStoreError> {
        Ok(Vec::new())
    }
}

/// A store in memory, for the controllers of one process. It creates no pods.
///
/// ```
/// use rations_server::{MemoryPartitionStore, PartitionStore, Partitions};
///
/// # tokio::runtime::Builder::new_current_thread().build()?.block_on(async {
/// let store = MemoryPartitionStore::new(2);
/// let read = store.read().await?;
/// let next = Partitions { wanted: 3, ..read.clone() };
/// assert!(store.replace(&read, &next).await?);
/// // Whoever still thinks that there are to be 2 changes nothing.
/// assert!(!store.replace(&read, &next).await?);
/// assert_eq!(store.read().await?.wanted, 3);
/// # Ok::<(), rations_server::PartitionStoreError>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct MemoryPartitionStore(Mutex<Partitions>);

impl MemoryPartitionStore {
    /// A cluster that is to have `wanted` partitions.
    pub fn new(wanted: u32) -> Self {
        Self(Mutex::new(Partitions {
            wanted,
            ..Partitions::default()
        }))
    }
}

#[tonic::async_trait]
impl PartitionStore for MemoryPartitionStore {
    async fn read(&self) -> Result<Partitions, PartitionStoreError> {
        Ok(self.0.lock().clone())
    }

    async fn replace(
        &self,
        read: &Partitions,
        next: &Partitions,
    ) -> Result<bool, PartitionStoreError> {
        let mut held = self.0.lock();
        let same = *held == *read;
        if same {
            held.clone_from(next);
        }
        Ok(same)
    }
}

/// Watches the cluster at `pods` and adds partitions through `store`, for as long as it is polled.
/// Logs why it adds none, once for each new reason, and what a new partition holds before it gets slots.
///
/// `pods` may be the address of any pod or of a Service in front of all: every look connects anew, so
/// that a pod that died is not asked again.
///
/// ```no_run
/// use std::sync::Arc;
/// use rations_server::{run_controller, GrowConfig, MemoryPartitionStore};
/// use tonic::transport::Endpoint;
///
/// # async fn run() {
/// let pods = Endpoint::from_static("http://rations:50051");
/// let store = Arc::new(MemoryPartitionStore::new(1));
/// run_controller(pods, store, GrowConfig::new(4)).await;
/// # }
/// ```
pub async fn run_controller(pods: Endpoint, store: Arc<dyn PartitionStore>, config: GrowConfig) {
    let every = (config.hold / 4).clamp(EVERY_MIN, EVERY);
    let mut controller = Controller {
        store,
        grow: Grow::new(config),
        held: Partitions::default(),
        refused: Vec::new(),
        told: BTreeMap::new(),
    };
    let mut said = String::new();
    loop {
        let says = controller.look(status(&pods)).await;
        if says != said {
            eprintln!("rations-controller: {says}");
            said = says;
        }
        let next = Instant::now() + every;
        loop {
            controller.tell_empty();
            let left = next.saturating_duration_since(Instant::now());
            let soon = controller.grow.awaits_slots(controller.held.wanted);
            if left <= EVERY_SOON || !soon {
                tokio::time::sleep(left).await;
                break;
            }
            tokio::time::sleep(EVERY_SOON).await;
            controller.glance(status(&pods).await);
        }
    }
}

/// Asks a pod for the status of the cluster, `None` if there is no answer, and says when that was.
async fn status(pods: &Endpoint) -> (Instant, Option<pb::ClusterStatusResponse>) {
    let ask = async {
        let channel = pods.connect().await.ok()?;
        let request = pb::ClusterStatusRequest::default();
        let reply = AdminClient::new(channel).cluster_status(request).await;
        reply.ok().map(tonic::Response::into_inner)
    };
    let answer = tokio::time::timeout(ANSWER, ask).await;
    (Instant::now(), answer.ok().flatten())
}

struct Controller {
    store: Arc<dyn PartitionStore>,
    grow: Grow,
    /// What the store held when it was read or written last.
    held: Partitions,
    /// The changes that were refused at the last look.
    refused: Vec<String>,
    /// What the new partitions held before they got slots, as logged.
    told: BTreeMap<u32, u64>,
}

impl Controller {
    /// Notes what the cluster looks like between two looks. What follows from it is done at the next.
    fn glance(&mut self, (now, status): (Instant, Option<pb::ClusterStatusResponse>)) {
        self.grow.look(now, status.as_ref(), self.held.wanted);
    }

    /// Logs what each new partition held before it got slots, once.
    fn tell_empty(&mut self) {
        for (partition, bytes) in self.grow.empty() {
            if self.told.insert(partition, bytes) != Some(bytes) {
                eprintln!(
                    "rations-controller: partition {partition} holds {bytes} bytes without any records"
                );
            }
        }
    }

    /// Looks once at the store and then at the cluster, and does what is to be done. Says what that
    /// was, or why it was nothing.
    async fn look(
        &mut self,
        status: impl Future<Output = (Instant, Option<pb::ClusterStatusResponse>)>,
    ) -> String {
        // First, so that the status is not older than a verdict of another controller.
        let read = in_time(self.store.read()).await;
        if let Ok(read) = &read {
            self.take(read.clone());
        }
        let complete = match &read {
            Ok(_) => self.complete().await,
            // Said below.
            Err(_) => Ok(()),
        };
        let (now, status) = status.await;
        // Also without the store: the times go on.
        let decision = self.grow.look(now, status.as_ref(), self.held.wanted);
        if let Err(e) = read {
            return format!("waits: {e}");
        }
        let mut next = Partitions {
            wanted: self.held.wanted,
            verdicts: self.grow.verdicts().clone(),
        };
        let mut says = match decision {
            // The status may list a partition that is not whole.
            Decision::Add { .. } if complete.is_err() => String::new(),
            Decision::Add {
                partitions,
                because,
            } => {
                next.wanted = partitions;
                format!("partition {because} is nearly full, so there are to be {partitions}")
            }
            Decision::Wait(why) => why,
        };
        if let Err(e) = complete {
            says = format!("waits: {e}");
        }
        if next == self.held {
            return says;
        }
        let adds = next.wanted > self.held.wanted;
        match in_time(self.store.replace(&self.held, &next)).await {
            Ok(true) => {
                self.held = next;
                match adds {
                    // At once; what fails is tried again at the next look.
                    true => match self.complete().await {
                        Ok(()) => says,
                        Err(e) => format!("{says}; waits: {e}"),
                    },
                    false => says,
                }
            }
            Ok(false) => "another controller was faster".to_owned(),
            Err(e) => format!("waits: {e}"),
        }
    }

    /// Completes the partitions, and logs the changes that were refused, once each.
    async fn complete(&mut self) -> Result<(), PartitionStoreError> {
        let refused = self.store.complete().await?;
        for why in self.newly_refused(refused) {
            eprintln!("rations-controller: cannot change {why}");
        }
        Ok(())
    }

    /// Those of `refused` that were not refused at the look before.
    fn newly_refused(&mut self, refused: Vec<String>) -> Vec<String> {
        let before = std::mem::replace(&mut self.refused, refused);
        let new = self.refused.iter().filter(|why| !before.contains(why));
        new.cloned().collect()
    }

    /// Goes on with what the store holds, and with the verdicts that could not be saved yet. One that
    /// does not hold goes at the next look ([`Grow::remember`]).
    fn take(&mut self, read: Partitions) {
        if read.verdicts != self.held.verdicts {
            let mut verdicts = read.verdicts.clone();
            for (partition, own) in self.grow.verdicts() {
                let newer = match read.verdicts.get(partition) {
                    // A split leaves fewer slots, so this one is of a later split.
                    Some(stored) => own.slots < stored.slots,
                    // If it was saved, another controller has taken it back.
                    None => {
                        let saved = self.held.verdicts.get(partition);
                        saved.is_none_or(|saved| saved.slots != own.slots)
                    }
                };
                if newer {
                    verdicts.insert(*partition, *own);
                }
            }
            self.grow.remember(verdicts);
        }
        self.held = read;
    }
}

/// The answer of the store, or an error if it takes too long.
async fn in_time<T>(
    answer: impl Future<Output = Result<T, PartitionStoreError>>,
) -> Result<T, PartitionStoreError> {
    let late = |_| PartitionStoreError("the store does not answer".to_owned());
    tokio::time::timeout(ANSWER, answer).await.map_err(late)?
}

#[cfg(test)]
mod edge_tests;

#[cfg(test)]
mod random_tests;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use clap::CommandFactory;

    use super::*;
    use crate::grow::Verdict;

    #[test]
    fn the_help_is_for_users() {
        let help = ControllerConfig::command().render_long_help().to_string();
        assert!(help.starts_with("adds partitions to a rations cluster"));
        assert!(!help.contains("```"), "{help}");
    }

    #[test]
    fn a_refused_change_is_said_once() {
        let (_, controller) = lossy(Verdicts::new());
        let mut controller = controller();
        let mut says = |refused: &[&str]| {
            let refused = refused.iter().map(|why| (*why).to_owned()).collect();
            controller.newly_refused(refused).join(",")
        };
        assert_eq!(says(&["p2", "p3"]), "p2,p3");
        assert_eq!(says(&["p2", "p3"]), "");
        assert_eq!(says(&["p3", "p4"]), "p4");
        assert_eq!(says(&[]), "");
        assert_eq!(says(&["p3"]), "p3", "again, after it was gone");
    }

    /// Partitions with these slots and this much data.
    fn verdicts<const N: usize>(of: [(u32, u32, u64); N]) -> Verdicts {
        let verdict = |(partition, slots, data_bytes)| (partition, Verdict { slots, data_bytes });
        of.into_iter().map(verdict).collect()
    }

    /// A store that may refuse to write.
    struct Failing {
        held: MemoryPartitionStore,
        fails: AtomicBool,
    }

    #[tonic::async_trait]
    impl PartitionStore for Failing {
        async fn read(&self) -> Result<Partitions, PartitionStoreError> {
            self.held.read().await
        }

        async fn replace(
            &self,
            read: &Partitions,
            next: &Partitions,
        ) -> Result<bool, PartitionStoreError> {
            match self.fails.load(Ordering::SeqCst) {
                true => Err(PartitionStoreError("full".to_owned())),
                false => self.held.replace(read, next).await,
            }
        }
    }

    /// Partitions with these slots and percentages of the guard, seen at `now`.
    async fn cluster(
        now: Instant,
        parts: &[(u32, u64)],
    ) -> (Instant, Option<pb::ClusterStatusResponse>) {
        let status = |(partition, &(slots, percent)): (u32, &(u32, u64))| pb::PartitionStatus {
            partition,
            slots,
            memory_used_bytes: percent,
            memory_guard_bytes: 100,
            ..Default::default()
        };
        let partitions = (0..).zip(parts).map(status).collect();
        (now, Some(pb::ClusterStatusResponse { partitions }))
    }

    #[tokio::test]
    async fn nothing_is_added_while_a_verdict_is_not_saved() {
        let store = Arc::new(Failing {
            held: MemoryPartitionStore::new(3),
            fails: AtomicBool::new(true),
        });
        let mut now = Instant::now();
        let mut controller = Controller {
            store: store.clone(),
            grow: Grow::new(GrowConfig::new(9)),
            held: Partitions::default(),
            refused: Vec::new(),
            told: BTreeMap::new(),
        };
        controller
            .look(cluster(now, &[(2520, 75), (2520, 95), (0, 0)]))
            .await;
        // The split did not help partition 0; partition 1 is nearly full for the whole time.
        let after = [(1260, 75), (2520, 95), (1260, 1)];
        for _ in 0..13 {
            now += EVERY;
            let says = controller.look(cluster(now, &after)).await;
            assert_eq!(says, "waits: partitions: full");
            assert_eq!(
                store.read().await.unwrap(),
                Partitions {
                    wanted: 3,
                    ..Default::default()
                }
            );
        }
        // Another controller saves something meanwhile: neither is lost.
        let read = store.read().await.unwrap();
        let other = Partitions {
            wanted: 3,
            verdicts: verdicts([(2, 1260, 80)]),
        };
        assert!(store.held.replace(&read, &other).await.unwrap());
        controller.take(other);
        let both = verdicts([(0, 1260, 75), (2, 1260, 80)]);
        assert_eq!(controller.grow.verdicts(), &both);

        store.fails.store(false, Ordering::SeqCst);
        let says = controller.look(cluster(now, &after)).await;
        assert!(says.contains("there are to be 4"), "{says}");
        // Partition 2 was seen below.
        let want = Partitions {
            wanted: 4,
            verdicts: verdicts([(0, 1260, 75)]),
        };
        assert_eq!(store.read().await.unwrap(), want);
    }

    /// A store whose next calls go wrong.
    #[derive(Default)]
    struct Lossy {
        held: Mutex<Partitions>,
        /// It cannot be read.
        away: AtomicBool,
        /// It writes, but the answer does not arrive.
        mute: AtomicBool,
        /// Another controller writes this just before the next write.
        faster: Mutex<Option<Partitions>>,
    }

    #[tonic::async_trait]
    impl PartitionStore for Lossy {
        async fn read(&self) -> Result<Partitions, PartitionStoreError> {
            match self.away.load(Ordering::SeqCst) {
                true => Err(PartitionStoreError("away".to_owned())),
                false => Ok(self.held.lock().clone()),
            }
        }

        async fn replace(
            &self,
            read: &Partitions,
            next: &Partitions,
        ) -> Result<bool, PartitionStoreError> {
            let mut held = self.held.lock();
            if let Some(faster) = self.faster.lock().take() {
                *held = faster;
            }
            let same = *held == *read;
            if same {
                held.clone_from(next);
            }
            match self.mute.load(Ordering::SeqCst) {
                true => Err(PartitionStoreError("no answer".to_owned())),
                false => Ok(same),
            }
        }
    }

    fn lossy(held: Verdicts) -> (Arc<Lossy>, impl Fn() -> Controller) {
        let store = Arc::new(Lossy::default());
        *store.held.lock() = Partitions {
            wanted: 2,
            verdicts: held,
        };
        let of = store.clone();
        let controller = move || Controller {
            store: of.clone(),
            grow: Grow::new(GrowConfig::new(9)),
            held: Partitions::default(),
            refused: Vec::new(),
            told: BTreeMap::new(),
        };
        (store, controller)
    }

    /// Partition 0 fills up again after it was seen below: that must add one.
    async fn grows_again(store: &Lossy, controller: &mut Controller, mut now: Instant) {
        let mut says = String::new();
        for _ in 0..20 {
            now += EVERY;
            says = controller
                .look(cluster(now, &[(2520, 90), (2520, 40)]))
                .await;
        }
        assert_eq!(store.held.lock().wanted, 3, "it never grows again: {says}");
    }

    #[tokio::test]
    async fn seen_below_counts_though_another_controller_was_faster() {
        let (store, controller) = lossy(verdicts([(0, 2520, 90)]));
        let (mut controller, now) = (controller(), Instant::now());
        controller
            .look(cluster(now, &[(2520, 90), (2520, 75)]))
            .await;
        *store.faster.lock() = Some(Partitions {
            wanted: 2,
            verdicts: verdicts([(0, 2520, 90), (1, 2520, 75)]),
        });
        let now = now + EVERY;
        let below = cluster(now, &[(2520, 40), (2520, 75)]);
        assert_eq!(
            controller.look(below).await,
            "another controller was faster"
        );
        grows_again(&store, &mut controller, now).await;
    }

    /// Partition 0 is seen below once while the store cannot be read, then fills up again.
    async fn below_while_away(store: &Lossy, controller: &mut Controller, now: Instant) {
        assert_eq!(store.held.lock().verdicts, verdicts([(0, 2520, 90)]));
        store.away.store(true, Ordering::SeqCst);
        controller
            .look(cluster(now, &[(2520, 40), (2520, 40)]))
            .await;
        store.away.store(false, Ordering::SeqCst);
        grows_again(store, controller, now).await;
    }

    #[tokio::test]
    async fn seen_below_counts_though_a_new_controller_cannot_read_the_store() {
        let (store, controller) = lossy(verdicts([(0, 2520, 90)]));
        below_while_away(&store, &mut controller(), Instant::now()).await;
    }

    #[tokio::test]
    async fn seen_below_counts_though_the_answer_to_the_verdict_was_lost() {
        let (store, controller) = lossy(Verdicts::new());
        let (mut controller, now) = (controller(), Instant::now());
        controller.look(cluster(now, &[(5040, 90), (0, 0)])).await;
        store.mute.store(true, Ordering::SeqCst);
        let after = cluster(now + EVERY, &[(2520, 90), (2520, 1)]);
        controller.look(after).await;
        store.mute.store(false, Ordering::SeqCst);
        below_while_away(&store, &mut controller, now + 2 * EVERY).await;
    }

    /// One of two controllers is answered once by a pod that does not know yet that the slots have
    /// moved. The verdict that both had must still hold for the other.
    #[tokio::test]
    async fn an_older_slot_table_at_one_controller_adds_nothing_at_the_other() {
        let (store, controller) = lossy(verdicts([(0, 2520, 90)]));
        let (mut one, mut other) = (controller(), controller());
        let (after, mut now) = ([(2520, 90), (2520, 1)], Instant::now());
        for _ in 0..20 {
            now += EVERY;
            one.look(cluster(now, &after)).await;
            other.look(cluster(now, &after)).await;
        }
        assert_eq!(store.held.lock().wanted, 2);
        now += EVERY;
        one.look(cluster(now, &[(5040, 90), (0, 1)])).await;
        let says = other.look(cluster(now, &after)).await;
        assert_eq!(store.held.lock().wanted, 2, "{says}");
    }

    #[tokio::test]
    async fn a_verdict_that_another_controller_took_back_is_gone() {
        let (store, controller) = lossy(Verdicts::new());
        let (mut controller, now) = (controller(), Instant::now());
        controller.look(cluster(now, &[(5040, 90), (0, 0)])).await;
        let after = [(2520, 90), (2520, 1)];
        controller.look(cluster(now + EVERY, &after)).await;
        assert_eq!(store.held.lock().verdicts, verdicts([(0, 2520, 90)]));
        store.held.lock().verdicts.clear();
        for look in 2..14 {
            controller.look(cluster(now + look * EVERY, &after)).await;
            assert_eq!(store.held.lock().verdicts, Verdicts::new());
        }
        // So partition 0 counts again, for the whole time.
        assert_eq!(store.held.lock().wanted, 2);
        controller.look(cluster(now + 14 * EVERY, &after)).await;
        assert_eq!(store.held.lock().wanted, 3);
    }

    #[tokio::test]
    async fn of_two_verdicts_the_one_with_fewer_slots_holds() {
        for (stored, want) in [
            ((0, 5040, 80), (0, 2520, 90)),
            ((0, 1260, 80), (0, 1260, 80)),
            // The data of the store stays.
            ((0, 2520, 80), (0, 2520, 80)),
        ] {
            let (store, controller) = lossy(Verdicts::new());
            let (mut controller, now) = (controller(), Instant::now());
            controller.look(cluster(now, &[(5040, 90), (0, 0)])).await;
            // Another controller writes its own just before.
            *store.faster.lock() = Some(Partitions {
                wanted: 2,
                verdicts: verdicts([stored]),
            });
            let after = [(2520, 90), (2520, 1)];
            let says = controller.look(cluster(now + EVERY, &after)).await;
            assert_eq!(says, "another controller was faster");
            controller.look(cluster(now + 2 * EVERY, &after)).await;
            assert_eq!(store.held.lock().verdicts, verdicts([want]), "{stored:?}");
        }
    }

    /// The other controller judged the same split first and saved that. Partition 0 has filled up
    /// since: with the data of the later verdict it could never grow out of it.
    #[tokio::test]
    async fn a_later_verdict_for_the_same_slots_leaves_the_data_of_the_store() {
        let (store, controller) = lossy(Verdicts::new());
        let (mut one, mut other, now) = (controller(), controller(), Instant::now());
        for controller in [&mut one, &mut other] {
            controller.look(cluster(now, &[(5040, 80), (0, 0)])).await;
        }
        let after = cluster(now + EVERY, &[(2520, 80), (2520, 1)]);
        one.look(after).await;
        assert_eq!(store.held.lock().verdicts, verdicts([(0, 2520, 80)]));
        let later = cluster(now + 5 * EVERY, &[(2520, 95), (2520, 16)]);
        other.look(later).await;
        assert_eq!(store.held.lock().verdicts, verdicts([(0, 2520, 80)]));
    }

    /// The same when the verdict is in the store before this controller has seen that the slots went.
    #[tokio::test]
    async fn a_verdict_that_the_store_has_already_keeps_its_data() {
        let (store, controller) = lossy(Verdicts::new());
        let (mut controller, now) = (controller(), Instant::now());
        controller.look(cluster(now, &[(5040, 90), (0, 0)])).await;
        store.held.lock().verdicts = verdicts([(0, 2520, 80)]);
        let after = cluster(now + EVERY, &[(2520, 90), (2520, 1)]);
        controller.look(after).await;
        assert_eq!(store.held.lock().verdicts, verdicts([(0, 2520, 80)]));
    }
}
