//! New partitions get their slots: [`run_splits`], run by every pod with a slot table.
//!
//! A partition that holds no slot waits. Once all pods of the cluster are up, the master of the
//! partition with the most data picks half of its slots and writes the [`Split`] into the slot
//! table. Every pod reads there what to do: those of the new partition copy the slots
//! ([`copy_slots`]), those of the old one hand them over ([`hand_over`]), which ends the split.
//!
//! The table holds one split at a time, and replacing it names the version that was read: of two
//! masters that both think that they have the most data only one begins, and none begins on top of
//! a table that it does not know.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::collection::KeyPosition;
use rations::db::Database;
use rations::suggest::{dictionary_of, SUGGESTIONS};
use tonic::transport::Channel;
use tonic::{Code, Status};

use crate::pb::replication_client::ReplicationClient;
use crate::reserved::{ALIASES, COPY_MARKS, INDEXES};
use crate::router::Router;
use crate::service::blocking;
use crate::slot_store::Replaced;
use crate::slots::{slot_of, SlotTable, Split, SLOTS};
use crate::{copy_slots, hand_over, pb, Node};

/// How often a pod looks whether there is a split to do, or a partition that waits for one.
const POLL: Duration = Duration::from_millis(500);
/// The longest wait before the pods are asked again whether a split can begin.
const ASK_MAX: Duration = Duration::from_secs(10);
/// How long a pod has to answer [`split_check`], and the store to answer.
const ANSWER: Duration = Duration::from_secs(5);
/// What a record takes besides its key and values, about, and each of its fields.
const RECORD_BYTES: u64 = 100;
const FIELD_BYTES: u64 = 32;
/// Partitions whose data differ by no more than one part in so many of what the guard lets the
/// fullest one take are about as full. An empty pod uses some memory, and buffers of a copy or of
/// connections some more (5 to 8 MB were measured), which must not decide.
const ABOUT_EQUAL_PART: u64 = 10;
/// The same in bytes, for a partition without a guard or a known memory limit.
const ABOUT_EQUAL: u64 = 16 << 20;

/// Gives new partitions their slots, one after the other, for as long as the pod runs.
///
/// Run it on every pod: they share the work, and a new master goes on where the slot table is. A
/// partition gets slots once all its pods are ready and every other pod of the cluster runs a
/// version that knows splits and, with an S3 sink, saves the slot table there. Returns at once on a
/// node whose router has no store ([`Router::with_store`]).
///
/// ```
/// use std::sync::Arc;
/// use rations::db::{Config, Database};
/// use rations_server::{run_splits, Node};
///
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// // A node without a slot table has nothing to split.
/// run_splits(Arc::new(Node::new(Database::new(Config::default()), "a"))).await;
/// # });
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn run_splits(node: Arc<Node>) {
    let Some(router) = node.router.clone().filter(|r| r.store().is_some()) else {
        return;
    };
    // The last reason why a partition has to wait, logged once.
    let mut said = String::new();
    let mut pace = Pace::new();
    loop {
        let table = router.table();
        match table.split().cloned() {
            Some(split) if split.from == node.partition => {
                said.clear();
                // Both return when the slots have moved.
                if let Err(e) = hand_over(Arc::clone(&node), split.to, split.slots).await {
                    eprintln!("rations-server: cannot split: {e}");
                }
            }
            Some(split) if split.to == node.partition => {
                copy_slots(Arc::clone(&node), split.from, split.slots).await;
            }
            None if table.has_waiting()
                && table.is_holder(node.partition)
                && leads(&node, &router)
                && pace.is_due(table.version(), Instant::now()) =>
            {
                match begin(&node, &router, &table).await {
                    Ok(()) => said.clear(),
                    Err(why) if why != said => {
                        eprintln!("rations-server: a new partition waits for slots: {why}");
                        said = why;
                    }
                    Err(_) => {}
                }
                pace.asked(Instant::now());
            }
            _ => {}
        }
        tokio::time::sleep(POLL).await;
    }
}

/// When a master asks the pods whether a split can begin: at once when the slot table has changed,
/// then again and again after a wait that doubles, up to [`ASK_MAX`].
struct Pace {
    /// The version of the table that the waits are about; 0: none yet.
    version: u64,
    wait: Duration,
    next: Option<Instant>,
}

impl Pace {
    fn new() -> Self {
        Self {
            version: 0,
            wait: POLL,
            next: None,
        }
    }

    fn is_due(&mut self, version: u64, now: Instant) -> bool {
        if version != self.version {
            *self = Self {
                version,
                ..Self::new()
            };
        }
        self.next.is_none_or(|next| now >= next)
    }

    fn asked(&mut self, now: Instant) {
        self.next = Some(now + self.wait);
        self.wait = (self.wait * 2).min(ASK_MAX);
    }
}

/// Whether `node` leads its partition and knows which slots that holds.
fn leads(node: &Node, router: &Router) -> bool {
    node.is_leading() && !router.gate.in_doubt()
}

/// Begins a split of `table` if this node's partition is the one to split. An error says what has
/// to happen first.
async fn begin(node: &Arc<Node>, router: &Router, table: &SlotTable) -> Result<(), String> {
    let answers = ask_all(router, table, node.sink.is_on()).await?;
    let Some(to) = first_ready(table, &answers)? else {
        return Ok(());
    };
    if fullest(table, &answers)? != node.partition {
        return Ok(());
    }
    let (from, worker) = (node.partition, Arc::clone(node));
    let held: Vec<u32> = (0..SLOTS)
        .zip(table.slots())
        .filter_map(|(slot, &partition)| (partition == from).then_some(slot))
        .collect();
    let slots = blocking(move || Ok(lighter_half(&held, &slot_weights(&worker.db)))).await;
    let slots = slots.map_err(|e| e.to_string())?;
    // Reading every record takes a while.
    if !leads(node, router) {
        return Ok(());
    }
    let count = slots.len();
    let next = table.with_split(Split { from, to, slots });
    let next = next.map_err(|e| e.to_string())?;
    let store = router.store().ok_or("no slot table")?;
    let replaced = tokio::time::timeout(ANSWER, store.replace(Some(table.version()), &next)).await;
    let held = match replaced {
        Ok(Ok(Replaced::Written)) => {
            eprintln!(
                "rations-server: partition {from} is split: {count} of its slots go to \
                 partition {to}"
            );
            next
        }
        // Another pod changed the table first; what is to be done is in it.
        Ok(Ok(Replaced::Lost(held))) => held,
        Ok(Err(e)) => return Err(e.to_string()),
        Err(_) => return Err("the slot table was not replaced in time".to_owned()),
    };
    router.set_table(held).map_err(|e| e.to_string())?;
    Ok(())
}

/// What the pods of each partition say.
type Answers = Vec<Vec<pb::SplitCheckReply>>;

/// Asks every pod that `table` lists. Fails, naming a pod, unless all of them know splits: an older
/// version would take a record that has moved for one that is stored here, and drops from the table
/// that slots have moved. One that does not answer may be such a pod.
///
/// With `saving`, all of them must also save the slot table in the S3 store: the master of an older
/// version deletes what it handed over before the store has the table by which it is found.
async fn ask_all(router: &Router, table: &SlotTable, saving: bool) -> Result<Answers, String> {
    let version = table.version();
    let partitions = (0..).zip(table.pods()).map(|(partition, pods)| {
        let pods = pods
            .iter()
            .enumerate()
            .map(move |(member, pod)| async move {
                let ask = |channel: Channel| async move {
                    let request = pb::SplitCheckRequest {
                        table_version: version,
                    };
                    ReplicationClient::new(channel).split_check(request).await
                };
                let answer = router.call_pod(partition, member, ask);
                match tokio::time::timeout(ANSWER, answer).await {
                    Ok(Ok(reply)) if saving && !reply.get_ref().saves_table => Err(format!(
                        "{pod} runs a version that does not save the slot table in the S3 store"
                    )),
                    Ok(Ok(reply)) => Ok(reply.into_inner()),
                    Ok(Err(status)) if status.code() == Code::Unimplemented => {
                        Err(format!("{pod} runs a version that knows no splits"))
                    }
                    _ => Err(format!("{pod} does not answer")),
                }
            });
        futures::future::try_join_all(pods)
    });
    futures::future::try_join_all(partitions).await
}

/// Fails, saying why, unless the first table may be saved in the S3 store: every pod of the cluster
/// runs a version that saves it, and every partition that holds slots by `table` has a master that
/// serves.
pub(crate) async fn all_save_tables(router: &Router, table: &SlotTable) -> Result<(), String> {
    let answers = ask_all(router, table, true).await?;
    let mut held = (0..).zip(&answers).filter(|(p, _)| table.is_holder(*p));
    match held.find(|(_, pods)| !pods.iter().any(|pod| pod.leads)) {
        Some((partition, _)) => Err(format!("partition {partition} has no master")),
        None => Ok(()),
    }
}

/// The first partition that waits for slots, if all its pods are ready.
fn first_ready(table: &SlotTable, answers: &Answers) -> Result<Option<u32>, String> {
    let waits = |partition: &u32| !table.is_holder(*partition);
    let mut waiting = (0..).zip(answers).filter(|(partition, _)| waits(partition));
    let ready = |pods: &[pb::SplitCheckReply]| {
        pods.iter().all(|pod| pod.ready) && pods.iter().any(|pod| pod.leads)
    };
    match waiting.next() {
        Some((partition, pods)) if ready(pods) => Ok(Some(partition)),
        Some((partition, _)) => Err(format!("the pods of partition {partition} are not ready")),
        None => Ok(None),
    }
}

/// What decides whether a partition is the one to split.
pub(crate) struct Candidate {
    pub(crate) partition: u32,
    pub(crate) slots: u32,
    pub(crate) data_bytes: u64,
    /// The data above which it refuses more; 0: no guard, or unknown.
    pub(crate) guard_bytes: u64,
}

/// Those with at least two slots that have about as much data as the fullest of them.
pub(crate) fn about_fullest(partitions: &[Candidate]) -> Vec<&Candidate> {
    let can = || partitions.iter().filter(|p| p.slots > 1);
    let Some(fullest) = can().max_by_key(|p| p.data_bytes) else {
        return Vec::new();
    };
    let about_equal = match fullest.guard_bytes {
        0 => ABOUT_EQUAL,
        guard => guard / ABOUT_EQUAL_PART,
    };
    can()
        .filter(|p| fullest.data_bytes - p.data_bytes <= about_equal)
        .collect()
}

/// The partition to split: of those with at least two slots, the one with the most data. Of those
/// that have about as much, or if nobody knows how much, the one with the most slots, because it
/// gets the most new keys; then the first. `None` if no partition has two slots.
pub(crate) fn pick(partitions: &[Candidate]) -> Option<u32> {
    let full = about_fullest(partitions).into_iter();
    let first = full.max_by_key(|p| (p.slots, Reverse(p.partition)));
    first.map(|p| p.partition)
}

/// The partition to split by the rule of [`pick`]. An error says which partition does not let
/// anybody tell yet.
fn fullest(table: &SlotTable, answers: &Answers) -> Result<u32, String> {
    let mut found = Vec::new();
    for (partition, pods) in (0..).zip(answers) {
        let slots = table.slots_of(partition);
        if slots == 0 {
            continue;
        }
        let Some(master) = pods.iter().find(|pod| pod.leads) else {
            return Err(format!("partition {partition} has no master"));
        };
        if master.cleaning {
            return Err(format!(
                "partition {partition} still deletes what it handed over, or frees memory"
            ));
        }
        found.push(Candidate {
            partition,
            slots,
            data_bytes: master.data_bytes,
            guard_bytes: master.guard_bytes,
        });
    }
    pick(&found).ok_or_else(|| "no partition has two slots".to_owned())
}

/// About how much the records of each slot take.
fn slot_weights(db: &Database) -> Vec<u64> {
    let mut weights = vec![0_u64; SLOTS as usize];
    let size = |bytes: usize| u64::try_from(bytes).unwrap_or(u64::MAX);
    for name in db.list_collections() {
        // Every partition has all of these.
        if [INDEXES, ALIASES].contains(&name.as_str()) || name.starts_with(COPY_MARKS) {
            continue;
        }
        let Ok(collection) = db.collection(&name) else {
            continue;
        };
        for shard in 0..collection.shard_count() {
            // Added to `weights` once the shard is done, so that beginning it again after memory
            // was freed counts no record twice.
            let mut of_shard = vec![0_u64; weights.len()];
            let mut from = Some(KeyPosition::default());
            while let Some(at) = from {
                // The only error is an outdated position.
                let Ok((keys, next)) = collection.scan_keys(shard, at, 1024) else {
                    of_shard.fill(0);
                    from = Some(KeyPosition::default());
                    continue;
                };
                from = next;
                for key in &keys {
                    let place = match name.as_str() {
                        SUGGESTIONS => dictionary_of(key),
                        _ => Some(key.as_str()),
                    };
                    // Gone meanwhile, or no record of a dictionary.
                    let (Some(place), Some(fields)) = (place, collection.get(key)) else {
                        continue;
                    };
                    let values = fields.iter().map(|(_, v)| FIELD_BYTES + size(v.len()));
                    let weight = RECORD_BYTES + size(key.len()) + values.sum::<u64>();
                    if let Some(sum) = of_shard.get_mut(slot_of(place) as usize) {
                        *sum += weight;
                    }
                }
            }
            for (sum, of_shard) in weights.iter_mut().zip(of_shard) {
                *sum += of_shard;
            }
        }
    }
    weights
}

/// Half of `slots` (one less than the other half if they are odd), chosen so that both halves weigh
/// about the same.
///
/// From the heaviest pair on, each pair of neighbours is divided: the heavier one goes to the half
/// that weighs less so far. So the halves differ by no more than the heaviest pair does.
fn lighter_half(slots: &[u32], weights: &[u64]) -> Vec<u32> {
    let weight = |slot: u32| weights.get(slot as usize).copied().unwrap_or_default();
    let mut sorted: Vec<u32> = slots.to_vec();
    sorted.sort_by_key(|&slot| (Reverse(weight(slot)), slot));
    let (mut stays, mut goes) = (0, 0);
    let mut half = BTreeSet::new();
    let mut take = |slots: &[u32]| {
        let &[heavy, light] = slots else {
            // The last one stays.
            return;
        };
        let (kept, given) = if stays <= goes {
            (heavy, light)
        } else {
            (light, heavy)
        };
        stays += weight(kept);
        goes += weight(given);
        half.insert(given);
    };
    sorted.chunks(2).for_each(&mut take);
    half.into_iter().collect()
}

/// This pod's answer to a master that wants to begin a split.
pub(crate) async fn split_check(
    node: &Arc<Node>,
    request: pb::SplitCheckRequest,
) -> Result<pb::SplitCheckReply, Status> {
    let leads = match &node.router {
        Some(router) => {
            router
                .follow(request.table_version)
                .await
                .map_err(Status::unavailable)?;
            leads(node, router)
        }
        None => false,
    };
    let worker = Arc::clone(node);
    blocking(move || {
        Ok(pb::SplitCheckReply {
            ready: crate::is_ready(&worker),
            leads,
            cleaning: worker.has_data_to_shed(),
            data_bytes: worker.held_bytes(),
            guard_bytes: worker.guard_bytes(),
            saves_table: true,
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use rations::db::Config;
    use rations::schema::Schema;

    use super::*;

    #[test]
    fn both_halves_weigh_about_the_same() {
        let slots: Vec<u32> = (0..SLOTS).filter(|slot| slot % 3 == 0).collect();
        let weigh = |slots: &[u32], weights: &[u64]| -> u64 {
            slots.iter().map(|&slot| weights[slot as usize]).sum()
        };
        // Even, falling, and a few slots with nearly everything.
        let even = vec![7; SLOTS as usize];
        let falling: Vec<u64> = (0..u64::from(SLOTS)).rev().collect();
        let mut few = vec![1; SLOTS as usize];
        for slot in [0, 300, 600, 900] {
            few[slot] = 1_000_000;
        }
        for weights in [even, falling, few, vec![0; SLOTS as usize]] {
            let half = lighter_half(&slots, &weights);
            assert_eq!(half.len(), slots.len() / 2);
            assert!(half.iter().all(|slot| slots.contains(slot)));
            let (all, half) = (weigh(&slots, &weights), weigh(&half, &weights));
            assert!(half.abs_diff(all - half) <= all / 100, "{half} of {all}");
        }
        assert_eq!(lighter_half(&[4, 5, 9], &[0; 10]), [5]);
        assert!(lighter_half(&[4], &[0; 10]).is_empty());
    }

    #[test]
    fn a_slot_weighs_what_its_records_do() {
        let db = Database::new(Config::default());
        for name in ["items", INDEXES] {
            let items = db.create_collection(name, Schema::new()).unwrap();
            items.insert("lamp", &[("f", &[0; 5000])]).unwrap();
            items.insert("desk", &[("f", b"1")]).unwrap();
        }
        let weights = slot_weights(&db);
        let (lamp, desk) = (slot_of("lamp") as usize, slot_of("desk") as usize);
        assert_eq!(weights[lamp] - weights[desk], 4999);
        assert_eq!(weights.iter().sum::<u64>(), weights[lamp] + weights[desk]);
    }

    #[test]
    fn a_slot_weighs_the_same_while_memory_is_freed() {
        // Several pages of records that stay, behind as many that are deleted.
        const RECORDS: usize = 20_000;
        for _ in 0..4 {
            let db = Database::new(Config {
                shards_per_collection: std::num::NonZeroUsize::MIN,
                ..Config::default()
            });
            let items = db.create_collection("items", Schema::new()).unwrap();
            for prefix in ["gone", "stay"] {
                for i in 0..RECORDS {
                    let key = format!("{prefix}{i}");
                    items.insert(&key, &[("f", b"1")]).unwrap();
                }
            }
            for i in 0..RECORDS {
                assert!(items.delete(&format!("gone{i}")));
            }
            let want = slot_weights(&db);
            std::thread::scope(|scope| {
                let freeing = scope.spawn(|| db.free_unused_memory());
                loop {
                    let last = freeing.is_finished();
                    assert!(
                        slot_weights(&db) == want,
                        "a record counted twice or not at all"
                    );
                    if last {
                        break;
                    }
                }
                assert!(freeing.join().unwrap(), "nothing was freed");
            });
        }
    }

    fn table(partitions: u32, holders: u32) -> SlotTable {
        let pods: Vec<_> = (0..partitions).map(|p| vec![format!("p{p}:1")]).collect();
        let first = SlotTable::first(pods[..holders as usize].to_vec()).unwrap();
        first.with_pods(pods).unwrap()
    }

    fn master(data_bytes: u64) -> pb::SplitCheckReply {
        pb::SplitCheckReply {
            ready: true,
            leads: true,
            cleaning: false,
            data_bytes,
            guard_bytes: 0,
            saves_table: true,
        }
    }

    #[test]
    fn the_partition_with_the_most_data_is_split() {
        let table = table(4, 3);
        let answers = |bytes: [u64; 4]| -> Answers {
            let pods = |mib: u64| vec![master(mib << 20)];
            bytes.into_iter().map(pods).collect()
        };
        assert_eq!(fullest(&table, &answers([10, 50, 30, 90])), Ok(1));
        // Nobody knows, or it makes no difference: the one with more slots, then the first.
        assert_eq!(fullest(&table, &answers([0; 4])), Ok(0));
        let uneven = table.with_moved(&[0], 2).unwrap();
        assert_eq!(fullest(&uneven, &answers([0; 4])), Ok(2));
        assert_eq!(fullest(&uneven, &answers([50, 60, 45, 0])), Ok(2));
        assert_eq!(fullest(&uneven, &answers([50, 60, 40, 0])), Ok(1));

        let mut busy = answers([10, 50, 30, 90]);
        busy[2][0].cleaning = true;
        assert!(fullest(&table, &busy).unwrap_err().contains("deletes"));
        busy[2][0] = pb::SplitCheckReply::default();
        assert!(fullest(&table, &busy).unwrap_err().contains("no master"));
    }

    #[test]
    fn what_counts_as_equally_full_depends_on_the_guard() {
        const MIB: u64 = 1 << 20;
        let answers = |limit: u64, data: [u64; 4]| -> Answers {
            let guard = crate::memory::MemoryGuard::new(25).unwrap();
            let pods = |data_bytes| {
                // As the server's defaults are: the log gets a quarter of the limit, at most 256 MiB.
                let fill = crate::memory::Fill {
                    usage: crate::MemoryUsage {
                        limit_bytes: limit,
                        ..Default::default()
                    },
                    log_bytes: 0,
                    log_buffer: (limit / 4).min(256 * MIB),
                };
                let guard_bytes = guard.threshold(fill);
                vec![pb::SplitCheckReply {
                    guard_bytes,
                    ..master(data_bytes)
                }]
            };
            data.into_iter().map(pods).collect()
        };
        // Partition 0 has given half of its slots to partition 2, so partition 1 has the most.
        let quarter: Vec<u32> = (0..SLOTS).step_by(4).collect();
        let table = SlotTable::first((0..2).map(|p| vec![format!("p{p}:1")]).collect());
        let pods = (0..4).map(|p| vec![format!("p{p}:1")]).collect();
        let table = table.unwrap().with_pods(pods).unwrap();
        let table = table.with_moved(&quarter, 2).unwrap();

        // With 128 MiB a partition refuses data from 24 MiB on: that one is split, however many
        // slots another one has.
        let small = answers(128 * MIB, [24 * MIB, 9 * MIB, 5 * MIB, 0]);
        assert_eq!(small[0][0].guard_bytes, 24 * MIB);
        assert_eq!(fullest(&table, &small), Ok(0));
        // At a tenth of the 24 MiB the slots decide.
        let near = |less| answers(128 * MIB, [24 * MIB, 24 * MIB - less, 0, 0]);
        assert_eq!(fullest(&table, &near(24 * MIB / 10)), Ok(1));
        assert_eq!(fullest(&table, &near(24 * MIB / 10 + 1)), Ok(0));
        // Little data, as measured on a cluster with 1 GiB of memory per pod: 10,000 records take less
        // than what a pod uses besides. Splitting partition 1 next makes four equal parts.
        let little = [15_709_000, 15_509_736, 15_814_576, 4_026_952];
        assert_eq!(fullest(&table, &answers(1024 * MIB, little)), Ok(1));
    }

    #[test]
    fn the_waits_between_two_questions_grow_until_the_table_changes() {
        let mut pace = Pace::new();
        let mut now = Instant::now();
        for version in [4, 5] {
            assert!(pace.is_due(version, now));
            for wait in [500, 1000, 2000, 4000, 8000, 10_000, 10_000] {
                pace.asked(now);
                now += Duration::from_millis(wait);
                assert!(!pace.is_due(version, now - Duration::from_millis(1)));
                assert!(pace.is_due(version, now));
            }
            pace.asked(now);
        }
    }

    #[test]
    fn a_partition_waits_until_all_its_pods_are_ready() {
        let replica = |ready| pb::SplitCheckReply {
            ready,
            ..Default::default()
        };
        let check = |pods| first_ready(&table(2, 1), &vec![vec![master(1)], pods]);
        assert_eq!(check(vec![master(1), replica(true)]), Ok(Some(1)));
        assert!(check(vec![master(1), replica(false)]).is_err());
        assert!(check(vec![replica(true), replica(true)]).is_err());
        let full: Answers = vec![vec![master(1)], vec![master(1)]];
        assert_eq!(first_ready(&table(2, 2), &full), Ok(None));
    }
}
