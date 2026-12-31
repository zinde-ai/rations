//! The timeline of changes the playground observed, kept in memory (the last 500 events).
//! It is filled by diffing consecutive [`ClusterView`]s, so one change is recorded once
//! however often the cluster is looked at, and by the failure actions.

use std::collections::{HashMap, VecDeque};

use parking_lot::Mutex;

use crate::model::{ClusterView, Event, EventKind, Role};

/// How many events are kept.
pub const MAX_EVENTS: usize = 500;

/// What the diff needs to remember of one partition: what was recorded so far
/// (`confirmed`) and what the last look showed (`raw`).
#[derive(Debug, Clone, Default)]
struct PartitionMemo {
    master: Option<String>,
    /// The highest generation seen (a lower one is a pod that is not asked, not a change).
    generation: Option<u64>,
    /// Pod name to "is down".
    down: HashMap<String, bool>,
}

#[derive(Debug, Default)]
struct Inner {
    events: VecDeque<Event>,
    next_id: u64,
    /// Per partition: what has been recorded, and the previous look.
    last: HashMap<u32, (PartitionMemo, PartitionMemo)>,
}

impl Inner {
    fn push(
        &mut self,
        at_unix_ms: u64,
        kind: EventKind,
        partition: Option<u32>,
        pod: Option<String>,
        detail: String,
    ) {
        self.next_id += 1;
        self.events.push_back(Event {
            id: self.next_id,
            at_unix_ms,
            kind,
            partition,
            pod,
            detail,
        });
        while self.events.len() > MAX_EVENTS {
            self.events.pop_front();
        }
    }
}

/// The in-memory timeline.
#[derive(Debug, Default)]
pub struct Timeline {
    inner: Mutex<Inner>,
}

impl Timeline {
    /// An empty timeline.
    pub fn new() -> Self {
        Self::default()
    }

    /// Compares `view` with the earlier ones and records what changed. A partition's first
    /// view only becomes the baseline. Things that are good news (a master, a pod answering,
    /// a higher generation) are recorded at once. Bad news (no master, a pod down) is
    /// recorded when two looks in a row show it, so one slow answer is not a failover. A
    /// lower generation is never a change.
    pub fn observe(&self, view: &ClusterView) {
        let mut inner = self.inner.lock();
        let now = view.at_unix_ms;
        for p in &view.partitions {
            let raw = PartitionMemo {
                master: p.master.clone(),
                generation: p.generation,
                down: p
                    .pods
                    .iter()
                    .map(|pod| (pod.name.clone(), pod.role == Role::Down))
                    .collect(),
            };
            let Some((mut confirmed, raw_before)) = inner.last.remove(&p.partition) else {
                inner.last.insert(p.partition, (raw.clone(), raw));
                continue;
            };
            let partition = p.partition;
            match (&raw.master, &confirmed.master) {
                (Some(new), old) if old.as_ref() != Some(new) => {
                    inner.push(
                        now,
                        EventKind::LeaderChanged,
                        Some(partition),
                        Some(new.clone()),
                        format!(
                            "partition {partition}: master {} -> {new}",
                            old.as_deref().unwrap_or("none")
                        ),
                    );
                    confirmed.master = Some(new.clone());
                }
                (None, Some(old)) if raw_before.master.is_none() => {
                    inner.push(
                        now,
                        EventKind::LeaderLost,
                        Some(partition),
                        Some(old.clone()),
                        format!("partition {partition}: master {old} is gone, no master"),
                    );
                    confirmed.master = None;
                }
                _ => {}
            }
            if let (Some(old), Some(new)) = (confirmed.generation, raw.generation) {
                if new > old {
                    let why = if p.last_change_reason.is_empty() {
                        "no reason given"
                    } else {
                        &p.last_change_reason
                    };
                    inner.push(
                        now,
                        EventKind::GenerationChanged,
                        Some(partition),
                        None,
                        format!("partition {partition}: generation {old} -> {new} ({why})"),
                    );
                    confirmed.generation = Some(new);
                }
            } else if confirmed.generation.is_none() {
                confirmed.generation = raw.generation;
            }
            for pod in &p.pods {
                let is_down = raw.down.get(&pod.name).copied().unwrap_or(false);
                let was_down = confirmed.down.get(&pod.name).copied();
                let down_before = raw_before.down.get(&pod.name).copied().unwrap_or(false);
                match (was_down, is_down) {
                    (Some(false), true) if down_before => {
                        inner.push(
                            now,
                            EventKind::PodLost,
                            Some(partition),
                            Some(pod.name.clone()),
                            format!(
                                "{} is down ({})",
                                pod.name,
                                pod.error.as_deref().unwrap_or("not answering")
                            ),
                        );
                        confirmed.down.insert(pod.name.clone(), true);
                    }
                    (Some(true), false) => {
                        inner.push(
                            now,
                            EventKind::PodReturned,
                            Some(partition),
                            Some(pod.name.clone()),
                            format!("{} is back as {:?}", pod.name, pod.role),
                        );
                        confirmed.down.insert(pod.name.clone(), false);
                    }
                    (None, _) => {
                        confirmed.down.insert(pod.name.clone(), is_down);
                    }
                    _ => {}
                }
            }
            inner.last.insert(p.partition, (confirmed, raw));
        }
    }

    /// Records something the playground itself did (a failure action).
    pub fn record_action(
        &self,
        at_unix_ms: u64,
        partition: Option<u32>,
        pod: Option<String>,
        detail: String,
    ) {
        self.inner
            .lock()
            .push(at_unix_ms, EventKind::Action, partition, pod, detail);
    }

    /// The events with an id above `since` (0 for all), oldest first.
    pub fn events_since(&self, since: u64) -> Vec<Event> {
        self.inner
            .lock()
            .events
            .iter()
            .filter(|e| e.id > since)
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{PartitionView, PodView};

    fn pod(name: &str, role: Role) -> PodView {
        PodView {
            name: name.into(),
            role,
            present: true,
            phase: "Running".into(),
            ready: true,
            terminating: false,
            age_secs: None,
            generation: None,
            applied_lsn: None,
            lag_entries: None,
            lag_ms: None,
            error: None,
        }
    }

    fn view(
        at: u64,
        master: Option<&str>,
        generation: Option<u64>,
        roles: [Role; 2],
    ) -> ClusterView {
        ClusterView {
            at_unix_ms: at,
            release: "r".into(),
            namespace: "ns".into(),
            shards_per_collection: None,
            partitions: vec![PartitionView {
                partition: 0,
                master: master.map(str::to_owned),
                lease_holder: None,
                term: None,
                lease_renewed_ms_ago: None,
                generation,
                last_change_reason: "failover".into(),
                last_change_unix_ms: 0,
                last_change_lsn: 0,
                master_lsn: None,
                uploaded_lsn: None,
                upload_errors: 0,
                last_upload_error: String::new(),
                restore_note: String::new(),
                waiting_for_eligible_replica: false,
                restore_in_ms: None,
                memory_used_bytes: None,
                memory_limit_bytes: None,
                writes_refused: false,
                pods: vec![pod("r-p0-0", roles[0]), pod("r-p0-1", roles[1])],
            }],
            minio: None,
        }
    }

    fn kinds(t: &Timeline) -> Vec<EventKind> {
        t.events_since(0).iter().map(|e| e.kind).collect()
    }

    #[test]
    fn first_view_is_only_a_baseline() {
        let t = Timeline::new();
        t.observe(&view(
            1,
            Some("r-p0-0"),
            Some(1),
            [Role::Master, Role::Down],
        ));
        assert!(kinds(&t).is_empty());
    }

    #[test]
    fn a_failover_is_recorded_exactly_once_each() {
        let t = Timeline::new();
        t.observe(&view(
            1,
            Some("r-p0-0"),
            Some(1),
            [Role::Master, Role::ReplicaInSync],
        ));
        // The master dies: it is lost, and the partition has no master for a while.
        let gone = view(2, None, Some(1), [Role::Down, Role::ReplicaSyncing]);
        t.observe(&gone);
        t.observe(&gone);
        // The replica takes over with a new generation; looked at three times.
        let taken = view(3, Some("r-p0-1"), Some(2), [Role::Down, Role::Master]);
        t.observe(&taken);
        t.observe(&taken);
        t.observe(&taken);
        assert_eq!(
            kinds(&t),
            vec![
                EventKind::LeaderLost,
                EventKind::PodLost,
                EventKind::LeaderChanged,
                EventKind::GenerationChanged,
            ]
        );
        let events = t.events_since(0);
        assert_eq!(events[2].pod.as_deref(), Some("r-p0-1"));
        assert!(events[2].detail.contains("none -> r-p0-1"));
        assert!(events[3].detail.contains("generation 1 -> 2"));
        // The old pod comes back as a replica.
        t.observe(&view(
            4,
            Some("r-p0-1"),
            Some(2),
            [Role::ReplicaSyncing, Role::Master],
        ));
        assert_eq!(*kinds(&t).last().unwrap(), EventKind::PodReturned);
        assert_eq!(kinds(&t).len(), 5);
    }

    #[test]
    fn one_missing_look_records_nothing_but_two_do() {
        let t = Timeline::new();
        t.observe(&view(
            1,
            Some("r-p0-0"),
            Some(1),
            [Role::Master, Role::ReplicaInSync],
        ));
        // A blip: the master is unreachable for one look, the fallback generation is lower.
        t.observe(&view(2, None, Some(0), [Role::Down, Role::ReplicaInSync]));
        t.observe(&view(
            3,
            Some("r-p0-0"),
            Some(1),
            [Role::Master, Role::ReplicaInSync],
        ));
        assert!(kinds(&t).is_empty());
        t.observe(&view(4, None, Some(0), [Role::Down, Role::ReplicaInSync]));
        t.observe(&view(5, None, Some(0), [Role::Down, Role::ReplicaInSync]));
        assert_eq!(kinds(&t), vec![EventKind::LeaderLost, EventKind::PodLost]);
    }

    #[test]
    fn a_direct_leader_change_names_both_masters() {
        let t = Timeline::new();
        t.observe(&view(
            1,
            Some("r-p0-0"),
            Some(1),
            [Role::Master, Role::ReplicaInSync],
        ));
        t.observe(&view(
            2,
            Some("r-p0-1"),
            Some(1),
            [Role::ReplicaInSync, Role::Master],
        ));
        let events = t.events_since(0);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::LeaderChanged);
        assert!(events[0].detail.contains("r-p0-0 -> r-p0-1"));
    }

    #[test]
    fn a_missing_generation_keeps_the_last_one() {
        let t = Timeline::new();
        t.observe(&view(
            1,
            Some("r-p0-0"),
            Some(1),
            [Role::Master, Role::Down],
        ));
        t.observe(&view(2, None, None, [Role::Down, Role::Down]));
        t.observe(&view(3, None, Some(1), [Role::Down, Role::Down]));
        assert!(!kinds(&t).contains(&EventKind::GenerationChanged));
    }

    #[test]
    fn keeps_the_last_500_and_filters_by_id() {
        let t = Timeline::new();
        for i in 0..520 {
            t.record_action(i, Some(0), None, format!("a{i}"));
        }
        let all = t.events_since(0);
        assert_eq!(all.len(), MAX_EVENTS);
        assert_eq!(all[0].id, 21);
        assert_eq!(all.last().unwrap().id, 520);
        assert_eq!(t.events_since(518).len(), 2);
    }
}
