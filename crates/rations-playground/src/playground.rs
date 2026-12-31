//! The playground's logic: look at the cluster, keep the timeline, run failure actions.
//! It talks to the outside only through [`KubeApi`] and [`StatusSource`].

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::future::join_all;
use parking_lot::Mutex;

use crate::model::{ActionOutcome, ClusterView, EventList, Failure, MinioView, Scaled};
use crate::ports::{KubeApi, PortError, StatusSource};
use crate::settings::Settings;
use crate::timeline::Timeline;
use crate::view::{build_view, Inputs};

/// Why an action or a look at the cluster failed; the API maps it to an HTTP status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaygroundError {
    /// The pod or partition does not exist (404).
    NotFound(String),
    /// The action cannot run in the cluster's current state (409).
    Conflict(String),
    /// Kubernetes did not do what was asked (502).
    Kube(String),
    /// The request body could not be understood (400).
    BadRequest(String),
}

impl fmt::Display for PlaygroundError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(m) | Self::Conflict(m) | Self::Kube(m) | Self::BadRequest(m) => {
                f.write_str(m)
            }
        }
    }
}

impl std::error::Error for PlaygroundError {}

impl From<PortError> for PlaygroundError {
    fn from(e: PortError) -> Self {
        Self::Kube(e.0)
    }
}

/// How the playground tells the time (Unix milliseconds); tests fix it.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The system clock.
pub fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    })
}

/// What an action was asked to do. The optional `grace_seconds` is the pod's termination
/// grace period: absent keeps the pod's own, `0` kills it as soon as the kubelet allows
/// (a fast kill: the kubelet still sends SIGTERM first, so the server hands the lease
/// over; it is not a crash with a lease expiry).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grace(pub Option<u32>);

/// The playground: shared by the web handlers and the background poller.
pub struct Playground {
    settings: Settings,
    kube: Arc<dyn KubeApi>,
    status: Arc<dyn StatusSource>,
    clock: Clock,
    timeline: Timeline,
    /// The latest view and when it was taken.
    latest: Mutex<Option<(Instant, ClusterView)>>,
    /// Held for a whole look, so looks are observed in the order they were made.
    looking: tokio::sync::Mutex<()>,
    /// A view younger than this is served from the cache.
    max_age: Duration,
}

impl fmt::Debug for Playground {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Playground")
            .field("release", &self.settings.release)
            .field("namespace", &self.settings.namespace)
            .finish_non_exhaustive()
    }
}

impl Playground {
    /// A playground over the given Kubernetes and status access. A cluster view younger
    /// than `max_age` is reused, so many open browsers cost the cluster one look.
    pub fn new(
        settings: Settings,
        kube: Arc<dyn KubeApi>,
        status: Arc<dyn StatusSource>,
        clock: Clock,
        max_age: Duration,
    ) -> Self {
        Self {
            settings,
            kube,
            status,
            clock,
            timeline: Timeline::new(),
            latest: Mutex::new(None),
            looking: tokio::sync::Mutex::new(()),
            max_age,
        }
    }

    /// The settings the playground runs with.
    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// The events with an id above `since`.
    pub fn events(&self, since: u64) -> EventList {
        EventList {
            events: self.timeline.events_since(since),
        }
    }

    /// The cluster now (a cached view if one is fresh): asks Kubernetes and every pod,
    /// and records what changed since the last look in the timeline. A pod that does not
    /// answer is `down`; only a failing Kubernetes API fails the call.
    pub async fn cluster(&self) -> Result<ClusterView, PlaygroundError> {
        if let Some((at, view)) = &*self.latest.lock() {
            if at.elapsed() < self.max_age {
                return Ok(view.clone());
            }
        }
        self.refresh().await
    }

    /// Looks at the cluster now, whatever the cache holds.
    pub async fn refresh(&self) -> Result<ClusterView, PlaygroundError> {
        let _look = self.looking.lock().await;
        let (pods, statefulsets, leases) = futures::future::join3(
            self.kube.list_pods(),
            self.kube.list_statefulsets(),
            self.kube.list_leases(),
        )
        .await;
        let (pods, statefulsets, leases) = (pods?, statefulsets?, leases?);
        let timeout = Duration::from_millis(self.settings.pod_timeout_ms);
        let asked = pods.iter().filter_map(|pod| {
            let ip = pod.ip.clone()?;
            let status = Arc::clone(&self.status);
            let name = pod.name.clone();
            Some(async move {
                // The source has its own timeout; this one guards a source that has none.
                let answer = match tokio::time::timeout(timeout * 2, status.status(&ip)).await {
                    Ok(answer) => answer,
                    Err(_) => Err(PortError("no answer in time".into())),
                };
                (name, answer)
            })
        });
        let statuses: HashMap<_, _> = join_all(asked).await.into_iter().collect();
        let minio = match self.kube.deployment_replicas(&self.settings.minio).await {
            Ok(replicas) => Some(MinioView {
                deployment: self.settings.minio.clone(),
                desired_replicas: replicas.map(|r| r.0),
                ready_replicas: replicas.map(|r| r.1),
            }),
            Err(_) => None,
        };
        let inputs = Inputs {
            pods,
            statefulsets,
            leases,
            statuses,
            minio,
        };
        let view = build_view(
            &self.settings.release,
            &self.settings.namespace,
            (self.clock)(),
            &inputs,
        );
        self.timeline.observe(&view);
        *self.latest.lock() = Some((Instant::now(), view.clone()));
        Ok(view)
    }

    /// Looks at the cluster every `poll_ms` for as long as the future runs, so the timeline
    /// fills while no browser is open. Errors of the Kubernetes API are skipped.
    pub async fn poll_forever(&self) {
        let mut tick = tokio::time::interval(Duration::from_millis(self.settings.poll_ms.max(50)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let _ = self.refresh().await;
        }
    }

    /// Deletes one rations pod (only pods of the release can be named).
    pub async fn delete_pod(
        &self,
        pod: &str,
        grace: Grace,
    ) -> Result<ActionOutcome, PlaygroundError> {
        let pods = self.kube.list_pods().await?;
        let Some(info) = pods.iter().find(|p| p.name == pod) else {
            return Err(PlaygroundError::NotFound(format!(
                "no rations pod named {pod}"
            )));
        };
        let partition = info.partition;
        self.delete_pods(
            "delete_pod",
            vec![pod.to_owned()],
            grace,
            (Some(partition), Some(pod.to_owned())),
            format!("deleting pod {pod}{}", grace_note(grace)),
        )
        .await
    }

    /// Deletes the pod that is the master of `partition` now.
    pub async fn delete_master(
        &self,
        partition: u32,
        grace: Grace,
    ) -> Result<ActionOutcome, PlaygroundError> {
        let view = self.refresh().await?;
        let Some(p) = view.partitions.iter().find(|p| p.partition == partition) else {
            return Err(PlaygroundError::NotFound(format!(
                "no partition {partition}"
            )));
        };
        let Some(master) = p.master.clone() else {
            return Err(PlaygroundError::Conflict(format!(
                "partition {partition} has no master right now"
            )));
        };
        let detail = format!(
            "deleting the master {master} of partition {partition}{}",
            grace_note(grace)
        );
        self.delete_pods(
            "delete_master",
            vec![master.clone()],
            grace,
            (Some(partition), Some(master)),
            detail,
        )
        .await
    }

    /// Interrupts replication first, then stops the current master renewing its lease.
    pub async fn isolate_master(&self, partition: u32) -> Result<ActionOutcome, PlaygroundError> {
        use crate::model::Role;
        let view = self.refresh().await?;
        let p = view
            .partitions
            .iter()
            .find(|p| p.partition == partition)
            .ok_or_else(|| PlaygroundError::NotFound(format!("no partition {partition}")))?;
        let conflict = || {
            PlaygroundError::Conflict(
                "seed the partition and wait for MinIO, the master and all replicas to catch up"
                    .into(),
            )
        };
        let term = p.term.ok_or_else(conflict)?;
        let master = p.master.as_deref().ok_or_else(conflict)?;
        if p.pods.len() < 2
            || p.master_lsn.unwrap_or(0) == 0
            || p.master_lsn != p.uploaded_lsn
            || view
                .minio
                .as_ref()
                .is_none_or(|m| m.ready_replicas.unwrap_or(0) <= 0)
            || !p.pods.iter().all(|pod| {
                !pod.terminating
                    && if pod.name == master {
                        pod.role == Role::Master
                    } else {
                        pod.role == Role::ReplicaInSync && pod.applied_lsn.unwrap_or(0) > 0
                    }
            })
        {
            return Err(conflict());
        }
        let pods = self.kube.list_pods().await?;
        let ip = |name: &str| {
            pods.iter()
                .find(|pod| pod.name == name && pod.partition == partition && !pod.terminating)
                .and_then(|pod| pod.ip.as_deref())
                .ok_or_else(conflict)
        };
        let master_ip = ip(master)?;
        let mut preparations = Vec::new();
        for replica in p.pods.iter().filter(|pod| pod.name != master) {
            preparations.push(
                self.status
                    .isolate(ip(&replica.name)?, &replica.name, term, false),
            );
        }
        for result in join_all(preparations).await {
            result?;
        }
        self.status.isolate(master_ip, master, term, true).await?;
        let at = (self.clock)();
        self.timeline.record_action(
            at,
            Some(partition),
            Some(master.into()),
            format!("isolated master {master} after every replica lost eligibility"),
        );
        Ok(ActionOutcome {
            action: "isolate_master",
            at_unix_ms: at,
            deleted: vec![],
            failed: vec![],
            scaled: None,
        })
    }

    /// Deletes every pod of `partition`.
    pub async fn delete_partition(
        &self,
        partition: u32,
        grace: Grace,
    ) -> Result<ActionOutcome, PlaygroundError> {
        let pods = self.kube.list_pods().await?;
        let names: Vec<String> = pods
            .iter()
            .filter(|p| p.partition == partition)
            .map(|p| p.name.clone())
            .collect();
        if names.is_empty() {
            return Err(PlaygroundError::NotFound(format!(
                "no pods in partition {partition}"
            )));
        }
        let detail = format!(
            "deleting all {} pods of partition {partition}{}",
            names.len(),
            grace_note(grace)
        );
        self.delete_pods(
            "delete_partition",
            names,
            grace,
            (Some(partition), None),
            detail,
        )
        .await
    }

    /// Deletes every rations pod of the release.
    pub async fn delete_all(&self, grace: Grace) -> Result<ActionOutcome, PlaygroundError> {
        let pods = self.kube.list_pods().await?;
        let names: Vec<String> = pods.iter().map(|p| p.name.clone()).collect();
        if names.is_empty() {
            return Err(PlaygroundError::NotFound(
                "there are no rations pods".into(),
            ));
        }
        let detail = format!(
            "deleting every rations pod ({}){}",
            names.len(),
            grace_note(grace)
        );
        self.delete_pods("delete_all", names, grace, (None, None), detail)
            .await
    }

    /// Stops (`replicas` 0) or starts (1) MinIO by scaling its Deployment: an S3 outage.
    pub async fn scale_minio(&self, replicas: i32) -> Result<ActionOutcome, PlaygroundError> {
        let name = self.settings.minio.clone();
        if self.kube.deployment_replicas(&name).await?.is_none() {
            return Err(PlaygroundError::NotFound(format!(
                "no Deployment named {name} (see --minio)"
            )));
        }
        let (action, verb) = if replicas == 0 {
            ("minio_stop", "stopping")
        } else {
            ("minio_start", "starting")
        };
        let at = (self.clock)();
        self.timeline.record_action(
            at,
            None,
            None,
            format!("{verb} MinIO ({name} scaled to {replicas})"),
        );
        if let Err(e) = self.kube.scale_deployment(&name, replicas).await {
            self.timeline.record_action(
                (self.clock)(),
                None,
                None,
                format!("scaling {name} failed: {e}"),
            );
            return Err(e.into());
        }
        Ok(ActionOutcome {
            action,
            at_unix_ms: at,
            deleted: Vec::new(),
            failed: Vec::new(),
            scaled: Some(Scaled {
                deployment: name,
                replicas,
            }),
        })
    }

    /// Deletes the named pods at once; fails only when none could be deleted. The action is
    /// put on the timeline first, so what it causes comes after it.
    async fn delete_pods(
        &self,
        action: &'static str,
        names: Vec<String>,
        grace: Grace,
        scope: (Option<u32>, Option<String>),
        detail: String,
    ) -> Result<ActionOutcome, PlaygroundError> {
        let at = (self.clock)();
        self.timeline.record_action(at, scope.0, scope.1, detail);
        let results = join_all(
            names
                .iter()
                .map(|name| async { (name.clone(), self.kube.delete_pod(name, grace.0).await) }),
        )
        .await;
        let mut deleted = Vec::new();
        let mut failed = Vec::new();
        for (pod, result) in results {
            match result {
                Ok(()) => deleted.push(pod),
                Err(e) => failed.push(Failure { pod, error: e.0 }),
            }
        }
        if deleted.is_empty() {
            let why = failed.first().map_or_else(
                || "nothing to delete".to_owned(),
                |f| format!("{}: {}", f.pod, f.error),
            );
            self.timeline.record_action(
                (self.clock)(),
                None,
                None,
                format!("{action} failed: {why}"),
            );
            return Err(PlaygroundError::Kube(why));
        }
        Ok(ActionOutcome {
            action,
            at_unix_ms: at,
            deleted,
            failed,
            scaled: None,
        })
    }
}

fn grace_note(grace: Grace) -> String {
    match grace.0 {
        None => String::new(),
        Some(0) => " (killed, no grace period)".to_owned(),
        Some(s) => format!(" (grace period {s} s)"),
    }
}
