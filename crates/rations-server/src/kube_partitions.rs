//! The Kubernetes implementation of [`PartitionStore`]: adds a partition to a release of the Helm
//! chart, by a `ConfigMap`, a `Service` and a `StatefulSet` that the chart does not have.
//!
//! **Whose partition it is.** Those below `partitions` of `<name>-layout`, the chart's `ConfigMap`,
//! are Helm's and never touched. That one is read again right before each write, and without it
//! nothing is made: `helm upgrade` writes it before it creates a `StatefulSet`. `helm uninstall`
//! deletes the `StatefulSet`s, then the controller, and the layout after both, so a controller that is
//! just ending may still add; [`KubePartitionStore::remove_added`] waits for that.
//!
//! An object `<name>-p<n>` counts only with the labels of the chart, which name the release and the
//! partition: the client `Service` of another release in the namespace may have the same name.
//!
//! **The state** is in `<name>-layout-added`: `partitions`, how many there are to be; `pods`, the
//! addresses of all their pods, as `--layout-peers` takes them (the pods of the added partitions read
//! both); `verdicts`, the [`Verdicts`] as `partition:slots:bytes`, separated by commas. A write
//! carries the `resourceVersion` it read, so of two controllers one adds. It is written before the
//! `Service` and the `StatefulSet`, so that whoever comes next knows what is missing.
//!
//! **What it makes** is in `<name>-partition-template`, which the chart renders: `service` and
//! `statefulset` as JSON, and `pods`, with [`PLACEHOLDER`] for the number of the partition.
//!
//! **What it changes.** Each `Service` and `StatefulSet` has the hash of the filled-in template that it
//! was made from. [`KubePartitionStore`] compares it with that of now at every look, so a change also
//! arrives if no controller ran when it was made, or if one died half way. `<name>-layout-added` goes
//! first, because a new pod writes the addresses it reads there into the slot table.
//!
//! **When it waits.** A change of a `StatefulSet` that could stop the only pod with the keys is held
//! back until another one has them (`kube_rollout.rs`).
//!
//! None of the three gets an owner reference: Kubernetes would delete a partition with its keys as
//! soon as the owner is deleted or made anew.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Debug};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{stream, StreamExt};
use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::{ConfigMap, Service};
use k8s_openapi::serde::de::DeserializeOwned;
use k8s_openapi::serde_json::{self, json, Value};
use kube::api::{Api, DeleteParams, Patch, PatchParams, PostParams, Preconditions};
use kube::{Client, Resource, ResourceExt};
use parking_lot::Mutex;
use tokio::time::{sleep, Instant};

use crate::controller::{PartitionStore, PartitionStoreError, Partitions};
use crate::grow::{Verdict, Verdicts};
use crate::kube_rollout::{up_to_date, Rollout};
use crate::kube_slots::{limited, table_of};
use crate::pb;
use crate::slots::{format_pods, parse_pods, SLOTS};

/// Stands for the number of the partition in the template of the chart.
pub const PLACEHOLDER: &str = "__PARTITION__";

const PARTITIONS: &str = "partitions";
const PODS: &str = "pods";
const VERDICTS: &str = "verdicts";

/// The name under which Kubernetes keeps what the controller has set.
const MANAGER: &str = "rations-controller";

/// Argo CD takes objects with the label of an application that are not in its source for leftovers.
const ARGO: [(&str, &str); 2] = [
    ("argocd.argoproj.io/sync-options", "Prune=false"),
    ("argocd.argoproj.io/compare-options", "IgnoreExtraneous"),
];

/// The labels that say whose partition an object is.
const RELEASE_LABEL: &str = "app.kubernetes.io/instance";
const PARTITION_LABEL: &str = "rations.io/partition";

/// The hash of the filled-in template that the object was made from.
const TEMPLATE_HASH: &str = "rations.io/template-hash";

/// How many partitions are looked after together.
const AT_ONCE: usize = 8;

/// The uninstall ends when it has found nothing for so long: a controller that is just ending may
/// have one write under way.
const QUIET: Duration = Duration::from_secs(10);
/// How long the uninstall waits before it looks again.
const PAUSE: Duration = Duration::from_secs(1);

/// After so long without a ready pod nobody has the keys. For less, a pod that has them all may just
/// not be ready, such as a master that could not renew its lease for a moment.
const NOBODY: Duration = Duration::from_secs(60);

/// Asks for the status of the cluster; `None`: no answer.
type AskStatus =
    Arc<dyn Fn() -> BoxFuture<'static, Option<pb::ClusterStatusResponse>> + Send + Sync>;

type Result<T> = std::result::Result<T, PartitionStoreError>;

/// The partitions of one release of the Helm chart.
#[derive(Clone)]
pub struct KubePartitionStore {
    configs: Api<ConfigMap>,
    services: Api<Service>,
    sets: Api<StatefulSet>,
    namespace: String,
    name: String,
    release: String,
    ask: Option<AskStatus>,
    /// Since when no pod of a partition is ready, if a change of it waits.
    unready: Arc<Mutex<BTreeMap<u32, Instant>>>,
}

impl Debug for KubePartitionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubePartitionStore")
            .field("namespace", &self.namespace)
            .field("name", &self.name)
            .field("release", &self.release)
            .finish_non_exhaustive()
    }
}

/// What the chart says about its own partitions.
#[derive(Debug, Eq, PartialEq)]
struct Layout {
    partitions: u32,
    pods: Vec<Vec<String>>,
}

/// All that the count of the partitions comes from.
struct Found {
    layout: Layout,
    added: Option<ConfigMap>,
    /// The count in `added`.
    count: u32,
    held: Partitions,
}

/// The partition with [`PLACEHOLDER`] as its number.
struct Template {
    service: String,
    set: String,
    pods: String,
}

impl Template {
    /// The addresses of the pods of all `partitions`: those of the chart, then the added ones.
    fn pods(&self, layout: &Layout, partitions: u32) -> String {
        let mut pods = layout.pods.clone();
        for number in layout.partitions..partitions {
            pods.extend(parse_pods(&fill(&self.pods, number)));
        }
        format_pods(&pods)
    }
}

fn fill(template: &str, number: u32) -> String {
    template.replace(PLACEHOLDER, &number.to_string())
}

/// FNV-1a with 64 bits. It is stored, so it must be the same in every version of the controller.
fn hash(text: &str) -> String {
    let step = |hash: u64, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    format!("{:016x}", text.bytes().fold(0xcbf2_9ce4_8422_2325, step))
}

fn failed(why: impl Into<String>) -> PartitionStoreError {
    PartitionStoreError(why.into())
}

fn error(e: kube::Error) -> PartitionStoreError {
    match e {
        // It names the right that is missing, if that is why.
        kube::Error::Api(status) if !status.message.is_empty() => failed(status.message),
        e => failed(e.to_string()),
    }
}

/// The answer to `request`, or an error if it takes too long.
async fn answer<T>(request: impl Future<Output = kube::Result<T>>) -> Result<kube::Result<T>> {
    limited(request).await.map_err(|e| failed(e.0))
}

async fn get<K>(api: &Api<K>, name: &str) -> Result<Option<K>>
where
    K: Clone + DeserializeOwned + Debug,
{
    answer(api.get_opt(name)).await?.map_err(error)
}

/// What a deletion came to.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Deletion {
    Done,
    /// There was none.
    Missing,
    /// The object is not the one that was `seen`.
    Changed,
}

/// Deletes the object, if it is still the one that was `seen`.
async fn delete<K>(api: &Api<K>, name: &str, seen: Preconditions) -> Result<Deletion>
where
    K: Clone + DeserializeOwned + Debug,
{
    let params = DeleteParams::background().preconditions(seen);
    match answer(api.delete_opt(name, &params)).await? {
        Ok(Some(_)) => Ok(Deletion::Done),
        Ok(None) => Ok(Deletion::Missing),
        Err(kube::Error::Api(status)) if status.code == 409 => Ok(Deletion::Changed),
        Err(e) => Err(error(e)),
    }
}

/// What has the name of an object of a partition.
enum Seen<K> {
    Missing,
    /// It is of the partition.
    Own(K),
    /// It belongs to something else; this says what it is.
    Foreign(String),
}

fn uid<K: Resource>(seen: Seen<K>) -> Seen<String> {
    match seen {
        Seen::Missing => Seen::Missing,
        Seen::Own(object) => Seen::Own(object.uid().unwrap_or_default()),
        Seen::Foreign(what) => Seen::Foreign(what),
    }
}

/// Whether the object was made from this template, filled in.
fn is_of<K: Resource>(object: &K, filled: &str) -> bool {
    object.annotations().get(TEMPLATE_HASH) == Some(&hash(filled))
}

/// What came of an attempt to make or change an object.
enum Applied {
    /// It is as the template says, or left to Helm or to the next look.
    Done,
    /// Kubernetes did not take it, for this reason.
    Refused(String),
}

/// Whether the object is there to stay.
fn stays<K: Resource>(object: &Option<K>) -> bool {
    object
        .as_ref()
        .is_some_and(|object| object.meta().deletion_timestamp.is_none())
}

fn value<'a>(object: &'a ConfigMap, key: &str) -> Result<&'a str> {
    let found = object.data.as_ref().and_then(|data| data.get(key));
    let missing = || {
        failed(format!(
            "the ConfigMap {} has no `{key}`",
            object.name_any()
        ))
    };
    found.map(String::as_str).ok_or_else(missing)
}

fn count_in(object: &ConfigMap) -> Result<u32> {
    let count = value(object, PARTITIONS)?.trim().parse().ok();
    let count = count.filter(|count| (1..=SLOTS).contains(count));
    count.ok_or_else(|| {
        let name = object.name_any();
        failed(format!(
            "`{PARTITIONS}` in the ConfigMap {name} is not a number from 1 to {SLOTS}"
        ))
    })
}

fn format_verdicts(verdicts: &Verdicts) -> String {
    let text =
        |(partition, v): (&u32, &Verdict)| format!("{partition}:{}:{}", v.slots, v.data_bytes);
    verdicts.iter().map(text).collect::<Vec<_>>().join(",")
}

fn parse_verdicts(text: &str) -> Option<Verdicts> {
    let verdict = |text: &str| {
        let mut parts = text.trim().split(':');
        let partition = parts.next()?.parse().ok()?;
        let slots = parts.next()?.parse().ok()?;
        let data_bytes = parts.next()?.parse().ok()?;
        parts
            .next()
            .is_none()
            .then_some((partition, Verdict { slots, data_bytes }))
    };
    let parts = text.split(',').filter(|part| !part.trim().is_empty());
    parts.map(verdict).collect()
}

impl KubePartitionStore {
    /// The store of the objects called `name` in `namespace`, which Helm's `release` made.
    pub fn new(
        client: Client,
        namespace: &str,
        name: impl Into<String>,
        release: impl Into<String>,
    ) -> Self {
        Self {
            configs: Api::namespaced(client.clone(), namespace),
            services: Api::namespaced(client.clone(), namespace),
            sets: Api::namespaced(client, namespace),
            namespace: namespace.to_owned(),
            name: name.into(),
            release: release.into(),
            ask: None,
            unready: Arc::default(),
        }
    }

    /// Asks `ask` for the status of the cluster before it changes a `StatefulSet` that has a ready pod
    /// and more than one in all. Without an answer such a change waits, because it could stop the
    /// only pod that has the keys.
    pub fn with_status<F>(mut self, ask: impl Fn() -> F + Send + Sync + 'static) -> Self
    where
        F: Future<Output = Option<pb::ClusterStatusResponse>> + Send + 'static,
    {
        self.ask = Some(Arc::new(move || Box::pin(ask())));
        self
    }

    fn layout_name(&self) -> String {
        format!("{}-layout", self.name)
    }

    fn added_name(&self) -> String {
        format!("{}-layout-added", self.name)
    }

    fn partition_name(&self, number: u32) -> String {
        format!("{}-p{number}", self.name)
    }

    /// Looks at one object of partition `number`.
    async fn seen<K>(&self, api: &Api<K>, number: u32) -> Result<Seen<K>>
    where
        K: Resource<DynamicType = ()> + Clone + DeserializeOwned + Debug,
    {
        let name = self.partition_name(number);
        let Some(object) = get(api, &name).await? else {
            return Ok(Seen::Missing);
        };
        let has = |label, value: &str| object.labels().get(label).is_some_and(|v| v == value);
        if has(RELEASE_LABEL, &self.release) && has(PARTITION_LABEL, &number.to_string()) {
            return Ok(Seen::Own(object));
        }
        Ok(Seen::Foreign(format!("the {} {name}", K::kind(&()))))
    }

    async fn layout(&self) -> Result<Layout> {
        let name = self.layout_name();
        let object = get(&self.configs, &name).await?;
        let object = object.filter(|object| object.metadata.deletion_timestamp.is_none());
        let object = object.ok_or_else(|| {
            failed(format!(
                "the ConfigMap {name} of the Helm chart is missing, so nothing is added"
            ))
        })?;
        let partitions = count_in(&object)?;
        let pods = parse_pods(value(&object, PODS)?);
        if pods.len() != partitions as usize {
            return Err(failed(format!(
                "the ConfigMap {name} has the pods of {} partitions, not of {partitions}",
                pods.len()
            )));
        }
        Ok(Layout { partitions, pods })
    }

    async fn found(&self) -> Result<Found> {
        let slots = get(&self.configs, &format!("{}-slots", self.name)).await?;
        let table = slots.as_ref().map(table_of).transpose();
        let table = table.map_err(|e| failed(e.0))?.flatten();
        let listed = table.map_or(0, |table| table.partitions());
        let added = get(&self.configs, &self.added_name()).await?;
        let (count, verdicts) = match &added {
            None => (0, Verdicts::new()),
            Some(object) => {
                let verdicts = object.data.as_ref().and_then(|data| data.get(VERDICTS));
                let verdicts = parse_verdicts(verdicts.map_or("", String::as_str));
                let bad = || {
                    let name = self.added_name();
                    failed(format!(
                        "`{VERDICTS}` in the ConfigMap {name} is not like `0:2520:1000`"
                    ))
                };
                (count_in(object)?, verdicts.ok_or_else(bad)?)
            }
        };
        let layout = self.layout().await?;
        let wanted = layout.partitions.max(listed).max(count);
        Ok(Found {
            layout,
            added,
            count,
            held: Partitions { wanted, verdicts },
        })
    }

    async fn template(&self) -> Result<Template> {
        let name = format!("{}-partition-template", self.name);
        let object = get(&self.configs, &name).await?;
        let object = object
            .ok_or_else(|| failed(format!("the ConfigMap {name} of the Helm chart is missing")))?;
        let text = |key| value(&object, key).map(str::to_owned);
        Ok(Template {
            service: text("service")?,
            set: text("statefulset")?,
            pods: text(PODS)?,
        })
    }

    /// Writes `next` into the controller's `ConfigMap`, on top of what was `found`. `false` if that
    /// or the layout of the chart has changed since.
    async fn write_added(&self, found: &Found, next: &Partitions, pods: String) -> Result<bool> {
        let mut object = found.added.clone().unwrap_or_default();
        object.metadata.name = Some(self.added_name());
        for (key, value) in ARGO {
            let annotations = object.metadata.annotations.get_or_insert_default();
            annotations.insert(key.to_owned(), value.to_owned());
        }
        object.data = Some(BTreeMap::from([
            (PARTITIONS.to_owned(), next.wanted.to_string()),
            (PODS.to_owned(), pods),
            (VERDICTS.to_owned(), format_verdicts(&next.verdicts)),
        ]));
        if self.layout().await? != found.layout {
            return Ok(false);
        }
        let params = PostParams::default();
        let written = match found.added {
            Some(_) => answer(self.configs.replace(&self.added_name(), &params, &object)).await?,
            None => answer(self.configs.create(&params, &object)).await?,
        };
        match written {
            Ok(_) => Ok(true),
            Err(kube::Error::Api(status)) if status.code == 409 => Ok(false),
            Err(e) => Err(error(e)),
        }
    }

    /// Makes one object of partition `number` from its `template`, or changes the `own` one that was
    /// seen, unless the partition is Helm's by now.
    async fn apply<K>(
        &self,
        api: &Api<K>,
        template: &str,
        number: u32,
        own: Option<&K>,
    ) -> Result<Applied>
    where
        K: Resource<DynamicType = ()> + Clone + DeserializeOwned + Debug,
    {
        let name = self.partition_name(number);
        let bad = |why: String| {
            failed(format!(
                "the template of the Helm chart is not valid: {why}"
            ))
        };
        let filled = fill(template, number);
        if own.is_some_and(|own| is_of(own, &filled)) {
            return Ok(Applied::Done);
        }
        let mut object: Value = serde_json::from_str(&filled).map_err(|e| bad(e.to_string()))?;
        if object["metadata"]["name"] != json!(name) {
            return Err(bad(format!("it does not make {name}")));
        }
        let annotations = &object["metadata"]["annotations"];
        if !annotations.is_object() && !annotations.is_null() {
            return Err(bad(format!("the annotations of {name} are no object")));
        }
        let hash = hash(&filled);
        // By the first two, and the label that the template has, Helm takes the object over.
        let more = [
            ("meta.helm.sh/release-name", self.release.as_str()),
            ("meta.helm.sh/release-namespace", self.namespace.as_str()),
            (TEMPLATE_HASH, hash.as_str()),
        ];
        for (key, value) in ARGO.into_iter().chain(more) {
            object["metadata"]["annotations"][key] = json!(value);
        }
        let mut params = PatchParams::apply(MANAGER);
        // A new one is not forced: what another one has made meanwhile stays. A change is, because the
        // values of the chart count, not what somebody has set by hand; but only on top of what was
        // seen, so never on top of what Helm has made of it since.
        if let Some(own) = own {
            params = params.force();
            object["metadata"]["resourceVersion"] = json!(own.resource_version());
        }
        if self.layout().await?.partitions > number {
            return Ok(Applied::Done);
        }
        let kind = object["kind"].as_str().unwrap_or_default();
        match answer(api.patch(&name, &params, &Patch::Apply(&object))).await? {
            Ok(_) => {
                let did = own.map_or("made", |_| "changed");
                eprintln!("rations-controller: {did} the {kind} {name}");
                Ok(Applied::Done)
            }
            Err(kube::Error::Api(status)) if own.is_some() && status.code == 409 => {
                Ok(Applied::Done)
            }
            Err(e @ kube::Error::Api(_)) => Ok(Applied::Refused(format!(
                "the {kind} {name}: {}",
                error(e).0
            ))),
            Err(e) => Err(error(e)),
        }
    }

    /// Makes one object of partition `number` if it is missing, and changes it if the template has
    /// changed. Returns why Kubernetes refused a change; to make none is an error.
    async fn bring<K>(
        &self,
        api: &Api<K>,
        template: &str,
        number: u32,
        seen: &Seen<K>,
    ) -> Result<Option<String>>
    where
        K: Resource<DynamicType = ()> + Clone + DeserializeOwned + Debug,
    {
        let own = match seen {
            Seen::Own(own) => Some(own),
            Seen::Missing | Seen::Foreign(_) => None,
        };
        match self.apply(api, template, number, own).await? {
            Applied::Done => Ok(None),
            Applied::Refused(why) if own.is_some() => Ok(Some(why)),
            Applied::Refused(why) => Err(failed(format!("cannot make {why}"))),
        }
    }

    /// Why the `StatefulSet` of partition `number` that was `seen` cannot be changed yet, if it is to be:
    /// that could stop the only pod that has the keys.
    ///
    /// The status is asked for after the object was seen, and the change goes only on top of that
    /// object, so what Kubernetes does to the pods in between stops the change.
    async fn held(&self, template: &str, number: u32, seen: &Seen<StatefulSet>) -> Option<String> {
        let Seen::Own(set) = seen else { return None };
        let filled = fill(template, number);
        let rollout = Rollout::of(set);
        if is_of(set, &filled) || rollout.is_single() || rollout.pods == 0 {
            self.unready.lock().remove(&number);
            return None;
        }
        let name = self.partition_name(number);
        if rollout.ready == 0 {
            let since = *self
                .unready
                .lock()
                .entry(number)
                .or_insert_with(Instant::now);
            return (since.elapsed() < NOBODY).then(|| {
                format!("the StatefulSet {name} yet: none of its pods is ready, but one may have the keys")
            });
        }
        self.unready.lock().remove(&number);
        // One that is not valid is refused later.
        let object: Value = serde_json::from_str(&filled).unwrap_or_default();
        let replicas = object["spec"]["replicas"].as_u64().unwrap_or(1);
        let status = match &self.ask {
            Some(ask) => ask().await,
            None => None,
        };
        let partitions = status.map(|status| status.partitions).unwrap_or_default();
        let status = partitions.iter().find(|status| status.partition == number);
        let up = status
            .map(|status| up_to_date(status, &name))
            .unwrap_or_default();
        let replicas = u32::try_from(replicas).unwrap_or(u32::MAX);
        (!rollout.keeps_keys(replicas, &up)).then(|| {
            format!("the StatefulSet {name} yet: that could stop the only pod that has its keys")
        })
    }

    /// Brings both objects of partition `number` to what the template says. Returns the changes that
    /// Kubernetes refused.
    async fn look_after(&self, template: &Template, number: u32) -> Result<Vec<String>> {
        let service = self.seen(&self.services, number);
        let set = self.seen(&self.sets, number);
        let (service, set) = tokio::try_join!(service, set)?;
        // Without both its pods cannot be reached or do not run, so it gets neither.
        if let (Seen::Foreign(what), _) | (_, Seen::Foreign(what)) = (&service, &set) {
            return Err(failed(format!(
                "{what} is there, but not of release {}, so its partition cannot be made",
                self.release
            )));
        }
        let service = self.bring(&self.services, &template.service, number, &service);
        let service = service.await?;
        let set = match self.held(&template.set, number, &set).await {
            Some(why) => Some(why),
            None => {
                let refused = self.bring(&self.sets, &template.set, number, &set).await;
                // The next change waits anew, unless this one has certainly not reached the pods.
                if !matches!(refused, Ok(Some(_))) {
                    self.unready.lock().remove(&number);
                }
                refused?
            }
        };
        Ok(service.into_iter().chain(set).collect())
    }

    /// What says that the release is not uninstalled.
    async fn runs(&self) -> Result<Option<String>> {
        let name = self.layout_name();
        if stays(&get(&self.configs, &name).await?) {
            return Ok(Some(format!("the ConfigMap {name}")));
        }
        let name = self.partition_name(0);
        let runs = stays(&get(&self.sets, &name).await?);
        Ok(runs.then(|| format!("the StatefulSet {name}")))
    }

    /// Deletes the partitions that a controller has added, after `helm uninstall`, and says what it
    /// did. Returns when it has found nothing for 10 s. Volumes, leases and the slot table stay, and so
    /// does what has the name of a partition but not its labels.
    ///
    /// Deletes nothing while the layout of the chart or the `StatefulSet` of partition 0 is there:
    /// the cluster runs.
    pub async fn remove_added(&self) -> Result<String> {
        let mut count = 0;
        let mut removed = BTreeSet::new();
        let mut foreign = BTreeSet::new();
        let mut quiet = Instant::now();
        loop {
            let added = get(&self.configs, &self.added_name()).await?;
            let now = added.as_ref().map(count_in).transpose()?.unwrap_or(0);
            if let Some(what) = self.runs().await? {
                return Ok(running(&what, removed.len()));
            }
            let mut found = now > count;
            count = count.max(now);
            for number in 1..count {
                let name = self.partition_name(number);
                for set in [true, false] {
                    let seen = match set {
                        true => uid(self.seen(&self.sets, number).await?),
                        false => uid(self.seen(&self.services, number).await?),
                    };
                    let uid = match seen {
                        Seen::Missing => continue,
                        Seen::Own(uid) => uid,
                        Seen::Foreign(what) => {
                            foreign.insert(what);
                            continue;
                        }
                    };
                    if let Some(what) = self.runs().await? {
                        return Ok(running(&what, removed.len()));
                    }
                    let seen = Preconditions {
                        uid: Some(uid),
                        resource_version: None,
                    };
                    let deletion = match set {
                        true => delete(&self.sets, &name, seen).await?,
                        false => delete(&self.services, &name, seen).await?,
                    };
                    found |= deletion != Deletion::Missing;
                    if set && deletion == Deletion::Done {
                        removed.insert(number);
                    }
                }
            }
            if found {
                quiet = Instant::now();
            } else if quiet.elapsed() >= QUIET {
                // Last, because it says what there is to delete, if this has to start again.
                if let Some(added) = added {
                    if let Some(what) = self.runs().await? {
                        return Ok(running(&what, removed.len()));
                    }
                    let seen = Preconditions {
                        uid: None,
                        resource_version: added.resource_version(),
                    };
                    let deletion = delete(&self.configs, &self.added_name(), seen).await?;
                    if deletion == Deletion::Changed {
                        quiet = Instant::now();
                        continue;
                    }
                }
                let mut says = format!("deleted {} added partitions", removed.len());
                if !foreign.is_empty() {
                    let foreign = foreign.into_iter().collect::<Vec<_>>().join(", ");
                    says += &format!("; left {foreign}: not of release {}", self.release);
                }
                return Ok(says);
            }
            sleep(PAUSE).await;
        }
    }
}

fn running(what: &str, removed: usize) -> String {
    let what = format!("{what} is there, so the cluster is not uninstalled");
    match removed {
        0 => format!("{what}: nothing is deleted"),
        _ => format!("{what}: nothing more is deleted, after {removed} partitions"),
    }
}

#[tonic::async_trait]
impl PartitionStore for KubePartitionStore {
    async fn read(&self) -> Result<Partitions> {
        Ok(self.found().await?.held)
    }

    async fn replace(&self, read: &Partitions, next: &Partitions) -> Result<bool> {
        let found = self.found().await?;
        if found.held != *read {
            return Ok(false);
        }
        let pods = self.template().await?.pods(&found.layout, next.wanted);
        self.write_added(&found, next, pods).await
    }

    async fn complete(&self) -> Result<Vec<String>> {
        let found = self.found().await?;
        let wanted = found.held.wanted;
        let own = found.layout.partitions..wanted;
        if own.is_empty() {
            return Ok(Vec::new());
        }
        let template = self.template().await?;
        // First, because the new pods read this one when they start.
        let pods = template.pods(&found.layout, wanted);
        let told = found.added.as_ref().map(|added| value(added, PODS));
        if found.count != wanted || !matches!(told, Some(Ok(told)) if told == pods) {
            let written = self.write_added(&found, &found.held, pods).await?;
            if !written {
                return Err(failed("another controller or Helm was faster"));
            }
        }
        // Each request has a time limit of its own, and what fails for one partition stops no other.
        let looks = stream::iter(own).map(|number| self.look_after(&template, number));
        let looks: Vec<_> = looks.buffered(AT_ONCE).collect().await;
        let (mut refused, mut failures) = (Vec::new(), Vec::new());
        for look in looks {
            match look {
                Ok(changes) => refused.extend(changes),
                Err(e) if failures.contains(&e.0) => {}
                Err(e) => failures.push(e.0),
            }
        }
        if failures.is_empty() {
            return Ok(refused);
        }
        failures.extend(refused.iter().map(|why| format!("cannot change {why}")));
        Err(failed(failures.join("; ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Another hash would change every added partition once when the controller is upgraded.
    #[test]
    fn the_hash_stays_the_same() {
        assert_eq!(hash(""), "cbf29ce484222325");
        assert_eq!(hash("foobar"), "85944171f73967e8");
    }

    #[test]
    fn verdicts_are_read_as_they_were_written() {
        let verdict = |slots, data_bytes| Verdict { slots, data_bytes };
        let both = Verdicts::from([(0, verdict(2520, u64::MAX)), (12, verdict(1, 0))]);
        for verdicts in [Verdicts::new(), both] {
            assert_eq!(parse_verdicts(&format_verdicts(&verdicts)), Some(verdicts));
        }
        for bad in ["0", "0:1", "0:1:x", "0:1:2:3", "-1:1:2"] {
            assert_eq!(parse_verdicts(bad), None, "{bad}");
        }
    }
}
