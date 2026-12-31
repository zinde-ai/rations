//! The Kubernetes implementation of [`SlotStore`]: the table is a `ConfigMap`, named
//! `<release>-slots` by the Helm chart and made by the first pod that finds none.
//!
//! Its keys: `version`; `slots`, the partition of each slot in order, separated by commas; `pods`,
//! the addresses of the pods, written as `--partition-peers` takes them; `moved`, `true` once slots
//! have changed owner, and not there before; `split`, only while there is one: the partition that
//! gives slots away, the one that gets them, and the slots, as in `0>2:1,4`. A write carries the
//! `resourceVersion` it read, so the API server refuses it on top of a change it did not see.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use futures::StreamExt;
use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{Api, PostParams, WatchEvent, WatchParams};
use kube::Client;
use tokio::time::{sleep, timeout, timeout_at, Instant};

use crate::slot_store::{check_successor, Replaced, SlotStore, SlotStoreError};
use crate::slots::{format_pods, parse_pods, SlotTable, Split};

const VERSION: &str = "version";
const SLOTS: &str = "slots";
const PODS: &str = "pods";
const MOVED: &str = "moved";
const SPLIT: &str = "split";

/// The longest a single request may take.
const REQUEST: Duration = Duration::from_secs(5);
/// How long one watch lasts, in seconds, before a new one starts.
const WATCH_SECS: u32 = 30;
/// How long to wait before a new watch, or before looking again for a table that is not there.
const PAUSE: Duration = Duration::from_millis(500);
/// How often a write is tried when the object changes but the table in it does not.
const ATTEMPTS: usize = 5;

/// A slot table kept in a Kubernetes `ConfigMap`.
#[derive(Clone)]
pub struct KubeSlotStore {
    api: Api<ConfigMap>,
    name: String,
}

impl fmt::Debug for KubeSlotStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubeSlotStore")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl KubeSlotStore {
    /// The store in the `ConfigMap` called `name` in `namespace`. The first write creates it.
    pub fn new(client: Client, namespace: &str, name: impl Into<String>) -> Self {
        Self {
            api: Api::namespaced(client, namespace),
            name: name.into(),
        }
    }

    async fn get(&self) -> Result<Option<ConfigMap>, SlotStoreError> {
        limited(self.api.get_opt(&self.name)).await?.map_err(error)
    }

    /// Watches the object from what `seen` shows until it holds a table above `version`; `None` if
    /// the watch ended first.
    async fn watch(
        &self,
        seen: &ConfigMap,
        version: u64,
    ) -> Result<Option<SlotTable>, SlotStoreError> {
        // The field selector is also what lets a Role limit the watch to this one object.
        let params = WatchParams::default()
            .fields(&format!("metadata.name={}", self.name))
            .timeout(WATCH_SECS);
        let from = seen.metadata.resource_version.as_deref().unwrap_or("0");
        // The API server ends the watch; the deadline is for a connection that broke silently.
        let deadline = Instant::now() + Duration::from_secs(WATCH_SECS.into()) + REQUEST;
        let events = limited(self.api.watch(&params, from))
            .await?
            .map_err(error)?;
        let mut events = std::pin::pin!(events);
        while let Ok(Some(event)) = timeout_at(deadline, events.next()).await {
            match event.map_err(error)? {
                WatchEvent::Added(object) | WatchEvent::Modified(object) => {
                    let table = table_of(&object)?;
                    if let Some(table) = table.filter(|t| t.version() > version) {
                        return Ok(Some(table));
                    }
                }
                WatchEvent::Bookmark(_) => {}
                // Read the object again: it is gone, or the watch started too far back.
                WatchEvent::Deleted(_) | WatchEvent::Error(_) => break,
            }
        }
        Ok(None)
    }
}

/// `request`, or an error if it takes longer than [`REQUEST`].
pub(crate) async fn limited<T>(request: impl Future<Output = T>) -> Result<T, SlotStoreError> {
    let late = |_| SlotStoreError("the Kubernetes API does not answer".to_owned());
    timeout(REQUEST, request).await.map_err(late)
}

fn error(e: kube::Error) -> SlotStoreError {
    SlotStoreError(e.to_string())
}

/// The table in `object`; `None` if the object is empty.
pub(crate) fn table_of(object: &ConfigMap) -> Result<Option<SlotTable>, SlotStoreError> {
    let Some(data) = object.data.as_ref().filter(|data| !data.is_empty()) else {
        return Ok(None);
    };
    let bad = |what: &str| {
        let name = object.metadata.name.as_deref().unwrap_or_default();
        SlotStoreError(format!("the ConfigMap {name} is not valid: {what}"))
    };
    let value = |key: &str| data.get(key).ok_or_else(|| bad(&format!("no key `{key}`")));
    let version = value(VERSION)?
        .trim()
        .parse()
        .map_err(|_| bad("`version` is not a number"))?;
    let slots = value(SLOTS)?
        .split(',')
        .map(|partition| partition.trim().parse())
        .collect::<Result<_, _>>()
        .map_err(|_| bad("`slots` is not a list of numbers"))?;
    let pods = parse_pods(value(PODS)?);
    let table = SlotTable::new(version, slots, pods).map_err(|e| bad(&e.0))?;
    let table = match data.get(MOVED).map(|moved| moved.trim()) {
        None | Some("false") => table,
        Some("true") => table.since_moved(),
        Some(_) => return Err(bad("`moved` is neither `true` nor `false`")),
    };
    Ok(Some(match data.get(SPLIT) {
        None => table,
        Some(text) => {
            let split = parse_split(text).ok_or_else(|| bad("`split` is not like `0>2:1,4`"))?;
            table.splitting(split).map_err(|e| bad(&e.0))?
        }
    }))
}

/// The split in a text like `0>2:1,4`.
fn parse_split(text: &str) -> Option<Split> {
    let (partitions, slots) = text.trim().split_once(':')?;
    let (from, to) = partitions.split_once('>')?;
    Some(Split {
        from: from.parse().ok()?,
        to: to.parse().ok()?,
        slots: slots
            .split(',')
            .map(|slot| slot.parse().ok())
            .collect::<Option<_>>()?,
    })
}

fn join(numbers: &[u32]) -> String {
    let numbers: Vec<String> = numbers.iter().map(u32::to_string).collect();
    numbers.join(",")
}

fn data_of(table: &SlotTable) -> BTreeMap<String, String> {
    let mut data = BTreeMap::from([
        (VERSION.to_owned(), table.version().to_string()),
        (SLOTS.to_owned(), join(table.slots())),
        (PODS.to_owned(), format_pods(table.pods())),
    ]);
    if table.has_moved() {
        data.insert(MOVED.to_owned(), true.to_string());
    }
    if let Some(Split { from, to, slots }) = table.split() {
        data.insert(SPLIT.to_owned(), format!("{from}>{to}:{}", join(slots)));
    }
    data
}

#[tonic::async_trait]
impl SlotStore for KubeSlotStore {
    async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
        match self.get().await? {
            Some(object) => table_of(&object),
            None => Ok(None),
        }
    }

    async fn newer(&self, version: u64) -> Result<SlotTable, SlotStoreError> {
        loop {
            if let Some(object) = self.get().await? {
                let table = table_of(&object)?.filter(|t| t.version() > version);
                if let Some(table) = table {
                    return Ok(table);
                }
                if let Some(table) = self.watch(&object, version).await? {
                    return Ok(table);
                }
            }
            sleep(PAUSE).await;
        }
    }

    async fn replace(
        &self,
        read: Option<u64>,
        table: &SlotTable,
    ) -> Result<Replaced, SlotStoreError> {
        check_successor(read, table)?;
        for _ in 0..ATTEMPTS {
            let object = self.get().await?;
            let held = object.as_ref().map(table_of).transpose()?.flatten();
            match held {
                Some(held) if Some(held.version()) != read => return Ok(Replaced::Lost(held)),
                None if read.is_some() => {
                    return Err(SlotStoreError("the table is gone".to_owned()));
                }
                _ => {}
            }
            let params = PostParams::default();
            let written = match object {
                Some(mut object) => {
                    object.data = Some(data_of(table));
                    limited(self.api.replace(&self.name, &params, &object)).await?
                }
                None => {
                    let mut object = ConfigMap::default();
                    object.metadata.name = Some(self.name.clone());
                    object.data = Some(data_of(table));
                    limited(self.api.create(&params, &object)).await?
                }
            };
            match written {
                Ok(_) => return Ok(Replaced::Written),
                // Changed or created since it was read: look at what it holds now.
                Err(kube::Error::Api(status)) if status.code == 409 => {}
                Err(e) => return Err(error(e)),
            }
        }
        Err(SlotStoreError(format!(
            "the ConfigMap {} keeps changing",
            self.name
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_remembers_its_split_and_that_its_slots_have_moved() {
        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let one = SlotTable::first(pods[..1].to_vec()).unwrap();
        let waiting = one.with_pods(pods).unwrap();
        let odd: Vec<u32> = (0..crate::SLOTS).filter(|slot| slot % 2 == 1).collect();
        let moved = waiting.with_moved(&odd, 1).unwrap();
        let split = |slots| Split {
            from: 0,
            to: 1,
            slots,
        };
        let splitting = waiting.with_split(split(odd)).unwrap();
        for table in [waiting, splitting, moved] {
            let object = ConfigMap {
                data: Some(data_of(&table)),
                ..ConfigMap::default()
            };
            assert_eq!(data_of(&table).contains_key(MOVED), table.has_moved());
            assert_eq!(table_of(&object).unwrap(), Some(table));
        }
        assert_eq!(parse_split("0>1:1,4"), Some(split(vec![1, 4])));
        for bad in ["", "0>1", "0>1:", "0:1", "0>1:x"] {
            assert_eq!(parse_split(bad), None, "{bad}");
        }
    }
}
