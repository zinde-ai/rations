//! Test support: a client that writes at a steady pace, whether the writes before were answered or
//! not, and remembers what became of each.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::router::{partition_of, FORWARDED};
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::Status;

pub const COLLECTION: &str = "c";

/// Who may carry out a call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum By {
    /// Only the pod that is asked: it does not pass the call on.
    ItSelf,
    /// Also another pod, to which the one that is asked passes it on.
    Anyone,
}

/// A write, and what became of it.
#[derive(Clone, Debug)]
pub struct Write {
    pub key: String,
    pub acks: pb::Acks,
    pub started: Instant,
    /// When it was answered, and the generation that took it or the error.
    pub answer: Option<(Instant, Result<u64, Status>)>,
}

impl Write {
    pub fn taken(&self) -> bool {
        matches!(self.answer, Some((_, Ok(_))))
    }
}

/// A key of partition 0 of `partitions` that no other call of this gives.
pub fn key(partitions: u32) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    loop {
        let key = format!("k{}", NEXT.fetch_add(1, Ordering::Relaxed));
        if partition_of(&key, partitions) == 0 {
            return key;
        }
    }
}

/// A connection that is made when it is first used.
pub fn channel(addr: SocketAddr) -> Channel {
    let endpoint = Channel::from_shared(format!("http://{addr}")).unwrap();
    endpoint.connect_lazy()
}

/// Makes the collection that the writes go to, in every partition.
pub async fn create_collection(channel: Channel) {
    let message = pb::CreateCollectionRequest {
        name: COLLECTION.to_owned(),
        ..Default::default()
    };
    let made = AdminClient::new(channel).create_collection(message).await;
    made.expect("the collection is made");
}

fn request<T>(message: T, by: By) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    if by == By::ItSelf {
        request
            .metadata_mut()
            .insert(FORWARDED, "1".parse().unwrap());
    }
    request
}

/// Writes a record without fields, and returns the generation that took it.
pub async fn write(channel: Channel, key: &str, acks: pb::Acks, by: By) -> Result<u64, Status> {
    let message = pb::InsertRequest {
        collection: COLLECTION.to_owned(),
        key: key.to_owned(),
        acks: acks as i32,
        ..Default::default()
    };
    let reply = DataClient::new(channel)
        .insert(request(message, by))
        .await?;
    Ok(reply.into_inner().generations[0].generation)
}

/// Whether the pod itself has `key`.
pub async fn has(channel: Channel, key: &str) -> bool {
    let message = pb::ExistsRequest {
        collection: COLLECTION.to_owned(),
        key: key.to_owned(),
        read_preference: pb::ReadPreference::ReplicaOk as i32,
    };
    let reply = DataClient::new(channel)
        .exists(request(message, By::ItSelf))
        .await;
    reply.unwrap().into_inner().exists
}

/// Writes to one pod until it is dropped or stopped.
pub struct Writes {
    all: Arc<Mutex<Vec<Write>>>,
    task: JoinHandle<()>,
}

impl Drop for Writes {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Writes {
    /// Sends a write to `addr` each time `every` has passed, with each of `acks` in turn. The keys
    /// belong to partition 0 of `partitions`.
    pub fn start(
        addr: SocketAddr,
        by: By,
        acks: &'static [pb::Acks],
        partitions: u32,
        every: Duration,
    ) -> Self {
        let all = Arc::new(Mutex::new(Vec::new()));
        let rows = Arc::clone(&all);
        let task = tokio::spawn(async move {
            let channel = channel(addr);
            for &acks in acks.iter().cycle() {
                let key = key(partitions);
                let at = {
                    let mut rows = rows.lock();
                    rows.push(Write {
                        key: key.clone(),
                        acks,
                        started: Instant::now(),
                        answer: None,
                    });
                    rows.len() - 1
                };
                let (rows, channel) = (Arc::clone(&rows), channel.clone());
                tokio::spawn(async move {
                    let answer = write(channel, &key, acks, by).await;
                    rows.lock()[at].answer = Some((Instant::now(), answer));
                });
                tokio::time::sleep(every).await;
            }
        });
        Self { all, task }
    }

    /// Sends no more.
    pub fn stop(&self) {
        self.task.abort();
    }

    pub fn all(&self) -> Vec<Write> {
        self.all.lock().clone()
    }

    /// Those that started at `from` or later.
    pub fn since(&self, from: Instant) -> Vec<Write> {
        let all = self.all.lock();
        all.iter().filter(|w| w.started >= from).cloned().collect()
    }

    /// When the first write that started at `from` or later was taken.
    pub fn first_taken_since(&self, from: Instant) -> Option<Instant> {
        let writes = self.since(from);
        let taken = writes.iter().filter(|w| w.taken());
        taken.filter_map(|w| Some(w.answer.as_ref()?.0)).min()
    }

    /// Waits until a write that started at `from` or later is taken, and returns how long after
    /// `from` that was. Fails once `within` has passed.
    pub async fn are_back(&self, what: &str, from: Instant, within: Duration) -> Duration {
        loop {
            if let Some(at) = self.first_taken_since(from) {
                let took = at - from;
                assert!(
                    took < within,
                    "{what}: writes were back only after {took:?}"
                );
                return took;
            }
            assert!(
                from.elapsed() < within,
                "{what}: no write was taken in {within:?}; the last answer: {:?}",
                self.since(from).iter().rev().find_map(|w| w.answer.clone())
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Fails unless every write that started in the time from `from` to `to` is taken.
    pub async fn all_taken(&self, what: &str, from: Instant, to: Instant) {
        // The last of them may be on its way.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let writes = self.since(from);
        let asked: Vec<_> = writes.iter().filter(|w| w.started < to).collect();
        assert!(asked.len() > 3, "{what}: only {} writes", asked.len());
        let lost: Vec<_> = asked
            .iter()
            .filter(|w| !w.taken())
            .map(|w| (w.started - from, &w.answer))
            .collect();
        assert!(
            lost.is_empty(),
            "{what}: {} of {} writes were not taken, such as {:?}",
            lost.len(),
            asked.len(),
            lost[0]
        );
    }
}
