//! A real index change that holds the index lock of a pod until the test ends it.
//!
//! The change is an `FT.ALTER` that the pod gets by the internal call. A snapshot that stops at the
//! definition of the index keeps the shard of that definition locked for reading, so the change,
//! which has the index lock by then, waits to write it.
#![allow(dead_code)] // each test file uses some of these

use std::sync::mpsc::{self, Sender};
use std::time::{Duration, Instant};

use rations::registry::INDEXES;
use rations_server::pb::{
    self, forward_reply::Kind, internal_client::InternalClient, rations_client::RationsClient,
};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::Status;

use crate::support::typed_seed::{create_index, hash_set, tag, IndexSpec};
use crate::support::Pod;

/// Longer than anything takes that is going to end.
pub const LIMIT: Duration = Duration::from_secs(60);

/// What a read of a pod gave.
pub type Answer = Result<Option<Kind>, Status>;

/// A runtime with as many threads for blocking tasks as given.
pub fn runtime(blocking: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(blocking)
        .enable_all()
        .build()
        .unwrap()
}

/// Gives `pod` the index `goods` over `g:`, with the field `brand` only, and three hashes that also
/// have a `size`. The index has the synonym group `makers` and the alias `wares`.
pub async fn seed(pod: &Pod, channel: &Channel) {
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    create_index(pod, &goods).await;
    for (key, size) in [("g:1", "1"), ("g:2", "2"), ("g:3", "3")] {
        hash_set(pod, key, &[("brand", "acme"), ("size", size)]).await;
    }
    for change in [
        "FT.SYNSET goods makers acme maker",
        "FT.ALIASADD wares goods",
    ] {
        let done = ask(channel, change).await.unwrap();
        assert_eq!(done, Some(Kind::Simple("OK".to_owned())), "{change}");
    }
}

/// Has the pod run `command`, words with a space between, on its own partition, as another pod does.
pub async fn ask(channel: &Channel, command: &str) -> Answer {
    ask_words(channel, &command.split(' ').collect::<Vec<_>>()).await
}

/// [`ask`] with words that may hold spaces.
pub async fn ask_words(channel: &Channel, words: &[&str]) -> Answer {
    let args = words.iter().map(|word| word.as_bytes().to_vec()).collect();
    let mut client = InternalClient::new(channel.clone());
    let reply = client.forward(pb::ForwardRequest { args }).await?;
    Ok(reply.into_inner().kind)
}

/// Reads one field of a hash as a client does.
pub async fn get(channel: &Channel, key: &str, field: &str) -> Result<Option<Vec<u8>>, Status> {
    let request = pb::HashGetRequest {
        key: key.to_owned(),
        field: field.to_owned(),
    };
    let mut client = RationsClient::new(channel.clone());
    let reply = client.hash_get(request).await?.into_inner();
    Ok(reply.found.then_some(reply.value))
}

/// Whether the runtime runs a new blocking task within 5 seconds, as replication needs it.
pub async fn blocking_task_runs() -> bool {
    let task = tokio::task::spawn_blocking(|| ());
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .is_ok()
}

/// The change that adds the numeric field `size` to `goods`, under way.
pub struct Altering {
    release: Sender<()>,
    alter: JoinHandle<Answer>,
}

impl Altering {
    /// Starts it on `pod`, and returns once it holds the index lock.
    pub async fn start(pod: &Pod, channel: &Channel) -> Self {
        Self::start_reading(pod, channel, "g:1").await
    }

    /// [`start`](Self::start) that finds out by reading the hash `key`, which `pod` must own.
    pub async fn start_reading(pod: &Pod, channel: &Channel, key: &str) -> Self {
        let (release, released) = mpsc::channel();
        let (holds, held) = mpsc::channel();
        let node = std::sync::Arc::clone(&pod.node);
        std::thread::spawn(move || {
            let stop = |collection: &str, key: &str| {
                if collection == INDEXES && key == "goods" {
                    let _ = holds.send(());
                    // Ends when the test lets go, also by failing.
                    let _ = released.recv_timeout(LIMIT);
                }
                true
            };
            let _ = node.database().snapshot_where(std::io::sink(), stop);
        });
        held.recv_timeout(LIMIT).expect("the snapshot has begun");
        let to = channel.clone();
        let alter =
            tokio::spawn(async move { ask(&to, "FT.ALTER goods SCHEMA ADD size NUMERIC").await });
        // A read that waits shows that the change has the lock. It is given up then.
        let deadline = Instant::now() + LIMIT;
        let read = format!("HLEN {key}");
        let probe = || tokio::time::timeout(Duration::from_millis(300), ask(channel, &read));
        while probe().await.is_ok() {
            assert!(!alter.is_finished(), "nothing held the change up");
            assert!(Instant::now() < deadline, "the change never began");
        }
        Self { release, alter }
    }

    /// Whether the change has not ended yet.
    pub fn runs(&self) -> bool {
        !self.alter.is_finished()
    }

    /// Lets the change go on, and waits until it is done.
    pub async fn finish(self) {
        drop(self.release);
        let done = tokio::time::timeout(LIMIT, self.alter).await;
        let done = done.expect("the change ends").unwrap().unwrap();
        assert_eq!(done, Some(Kind::Simple("OK".to_owned())));
    }
}

/// Has each of `commands` wait `times` times for an index change on a runtime with two blocking
/// threads, and checks that a blocking task still runs, that none answers before the change ends, and
/// that each then gives what it gives when nothing is being changed. Returns those answers.
pub fn wait_together(commands: &[&[&str]], times: usize) -> Vec<Kind> {
    let runtime = runtime(2);
    runtime.block_on(async {
        let pod = crate::support::cluster(1).await.remove(0);
        let channel = crate::support::raw::channel(pod.grpc).await;
        seed(&pod, &channel).await;
        let altering = Altering::start(&pod, &channel).await;
        let mut waiting = Vec::new();
        for command in commands.iter().cycle().take(commands.len() * times) {
            let words: Vec<String> = command.iter().map(|word| (*word).to_owned()).collect();
            let channel = channel.clone();
            waiting.push(tokio::spawn(async move {
                let words: Vec<&str> = words.iter().map(String::as_str).collect();
                ask_words(&channel, &words).await
            }));
        }
        // Long enough for each to reach the pod.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let free = blocking_task_runs().await;
        let early: Vec<_> = (waiting.iter().zip(commands.iter().cycle()))
            .filter(|(read, _)| read.is_finished())
            .map(|(_, command)| command)
            .collect();
        assert!(early.is_empty(), "answered during the change: {early:?}");
        assert!(altering.runs());
        altering.finish().await;

        let mut answers = Vec::new();
        for (read, command) in waiting.into_iter().zip(commands.iter().cycle()) {
            let answer = tokio::time::timeout(LIMIT, read).await;
            let answer = answer.unwrap_or_else(|_| panic!("{command:?} never answered"));
            let answer = answer.unwrap().unwrap().unwrap();
            assert!(!matches!(answer, Kind::Error(_)), "{command:?}: {answer:?}");
            let now = ask_words(&channel, command).await.unwrap().unwrap();
            assert_eq!(answer, now, "{command:?}");
            answers.push(answer);
        }
        assert!(free, "no blocking thread was left");
        answers.truncate(commands.len());
        answers
    })
}
