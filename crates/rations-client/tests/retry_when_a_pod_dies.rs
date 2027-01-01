//! A read whose pod dies before or during the call gets its answer from another pod, with one retry.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rations_client::{
    AggregateOptions, Client, ClientConfig, IndexDefinition, IndexField, Order, Reduce,
    RetryPolicy, SearchOptions,
};
use support::{cluster, proxy, Mode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const DOCS: usize = 300;
/// The bytes of one value: all documents together take many reads of a connection.
const VALUE: usize = 1000;
const NEVER: u64 = u64::MAX;

/// A client of `pods` that tries a call at most twice. The first pod gets the first call.
async fn client(pods: &[SocketAddr]) -> Client {
    let config = ClientConfig::new(pods.iter().map(ToString::to_string))
        .timeout(Duration::from_secs(10))
        .down_for(Duration::from_secs(30))
        .retry(RetryPolicy {
            max_attempts: 2,
            ..RetryPolicy::default()
        });
    Client::connect(config).await.unwrap()
}

async fn seed(pod: SocketAddr) {
    let client = client(&[pod]).await;
    let index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("n").sortable());
    client.create_index(&index).await.unwrap();
    let text = vec![b'x'; VALUE];
    for i in 0..DOCS {
        let n = i.to_string();
        let fields = [("n", n.as_bytes()), ("text", text.as_slice())];
        client.hash_set(&format!("d:{i}"), &fields).await.unwrap();
    }
}

#[derive(Clone, Copy, Debug)]
enum Read {
    Search,
    Aggregate,
    Record,
}

const READS: [Read; 3] = [Read::Search, Read::Aggregate, Read::Record];

impl Read {
    /// Runs the read and checks that the answer is right.
    async fn check(self, client: &Client, what: &str) {
        let failed = |error| panic!("{self:?}, {what}: {error}");
        match self {
            Read::Search => {
                let options = SearchOptions::new().sort_by("n", Order::Asc).limit(0, DOCS);
                let found = client.search("ix", "*", &options).await;
                let found = found.unwrap_or_else(failed);
                let keys = found.documents.iter().map(|d| d.key.clone());
                assert!(keys.eq((0..DOCS).map(|i| format!("d:{i}"))), "{what}");
                let whole = |d: &rations_client::Document| {
                    d.field("text").is_some_and(|text| text.len() == VALUE)
                };
                assert!(found.documents.iter().all(whole), "{what}");
            }
            Read::Aggregate => {
                let sum = Reduce::new("SUM", &["@n"]).alias("sum");
                let options = AggregateOptions::new().group_by(&[], &[sum]);
                let sums = client.aggregate("ix", "*", &options).await;
                let sums = sums.unwrap_or_else(|error| panic!("{self:?}, {what}: {error}"));
                let sum = sums.rows[0][0].1.as_f64();
                assert_eq!(sum, Some((DOCS * (DOCS - 1) / 2) as f64), "{what}");
            }
            Read::Record => {
                let got = client.hash_get("d:7", "n").await;
                let got = got.unwrap_or_else(|error| panic!("{self:?}, {what}: {error}"));
                assert_eq!(got, Some(b"7".to_vec()), "{what}");
            }
        }
    }
}

/// Stands before a pod that dies: once `left` bytes of its answers have passed, every connection
/// breaks and new ones are closed.
struct Dying {
    addr: SocketAddr,
    left: Arc<AtomicU64>,
    dead: Arc<AtomicBool>,
}

impl Dying {
    async fn before(pod: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let left = Arc::new(AtomicU64::new(NEVER));
        let dead = Arc::new(AtomicBool::new(false));
        let (limit, gone) = (Arc::clone(&left), Arc::clone(&dead));
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if !gone.load(Ordering::SeqCst) {
                    let (limit, gone) = (Arc::clone(&limit), Arc::clone(&gone));
                    tokio::spawn(pass(client, pod, limit, gone));
                }
            }
        });
        Self { addr, left, dead }
    }

    fn dies_after(&self, bytes: u64) {
        self.left.store(bytes, Ordering::SeqCst);
    }

    fn is_dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }
}

async fn pass(client: TcpStream, pod: SocketAddr, left: Arc<AtomicU64>, dead: Arc<AtomicBool>) {
    let server = TcpStream::connect(pod).await.unwrap();
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let answers = async {
        let mut piece = [0; 4096];
        while let Ok(read @ 1..) = from_server.read(&mut piece).await {
            let rest = left.load(Ordering::SeqCst);
            let now = read.min(usize::try_from(rest).unwrap_or(read));
            if to_client.write_all(&piece[..now]).await.is_err() {
                return;
            }
            if rest != NEVER {
                left.store(rest - now as u64, Ordering::SeqCst);
                if now < read {
                    dead.store(true, Ordering::SeqCst);
                    return;
                }
            }
        }
    };
    tokio::select! {
        _ = tokio::io::copy(&mut from_client, &mut to_server) => {}
        () = answers => {}
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_retry_is_enough_when_a_pod_dies() {
    let pod = cluster(1).await[0];
    seed(pod).await;
    for read in READS {
        // It died before the client ever reached it.
        let gone = proxy(pod, Mode::Forward).await;
        gone.kill();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let calls = client(&[gone.addr, pod]).await;
        read.check(&calls, "the pod was gone").await;
        assert_eq!(calls.pods()[0].failures, 1, "{read:?} went to the dead pod");

        // It dies between two calls of a client that is connected to it.
        let dies = proxy(pod, Mode::Forward).await;
        let calls = client(&[dies.addr, pod]).await;
        for _ in 0..2 {
            read.check(&calls, "both pods live").await;
        }
        assert_eq!(calls.pods()[0].calls, 1);
        dies.kill();
        read.check(&calls, "the pod died between two calls").await;
        assert_eq!(calls.pods()[0].failures, 1, "{read:?} went to the dead pod");

        // It takes the request and dies without an answer.
        let silent = proxy(pod, Mode::Swallow).await;
        let calls = client(&[silent.addr, pod]).await;
        read.check(&calls, "the pod died before it answered").await;
        assert_eq!(calls.pods()[0].failures, 1, "{read:?} went to the dead pod");
    }

    // It dies in the middle of a large answer, and after its first bytes.
    for bytes in [0, 50, 20_000, 200_000] {
        let dies = Dying::before(pod).await;
        let calls = client(&[dies.addr, pod]).await;
        for _ in 0..2 {
            Read::Record.check(&calls, "both pods live").await;
        }
        dies.dies_after(bytes);
        let what = format!("the pod died after {bytes} bytes of its answer");
        Read::Search.check(&calls, &what).await;
        assert!(dies.is_dead(), "{what}: it did not");
        assert_eq!(calls.pods()[0].failures, 1, "{what}");
    }
}

/// Many calls are on their way when the pod dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_retry_is_enough_for_every_call_that_runs_when_a_pod_dies() {
    let pod = cluster(1).await[0];
    seed(pod).await;
    let (dies, lives) = (
        proxy(pod, Mode::Forward).await,
        proxy(pod, Mode::Forward).await,
    );
    let calls = client(&[dies.addr, lives.addr]).await;
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..12)
        .map(|i| {
            let (calls, stop) = (calls.clone(), Arc::clone(&stop));
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    READS[i % 3].check(&calls, "the pod died meanwhile").await;
                }
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    dies.kill();
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.unwrap();
    }
    let pods = calls.pods();
    assert!(pods[0].calls > 0 && pods[0].failures > 0, "{pods:?}");
}
