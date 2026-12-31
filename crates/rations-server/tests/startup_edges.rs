//! Starts that fail and stops at a bad moment, with the real binary: what it says, how it ends, and
//! that the snapshot files hold every acknowledged write and nothing else.
#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb;
use rations_server::pb::data_client::DataClient;
use tonic::transport::Channel;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

const LOADS: &str = "loading the snapshot; until then ";
const LOADED: &str = "loading the snapshot took ";
const LISTENS: &str = "listening on ";
const CLOSED: &str = "closing the database took ";

struct Server {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn start(dir: &Path, listen: &str, more: &[&str]) -> Server {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .arg(format!("--listen={listen}"))
            .arg(format!("--snapshot-dir={}", dir.display()))
            .args(more)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server");
        let stderr = child.stderr.take().expect("stderr is piped");
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        Server { child, lines }
    }

    /// The address behind `what`, once a line has it.
    fn address_after(&self, what: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|e| panic!("no line with `{what}`: {e}; {seen:?}"));
            if let Some((_, rest)) = line.split_once(what) {
                return rest.split(' ').next().unwrap().to_owned();
            }
            seen.push(line);
        }
    }

    fn signal(&self) {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").arg(pid).status().unwrap().success());
    }

    /// Waits for the end: how, after how long, and the lines not read yet.
    fn end(mut self) -> (ExitStatus, Duration, Vec<String>) {
        let begun = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(
                begun.elapsed() < Duration::from_secs(60),
                "the server goes on"
            );
            std::thread::sleep(Duration::from_millis(5));
        };
        (status, begun.elapsed(), self.lines.iter().collect())
    }
}

/// A new directory with a snapshot of `count` records.
fn snapshot_of(name: &str, count: usize) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-edge-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        ..Config::default()
    })
    .unwrap();
    let items = db
        .create_collection("items", rations::schema::Schema::new())
        .unwrap();
    for i in 0..count {
        let key = format!("k{i}");
        items.insert(&key, &[("f", b"1".as_slice())]).unwrap();
    }
    drop(db);
    dir
}

fn content(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let entries = std::fs::read_dir(dir).unwrap();
    let mut all: Vec<_> = entries
        .map(|e| e.unwrap().path())
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect();
    all.sort();
    all
}

async fn connect(address: &str) -> Channel {
    let channel = Channel::from_shared(format!("http://{address}")).unwrap();
    channel.connect().await.expect("connect")
}

fn field() -> Vec<pb::Field> {
    vec![pb::Field {
        name: "f".to_owned(),
        value: b"1".to_vec(),
    }]
}

fn batch(key: &str) -> pb::WriteBatchRequest {
    pb::WriteBatchRequest {
        collection: "items".to_owned(),
        records: vec![pb::BatchRecord {
            key: key.to_owned(),
            fields: field(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Whether the snapshots in `dir` have `key`, read by the engine itself.
fn saved(dir: &Path, key: &str) -> bool {
    let copy = dir.with_extension("read");
    let _ = std::fs::remove_dir_all(&copy);
    std::fs::create_dir(&copy).unwrap();
    for (path, bytes) in content(dir) {
        std::fs::write(copy.join(path.file_name().unwrap()), bytes).unwrap();
    }
    let db = Database::open(Config {
        snapshot_dir: Some(copy.clone()),
        snapshot_interval: None,
        ..Config::default()
    })
    .unwrap();
    let found = db.collection("items").unwrap().exists(key);
    drop(db);
    std::fs::remove_dir_all(&copy).unwrap();
    found
}

#[test]
fn a_port_in_use_ends_the_start_before_the_load() {
    let dir = snapshot_of("port", 3);
    let before = content(&dir);
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let (status, _, said) = Server::start(&dir, &address, &[]).end();
    assert_eq!(status.code(), Some(1), "{said:?}");
    assert!(said.iter().any(|l| l.starts_with("Error: ")), "{said:?}");
    assert!(!said.iter().any(|l| l.contains(LOADS)), "{said:?}");
    assert!(content(&dir) == before, "the snapshot files changed");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The only snapshot is damaged: the pod must not begin with nothing and write that down.
#[test]
fn a_load_that_fails_ends_with_code_1_and_keeps_the_files() {
    let dir = snapshot_of("damaged", 100);
    for (path, mut bytes) in content(&dir) {
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;
        std::fs::write(path, bytes).unwrap();
    }
    let before = content(&dir);
    let server = Server::start(&dir, "127.0.0.1:0", &[]);
    let address = server.address_after(LOADS);
    let (status, _, said) = server.end();
    assert_eq!(status.code(), Some(1), "{said:?}");
    assert!(said.iter().any(|l| l.starts_with("Error: ")), "{said:?}");
    assert!(!said.iter().any(|l| l.contains(LISTENS)), "{said:?}");
    assert!(content(&dir) == before, "the snapshot files changed");
    assert!(TcpStream::connect(address).is_err(), "the port is open");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A health `Watch` holds the hand-over between the two servers for up to 1 s; the signal comes
/// just then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_between_the_load_and_the_server_ends_at_once() {
    let dir = snapshot_of("between", 100_000);
    let before = content(&dir);
    let server = Server::start(&dir, "127.0.0.1:0", &[]);
    let address = server.address_after(LOADS);
    let mut health = HealthClient::new(connect(&address).await);
    let mut watch = health
        .watch(HealthCheckRequest::default())
        .await
        .unwrap()
        .into_inner();
    watch.message().await.unwrap().unwrap();
    server.address_after(LOADED);
    server.signal();
    let (status, took, said) = server.end();
    assert_eq!(status.code(), Some(0), "{said:?}");
    assert!(took < Duration::from_secs(5), "{took:?}");
    // Else the signal came too late to show anything.
    assert!(!said.iter().any(|l| l.contains(LISTENS)), "{said:?}");
    let names: Vec<_> = before.iter().map(|(path, _)| path).collect();
    assert!(
        content(&dir) == before,
        "the snapshot files changed: {names:?} before, {:?} now",
        content_names(&dir)
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A call that outlasts the 5 s for connections is cut off. It must not take more records and
/// acknowledge them once the final snapshot is written: they would be lost by a clean stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_write_is_acknowledged_after_the_final_snapshot() {
    let dir = snapshot_of("late-write", 3);
    // Takes connections and never answers: the last metrics wait for it after the snapshot.
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "--metrics-otlp-endpoint=http://{}/v1/metrics",
        collector.local_addr().unwrap()
    );
    let server = Server::start(&dir, "127.0.0.1:0", &[&endpoint]);
    let mut data = DataClient::new(connect(&server.address_after(LISTENS)).await);
    let (send, records) = tokio::sync::mpsc::channel(4);
    send.send(batch("early")).await.unwrap();
    let records = tokio_stream::wrappers::ReceiverStream::new(records);
    let call = tokio::spawn(async move { data.write_batch(records).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    server.signal();
    let server = tokio::task::spawn_blocking(move || {
        server.address_after(CLOSED);
        server
    })
    .await
    .unwrap();
    let _ = send.send(batch("late")).await;
    drop(send);
    let answer = call.await.unwrap();
    let (status, _, said) = tokio::task::spawn_blocking(move || server.end())
        .await
        .unwrap();
    assert_eq!(status.code(), Some(0), "{said:?}");
    assert!(saved(&dir, "early"));
    if let Ok(answer) = answer {
        let written = answer.into_inner().written;
        assert!(
            saved(&dir, "late"),
            "{written} records acknowledged, but `late` is not in the final snapshot"
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The process exits without dropping anything: a periodic snapshot that is just being written is
/// waited for, and the final one has the last write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_a_periodic_snapshot_leaves_whole_files() {
    let dir = snapshot_of("periodic", 100_000);
    let server = Server::start(&dir, "127.0.0.1:0", &["--snapshot-interval-secs=1"]);
    let mut data = DataClient::new(connect(&server.address_after(LISTENS)).await);
    let writing = || content_names(&dir).iter().any(|n| n.ends_with(".tmp"));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut n = 0;
    while !writing() {
        assert!(Instant::now() < deadline, "no periodic snapshot was seen");
        n += 1;
        data.write_batch(tokio_stream::iter([batch(&format!("w{n}"))]))
            .await
            .unwrap();
    }
    data.write_batch(tokio_stream::iter([batch("last")]))
        .await
        .unwrap();
    server.signal();
    let (status, _, said) = tokio::task::spawn_blocking(move || server.end())
        .await
        .unwrap();
    assert_eq!(status.code(), Some(0), "{said:?}");
    assert!(!writing(), "{:?}", content_names(&dir));
    assert!(saved(&dir, "last") && saved(&dir, "k99999") && saved(&dir, &format!("w{n}")));
    std::fs::remove_dir_all(&dir).unwrap();
}

fn content_names(dir: &Path) -> Vec<String> {
    let entries = std::fs::read_dir(dir).unwrap();
    entries
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect()
}
