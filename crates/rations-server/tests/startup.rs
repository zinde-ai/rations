//! The server binary starts with an S3 sink and Kubernetes elections configured (T049).
//!
//! The binary builds TLS clients (the Kubernetes API, S3) at startup; without a rustls crypto
//! provider the Kubernetes one panicked on the main thread and every pod crash-looped. Unit
//! tests never built such a client, so this runs the real binary against an unreachable
//! cluster (the elections just keep retrying). It also checks the S3 sink's deprecation
//! warning (T066), that the memory the binary reports falls when records are deleted, and that a
//! pod with a slot table in Kubernetes listens only once it has read one, and that neither a long
//! load of a snapshot nor an open connection keeps a pod from answering or stopping.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use tonic::transport::Channel;

#[path = "support/dictionaries.rs"]
mod words;

#[test]
fn the_binary_starts_and_listens_with_elections_and_an_s3_bucket() {
    let kubeconfig =
        std::env::temp_dir().join(format!("rations-startup-{}.yaml", std::process::id()));
    std::fs::write(
        &kubeconfig,
        "apiVersion: v1\nkind: Config\ncurrent-context: t\n\
         clusters:\n- name: t\n  cluster:\n    server: https://127.0.0.1:9\n    insecure-skip-tls-verify: true\n\
         users:\n- name: t\n  user:\n    token: t\n\
         contexts:\n- name: t\n  context:\n    cluster: t\n    user: t\n    namespace: default\n",
    )
    .expect("write kubeconfig");
    let mut child = Command::new(env!("CARGO_BIN_EXE_rations-server"))
        .args([
            "--listen",
            "127.0.0.1:0",
            "--election",
            "kubernetes",
            "--s3-bucket",
            "startup-test",
            "--s3-region",
            "us-east-1",
            "--s3-endpoint",
            "https://127.0.0.1:9",
        ])
        // kube refuses to start when a proxy is set in the environment (its proxy feature is
        // off); the test cluster is local anyway.
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env("KUBECONFIG", &kubeconfig)
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rations-server");
    let stderr = child.stderr.take().expect("stderr is piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut seen = Vec::new();
    let listening = loop {
        match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) if line.contains("listening on") => break true,
            Ok(line) => seen.push(line),
            // The pipe closed (the process exited, for example by panicking) or time ran out.
            Err(_) => break false,
        }
    };
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_file(&kubeconfig);
    assert!(
        listening,
        "the server did not start; its stderr was:\n{}",
        seen.join("\n")
    );
    // The S3 sink is deprecated (T066): said once, before the server listens.
    let warnings = seen
        .iter()
        .filter(|line| line.contains("is deprecated"))
        .count();
    assert_eq!(warnings, 1, "stderr:\n{}", seen.join("\n"));
}

/// Without an S3 bucket the server starts with no deprecation warning (T066).
#[test]
fn the_binary_starts_without_a_deprecation_warning_when_s3_is_off() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_rations-server"))
        .args(["--listen", "127.0.0.1:0"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rations-server");
    let stderr = child.stderr.take().expect("stderr is piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut seen = Vec::new();
    // Until it listens, exits or the deadline passes: a hung start fails instead of hanging.
    while let Ok(line) = rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        let done = line.contains("listening on");
        seen.push(line);
        if done {
            break;
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        seen.iter().any(|line| line.contains("listening on")),
        "the server did not start; its stderr was:\n{}",
        seen.join("\n")
    );
    assert!(
        !seen.iter().any(|line| line.contains("deprecated")),
        "stderr:\n{}",
        seen.join("\n")
    );
}

/// During a rolling update two pods may cut a text differently: the log tells which has what.
#[test]
fn a_pod_logs_its_dictionaries() {
    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .args(["--listen", "127.0.0.1:0"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let seen: Vec<String> = BufReader::new(stderr)
        .lines()
        .map_while(Result::ok)
        .take_while(|line| !line.contains("listening on"))
        .collect();
    let dictionaries = rations::analyzer::Features::default().dictionaries();
    assert!(!dictionaries.is_empty());
    for (dictionary, version) in dictionaries {
        let version = version.unwrap();
        assert!(version.contains(|c: char| c.is_ascii_digit()), "{version}");
        let told = |line: &&String| line.contains(dictionary.name()) && line.contains(&version);
        assert_eq!(seen.iter().filter(told).count(), 1, "{seen:?}");
    }
}

/// Without the dictionary of a stored index the server does not start, and the snapshots stay as they are.
#[test]
fn the_binary_refuses_a_snapshot_whose_dictionary_is_missing() {
    use rations::db::{Config, Database};
    use rations::engine::{IndexDefinition, IndexField, Rations};

    let dir = std::env::temp_dir().join(format!("rations-no-words-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        dictionary_dir: Some(words::dictionaries()),
        ..Config::default()
    };
    let engine = Rations::over(Database::open(config).unwrap());
    let field = IndexField::text("t").analyzer("japanese");
    let index = IndexDefinition::new("books").prefix("b:").field(field);
    engine.create_index(&index).unwrap();
    let title = "寿司を食べました".as_bytes();
    engine.hash_set("b:1", &[("t", title)]).unwrap();
    // It writes the snapshot when it closes.
    drop(engine);
    let files = || {
        let mut all: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), std::fs::read(path).unwrap()))
            .collect();
        all.sort();
        all
    };
    let before = files();
    assert!(!before.is_empty());

    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .args(["--listen", "127.0.0.1:0"])
            .args(["--dictionary-dir", "/no/dictionaries", "--snapshot-dir"])
            .arg(&dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    // The pipe closes when the server exits; one that serves is stopped at the line that says so.
    let mut said = Vec::new();
    for line in BufReader::new(child.0.stderr.take().unwrap()).lines() {
        let line = line.unwrap();
        assert!(!line.contains("listening on"), "{said:?}");
        said.push(line);
    }
    assert!(!child.0.wait().unwrap().success(), "{said:?}");
    let refusals: Vec<_> = said
        .iter()
        .filter(|line| line.contains("refusing to start"))
        .collect();
    let [refusal] = refusals[..] else {
        panic!("{said:?}");
    };
    for part in ["books", "japanese", "/no/dictionaries/lindera-ipadic"] {
        assert!(refusal.contains(part), "{part} is not in: {refusal}");
    }
    assert!(files() == before, "the snapshots changed");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The directory of the dictionaries, by its flag and by its variable, is the one the server cuts with.
#[tokio::test]
async fn the_binary_uses_the_dictionaries_it_is_given() {
    let there = tokio::task::spawn_blocking(words::dictionaries);
    let there = there.await.unwrap();
    for by_flag in [true, false] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
        if by_flag {
            command.arg("--dictionary-dir").arg(&there);
        } else {
            command.env("RATIONS_DICTIONARY_DIR", &there);
        }
        let mut child = Killed(
            command
                .args(["--listen", "127.0.0.1:0"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn rations-server"),
        );
        let mut lines = BufReader::new(child.0.stderr.take().unwrap()).lines();
        let mut said = String::new();
        // The pipe closes if the server exits, so this ends.
        let addr = loop {
            let line = lines.next().unwrap_or_else(|| panic!("{said}")).unwrap();
            if let Some((_, addr)) = line.split_once("listening on ") {
                break addr.trim().to_owned();
            }
            said.push_str(&line);
        };
        // Reads to the end, so the server never writes to a closed pipe.
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(drop));
        for folder in ["lindera-ipadic", "lindera-ko-dic"] {
            let folder = there.join(folder).display().to_string();
            assert!(said.contains(&folder), "{folder} is not in: {said}");
        }

        let channel = Channel::from_shared(format!("http://{addr}")).unwrap();
        let mut client = RationsClient::new(channel.connect().await.expect("connect"));
        for (analyzer, text, query) in [
            ("japanese", "寿司を食べました", "食べる"),
            ("korean", "학교에서 친구를 만났습니다", "만나다"),
        ] {
            let field = pb::IndexField {
                name: "t".to_owned(),
                r#type: pb::IndexFieldType::Text as i32,
                analyzer: Some(analyzer.to_owned()),
                ..Default::default()
            };
            let index = pb::CreateIndexRequest {
                name: analyzer.to_owned(),
                prefixes: vec![format!("{analyzer}:")],
                fields: vec![field],
                ..Default::default()
            };
            client.create_index(index).await.unwrap();
            let hash = pb::HashSetRequest {
                key: format!("{analyzer}:1"),
                fields: vec![pb::Field {
                    name: "t".to_owned(),
                    value: text.as_bytes().to_vec(),
                }],
            };
            client.hash_set(hash).await.unwrap();
            let search = pb::SearchRequest {
                index: analyzer.to_owned(),
                query: query.to_owned(),
                ..Default::default()
            };
            let found = client.search(search).await.unwrap().into_inner();
            assert_eq!(found.total, 1, "{analyzer}: {query}");
        }
    }
}

/// A child process, killed when the test ends, also by a failed assertion.
struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn memory(admin: &mut AdminClient<Channel>) -> pb::PartitionStatus {
    admin
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .expect("cluster status")
        .into_inner()
        .partitions
        .remove(0)
}

/// Polls the live bytes until `done` accepts them; fails after 10 s.
async fn wait_for_live_bytes(
    admin: &mut AdminClient<Channel>,
    what: &str,
    done: impl Fn(u64) -> bool,
) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let used = memory(admin).await.memory_used_bytes;
        if done(used) {
            return used;
        }
        assert!(Instant::now() < deadline, "{what}: still {used} bytes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The live bytes come from the allocator of the binary, so only the real one can show that
/// they fall when records are deleted.
#[tokio::test]
async fn live_memory_falls_after_deletes() {
    const LIMIT: u64 = 1 << 30;
    const RECORDS: usize = 400;
    const VALUE_BYTES: usize = 100_000;
    const WRITTEN: u64 = (RECORDS * VALUE_BYTES) as u64;

    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .args(["--listen", "127.0.0.1:0"])
            .arg(format!("--memory-limit-bytes={LIMIT}"))
            // The log would hold the deleted data otherwise.
            .arg("--log-buffer-bytes=65536")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        // Reads to the end, so the server never writes to a closed pipe.
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    let addr = loop {
        let line = rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("the server says where it listens");
        if let Some((_, rest)) = line.split_once("listening on ") {
            break rest.split_whitespace().next().unwrap().to_owned();
        }
    };
    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("connect");
    let mut admin = AdminClient::new(channel.clone());
    let mut data = DataClient::new(channel);
    admin
        .create_collection(pb::CreateCollectionRequest {
            name: "c".to_owned(),
            ..Default::default()
        })
        .await
        .expect("create the collection");

    let empty = memory(&mut admin).await;
    assert!(empty.memory_used_bytes > 0);
    assert!(empty.memory_process_bytes > 0 || cfg!(not(target_os = "linux")));
    assert_eq!(empty.memory_limit_bytes, LIMIT);

    for i in 0..RECORDS {
        data.insert(pb::InsertRequest {
            collection: "c".to_owned(),
            key: format!("k{i}"),
            fields: vec![pb::Field {
                name: "body".to_owned(),
                // Distinct: a shard keeps equal values once.
                value: i.to_le_bytes().repeat(VALUE_BYTES / 8),
            }],
            ..Default::default()
        })
        .await
        .expect("insert");
    }
    let before = empty.memory_used_bytes;
    let full = wait_for_live_bytes(&mut admin, "after the inserts", |used| {
        used >= before + WRITTEN * 9 / 10
    })
    .await;

    for i in 0..RECORDS {
        data.delete(pb::KeyRequest {
            collection: "c".to_owned(),
            key: format!("k{i}"),
            ..Default::default()
        })
        .await
        .expect("delete");
    }
    // Most of what the inserts added is free again.
    wait_for_live_bytes(&mut admin, "after the deletes", |used| {
        used <= before + (full - before) / 4
    })
    .await;
}

/// Writes a snapshot of one collection with `keys` into a new directory.
fn snapshot_of(name: &str, keys: &[String]) -> std::path::PathBuf {
    use rations::db::{Config, Database};
    let dir = std::env::temp_dir().join(format!("rations-{name}-{}", std::process::id()));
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
    for key in keys {
        items.insert(key, &[("f", b"1".as_slice())]).unwrap();
    }
    drop(db); // writes the snapshot
    dir
}

/// Starts partition `partition` of `partitions` on the snapshots in `dir` and returns what it says
/// until it listens or stops, and whether it listens.
fn start_on(dir: &std::path::Path, partition: u32, partitions: usize) -> (String, bool) {
    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .arg("--listen=127.0.0.1:0")
            .arg(format!("--partitions={partitions}"))
            .arg(format!("--partition={partition}"))
            .arg(format!(
                "--partition-peers={}",
                vec!["127.0.0.1:1"; partitions].join(";")
            ))
            .arg(format!("--snapshot-dir={}", dir.display()))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let mut said = String::new();
    for line in BufReader::new(stderr).lines().map_while(Result::ok) {
        said.push_str(&line);
        if line.contains("listening on") {
            return (said, true);
        }
    }
    assert!(!child.0.wait().unwrap().success());
    (said, false)
}

fn files(dir: &std::path::Path) -> Vec<std::ffi::OsString> {
    let entries = std::fs::read_dir(dir).unwrap();
    entries.map(|e| e.unwrap().file_name()).collect()
}

/// The next snapshot cannot be written: its name is taken by a directory that is not empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_snapshot_is_logged() {
    let dir = snapshot_of("failed-snapshot", &["k".to_owned()]);
    let written = dir.join(files(&dir).remove(0));
    let first = dir.join("snapshot-09000000000000000000.rsnap");
    std::fs::rename(written, first).unwrap();
    let blocked = dir.join("snapshot-09000000000000000001.rsnap");
    std::fs::create_dir(&blocked).unwrap();
    std::fs::write(blocked.join("x"), b"x").unwrap();

    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .args(["--listen=127.0.0.1:0", "--snapshot-interval-secs=1"])
            .arg(format!("--snapshot-dir={}", dir.display()))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    // Both lines, in whatever order they come.
    let deadline = Instant::now() + Duration::from_secs(30);
    let (mut addr, mut failures) = (None, 0);
    while addr.is_none() || failures < 2 {
        let line = rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("the server listens and says that a snapshot failed");
        if let Some((_, rest)) = line.split_once("listening on ") {
            addr = rest.split_whitespace().next().map(str::to_owned);
        }
        failures += usize::from(line.starts_with("rations-server: snapshot failed: "));
    }
    let channel = Channel::from_shared(format!("http://{}", addr.unwrap()))
        .unwrap()
        .connect()
        .await
        .expect("connect");
    // It serves on.
    memory(&mut AdminClient::new(channel)).await;
    drop(child);
    let _ = std::fs::remove_dir_all(&dir);
}

/// 11 partitions do not divide the slots, so an older version kept keys in other partitions.
#[test]
fn an_older_snapshot_with_moved_keys_is_refused_and_kept() {
    use rations_server::{partition_of, slot_of};
    let keys = || (0..).map(|i| format!("k{i}"));
    let moved: Vec<String> = keys()
        .filter(|k| partition_of(k, 11) != 3)
        .take(20)
        .collect();
    let dir = snapshot_of("moved", &moved);
    let before = files(&dir);
    let (said, listens) = start_on(&dir, 3, 11);
    assert!(!listens && said.contains("older version"), "{said}");
    assert_eq!(files(&dir), before);
    std::fs::remove_dir_all(&dir).unwrap();

    let own: Vec<String> = keys().filter(|k| slot_of(k) % 11 == 3).take(20).collect();
    let dir = snapshot_of("own", &own);
    let (said, listens) = start_on(&dir, 3, 11);
    assert!(listens, "{said}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Both numbers divide the slots, so nothing else than the keys tells the data is misplaced.
#[test]
fn a_snapshot_placed_by_2_partitions_is_refused_by_3_and_kept() {
    let of_two: Vec<String> = (0..)
        .map(|i| format!("k{i}"))
        .filter(|k| rations_server::partition_of(k, 2) == 0)
        .take(20)
        .collect();
    let dir = snapshot_of("two", &of_two);
    let before = files(&dir);
    let (said, listens) = start_on(&dir, 0, 3);
    assert!(!listens, "{said}");
    assert!(said.contains("another number of partitions"), "{said}");
    assert_eq!(files(&dir), before);
    let (said, listens) = start_on(&dir, 0, 2);
    assert!(listens, "{said}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A Kubernetes API that knows one `ConfigMap`, at first `object`, and nothing before `open` is set.
fn configmap_api(open: Arc<AtomicBool>, object: Option<String>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let object = Arc::new(Mutex::new(object));
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let (open, object) = (Arc::clone(&open), Arc::clone(&object));
            std::thread::spawn(move || answer(&stream, &open, &object));
        }
    });
    addr
}

/// Answers the requests of one connection; a watch is left waiting.
fn answer(mut stream: &TcpStream, open: &AtomicBool, object: &Mutex<Option<String>>) {
    let mut reader = BufReader::new(stream);
    loop {
        let mut lines = Vec::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            if line.trim().is_empty() {
                break;
            }
            lines.push(line.trim().to_ascii_lowercase());
        }
        let length = lines
            .iter()
            .find_map(|line| line.strip_prefix("content-length:"));
        let mut body = vec![0; length.map_or(0, |n| n.trim().parse().unwrap())];
        reader.read_exact(&mut body).unwrap();
        if lines[0].contains("watch=true") {
            continue;
        }
        let mut object = object.lock().unwrap();
        let (code, reply) = if !open.load(Ordering::SeqCst) {
            (503, String::from("{}"))
        } else if lines[0].starts_with("post") {
            let created = String::from_utf8(body).unwrap();
            (201, object.insert(created).clone())
        } else {
            match object.as_ref() {
                Some(object) => (200, object.clone()),
                None => (
                    404,
                    String::from(
                        r#"{"kind":"Status","apiVersion":"v1","status":"Failure","code":404,"reason":"NotFound","message":"none"}"#,
                    ),
                ),
            }
        };
        let length = reply.len();
        let head = format!("HTTP/1.1 {code} x\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n");
        if stream.write_all((head + &reply).as_bytes()).is_err() {
            return;
        }
    }
}

/// Starts a pod with its slot table in the Kubernetes API at `api`; what it says comes line by
/// line. `args` say its partition and the pods of all.
fn start_in_kubernetes(api: SocketAddr, args: &[&str]) -> (Killed, mpsc::Receiver<String>) {
    let kubeconfig = std::env::temp_dir().join(format!("rations-slots-{}.yaml", api.port()));
    std::fs::write(
        &kubeconfig,
        format!(
            "apiVersion: v1\nkind: Config\ncurrent-context: t\n\
             clusters:\n- name: t\n  cluster:\n    server: http://{api}\n\
             users:\n- name: t\n  user: {{}}\n\
             contexts:\n- name: t\n  context:\n    cluster: t\n    user: t\n    namespace: default\n"
        ),
    )
    .expect("write kubeconfig");
    let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
    // kube refuses to start when a proxy is set in the environment.
    for proxy in ["HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"] {
        command.env_remove(proxy).env_remove(proxy.to_lowercase());
    }
    let mut child = Killed(
        command
            .args(["--listen=127.0.0.1:0", "--slot-table-name=r-slots"])
            .args(args)
            .env("KUBECONFIG", &kubeconfig)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
        let _ = std::fs::remove_file(&kubeconfig);
    });
    (child, rx)
}

/// Partition 0 of 2.
const OF_TWO: [&str; 2] = ["--partitions=2", "--layout-peers=a:1;b:1"];

/// Waits for a line with `what`; panics if one with `never` comes first.
fn wait_for_line(lines: &mpsc::Receiver<String>, what: &str, never: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let line = lines
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|e| panic!("no line with `{what}`: {e}"));
        if line.contains(what) {
            return;
        }
        assert!(!line.contains(never), "{line}");
    }
}

#[test]
fn a_pod_listens_only_after_it_has_read_the_slot_table() {
    let open = Arc::new(AtomicBool::new(false));
    let api = configmap_api(Arc::clone(&open), None);
    let (_child, lines) = start_in_kubernetes(api, &OF_TWO);
    wait_for_line(&lines, "trying again", "listening on");
    assert!(lines.recv_timeout(Duration::from_millis(700)).is_err());
    open.store(true, Ordering::SeqCst);
    wait_for_line(&lines, "listening on", "trying again");
}

/// While it waits for a table, a stop signal ends the process at once.
#[cfg(unix)]
#[test]
fn a_pod_that_waits_for_the_slot_table_stops_when_told() {
    let (mut child, lines) = start_in_kubernetes(configmap_api(Arc::default(), None), &OF_TWO);
    wait_for_line(&lines, "trying again", "listening on");
    let pid = child.0.id().to_string();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    // Its output ends with it: a clean exit, not a kill by the signal.
    while lines.recv_timeout(Duration::from_secs(10)).is_ok() {}
    assert!(child.0.wait().unwrap().success());
}

/// The slot table of partitions 0 and 1 with a third partition that holds no slot.
fn grown(source: &str) -> rations_server::SlotTable {
    let pods = |names: &[&str]| names.iter().map(|&n| vec![n.to_owned()]).collect();
    let first = rations_server::SlotTable::first(pods(&[source, "b:1"])).unwrap();
    first.with_pods(pods(&[source, "b:1", "c:1"])).unwrap()
}

/// Starts partition 2, which holds no slot, on the snapshots in `dir`.
fn start_without_a_slot(dir: &std::path::Path) -> (Killed, mpsc::Receiver<String>) {
    let table = grown("a:1");
    let slots: Vec<String> = table.slots().iter().map(u32::to_string).collect();
    let object = format!(
        r#"{{"apiVersion":"v1","kind":"ConfigMap","metadata":{{"name":"r-slots","resourceVersion":"1"}},"data":{{"version":"2","slots":"{}","pods":"a:1;b:1;c:1"}}}}"#,
        slots.join(",")
    );
    let api = configmap_api(Arc::new(AtomicBool::new(true)), Some(object));
    let snapshots = format!("--snapshot-dir={}", dir.display());
    let layout = ["--partitions=3", "--layout-peers=a:1;b:1;c:1"];
    start_in_kubernetes(api, &[layout[0], layout[1], "--partition=2", &snapshots])
}

/// As when 4 partitions wrote the volumes and the first slot table was made for 2: the data that
/// partition 2 finds is no copy, and nobody would ever ask for it.
#[test]
fn a_new_partition_refuses_data_that_is_no_copy() {
    let keys: Vec<String> = (0..)
        .map(|i| format!("k{i}"))
        .filter(|k| rations_server::partition_of(k, 4) == 2)
        .take(20)
        .collect();
    let dir = snapshot_of("no-copy", &keys);
    let before = files(&dir);
    let (mut child, lines) = start_without_a_slot(&dir);
    let mut said = String::new();
    while let Ok(line) = lines.recv_timeout(Duration::from_secs(30)) {
        assert!(!line.contains("listening on"), "{line}");
        said.push_str(&line);
    }
    assert!(!child.0.wait().unwrap().success());
    assert!(said.contains("refusing to start"), "{said}");
    assert!(
        keys.iter().any(|k| said.contains(&format!("'{k}'"))),
        "{said}"
    );
    assert_eq!(files(&dir), before);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The counterpart: a replica of the new partition, so the mark has come by its master's log or
/// full sync, starts again from its snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_partition_starts_from_the_snapshot_of_a_copy() {
    use rations::db::{Config, Database};
    use rations::schema::Schema;
    use rations_server::{copy_slots, follow_master, serve, Node, Router, RouterConfig};

    let config = || Config {
        log_enabled: true,
        ..Config::default()
    };
    let mut listeners = Vec::new();
    for _ in 0..2 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect();
    let table = grown(&addrs[0]);
    let node = |partition, node: Node| {
        let router = Router::new(RouterConfig::of_table(partition, &table)).unwrap();
        Arc::new(node.with_router(Arc::new(router)))
    };
    let source = node(0, Node::new(Database::new(config()), "source"));
    let items = source
        .database()
        .create_collection("items", Schema::new())
        .unwrap();
    let slots: Vec<u32> = (0..rations_server::SLOTS).step_by(4).collect();
    let keys = (0..).map(|i| format!("k{i}"));
    for key in keys
        .filter(|k| slots.contains(&rations_server::slot_of(k)))
        .take(20)
    {
        items.insert(&key, &[("f", b"1".as_slice())]).unwrap();
    }
    let master = node(2, Node::new(Database::new(config()), "new"));
    let dir = std::env::temp_dir().join(format!("rations-copy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        ..config()
    });
    let replica = node(2, Node::replica(db.unwrap(), "replica", addrs[1].clone()));
    let mut tasks = Vec::new();
    for (node, listener) in [&source, &master].into_iter().zip(listeners) {
        let serving = serve(Arc::clone(node), listener, std::future::pending());
        tasks.push(tokio::spawn(async move { serving.await.unwrap() }));
    }
    tasks.push(tokio::spawn(copy_slots(Arc::clone(&master), 0, slots)));
    tasks.push(tokio::spawn(follow_master(Arc::clone(&replica))));
    let deadline = Instant::now() + Duration::from_secs(30);
    let copied = |node: &Node| {
        let items = node.database().collection("items");
        items.is_ok_and(|items| items.len() == 20)
    };
    while !copied(&replica) {
        assert!(Instant::now() < deadline, "no copy on the replica");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    replica.database().snapshot().unwrap();
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    // The start below only means something if the snapshot is one of a copy.
    let held = Database::open(Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        ..config()
    })
    .unwrap();
    assert_eq!(held.collection("items").unwrap().len(), 20);
    held.collection(&rations_server::reserved::copy_mark(2))
        .unwrap();
    drop(held);

    let (_child, lines) = start_without_a_slot(&dir);
    wait_for_line(&lines, "listening on", "refusing to start");
    drop(replica);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Most servers have no slot table and so nothing to split: that ends none of the tasks whose loss
/// stops the server, and a stop that was asked for is a clean exit.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_a_slot_table_runs_until_it_is_told_to_stop() {
    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .arg("--listen=127.0.0.1:0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    // Read to its end, so that the server never writes into a closed pipe.
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let (tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let addr = loop {
        let line = lines.recv_timeout(Duration::from_secs(30)).unwrap();
        if let Some((_, addr)) = line.split_once("listening on ") {
            break addr.to_owned();
        }
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut admin = AdminClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    memory(&mut admin).await;
    drop(admin);
    let pid = child.0.id().to_string();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(20);
    let exited = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the server did not stop");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(exited.code(), Some(0));
}

/// With every background task there is (elections, a slot table, the S3 sink and restore) and an API
/// and a bucket that answer nothing useful, none of them ends, and a stop is still a clean exit.
#[cfg(unix)]
#[test]
fn a_server_with_every_background_task_runs_until_it_is_told_to_stop() {
    let table = grown("a:1");
    let slots: Vec<String> = table.slots().iter().map(u32::to_string).collect();
    let object = format!(
        r#"{{"apiVersion":"v1","kind":"ConfigMap","metadata":{{"name":"r-slots","resourceVersion":"1"}},"data":{{"version":"2","slots":"{}","pods":"a:1;b:1;c:1"}}}}"#,
        slots.join(",")
    );
    let api = configmap_api(Arc::new(AtomicBool::new(true)), Some(object));
    let (mut child, lines) = start_in_kubernetes(
        api,
        &[
            "--partitions=3",
            "--layout-peers=a:1;b:1;c:1",
            "--partition=0",
            "--election=kubernetes",
            "--s3-bucket=startup-test",
            "--s3-region=us-east-1",
            "--s3-endpoint=https://127.0.0.1:9",
        ],
    );
    wait_for_line(&lines, "listening on", "background task");
    std::thread::sleep(Duration::from_secs(3));
    assert!(child.0.try_wait().unwrap().is_none(), "the server stopped");
    let pid = child.0.id().to_string();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut said = Vec::new();
    let exited = loop {
        said.extend(lines.try_iter());
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "the server did not stop: {said:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(exited.code(), Some(0), "{said:?}");
    assert!(
        !said.iter().any(|l| l.contains("background task")),
        "{said:?}"
    );
}

/// Starts a server on the snapshots in `dir`; what it says comes line by line.
fn start_with_snapshots(dir: &std::path::Path) -> (Killed, mpsc::Receiver<String>) {
    let mut child = Killed(
        Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .arg("--listen=127.0.0.1:0")
            .arg(format!("--snapshot-dir={}", dir.display()))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server"),
    );
    let stderr = child.0.stderr.take().expect("stderr is piped");
    let (tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    (child, lines)
}

/// The lines up to and with the first that contains `what`.
fn lines_until(lines: &mpsc::Receiver<String>, what: &str) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seen = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = lines
            .recv_timeout(left)
            .unwrap_or_else(|e| panic!("no line with `{what}`: {e}; {seen:?}"));
        seen.push(line);
        if seen.last().is_some_and(|line| line.contains(what)) {
            return seen;
        }
    }
}

/// Sends SIGTERM to `child` and waits for its end; how it ended, and after how long.
#[cfg(unix)]
fn stop(child: &mut Killed) -> (std::process::ExitStatus, Duration) {
    let pid = child.0.id().to_string();
    let told = Instant::now();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            return (status, told.elapsed());
        }
        assert!(
            told.elapsed() < Duration::from_secs(60),
            "the server did not stop"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

const LOADS: &str = "loading the snapshot; until then ";
const LOADED: &str = "loading the snapshot took ";
const LISTENS: &str = "listening on ";

async fn connect(address: &str) -> Channel {
    let channel = Channel::from_shared(format!("http://{address}")).unwrap();
    channel.connect().await.expect("connect")
}

async fn has(data: &mut DataClient<Channel>, key: &str) -> bool {
    let request = pb::ExistsRequest {
        collection: "items".to_owned(),
        key: key.to_owned(),
        ..Default::default()
    };
    data.exists(request).await.unwrap().into_inner().exists
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_port_is_open_before_the_snapshot_is_loaded() {
    let dir = snapshot_of("open-port", &["k".to_owned()]);
    let (_child, lines) = start_with_snapshots(&dir);
    let said = lines_until(&lines, LISTENS);
    let at = |what: &str| said.iter().position(|line| line.contains(what)).unwrap();
    assert!(at(LOADS) < at(LOADED), "{said:?}");
    assert!(at(LOADED) < at(LISTENS), "{said:?}");
    let (_, address) = said[at(LISTENS)].split_once(LISTENS).unwrap();
    // The port was open under this address already.
    assert!(said[at(LOADS)].contains(address), "{said:?}");
    assert!(has(&mut DataClient::new(connect(address).await), "k").await);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Half a load is no data to write, and the next start needs the snapshot as it was.
#[cfg(unix)]
#[test]
fn a_stop_during_the_load_ends_at_once() {
    // Enough that the load outlasts the signal by far.
    let keys: Vec<String> = (0..300_000).map(|i| format!("k{i}")).collect();
    let dir = snapshot_of("stop-load", &keys);
    let content = || {
        let read = |name| (std::fs::read(dir.join(&name)).unwrap(), name);
        files(&dir).into_iter().map(read).collect::<Vec<_>>()
    };
    let before = content();
    let (mut child, lines) = start_with_snapshots(&dir);
    lines_until(&lines, LOADS);
    let (status, took) = stop(&mut child);
    let rest: Vec<String> = lines.iter().collect();
    assert_eq!(status.code(), Some(0), "{rest:?}");
    assert!(took < Duration::from_secs(5), "{took:?}");
    // Else this test has shown nothing.
    assert!(!rest.iter().any(|l| l.contains(LOADED)), "{rest:?}");
    assert!(content() == before, "the snapshot files changed");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_with_an_open_connection_writes_the_final_snapshot() {
    let dir = snapshot_of("open-connection", &["k".to_owned()]);
    let before = files(&dir);
    let (mut child, lines) = start_with_snapshots(&dir);
    let said = lines_until(&lines, LISTENS).pop().unwrap();
    let address = said.split_once(LISTENS).unwrap().1;
    // It says nothing and never closes.
    let _silent = TcpStream::connect(address).unwrap();
    let mut data = DataClient::new(connect(address).await);
    let last = pb::InsertRequest {
        collection: "items".to_owned(),
        key: "last".to_owned(),
        fields: vec![pb::Field {
            name: "f".to_owned(),
            value: b"1".to_vec(),
        }],
        ..Default::default()
    };
    data.insert(last).await.unwrap();
    let (status, took) = tokio::task::spawn_blocking(move || stop(&mut child))
        .await
        .unwrap();
    let rest: Vec<String> = lines.iter().collect();
    assert_eq!(status.code(), Some(0), "{rest:?}");
    assert!(took < Duration::from_secs(15), "{took:?}");
    let closed = |line: &&String| line.contains("closing the database took ");
    assert_eq!(rest.iter().filter(closed).count(), 1, "{rest:?}");
    // One more, not two: the time in the log line is all that the snapshot takes.
    let new = files(&dir)
        .into_iter()
        .filter(|name| !before.contains(name));
    assert_eq!(new.count(), 1);

    let (_child, lines) = start_with_snapshots(&dir);
    let said = lines_until(&lines, LISTENS).pop().unwrap();
    let address = said.split_once(LISTENS).unwrap().1;
    assert!(has(&mut DataClient::new(connect(address).await), "last").await);
    std::fs::remove_dir_all(&dir).unwrap();
}
