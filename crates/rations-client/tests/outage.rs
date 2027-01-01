//! How long an interruption lasts, as `records outage URL` of the example `records` measures it, and
//! what the script behind `make failover-test` needs before it starts a cluster.

mod support;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rations_client::pb::{self, data_client::DataClient};
use rations_server::{MemoryProbe, MemoryUsage};
use support::{cluster, nodes};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// How long the probe may take to start or to end.
const PATIENCE: Duration = Duration::from_secs(30);
/// How much later than the criteria say a failure ends here: the probe reads `now` a little after the
/// test wrote it, and counts from there.
const MARGIN: Duration = Duration::from_millis(200);
/// The most that a recovery may be seen late.
const LATE: Duration = Duration::from_secs(2);

// ---------------------------------------------------------------- the way to the server

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    /// The server answers.
    Open,
    /// Every connection is closed at once.
    Closed,
    /// Connections are accepted, and nothing ever answers on them.
    Silent,
}

/// An address in front of a pod. The way to the pod can be closed and opened again.
struct Gate {
    addr: SocketAddr,
    way: watch::Sender<Way>,
}

impl Gate {
    async fn new(pod: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (way, now) = watch::channel(Way::Open);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let mut now = now.clone();
                let way = *now.borrow_and_update();
                match way {
                    Way::Open => {
                        tokio::spawn(async move {
                            tokio::select! {
                                _ = now.wait_for(|way| *way != Way::Open) => {}
                                () = forward(client, pod) => {}
                            }
                        });
                    }
                    Way::Closed => drop(client),
                    Way::Silent => {
                        // Held until the client gives up, also when the way is open again.
                        tokio::spawn(swallow(client));
                    }
                }
            }
        });
        Self { addr, way }
    }

    /// Changes the way for new connections; those to the pod are cut when it is no longer open.
    fn set(&self, way: Way) {
        self.way.send_replace(way);
    }
}

async fn forward(mut client: TcpStream, pod: SocketAddr) {
    if let Ok(mut server) = TcpStream::connect(pod).await {
        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
    }
}

async fn swallow(mut client: TcpStream) {
    let mut buf = [0u8; 4096];
    while client.read(&mut buf).await.is_ok_and(|n| n > 0) {}
}

// ---------------------------------------------------------------- the probe

/// The example `records`, built from the sources as they are now.
///
/// The choice of crates and features is that of `make test`, which then has nothing to build here.
fn records() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        // The folder `tmp` is in the one that this test was built in.
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).parent().unwrap();
        let out = Command::new(env!("CARGO"))
            .args(["build", "--locked", "--workspace", "--all-features"])
            .args(["--example", "records", "--message-format=json"])
            .arg("--target-dir")
            .arg(target)
            .current_dir(root())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "the example does not build:\n{stderr}"
        );
        let messages = String::from_utf8(out.stdout).unwrap();
        let program = messages
            .lines()
            .filter_map(|line| line.split_once("\"executable\":\"")?.1.split_once('"'))
            .map(|(path, _)| path.replace("\\\\", "\\"))
            .next_back();
        PathBuf::from(program.expect("cargo names the program"))
    })
}

/// A running `records outage`.
struct Probe {
    child: Child,
    input: Option<ChildStdin>,
    lines: Receiver<String>,
    stderr: Option<JoinHandle<String>>,
}

/// What a probe left behind when it had ended.
#[derive(Debug)]
struct Outcome {
    status: ExitStatus,
    /// The lines after `ready`.
    lines: Vec<String>,
    stderr: String,
}

/// The two numbers of a line.
#[derive(Debug, PartialEq, Eq)]
struct Times {
    first_good: u128,
    last_failed: u128,
}

impl Probe {
    /// Starts it, and waits until it is ready.
    fn start(gate: &Gate) -> Self {
        let mut child = Command::new(records())
            .args(["outage", &format!("http://{}", gate.addr)])
            .env_remove("BYTES")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let (sender, lines) = channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        let mut stderr = child.stderr.take().unwrap();
        let stderr = std::thread::spawn(move || {
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text);
            text
        });
        let mut probe = Self {
            input: child.stdin.take(),
            child,
            lines,
            stderr: Some(stderr),
        };
        match probe.lines.recv_timeout(PATIENCE) {
            Ok(line) => assert_eq!(line, "ready"),
            Err(why) => {
                let _ = probe.child.kill();
                let stderr = probe.stderr.take().unwrap().join().unwrap();
                panic!("`records outage` is not ready ({why}): {stderr}");
            }
        }
        probe
    }

    /// Says that the failure starts now; the time at which it said so.
    fn now(&mut self) -> Instant {
        let now = Instant::now();
        let input = self.input.as_mut().unwrap();
        input.write_all(b"now\n").unwrap();
        input.flush().unwrap();
        now
    }

    /// Ends the input, and waits for the end of the probe.
    fn end(mut self) -> Outcome {
        drop(self.input.take());
        let began = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(
                began.elapsed() < PATIENCE,
                "`records outage` goes on after its input ended"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        Outcome {
            status,
            lines: self.lines.iter().collect(),
            stderr: self.stderr.take().unwrap().join().unwrap(),
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Outcome {
    /// The times of the calls of `kind`; `None` without a line for them.
    fn times(&self, kind: &str) -> Option<Times> {
        let mut of_kind = self
            .lines
            .iter()
            .filter_map(|line| line.strip_prefix(kind)?.strip_prefix(' '));
        let line = of_kind.next()?;
        assert_eq!(of_kind.next(), None, "one line for {kind}: {self:?}");
        let times = line
            .strip_prefix("first_good_ms=")
            .and_then(|rest| rest.split_once(" last_failed_ms="))
            .and_then(|(good, failed)| {
                Some(Times {
                    first_good: good.parse().ok()?,
                    last_failed: failed.parse().ok()?,
                })
            });
        Some(times.unwrap_or_else(|| panic!("not the promised form: {self:?}")))
    }

    /// The times of the writes and of the reads, when both recovered.
    fn recovered(&self) -> [Times; 2] {
        assert!(self.status.success(), "{self:?}");
        assert_eq!(self.lines.len(), 2, "a line per kind, no more: {self:?}");
        ["write", "read"].map(|kind| {
            self.times(kind)
                .unwrap_or_else(|| panic!("no line for {kind}: {self:?}"))
        })
    }

    /// Checks that the probe failed because calls of `kind` did not recover.
    fn did_not_recover(&self, kind: &str) {
        assert!(!self.status.success(), "{self:?}");
        assert_eq!(self.times(kind), None, "no time for {kind}: {self:?}");
        let named = self
            .stderr
            .split(|c: char| !c.is_alphabetic())
            .any(|word| word.to_lowercase().trim_end_matches('s') == kind);
        assert!(named, "stderr names {kind}: {self:?}");
    }
}

async fn until(began: Instant, after: Duration) {
    tokio::time::sleep_until((began + after).into()).await;
}

// ---------------------------------------------------------------- C1 to C4

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interruption_is_measured() {
    let gate = Gate::new(cluster(1).await[0]).await;
    let mut probe = Probe::start(&gate);
    let down = Duration::from_secs(2);

    let now = probe.now();
    gate.set(Way::Closed);
    until(now, down + MARGIN).await;
    gate.set(Way::Open);
    let latest = (now.elapsed() + LATE).as_millis();
    until(now, down + MARGIN + LATE).await;

    for times in probe.end().recovered() {
        assert!(times.first_good >= down.as_millis(), "{times:?}");
        assert!(times.first_good <= latest, "{times:?}, at most {latest}");
        // Calls went on failing until the end of the interruption.
        assert!(times.last_failed >= down.as_millis() / 2, "{times:?}");
        assert!(times.last_failed <= latest, "{times:?}, at most {latest}");
    }
}

/// Calls that hang end at their limit of 2 s. The ones started after the recovery do not wait for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_that_hang_do_not_hide_the_recovery() {
    let gate = Gate::new(cluster(1).await[0]).await;
    let mut probe = Probe::start(&gate);
    let down = Duration::from_secs(3);

    let now = probe.now();
    gate.set(Way::Silent);
    until(now, down + MARGIN).await;
    gate.set(Way::Open);
    let latest = (now.elapsed() + LATE).as_millis();
    until(now, down + MARGIN + LATE + Duration::from_millis(500)).await;

    for times in probe.end().recovered() {
        assert!(times.first_good >= down.as_millis(), "{times:?}");
        assert!(times.first_good <= latest, "{times:?}, at most {latest}");
        // The last call before the recovery failed after the first good one.
        assert!(times.last_failed > times.first_good, "{times:?}");
    }
}

/// Calls that hang for a short time fail only at their limit of 2 s. The recovery is seen before that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_shorter_than_the_limit_of_a_call_is_not_rounded_up() {
    let gate = Gate::new(cluster(1).await[0]).await;
    let mut probe = Probe::start(&gate);
    let down = Duration::from_millis(500);

    let now = probe.now();
    gate.set(Way::Silent);
    until(now, down + MARGIN).await;
    gate.set(Way::Open);
    until(now, Duration::from_secs(4)).await;

    for times in probe.end().recovered() {
        assert!(times.first_good >= down.as_millis(), "{times:?}");
        assert!(times.first_good < 1800, "{times:?}");
        assert!(times.last_failed >= 2000, "{times:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_good_call_before_the_failure_is_no_recovery() {
    let gate = Gate::new(cluster(1).await[0]).await;
    let mut probe = Probe::start(&gate);

    let now = probe.now();
    until(now, Duration::from_secs(1)).await;
    gate.set(Way::Closed);
    until(now, Duration::from_secs(3) + MARGIN).await;
    gate.set(Way::Open);
    let latest = (now.elapsed() + LATE).as_millis();
    until(now, Duration::from_secs(3) + MARGIN + LATE).await;

    for times in probe.end().recovered() {
        assert!(times.first_good >= 3000, "{times:?}");
        assert!(times.first_good <= latest, "{times:?}, at most {latest}");
        assert!(times.last_failed > 1000, "{times:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_failure_the_times_are_zero() {
    let gate = Gate::new(cluster(1).await[0]).await;
    let mut probe = Probe::start(&gate);
    // A failure that is over before `now` does not count.
    gate.set(Way::Closed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    gate.set(Way::Open);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let now = probe.now();
    until(now, Duration::from_secs(1)).await;

    let zero = || Times {
        first_good: 0,
        last_failed: 0,
    };
    assert_eq!(probe.end().recovered(), [zero(), zero()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_recovery_is_an_error() {
    let gate = Gate::new(cluster(1).await[0]).await;
    let mut probe = Probe::start(&gate);

    let now = probe.now();
    until(now, Duration::from_millis(300)).await;
    gate.set(Way::Closed);
    until(now, Duration::from_secs(1)).await;

    let outcome = probe.end();
    outcome.did_not_recover("write");
    outcome.did_not_recover("read");
}

/// Memory numbers that the test sets. A pod that is full refuses writes and answers reads.
#[derive(Clone, Debug)]
struct Gauge(Arc<AtomicU64>);

const LIMIT: u64 = 8 << 30;

impl MemoryProbe for Gauge {
    fn usage(&self) -> MemoryUsage {
        MemoryUsage {
            live_bytes: self.0.load(Ordering::SeqCst),
            process_bytes: 1,
            limit_bytes: LIMIT,
        }
    }
}

/// A pod, the way to it, and its memory gauge.
async fn pod_that_can_be_full() -> (SocketAddr, Gate, Gauge) {
    let gauge = Gauge(Arc::new(AtomicU64::new(1 << 20)));
    let build =
        |node: rations_server::Node| node.with_memory_probe(gauge.clone()).with_memory_guard(50);
    let pod = nodes(1, build).await[0].0;
    (pod, Gate::new(pod).await, gauge)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_that_do_not_recover_are_an_error_although_reads_do() {
    let (_, gate, gauge) = pod_that_can_be_full().await;
    let mut probe = Probe::start(&gate);

    let now = probe.now();
    gate.set(Way::Closed);
    gauge.0.store(LIMIT, Ordering::SeqCst);
    until(now, Duration::from_secs(1)).await;
    gate.set(Way::Open);
    until(now, Duration::from_secs(3)).await;

    let outcome = probe.end();
    outcome.did_not_recover("write");
    let read = outcome.times("read");
    assert!(read.is_some_and(|t| t.first_good > 0), "{outcome:?}");
}

/// A master that lost the record answers the read, but not with its value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_without_the_record_is_no_recovery() {
    let (pod, gate, gauge) = pod_that_can_be_full().await;
    let mut probe = Probe::start(&gate);

    let now = probe.now();
    gate.set(Way::Closed);
    // No write may bring the record back.
    gauge.0.store(LIMIT, Ordering::SeqCst);
    until(now, Duration::from_millis(500)).await;
    let mut data = DataClient::connect(format!("http://{pod}")).await.unwrap();
    let record = pb::KeyRequest {
        collection: "records".into(),
        key: "r0".into(),
        ..Default::default()
    };
    data.delete(record).await.unwrap();
    gate.set(Way::Open);
    until(now, Duration::from_secs(2)).await;
    let left = pb::GetRequest {
        collection: "records".into(),
        key: "r0".into(),
        ..Default::default()
    };
    let left = data.get(left).await.unwrap().into_inner();
    assert!(!left.found, "the test needs the record to stay away");

    let outcome = probe.end();
    outcome.did_not_recover("write");
    outcome.did_not_recover("read");
}

// ---------------------------------------------------------------- C5

const TOOLS: [&str; 5] = ["docker", "kind", "kubectl", "python3", "cargo"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A folder of this test that goes away with it.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let name = format!("outage-{}-{name}", std::process::id());
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs the script with stand-ins for its tools, which only note their calls, and without the tool
/// `missing`. Checks that it ends with 2 and has created nothing; what it says on stderr.
#[cfg(unix)]
fn refused(name: &str, missing: Option<&str>, runs: Option<&str>) -> String {
    use std::os::unix::fs::{symlink, PermissionsExt};

    let folder = Folder::new(name);
    let [bin, tmp] = ["bin", "tmp"].map(|name| folder.0.join(name));
    std::fs::create_dir(&bin).unwrap();
    std::fs::create_dir(&tmp).unwrap();
    let [calls, stderr] = ["calls", "stderr"].map(|name| folder.0.join(name));
    std::fs::write(&calls, "").unwrap();

    // The usual commands of the system, but not the real tools.
    for from in ["/usr/bin", "/bin"] {
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let command = entry.file_name();
            if !TOOLS.iter().any(|tool| command == *tool) && command != "helm" {
                // Most are in both folders.
                let _ = symlink(entry.path(), bin.join(command));
            }
        }
    }
    for tool in TOOLS.into_iter().filter(|tool| Some(*tool) != missing) {
        // The script may calculate with python3, which creates nothing.
        let path = std::env::var_os("PATH").unwrap_or_default();
        let real = std::env::split_paths(&path)
            .map(|dir| dir.join(tool))
            .find(|file| tool == "python3" && file.is_file());
        let file = bin.join(tool);
        if let Some(real) = real {
            symlink(real, file).unwrap();
            continue;
        }
        let text = format!("#!/bin/sh\necho \"{tool} $*\" >>'{}'\n", calls.display());
        std::fs::write(&file, text).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let script = root().join("deploy/failover/run.sh");
    assert!(script.is_file(), "{} is missing", script.display());
    let mut command = Command::new(&script);
    command
        .env("PATH", &bin)
        .env("TMPDIR", &tmp)
        .env_remove("RUNS")
        .current_dir(root())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&stderr).unwrap());
    if let Some(runs) = runs {
        command.env("RUNS", runs);
    }
    let mut child = command.spawn().unwrap();
    let began = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if began.elapsed() > PATIENCE {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };

    let said = std::fs::read_to_string(&stderr).unwrap();
    let calls = std::fs::read_to_string(&calls).unwrap();
    let code = status.and_then(|status| status.code());
    assert_eq!(code, Some(2), "{name}: {said}\ncalls:\n{calls}");
    let creates = ["create", "build", "buildx", "run", "pull", "load", "apply"];
    let created = calls.split_whitespace().any(|word| creates.contains(&word));
    assert!(!created, "{name}: it created something:\n{calls}");
    let left: Vec<_> = std::fs::read_dir(&tmp).unwrap().flatten().collect();
    assert!(left.is_empty(), "{name}: it left files: {left:?}");
    said
}

#[cfg(unix)]
#[test]
fn the_script_says_what_it_needs() {
    for tool in TOOLS {
        let said = refused(&format!("no-{tool}"), Some(tool), None);
        let named = said
            .split(|c: char| !c.is_alphanumeric())
            .any(|word| word == tool);
        assert!(named, "without {tool}: {said}");
    }
    for (name, runs) in [
        ("zero", "0"),
        ("negative", "-1"),
        ("fraction", "1.5"),
        ("word", "many"),
    ] {
        let said = refused(&format!("runs-{name}"), None, Some(runs));
        assert!(said.contains("RUNS"), "with RUNS={runs}: {said}");
    }
}
