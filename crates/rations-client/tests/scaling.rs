//! `make scaling-test` (`deploy/scaling/run.sh`) on a small scale: every machine is `local`, or a stand-in for
//! `ssh` and `scp` plays machines with other names on this PC. No real remote machine is involved.
//!
//! What these tests read, beside the settings that the script documents:
//!
//! * The two tables on standard output. Each header cell has the number of cores or partitions first, such as
//!   `2 cores` or `4 partitions`. The rows are the hash set, the search and the aggregation. A rate that a busy
//!   client may have limited ends with `*`, and a line below says what that means, with the limit of `80 %`.
//! * Other lines on standard output: the settings as `NAME=value`, a line for the server and for each client
//!   with CPU model, `N physical cores`, memory as `N GiB` and system, and for each step
//!   `Busiest client, <step>: N %`.
//! * Progress on standard error, a line for each measured rate: `<step>, run 2 of 3, search: 1234 calls/s`.
//!   The names of the calls in it contain `set`, `search` or `aggregate`, as in the tables.
//! * `<step>` is `1 partition with 1 core`, `1 partition with 2 cores` or `2 partitions with 1 core each`.
//! * The programs are called `rations-server` and `scaling` where they run too, and the temporary folder on
//!   each machine is called `rations-scaling.` and some random characters.
#![cfg(target_os = "linux")]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::net::SocketAddr;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use rations_client::pb::{
    self, forward_reply::Kind, internal_client::InternalClient, rations_client::RationsClient,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

mod support;

/// How long a run may take, with the programs not optimized and other tests next to it.
const PATIENCE: Duration = Duration::from_secs(180);
/// How long a refusal, or the end after a failure or an interrupt, may take.
const SOON: Duration = Duration::from_secs(60);
/// Marks the processes of a run: everything that the script starts has this variable too.
const MARK: &str = "SCALING_TEST_MARK";
/// The machine that a stand-in for `ssh` plays.
const MACHINE: &str = "SCALING_TEST_MACHINE";
/// Makes [`slow_server`] a server; its value is the arguments of `rations-server`.
const SLOW_SERVER: &str = "SCALING_TEST_SLOW_SERVER";
/// How long the answers of the slow server take.
const SLOWNESS: Duration = Duration::from_millis(200);

const SETTINGS: [&str; 12] = [
    "SERVER",
    "CLIENTS",
    "SERVER_ADDR",
    "CORES",
    "PARTITIONS",
    "CORES_PER_PARTITION",
    "RECORDS",
    "SECS",
    "RUNS",
    "CALLS_PER_CORE",
    "PORT",
    "BIN_DIR",
];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

// ---------------------------------------------------------------- the programs

/// `rations-server` and the example `scaling`, built from the sources as they are now.
///
/// The choice of crates and features is that of `make test`, which then has little to build here.
fn programs() -> &'static [PathBuf; 2] {
    static BUILT: OnceLock<[PathBuf; 2]> = OnceLock::new();
    BUILT.get_or_init(|| {
        // The folder `tmp` is in the one that this test was built in.
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).parent().unwrap();
        let out = Command::new(env!("CARGO"))
            .args(["build", "--locked", "--workspace", "--all-features"])
            .args(["--bin", "rations-server", "--example", "scaling"])
            .arg("--message-format=json")
            .arg("--target-dir")
            .arg(target)
            .current_dir(root())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "the programs do not build:\n{stderr}");
        let messages = String::from_utf8(out.stdout).unwrap();
        ["rations-server", "scaling"].map(|name| {
            messages
                .lines()
                .filter_map(|line| line.split_once("\"executable\":\"")?.1.split_once('"'))
                .map(|(path, _)| PathBuf::from(path))
                .find(|path| path.file_name().is_some_and(|file| file == name))
                .unwrap_or_else(|| panic!("cargo does not name {name}"))
        })
    })
}

fn write_program(file: &Path, text: &str) {
    fs::write(file, text).unwrap();
    fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
}

// ---------------------------------------------------------------- a run

/// What a run of the script needs; it goes away with the test.
struct Setup {
    folder: PathBuf,
    mark: String,
    port: u16,
    path: String,
    env: BTreeMap<String, String>,
}

impl Setup {
    /// A run on this PC with two clients, one record size and short times. It has no programs yet.
    fn without_programs(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let script = root().join("deploy/scaling/run.sh");
        assert!(script.is_file(), "{} is missing", script.display());

        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let mark = format!("scaling-{}-{n}-{name}", std::process::id());
        let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(&mark);
        let _ = fs::remove_dir_all(&folder);
        for dir in ["bin", "tmp"] {
            fs::create_dir_all(folder.join(dir)).unwrap();
        }
        let port = free_ports(n);
        let mut setup = Self {
            folder,
            mark,
            port,
            path: std::env::var("PATH").unwrap(),
            env: BTreeMap::new(),
        };
        let bin = setup.bin().display().to_string();
        setup.set(&[
            ("SERVER", "local"),
            ("CLIENTS", "local,local"),
            ("CORES", "1"),
            ("PARTITIONS", "1"),
            ("CORES_PER_PARTITION", "1"),
            ("RECORDS", "200"),
            ("SECS", "1"),
            ("RUNS", "1"),
            ("CALLS_PER_CORE", "8"),
            ("PORT", &port.to_string()),
            ("BIN_DIR", &bin),
        ]);
        setup
    }

    fn new(name: &str) -> Self {
        let setup = Self::without_programs(name);
        for program in programs() {
            let file = setup.bin().join(program.file_name().unwrap());
            fs::hard_link(program, file).unwrap();
        }
        setup
    }

    fn set(&mut self, settings: &[(&str, &str)]) {
        for (name, value) in settings {
            self.env.insert((*name).into(), (*value).into());
        }
    }

    fn bin(&self) -> PathBuf {
        self.folder.join("bin")
    }

    /// The `TMPDIR` of this PC, and of the machines that stand-ins play.
    fn tmp(&self) -> PathBuf {
        self.folder.join("tmp")
    }

    fn start(&self) -> Run<'_> {
        let [out, err] = ["out", "err"].map(|name| self.folder.join(name));
        let mut command = Command::new(root().join("deploy/scaling/run.sh"));
        for name in SETTINGS {
            command.env_remove(name);
        }
        let child = command
            .envs(&self.env)
            .env("PATH", &self.path)
            .env("TMPDIR", self.tmp())
            .env(MARK, &self.mark)
            .current_dir(root())
            .stdin(Stdio::null())
            .stdout(File::create(&out).unwrap())
            .stderr(File::create(&err).unwrap())
            // Ctrl-C reaches all processes of the group, and not this test.
            .process_group(0)
            .spawn()
            .unwrap();
        Run {
            setup: self,
            child,
            out,
            err,
        }
    }

    /// Runs the script to its end, which has to be good.
    fn good(&self) -> Ended {
        let ended = self.start().wait(PATIENCE);
        assert_eq!(ended.code, Some(0), "{ended}");
        ended
    }

    /// The processes that the script has started and that are still there.
    fn processes(&self) -> Vec<Process> {
        let wanted = format!("{MARK}={}", self.mark);
        let mut found = Vec::new();
        for entry in fs::read_dir("/proc").unwrap().flatten() {
            let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
                continue;
            };
            // A process that has ended meanwhile has no environment.
            let Ok(environ) = fs::read(entry.path().join("environ")) else {
                continue;
            };
            let environ = String::from_utf8_lossy(&environ).into_owned();
            let mut variables = environ.split('\0');
            if !variables.clone().any(|variable| variable == wanted) {
                continue;
            }
            let machine = variables
                .find_map(|variable| variable.strip_prefix(MACHINE)?.strip_prefix('='))
                .unwrap_or("local")
                .to_owned();
            if let Ok(name) = fs::read_to_string(entry.path().join("comm")) {
                let name = name.trim_end().to_owned();
                found.push(Process { pid, name, machine });
            }
        }
        found
    }

    fn named(&self, name: &str) -> Vec<Process> {
        let mut found = self.processes();
        found.retain(|process| process.name == name);
        found
    }

    /// Fails if a server, a client or a file of the run is left.
    fn assert_nothing_left(&self, when: &str) {
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let mut left = self.processes();
            // The name of the slow server is that of this test, which begins with `scaling` as well.
            left.retain(|p| p.name.starts_with("rations-server") || p.name.starts_with("scaling"));
            if left.is_empty() {
                break;
            }
            assert!(Instant::now() < deadline, "{when}: still running: {left:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
        let left: Vec<_> = files_in(&self.tmp());
        assert!(left.is_empty(), "{when}: left behind: {left:?}");
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        // Only what this run has started, if the script did not stop it.
        for process in self.processes() {
            signal("KILL", &process.pid.to_string());
        }
        let _ = fs::remove_dir_all(&self.folder);
    }
}

fn files_in(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .collect()
}

/// The first of four ports that nothing listens on. They are below those that the system gives away.
fn free_ports(n: usize) -> u16 {
    let first = (std::process::id() as usize * 131 + n * 7) % 2_500;
    (0..2_500)
        .map(|i| 20_000 + ((first + i) % 2_500 * 4) as u16)
        .find(|port| {
            (*port..port + 4).all(|port| std::net::TcpListener::bind(("127.0.0.1", port)).is_ok())
        })
        .expect("four free ports")
}

fn signal(name: &str, to: &str) {
    let _ = Command::new("kill")
        .args(["-s", name, "--", to])
        .stderr(Stdio::null())
        .status();
}

#[derive(Debug)]
struct Process {
    pid: u32,
    name: String,
    machine: String,
}

impl Process {
    /// The CPUs that the threads of the process may use; nothing if it has ended.
    fn cpus(&self) -> BTreeSet<usize> {
        let tasks = fs::read_dir(format!("/proc/{}/task", self.pid));
        let mut cpus = BTreeSet::new();
        for task in tasks.into_iter().flatten().flatten() {
            let status = fs::read_to_string(task.path().join("status")).unwrap_or_default();
            let list = status
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:"));
            for range in list.unwrap_or_default().trim().split(',') {
                let (first, last) = range.split_once('-').unwrap_or((range, range));
                if let (Ok(first), Ok(last)) = (first.parse::<usize>(), last.parse()) {
                    cpus.extend(first..=last);
                }
            }
        }
        cpus
    }
}

/// A script that runs.
struct Run<'a> {
    setup: &'a Setup,
    child: Child,
    out: PathBuf,
    err: PathBuf,
}

impl Run<'_> {
    fn has_ended(&mut self) -> bool {
        self.child.try_wait().unwrap().is_some()
    }

    fn wait(mut self, limit: Duration) -> Ended {
        let began = Instant::now();
        while !self.has_ended() {
            let said = self.said();
            assert!(
                began.elapsed() < limit,
                "still running after {limit:?}: {said}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        self.said()
    }

    fn said(&mut self) -> Ended {
        Ended {
            code: self.child.try_wait().unwrap().and_then(|s| s.code()),
            out: fs::read_to_string(&self.out).unwrap(),
            err: fs::read_to_string(&self.err).unwrap(),
        }
    }

    /// Waits until at least `servers` servers and `clients` clients run.
    fn wait_for(&mut self, servers: usize, clients: usize) {
        let began = Instant::now();
        loop {
            let running = ["rations-server", "scaling"].map(|name| self.setup.named(name).len());
            if running[0] >= servers && running[1] >= clients {
                return;
            }
            let said = self.said();
            assert!(!self.has_ended(), "it ended too early: {said}");
            assert!(
                began.elapsed() < PATIENCE,
                "{running:?} servers and clients run, not {servers} and {clients}: {said}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Run<'_> {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            signal("KILL", &format!("-{}", self.child.id()));
            let _ = self.child.wait();
        }
    }
}

/// What a script said, and its status if it has ended by itself.
struct Ended {
    code: Option<i32>,
    out: String,
    err: String,
}

impl std::fmt::Display for Ended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { code, out, err } = self;
        write!(f, "status {code:?}\n-- stdout\n{out}\n-- stderr\n{err}")
    }
}

// ---------------------------------------------------------------- the tables

const CALLS: [&str; 3] = ["set", "search", "aggregate"];

/// A Markdown table, without the line below its header.
#[derive(Debug)]
struct Table(Vec<Vec<String>>);

fn tables(text: &str) -> Vec<Table> {
    let mut tables = Vec::new();
    let mut rows: Vec<Vec<String>> = Vec::new();
    for line in text.lines().map(str::trim).chain([""]) {
        if let Some(row) = line.strip_prefix('|') {
            let row = row.strip_suffix('|').unwrap_or(row);
            rows.push(row.split('|').map(|cell| cell.trim().to_owned()).collect());
        } else if !rows.is_empty() {
            let mut rows = std::mem::take(&mut rows);
            assert!(rows.len() > 1, "a table has two lines at least: {rows:?}");
            let line = rows.remove(1);
            let is_line =
                |cell: &String| cell.contains('-') && cell.trim_matches([':', '-']).is_empty();
            assert!(
                line.iter().all(is_line),
                "no line below the header: {line:?}"
            );
            tables.push(Table(rows));
        }
    }
    tables
}

/// The first whole number in `text`.
fn number_in(text: &str) -> Option<u64> {
    text.split(|c: char| !c.is_ascii_digit())
        .find(|digits| !digits.is_empty())?
        .parse()
        .ok()
}

impl Table {
    fn is_about_partitions(&self) -> bool {
        self.0[0].concat().to_lowercase().contains("partition")
    }

    fn is_about_cores(&self) -> bool {
        !self.is_about_partitions() && self.0[0].concat().to_lowercase().contains("core")
    }

    fn columns(&self) -> Vec<u64> {
        let header = self.0[0].iter().skip(1);
        header.map(|cell| number_in(cell).unwrap_or(0)).collect()
    }

    /// The cells of a call, without its name.
    fn row(&self, call: &str) -> &[String] {
        let mut rows = self.0[1..].iter().filter(|row| is_call(&row[0], call));
        let row = rows
            .next()
            .unwrap_or_else(|| panic!("no row for {call}: {self:?}"));
        assert!(rows.next().is_none(), "two rows for {call}: {self:?}");
        assert_eq!(row.len(), self.0[0].len(), "a short row: {self:?}");
        &row[1..]
    }

    /// The rates of a call.
    fn rates(&self, call: &str) -> Vec<f64> {
        self.row(call).iter().map(|cell| rate(cell)).collect()
    }
}

fn is_call(name: &str, call: &str) -> bool {
    name.to_lowercase().contains(call)
}

fn rate(cell: &str) -> f64 {
    let number = cell.trim_end_matches(['*', ' ', '\\']).replace(',', "");
    let rate = number.parse::<f64>();
    rate.unwrap_or_else(|_| panic!("{cell:?} is no number of calls"))
}

fn is_marked(cell: &str) -> bool {
    cell.ends_with('*')
}

/// The table with a column for each number of cores, and the one for the partitions. They are the only ones.
fn both_tables(ended: &Ended) -> [Table; 2] {
    let mut tables = tables(&ended.out);
    assert_eq!(tables.len(), 2, "{ended}");
    tables.sort_by_key(Table::is_about_partitions);
    let tables: [Table; 2] = tables.try_into().unwrap();
    assert!(tables[0].is_about_cores(), "{ended}");
    assert!(tables[1].is_about_partitions(), "{ended}");
    for table in &tables {
        assert_eq!(
            table.0.len(),
            1 + CALLS.len(),
            "a row for each call: {ended}"
        );
    }
    tables
}

fn assert_no_table(ended: &Ended) {
    let has_row = ended
        .out
        .lines()
        .any(|line| line.trim_start().starts_with('|'));
    assert!(
        !has_row,
        "a table although the run is not finished: {ended}"
    );
}

// ---------------------------------------------------------------- C1

#[test]
fn a_small_local_run_prints_both_tables() {
    let mut setup = Setup::new("small");
    setup.set(&[("CORES", "1,2"), ("PARTITIONS", "1,2")]);
    let ended = setup.good();
    let [cores, partitions] = both_tables(&ended);
    assert_eq!(cores.columns(), [1, 2], "{ended}");
    assert_eq!(partitions.columns(), [1, 2], "{ended}");
    for call in CALLS {
        for table in [&cores, &partitions] {
            let rates = table.rates(call);
            assert!(rates.iter().all(|rate| *rate > 0.0), "{call}: {ended}");
        }
        // One partition with one core is in both tables, and is measured once.
        assert_eq!(
            cores.row(call)[0],
            partitions.row(call)[0],
            "{call}: {ended}"
        );
    }
    setup.assert_nothing_left("after a good run");
}

// ---------------------------------------------------------------- C2

/// The physical core of each CPU.
fn physical_cores() -> BTreeMap<usize, (usize, usize)> {
    let out = Command::new("lscpu").arg("-p=CPU,CORE,SOCKET").output();
    let list = String::from_utf8(out.unwrap().stdout).unwrap();
    list.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let mut ids = line.split(',').map(|id| id.parse().unwrap_or(0));
            let mut next = || ids.next().unwrap();
            (next(), (next(), next()))
        })
        .collect()
}

fn channel(port: u16) -> Channel {
    Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .timeout(Duration::from_secs(5))
        .connect_lazy()
}

/// How many hashes the server at `port` holds itself, asked as another partition asks it.
async fn held(port: u16) -> Option<usize> {
    let mut request = Request::new(pb::ForwardRequest {
        args: vec![b"_KEYS".to_vec(), b"*".to_vec()],
    });
    let metadata = request.metadata_mut();
    metadata.insert("x-rations-forwarded", MetadataValue::from_static("1"));
    let reply = InternalClient::new(channel(port)).forward(request).await;
    match reply.ok()?.into_inner().kind? {
        Kind::Array(keys) => Some(keys.items.len()),
        _ => None,
    }
}

#[test]
fn each_partition_has_its_own_cores() {
    const RECORDS: usize = 400;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let core_of = physical_cores();
    let mut setup = Setup::new("cores");
    setup.set(&[
        ("CORES", "1,2"),
        ("PARTITIONS", "1,2"),
        ("RECORDS", &RECORDS.to_string()),
    ]);
    let mut run = setup.start();
    // How many cores each of the servers had that ran at the same time.
    let mut seen = BTreeSet::new();
    let mut shares = None;
    while !run.has_ended() {
        let servers = setup.named("rations-server");
        let cpus: Vec<_> = servers.iter().map(Process::cpus).collect();
        if cpus.iter().any(BTreeSet::is_empty) {
            continue; // one has ended meanwhile
        }
        let mut used = BTreeSet::new();
        for cpu in cpus.iter().flatten() {
            let new = used.insert(core_of[cpu]);
            assert!(new, "a physical core is used twice: CPUs {cpus:?}");
        }
        seen.insert(cpus.iter().map(BTreeSet::len).collect::<Vec<_>>());
        if servers.len() == 2 && shares.is_none() {
            let held =
                runtime.block_on(async { [held(setup.port).await, held(setup.port + 1).await] });
            if let [Some(first), Some(second)] = held {
                shares = (first + second == RECORDS).then_some([first, second]);
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let ended = run.wait(SOON);
    assert_eq!(ended.code, Some(0), "{ended}");
    seen.remove(&vec![]);
    let expected = BTreeSet::from([vec![1], vec![2], vec![1, 1]]);
    assert_eq!(seen, expected, "the cores of each server: {ended}");
    let shares =
        shares.unwrap_or_else(|| panic!("two servers never held {RECORDS} records: {ended}"));
    assert!(shares.iter().all(|share| *share > 0), "{shares:?}");
}

// ---------------------------------------------------------------- C3

/// Not a test by itself: the server of the test below, if its stand-in for `rations-server` starts it. It is a
/// real server whose answers are all late by [`SLOWNESS`], so the rate follows from the calls under way.
#[test]
fn slow_server() {
    let Ok(args) = std::env::var(SLOW_SERVER) else {
        return;
    };
    let mut args = args.split(['\n', '=']);
    let listen = args
        .find(|arg| *arg == "--listen")
        .and_then(|_| args.next().map(str::to_owned))
        .or_else(|| std::env::var("RATIONS_LISTEN").ok())
        .expect("the server is told where to listen");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let server = support::cluster(1).await[0];
        let listener = TcpListener::bind(listen).await.unwrap();
        loop {
            let (client, _) = listener.accept().await.unwrap();
            tokio::spawn(slowly(client, server));
        }
    });
}

/// Passes the bytes both ways, those of the server late.
async fn slowly(client: TcpStream, server: SocketAddr) {
    let server = TcpStream::connect(server).await.unwrap();
    client.set_nodelay(true).unwrap();
    server.set_nodelay(true).unwrap();
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    tokio::spawn(async move {
        let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
        let _ = to_server.shutdown().await;
    });
    let (late, mut due) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut buf = vec![0; 64 << 10];
        while let Ok(n @ 1..) = from_server.read(&mut buf).await {
            let at = tokio::time::Instant::now() + SLOWNESS;
            if late.send((at, buf[..n].to_vec())).is_err() {
                break;
            }
        }
    });
    while let Some((at, bytes)) = due.recv().await {
        tokio::time::sleep_until(at).await;
        if to_client.write_all(&bytes).await.is_err() {
            break;
        }
    }
}

/// The rate of each run that standard error names for a step and a call, in the order of the runs.
fn rates_of_runs(err: &str, step: &str, call: &str, runs: usize) -> Vec<f64> {
    let rate_of = |run: usize| {
        let run = format!("run {run} of {runs}");
        let mut rates = err.lines().filter_map(|line| {
            let (what, rate) = line.trim().strip_suffix("calls/s")?.rsplit_once(':')?;
            let parts: Vec<_> = what.split(", ").map(str::trim).collect();
            let matches = parts.iter().any(|part| part.ends_with(step))
                && parts.contains(&run.as_str())
                && is_call(parts.last()?, call);
            matches.then(|| self::rate(rate.trim()))
        });
        let rate = rates.next();
        let rate = rate.unwrap_or_else(|| panic!("no rate of {step}, {run}, {call}:\n{err}"));
        assert_eq!(
            rates.next(),
            None,
            "two rates of {step}, {run}, {call}:\n{err}"
        );
        rate
    };
    (1..=runs).map(rate_of).collect()
}

#[test]
fn the_rate_is_the_sum_of_the_clients_and_the_median_of_the_runs() {
    // The sum. Each of 20 calls under way takes a little over 200 ms, so together they are almost 100 a second.
    // The clients start seconds apart: a window that does not wait for both sees half of that at most, and
    // calls that are counted outside the window make it more.
    let mut setup = Setup::without_programs("sum");
    let count = setup.folder.join("starts");
    fs::create_dir(&count).unwrap();
    let scaling = &programs()[1];
    write_program(
        &setup.bin().join("rations-server"),
        &format!(
            "#!/usr/bin/env bash\n{SLOW_SERVER}=\"$(printf '%s\\n' \"$@\")\" exec '{}' slow_server --exact --nocapture\n",
            std::env::current_exe().unwrap().display()
        ),
    );
    write_program(
        &setup.bin().join("scaling"),
        &format!(
            "#!/usr/bin/env bash\nn=0\nuntil mkdir '{}'/$n 2>/dev/null; do n=$((n + 1)); done\n\
             case $((n % 3)) in 1) sleep 1.5 ;; 2) sleep 3 ;; esac\nexec '{}' \"$@\"\n",
            count.display(),
            scaling.display()
        ),
    );
    setup.set(&[("RECORDS", "40"), ("SECS", "2"), ("CALLS_PER_CORE", "20")]);
    let ended = setup.good();
    for table in both_tables(&ended) {
        for call in CALLS {
            let rate = table.rates(call)[0];
            assert!(
                (75.0..=110.0).contains(&rate),
                "{call}: {rate}, not about 100: {ended}"
            );
        }
    }

    // The median.
    let mut setup = Setup::new("median");
    setup.set(&[("CORES", "1,2"), ("RUNS", "3")]);
    let ended = setup.good();
    let [cores, _] = both_tables(&ended);
    for call in CALLS {
        for (column, step) in ["1 partition with 1 core", "1 partition with 2 cores"]
            .into_iter()
            .enumerate()
        {
            let mut runs = rates_of_runs(&ended.err, step, call, 3);
            runs.sort_by(f64::total_cmp);
            let shown = cores.rates(call)[column];
            assert_eq!(shown, runs[1], "{step}, {call}, runs {runs:?}: {ended}");
        }
    }
}

// ---------------------------------------------------------------- other machines

impl Setup {
    /// Puts stand-ins for `ssh` and `scp` on the PATH, which play every machine on this PC. As with the real
    /// ones, a command has nothing of the environment here and goes on when its `ssh` is killed. There is no
    /// machine `nowhere`, and the machine `bare` has no `taskset`. Their calls are in the file `remote`.
    fn with_other_machines(&mut self) {
        let dir = self.folder.join("ssh");
        fs::create_dir(&dir).unwrap();
        fs::create_dir(self.folder.join("home")).unwrap();
        let bare = self.tools_without("taskset");
        let common = format!(
            "#!/usr/bin/env bash\nhome='{}'\nlog() {{ printf '%s\\n' \"$*\" >>'{}'; }}\n\
             nowhere() {{ echo 'no route to that host' >&2; exit 255; }}\n",
            self.folder.join("home").display(),
            self.folder.join("remote").display(),
        );
        let ssh = format!(
            r#"{common}
log "ssh $*"
while [ $# -gt 0 ]; do
  case "$1" in
    -O | -N | -fN | -Nf | -MNf) exit 0 ;;
    -[BbcDEeFIiJLlmopQRSWw]) shift 2 ;;
    -*) shift ;;
    *) break ;;
  esac
done
machine="$1"
shift
[ "${{1:-}}" != -- ] || shift
path='{}'
case "$machine" in
  nowhere) nowhere ;;
  bare) path='{bare}' ;;
esac
cd "$home"
[ $# -gt 0 ] && set -- -c "$*"
exec setsid -f -w env -i HOME="$home" USER="${{USER:-me}}" PATH="$path" TMPDIR='{}' \
  {MARK}='{}' {MACHINE}="$machine" sh "$@"
"#,
            self.path,
            self.tmp().display(),
            self.mark,
        );
        let scp = format!(
            r#"{common}
log "scp $*"
files=()
while [ $# -gt 0 ]; do
  case "$1" in
    -[cDFiJloPSX]) shift ;;
    -*) ;;
    nowhere:*) nowhere ;;
    *:/*) files+=("${{1#*:}}") ;;
    *:*) files+=("$home/${{1#*:}}") ;;
    *) files+=("$1") ;;
  esac
  shift
done
exec cp -r "${{files[@]}}"
"#
        );
        write_program(&dir.join("ssh"), &ssh);
        write_program(&dir.join("scp"), &scp);
        self.path = format!("{}:{}", dir.display(), self.path);
        self.set(&[
            ("SERVER", "server-box"),
            ("CLIENTS", "client-a,client-b"),
            ("SERVER_ADDR", "127.0.0.1"),
        ]);
    }

    /// A PATH with the commands of the system but for one.
    fn tools_without(&self, missing: &str) -> String {
        let dir = self.folder.join(format!("without-{missing}"));
        fs::create_dir(&dir).unwrap();
        for from in ["/usr/bin", "/bin", "/usr/sbin", "/sbin"] {
            for entry in fs::read_dir(from).into_iter().flatten().flatten() {
                if entry.file_name() != missing {
                    // Most are in more than one folder.
                    let _ = symlink(entry.path(), dir.join(entry.file_name()));
                }
            }
        }
        dir.display().to_string()
    }

    /// The temporary folders on other machines that a command named.
    fn remote_folders(&self) -> BTreeSet<PathBuf> {
        let log = fs::read_to_string(self.folder.join("remote")).unwrap();
        log.split(|c: char| c.is_whitespace() || "'\":;=()".contains(c))
            .filter_map(|word| {
                let (before, name) = word.split_once("/rations-scaling.")?;
                let end = name.find(|c: char| !c.is_ascii_alphanumeric());
                let name = &name[..end.unwrap_or(name.len())];
                // The template of `mktemp` names no folder.
                let is_folder =
                    before.starts_with('/') && !name.is_empty() && !name.contains("XXX");
                is_folder.then(|| PathBuf::from(format!("{before}/rations-scaling.{name}")))
            })
            .collect()
    }

    fn assert_nothing_left_elsewhere(&self, when: &str) {
        self.assert_nothing_left(when);
        let folders = self.remote_folders();
        assert!(!folders.is_empty(), "{when}: no folder was made elsewhere");
        let left: Vec<_> = folders.iter().filter(|folder| folder.exists()).collect();
        assert!(left.is_empty(), "{when}: left behind: {left:?}");
        let left = files_in(&self.folder.join("home"));
        assert!(left.is_empty(), "{when}: left behind at home: {left:?}");
    }
}

/// Belongs to C1, C6 and the decisions about SSH.
#[test]
fn other_machines_are_reached_over_ssh() {
    let mut setup = Setup::new("ssh");
    setup.with_other_machines();
    let mut run = setup.start();
    let mut seen = BTreeSet::new();
    while !run.has_ended() {
        for process in setup.processes() {
            if ["rations-server", "scaling"].contains(&process.name.as_str()) {
                seen.insert((process.name, process.machine));
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let ended = run.wait(SOON);
    assert_eq!(ended.code, Some(0), "{ended}");
    for table in both_tables(&ended) {
        for call in CALLS {
            assert!(table.rates(call)[0] > 0.0, "{ended}");
        }
    }
    let on = |name: &str| -> Vec<_> {
        let of = seen.iter().filter(|(program, _)| program == name);
        of.map(|(_, machine)| machine.as_str()).collect()
    };
    assert_eq!(on("rations-server"), ["server-box"], "{ended}");
    for machine in ["client-a", "client-b"] {
        assert!(
            on("scaling").contains(&machine),
            "no client on {machine}: {ended}"
        );
    }
    assert!(
        !on("scaling").contains(&"local"),
        "a client ran here: {ended}"
    );
    setup.assert_nothing_left_elsewhere("after a good run");

    let log = fs::read_to_string(setup.folder.join("remote")).unwrap();
    for line in log.lines().filter(|line| line.starts_with("ssh ")) {
        // A command may have more lines; the options are all in the first.
        assert!(
            line.contains("BatchMode=yes"),
            "it may ask for a password: {line}"
        );
    }
    for off in [
        "StrictHostKeyChecking=no",
        "StrictHostKeyChecking=off",
        "/dev/null -o",
    ] {
        assert!(!log.contains(off), "the check of host keys is off: {log}");
    }
    assert!(!log.contains("UserKnownHostsFile=/dev/null"), "{log}");
}

// ---------------------------------------------------------------- C4

/// Runs the script, which has to refuse. Exactly one line on standard error names one of `names`.
fn assert_refused(setup: &Setup, case: &str, names: &[&str]) {
    let started = setup.folder.join("started");
    for program in ["rations-server", "scaling"] {
        let text = format!(
            "#!/bin/sh\necho {program} >>'{}'\nexit 1\n",
            started.display()
        );
        write_program(&setup.bin().join(program), &text);
    }
    let ended = setup.start().wait(SOON);
    assert_eq!(ended.code, Some(2), "{case}: {ended}");
    let is_named = |line: &&str| {
        line.split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
            .any(|word| names.contains(&word))
    };
    let lines = ended.err.lines().filter(is_named).count();
    assert_eq!(
        lines, 1,
        "{case}: lines that name one of {names:?}: {ended}"
    );
    assert_no_table(&ended);
    let servers = fs::read_to_string(&started).unwrap_or_default();
    assert!(
        !servers.contains("rations-server"),
        "{case}: a server was started"
    );
    setup.assert_nothing_left(case);
}

#[test]
fn wrong_settings_are_refused_before_anything_starts() {
    let setup = || Setup::without_programs("refused");

    for name in ["SERVER", "CLIENTS"] {
        let mut missing = setup();
        missing.env.remove(name);
        assert_refused(&missing, &format!("no {name}"), &[name]);
        missing.set(&[(name, "")]);
        assert_refused(&missing, &format!("an empty {name}"), &[name]);
    }

    for (name, value) in [
        ("CORES", "0"),
        ("CORES", "1,,2"),
        ("CORES", "1,two"),
        ("CORES", "1,2,"),
        ("PARTITIONS", "1,-2"),
        ("PARTITIONS", "1.5"),
        ("CORES_PER_PARTITION", "0"),
        ("RECORDS", "many"),
        ("SECS", "0"),
        ("RUNS", "-1"),
        ("CALLS_PER_CORE", "0x10"),
        ("PORT", "a[$(id)]"),
    ] {
        let mut wrong = setup();
        wrong.set(&[(name, value)]);
        assert_refused(&wrong, &format!("{name}={value}"), &[name]);
    }

    // No PC has that many cores, and the last number does not fit into 64 bits.
    for (name, value) in [
        ("CORES", "1,100000"),
        ("PARTITIONS", "1,100000"),
        ("CORES_PER_PARTITION", "100000"),
        ("CORES", "99999999999999999999"),
    ] {
        let mut large = setup();
        large.set(&[(name, value)]);
        assert_refused(&large, &format!("{name}={value}"), &[name, "local"]);
    }

    for tool in ["taskset", "lscpu"] {
        let mut without = setup();
        without.path = without.tools_without(tool);
        assert_refused(&without, &format!("no {tool}"), &[tool]);
    }
    let mut without = setup();
    without.path = without.tools_without("ssh");
    without.set(&[
        ("SERVER", "server-box"),
        ("CLIENTS", "client-a,client-b"),
        ("SERVER_ADDR", "127.0.0.1"),
    ]);
    assert_refused(&without, "no ssh", &["ssh"]);

    let other = || {
        let mut setup = setup();
        setup.with_other_machines();
        setup
    };
    let mut no_address = other();
    no_address.env.remove("SERVER_ADDR");
    assert_refused(&no_address, "no SERVER_ADDR", &["SERVER_ADDR"]);
    for (case, name, value, machine) in [
        ("a server that is not there", "SERVER", "nowhere", "nowhere"),
        (
            "a client that is not there",
            "CLIENTS",
            "client-a,nowhere",
            "nowhere",
        ),
        ("a server without taskset", "SERVER", "bare", "bare"),
    ] {
        let mut setup = other();
        setup.set(&[(name, value)]);
        assert_refused(&setup, case, &[machine]);
    }
    let mut small = other();
    small.set(&[("CORES", "100000")]);
    assert_refused(&small, "a small server", &["CORES", "server-box"]);
}

/// The clients could otherwise write their records into the server of somebody else.
#[test]
fn a_port_that_another_server_uses_is_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (case, partitions, host, offset) in [
        ("the first port is taken", "1", "127.0.0.1", 0),
        ("the second port is taken", "1,2", "127.0.0.1", 1),
        ("the port is taken on every address", "1", "0.0.0.0", 0),
    ] {
        let mut setup = Setup::without_programs("port");
        setup.set(&[("PARTITIONS", partitions)]);
        let port = setup.port + offset;
        let mut other = Bystander::start(&format!("{host}:{port}"));
        assert_refused(&setup, case, &["PORT"]);
        other.assert_alive(case);
        let indexes = runtime.block_on(async {
            let mut client = RationsClient::new(channel(port));
            client.list_indexes(pb::ListIndexesRequest {}).await
        });
        let names = indexes
            .expect("the other server answers")
            .into_inner()
            .names;
        assert!(names.is_empty(), "{case}: it was written to: {names:?}");
    }
}

// ---------------------------------------------------------------- C5

/// Ends the run with a failure, and checks what it says.
fn assert_failed(run: Run<'_>, case: &str) {
    let setup = run.setup;
    let ended = run.wait(SOON);
    assert_eq!(ended.code, Some(1), "{case}: {ended}");
    let says_what = |line: &str| {
        line.strip_prefix("SCALING FAIL: ")
            .is_some_and(|what| !what.trim().is_empty())
    };
    assert!(ended.err.lines().any(says_what), "{case}: {ended}");
    assert_no_table(&ended);
    setup.assert_nothing_left(case);
}

/// Time for the clients to connect; then a window of two seconds is open, or is about to be.
fn into_the_run() {
    std::thread::sleep(Duration::from_millis(800));
}

#[test]
fn a_server_that_dies_fails_the_run() {
    // Not the first partition but the second dies: the one the clients may not notice by themselves.
    for (case, partitions, program) in [
        ("the only server dies", 1, "rations-server"),
        ("one of two servers dies", 2, "rations-server"),
        ("a client dies", 1, "scaling"),
    ] {
        let mut setup = Setup::new("dies");
        setup.set(&[("PARTITIONS", &partitions.to_string()), ("SECS", "2")]);
        let mut run = setup.start();
        run.wait_for(partitions, 2);
        into_the_run();
        let mut processes = setup.named(program);
        processes.sort_by_key(|process| process.pid);
        let last = processes.last().expect("it runs");
        signal("KILL", &last.pid.to_string());
        assert_failed(run, case);
    }

    // The servers and clients live on, and the calls fail.
    let mut setup = Setup::new("calls");
    setup.set(&[("SECS", "2")]);
    let mut run = setup.start();
    run.wait_for(1, 2);
    into_the_run();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let mut client = RationsClient::new(channel(setup.port));
        let indexes = client.list_indexes(pb::ListIndexesRequest {}).await;
        let names = indexes.unwrap().into_inner().names;
        assert!(!names.is_empty(), "the searches have an index");
        for name in names {
            let request = pb::DropIndexRequest {
                name,
                ..Default::default()
            };
            client.drop_index(request).await.unwrap();
        }
    });
    assert_failed(run, "the index is gone");
}

// ---------------------------------------------------------------- C6

/// A server that the script has not started.
struct Bystander(Child);

impl Bystander {
    /// Returns when it listens.
    fn start(listen: &str) -> Self {
        let child = Command::new(&programs()[0])
            .args(["--listen", listen])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
        let mut server = Self(child.unwrap());
        let began = Instant::now();
        while std::net::TcpStream::connect(listen).is_err() {
            server.assert_alive("before the run");
            assert!(began.elapsed() < SOON, "nothing listens on {listen}");
            std::thread::sleep(Duration::from_millis(20));
        }
        server
    }

    fn assert_alive(&mut self, when: &str) {
        let status = self.0.try_wait().unwrap();
        assert!(
            status.is_none(),
            "{when}: another server has ended: {status:?}"
        );
    }
}

impl Drop for Bystander {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn nothing_is_left_behind() {
    let setup = Setup::new("left");
    let mut bystander = Bystander::start(&format!("127.0.0.1:{}", setup.port + 3));

    let mut run = setup.start();
    run.wait_for(1, 0);
    let folders = files_in(&setup.tmp());
    assert!(
        !folders.is_empty(),
        "the run has no temporary folder in TMPDIR"
    );
    let ended = run.wait(PATIENCE);
    assert_eq!(ended.code, Some(0), "{ended}");
    setup.assert_nothing_left("after a good run");
    bystander.assert_alive("after a good run");

    let mut run = setup.start();
    run.wait_for(1, 2);
    signal("KILL", &setup.named("rations-server")[0].pid.to_string());
    assert_failed(run, "after a failed run");
    bystander.assert_alive("after a failed run");

    for (when, clients) in [("as the server starts", 0), ("as the clients run", 2)] {
        let mut run = setup.start();
        run.wait_for(1, clients);
        signal("INT", &format!("-{}", run.child.id()));
        let ended = run.wait(SOON);
        assert_ne!(ended.code, Some(0), "interrupted {when}: {ended}");
        assert_no_table(&ended);
        setup.assert_nothing_left(&format!("interrupted {when}"));
        bystander.assert_alive(when);
    }

    // What runs on another machine does not get the Ctrl-C.
    let mut setup = Setup::new("left-elsewhere");
    setup.with_other_machines();
    let mut run = setup.start();
    run.wait_for(1, 2);
    signal("INT", &format!("-{}", run.child.id()));
    let ended = run.wait(SOON);
    assert_ne!(ended.code, Some(0), "{ended}");
    setup.assert_nothing_left_elsewhere("interrupted with other machines");
    bystander.assert_alive("interrupted with other machines");
}

// ---------------------------------------------------------------- C7

/// Keeps every CPU busy, but lets all other programs go first.
struct Load(Vec<Child>);

impl Load {
    fn start() -> Self {
        let cpus = std::thread::available_parallelism().unwrap().get();
        let spin = |_| {
            Command::new("nice")
                .args(["-n", "19", "sh", "-c", "while :; do :; done"])
                .spawn()
                .unwrap()
        };
        Self((0..cpus).map(spin).collect())
    }
}

impl Drop for Load {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// The value of a line `name: value` or `name=value` in `text`.
fn value<'a>(text: &'a str, name: &str) -> &'a str {
    let value = text.lines().find_map(|line| {
        line.trim()
            .strip_prefix(name)?
            .trim_start()
            .strip_prefix([':', '='])
    });
    let value = value.unwrap_or_else(|| panic!("no {name}:\n{text}"));
    value.trim().trim_matches('"')
}

/// The highest CPU use of a client in a step, in percent.
fn busiest_client(ended: &Ended, step: &str) -> f64 {
    let use_of = |line: &str| {
        let start = line.find("Busiest client, ")?;
        let (found, percent) = line[start..].split_once(", ")?.1.split_once(':')?;
        let (percent, _) = percent.split_once('%')?;
        (found == step).then(|| percent.trim().parse().unwrap())
    };
    let percent = ended.out.lines().find_map(use_of);
    percent.unwrap_or_else(|| panic!("no CPU use of the clients for {step}: {ended}"))
}

#[test]
fn the_output_names_the_machines_and_marks_busy_clients() {
    let steps = ["1 partition with 1 core", "2 partitions with 1 core each"];
    let mut setup = Setup::new("machines");
    setup.set(&[("PARTITIONS", "1,2"), ("RECORDS", "321")]);

    let ended = setup.good();
    let lscpu = Command::new("lscpu").env("LC_ALL", "C").output().unwrap();
    let lscpu = String::from_utf8(lscpu.stdout).unwrap();
    let cores = physical_cores().into_values().collect::<BTreeSet<_>>();
    let system = fs::read_to_string("/etc/os-release").unwrap();
    for (what, text) in [
        ("CPU model", value(&lscpu, "Model name").to_owned()),
        ("cores", format!("{} physical cores", cores.len())),
        ("system", value(&system, "PRETTY_NAME").to_owned()),
        ("memory", " GiB".to_owned()),
    ] {
        // The server and two clients, which are all this PC.
        let found = ended.out.matches(&text).count();
        assert!(
            found >= 3,
            "{what} {text:?} is there {found} times: {ended}"
        );
    }
    let memory = fs::read_to_string("/proc/meminfo").unwrap();
    let memory = number_in(value(&memory, "MemTotal")).unwrap() >> 20;
    let gib = ended.out.split_once(" GiB").unwrap().0;
    let gib = gib.rsplit(|c: char| !c.is_ascii_digit() && c != '.').next();
    let gib: f64 = gib.unwrap().parse().unwrap();
    assert!((gib - memory as f64).abs() <= 1.0, "{memory} GiB: {ended}");
    for setting in [
        "CORES=1",
        "PARTITIONS=1,2",
        "CORES_PER_PARTITION=1",
        "RECORDS=321",
        "SECS=1",
        "RUNS=1",
        "CALLS_PER_CORE=8",
    ] {
        assert!(
            ended.out.contains(setting),
            "{setting} is not named: {ended}"
        );
    }
    // Other tests may keep this PC busy meanwhile, so either can be right. They have to fit together.
    let [_, partitions] = both_tables(&ended);
    for (column, step) in steps.into_iter().enumerate() {
        let percent = busiest_client(&ended, step);
        assert!((0.0..=100.0).contains(&percent), "{ended}");
        let marked = CALLS.map(|call| is_marked(&partitions.row(call)[column]));
        if percent < 80.0 {
            assert_eq!(marked, [false; 3], "{step} at {percent} %: {ended}");
        } else if percent > 80.0 {
            assert!(marked.contains(&true), "{step} at {percent} %: {ended}");
        }
    }

    let load = Load::start();
    let ended = setup.good();
    drop(load);
    for step in steps {
        let percent = busiest_client(&ended, step);
        assert!(percent > 80.0, "{step}: the PC was busy: {ended}");
    }
    for table in both_tables(&ended) {
        for call in CALLS {
            assert!(
                table.row(call).iter().all(|cell| is_marked(cell)),
                "{ended}"
            );
            assert!(table.rates(call).iter().all(|rate| *rate > 0.0), "{ended}");
        }
    }
    let explains = |line: &str| {
        let is_row = line.trim_start().starts_with('|');
        !is_row && line.contains('*') && (line.contains("80 %") || line.contains("80%"))
    };
    assert!(
        ended.out.lines().any(explains),
        "nothing says what * means: {ended}"
    );
}

// ---------------------------------------------------------------- C8

/// The part of `text` below the heading that has `word` in it, up to the next one that is no part of it.
fn section<'a>(text: &'a str, word: &str) -> Vec<&'a str> {
    let level = |line: &str| {
        let level = line.chars().take_while(|c| *c == '#').count();
        (level > 0 && line[level..].starts_with(' ')).then_some(level)
    };
    let mut lines = text.lines();
    let heading = lines.find(|line| level(line).is_some() && line.to_lowercase().contains(word));
    let heading = heading.unwrap_or_else(|| panic!("no section on {word}"));
    let mut in_code = false;
    lines
        .take_while(|line| {
            in_code ^= line.starts_with("```");
            in_code || level(line).is_none_or(|next| Some(next) > level(heading))
        })
        .collect()
}

#[test]
fn the_document_describes_the_command_and_its_tables() {
    let document = fs::read_to_string(root().join("docs/BENCHMARKS.md")).unwrap();
    let listed = document
        .lines()
        .find(|line| line.starts_with('|') && line.contains("`make scaling-test`"))
        .expect("the list of benchmarks has `make scaling-test`");
    let section = section(&document, "scaling");
    let text = section.join("\n");

    let names = |text: &str, name: &str| {
        text.split(|c: char| !c.is_ascii_uppercase() && c != '_')
            .any(|word| word == name)
    };
    for setting in ["SERVER", "CLIENTS", "CORES", "PARTITIONS"] {
        assert!(
            names(listed, setting),
            "the list does not name {setting}: {listed}"
        );
    }
    for setting in SETTINGS {
        let named = names(listed, setting) || names(&text, setting);
        assert!(named, "{setting} is not described");
    }
    // The method, and what the machines need.
    let words = text
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    for what in [
        "physical core",
        "taskset",
        "lscpu",
        "median",
        "replica",
        "private network",
        "debian 12",
    ] {
        assert!(words.contains(what), "the section does not mention: {what}");
    }

    // One command for three machines, which may go over several lines.
    let code = text.replace("\\\n", " ");
    let setting = |line: &str, name: &str| {
        line.split_whitespace()
            .find_map(|word| word.strip_prefix(name)?.strip_prefix('='))
            .unwrap_or_default()
            .to_owned()
    };
    let is_for_three = |line: &str| {
        let clients = setting(line, "CLIENTS");
        line.contains("make scaling-test")
            && !["", "local"].contains(&setting(line, "SERVER").as_str())
            && !setting(line, "SERVER_ADDR").is_empty()
            && clients
                .split(',')
                .filter(|client| !client.is_empty())
                .count()
                == 2
            && !clients.contains("local")
    };
    assert!(
        code.lines().any(is_for_three),
        "no command for three machines:\n{text}"
    );

    let tables = tables(&text);
    let of_cores = tables
        .iter()
        .find(|table| table.is_about_cores() && table.columns().len() == 5);
    let of_partitions = tables
        .iter()
        .find(|table| table.is_about_partitions() && table.columns().len() == 4);
    for (what, table, columns) in [
        ("cores", of_cores, &[1, 2, 4, 8, 16][..]),
        ("partitions", of_partitions, &[1, 2, 4, 8][..]),
    ] {
        let table = table.unwrap_or_else(|| panic!("no table for the {what}: {tables:?}"));
        assert_eq!(table.columns(), columns, "{what}");
        assert_eq!(table.0.len(), 1 + CALLS.len(), "{what}: {table:?}");
        for call in CALLS {
            let cells = table.row(call);
            assert!(
                cells.iter().all(|cell| cell == "not measured"),
                "{what}, {call}: {cells:?}"
            );
        }
    }
    let has_number = |line: &&str| {
        let before = line
            .split_once("calls/s")
            .map(|(before, _)| before.trim_end());
        before.is_some_and(|before| before.ends_with(|c: char| c.is_ascii_digit()))
    };
    assert_eq!(
        section.iter().find(|line| has_number(line)),
        None,
        "a number of a small run"
    );

    let make = Command::new("make")
        .args(["-n", "scaling-test"])
        .current_dir(root())
        .output()
        .unwrap();
    let recipe = String::from_utf8_lossy(&make.stdout);
    assert!(
        make.status.success() && recipe.contains("deploy/scaling/run.sh"),
        "make scaling-test does not run the script: {recipe}"
    );
}
