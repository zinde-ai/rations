//! The real server with `--metrics-listen`, and a client that reads `/metrics` as a Prometheus does.
#![allow(dead_code)] // each test file uses some of these

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rations_server::pb;
use rations_server::pb::rations_client::RationsClient;
use tonic::transport::Channel;

pub const MIB: u64 = 1 << 20;
pub const LIMIT: Duration = Duration::from_secs(60);

/// Asks `look` until it gives a value.
pub fn wait_for<T>(what: &str, mut look: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + LIMIT;
    loop {
        if let Some(found) = look() {
            return found;
        }
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// An address of this machine that nobody listens on.
pub fn free_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// A directory of this test that does not exist yet.
pub fn new_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-scrape-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

// ------------------------------------------------------------------ the server

/// The real server, killed when the test ends.
pub struct Server {
    pub child: Child,
    log: Arc<Mutex<Vec<String>>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The server as partition 2 on any free port, without settings from the environment.
pub fn command(limit_bytes: u64) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
    command
        .args(["--listen", "127.0.0.1:0", "--partition", "2"])
        .args(["--memory-limit-bytes", &limit_bytes.to_string()])
        .env_remove("RATIONS_METRICS_LISTEN")
        .env_remove("RATIONS_METRICS_OTLP_ENDPOINT")
        // The collector of a test is not behind the proxy of the machine.
        .env("NO_PROXY", "127.0.0.1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    command
}

impl Server {
    pub fn spawn(mut command: Command) -> Self {
        let mut child = command.spawn().unwrap();
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let log = Arc::new(Mutex::new(Vec::new()));
        let written = Arc::clone(&log);
        std::thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                written.lock().unwrap().push(line);
            }
        });
        Self { child, log }
    }

    pub fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    /// The first word after `what`, once a line has it.
    pub fn word_after(&mut self, what: &str) -> String {
        wait_for(what, || {
            let log = self.log();
            let found = log.iter().find_map(|line| line.split_once(what));
            if let Some((_, rest)) = found {
                return Some(rest.split(' ').next().unwrap().to_owned());
            }
            if let Some(status) = self.child.try_wait().unwrap() {
                // The thread may still read the last lines.
                std::thread::sleep(Duration::from_millis(200));
                panic!("the server ended with {status}: {:?}", self.log());
            }
            None
        })
    }

    /// The address for gRPC, once the server takes calls.
    pub fn grpc(&mut self) -> String {
        self.word_after("listening on ")
    }

    pub async fn client(&mut self) -> RationsClient<Channel> {
        let uri = format!("http://{}", self.grpc());
        RationsClient::connect(uri).await.unwrap()
    }

    /// Waits for the end of the process.
    pub fn end(&mut self) -> ExitStatus {
        let child = &mut self.child;
        wait_for("the server ends", || child.try_wait().unwrap())
    }

    /// Stops it as Kubernetes does, and returns how long that took.
    pub fn stop(&mut self) -> (ExitStatus, Duration) {
        let since = Instant::now();
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(sent.unwrap().success());
        (self.end(), since.elapsed())
    }
}

/// A hash with one field; without the field the server refuses it as invalid.
pub fn hash(key: &str, valid: bool) -> pb::HashSetRequest {
    let field = pb::Field {
        name: "f".to_owned(),
        value: b"v".to_vec(),
    };
    pb::HashSetRequest {
        key: key.to_owned(),
        fields: valid.then_some(field).into_iter().collect(),
    }
}

/// Writes a snapshot of `count` records, whose load takes a moment.
pub fn write_snapshot(dir: &Path, count: usize) {
    let db = rations::db::Database::open(rations::db::Config {
        snapshot_dir: Some(dir.to_owned()),
        snapshot_interval: None,
        ..Default::default()
    })
    .unwrap();
    let schema = rations::schema::Schema::new();
    let items = db.create_collection("items", schema).unwrap();
    for i in 0..count {
        let key = format!("k{i}");
        items.insert(&key, &[("f", b"1".as_slice())]).unwrap();
    }
}

// ------------------------------------------------------------------ HTTP

#[derive(Debug)]
pub struct Answer {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

/// What a Prometheus sends: it would rather have another format, and compressed.
pub fn request(method: &str, path: &str) -> String {
    format!(
        "{method} {path} HTTP/1.1\r\nHost: pod\r\nUser-Agent: Prometheus/3.5.0\r\n\
         Accept: application/openmetrics-text;version=1.0.0;q=0.6,text/plain;version=0.0.4;q=0.3\r\n\
         Accept-Encoding: gzip\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
}

/// Sends one request on a new connection.
pub fn ask(address: SocketAddr, method: &str, path: &str) -> std::io::Result<Answer> {
    let mut stream = TcpStream::connect(address)?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.write_all(request(method, path).as_bytes())?;
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line)?;
    let status = line.split(' ').nth(1).and_then(|s| s.parse().ok());
    let status = status.ok_or_else(|| std::io::Error::other(format!("no answer: {line:?}")))?;
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        stream.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let mut body = Vec::new();
    if method != "HEAD" {
        let chunked = headers.get("transfer-encoding").map(String::as_str) == Some("chunked");
        if chunked {
            loop {
                line.clear();
                stream.read_line(&mut line)?;
                let size = usize::from_str_radix(line.trim(), 16).unwrap();
                let mut chunk = vec![0; size + 2];
                stream.read_exact(&mut chunk)?;
                body.extend_from_slice(&chunk[..size]);
                if size == 0 {
                    break;
                }
            }
        } else if let Some(length) = headers.get("content-length") {
            body.resize(length.parse().unwrap(), 0);
            stream.read_exact(&mut body)?;
        } else {
            stream.read_to_end(&mut body)?;
        }
    }
    Ok(Answer {
        status,
        headers,
        body: String::from_utf8(body).expect("the answer is UTF-8"),
    })
}

/// The metrics of a server that serves.
pub fn scrape(address: SocketAddr) -> Scraped {
    let answer = ask(address, "GET", "/metrics").unwrap();
    assert_eq!(answer.status, 200, "{answer:?}");
    let parts: Vec<&str> = answer.headers["content-type"]
        .split(';')
        .map(str::trim)
        .collect();
    assert_eq!(parts[..2], ["text/plain", "version=0.0.4"], "{parts:?}");
    // Nothing else may follow but the encoding, which Prometheus itself names too.
    assert!(
        parts[2..].iter().all(|p| *p == "charset=utf-8"),
        "{parts:?}"
    );
    assert!(!answer.headers.contains_key("content-encoding"));
    Scraped::parse(&answer.body)
}

// ------------------------------------------------------------------ the text format

pub type Labels = BTreeMap<String, String>;

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub name: String,
    pub labels: Labels,
    pub value: f64,
}

/// An answer in the text format 0.0.4.
#[derive(Debug)]
pub struct Scraped {
    /// The type of each metric.
    pub types: BTreeMap<String, String>,
    pub samples: Vec<Sample>,
}

fn is_name(name: &str, colon: bool) -> bool {
    let of_name = |c: char| c.is_ascii_alphanumeric() || c == '_' || (colon && c == ':');
    !name.is_empty() && !name.starts_with(|c: char| c.is_ascii_digit()) && name.chars().all(of_name)
}

impl Scraped {
    /// Reads `text` and panics where it breaks a rule of the format.
    pub fn parse(text: &str) -> Self {
        assert!(text.ends_with('\n'), "the last line has no end: {text:?}");
        let mut types = BTreeMap::new();
        let mut samples: Vec<Sample> = Vec::new();
        // The metrics whose lines have begun, the latest last: those of one stay together.
        let mut begun: Vec<String> = Vec::new();
        let mut helped = BTreeSet::new();
        let mut seen = BTreeSet::new();
        for line in text.lines().filter(|line| !line.is_empty()) {
            if let Some(comment) = line.strip_prefix('#') {
                let words: Vec<&str> = comment.trim_start().splitn(3, ' ').collect();
                let (kind, name) = match words[..] {
                    ["HELP", name, _] | ["HELP", name] => ("HELP", name),
                    ["TYPE", name, kind] => (kind, name),
                    _ => continue,
                };
                assert!(is_name(name, true), "{line}");
                if kind == "HELP" {
                    assert!(helped.insert(name.to_owned()), "a second one: {line}");
                } else {
                    let known = ["counter", "gauge", "histogram", "summary", "untyped"];
                    assert!(known.contains(&kind), "{line}");
                    let second = types.insert(name.to_owned(), kind.to_owned());
                    assert!(second.is_none(), "a second one: {line}");
                }
                if begun.last().map(String::as_str) != Some(name) {
                    assert!(!begun.iter().any(|b| b == name), "torn apart: {line}");
                    begun.push(name.to_owned());
                }
                continue;
            }
            let sample = Self::sample(line);
            let metric = ["_bucket", "_sum", "_count"]
                .iter()
                .filter_map(|end| sample.name.strip_suffix(end))
                .find(|name| types.get(*name).map(String::as_str) == Some("histogram"))
                .unwrap_or(&sample.name);
            assert!(types.contains_key(metric), "no type before: {line}");
            assert_eq!(begun.last().unwrap(), metric, "torn apart: {line}");
            let series = (sample.name.clone(), sample.labels.clone());
            assert!(seen.insert(series), "a second one: {line}");
            samples.push(sample);
        }
        Self { types, samples }
    }

    fn sample(line: &str) -> Sample {
        let end = line.find(['{', ' ']).unwrap_or_else(|| panic!("{line}"));
        let (name, mut rest) = line.split_at(end);
        assert!(is_name(name, true), "{line}");
        let mut labels = Labels::new();
        if let Some(inside) = rest.strip_prefix('{') {
            rest = inside;
            while !rest.starts_with('}') {
                let (label, after) = rest.split_once("=\"").unwrap_or_else(|| panic!("{line}"));
                assert!(is_name(label, false), "label {label:?}: {line}");
                let mut value = String::new();
                let mut chars = after.char_indices();
                let end = loop {
                    match chars.next().unwrap_or_else(|| panic!("{line}")) {
                        (at, '"') => break at,
                        (_, '\\') => value.push(match chars.next().map(|(_, c)| c) {
                            Some('\\') => '\\',
                            Some('"') => '"',
                            Some('n') => '\n',
                            other => panic!("escape {other:?}: {line}"),
                        }),
                        (_, c) => value.push(c),
                    }
                };
                let twice = labels.insert(label.to_owned(), value);
                assert!(twice.is_none(), "label {label} twice: {line}");
                rest = &after[end + 1..];
                rest = match rest.strip_prefix(',') {
                    Some(more) => more,
                    None => {
                        assert!(rest.starts_with('}'), "{line}");
                        rest
                    }
                };
            }
            rest = &rest[1..];
        }
        let words: Vec<&str> = rest.split_whitespace().collect();
        assert_eq!(words.len(), 1, "one value and no time: {line}");
        let value = match words[0] {
            "+Inf" => f64::INFINITY,
            "-Inf" => f64::NEG_INFINITY,
            "NaN" => f64::NAN,
            number => number.parse().unwrap_or_else(|_| panic!("{line}")),
        };
        Sample {
            name: name.to_owned(),
            labels,
            value,
        }
    }

    pub fn of(&self, name: &str) -> Vec<&Sample> {
        self.samples.iter().filter(|s| s.name == name).collect()
    }

    /// The only number of `name`.
    pub fn value(&self, name: &str) -> f64 {
        let found = self.of(name);
        assert_eq!(found.len(), 1, "{name}: {found:?}");
        found[0].value
    }

    /// How many calls of `method` ended with `status`; 0 if it is not there.
    pub fn calls(&self, method: &str, status: &str) -> f64 {
        let counts = self.of("rpc_server_call_duration_seconds_count");
        let of_it = counts.iter().filter(|s| {
            s.labels["rpc_method"] == method && s.labels["rpc_response_status_code"] == status
        });
        of_it.map(|s| s.value).sum()
    }
}
