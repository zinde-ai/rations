//! Test support: a Kubernetes API that holds one `Lease`, over HTTP, so that the real client and the
//! real server binary talk to it. Each pod has a door of its own, which the test can make hang or
//! fail, and every call is written down with its time.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use k8s_openapi::serde_json::{self, json, Value};
use parking_lot::Mutex;
use rations_server::KubeElector;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

pub const NAMESPACE: &str = "prod";
pub const LEASE_NAME: &str = "rations-p0-leader";

/// After a replica has seen a renewal, how long its report and the master's answer may take.
const CONFIRMED_IN: Duration = Duration::from_millis(60);

/// A call that was answered or carried out.
#[derive(Clone, Debug)]
pub struct Call {
    pub pod: usize,
    /// Whether it changed the lease.
    pub wrote: bool,
    /// When it arrived.
    pub at: Instant,
}

#[derive(Default)]
struct Object {
    lease: Option<Value>,
    version: u64,
    calls: Vec<Call>,
}

impl Object {
    fn store(&mut self, mut lease: Value) -> Value {
        self.version += 1;
        lease["metadata"]["resourceVersion"] = json!(self.version.to_string());
        lease["metadata"]["namespace"] = json!(NAMESPACE);
        self.lease = Some(lease.clone());
        lease
    }

    fn handle(&mut self, pod: usize, method: &str, body: &[u8]) -> (u16, Value) {
        let at = Instant::now();
        let version = |lease: &Value| lease["metadata"]["resourceVersion"].clone();
        let (code, answer) = match (method, &self.lease) {
            ("GET", Some(lease)) => (200, lease.clone()),
            ("GET", None) => refusal(404, "NotFound"),
            ("POST", Some(_)) => refusal(409, "AlreadyExists"),
            ("POST", None) => (201, self.store(serde_json::from_slice(body).unwrap())),
            ("PUT", stored) => {
                let lease: Value = serde_json::from_slice(body).unwrap();
                if stored.as_ref().map(version) == Some(version(&lease)) {
                    (200, self.store(lease))
                } else {
                    refusal(409, "Conflict")
                }
            }
            _ => refusal(405, "MethodNotAllowed"),
        };
        let wrote = method != "GET" && code < 300;
        self.calls.push(Call { pod, wrote, at });
        (code, answer)
    }
}

fn refusal(code: u16, reason: &str) -> (u16, Value) {
    let status = json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure",
        "code": code, "reason": reason, "message": reason,
    });
    (code, status)
}

/// What goes wrong with one call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// The next read is never answered.
    HangingRead,
    /// The next write is never answered, and not carried out.
    HangingWrite,
    /// The next write is carried out, and never answered.
    LostAnswer,
    /// The next call is answered this much later.
    Late(Duration),
}

/// How the API treats every call of a pod.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Api {
    Answers,
    /// It takes calls and never answers them.
    Hangs,
    /// It answers each with an error.
    Fails,
}

struct Treatment {
    all: Api,
    next: Option<Fault>,
}

/// The way of one pod to the API.
#[derive(Clone)]
pub struct Door {
    pub addr: SocketAddr,
    treatment: Arc<Mutex<Treatment>>,
}

impl Door {
    pub fn set(&self, all: Api) {
        self.treatment.lock().all = all;
    }

    pub fn disturb(&self, next: Fault) {
        self.treatment.lock().next = Some(next);
    }

    /// Whether the fault of [`disturb`](Self::disturb) has hit no call yet.
    pub fn is_disturbed(&self) -> bool {
        self.treatment.lock().next.is_some()
    }

    /// An elector of a pod that has this way to the API.
    pub fn elector(&self, lease_duration: Duration) -> Arc<KubeElector> {
        rations_server::install_crypto_provider();
        let url = format!("http://{}", self.addr).parse().unwrap();
        let client = kube::Client::try_from(kube::Config::new(url)).unwrap();
        Arc::new(KubeElector::new(
            client,
            NAMESPACE,
            LEASE_NAME,
            lease_duration,
        ))
    }

    /// What the server binary reads from the file in `KUBECONFIG`.
    pub fn kubeconfig(&self) -> String {
        format!(
            "apiVersion: v1\nkind: Config\ncurrent-context: t\n\
             clusters:\n- name: t\n  cluster:\n    server: http://{}\n\
             users:\n- name: t\n  user: {{}}\n\
             contexts:\n- name: t\n  context:\n    cluster: t\n    user: t\n    namespace: {NAMESPACE}\n",
            self.addr
        )
    }

    /// What goes wrong with a call that has just arrived.
    fn takes(&self, method: &str) -> (Api, Option<Fault>) {
        let mut treatment = self.treatment.lock();
        let hit = treatment.next.filter(|fault| match fault {
            Fault::HangingRead => method == "GET",
            Fault::HangingWrite | Fault::LostAnswer => method != "GET",
            Fault::Late(_) => true,
        });
        if hit.is_some() {
            treatment.next = None;
        }
        (treatment.all, hit)
    }
}

#[derive(Clone, Default)]
pub struct KubeApi(Arc<Mutex<Object>>);

impl KubeApi {
    /// The way to the API for the pod at position `pod`.
    pub async fn door(&self, pod: usize) -> Door {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let door = Door {
            addr: listener.local_addr().unwrap(),
            treatment: Arc::new(Mutex::new(Treatment {
                all: Api::Answers,
                next: None,
            })),
        };
        let (object, of) = (Arc::clone(&self.0), door.clone());
        tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                tokio::spawn(answer(connection, pod, of.clone(), Arc::clone(&object)));
            }
        });
        door
    }

    pub fn calls(&self) -> Vec<Call> {
        self.0.lock().calls.clone()
    }

    /// The name in the lease and its term; `None` before the first pod led.
    pub fn holder(&self) -> Option<(String, u64)> {
        let object = self.0.lock();
        let spec = &object.lease.as_ref()?["spec"];
        let term = spec["leaseTransitions"].as_u64()? + 1;
        Some((spec["holderIdentity"].as_str()?.to_owned(), term))
    }

    /// The last change of the lease.
    pub fn last_write(&self) -> Option<Call> {
        self.0.lock().calls.iter().rev().find(|c| c.wrote).cloned()
    }

    /// When the attempt began that wrote the last renewal, as seen here: its read came first.
    pub fn last_renewal_began(&self) -> Instant {
        let calls = self.calls();
        let wrote = calls.iter().rposition(|c| c.wrote).expect("a renewal");
        let mut before = calls[..wrote].iter().rev();
        let read = before.find(|c| !c.wrote && c.pod == calls[wrote].pod);
        read.expect("a read before the renewal").at
    }

    /// Waits for a moment at least `after` the last renewal of `master`, at which a replica has the
    /// master's answer that names this renewal, and the next renewal has not begun. Returns the
    /// renewal. Nothing was awaited since the moment was found.
    pub async fn confirmed(&self, master: usize, door: &Door, after: Duration) -> Call {
        let (start, mut shifted) = (Instant::now(), Instant::now());
        loop {
            let calls = self.calls();
            let wrote = calls.iter().rposition(|c| c.wrote && c.pod == master);
            if let Some(wrote) = wrote {
                let later = &calls[wrote + 1..];
                let begun = later.iter().any(|c| c.pod == master);
                let seen = later
                    .iter()
                    .any(|c| c.pod != master && c.at.elapsed() >= CONFIRMED_IN);
                if !begun && seen && calls[wrote].at.elapsed() >= after {
                    return calls[wrote].clone();
                }
            }
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "no replica sees a renewal in time"
            );
            // The replicas may look just before each renewal: then the master has to come at another
            // time.
            if shifted.elapsed() > Duration::from_secs(5) {
                shifted = Instant::now();
                door.disturb(Fault::Late(Duration::from_millis(170)));
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

/// Answers the calls of one connection, one after the other (HTTP/1.1).
async fn answer(connection: TcpStream, pod: usize, door: Door, object: Arc<Mutex<Object>>) {
    let _ = connection.set_nodelay(true);
    let mut connection = BufReader::new(connection);
    loop {
        let mut head = String::new();
        loop {
            match connection.read_line(&mut head).await {
                Ok(0) | Err(_) => return,
                Ok(_) if head.ends_with("\r\n\r\n") => break,
                Ok(_) => {}
            }
        }
        let length = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, length)| length.trim().parse().unwrap());
        let mut body = vec![0; length];
        if connection.read_exact(&mut body).await.is_err() {
            return;
        }
        let mut words = head.split(' ');
        let (method, path) = (words.next().unwrap(), words.next().unwrap());
        assert!(path.contains("/leases"), "unexpected {method} {path}");

        let hang = std::future::pending::<()>;
        let (all, fault) = door.takes(method);
        match (all, fault) {
            (Api::Hangs, _) | (_, Some(Fault::HangingRead | Fault::HangingWrite)) => hang().await,
            (_, Some(Fault::Late(by))) => tokio::time::sleep(by).await,
            _ => {}
        }
        let (code, reply) = match all {
            Api::Fails => refusal(503, "ServiceUnavailable"),
            _ => object.lock().handle(pod, method, &body),
        };
        if fault == Some(Fault::LostAnswer) {
            hang().await;
        }
        let reply = reply.to_string();
        let answer = format!(
            "HTTP/1.1 {code} Status\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
            reply.len()
        );
        if connection.write_all(answer.as_bytes()).await.is_err() {
            return;
        }
    }
}
