//! **Fixture of the browser tests, not a playground to use**: the playground with a *simulated* cluster
//! behind it, so that `ui-test/run.sh` can test the Overview page without Kubernetes. To try rations, run
//! `make playground-local` (one real server, no cluster) or `make playground` (real pods).
//!
//! The cluster is two partitions of three pods. Deleting a pod makes it terminate, vanish,
//! restart and catch up; deleting a master makes a replica take over after a moment with a
//! new generation; deleting a whole partition restores it ("from S3") after the pods are
//! back. Partition 1 is nearly full and refuses new data. The data pages talk to a real
//! in-process rations server. Nothing here is a model of the real timings, only of the shapes
//! the UI has to show.

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use rations_playground::{
    app, system_clock, DataService, KubeApi, LeaseInfo, Playground, PodInfo, PortError, Settings,
    StatefulSetInfo, StatusSource,
};
use rations_server::pb;
use tokio::net::TcpListener;

const PARTITIONS: u32 = 2;
const PODS: u32 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Life {
    Up,
    Terminating(Instant),
    Absent(Instant),
    Starting(Instant),
}

struct Part {
    life: Vec<Life>,
    created_ms: Vec<u64>,
    master: Option<u32>,
    no_master_since: Option<Instant>,
    lost_all: bool,
    generation: u64,
    transitions: i64,
    reason: String,
    changed_ms: u64,
    base_lsn: u64,
    uploaded: u64,
    upload_errors: u64,
}

struct Sim {
    parts: BTreeMap<u32, Part>,
    minio_up: bool,
    last: Instant,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0))
}

impl Sim {
    fn new() -> Sim {
        let parts = (0..PARTITIONS)
            .map(|p| {
                (
                    p,
                    Part {
                        life: vec![Life::Up; PODS as usize],
                        created_ms: vec![now_ms().saturating_sub(120_000); PODS as usize],
                        master: Some(0),
                        no_master_since: None,
                        lost_all: false,
                        generation: 1,
                        transitions: 0,
                        reason: String::new(),
                        changed_ms: 0,
                        base_lsn: 1000,
                        uploaded: 1000,
                        upload_errors: 0,
                    },
                )
            })
            .collect();
        Sim {
            parts,
            minio_up: true,
            last: Instant::now(),
        }
    }

    /// Moves the simulated time to now.
    fn advance(&mut self) {
        let now = Instant::now();
        let secs = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        let minio_up = self.minio_up;
        for part in self.parts.values_mut() {
            // The log grows; S3 follows it while MinIO is up.
            let grow = (secs * 20.0) as u64;
            part.base_lsn += grow;
            if minio_up {
                part.uploaded = part.base_lsn.saturating_sub(3);
            } else {
                part.upload_errors += u64::from(grow > 0);
            }
            for i in 0..part.life.len() {
                part.life[i] = match part.life[i] {
                    Life::Terminating(t) if now >= t => {
                        Life::Absent(now + Duration::from_millis(1200))
                    }
                    Life::Absent(t) if now >= t => {
                        part.created_ms[i] = now_ms();
                        Life::Starting(now + Duration::from_millis(3000))
                    }
                    Life::Starting(t) if now >= t => Life::Up,
                    other => other,
                };
            }
            let master_gone = part
                .master
                .is_some_and(|m| !matches!(part.life[m as usize], Life::Up));
            if master_gone {
                part.master = None;
                part.no_master_since = Some(now);
                part.lost_all = false;
            }
            if part.master.is_none() {
                if part.life.iter().all(|l| !matches!(l, Life::Up)) {
                    part.lost_all = true;
                }
                let since = *part.no_master_since.get_or_insert(now);
                let waited = now.duration_since(since);
                let up = part.life.iter().position(|l| *l == Life::Up);
                if let (Some(i), true) = (up, waited >= Duration::from_millis(1500)) {
                    let reason = if part.lost_all { "restore" } else { "failover" };
                    part.become_master(i, reason);
                }
            }
        }
    }
}

impl Part {
    fn become_master(&mut self, i: usize, reason: &str) {
        self.master = Some(u32::try_from(i).unwrap_or(0));
        self.no_master_since = None;
        self.generation += 1;
        self.transitions += 1;
        self.reason = reason.to_owned();
        self.changed_ms = now_ms();
    }

    fn kill(&mut self, i: usize, crash: bool) {
        let until = if crash {
            Duration::ZERO
        } else {
            Duration::from_millis(1000)
        };
        self.life[i] = Life::Terminating(Instant::now() + until);
    }
}

struct SimKube(Arc<Mutex<Sim>>);

fn pod_name(p: u32, i: usize) -> String {
    format!("rations-p{p}-{i}")
}

#[tonic::async_trait]
impl KubeApi for SimKube {
    async fn list_pods(&self) -> Result<Vec<PodInfo>, PortError> {
        let mut sim = self.0.lock();
        sim.advance();
        let mut pods = Vec::new();
        for (p, part) in &sim.parts {
            for (i, life) in part.life.iter().enumerate() {
                if matches!(life, Life::Absent(_)) {
                    continue;
                }
                pods.push(PodInfo {
                    name: pod_name(*p, i),
                    partition: *p,
                    ip: Some(format!("10.0.{p}.{i}")),
                    phase: if matches!(life, Life::Starting(_)) {
                        "Pending".into()
                    } else {
                        "Running".into()
                    },
                    ready: *life == Life::Up,
                    created_unix_ms: Some(part.created_ms[i]),
                    terminating: matches!(life, Life::Terminating(_)),
                });
            }
        }
        Ok(pods)
    }

    async fn list_statefulsets(&self) -> Result<Vec<StatefulSetInfo>, PortError> {
        Ok((0..PARTITIONS)
            .map(|p| StatefulSetInfo {
                partition: p,
                name: format!("rations-p{p}"),
                replicas: PODS,
                shards: Some(8),
                lease_duration_ms: Some(10_000),
                orphan_restore_ms: Some(60_000),
            })
            .collect())
    }

    async fn list_leases(&self) -> Result<Vec<LeaseInfo>, PortError> {
        let mut sim = self.0.lock();
        sim.advance();
        Ok(sim
            .parts
            .iter()
            .map(|(p, part)| LeaseInfo {
                partition: *p,
                holder: part.master.map(|m| pod_name(*p, m as usize)),
                transitions: Some(part.transitions),
                renewed_unix_ms: Some(now_ms().saturating_sub(300)),
            })
            .collect())
    }

    async fn delete_pod(&self, name: &str, grace: Option<u32>) -> Result<(), PortError> {
        let mut sim = self.0.lock();
        sim.advance();
        for (p, part) in &mut sim.parts {
            for i in 0..part.life.len() {
                if pod_name(*p, i) == name {
                    part.kill(i, grace == Some(0));
                    return Ok(());
                }
            }
        }
        Err(PortError(format!("no pod {name}")))
    }

    async fn scale_deployment(&self, _name: &str, replicas: i32) -> Result<(), PortError> {
        self.0.lock().minio_up = replicas > 0;
        Ok(())
    }

    async fn deployment_replicas(&self, _name: &str) -> Result<Option<(i32, i32)>, PortError> {
        let up = i32::from(self.0.lock().minio_up);
        Ok(Some((up, up)))
    }
}

struct SimStatus(Arc<Mutex<Sim>>);

#[tonic::async_trait]
impl StatusSource for SimStatus {
    async fn status(&self, ip: &str) -> Result<pb::PartitionStatus, PortError> {
        let mut sim = self.0.lock();
        sim.advance();
        let down = || PortError("connection refused".into());
        let mut it = ip.trim_start_matches("10.0.").split('.');
        let p: u32 = it.next().and_then(|s| s.parse().ok()).ok_or_else(down)?;
        let i: usize = it.next().and_then(|s| s.parse().ok()).ok_or_else(down)?;
        let part = sim.parts.get(&p).ok_or_else(down)?;
        let life = *part.life.get(i).ok_or_else(down)?;
        if matches!(life, Life::Absent(_) | Life::Terminating(_)) {
            return Err(down());
        }
        let master_name = part.master.map(|m| pod_name(p, m as usize));
        let first_present = part
            .life
            .iter()
            .position(|l| !matches!(l, Life::Absent(_) | Life::Terminating(_)));
        let restoring = part.master.is_none() && part.lost_all && first_present == Some(i);
        let lsn = part.base_lsn;
        let mut status = pb::PartitionStatus {
            partition: p,
            generation: part.generation,
            master: master_name.clone().unwrap_or_default(),
            master_lsn: lsn,
            last_uploaded_lsn: part.uploaded,
            upload_errors: part.upload_errors,
            last_upload_error: if part.upload_errors > 0 && part.uploaded + 20 < lsn {
                "S3 unreachable: connection refused (MinIO is stopped)".into()
            } else {
                String::new()
            },
            last_change_reason: part.reason.clone(),
            last_change_unix_ms: part.changed_ms,
            restoring,
            ..Default::default()
        };
        let is_master = part.master == Some(u32::try_from(i).unwrap_or(0));
        if is_master {
            status.memory_limit_bytes = 1 << 30;
            status.memory_used_bytes = if p == 1 { 480 << 20 } else { 96 << 20 };
            status.writes_refused = p == 1;
            status.replicas = (0..part.life.len())
                .filter(|j| *j != i)
                .map(|j| {
                    let up = part.life[j] == Life::Up;
                    pb::ReplicaStatus {
                        node: pod_name(p, j),
                        lsn: if up {
                            lsn.saturating_sub(2)
                        } else {
                            lsn.saturating_sub(300)
                        },
                        lag_ms: if up { 4 } else { 900 },
                        in_sync: up,
                        ..Default::default()
                    }
                })
                .collect();
        } else {
            let up = life == Life::Up && part.master.is_some();
            status.replicas = vec![pb::ReplicaStatus {
                node: pod_name(p, i),
                lsn: if up {
                    lsn.saturating_sub(2)
                } else {
                    lsn.saturating_sub(300)
                },
                lag_ms: if up { 4 } else { 900 },
                in_sync: up,
                ..Default::default()
            }];
        }
        Ok(status)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listen: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:0".into())
        .parse()?;
    let backend_addr = support::rations_addr().await?;

    let sim = Arc::new(Mutex::new(Sim::new()));
    let settings = <Settings as clap::Parser>::parse_from(["rations-playground"]);
    let playground = Arc::new(Playground::new(
        settings,
        Arc::new(SimKube(Arc::clone(&sim))),
        Arc::new(SimStatus(Arc::clone(&sim))),
        system_clock(),
        Duration::from_millis(200),
    ));
    let poller = Arc::clone(&playground);
    tokio::spawn(async move { poller.poll_forever().await });
    let data_service = Arc::new(DataService::new(&backend_addr, system_clock())?);
    let app = app(playground, data_service);
    let listener = TcpListener::bind(listen).await?;
    println!("listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
