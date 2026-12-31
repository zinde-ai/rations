//! The pods a client talks to: which ones there are, which is next, which are set aside.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tonic::transport::Channel;

use crate::error::{Error, Result};

/// One pod: its address, its connection (opened on first use) and how it has been doing.
#[derive(Debug)]
pub(crate) struct Pod {
    pub(crate) addr: SocketAddr,
    pub(crate) channel: Option<Channel>,
    /// The pod is skipped until then.
    pub(crate) down_until: Option<Instant>,
    /// The calls that reached the pod and were answered, by it or with its error.
    pub(crate) calls: u64,
    /// The tries that failed with the pod unavailable.
    pub(crate) failures: u64,
}

/// The pods and the position of the round robin.
#[derive(Debug, Default)]
pub(crate) struct Pool {
    pub(crate) pods: Vec<Pod>,
    next: usize,
}

impl Pool {
    /// Replaces the pods with `addrs`, keeping what is known of those that stay.
    pub(crate) fn update(&mut self, addrs: Vec<SocketAddr>) {
        let mut known: HashMap<SocketAddr, Pod> =
            self.pods.drain(..).map(|pod| (pod.addr, pod)).collect();
        // The order of resolution is kept (the first endpoint is tried first), without repeats.
        let mut seen = std::collections::HashSet::new();
        let addrs: Vec<SocketAddr> = addrs.into_iter().filter(|a| seen.insert(*a)).collect();
        self.pods = addrs
            .into_iter()
            .map(|addr| {
                known.remove(&addr).unwrap_or(Pod {
                    addr,
                    channel: None,
                    down_until: None,
                    calls: 0,
                    failures: 0,
                })
            })
            .collect();
        if self.next >= self.pods.len() {
            self.next = 0;
        }
    }

    /// The next pod in turn that is not set aside and not in `tried`; failing that, the one
    /// that has been set aside the longest ago... that is, whose time ends first, if it is not
    /// in `tried`. `None` if every pod was tried.
    pub(crate) fn pick(&mut self, tried: &[SocketAddr], now: Instant) -> Option<SocketAddr> {
        let n = self.pods.len();
        for step in 0..n {
            let at = (self.next + step) % n;
            let pod = &self.pods[at];
            let down = pod.down_until.is_some_and(|until| until > now);
            if !down && !tried.contains(&pod.addr) {
                self.next = (at + 1) % n;
                return Some(pod.addr);
            }
        }
        self.pods
            .iter()
            .filter(|pod| !tried.contains(&pod.addr))
            .min_by_key(|pod| pod.down_until)
            .map(|pod| pod.addr)
    }

    pub(crate) fn pod(&mut self, addr: SocketAddr) -> Option<&mut Pod> {
        self.pods.iter_mut().find(|pod| pod.addr == addr)
    }

    /// Sets a pod aside for `down_for` and drops its connection.
    pub(crate) fn set_aside(&mut self, addr: SocketAddr, down_for: Duration) {
        if let Some(pod) = self.pod(addr) {
            pod.down_until = Some(Instant::now() + down_for);
            pod.channel = None;
            pod.failures += 1;
        }
    }

    pub(crate) fn answered(&mut self, addr: SocketAddr) {
        if let Some(pod) = self.pod(addr) {
            pod.down_until = None;
            pod.calls += 1;
        }
    }
}

/// The error of a client that has no pod.
pub(crate) fn no_pods() -> Error {
    Error::new(
        tonic::Code::Unavailable,
        "no pod of the server could be found",
    )
}

/// Resolves `host:port` names to addresses.
pub(crate) async fn resolve(endpoints: &[String]) -> Result<Vec<SocketAddr>> {
    let mut out = Vec::new();
    for endpoint in endpoints {
        let name = endpoint
            .strip_prefix("http://")
            .unwrap_or(endpoint)
            .trim_end_matches('/');
        match tokio::net::lookup_host(name).await {
            Ok(found) => out.extend(found),
            Err(e) => {
                return Err(Error::new(
                    tonic::Code::Unavailable,
                    format!("cannot resolve '{name}': {e}"),
                ))
            }
        }
    }
    Ok(out)
}
