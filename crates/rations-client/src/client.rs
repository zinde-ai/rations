//! The client: a set of pods, a round robin over them and the retry loop every call goes through.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rations_proto::pb::rations_client::RationsClient;
use rations_proto::NOT_STARTED;
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};

use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::pool::{no_pods, resolve, Pool};

/// How a call may be tried again after it failed. Nothing is tried again once the call ran out of
/// time, by the client's deadline or by the server's `DEADLINE_EXCEEDED`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A read: tried again after `UNAVAILABLE`.
    Read,
    /// A write that gives the same result when it is run twice (`hash_set`, `delete`, a
    /// suggestion added without `incr`): tried again after `UNAVAILABLE`.
    Idempotent,
    /// A write that changes the result when run twice (`hash_increment`, a suggestion added
    /// with `incr`) or a call that opens something (a cursor): tried again only when the request
    /// certainly never left, that is when no connection could be opened, or when the pod says that
    /// it did not start the call ([`NOT_STARTED`]).
    Once,
}

impl Kind {
    fn retries(self, status: &Status) -> bool {
        match self {
            Kind::Read | Kind::Idempotent => network_failure(status),
            Kind::Once => not_started(status),
        }
    }
}

/// Whether the pod says that it did not even start the call: it is loading its snapshot.
fn not_started(status: &Status) -> bool {
    status.code() == Code::Unavailable && status.metadata().contains_key(NOT_STARTED)
}

/// Whether a call failed because the pod or the connection to it failed (and not because of
/// the request): the server's `UNAVAILABLE` (a partition failing over), and the errors of the
/// transport, which tonic reports as `UNKNOWN` ("transport error") when a connection breaks
/// while a call runs. A call that ran out of time is not one.
fn network_failure(status: &Status) -> bool {
    use std::error::Error as _;
    if timeout_expired(status) {
        return false;
    }
    match status.code() {
        Code::Unavailable => true,
        Code::Unknown | Code::Cancelled => {
            status.source().is_some()
                || status.message().contains("transport error")
                || status.message().contains("connection")
        }
        _ => false,
    }
}

/// Whether tonic gave the call up at its deadline, here or in the pod: it reports that as
/// `CANCELLED` with this text.
fn timeout_expired(status: &Status) -> bool {
    status.code() == Code::Cancelled && status.message() == "Timeout expired"
}

/// The time one call may take, its retries included.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Deadline {
    start: Instant,
    limit: Duration,
}

impl Deadline {
    fn left(&self) -> Duration {
        self.limit.saturating_sub(self.start.elapsed())
    }

    /// Runs `work` until the deadline; `None` when that passed first.
    async fn run<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        tokio::time::timeout(self.left(), work).await.ok()
    }

    /// The error of a call that ran out of time, with why its last finished try failed.
    fn passed(&self, last: Option<&Error>) -> Error {
        let message = format!("the call did not finish within {:?}", self.limit);
        out_of_time(Error::new(Code::DeadlineExceeded, message), last)
    }
}

/// Adds to a `DEADLINE_EXCEEDED` why the try before failed, if there was one. A query that passed its
/// own `timeout_ms` keeps its error.
fn out_of_time(error: Error, last: Option<&Error>) -> Error {
    match last {
        Some(last) if error.code() == Code::DeadlineExceeded && !error.is_query_timeout() => {
            let message = format!("{}; the try before failed with {last}", error.message());
            Error::new(Code::DeadlineExceeded, message)
        }
        _ => error,
    }
}

/// Tells the pod how much of the call's time is left.
impl Interceptor for Deadline {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        request.set_timeout(self.left());
        Ok(request)
    }
}

/// The generated client of one try, which sends the call's deadline along.
pub(crate) type Rpc = RationsClient<InterceptedService<Channel, Deadline>>;

/// What the pods of a client have done so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodStats {
    /// The pod's address.
    pub addr: SocketAddr,
    /// The tries it answered (also with an error of the request, such as a wrong argument).
    pub calls: u64,
    /// The tries that failed because the pod was unavailable or did not answer in time.
    pub failures: u64,
}

#[derive(Debug)]
pub(crate) struct Inner {
    pub(crate) config: ClientConfig,
    pool: Mutex<Pool>,
}

/// A client of `rations-server`: it spreads the calls over the pods, sets pods aside when they
/// fail and tries failed calls again on another pod.
///
/// Any pod answers any call: it routes a key to the partition that holds it and gathers a
/// search from every partition. The client therefore needs no knowledge of the partitions; it
/// only has to reach a pod. Clone it freely: clones share the pods and their connections.
///
/// ```no_run
/// use rations_client::{Client, ClientConfig};
///
/// # async fn demo() -> rations_client::Result<()> {
/// let client = Client::connect(ClientConfig::new(["rations-headless.default.svc:50051"])).await?;
/// client.hash_set("item:1", &[("title", &b"red shoes"[..]), ("price", b"30")]).await?;
/// assert_eq!(client.hash_get("item:1", "price").await?, Some(b"30".to_vec()));
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Client {
    pub(crate) inner: Arc<Inner>,
}

impl Client {
    /// Resolves the endpoints and starts a client. No connection is opened yet: each pod is
    /// connected when a call first reaches it. A task resolves the names again every
    /// [`ClientConfig::refresh_interval`] and stops when the last clone of the client is gone.
    ///
    /// Fails with `UNAVAILABLE` if the endpoints resolve to no address.
    pub async fn connect(config: ClientConfig) -> Result<Client> {
        let addrs = resolve(&config.endpoints).await?;
        if addrs.is_empty() {
            return Err(no_pods());
        }
        let mut pool = Pool::default();
        pool.update(addrs);
        let refresh = config.refresh_interval;
        let inner = Arc::new(Inner {
            config,
            pool: Mutex::new(pool),
        });
        tokio::spawn(refresh_loop(Arc::downgrade(&inner), refresh));
        Ok(Client { inner })
    }

    /// The pods the client knows now, with what each has done.
    pub fn pods(&self) -> Vec<PodStats> {
        self.inner
            .pool
            .lock()
            .pods
            .iter()
            .map(|pod| PodStats {
                addr: pod.addr,
                calls: pod.calls,
                failures: pod.failures,
            })
            .collect()
    }

    /// The connection to a pod, opened if it is not yet.
    async fn channel(&self, addr: SocketAddr) -> std::result::Result<Channel, Error> {
        if let Some(channel) = self
            .inner
            .pool
            .lock()
            .pod(addr)
            .and_then(|p| p.channel.clone())
        {
            return Ok(channel);
        }
        let config = &self.inner.config;
        let unavailable = |why: String| {
            Error::new(
                Code::Unavailable,
                format!("cannot connect to {addr}: {why}"),
            )
        };
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .map_err(|e| unavailable(e.to_string()))?
            .connect_timeout(config.connect_timeout)
            .tcp_nodelay(true)
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_while_idle(true);
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| unavailable(e.to_string()))?;
        if let Some(pod) = self.inner.pool.lock().pod(addr) {
            pod.channel = Some(channel.clone());
        }
        Ok(channel)
    }

    /// Runs a call on a pod, and on another pod if it fails in a way `kind` allows, with the
    /// waits of the retry policy between the tries. All of it shares one deadline: when that passes
    /// the call fails with `DEADLINE_EXCEEDED` and nothing is tried again.
    pub(crate) async fn call<T, F, Fut>(&self, kind: Kind, f: F) -> Result<T>
    where
        F: Fn(Rpc) -> Fut,
        Fut: Future<Output = std::result::Result<tonic::Response<T>, Status>>,
    {
        let deadline = Deadline {
            start: Instant::now(),
            limit: self.inner.config.timeout,
        };
        let policy = self.inner.config.retry.clone();
        let max = self.inner.config.max_message_bytes;
        let mut tried: Vec<SocketAddr> = Vec::new();
        let mut last: Option<Error> = None;
        for attempt in 0..policy.max_attempts.max(1) {
            if attempt > 0 {
                let wait = tokio::time::sleep(backoff(&policy, attempt));
                if deadline.run(wait).await.is_none() {
                    return Err(deadline.passed(last.as_ref()));
                }
            }
            let picked = self.inner.pool.lock().pick(&tried, Instant::now());
            let addr = match picked {
                Some(addr) => addr,
                None => {
                    // Every pod was tried: start over with all of them.
                    tried.clear();
                    match self.inner.pool.lock().pick(&tried, Instant::now()) {
                        Some(addr) => addr,
                        None => return Err(no_pods()),
                    }
                }
            };
            let set_aside = || {
                let mut pool = self.inner.pool.lock();
                pool.set_aside(addr, self.inner.config.down_for);
            };
            let channel = match deadline.run(self.channel(addr)).await {
                Some(Ok(channel)) => channel,
                Some(Err(error)) => {
                    // Nothing was sent: any call may go to another pod.
                    set_aside();
                    tried.push(addr);
                    last = Some(error);
                    continue;
                }
                None => {
                    set_aside();
                    return Err(deadline.passed(last.as_ref()));
                }
            };
            let client = RationsClient::with_interceptor(channel, deadline)
                .max_decoding_message_size(max)
                .max_encoding_message_size(max);
            let answer = deadline.run(f(client)).await;
            match answer.filter(|a| !a.as_ref().is_err_and(timeout_expired)) {
                None => {
                    // The pod did not answer in time: the next calls go to the others.
                    set_aside();
                    return Err(deadline.passed(last.as_ref()));
                }
                Some(Ok(response)) => {
                    self.inner.pool.lock().answered(addr);
                    return Ok(response.into_inner());
                }
                Some(Err(status)) => {
                    let network = network_failure(&status);
                    if network {
                        set_aside();
                    } else {
                        self.inner.pool.lock().answered(addr);
                    }
                    tried.push(addr);
                    let error = if network && status.code() != Code::Unavailable {
                        Error::new(Code::Unavailable, status.message())
                    } else {
                        Error::from(status.clone())
                    };
                    if !kind.retries(&status) {
                        return Err(out_of_time(error, last.as_ref()));
                    }
                    last = Some(error);
                }
            }
        }
        Err(last.unwrap_or_else(no_pods))
    }
}

/// The wait before try number `attempt` (counting from 1): the base delay doubled for each
/// earlier retry, at most the longest delay, shortened by up to half at random so that clients
/// that failed together do not retry together.
fn backoff(policy: &crate::config::RetryPolicy, attempt: u32) -> Duration {
    let doubled = policy
        .base_delay
        .saturating_mul(1u32 << (attempt - 1).min(16))
        .min(policy.max_delay);
    let jitter = random_fraction();
    doubled.mul_f64(0.5 + 0.5 * jitter)
}

/// A random number in `[0, 1)`.
fn random_fraction() -> f64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let bits = RandomState::new().build_hasher().finish() >> 11;
    bits as f64 / (1u64 << 53) as f64
}

/// Resolves the names again every `every` until the client is gone.
async fn refresh_loop(inner: Weak<Inner>, every: Duration) {
    let mut ticker = tokio::time::interval(every.max(Duration::from_millis(100)));
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        // A failed lookup keeps the pods known.
        if let Ok(addrs) = resolve(&inner.config.endpoints).await {
            if !addrs.is_empty() {
                inner.pool.lock().update(addrs);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RetryPolicy;
    use crate::suggest::suggest_add_kind;

    #[test]
    fn the_wait_doubles_up_to_the_longest_delay_and_is_shortened_by_at_most_half() {
        let policy = RetryPolicy {
            max_attempts: 9,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(500),
        };
        for _ in 0..50 {
            let wait = |attempt| backoff(&policy, attempt);
            assert!((50..=100).contains(&(wait(1).as_millis() as u64)));
            assert!((100..=200).contains(&(wait(2).as_millis() as u64)));
            assert!((250..=500).contains(&(wait(8).as_millis() as u64)));
        }
    }

    #[test]
    fn a_kind_decides_what_is_tried_again() {
        let unavailable = Status::unavailable("x");
        let broken = Status::unknown("transport error");
        let late = Status::deadline_exceeded("x");
        let expired = Status::from_error(Box::new(tonic::TimeoutExpired(())));
        let wrong = Status::invalid_argument("x");
        // A partition that is nearly full: another pod would only ask the same master.
        let full = Status::resource_exhausted("partition 1 is nearly full");
        for kind in [Kind::Read, Kind::Idempotent, Kind::Once] {
            assert!(!kind.retries(&full), "{kind:?}");
        }
        assert!(Kind::Read.retries(&unavailable) && Kind::Idempotent.retries(&unavailable));
        for kind in [Kind::Read, Kind::Idempotent, Kind::Once] {
            assert!(!kind.retries(&late) && !kind.retries(&expired), "{kind:?}");
        }
        assert!(Kind::Read.retries(&broken) && Kind::Idempotent.retries(&broken));
        assert!(!Kind::Once.retries(&unavailable) && !Kind::Once.retries(&broken));
        assert!(!Kind::Read.retries(&wrong) && !Kind::Idempotent.retries(&wrong));
        let mut loading = unavailable.clone();
        let yes = "true".parse().unwrap();
        loading.metadata_mut().insert(NOT_STARTED, yes);
        for kind in [Kind::Read, Kind::Idempotent, Kind::Once] {
            assert!(kind.retries(&loading), "{kind:?}");
        }
        // `suggest_add`, without and with `incr`.
        let (sets, adds) = (suggest_add_kind(false), suggest_add_kind(true));
        assert!(sets.retries(&unavailable) && sets.retries(&broken) && !sets.retries(&late));
        assert!(!adds.retries(&unavailable) && !adds.retries(&broken) && !adds.retries(&late));
    }

    /// The pod can see first that the time of the call passed.
    #[test]
    fn a_deadline_of_the_pod_says_why_the_try_before_failed() {
        use rations_proto::{TIME_LIMIT, TIME_LIMIT_QUERY};

        let last = Error::new(Code::Unavailable, "no master");
        let mut status = Status::deadline_exceeded("no acks");
        let late = out_of_time(status.clone().into(), Some(&last));
        assert_eq!(late.code(), Code::DeadlineExceeded);
        assert!(late.message().starts_with("no acks; ") && late.message().contains("no master"));
        assert_eq!(
            out_of_time(status.clone().into(), None).message(),
            "no acks"
        );

        let query = TIME_LIMIT_QUERY.parse().unwrap();
        status.metadata_mut().insert(TIME_LIMIT, query);
        let query = out_of_time(status.into(), Some(&last));
        assert!(query.is_query_timeout() && query.message() == "no acks");
        let wrong = Error::new(Code::InvalidArgument, "x");
        assert_eq!(out_of_time(wrong.clone(), Some(&last)), wrong);
    }

    /// A pod that takes the request and closes the connection without an answer costs `analyze` a
    /// second try, not the call.
    #[tokio::test]
    async fn analyze_is_a_repeatable_call() {
        use crate::analyzer::{AnalyzerRef, ANALYZE_KIND};
        use std::sync::atomic::{AtomicU32, Ordering};
        use tokio::io::AsyncReadExt;

        assert!(ANALYZE_KIND.retries(&Status::unavailable("x")));
        assert!(ANALYZE_KIND.retries(&Status::unknown("transport error")));

        let good = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addrs = [&good, &bad].map(|l| l.local_addr().unwrap().to_string());
        let db = rations::db::Database::new(rations::db::Config::default());
        let node = std::sync::Arc::new(rations_server::Node::new(db, "good"));
        tokio::spawn(rations_server::serve(node, good, std::future::pending()));
        let taken = std::sync::Arc::new(AtomicU32::new(0));
        let count = std::sync::Arc::clone(&taken);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = bad.accept().await {
                count.fetch_add(1, Ordering::Relaxed);
                let read = async {
                    let mut dropped = [0; 1024];
                    while stream.read(&mut dropped).await.is_ok_and(|n| n > 0) {}
                };
                let _ = tokio::time::timeout(Duration::from_millis(200), read).await;
            }
        });

        let client = Client::connect(ClientConfig::new(addrs)).await.unwrap();
        // The calls take the pods in turn, so the bad one gets one of the first two.
        for _ in 0..2 {
            let keyword = AnalyzerRef::Builtin("keyword".to_owned());
            let terms = client.analyze(keyword, b"red shoes").await.unwrap();
            assert_eq!(terms[0].text, b"red shoes");
        }
        assert!(taken.load(Ordering::Relaxed) > 0);
    }

    /// A write refused by a full partition is sent once, and the caller gets the refusal.
    #[tokio::test]
    async fn a_write_refused_by_a_full_partition_is_not_tried_again() {
        use std::sync::atomic::{AtomicU32, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let usage = rations_server::MemoryUsage {
            live_bytes: 90,
            process_bytes: 90,
            limit_bytes: 100,
        };
        let db = rations::db::Database::new(rations::db::Config::default());
        let node = rations_server::Node::new(db, "full")
            .with_memory_probe(usage)
            .with_memory_guard(45);
        tokio::spawn(rations_server::serve(
            std::sync::Arc::new(node),
            listener,
            std::future::pending(),
        ));
        let config = ClientConfig::new([addr.to_string()]);
        let client = Client::connect(config).await.unwrap();
        let tries = AtomicU32::new(0);
        let request = rations_proto::pb::HashSetRequest {
            key: "k".to_owned(),
            fields: vec![rations_proto::pb::Field {
                name: "f".to_owned(),
                value: b"v".to_vec(),
            }],
        };
        let refused = client
            .call(Kind::Idempotent, |mut rations| {
                tries.fetch_add(1, Ordering::Relaxed);
                let request = request.clone();
                async move { rations.hash_set(request).await }
            })
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::ResourceExhausted);
        assert!(refused.message().contains("partition 0 is nearly full"));
        assert_eq!(tries.load(Ordering::Relaxed), 1);
    }
}
