//! What a pod answers while it loads its snapshot. A load takes as long as its data needs, and
//! Kubernetes kills a pod that does not answer its probes meanwhile: so the port is open from the
//! start, and only the health service answers on it until the data is there.

use std::future::Future;
use std::net::SocketAddr;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::future::{ready, Either, Ready};
use rations_proto::NOT_STARTED;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::metadata::MetadataValue;
use tonic::server::NamedService;
use tonic::Status;
use tonic_health::ServingStatus;

use crate::pb::replication_server::ReplicationServer;
use crate::{ready_services, replication::ReplicationService};

/// The longest that a loaded pod waits for the connections it took while it loaded. A health
/// `Watch` never ends by itself.
const DRAIN_MAX: Duration = Duration::from_secs(1);

/// The error of every call but a health check.
const LOADING: &str = "this pod is loading its snapshot; retry";

/// Runs `load` on a thread of its own and returns what it returns. Until then `listener` answers
/// health checks, and every other call with `UNAVAILABLE` and the metadata
/// key [`NOT_STARTED`]: `rations.v1.Replication` is `SERVING`,
/// because the process is alive, and everything else `NOT_SERVING`.
///
/// Give the same `listener` to [`serve`](crate::serve) afterwards: it stays open, so a connection
/// made in between waits and is not refused. Logs the begin of the load and how long it took. Fails
/// only if `load` panics. If the returned future is dropped, `load` runs on.
///
/// ```
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// use rations::db::{Config, Database};
///
/// let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
/// let db = rations_server::load(&listener, || Database::open(Config::default())).await??;
/// assert!(db.list_collections().is_empty());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn load<T: Send + 'static>(
    listener: &TcpListener,
    load: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let address = listener
        .local_addr()
        .map_or_else(|e| e.to_string(), |addr: SocketAddr| addr.to_string());
    eprintln!(
        "rations-server: loading the snapshot; until then {address} answers health checks only"
    );
    let begun = Instant::now();
    let loaded = tokio::task::spawn_blocking(load);
    let loaded = answer_health_during(listener, async {
        let loaded = loaded.await;
        eprintln!(
            "rations-server: loading the snapshot took {:.3} s",
            begun.elapsed().as_secs_f64()
        );
        loaded
    });
    loaded.await
}

/// Completes with `loading`, and answers on `listener` until then.
async fn answer_health_during<T>(listener: &TcpListener, loading: impl Future<Output = T>) -> T {
    let (mut reporter, health) = tonic_health::server::health_reporter();
    let alive = ReplicationServer::<ReplicationService>::NAME;
    for name in ready_services() {
        reporter
            .set_service_status(name, ServingStatus::NotServing)
            .await;
    }
    reporter
        .set_service_status(alive, ServingStatus::Serving)
        .await;

    let incoming = futures::stream::poll_fn(|cx| {
        listener
            .poll_accept(cx)
            .map(|accepted| Some(accepted.map(|(stream, _)| stream)))
    });
    let (done, ended) = oneshot::channel::<()>();
    let server = tonic::transport::Server::builder().serve_with_incoming_shutdown(
        HealthOnly(health),
        incoming,
        async {
            let _ = ended.await;
        },
    );
    let mut server = std::pin::pin!(server);
    let mut loading = std::pin::pin!(loading);
    let loaded = tokio::select! {
        loaded = &mut loading => loaded,
        failed = &mut server => {
            // The load matters more than the answers.
            eprintln!("rations-server: health checks are not answered: {failed:?}");
            return loading.await;
        }
    };
    drop(done);
    if tokio::time::timeout(DRAIN_MAX, server).await.is_err() {
        // This ends each `Watch`, and with it its connection; else the client would hear
        // `NOT_SERVING` from here for as long as it listens.
        for name in ready_services().into_iter().chain([alive]) {
            reporter.clear_service_status(name).await;
        }
    }
    loaded
}

/// Passes the calls of the service `S` on and refuses all others.
#[derive(Clone, Debug)]
struct HealthOnly<S>(S);

impl<S> Service<http::Request<Body>> for HealthOnly<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>> + NamedService,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Either<S::Future, Ready<Result<S::Response, S::Error>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let mut path = request.uri().path().split('/').skip(1);
        if path.next() == Some(S::NAME) {
            Either::Left(self.0.call(request))
        } else {
            let mut refused = Status::unavailable(LOADING);
            let sure = MetadataValue::from_static("true");
            refused.metadata_mut().insert(NOT_STARTED, sure);
            Either::Right(ready(Ok(refused.into_http())))
        }
    }
}
