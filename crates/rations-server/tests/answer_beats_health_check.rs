//! A pod that passes writes on asks a master that takes long for a sign of life. An answer to the write
//! that comes while that check is under way is one, also if the check itself never gets an answer.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb::internal_client::InternalClient;
use rations_server::pb::internal_server::{Internal, InternalServer};
use rations_server::pb::rations_client::RationsClient;
use rations_server::router::partition_of;
use rations_server::{pb, serve, Node, Router, RouterConfig};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};
use tonic_health::pb::health_server::{Health, HealthServer};
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

/// The check begins after 0.5 s and ends after 1 s: the answer comes between the two.
const SLOW: Duration = Duration::from_millis(800);

/// A pod that answers no health check. The master passes calls on to the real pod behind it.
#[derive(Clone)]
struct Stand {
    /// `None`: it is a replica.
    master: Option<InternalClient<Channel>>,
    slow: Arc<AtomicBool>,
    asked: Arc<AtomicUsize>,
    checks: Arc<AtomicUsize>,
}

impl Stand {
    async fn start(master: Option<SocketAddr>) -> (Self, SocketAddr) {
        let behind = |addr| Channel::from_shared(format!("http://{addr}")).unwrap();
        let stand = Self {
            master: master.map(|addr| InternalClient::new(behind(addr).connect_lazy())),
            slow: Arc::default(),
            asked: Arc::default(),
            checks: Arc::default(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::builder()
            .add_service(InternalServer::new(stand.clone()))
            .add_service(HealthServer::new(stand.clone()));
        tokio::spawn(server.serve_with_incoming(TcpListenerStream::new(listener)));
        (stand, addr)
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

#[tonic::async_trait]
impl Internal for Stand {
    async fn forward(
        &self,
        request: Request<pb::ForwardRequest>,
    ) -> Result<Response<pb::ForwardReply>, Status> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let Some(master) = &self.master else {
            return Err(Status::failed_precondition("a replica"));
        };
        if self.slow.load(Ordering::SeqCst) {
            tokio::time::sleep(SLOW).await;
        }
        master.clone().forward(request).await
    }

    async fn query_parts(
        &self,
        _: Request<pb::PartsRequest>,
    ) -> Result<Response<pb::PartsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

#[tonic::async_trait]
impl Health for Stand {
    async fn check(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        self.checks.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }

    type WatchStream = tokio_stream::Empty<Result<HealthCheckResponse, Status>>;

    async fn watch(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

#[tokio::test]
async fn a_master_that_answers_during_a_health_check_gets_the_next_write_first() {
    let own = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let behind = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let asked = own.local_addr().unwrap();
    let (master, master_addr) = Stand::start(Some(behind.local_addr().unwrap())).await;
    let (replica, replica_addr) = Stand::start(None).await;
    let peers = vec![
        vec![asked.to_string()],
        vec![master_addr.to_string(), replica_addr.to_string()],
    ];
    for (partition, listener) in [(0, own), (1, behind)] {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let router = Router::new(RouterConfig::new(partition, peers.clone())).unwrap();
        let node = Node::new(db, format!("p{partition}")).with_router(Arc::new(router));
        tokio::spawn(serve(Arc::new(node), listener, std::future::pending()));
    }

    let mut client = RationsClient::connect(format!("http://{asked}"))
        .await
        .unwrap();
    let mut keys = (0..).map(|i| format!("k{i}"));
    let mut write = async || {
        let hash = pb::HashSetRequest {
            key: keys.find(|key| partition_of(key, 2) == 1).unwrap(),
            fields: vec![pb::Field {
                name: "f".to_owned(),
                value: b"v".to_vec(),
            }],
        };
        let start = Instant::now();
        client.hash_set(hash).await.expect("the master takes it");
        start.elapsed()
    };

    write().await;
    master.slow.store(true, Ordering::SeqCst);
    assert!(write().await >= SLOW);
    assert!(
        master.checks.load(Ordering::SeqCst) > 0,
        "no check was under way"
    );
    // The check has run out by then.
    tokio::time::sleep(Duration::from_millis(500)).await;
    master.slow.store(false, Ordering::SeqCst);
    let took = write().await;
    assert!(took < Duration::from_millis(400), "it waited for {took:?}");
    assert_eq!((master.asked(), replica.asked()), (3, 0));
}
