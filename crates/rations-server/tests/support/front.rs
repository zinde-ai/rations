//! A stand-in before a pod that the other pods talk to: it keeps what they ask and how often they
//! look whether the pod lives, and can hold calls up or play a pod of an earlier version.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rations_server::pb::{self, internal_client::InternalClient, internal_server};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::{health_server, HealthCheckRequest, HealthCheckResponse};

use crate::query_limits::TIME_LEFT;

/// What the stand-in does with a call.
#[derive(Clone, Copy, Debug)]
pub enum Way {
    /// Passes it on as it is.
    Pass,
    /// Passes it on after a pause.
    Late(Duration),
    /// Passes it on without the time left, which a pod of an earlier version would not read.
    Earlier,
    /// Gives no answer, and the connection stays.
    Silent,
    /// Says that the pod is not the master.
    Replica,
}

/// One call from another pod.
#[derive(Clone, Debug)]
pub struct Asked {
    pub args: Vec<Vec<u8>>,
    /// The time left that came with it, as it was written.
    pub left: Option<String>,
}

impl Asked {
    pub fn name(&self) -> String {
        String::from_utf8_lossy(&self.args[0]).to_ascii_uppercase()
    }

    pub fn micros(&self) -> Option<u64> {
        let left = self.left.as_ref()?;
        Some(left.parse().unwrap_or_else(|_| panic!("{self:?}")))
    }
}

#[derive(Debug)]
struct State {
    way: Way,
    asked: Vec<Asked>,
    looks: usize,
}

#[derive(Clone)]
pub struct Front {
    pub addr: SocketAddr,
    state: Arc<Mutex<State>>,
    pod: InternalClient<Channel>,
}

impl Front {
    /// Stands before the pod at `pod`.
    pub async fn before(pod: SocketAddr, way: Way) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = Channel::from_shared(format!("http://{pod}"))
            .unwrap()
            .connect_lazy();
        let front = Self {
            addr: listener.local_addr().unwrap(),
            state: Arc::new(Mutex::new(State {
                way,
                asked: Vec::new(),
                looks: 0,
            })),
            pod: InternalClient::new(channel).max_decoding_message_size(256 << 20),
        };
        let calls = internal_server::InternalServer::new(front.clone());
        tokio::spawn(
            Server::builder()
                .add_service(calls.max_decoding_message_size(256 << 20))
                .add_service(health_server::HealthServer::new(front.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        front
    }

    pub fn set(&self, way: Way) {
        self.state.lock().unwrap().way = way;
    }

    /// The calls since the last time.
    pub fn take(&self) -> Vec<Asked> {
        std::mem::take(&mut self.state.lock().unwrap().asked)
    }

    /// How often a pod looked whether this one lives, since the last time. It does so before it
    /// trusts a pod again that it holds for broken.
    pub fn take_looks(&self) -> usize {
        std::mem::take(&mut self.state.lock().unwrap().looks)
    }
}

#[tonic::async_trait]
impl internal_server::Internal for Front {
    async fn forward(
        &self,
        mut request: Request<pb::ForwardRequest>,
    ) -> Result<Response<pb::ForwardReply>, Status> {
        let left = request.metadata().get(TIME_LEFT);
        let asked = Asked {
            args: request.get_ref().args.clone(),
            left: left.map(|left| left.to_str().unwrap().to_owned()),
        };
        let way = {
            let mut state = self.state.lock().unwrap();
            state.asked.push(asked);
            state.way
        };
        match way {
            Way::Pass => {}
            Way::Late(pause) => tokio::time::sleep(pause).await,
            Way::Earlier => drop(request.metadata_mut().remove(TIME_LEFT)),
            Way::Silent => std::future::pending().await,
            Way::Replica => {
                return Err(Status::failed_precondition("this pod is not the master"));
            }
        }
        self.pod.clone().forward(request).await
    }

    async fn query_parts(
        &self,
        request: Request<pb::PartsRequest>,
    ) -> Result<Response<pb::PartsResponse>, Status> {
        self.pod.clone().query_parts(request).await
    }
}

#[tonic::async_trait]
impl health_server::Health for Front {
    async fn check(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        self.state.lock().unwrap().looks += 1;
        Ok(Response::new(HealthCheckResponse {
            status: ServingStatus::Serving as i32,
        }))
    }

    type WatchStream = tokio_stream::Empty<Result<HealthCheckResponse, Status>>;

    async fn watch(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Ok(Response::new(tokio_stream::empty()))
    }
}

/// Two partitions: the pod that the test asks, and one that it reaches through stand-ins only.
pub struct Fronted {
    /// The pods of partitions 0 and 1.
    pub pods: Vec<crate::support::Pod>,
    /// The way to the pod of partition 1.
    pub master: Front,
    /// Another pod of partition 1, which says that it is a replica.
    pub replica: Front,
}

pub async fn fronted() -> Fronted {
    use rations::db::{Config, Database};
    use rations_server::{serve, Node, Router, RouterConfig};

    let mut listeners = Vec::new();
    for _ in 0..2 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addr = |at: usize| listeners[at].local_addr().unwrap();
    let master = Front::before(addr(1), Way::Pass).await;
    let replica = Front::before(addr(1), Way::Replica).await;
    let peers = vec![
        vec![addr(0).to_string()],
        vec![master.addr.to_string(), replica.addr.to_string()],
    ];
    let mut pods = Vec::new();
    for (partition, listener) in listeners.into_iter().enumerate() {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let router = Router::new(RouterConfig::new(partition as u32, peers.clone())).unwrap();
        let node = Node::new(db, format!("p{partition}")).with_router(Arc::new(router));
        let node = Arc::new(node);
        let grpc = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
        pods.push(crate::support::Pod { node, grpc });
    }
    Fronted {
        pods,
        master,
        replica,
    }
}
