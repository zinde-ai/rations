//! A stand-in between the pods of a cluster that passes on what they ask of each other and keeps
//! it: what crosses the network for one search.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use rations::query::parts::QueryParts;
use rations::query::{Order, Query};
use rations_server::pb::{
    self, forward_reply::Kind, internal_client::InternalClient, internal_server,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};

type Calls = Arc<Mutex<Vec<(Vec<Vec<u8>>, pb::ForwardReply)>>>;

/// Everything the pods asked of each other since the last [`take`](Recorder::take).
#[derive(Clone, Default)]
pub struct Recorder(Calls, Cut);

/// The command whose calls fail, if any.
type Cut = Arc<Mutex<Option<&'static str>>>;

/// What the pods asked of each other for a search.
#[derive(Debug, Default)]
pub struct Asked {
    /// How many rows each part held that a partition sent.
    pub rows: Vec<usize>,
    /// How many partitions were asked for their score statistics.
    pub statistics: usize,
    /// The bytes of each request for a part.
    pub request_bytes: Vec<usize>,
}

impl Recorder {
    /// Takes the calls that come to `listener` and passes them on to `pod`.
    pub fn stand_before(&self, pod: SocketAddr, listener: TcpListener) {
        let channel = Channel::from_shared(format!("http://{pod}"))
            .unwrap()
            .connect_lazy();
        let service = Between {
            pod: InternalClient::new(channel),
            calls: Arc::clone(&self.0),
            cut: Arc::clone(&self.1),
        };
        tokio::spawn(
            Server::builder()
                .add_service(internal_server::InternalServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
    }

    /// From now on a call of `command` from one pod to another fails, as if the pod could not be
    /// reached; `None` lets every call through again.
    pub fn cut(&self, command: Option<&'static str>) {
        *self.1.lock().unwrap() = command;
    }

    /// What was asked since the last time.
    pub fn take(&self) -> Asked {
        let mut asked = Asked::default();
        for (args, reply) in std::mem::take(&mut *self.0.lock().unwrap()) {
            // Command names are matched without their case.
            match args[0].to_ascii_uppercase().as_slice() {
                b"FT._STATS" => asked.statistics += 1,
                b"FT._PARTS" => {
                    let Some(Kind::Bulk(part)) = &reply.kind else {
                        panic!("a partition answered {reply:?}");
                    };
                    asked.rows.push(rows(part));
                    asked.request_bytes.push(args.iter().map(Vec::len).sum());
                }
                _ => {}
            }
        }
        asked
    }
}

/// How many rows an encoded part holds, whatever it is ordered by.
fn rows(part: &[u8]) -> usize {
    let all = Query::new().limit(1_000_000);
    [
        all.clone(),
        all.clone().sort_by_key(),
        all.sort_by("any", Order::Asc),
    ]
    .iter()
    .find_map(|query| {
        let part = QueryParts::decode(part).unwrap();
        Some(QueryParts::merge([part], query).ok()?.rows.len())
    })
    .expect("a part of a search")
}

/// The stand-in for one pod.
struct Between {
    pod: InternalClient<Channel>,
    calls: Calls,
    cut: Cut,
}

#[tonic::async_trait]
impl internal_server::Internal for Between {
    async fn forward(
        &self,
        request: Request<pb::ForwardRequest>,
    ) -> Result<Response<pb::ForwardReply>, Status> {
        let args = request.get_ref().args.clone();
        let cut = *self.cut.lock().unwrap();
        if cut.is_some_and(|command| args[0] == command.as_bytes()) {
            return Err(Status::unavailable("cut"));
        }
        let reply = self.pod.clone().forward(request).await?;
        let call = (args, reply.get_ref().clone());
        self.calls.lock().unwrap().push(call);
        Ok(reply)
    }

    async fn query_parts(
        &self,
        request: Request<pb::PartsRequest>,
    ) -> Result<Response<pb::PartsResponse>, Status> {
        self.pod.clone().query_parts(request).await
    }
}
