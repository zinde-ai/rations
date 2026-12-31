//! What the caller of a pod is told when the pod that the call is passed on to fails it: a stand-in
//! takes that pod's place and answers with a status of the test's choice.

mod support;

use std::sync::{Arc, Mutex};

use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, internal_server};
use rations_server::{partition_of, serve, Node, Router, RouterConfig};
use support::{typed, Pod};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status};

/// The pod of the other partition: every call passed on to it fails with the status set last.
#[derive(Clone)]
struct Failing(Arc<Mutex<Status>>);

#[tonic::async_trait]
impl internal_server::Internal for Failing {
    async fn forward(
        &self,
        _: Request<pb::ForwardRequest>,
    ) -> Result<Response<pb::ForwardReply>, Status> {
        Err(self.0.lock().unwrap().clone())
    }

    async fn query_parts(
        &self,
        _: Request<pb::PartsRequest>,
    ) -> Result<Response<pb::PartsResponse>, Status> {
        Err(self.0.lock().unwrap().clone())
    }
}

/// A client of the pod of partition `asked` of two, and the stand-in for the other one.
async fn asked(asked: u32) -> (RationsClient<Channel>, Failing) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap();
    let mut peers = vec![
        vec![grpc.to_string()],
        vec![other.local_addr().unwrap().to_string()],
    ];
    if asked == 1 {
        peers.reverse();
    }
    let failing = Failing(Arc::new(Mutex::new(Status::ok(""))));
    tokio::spawn(
        Server::builder()
            .add_service(internal_server::InternalServer::new(failing.clone()))
            .serve_with_incoming(TcpListenerStream::new(other)),
    );
    let router = Router::new(RouterConfig::new(asked, peers)).unwrap();
    let node = Node::new(Database::new(Config::default()), "asked").with_router(Arc::new(router));
    let node = Arc::new(node);
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    (typed(&Pod { node, grpc }).await, failing)
}

/// A key of partition `partition` of two.
fn key_of(partition: u32) -> String {
    (0..)
        .map(|i| format!("k{i}"))
        .find(|key| partition_of(key, 2) == partition)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_status_of_another_pod_keeps_its_kind() {
    let (mut client, failing) = asked(0).await;
    let key = key_of(1);

    // What a pod hears of a deadline, of a connection that broke and of a fault of the other pod.
    for (status, code) in [
        (Status::deadline_exceeded("late"), Code::DeadlineExceeded),
        (Status::cancelled("Timeout expired"), Code::DeadlineExceeded),
        (Status::unknown("transport error"), Code::Unavailable),
        (
            Status::cancelled("operation was canceled"),
            Code::Unavailable,
        ),
        (
            Status::internal("h2 protocol error: error reading a body from connection"),
            Code::Unavailable,
        ),
        (Status::internal("server task failed"), Code::Internal),
        (
            Status::internal("the stored hash is damaged"),
            Code::Internal,
        ),
    ] {
        *failing.0.lock().unwrap() = status.clone();
        let set = pb::HashSetRequest {
            key: key.clone(),
            fields: vec![pb::Field {
                name: "a".to_owned(),
                value: b"b".to_vec(),
            }],
        };
        let failed = client.hash_set(set).await.unwrap_err();
        assert_eq!(failed.code(), code, "{status}: {failed}");
        assert_eq!(failed.message(), status.message());
    }
}

/// A read is asked of the next pod when one fails it, but not when its time is up: a client would
/// send it again after `UNAVAILABLE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_that_runs_out_of_time_is_not_unavailable() {
    let late = Status::cancelled("Timeout expired");

    // A hash of the other partition.
    let (mut client, failing) = asked(0).await;
    *failing.0.lock().unwrap() = late.clone();
    let get = pb::HashGetRequest {
        key: key_of(1),
        field: "a".to_owned(),
    };
    let failed = client.hash_get(get).await.unwrap_err();
    assert_eq!(failed.code(), Code::DeadlineExceeded, "{failed}");

    // An index, whose definition partition 0 is asked for.
    let (mut client, failing) = asked(1).await;
    *failing.0.lock().unwrap() = late;
    let search = pb::SearchRequest {
        index: "ix".to_owned(),
        ..Default::default()
    };
    let aggregate = pb::AggregateRequest {
        index: "ix".to_owned(),
        ..Default::default()
    };
    let get = pb::GetIndexRequest {
        name: "ix".to_owned(),
    };
    for failed in [
        client.search(search).await.unwrap_err(),
        client.aggregate(aggregate).await.unwrap_err(),
        client.get_index(get).await.unwrap_err(),
    ] {
        assert_eq!(failed.code(), Code::DeadlineExceeded, "{failed}");
    }
}
