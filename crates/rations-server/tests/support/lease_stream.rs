//! Test support: what a master tells on its replication stream, read directly or by a stand-in
//! between a master and its replica. For test files that have `support/lease.rs` as `lease`.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_message::Message;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::{pb, Node};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::lease::{wait_until, Pod};

/// The renewal that `message` names; empty if it names none.
pub fn told(message: &pb::ReplicationMessage) -> &str {
    &message.lease_renewal
}

/// The last renewal of the master `pod`.
pub fn renewal_of(pod: &Pod) -> String {
    pod.link.seen().expect("the pod has a lease").0
}

/// Has the master `pod` renew its lease once, and returns the name of the renewal.
pub async fn renew(pod: &mut Pod, looks: std::time::Duration) -> String {
    // Its last look may renew the lease too.
    pod.end_election().await;
    let before = renewal_of(pod);
    pod.elect(looks);
    wait_until("a renewal", || renewal_of(pod) != before).await;
    renewal_of(pod)
}

/// Follows `master` as a replica with an empty database would. Without `full_sync` it says that it
/// has the data of the master's term, so an empty log leaves nothing to send.
pub async fn stream_of(
    master: SocketAddr,
    node: &Node,
    full_sync: bool,
) -> Streaming<pb::ReplicationMessage> {
    let mut client = ReplicationClient::connect(format!("http://{master}"))
        .await
        .unwrap();
    let request = pb::ReplicationRequest {
        from_lsn: 1,
        full_sync,
        term: node.term(),
        data_term: node.term(),
        epoch: 0,
        entries_between_shards: true,
        snapshot_reflects_lsn: 0,
    };
    client.stream(request).await.unwrap().into_inner()
}

/// All that arrived on a stream, and when.
#[derive(Clone, Default)]
pub struct Heard(Arc<Mutex<Vec<(Instant, pb::ReplicationMessage)>>>);

impl Heard {
    /// Reads `stream` for as long as the test runs.
    pub fn listen(mut stream: Streaming<pb::ReplicationMessage>) -> Self {
        let heard = Self::default();
        let all = heard.clone();
        tokio::spawn(async move {
            while let Ok(Some(message)) = stream.message().await {
                all.0.lock().push((Instant::now(), message));
            }
        });
        heard
    }

    pub fn all(&self) -> Vec<(Instant, pb::ReplicationMessage)> {
        self.0.lock().clone()
    }

    /// The renewals told so far, in order.
    pub fn renewals(&self) -> Vec<String> {
        let all = self.0.lock();
        let names = all.iter().map(|(_, message)| told(message).to_owned());
        names.filter(|name| !name.is_empty()).collect()
    }

    /// Waits until `renewal` was told, and returns when.
    pub async fn hears(&self, renewal: &str) -> Instant {
        let find = || {
            let all = self.0.lock();
            let found = all.iter().find(|(_, message)| told(message) == renewal);
            found.map(|(at, _)| *at)
        };
        wait_until("the renewal on the stream", || find().is_some()).await;
        find().unwrap()
    }

    /// Whether the stream said that the replica has all the master has.
    pub fn is_caught_up(&self) -> bool {
        self.0.lock().iter().any(|(_, message)| {
            matches!(&message.message, Some(Message::Entries(batch)) if batch.entries.is_empty())
        })
    }
}

/// Stands before a master and passes on its stream and the reports to it, but not all of it.
#[derive(Clone)]
pub struct Between {
    master: ReplicationClient<Channel>,
    /// Takes the names of renewals out of the stream, which is what a master of an older version
    /// sends.
    pub older_master: Arc<AtomicBool>,
    /// Refuses every report.
    pub refuses: Arc<AtomicBool>,
    pub refused: Arc<AtomicUsize>,
    /// The renewals that the master told, also when they were taken out.
    pub renewals: Arc<Mutex<Vec<String>>>,
    /// Each report, and the answer to it.
    pub reports: Arc<Mutex<Vec<(Instant, pb::AppliedAck)>>>,
}

impl Between {
    pub async fn start(master: SocketAddr) -> (Self, SocketAddr) {
        let between = Self {
            master: ReplicationClient::connect(format!("http://{master}"))
                .await
                .unwrap(),
            older_master: Arc::default(),
            refuses: Arc::default(),
            refused: Arc::default(),
            renewals: Arc::default(),
            reports: Arc::default(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ReplicationServer::new(between.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        (between, addr)
    }
}

#[tonic::async_trait]
impl Replication for Between {
    type StreamStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn stream(
        &self,
        request: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        let request = request.into_inner();
        let mut from = self.master.clone().stream(request).await?.into_inner();
        let (to, stream) = mpsc::channel(1);
        let between = self.clone();
        tokio::spawn(async move {
            while let Some(mut message) = from.message().await.transpose() {
                if let Ok(message) = &mut message {
                    if !told(message).is_empty() {
                        between.renewals.lock().push(told(message).to_owned());
                    }
                    if between.older_master.load(Ordering::Acquire) {
                        message.lease_renewal.clear();
                    }
                }
                if to.send(message).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }

    async fn report_applied(
        &self,
        request: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        if self.refuses.load(Ordering::Acquire) {
            self.refused.fetch_add(1, Ordering::AcqRel);
            return Err(Status::unavailable("no reports now"));
        }
        let at = Instant::now();
        let answer = self.master.clone().report_applied(request).await?;
        self.reports.lock().push((at, answer.get_ref().clone()));
        Ok(answer)
    }

    type CopySlotsStream = Self::StreamStream;

    async fn copy_slots(
        &self,
        _: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        Err(Status::unimplemented("not passed on"))
    }

    async fn copy_step(
        &self,
        _: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        Err(Status::unimplemented("not passed on"))
    }

    async fn split_check(
        &self,
        _: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        Err(Status::unimplemented("not passed on"))
    }
}
