//! A call that runs on a pod until the test ends it.

use rations::schema::Schema;
use rations_server::pb::{self, data_client::DataClient};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Response, Status};

use super::Pod;

/// The collection that held calls write to.
const COLLECTION: &str = "held";

/// A `WriteBatch` that waits for more records.
pub struct Held {
    more: mpsc::Sender<pb::WriteBatchRequest>,
    reply: JoinHandle<Result<Response<pb::WriteBatchResponse>, Status>>,
}

impl Held {
    /// Starts one on `pod` over `channel` that has written the record `key`, which must be of the
    /// partition of `pod`: so the pod runs it when this returns.
    pub async fn start(pod: &Pod, channel: Channel, key: &str) -> Self {
        let db = pod.node.database();
        // The second call finds it.
        let _ = db.create_collection(COLLECTION, Schema::new());
        let collection = db.collection(COLLECTION).unwrap();
        let (more, records) = mpsc::channel(1);
        let record = pb::BatchRecord {
            key: key.to_owned(),
            ..Default::default()
        };
        let first = pb::WriteBatchRequest {
            collection: COLLECTION.to_owned(),
            records: vec![record],
            ..Default::default()
        };
        more.send(first).await.unwrap();
        let mut data = DataClient::new(channel);
        let reply =
            tokio::spawn(async move { data.write_batch(ReceiverStream::new(records)).await });
        while !collection.exists(key) {
            assert!(!reply.is_finished(), "{:?}", reply.await);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Self { more, reply }
    }

    /// Whether the call has no answer yet.
    pub fn runs(&self) -> bool {
        !self.reply.is_finished()
    }

    /// Lets the call end and waits for its answer.
    pub async fn finish(self) {
        drop(self.more);
        let reply = self.reply.await.unwrap().unwrap().into_inner();
        assert_eq!(reply.written, 1, "{reply:?}");
    }

    /// The client gives the call up.
    pub async fn give_up(self) {
        self.reply.abort();
        assert!(self.reply.await.unwrap_err().is_cancelled());
    }
}
