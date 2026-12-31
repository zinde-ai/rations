//! [`StatusSource`] over gRPC: `Admin.ClusterStatus` on one pod.

use std::time::Duration;

use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::{ClusterStatusRequest, PartitionStatus};
use rations_server::router::FORWARDED;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;

use crate::ports::{PortError, StatusSource};

/// Calls the pods directly, by IP.
#[derive(Debug, Clone)]
pub struct GrpcStatus {
    port: u16,
    timeout: Duration,
}

impl GrpcStatus {
    fn endpoint(&self, ip: &str) -> Result<Endpoint, PortError> {
        let host = if ip.contains(':') {
            format!("[{ip}]")
        } else {
            ip.to_owned()
        };
        let endpoint = Endpoint::from_shared(format!("http://{host}:{}", self.port))
            .map_err(|e| PortError(e.to_string()))?
            .connect_timeout(self.timeout);
        Ok(endpoint)
    }

    /// Calls pods on `port`, giving up after `timeout`.
    pub fn new(port: u16, timeout: Duration) -> Self {
        Self { port, timeout }
    }
}

#[tonic::async_trait]
impl StatusSource for GrpcStatus {
    async fn isolate(
        &self,
        ip: &str,
        node: &str,
        term: u64,
        master: bool,
    ) -> Result<(), PortError> {
        use rations_server::pb::{
            playground_isolation_client::PlaygroundIsolationClient, IsolationTarget,
        };
        let channel = self
            .endpoint(ip)?
            .timeout(Duration::from_secs(45))
            .connect()
            .await
            .map_err(|e| PortError(e.to_string()))?;
        let mut client = PlaygroundIsolationClient::new(channel);
        let target = IsolationTarget {
            node: node.to_owned(),
            term,
        };
        let result = if master {
            client.isolate_master(target).await
        } else {
            client.prepare_replica(target).await
        };
        result
            .map(|_| ())
            .map_err(|e| PortError(format!("{node}: {}", e.message())))
    }

    async fn status(&self, ip: &str) -> Result<PartitionStatus, PortError> {
        let endpoint = self.endpoint(ip)?.timeout(self.timeout);
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| PortError(format!("cannot connect: {e}")))?;
        let mut request = tonic::Request::new(ClusterStatusRequest { master_only: false });
        // The marker of a forwarded call: the pod answers with its own partition only,
        // instead of asking every partition's master.
        request
            .metadata_mut()
            .insert(FORWARDED, MetadataValue::from_static("1"));
        let reply = AdminClient::new(channel)
            .cluster_status(request)
            .await
            .map_err(|e| PortError(format!("{}: {}", e.code(), e.message())))?
            .into_inner();
        reply
            .partitions
            .into_iter()
            .next()
            .ok_or_else(|| PortError("the pod reported no partition".into()))
    }
}
