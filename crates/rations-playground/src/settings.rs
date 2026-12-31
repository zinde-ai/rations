//! Flags and environment variables of the playground.

use std::net::SocketAddr;

use clap::Parser;

/// Settings of the playground, from flags or `RATIONS_PLAYGROUND_*` environment variables.
///
/// The playground has no authentication: run it only in a local cluster.
#[derive(Debug, Clone, Parser)]
#[command(name = "rations-playground", version, about)]
pub struct Settings {
    /// Address the web server listens on.
    #[arg(
        long,
        env = "RATIONS_PLAYGROUND_LISTEN",
        default_value = "0.0.0.0:8080"
    )]
    pub listen: SocketAddr,
    /// Kubernetes namespace of the rations cluster (and of MinIO).
    #[arg(long, env = "RATIONS_PLAYGROUND_NAMESPACE", default_value = "default")]
    pub namespace: String,
    /// Helm release name of the rations chart: the `app.kubernetes.io/instance` label the playground
    /// selects pods with.
    #[arg(long, env = "RATIONS_PLAYGROUND_RELEASE", default_value = "rations")]
    pub release: String,
    /// Address of the rations client Service (`http://host:port`); the data API (T052) sends
    /// its requests there.
    #[arg(
        long,
        env = "RATIONS_PLAYGROUND_RATIONS_ADDR",
        default_value = "http://rations:50051"
    )]
    pub rations_addr: String,
    /// Port every rations pod serves gRPC on (the chart's `port`).
    #[arg(long, env = "RATIONS_PLAYGROUND_POD_PORT", default_value_t = 50051)]
    pub pod_port: u16,
    /// Name of the MinIO Deployment that the S3 outage actions scale.
    #[arg(long, env = "RATIONS_PLAYGROUND_MINIO", default_value = "minio")]
    pub minio: String,
    /// How often the background poller looks at the cluster, in milliseconds.
    #[arg(long, env = "RATIONS_PLAYGROUND_POLL_MS", default_value_t = 1000)]
    pub poll_ms: u64,
    /// How long one `ClusterStatus` call to a pod may take before the pod counts as down,
    /// in milliseconds.
    #[arg(long, env = "RATIONS_PLAYGROUND_POD_TIMEOUT_MS", default_value_t = 800)]
    pub pod_timeout_ms: u64,
}

impl Settings {
    /// The label selector that matches the pods of the rations release.
    pub fn pod_selector(&self) -> String {
        format!(
            "app.kubernetes.io/name=rations,app.kubernetes.io/instance={}",
            self.release
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_selector() {
        let s = Settings::parse_from(["rations-playground"]);
        assert_eq!(s.listen.port(), 8080);
        assert_eq!(s.release, "rations");
        assert_eq!(
            s.pod_selector(),
            "app.kubernetes.io/name=rations,app.kubernetes.io/instance=rations"
        );
        let s = Settings::parse_from([
            "rations-playground",
            "--release=demo",
            "--namespace=lab",
            "--minio=s3",
            "--listen=127.0.0.1:9000",
        ]);
        assert_eq!(s.namespace, "lab");
        assert_eq!(s.minio, "s3");
        assert_eq!(s.listen.port(), 9000);
        assert!(s.pod_selector().ends_with("=demo"));
    }
}
