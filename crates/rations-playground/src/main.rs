//! The `rations-playground` binary: parses flags and environment, connects to Kubernetes
//! and serves the JSON API until Ctrl-C. No authentication: local clusters only.

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use rations_playground::{
    app, system_clock, DataService, GrpcStatus, KubeCluster, Playground, Settings,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Before the Kubernetes client builds its TLS stack (see `install_crypto_provider`).
    rations_server::install_crypto_provider();
    let settings = Settings::parse();
    let client = kube::Client::try_default().await?;
    let kube = KubeCluster::new(client, &settings.namespace, &settings.pod_selector());
    let status = GrpcStatus::new(
        settings.pod_port,
        Duration::from_millis(settings.pod_timeout_ms),
    );
    let listen = settings.listen;
    let data_service = Arc::new(DataService::new(&settings.rations_addr, system_clock())?);
    let playground = Arc::new(Playground::new(
        settings,
        Arc::new(kube),
        Arc::new(status),
        system_clock(),
        Duration::from_millis(500),
    ));
    let poller = Arc::clone(&playground);
    tokio::spawn(async move { poller.poll_forever().await });
    let listener = tokio::net::TcpListener::bind(listen).await?;
    eprintln!("rations-playground listening on {listen} (no authentication: local clusters only)");
    axum::serve(listener, app(playground, data_service))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
