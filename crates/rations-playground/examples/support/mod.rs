//! What the examples share: the real in-memory rations server behind their data pages.

use std::sync::Arc;

use rations::db::{Config, Database};
use rations_server::{serve, Node};
use tokio::net::TcpListener;

/// The address of the server that the data pages use: the one `RATIONS_PLAYGROUND_RATIONS_ADDR` names,
/// else a new in-memory one in this process.
pub async fn rations_addr() -> Result<String, Box<dyn std::error::Error>> {
    match std::env::var("RATIONS_PLAYGROUND_RATIONS_ADDR") {
        Ok(addr) => Ok(addr),
        Err(std::env::VarError::NotPresent) => Ok(start_server().await?),
        Err(error) => Err(error.into()),
    }
}

async fn start_server() -> Result<String, std::io::Error> {
    let db = Database::new(Config {
        log_enabled: true,
        // The analyzers `japanese` and `korean` need it, as in the server; without it they are refused.
        dictionary_dir: std::env::var_os("RATIONS_DICTIONARY_DIR").map(Into::into),
        ..Config::default()
    });
    let node = Arc::new(Node::new(db, "local"));
    let backend = TcpListener::bind("127.0.0.1:0").await?;
    let addr = format!("http://{}", backend.local_addr()?);
    tokio::spawn(async move {
        let _ = serve(node, backend, std::future::pending()).await;
    });
    eprintln!("In-memory Rations gRPC server listening on {addr}");
    Ok(addr)
}
