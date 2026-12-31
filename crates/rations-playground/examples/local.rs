//! The local playground (`make playground-local`): the web UI over one real in-memory rations server,
//! without Kubernetes and without a cluster.
//!
//! ```sh
//! cargo run -p rations-playground --example local -- 127.0.0.1:8787
//! ```
//!
//! With `RATIONS_PLAYGROUND_RATIONS_ADDR` set it uses that server and starts none. With
//! `RATIONS_DICTIONARY_DIR` set, its own server has the analyzers `japanese` and `korean` too
//! (`scripts/dictionary.sh` downloads the files and prints that directory).

mod support;

use std::sync::Arc;

use rations_playground::{local_app, system_clock, DataService};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listen = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8787".into());
    let backend = support::rations_addr().await?;
    let app = local_app(Arc::new(DataService::new(&backend, system_clock())?));
    let listener = TcpListener::bind(&listen).await?;
    println!("listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
