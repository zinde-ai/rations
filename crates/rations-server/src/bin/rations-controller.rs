//! The `rations-controller` binary: parses the flags of [`ControllerConfig`] and runs it until it is
//! done or stopped.

use std::process::ExitCode;

use clap::Parser;
use rations_server::controller::ControllerConfig;

#[tokio::main]
async fn main() -> ExitCode {
    // Before any TLS client is built.
    rations_server::install_crypto_provider();
    let config = ControllerConfig::parse();
    let error = tokio::select! {
        done = config.run() => match done {
            Ok(()) => return ExitCode::SUCCESS,
            Err(e) => e.to_string(),
        },
        // Watching has no other end. A command that is stopped is not done, and its Job must know.
        () = rations_server::shutdown_signal() => match config.command {
            None => return ExitCode::SUCCESS,
            Some(_) => "stopped before it was done".to_owned(),
        },
    };
    eprintln!("rations-controller: {error}");
    ExitCode::FAILURE
}
