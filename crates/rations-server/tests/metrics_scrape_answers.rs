//! What the metrics port answers when it has no metrics to give, and when the server does not start.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use tonic::transport::Channel;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

mod scraping;

use scraping::{ask, command, free_address, new_dir, scrape, write_snapshot, Server, MIB};

const LOADS: &str = "loading the snapshot; until then ";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_are_unavailable_while_a_snapshot_loads() {
    let (address, dir) = (free_address(), new_dir("loads"));
    write_snapshot(&dir, 100_000);
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    command.arg("--snapshot-dir").arg(&dir);
    let mut server = Server::spawn(command);
    let grpc = server.word_after(LOADS);
    // The start waits up to a second for the end of such a call, so the load is not over too soon.
    let channel = Channel::from_shared(format!("http://{grpc}")).unwrap();
    let mut health = HealthClient::new(channel.connect().await.unwrap());
    let watch = health.watch(HealthCheckRequest::default()).await;
    let mut watch = watch.unwrap().into_inner();
    watch.message().await.unwrap().unwrap();

    // The port is there from the start, so nothing is refused.
    let answer = ask(address, "GET", "/metrics").unwrap();
    let listens = |server: &Server| server.log().iter().any(|l| l.contains("listening on "));
    assert!(!listens(&server), "the load was over before the scrape");
    assert_eq!(answer.status, 503, "{answer:?}");

    // Then 503 until it serves, and never an answer without numbers.
    let deadline = Instant::now() + scraping::LIMIT;
    loop {
        let answer = ask(address, "GET", "/metrics").unwrap();
        if answer.status == 200 {
            break;
        }
        assert_eq!(answer.status, 503, "{answer:?}");
        assert!(Instant::now() < deadline, "no metrics after the load");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(scrape(address).value("rations_partition_leader"), 1.0);
    drop(server);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn only_get_metrics_is_answered() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    server.grpc();
    scrape(address);
    for path in ["/", "/metric", "/metrics/x", "/metricsx", "/health"] {
        let answer = ask(address, "GET", path).unwrap();
        assert_eq!(answer.status, 404, "{path}: {answer:?}");
    }
    for method in ["POST", "PUT", "DELETE", "HEAD"] {
        let answer = ask(address, method, "/metrics").unwrap();
        assert_eq!(answer.status, 405, "{method}: {answer:?}");
    }
    scrape(address);
}

#[test]
fn a_metrics_address_that_cannot_be_used_stops_the_start() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = taken.local_addr().unwrap().to_string();
    let dir = new_dir("taken");
    write_snapshot(&dir, 3);
    for address in [taken.as_str(), "9464", "nowhere", "127.0.0.1:65536"] {
        for by_flag in [true, false] {
            let mut command = command(1024 * MIB);
            command.arg("--snapshot-dir").arg(&dir);
            if by_flag {
                command.args(["--metrics-listen", address]);
            } else {
                command.env("RATIONS_METRICS_LISTEN", address);
            }
            let mut server = Server::spawn(command);
            let status = server.end();
            // The thread may still read the last lines.
            std::thread::sleep(Duration::from_millis(200));
            let said = server.log();
            assert!(!status.success(), "{address}: {said:?}");
            // Clap's words for a flag that there is not.
            let unknown = said.iter().any(|l| l.contains("unexpected argument"));
            assert!(!unknown, "{address}: {said:?}");
            let named = said.iter().any(|l| l.contains("--metrics-listen"));
            assert!(named, "{address}: {said:?}");
            // It is found out before the data is loaded, which may take long.
            let loads = said.iter().any(|l| l.contains(LOADS));
            assert!(!loads, "{address}: {said:?}");
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
