//! Clients of the metrics port that connect and say nothing, or do not read their answer.

use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

mod scraping;

use scraping::{
    command, free_address, hash, new_dir, request, scrape, write_snapshot, Server, MIB,
};

const SOON: Duration = Duration::from_secs(2);

/// Clients that say nothing, that stop within a request, and that ask on and on and read nothing.
fn silent(address: SocketAddr) -> Vec<TcpStream> {
    let mut all = Vec::new();
    for _ in 0..10 {
        all.push(TcpStream::connect(address).unwrap());
        let mut half = TcpStream::connect(address).unwrap();
        half.write_all(b"GET /metrics HTTP/1.1\r\nHost: p").unwrap();
        all.push(half);
    }
    let many = request("GET", "/metrics").replace("Connection: close\r\n", "");
    let many = many.repeat(100);
    for _ in 0..3 {
        let mut deaf = TcpStream::connect(address).unwrap();
        deaf.set_write_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        // Until both sides are full of answers and the server cannot go on, or hangs up.
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until && deaf.write_all(many.as_bytes()).is_ok() {}
        all.push(deaf);
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_scraper_holds_up_nothing() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    let mut client = server.client().await;
    let held = silent(address);

    for i in 0..5 {
        let since = Instant::now();
        scrape(address);
        assert!(since.elapsed() < SOON, "a scrape: {:?}", since.elapsed());
        let since = Instant::now();
        let set = client.hash_set(hash(&format!("k{i}"), true)).await;
        set.unwrap();
        assert!(since.elapsed() < SOON, "a call: {:?}", since.elapsed());
    }

    drop(client);
    let (status, took) = server.stop();
    assert!(status.success(), "{status}: {:?}", server.log());
    assert!(took < Duration::from_secs(3), "the stop: {took:?}");
    drop(held);
}

/// The same while the snapshot loads: the server gets ready, and its metrics are there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_scraper_does_not_hold_up_the_start() {
    let (address, dir) = (free_address(), new_dir("silent"));
    write_snapshot(&dir, 100_000);
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    command.arg("--snapshot-dir").arg(&dir);
    let mut server = Server::spawn(command);
    server.word_after("loading the snapshot; until then ");
    let held: Vec<_> = (0..10)
        .map(|_| TcpStream::connect(address).unwrap())
        .collect();
    server.word_after("loading the snapshot took ");
    let since = Instant::now();
    server.grpc();
    assert!(since.elapsed() < SOON, "{:?}", since.elapsed());
    scraping::wait_for("the metrics", || {
        let answer = scraping::ask(address, "GET", "/metrics").unwrap();
        (answer.status == 200).then_some(())
    });
    assert!(since.elapsed() < 2 * SOON, "{:?}", since.elapsed());
    drop((held, server));
    std::fs::remove_dir_all(&dir).unwrap();
}
