//! More clients on the metrics port than it holds at once.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rations_server::pb::rations_client::RationsClient;

mod scraping;

use scraping::{ask, command, free_address, hash, request, scrape, Scraped, Server, MIB};

/// How many connections the port holds at once.
const PLACES: usize = 32;
const SOON: Duration = Duration::from_secs(2);
const PAUSE: Duration = Duration::from_millis(20);

fn connect(address: SocketAddr, count: usize) -> Vec<TcpStream> {
    let connect = |_| TcpStream::connect(address).unwrap();
    (0..count).map(connect).collect()
}

/// Whether the server has not ended this connection. No client here may get an answer.
fn is_open(mut client: &TcpStream) -> bool {
    client.set_nonblocking(true).unwrap();
    let mut answer = [0; 64];
    match client.read(&mut answer) {
        Ok(0) => false,
        Ok(n) => panic!("an answer: {:?}", String::from_utf8_lossy(&answer[..n])),
        Err(e) => match e.kind() {
            ErrorKind::WouldBlock => true,
            ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted | ErrorKind::BrokenPipe => {
                false
            }
            _ => panic!("{e}"),
        },
    }
}

fn open(clients: &[TcpStream]) -> usize {
    clients.iter().filter(|client| is_open(client)).count()
}

/// Takes every place of the port with clients that send nothing or stop within a request, and checks
/// that one more is closed without an answer, although it asks for the metrics.
fn fill(address: SocketAddr) -> Vec<TcpStream> {
    let mut held = connect(address, PLACES);
    for half in held.iter_mut().step_by(2) {
        half.write_all(b"GET /metrics HTTP/1.1\r\nHost: p").unwrap();
    }
    let since = Instant::now();
    let mut further = TcpStream::connect(address).unwrap();
    // The server may have closed it already.
    let _ = further.write_all(request("GET", "/metrics").as_bytes());
    while is_open(&further) {
        assert!(since.elapsed() < SOON, "a further connection stays open");
        std::thread::sleep(PAUSE);
    }
    assert_eq!(open(&held), PLACES, "the port holds fewer than it should");
    held
}

/// Asks until the metrics are there, at the latest `limit` after `since`.
fn metrics_within(address: SocketAddr, since: Instant, limit: Duration) {
    loop {
        let answer = ask(address, "GET", "/metrics");
        let took = since.elapsed();
        assert!(took < limit, "after {took:?}: {answer:?}");
        if let Ok(answer) = answer {
            assert_eq!(answer.status, 200, "{answer:?}");
            let found = Scraped::parse(&answer.body);
            assert_eq!(found.value("rations_partition_leader"), 1.0);
            return;
        }
        std::thread::sleep(PAUSE);
    }
}

/// `command` as a process that may have only `files` files open. The shell becomes the server, so the
/// limit holds for nothing else.
fn with_open_files(files: u32, command: &Command) -> Command {
    let mut limited = Command::new("sh");
    limited
        .arg("-c")
        .arg(format!("ulimit -n {files} && exec \"$0\" \"$@\""))
        .arg(command.get_program())
        .args(command.get_args())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (name, value) in command.get_envs() {
        match value {
            Some(value) => limited.env(name, value),
            None => limited.env_remove(name),
        };
    }
    limited
}

#[test]
fn no_more_than_32_connections_stay_open() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    server.grpc();

    let clients = connect(address, 100);
    let since = Instant::now();
    loop {
        let open = open(&clients);
        if open <= PLACES {
            break;
        }
        assert!(since.elapsed() < SOON, "{open} connections are still open");
        std::thread::sleep(PAUSE);
    }
    // Those that have a place keep it.
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(open(&clients), PLACES);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_scrapers_leave_open_files_for_calls() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(with_open_files(256, &command));
    let uri = format!("http://{}", server.grpc());
    let call = async |key: &str| {
        let call = async {
            let mut client = RationsClient::connect(uri.clone()).await.unwrap();
            client.hash_set(hash(key, true)).await.unwrap();
        };
        tokio::time::timeout(SOON, call).await
    };
    // So many files are enough for the server itself.
    call("before").await.expect("a call before the scrapers");
    scrape(address);

    // Each in a task of its own: without free files the server takes no more of them, and a client that
    // waits for its turn must not hold up the calls until the first ones are ended after 10 s.
    let mut connecting = tokio::task::JoinSet::new();
    for _ in 0..400 {
        connecting.spawn(tokio::net::TcpStream::connect(address));
    }
    let mut held = Vec::new();
    let all = async {
        while let Some(client) = connecting.join_next().await {
            held.push(client.unwrap().unwrap());
        }
    };
    let _ = tokio::time::timeout(SOON, all).await;
    // So many that they would use up the files.
    assert!(held.len() > 256, "only {} have connected", held.len());
    for i in 0..3 {
        let answered = call(&format!("k{i}")).await;
        assert!(answered.is_ok(), "call {i} on a new connection took 2 s");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    drop(held);
}

#[test]
fn the_metrics_are_back_when_the_others_have_ended() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    server.grpc();

    // The clients hang up.
    let held = fill(address);
    let since = Instant::now();
    drop(held);
    metrics_within(address, since, SOON);

    // By now every place is free again, which the next `fill` needs.
    std::thread::sleep(SOON.saturating_sub(since.elapsed()));

    // The clients stay, and the server ends them.
    let since = Instant::now();
    let held = fill(address);
    metrics_within(address, since, Duration::from_secs(15));
    drop(held);
}
