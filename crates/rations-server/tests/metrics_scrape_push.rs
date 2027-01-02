//! A pod that is scraped and sends its metrics as well, and one that has no metrics port.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tonic::Code;

mod scraping;

use scraping::{command, free_address, hash, scrape, wait_for, Server, MIB};

const SET: &str = "rations.v1.Rations/HashSet";

/// A collector that keeps the latest body it got.
fn collector() -> (String, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/metrics", listener.local_addr().unwrap());
    let latest = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&latest);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = BufReader::new(stream.unwrap());
            // Ends when the client closes the connection.
            while let Some(body) = body_of_next(&mut stream) {
                *kept.lock().unwrap() = body;
                let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                if stream.get_mut().write_all(reply).is_err() {
                    break;
                }
            }
        }
    });
    (endpoint, latest)
}

fn body_of_next(stream: &mut impl BufRead) -> Option<Vec<u8>> {
    let mut length = 0;
    loop {
        let mut line = String::new();
        if stream.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let line = line.trim_end().to_ascii_lowercase();
        if line.is_empty() {
            break;
        }
        if let Some(number) = line.strip_prefix("content-length:") {
            length = number.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).ok()?;
    Some(body)
}

fn varint(message: &mut &[u8]) -> u64 {
    let mut value = 0;
    for shift in (0..).step_by(7) {
        let (byte, rest) = message.split_first().unwrap();
        *message = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
    }
    value
}

/// The values at `field` of a protobuf message that are messages, texts or numbers of 8 bytes.
fn at(mut message: &[u8], field: u64) -> Vec<&[u8]> {
    let mut found = Vec::new();
    while !message.is_empty() {
        let tag = varint(&mut message);
        let length = match tag & 7 {
            0 => {
                varint(&mut message);
                continue;
            }
            1 => 8,
            2 => varint(&mut message) as usize,
            5 => 4,
            other => panic!("wire type {other}"),
        };
        let (value, rest) = message.split_at(length);
        message = rest;
        if tag >> 3 == field {
            found.push(value);
        }
    }
    found
}

/// The numbers of 8 bytes at `value` of the points of the metric `name`, whose kind has the field
/// `kind`, in an `ExportMetricsServiceRequest`.
fn sent(body: &[u8], name: &str, kind: u64, value: u64) -> Vec<i64> {
    let metrics = at(body, 1)
        .into_iter()
        .flat_map(|resource| at(resource, 2))
        .flat_map(|scope| at(scope, 2));
    metrics
        .filter(|metric| at(metric, 1) == [name.as_bytes()])
        .flat_map(|metric| at(metric, kind))
        .flat_map(|data| at(data, 1))
        .flat_map(|point| at(point, value))
        .map(|bytes| i64::from_le_bytes(bytes.try_into().unwrap()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scrape_and_push_give_the_same_numbers() {
    let address = free_address();
    let (endpoint, latest) = collector();
    // What the server needs for itself is above this guard, so it refuses all new data.
    let mut command = command(MIB);
    command
        .args(["--memory-guard-percent", "1"])
        .args(["--metrics-listen", &address.to_string()])
        .args(["--metrics-otlp-endpoint", &endpoint])
        .args(["--metrics-interval-secs", "1"]);
    let mut server = Server::spawn(command);
    let mut client = server.client().await;
    let mut total = 0;
    for more in [3, 2] {
        for _ in 0..more {
            let refused = client.hash_set(hash("k", true)).await.unwrap_err();
            assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
        }
        total += more;
        wait_for("the calls are measured", || {
            let calls = scrape(address).calls(SET, "RESOURCE_EXHAUSTED");
            (calls == f64::from(total)).then_some(())
        });
        // Scrapes in a row, some of them at once, and sends in between.
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..25 {
                        let found = scrape(address);
                        let refusals = found.value("rations_write_refusals_total");
                        assert_eq!(refusals, f64::from(total));
                        let calls = found.calls(SET, "RESOURCE_EXHAUSTED");
                        assert_eq!(calls, f64::from(total));
                        std::thread::sleep(Duration::from_millis(50));
                    }
                });
            }
        });
        let mut pushed = (Vec::new(), Vec::new());
        let all = (vec![i64::from(total)], vec![i64::from(total)]);
        wait_for("the same numbers at the collector", || {
            let body = latest.lock().unwrap().clone();
            // A sum with a whole number, and the count of a histogram.
            let refusals = sent(&body, "rations.write.refusals", 7, 6);
            let calls = sent(&body, "rpc.server.call.duration", 9, 4);
            if pushed != (refusals.clone(), calls.clone()) {
                pushed = (refusals, calls);
                eprintln!("the collector has {pushed:?}");
            }
            (pushed == all).then_some(())
        });
    }
}

/// The ports that the process listens on.
#[cfg(target_os = "linux")]
fn listening(pid: u32) -> usize {
    let sockets: Vec<String> = std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter_map(|to| {
            let inode = to.to_str()?.strip_prefix("socket:[")?;
            Some(inode.strip_suffix(']')?.to_owned())
        })
        .collect();
    ["tcp", "tcp6"]
        .iter()
        .filter_map(|table| std::fs::read_to_string(format!("/proc/{pid}/net/{table}")).ok())
        .flat_map(|table| {
            let rows = table.lines().skip(1).map(|row| {
                let cells: Vec<&str> = row.split_whitespace().collect();
                // 0A: it listens.
                cells[3] == "0A" && sockets.iter().any(|inode| inode == cells[9])
            });
            rows.collect::<Vec<_>>()
        })
        .filter(|own| *own)
        .count()
}

#[cfg(target_os = "linux")]
#[test]
fn no_port_is_opened_without_an_address() {
    let ports = |change: &dyn Fn(&mut Command)| {
        let mut command = command(1024 * MIB);
        change(&mut command);
        let mut server = Server::spawn(command);
        server.grpc();
        listening(server.child.id())
    };
    let address = free_address().to_string();
    assert_eq!(ports(&|_| ()), 1, "without the flag");
    for (given, expected) in [("", 1), (address.as_str(), 2)] {
        let by_flag = ports(&|c| {
            c.args(["--metrics-listen", given]);
        });
        let by_variable = ports(&|c| {
            c.env("RATIONS_METRICS_LISTEN", given);
        });
        assert_eq!((by_flag, by_variable), (expected, expected), "{given:?}");
    }
}
