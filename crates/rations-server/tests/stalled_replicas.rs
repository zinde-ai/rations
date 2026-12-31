//! Replicas that stop reading their full sync must not stop the real server from taking calls.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::{self, Acks};

/// The real server binary, killed when the test ends.
struct Server(Child, String);

impl Server {
    fn start() -> Server {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rations-server"))
            .args(["--listen", "127.0.0.1:0", "--shards", "8"])
            .env("TOKIO_WORKER_THREADS", "4")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server");
        let mut lines = BufReader::new(child.stderr.take().expect("piped")).lines();
        let addr = loop {
            let line = lines.next().expect("the server started").expect("stderr");
            if let Some((_, addr)) = line.split_once("listening on ") {
                break format!("http://{}", addr.trim());
            }
        };
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(drop));
        Server(child, addr)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn record(key: String, bytes: usize) -> pb::BatchRecord {
    pb::BatchRecord {
        key,
        fields: vec![pb::Field {
            name: "note".to_owned(),
            value: vec![b'x'; bytes],
        }],
        ..Default::default()
    }
}

async fn write(address: &str, records: Vec<pb::BatchRecord>) -> u64 {
    let mut data = DataClient::connect(address.to_owned()).await.unwrap();
    let request = pb::WriteBatchRequest {
        collection: "c".to_owned(),
        records,
        acks: Acks::Leader as i32,
    };
    data.write_batch(tokio_stream::iter([request]))
        .await
        .unwrap()
        .into_inner()
        .written
}

/// More full syncs that nobody reads than the server has blocking threads: a stuck or far
/// behind replica is slow, but the master keeps serving writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_that_stop_reading_do_not_stop_writes() {
    const STALLED: usize = 24;
    let server = Server::start();
    let mut admin = AdminClient::connect(server.1.clone()).await.unwrap();
    admin
        .create_collection(pb::CreateCollectionRequest {
            name: "c".to_owned(),
            schema: vec![pb::FieldDef {
                name: "note".to_owned(),
                r#type: pb::FieldType::Text as i32,
            }],
        })
        .await
        .unwrap();
    // More data than the buffers of one stream hold, so each full sync waits for its reader.
    for batch in 0..16 {
        let records = (0..16)
            .map(|i| record(format!("k{batch}-{i}"), 100_000))
            .collect();
        assert_eq!(write(&server.1, records).await, 16);
    }

    let mut stalled = Vec::new();
    for _ in 0..STALLED {
        // Its own connection, as each replica has.
        let mut replication = ReplicationClient::connect(server.1.clone()).await.unwrap();
        let stream = replication
            .stream(pb::ReplicationRequest {
                full_sync: true,
                entries_between_shards: true,
                ..Default::default()
            })
            .await
            .expect("a full sync starts")
            .into_inner();
        stalled.push((replication, stream));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    let after = write(&server.1, vec![record("after".to_owned(), 10)]);
    let written = tokio::time::timeout(Duration::from_secs(20), after)
        .await
        .expect("a write is answered while replicas do not read");
    assert_eq!(written, 1);
    drop(stalled);
}
