//! A stream that copies slots to another partition names no renewal of its source master.

#[path = "support/lease.rs"]
mod lease;
#[path = "support/lease_stream.rs"]
mod lease_stream;

use std::time::Duration;

use lease::{database, wait_until, Pod, COLLECTION};
use lease_stream::{renew, renewal_of, stream_of, told, Heard};
use rations::schema::Schema;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_message::Message;
use rations_server::{pb, MemoryElector, SLOTS};

const LEASE: Duration = Duration::from_secs(600);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_slots_is_told_no_renewal() {
    let db = database();
    // More than what the stream and the connection hold, so the snapshot waits for its reader.
    let records = db.create_collection(COLLECTION, Schema::new()).unwrap();
    for i in 0..4000 {
        let fields = [("v", [b'v'; 5000].as_slice())];
        records.insert(&format!("k{i}"), &fields).unwrap();
    }
    let mut a = Pod::idle("a", db, MemoryElector::new(LEASE), LEASE, LEASE).await;
    a.elect(LEASE);
    wait_until("a to lead", || a.node.is_master()).await;
    let mut client = ReplicationClient::connect(format!("http://{}", a.addr))
        .await
        .unwrap();
    let request = pb::CopySlotsRequest {
        slots: (0..SLOTS).collect(),
        entries_between_shards: true,
    };
    let mut copy = client.copy_slots(request).await.unwrap().into_inner();

    // Renewals in the middle of the snapshot.
    let first = copy.message().await.unwrap().unwrap();
    assert!(matches!(first.message, Some(Message::SnapshotChunk(_))));
    assert_eq!(told(&first), "");
    for _ in 0..3 {
        renew(&mut a, LEASE).await;
    }
    let mut renewed_during = false;
    loop {
        let message = copy.message().await.unwrap().unwrap();
        assert_eq!(told(&message), "");
        match message.message {
            Some(Message::SnapshotChunk(_)) => renewed_during = true,
            Some(Message::SnapshotEnd(_)) => break,
            _ => {}
        }
    }
    assert!(renewed_during, "the snapshot was one piece");

    // And while the copy only follows the log. A replica is told of the same renewals.
    let copy = Heard::listen(copy);
    let replica = Heard::listen(stream_of(a.addr, &a.node, true).await);
    replica.hears(&renewal_of(&a)).await;
    for i in 0..5 {
        let renewal = renew(&mut a, LEASE).await;
        replica.hears(&renewal).await;
        // A write that arrives after it shows that the copy still runs.
        let key = format!("later{i}");
        a.insert(&key, pb::Acks::Leader).await.unwrap();
        let end = a.node.database().latest_lsn() + 1;
        wait_until("the copy to have the write", || {
            copy.all().iter().any(|(_, message)| {
                matches!(&message.message, Some(Message::Entries(batch)) if batch.next_lsn == end)
            })
        })
        .await;
    }
    assert_eq!(copy.renewals(), Vec::<String>::new());
}
