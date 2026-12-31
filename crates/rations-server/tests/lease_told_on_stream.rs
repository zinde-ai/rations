//! A master names each renewal of its lease once on the stream to a replica.

#[path = "support/lease.rs"]
mod lease;
#[path = "support/lease_stream.rs"]
mod lease_stream;

use std::sync::Arc;
use std::time::Duration;

use lease::{database, serve_node, wait_until, Pod, COLLECTION};
use lease_stream::{renew, renewal_of, stream_of, Heard};
use rations::schema::Schema;
use rations_server::pb::replication_message::Message;
use rations_server::{pb, MemoryElector, Node};

const LEASE: Duration = Duration::from_secs(600);
const SOON: Duration = Duration::from_millis(50);
const ROUNDS: usize = 10;
/// Long enough for several looks of the stream and several clock messages.
const QUIET: Duration = Duration::from_millis(500);

/// A master that renews only when the test says so.
async fn master() -> Pod {
    let mut a = Pod::idle("a", database(), MemoryElector::new(LEASE), LEASE, LEASE).await;
    a.elect(LEASE);
    wait_until("a to lead", || a.node.is_master()).await;
    a
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_is_told_once_on_the_stream() {
    let mut a = master().await;
    let heard = Heard::listen(stream_of(a.addr, &a.node, false).await);
    wait_until("the replica to be caught up", || heard.is_caught_up()).await;
    // The stream begins with the current renewal.
    let mut renewals = vec![renewal_of(&a)];
    heard.hears(&renewals[0]).await;

    let mut waits = Vec::new();
    for _ in 0..ROUNDS {
        let renewal = renew(&mut a, LEASE).await;
        let renewed = a.link.seen().unwrap().1;
        waits.push(heard.hears(&renewal).await - renewed);
        renewals.push(renewal);
    }
    tokio::time::sleep(QUIET).await;

    assert_eq!(heard.renewals(), renewals);
    // A busy machine may hold up a few of them.
    let soon = waits.iter().filter(|wait| **wait < SOON).count();
    assert!(soon > ROUNDS / 2, "the renewals were told after {waits:?}");

    let mut clock = 0;
    for (_, message) in heard.all() {
        assert_eq!(message.term, a.node.term(), "{message:?}");
        // 0 is a master of an older version, and a clock never goes back.
        assert_ne!(message.clock_ms, 0, "{message:?}");
        assert!(message.clock_ms >= clock, "{message:?} after {clock}");
        clock = message.clock_ms;
        if !lease_stream::told(&message).is_empty() {
            assert_eq!(message.message, None, "a renewal beside content");
        }
    }
}

/// The replica has no use for a renewal before it has the data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_is_told_after_the_full_sync() {
    let a = master().await;
    let db = a.node.database();
    db.create_collection(COLLECTION, Schema::new()).unwrap();
    for i in 0..20 {
        a.insert(&format!("k{i}"), pb::Acks::Leader).await.unwrap();
    }
    let heard = Heard::listen(stream_of(a.addr, &a.node, true).await);
    heard.hears(&renewal_of(&a)).await;
    tokio::time::sleep(QUIET).await;

    assert_eq!(heard.renewals(), [renewal_of(&a)]);
    let all = heard.all();
    let end = all
        .iter()
        .position(|(_, message)| matches!(message.message, Some(Message::SnapshotEnd(_))))
        .expect("a full sync");
    let named = all
        .iter()
        .position(|(_, message)| !lease_stream::told(message).is_empty());
    assert!(named.unwrap() > end, "named before the snapshot was sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_without_a_lease_tells_no_renewal() {
    let node = Arc::new(Node::new(database(), "fixed"));
    let addr = serve_node(&node).await;
    let heard = Heard::listen(stream_of(addr, &node, false).await);
    wait_until("the replica to be caught up", || heard.is_caught_up()).await;
    let count = heard.all().len();
    wait_until("clock messages", || heard.all().len() >= count + 3).await;
    assert_eq!(heard.renewals(), Vec::<String>::new());
}
