//! Reads that waited for an index change on a pod that stopped being the master meanwhile.

#[path = "support/altering.rs"]
mod altering;
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use altering::{ask, runtime, seed, Altering, LIMIT};
use rations::db::{Config, Database};
use rations_server::{
    run_election, ElectionConfig, Holder, Intent, LeaderElector, MemoryElector, Node,
};
use support::{cluster_with, raw::channel};
use tonic::Code;

const LEASE: Duration = Duration::from_secs(1);

async fn until(what: &str, is: impl Fn() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !is() {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn reads_that_waited_on_a_master_that_lost_its_role_give_no_data() {
    runtime(16).block_on(async {
        let elected = |_, _| {
            let db = Database::new(Config {
                log_enabled: true,
                ..Config::default()
            });
            Node::elected(db, "old")
        };
        let pod = cluster_with(1, false, elected).await.remove(0);
        let lease = MemoryElector::new(LEASE);
        let election = tokio::spawn(run_election(
            Arc::clone(&pod.node),
            Arc::clone(&lease) as _,
            Holder::new("old", pod.grpc.to_string()),
            ElectionConfig {
                lease_duration: LEASE,
                renew_interval: Duration::from_millis(50),
                ..ElectionConfig::default()
            },
        ));
        until("the pod leads", || pod.node.is_master()).await;
        let channel = channel(pod.grpc).await;
        seed(&pod, &channel).await;

        let commands = [
            "FT._PARTS goods *",
            "FT._STATS goods *",
            "FT._APARTS goods * GROUPBY 1 @brand",
            "FT._DEF goods",
            "HGET g:1 size",
            "EXISTS g:1",
        ];
        for command in commands {
            let before = ask(&channel, command).await;
            assert!(before.is_ok(), "{command}: {before:?}");
        }
        let altering = Altering::start(&pod, &channel).await;
        let waiting = commands.map(|command| {
            let channel = channel.clone();
            tokio::spawn(async move { ask(&channel, command).await })
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(waiting.iter().all(|read| !read.is_finished()));

        // The pod cannot renew, another one takes the lease, and the pod hears of it.
        lease.cut_off("old");
        let new = Holder::new("new", "127.0.0.1:1");
        let deadline = Instant::now() + LIMIT;
        while lease.terms().last().is_none_or(|(_, name)| name != "new") {
            assert!(Instant::now() < deadline, "the lease never ran out");
            lease.try_lead(&new, Intent::Campaign).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        lease.restore("old");
        until("the pod steps down", || !pod.node.is_master()).await;
        assert!(altering.runs());
        altering.finish().await;

        for (read, command) in waiting.into_iter().zip(commands) {
            let waited = tokio::time::timeout(LIMIT, read).await.unwrap().unwrap();
            let refused = waited.expect_err(command);
            let new = ask(&channel, command).await.expect_err(command);
            assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
            assert_eq!(refused.code(), new.code(), "{command}");
            assert_eq!(refused.message(), new.message(), "{command}");
        }
        election.abort();
    });
}
