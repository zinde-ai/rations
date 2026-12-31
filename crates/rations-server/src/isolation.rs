//! Term-scoped faults for the local playground. A change of term ends the fault immediately;
//! a deadline also heals a partially applied action if the coordinator goes away.
use crate::{pb, Node};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tonic::{Request, Response, Status};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pause {
    Replication,
    Election,
}

#[derive(Debug, Default)]
pub(crate) struct Isolation(Mutex<Option<(u64, Pause, Instant)>>);

impl Node {
    /// Enables the local playground's isolation control service on this node.
    #[must_use]
    pub fn with_playground_isolation(mut self) -> Self {
        self.isolation = Some(Isolation::default());
        self
    }

    pub(crate) fn paused(&self, term: u64, phase: Pause) -> bool {
        self.isolation.as_ref().is_some_and(|state| {
            state
                .0
                .lock()
                .is_some_and(|(t, p, until)| t == term && p == phase && Instant::now() < until)
        })
    }
}

pub(crate) struct Control(pub Arc<Node>);

impl Control {
    fn pause(&self, target: &pb::IsolationTarget, phase: Pause) -> Result<(), Status> {
        let node = &self.0;
        let cluster = node.cluster.read();
        if target.node != node.name
            || target.term == 0
            || target.term != cluster.term
            || cluster.master != (phase == Pause::Election)
            || cluster.restoring
            || cluster.lease_expired
            || !node.restore_enabled
        {
            return Err(Status::failed_precondition(
                "pod role or term changed, or restore is unavailable",
            ));
        }
        if phase == Pause::Replication && node.applied_lsn() == 0 {
            return Err(Status::failed_precondition(
                "replica has no replicated data",
            ));
        }
        let state = node
            .isolation
            .as_ref()
            .ok_or_else(|| Status::unimplemented("playground isolation disabled"))?;
        *state.0.lock() = Some((
            target.term,
            phase,
            Instant::now() + Duration::from_secs(180),
        ));
        Ok(())
    }
}

#[tonic::async_trait]
impl pb::playground_isolation_server::PlaygroundIsolation for Control {
    async fn prepare_replica(
        &self,
        req: Request<pb::IsolationTarget>,
    ) -> Result<Response<pb::IsolationResult>, Status> {
        let target = req.into_inner();
        self.pause(&target, Pause::Replication)?;
        // Wake an established stream too. The follower drops its session and stops reporting.
        self.0.follow.send_modify(|_| {});
        let wait = async {
            while self.0.is_eligible() {
                if self.0.term() != target.term {
                    return Err(Status::aborted("lease changed during preparation"));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if self.0.term() != target.term || self.0.is_master() {
                return Err(Status::aborted("replica changed roles during preparation"));
            }
            Ok(Response::new(pb::IsolationResult {}))
        };
        tokio::time::timeout(Duration::from_secs(40), wait)
            .await
            .map_err(|_| Status::deadline_exceeded("replica did not lose eligibility"))?
    }

    async fn isolate_master(
        &self,
        req: Request<pb::IsolationTarget>,
    ) -> Result<Response<pb::IsolationResult>, Status> {
        self.pause(req.get_ref(), Pause::Election)?;
        Ok(Response::new(pb::IsolationResult {}))
    }
}
