//! Test support: a master whose renewals end at a moment when its replica may take over.

use std::time::{Duration, Instant};

use crate::lease::{wait_until, Pod};

/// Stops the renewals of `master` right after `replica` has looked at the lease and seen the last of
/// them, and returns when that was. The master goes on answering, so the replica gets its
/// confirmation. `renew` is how often the master renews.
pub async fn goes_quiet(master: &mut Pod, replica: &Pod, renew: Duration) -> Instant {
    loop {
        let before = replica.link.seen();
        wait_until("the replica's next look", || replica.link.seen() != before).await;
        master.end_election().await;
        let (renewal, seen) = replica.link.seen().unwrap();
        // The master saw what it wrote itself. Rarely it has renewed once more meanwhile.
        if master.link.seen().unwrap().0 == renewal {
            return seen;
        }
        master.elect(renew);
    }
}
