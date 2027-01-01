---
title: While a master is away, a replica that caught up may answer all reads,
  but never counts as in sync
kind: decision
files:
  - crates/rations-server/src/replication.rs
  - crates/rations-server/src/election.rs
  - crates/rations-server/src/router.rs
agents: []
date: 2027-01-01
---
Owner decision of 2027-01-01: apps need no change, so searches, aggregations and single-record reads can come from a replica while no master leads, and go back to the master as soon as it leads. The replica is kept apart from in-sync status: is_synced, acknowledgements, the in-sync display and takeover rights do not change, so no confirmed write is put at risk for reads.
