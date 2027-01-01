---
title: A query that passes its timeout_ms or the client's deadline is not a
  broken partition
kind: decision
files:
  - crates/rations-server/src/query_limit.rs
  - crates/rations-server/src/routed.rs
  - crates/rations-client/src/error.rs
agents:
  - builder
  - reviewer
  - tester
date: 2027-01-01
---
The server answers DEADLINE_EXCEEDED for that partition, and the pod is not marked broken. No replica or other pod is asked in its place, and the next query is answered as usual. Reason: a time limit is a slow query, not an unreachable pod, and a marked pod would make replicas take over reads for no cause.
