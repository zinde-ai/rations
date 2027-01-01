---
title: An answer from a pod that came after its health check began wins over
  that check, even if the check later times out
kind: decision
files:
  - crates/rations-server/src/router.rs
  - crates/rations-server/tests/answer_beats_health_check.rs
agents:
  - builder
  - reviewer
  - tester
date: 2027-01-01
---
Owner decision of 2027-01-01: a health check result counts only if it is the newest check of that pod, and any answer of the pod that arrived after the check began overrides it, as docs/SPEC.md says any answer is a sign of life. A broken connection must not let a replica stand in for a reachable master, so a pod with no sign of life still counts as gone.
