---
title: A health check counts only if it is the newest check of that pod, and a
  broken connection must not let a replica stand in for a reachable master
kind: decision
files:
  - crates/rations-server/src/router.rs
agents:
  - builder
  - tester
  - reviewer
date: 2027-01-01
---
Owner decision of 2027-01-01: a result of a health check counts only if it is the newest check of that pod in this round, so an older good or bad result is ignored. If a really broken connection makes the second check fail on the same dying connection, a replica must not answer for a master that can be reached, and a pod with no sign of life must still count as gone. Reads keep the same time limits as before.
