---
title: A timed-out pod is not a dead pod, so a replica must not stand in for it
  at once
kind: lesson
files:
  - crates/rations-server/src/routed.rs
  - crates/rations-server/src/router.rs
agents:
  - builder
  - reviewer
  - tester
date: 2027-01-01
---
A call that hits the time limit marks the pod as broken (Cancelled with 'Timeout expired' counts), but the master may still hold its lease and confirm writes. If a replica answers in its place, a read can miss a confirmed write. Before a replica stands in for a slow pod, check with a quick call whether that pod is alive and leads, and keep waiting if it does. Test this with a marked-broken master that answers after 1 s while a replica is ready.
