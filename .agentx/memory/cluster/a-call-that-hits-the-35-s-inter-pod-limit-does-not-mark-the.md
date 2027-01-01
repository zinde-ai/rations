---
title: A call that hits the 35 s inter-pod limit does not mark the pod broken,
  and no other pod is asked in its place
kind: lesson
files:
  - crates/rations-server/src/router.rs
  - crates/rations-server/src/routed.rs
agents:
  - builder
  - reviewer
  - tester
date: 2027-01-01
---
A call whose time is up says nothing about the connection, also when tonic reports it as Cancelled with 'Timeout expired'. So `is_broken` in router.rs leaves it out, and `skipped` returns DEADLINE_EXCEEDED without asking another pod. A connection that fails or breaks does mark the pod as broken. A master that is only slow may still hold its lease and confirm writes, so a replica that answers in its place can miss a confirmed write. That is why a health check (`is_alive`) has to fail before a replica may stand in for a silent master; if it passes, the read waits for the master, or asks it again if the connection broke.
