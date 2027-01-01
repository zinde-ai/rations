---
title: A call that hits the 35 s inter-pod limit still marks the pod broken, so
  a replica may stand in for it
kind: lesson
files:
  - crates/rations-server/src/routed.rs
agents:
  - builder
  - reviewer
  - tester
date: 2027-01-01
---
Only calls that end on the inter-pod limit or a connection failure count as a broken pod. The master may still hold its lease and confirm writes, so before a replica stands in, check with a quick call whether that pod is alive and leads, and keep waiting if it does. A query time limit is not in this group (see the decision on query limits).
