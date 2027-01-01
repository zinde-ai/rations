---
title: Benchmarks run Rations alone, with no Redis comparison
kind: decision
files:
  - docs/BENCHMARKS.md
  - deploy/scaling/run.sh
agents:
  - planner
  - builder
  - docs-writer
date: 2027-01-01
---
The owner decided that benchmark work measures Rations by itself. Do not add a Redis or other-product comparison to benchmarks, the scaling test, or their docs. The reason was not given in the spec.
