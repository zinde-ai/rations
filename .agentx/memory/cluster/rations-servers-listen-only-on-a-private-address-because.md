---
title: Rations servers listen only on a private address, because Rations has no
  login or encryption
kind: decision
files:
  - deploy/scaling/run.sh
  - deploy/scaling/measure.py
  - docs/BENCHMARKS.md
agents:
  - security-reviewer
  - builder
  - docs-writer
date: 2027-01-01
---
The scaling test makes each rations-server listen only on SERVER_ADDR, and the docs tell users to run it on a private network. Rations has no login and no encryption, so do not make it listen on all interfaces or on a public address in benchmark scripts or docs.
