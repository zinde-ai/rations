---
title: Do not wait for rayon pool work from a thread that a pool worker may be
  waiting on
kind: lesson
files:
  - crates/rations/src/collection.rs
  - crates/rations/src/db/load.rs
agents:
  - planner
  - builder
  - reviewer
  - tester
date: 2027-01-02
---
Database::open runs loading threads that call Collection::restore_batch, which runs into_par_iter on the global rayon pool. If every pool thread is inside Database::open, the nested work never runs, so the open hangs. Load the shards on the loading thread itself, or test opens from inside rayon::scope with a pool of 1 thread.
