# Benchmarks

Rations is benchmarked on its own; there is no comparison with other engines. Every number here
comes from the command next to it, on the machine named, and is **indicative only**: unless another machine is named, the runs were on a
shared 4-vCPU cloud VM where the server and the client share the CPUs. Re-run on your hardware before
you rely on one, and write the machine and command next to any number you add.

## Benchmarks in the repository

| Command | Measures | Knobs |
|---|---|---|
| `make bench` (`cargo bench -p rations --bench engine`) | The library engine: `hash_set` with the index kept, from one thread and from four, searches, aggregations (criterion; reports in `target/criterion`) | `RATIONS_BENCH_SIZES=1000,5000` |
| `make bench-grpc` | The same shapes, 1,000 hashes set in one call, and one aggregation read by a cursor, through the typed gRPC calls on one pod and on a cluster, Rust client on loopback | `RATIONS_BENCH_SIZE`, `_SECS`, `_CLIENTS`, `_PARTITIONS=1,3,6`; `_METRICS=1` turns the metrics on |
| `make scaling-test` | Calls per second as Rations gets more cores and more partitions, with the server and the clients on machines of their own | `SERVER`, `CLIENTS`, `SERVER_ADDR`, `CORES`, `PARTITIONS` and more, see "Scaling over cores and partitions" |
| `cargo bench -p rations --bench queries` | Insert, bulk load, loading a snapshot file, filters, numeric ranges, sort, deep pages, grouping, read+write mix, look-ups by key, tag patterns at 100 K and 1 M records | `RATIONS_BENCH_10M=1` adds 10 M; `RATIONS_BENCH_SIZES` |
| `cargo bench -p rations --bench memory` | Live heap per record after a bulk load, and the time and peak of loading a snapshot, from a file and from bytes in memory (counting allocator) | as `queries` |
| `cargo bench -p rations --bench words` | Memory per record of a `text` field matched by words, against a plain field | |
| `cargo bench -p rations --bench snapshot_load` | How a snapshot affects concurrent writes and searches | `RATIONS_BENCH_RECORDS`, `RATIONS_BENCH_SECS` |
| `cargo bench -p rations --bench open_snapshot` | How long a start takes to load a snapshot file: a quiet one, and one written while writes came in | `RATIONS_BENCH_RECORDS` (default 1,000,000) |
| `cargo bench -p rations-server --bench acks` | Write throughput of `NONE`, `LEADER`, `ALL` (one master, two replicas on loopback) | `RATIONS_BENCH_SECS`, `_CLIENTS` |
| `cargo bench -p rations-server --bench restore` | Time to rebuild a partition from the object store (network left out) | `RATIONS_BENCH_RECORDS`, `_TAIL` |
| `cargo bench -p rations-server --bench free_memory` | Giving back the memory of deleted records: the time for a shard, the longest write and read meanwhile, live heap before, at its peak and after | `RATIONS_BENCH_MIB`, `RATIONS_BENCH_SHARDS`, `RATIONS_BENCH_WRITERS` |
| `make soak-measure` | How long calls take before, during and after a partition is split | `RATIONS_SOAK_RECORDS`, `RATIONS_SOAK_CALM_SECS` |
| `make failover-test` | How long writes and reads fail when the master is killed or deleted, or its node drained or frozen, on a `kind` cluster of its own | `RUNS`, `RECORDS` |
| `deploy/e2e/run.sh` (`make e2e`) | Failover and full-loss restore on a `kind` cluster with MinIO | `RECORDS`, `TAIL_RECORDS` |

Do not run cargo while a benchmark runs on a small machine: the builds take its CPUs.

## Library engine

`RATIONS_BENCH_SIZES=100,1000,10000,100000 cargo bench -p rations --bench engine -- --measurement-time 2`, run
2026-12-25 on a 4-vCPU cloud VM (Intel Xeon, 2.10 GHz). One index (`title` text, `cat` tag with 8 values,
`price` numeric and sortable) over `item:` hashes; `hash_set` rewrites an existing hash with the index kept;
each search returns its first page of 10; aggregations group all hashes. Each value is the range of
criterion's middle estimate over two runs.

| Shape | 100 hashes | 1,000 hashes | 10,000 hashes | 100,000 hashes |
|---|---:|---:|---:|---:|
| `hash_set`, index maintained | 1.9 to 2.1 µs | 1.7 to 2.1 µs | 2.1 to 2.9 µs | 2.2 to 2.5 µs |
| Search `@cat:{shoes}` | 0.10 to 0.11 ms | 0.17 to 0.20 ms | 0.19 ms | 0.36 to 0.45 ms |
| Search word `red` | 0.15 to 0.16 ms | 0.34 ms | 1.7 to 1.8 ms | 14.3 to 18.4 ms |
| Search `@price:[100 400]` sorted by price | 0.10 to 0.11 ms | 0.11 to 0.13 ms | 0.51 to 0.53 ms | 7.4 to 9.1 ms |
| Aggregate group by `cat`, count + sum, sorted | 0.11 ms | 0.15 to 0.16 ms | 0.39 to 0.58 ms | 3.7 to 4.0 ms |
| Aggregate group by `cat`, avg, apply, filter | 0.11 ms | 0.14 to 0.16 ms | 0.45 to 0.56 ms | 3.8 to 4.5 ms |

The same runs, in turn with these, before searches left out scoring, sorting and index look-ups they do not need:

| Shape | 100 hashes | 1,000 hashes | 10,000 hashes | 100,000 hashes |
|---|---:|---:|---:|---:|
| `hash_set`, index maintained | 2.0 to 2.2 µs | 1.5 to 1.7 µs | 2.0 to 2.1 µs | 2.0 to 2.2 µs |
| Search `@cat:{shoes}` | 0.23 to 0.24 ms | 0.37 to 0.41 ms | 1.4 to 1.6 ms | 11.4 to 13.1 ms |
| Search word `red` | 0.21 to 0.26 ms | 0.40 to 0.44 ms | 1.6 to 2.0 ms | 16.1 to 19.2 ms |
| Search `@price:[100 400]` sorted by price | 0.20 to 0.22 ms | 0.18 to 0.23 ms | 0.56 to 0.60 ms | 7.8 to 8.1 ms |
| Aggregate group by `cat`, count + sum, sorted | 0.20 to 0.22 ms | 0.23 to 0.25 ms | 0.49 to 0.52 ms | 4.0 to 4.2 ms |
| Aggregate group by `cat`, avg, apply, filter | 0.21 to 0.23 ms | 0.23 to 0.28 ms | 0.51 to 0.53 ms | 4.2 to 4.5 ms |

- **A search by tag is about 30 times faster at 100,000 hashes**, and 8 times at 10,000.
- **With 100 hashes searches and aggregations take about half the time**; the word search takes about a third less.
- At 100,000 hashes the word search, the sorted range and the aggregations differ by no more than two runs of the
  same code do.
- `hash_set` costs the same. Its times above vary more than they differ; six more runs of each at 10,000 hashes, in
  turn on the then idle machine, gave 1.62 to 1.80 µs before and 1.61 to 1.70 µs after.

### Word search with the counts in the index

The same bench on a 4-vCPU cloud VM (Intel Xeon, 2.30 GHz), run 2026-12-26 with nothing else running, in turn before and
after the index kept the word counts of each value. Compare the two rows of a shape with each other only: the tables
above are from another machine and from before this change. Each value is the range of criterion's middle estimate over
two runs, over three at 100,000 hashes.

| Shape | 100 hashes | 1,000 hashes | 10,000 hashes | 100,000 hashes |
|---|---:|---:|---:|---:|
| Search word `red`, before | 0.10 to 0.11 ms | 0.23 to 0.25 ms | 0.85 to 0.92 ms | 7.7 to 9.8 ms |
| Search word `red` | 0.08 to 0.09 ms | 0.14 ms | 0.21 to 0.22 ms | 0.80 to 1.04 ms |
| `hash_set`, index maintained, before | | | | 1.7 to 1.8 µs |
| `hash_set`, index maintained | | | | 1.7 to 1.8 µs |

**A word search is about 10 times faster at 100,000 hashes**, and 4 times at 10,000: it no longer analyzes the text of
every match. What it costs in memory is under "Memory per record".

### Deep pages

`cargo bench -p rations --bench queries -- deep_page/`, run 2026-12-23 on a cloud VM (4 vCPU Intel Xeon,
2.10 GHz, 15 GB) with nothing else running, 10 samples of at least 2 s in all; the time is criterion's middle
estimate. A page of 10 records of a query on the engine core, sorted by a numeric field: the first page, and
the page after 10,000 records, reached with an offset and with the place of the last record before it, which
is what a page token holds. Making, sending and reading the token is not included.

| Page | 100,000 records | 1,000,000 records |
|---|---:|---:|
| First | 0.09 ms | 0.13 ms |
| After 10,000 records, with an offset | 25.6 ms | 51.5 ms |
| After 10,000 records, with a token | 0.10 ms | 0.13 ms |

A page after a token costs about as much as the first one. With an offset every shard supplies up
to 10,010 records: its own best ones, as many as the offset and the page together. Two runs differed by up
to 30 % on the times below 1 ms.

### Hash writes from four threads

`cargo bench -p rations --bench engine -- _4_threads`, run 2026-12-26 on a 4-vCPU cloud VM, the two builds in turn.
Four threads call `hash_set` on different keys of one index. "One mutex" is the code as it is: every call that changes
the fields of a hash holds the same mutex. "256 mutexes" is a trial that was **not kept**, where the key picks the mutex.
Hashes per second of all four threads, criterion's middle estimates over four runs:

| Shape | one mutex | 256 mutexes |
|---|---:|---:|
| 10,000 hashes, log off | 89,000 to 97,000 | 488,000 to 539,000 |
| 100,000 hashes, log off | 80,000 to 90,000 | 469,000 to 496,000 |
| 10,000 hashes, log on | 62,000 to 71,000 | 310,000 to 350,000 |
| 100,000 hashes, log on | 66,000 to 68,000 | 297,000 to 324,000 |

- **With the log off, four threads write about a sixth of what one thread does** (about 550,000 per second), as they wait for the mutex.
- With 256 mutexes they write about 4.5 to 6 times as many, which is still no more than one thread alone.
- The trial was dropped by the limit set before it, at most 3% more time for one thread. The medians of 20 runs were
  1.74 µs and 1.79 µs at 10,000 hashes (+3.2%), 1.88 µs and 1.96 µs at 100,000 (+4.2%).
- That limit is finer than this bench can tell. In 18 further runs of each, a copy of the "one mutex" program differed
  from the program itself by 2.4% and 2.5%, and the trial took 0.4% and 3.1% less time than it.
- A second measurement, with its rule written down first: 24 rounds of the program, a copy of it and the trial. The
  trial took 0.2% and 2.6% more time than the mean of the two, within the limit, but the copy differed from the program
  by 3.5% and 1.3%, and the rule asked for at most 1% to count the result. So the trial stays out.

## Over gRPC

Run 2026-12-23 with `make bench-grpc` on a 4-vCPU cloud VM (Intel Xeon, 2.30 GHz), 10,000 hashes, 2 s per
measure, through the typed calls `HashSet`, `Search`, `Aggregate`, `AggregateCursor` and `CursorRead`. The
pods run in the benchmark's process. The median and p99 are of one call at a time from one client; calls/s
is from 8 clients at once. With 3 partitions the client spreads its calls over the three pods and each pod
forwards what another pod owns. The library median is from a run of 2026-12-21. Both are from before the change
that the table above shows, so compare them with each other only.

| Shape | library median | 1 pod: median | p99 | calls/s | 3 partitions: median | p99 | calls/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Set a hash, index maintained | 1.9 µs | 0.21 ms | 0.35 ms | 19,014 | 0.40 ms | 0.62 ms | 13,268 |
| Search `@cat:{shoes}` | 1.14 ms | 1.98 ms | 2.61 ms | 1,120 | 2.62 ms | 3.64 ms | 857 |
| Search word `red` | 1.63 ms | 2.28 ms | 2.98 ms | 886 | 2.58 ms | 3.73 ms | 776 |
| Search `@price:[100 400]` sorted | 0.58 ms | 1.24 ms | 2.29 ms | 2,322 | 1.20 ms | 1.75 ms | 2,438 |
| Aggregate by `cat`, count + sum, sorted | 0.53 ms | 1.35 ms | 2.51 ms | 2,471 | 1.38 ms | 2.29 ms | 1,989 |
| Aggregate by `cat`, avg, apply, filter | 0.45 ms | 1.06 ms | 1.68 ms | 2,585 | 1.11 ms | 1.53 ms | 2,067 |
| Aggregate by `cat`, count + sum, sorted, by cursor | not measured | 1.52 ms | 1.99 ms | 2,540 | 1.57 ms | 2.45 ms | 1,425 |

The cursor row opens the cursor and reads it to its end (8 rows, 5 per batch), which takes two gRPC calls.

A write costs about 0.2 ms over the call (the library does it in 2 µs): that is the gRPC round trip and
routing. A read costs 0.6 to 0.9 ms more than the library on one pod. The searches' calls/s are CPU-bound
(8 clients share 4 CPUs with the server), so they say more about the machine than about the server. The
3-partition numbers include forwarding between pods on one host. Whether a client that sends each key
straight to its owning partition would pay off is the open question in `DECISIONS.md` ("not topology-aware").

### Calls at once

Run 2026-12-27 on a 4-vCPU cloud VM, one partition, one pod with no limit of calls, 64 connections:

```sh
RATIONS_BENCH_PARTITIONS=1 RATIONS_BENCH_CONNECTIONS=64 RATIONS_BENCH_CLIENTS=64,512,1024,2048,4096,8192 make bench-grpc
```

Calls/s, the middle of three runs, with that many calls at once. The clients share the CPUs with the pod.

| Shape | 64 | 512 | 1,024 | 2,048 | 4,096 | 8,192 |
|---|---:|---:|---:|---:|---:|---:|
| Set a hash, index maintained | 40,901 | 57,709 | 60,393 | 59,940 | 58,244 | 56,391 |
| Set 1,000 hashes in one call, index maintained | 305 | 310 | 297 | 315 | 312 | 302 |
| Search `@cat:{shoes}` | 7,136 | 7,348 | 7,001 | 7,072 | 6,564 | 6,878 |
| Search word `red` | 4,501 | 4,872 | 6,176 | 6,161 | 6,279 | 6,271 |
| Search `@price:[100 400]` sorted by price | 2,601 | 2,844 | 2,908 | 2,919 | 2,894 | 2,940 |
| Aggregate by `cat`, count + sum, sorted | 3,537 | 3,872 | 4,095 | 4,231 | 4,008 | 4,060 |
| Aggregate by `cat`, avg, apply, filter | 3,298 | 3,883 | 4,105 | 4,224 | 4,147 | 3,900 |

### Scaling over cores and partitions

`make scaling-test` measures how many calls per second Rations answers as it gets more cores and more partitions. It needs
one server machine and one or more client machines. **The tables below are not measured yet**, so whether Rations scales
with cores and partitions is still open. With two clients on machines of their own:

```sh
SERVER=server CLIENTS=client-a,client-b SERVER_ADDR=10.0.0.1 make scaling-test
```

It copies its programs to the machines over SSH, prints both tables and what the machines are, and removes what it
started and copied. It does not change this document. This tries it on one PC, where server and clients share the CPUs, so
its rates do not belong in the tables:

```sh
SERVER=local CLIENTS=local,local CORES=1,2 PARTITIONS=1,2 CORES_PER_PARTITION=1 make scaling-test
```

| Calls per second | 1 core | 2 cores | 4 cores | 8 cores | 16 cores |
|---|---:|---:|---:|---:|---:|
| Set a hash, index maintained | not measured | not measured | not measured | not measured | not measured |
| Search `@cat:{shoes}` | not measured | not measured | not measured | not measured | not measured |
| Aggregate by `cat`, count + sum, sorted | not measured | not measured | not measured | not measured | not measured |

| Calls per second, 2 cores for each partition | 1 partition | 2 partitions | 4 partitions | 8 partitions |
|---|---:|---:|---:|---:|
| Set a hash, index maintained | not measured | not measured | not measured | not measured |
| Search `@cat:{shoes}` | not measured | not measured | not measured | not measured |
| Aggregate by `cat`, count + sum, sorted | not measured | not measured | not measured | not measured |

How it measures:

- The first table has one partition with more and more cores. The second has more and more partitions on the same
  server. All steps have the same number of records, and a step that is in both tables is measured once.
- Each partition is one `rations-server` process that `taskset` holds to its own cores, without Kubernetes. The servers
  know each other by `--partition-peers`. Everything else is the default: one master, no replica, no snapshots. Replicas
  on the same machine would take cores away.
- A core is a physical core, and only one of its hardware threads is used. In the step with 16 cores on a server that has
  16, the system and the network share those cores with Rations.
- The calls are three shapes of `make bench-grpc`, made with the Rust client without retries. The clients spread them over
  all partitions.
- The calls under way at once grow with the cores, and the clients share them evenly. Each client has a connection to every
  partition for each 8 of its calls, so no call waits for a place on one.
- A rate is the sum of the calls of all clients that ended in one window of time, divided by its length. The clients start
  together once all are connected, and the window opens 0.5 s later. They go on calling until the windows of all are
  closed. The tables show the median of the runs.
- A call that fails, or finds another number of results than there are, ends the measurement without a table.
- Before it starts anything, the command refuses to run if another program on the server already listens on one of
  its ports.
- A rate has a `*` if a client machine was above 80 % busy in one of its runs: then the client may be the limit. Add
  client machines and measure again.

What the machines need:

- Linux on the processor type of the PC that runs the command, as new as Debian 12 or Ubuntu 24.04, with `lscpu`, and on
  the server `taskset`. Nothing is installed on them.
- A server with as many physical cores as the largest step: 16 with the defaults. A virtual CPU of a rented machine is
  often only half a core; `lscpu` shows the threads of each core.
- SSH without a password, by the settings and keys of the user. The host keys must be known already.
- **A private network** between them. Rations has no login and no encryption, and the servers listen on `SERVER_ADDR`.
- On the PC that runs the command: python3, ssh and docker, which builds the programs on Debian 12. If every machine is
  `local`, cargo builds them, and neither ssh nor docker is needed.

| Setting | Meaning | Default |
|---|---|---|
| `SERVER` | SSH name of the server, or `local` for this PC | required |
| `CLIENTS` | SSH names of the clients with commas, or `local` | required |
| `SERVER_ADDR` | Private IP address of the server, which the clients call | `127.0.0.1` with `SERVER=local`, else required |
| `CORES` | Cores of each step with one partition | `1,2,4,8,16` |
| `PARTITIONS` | Partitions of each step of the second table | `1,2,4,8` |
| `CORES_PER_PARTITION` | Cores of each partition in the second table | `2` |
| `RECORDS` | Records in all partitions together | `100000` |
| `SECS` | Length of a window in seconds | `10` |
| `RUNS` | Windows for each rate | `3` |
| `CALLS_PER_CORE` | Calls under way at once for each core of the server | `32` |
| `PORT` | Port of the first partition; each further one has the next | `50051` |
| `BIN_DIR` | Folder with the programs `rations-server` and `scaling`, instead of building them | none |

### What metrics cost

Run 2026-12-25 on a 4-vCPU cloud VM with `RATIONS_BENCH_METRICS=0` and `=1` in turn, three times each, one pod,
`RATIONS_BENCH_SECS=5`. With metrics every client call is recorded in a histogram, and an exporter that throws the
numbers away gets all of them every second (a pod sends them every 15 s). "Set a hash, index maintained":

| Metrics | median, each run | p99, each run | calls/s, each run |
|---|---|---|---|
| Off | 0.19, 0.20, 0.19 ms | 0.32, 0.32, 0.30 ms | 26,765, 23,192, 23,656 |
| On | 0.20, 0.19, 0.20 ms | 0.35, 0.33, 0.30 ms | 23,583, 25,003, 26,728 |

The runs of one kind differ by up to 15% in calls/s, more than the two kinds differ from each other, so a cost below
that does not show here.

## Memory per record

`cargo bench -p rations --bench memory`, run 2026-12-27 on a 4-vCPU cloud VM: live heap after a bulk load divided by
the records, 1 M records. "Before" is the same bench on the same machine with the expiry times in a hash map and lists
that doubled.

| Data | bytes / record | before | raw input bytes / record |
|---|---:|---:|---:|
| 2 fields unique per record, other text values nearly all distinct | 671 | 655 | 71 |
| 2 unique fields, 100 values in the other text fields | 450 | 443 | 71 |
| no unique field, 100 values per field | 193 | 189 | 66 |
| no unique field, 5 values per field | 176 | 171 | 64 |

Value sharing is what saves memory: repeated values cost a reference, not a copy. A record with no
unique field costs about 175 to 195 bytes (about 3x its raw size). A field with a different value in each record
needs a dictionary entry and a bitmap for each: about 91 bytes more per record than one with 100 values for
a text of 12 bytes, and about 49 for a number.

A `text` field matched by words costs more than a plain one (`words` bench, run 2026-12-26, 200,000 records
with this one field, bytes per record):

| Words per value | plain | matched by words | matched by words, `sortable` |
|---:|---:|---:|---:|
| 3 | 244 | 285 | 413 |
| 8 | 290 | 430 | 605 |
| 30 | 499 | 856 | 1,240 |

About 6 bytes of that are the word counts by which matches are scored: 1 to 2% of the column "matched by words".

The same bench when each dictionary entry also stored a count, and before the word counts were kept:

| Words per value | plain | matched by words | matched by words, `sortable` |
|---:|---:|---:|---:|
| 3 | 254 | 291 | 430 |
| 8 | 300 | 440 | 625 |
| 30 | 510 | 871 | 1,265 |

A record with an expiry takes a place in a list by record id and one in a queue ordered by time, and the lists of
records and of distinct values grow by a quarter when they are full. **At exactly 1 M records this costs memory,
except where every record expires**: also with one record in 100 expiring, from 444 to 459 bytes per record. Measured by the `memory` bench, run 2026-12-27
on a 4-vCPU cloud VM, for the data with 2 unique fields and 100 values in the other text fields, in bytes per record;
"before" had the expiry times in a hash map and lists that doubled:

| Records, and how they are written | 1 M, before | 1 M, now | 700 K, before | 700 K, now | 1.5 M, before | 1.5 M, now |
|---|---:|---:|---:|---:|---:|---:|
| Bulk load, no expiry | 443 | 450 | 483 | 420 | 460 | 440 |
| Bulk load, every record expires | 513 | 493 | 542 | 462 | 518 | 482 |
| Bulk load, one record in 100 expires | 444 | 459 | 483 | 428 | 461 | 445 |
| Single inserts, no expiry | 445 | 452 | 486 | 418 | 461 | 442 |

- **An expiry takes about 43 bytes, not 70.** At 1 M records the list alone, without the growth by a quarter, takes
  against the hash map 28 bytes less per record when all have an expiry, nothing more when none has, and 7.74 more
  when one in a hundred has (the limit set for it is 8): it reaches to the last record with an expiry, whatever the
  others have.
- **Growth by a quarter depends on the count.** A table of 16 shards with 1 M records has 62,500 to a shard, just under
  the 65,536 that doubling made room for, so there the lists take 7 bytes per record more than before (16 more with
  nearly all text values distinct). Away from such a count they take less: 63 bytes per record at 700 K, 20 at 1.5 M.
- **Single inserts and a bulk load take about the same**, before and now: a bulk load into shards also inserts most of
  its records one by one.
- **Writes are as fast as before**, as far as the bench can tell. Old and new were run in turn with a byte-for-byte
  copy of the old binary. `insert_one_by_one/100K` (`queries`, 12 to 14 runs): the median is 1.43 s before, 1.51 s for
  the copy and 1.49 s now; the fastest run 1.34 s, 1.35 s and 1.39 s. The indexed write of `engine` (100 to 100,000
  hashes, 7 runs): the medians differ from the old ones by at most 5.4%, those of the copy by up to 13%.

### A key table that holds only record ids

The table that finds a record by its key holds the key beside the record id, 24 bytes a place. A table of ids alone
(`hashbrown::HashTable<u32>`), which reads the key from the record, was measured and **not kept: a look-up by key is
slower**. Memory by the `memory` bench with `RATIONS_BENCH_SIZES=1000000`, run 2026-12-27 on a 4-vCPU cloud VM, in
bytes per record:

| 1 M records | keys in the table | ids only |
|---|---:|---:|
| Bulk load, 2 unique fields, other text values nearly all distinct | 672 | 631 |
| Bulk load, 2 unique fields, 100 values in the other text fields | 450 | 408 |
| Bulk load, no unique field, 100 values per field | 193 | 151 |
| Bulk load, no unique field, 5 values per field | 176 | 134 |
| Single inserts, 2 unique fields, 100 values in the other text fields | 452 | 410 |

Speed, median of 5 runs (`queries`, `lookup` and `insert_one_by_one`) or 9 (the indexed write of `engine`), run in turn
with a byte-for-byte copy of the old binary, which shows how far the same code differs from itself:

| Case | keys in the table | the copy | ids only |
|---|---:|---:|---:|
| `lookup/exists`, 100 K | 0.41 µs | 0.41 µs | 0.48 µs (+18%) |
| `lookup/exists`, 1 M | 0.74 µs | 0.73 µs | 0.96 µs (+30%) |
| `lookup/get`, 100 K | 1.83 µs | 1.92 µs | 1.87 µs (+2%) |
| `lookup/get`, 1 M | 2.20 µs | 2.21 µs | 2.34 µs (+6%) |
| `insert_one_by_one`, 100 K | 1.38 s | 1.35 s | 1.37 s |
| indexed write (`engine`), 10,000 hashes | 1.99 µs | 1.99 µs | 1.95 µs |
| indexed write (`engine`), 100,000 hashes | 2.11 µs | 2.22 µs | 2.13 µs |

- **About 42 bytes per record would be saved**, more than the 20 asked for.
- **A look-up has to read the record before it can compare the key**: one more place in memory. `exists`, which reads
  nothing else, shows it most; the limit was 5%.
- **The writes show no difference**, but the bench cannot resolve 5% on the indexed write: the copy differs from the old
  binary by up to 5.5% in the median.

### Peak while a snapshot loads

The `memory` bench, run 2026-12-25 on a 4-vCPU cloud VM (Intel Xeon, 2.10 GHz). The bytes of a snapshot that is restored from memory are not counted.
The last two columns are from the code that copied the bytes first; its loaded database was also larger, so not
all of the lower peak comes from leaving out the copy.

| Records | Snapshot | Loaded | Peak from a file | Peak from bytes | Loaded, before | Peak from bytes, before |
|---|---:|---:|---:|---:|---:|---:|
| 100,000 | 13.1 MiB | 42.2 MiB | 45.6 MiB | 45.7 MiB | 45.3 MiB | 61.8 MiB |
| 1,000,000 | 132.2 MiB | 434.3 MiB | 436.6 MiB | 436.4 MiB | 458.3 MiB | 591.5 MiB |

### Opening a snapshot

`RATIONS_BENCH_RECORDS=10000000 taskset -c 0-3 cargo bench -p rations --bench open_snapshot`, run 2027-01-02 on a
desktop PC (Intel Core i5-14400F, 30 GiB of memory, Ubuntu 26.04), limited to 4 CPUs, which are two cores with two
threads each. 10,000,000 records of the `queries` bench in 16 shards, with the write log on as in a pod; the file is
in memory (tmpfs). "Written under writes" is the usual snapshot after a crash: writes came in while it was written. "Before"
is the code that read the file with one thread, and indexed a snapshot written under writes on one CPU. Each
value is the range of 2 runs before and 3 after.

| Snapshot | Before, seconds | After, seconds | Before, records per second | After, records per second |
|---|---:|---:|---:|---:|
| Quiet | 37.7 | 21.3 to 21.4 | 265,000 | 467,000 to 469,000 |
| Written under writes | 61.5 to 61.9 | 21.4 to 21.6 | 162,000 to 163,000 | 463,000 to 467,000 |

- **Each thread reads and indexes whole shards**, so both kinds of snapshot load at the same speed, and no thread waits
  for the one that reads.
- **Fewer records load slower per record on these 4 CPUs:** 323,000 per second with 1,000,000 records, 516,000 with
  4,000,000. On four real cores (`taskset -c 0,2,4,6`) 1,000,000 records load at 528,000 per second.
- With all 16 threads of this PC 1,000,000 records load at 1,025,000 to 1,090,000 per second; before it was 200,000 (quiet) and
  155,000 (written under writes).
- Before it loads anything, opening walks the file once to check it. That took 0.18 to 0.30 s for 1,000,000 records on a
  4-vCPU cloud VM (Intel Xeon, 2.30 GHz, run 2026-12-26, with a timer that is not in the repository).
- **Loading with 16 threads needs little memory beside the database:** in the test `snapshot_load_memory` the peak is 2 to 21 MiB above a loaded
  database of about 250 MiB, and 40 MiB above one of 320 MiB whose records have 20 MiB each.

## Cluster measurements

- **Write acks** (`acks` bench, one master and two replicas on loopback, 32 clients, 5 s per level):
  `NONE` about 23,000 calls/s, `LEADER` about 19,000, `ALL` about 15,000. `ALL` costs 20 to 25 % of
  `LEADER`'s throughput and about 1.3 ms per call.
- **Restore** (`restore` bench, run 2026-12-25, 4 vCPU Intel Xeon, 2.10 GHz, in-memory store, network left out):
  1,000,000 records and 10,000 log entries after them restore in about 3.5 s. Add the snapshot download
  (about 0.05 MiB per 1,000 records). The memory savings above bring no gain in time here: the best of each run
  was 3.2 to 3.6 s before them and 3.45 to 3.5 s after.
- **Full loss** (`deploy/e2e/run.sh`, kind, 2 partitions x 3 pods, chart defaults): after deleting every pod the first
  query succeeded 22.1 s later, dominated by one lease duration, which was 10 s. It was measured with the earlier rule, by which a pod
  judged the lease by its `renewTime`; now a pod counts from when it first saw the renewal, so it can take longer
  (`OPERATIONS.md`, "Failover"). Writes since the last second were lost, as documented.
- **Snapshots under load:** run `snapshot_load` to see write and search latency while snapshots are taken
  every second and back to back.

### Failover

`make failover-test`, run 2027-01-01 on a desktop PC (Intel Core i5-14400F, 16 threads, 30 GiB of memory, Ubuntu 26.04,
Docker 29.10), 5 runs per case. The `kind` cluster (Kubernetes 1.32.2) has one control-plane node and three workers. The
chart runs with its defaults (1 partition, 3 pods, `leader` acks, a lease of 2 s renewed every 0.5 s, no volumes, no
S3), one pod on each worker, with 10,000 records of 500 bytes. Seconds from the failure to the first good call:

| Master | Write: lowest | Median | Highest | Read: lowest | Median | Highest |
|---|---:|---:|---:|---:|---:|---:|
| Process killed (`kill`) | 1.95 | 2.15 | 2.21 | 0.10 | 0.15 | 0.26 |
| Pod deleted (`delete`) | 0.00 | 0.25 | 0.60 | 0.00 | 0.00 | 0.45 |
| Node drained (`drain`) | 0.00 | 0.26 | 0.32 | 0.00 | 0.30 | 0.55 |
| Node frozen (`freeze`) | 1.60 | 1.71 | 2.35 | 1.70 | 1.85 | 2.55 |

- **After a crash or a freeze the others wait for the lease to run out; a master that shuts down gives it back.** That is
  the difference between `kill` and `freeze` and the other two.
- `0.00` is a case in which no call of that kind failed before the first good one: no call failed at all in 2 of the 5 deletes
  and 2 of the 5 drains.
- **Some calls still fail after the first good one.** The last failed call ended at most 2.15 s after a kill, 3.10 s
  after a delete and 2.75 s after a drain.
- **After a freeze it was up to 11.10 s:** the node stays frozen for at least 5 s after another pod leads, and Kubernetes goes on
  sending new connections to the silent pod. Calls on those end at the limit of 2 s. Calls that reach a living pod
  are good again after the times in the table.
- A write and a read start every 50 ms, each on a new connection to one address in front of all ready pods, without
  a retry and with a limit of 2 s. Reads use the default read preference.

### Replaying the log against the writes of a master

`cargo bench -p rations-server --bench replay`, run 2026-12-28 on a 4-vCPU cloud VM (Intel Xeon, 2.30 GHz). A
master with an index takes 300,000 new hashes with `hash_set_many` calls of 1,000 from 8 clients, then the same
hashes again, and a fresh replica then follows its stream. Last, 20,000 hashes are set one after the other, each
once the replica has applied the one before. Each value is the range of 3 runs, in turn with a replica that
applies every entry by itself.

| Entries | A replica applies | One by one | A master takes |
|---|---:|---:|---:|
| New hashes | 202,000 to 208,000 entries/s | 83,000 to 89,000 entries/s | 98,000 to 105,000 hashes/s |
| The same hashes written again | 455,000 to 468,000 entries/s | 326,000 to 336,000 entries/s | 339,000 to 351,000 hashes/s |
| One at a time, with the call that writes it | 1,260 to 1,340 entries/s | 1,240 to 1,360 entries/s | |

- **A replica that is behind applies new hashes about twice as fast as a master takes them**, and 2.4 times as
  fast as one by one. It applies the changes of different shards at the same time.
- Replica, master and clients share the CPUs; the replica's time holds the stream and the decoding.
- A restore from S3 applies its log with one thread: 426,000 to 431,000 entries per second when one field of a
  record changes (`restore` bench, 1 M records, `RATIONS_BENCH_TAIL=1000000` less the same with `0`, run
  2026-12-26).

### Freeing unused memory

`cargo bench -p rations-server --bench free_memory`, run 2026-12-25 on a cloud VM (4 vCPU Intel Xeon, 2.30 GHz).
One database with 2 shards is filled to 960 MiB, the most a pod with a limit of 4 GiB takes, with records of 8
fields (4 indexed). Then some are deleted and both shards are freed, while one thread writes and one reads.

| Deleted | Live heap before | One shard freed in | Peak | After | Longest write | Longest read |
|---|---:|---:|---:|---:|---:|---:|
| 25% | 831 MiB | 6.9 s | 1,179 MiB | 689 MiB | 30 ms | 5 ms |
| 30% | 805 MiB | 7.8 to 8.5 s | 1,131 MiB | 644 MiB | 23 ms | 5 ms |
| 50% | 710 MiB | 4.7 s | 938 MiB | 450 MiB | 21 ms | 5 ms |
| 75% | 600 MiB | 2.4 s | 717 MiB | 226 MiB | 20 ms | 4 ms |

The same with threads that also write batches of 1,000 stored records without a pause (`RATIONS_BENCH_WRITERS`):

| Deleted | Writers | One shard freed in | Longest write of one record | Longest batch | Longest read |
|---|---:|---:|---:|---:|---:|
| 25% | 4 | 21 s | 272 ms | 426 ms | 143 ms |
| 30% | 4 | 17 to 25 s | 382 ms | 493 ms | 174 ms |
| 50% | 4 | 13 to 15 s | 245 ms | 552 ms | 134 ms |
| 75% | 4 | 6.7 to 7.9 s | 138 ms | 315 ms | 74 ms |
| 25% | 16 | 23 to 24 s | 253 ms | 1,233 ms | 170 ms |
| 30% | 16 | 19 to 20 s | 302 ms | 1,138 ms | 223 ms |
| 50% | 16 | 14 to 19 s | 259 ms | 1,084 ms | 128 ms |
| 75% | 16 | 6.7 to 7.1 s | 219 ms | 1,361 ms | 247 ms |

- With 10% deleted, and with just under 20%, nothing is freed: less than a fifth of the room is unused.
- **No write waited longer than 30 ms without the batches, and none longer than 1.4 s with them**; the limit is 2 s.
  A shard is copied in small steps, and writes go on between them. The steps get longer while the writes are faster
  than the copy. A batch also waits for the batches before it.
- Limited to one CPU (`taskset -c 0`) the longest write was 20 ms without batches and a shard took up to 11 s. With
  4 writers the longest batch was 399 ms, and a shard took up to 19 s.
- The peak is the start and the copy of one shard. More shards make it smaller.

### Splitting a partition

`make soak-measure`, five runs on 2026-12-24 on a cloud VM (4 vCPU Intel Xeon, 2.30 GHz),
100,000 records of about 220 bytes. One partition of three pods is split into two, on loopback, all six pods
and the clients in one process, `LEADER` acks. Four clients set small hashes, one after the other each, and one
client asks for the first page of a sorted range of a tenth of the records. "During" is from the split's entry
in the slot table until the old owner has deleted what moved. Each value is the range over the five runs.

| Call | | median | p99 | longest |
|---|---|---:|---:|---:|
| Write | before | 0.48 to 0.52 ms | 3.1 to 3.4 ms | 7 to 18 ms |
| | during | 0.78 to 0.94 ms | 7.0 to 9.2 ms | **595 to 760 ms** |
| | after | 0.89 to 1.01 ms | 3.6 to 4.3 ms | 8 to 13 ms |
| Search | before | 4.1 to 4.8 ms | 11.5 to 13.1 ms | 17 to 27 ms |
| | during | 3.9 to 6.9 ms | 30 to 38 ms | 154 to 259 ms |
| | after | 4.9 to 5.8 ms | 11.3 to 13.2 ms | 17 to 22 ms |

- **Writes paused for 0.6 to 0.8 s**, once: the longest write waited until the slots changed owner. The limit is
  `--handover-pause-max-ms` (2 s). With 10,000 records (three runs) no write took more than 11 ms.
- **Searches never stopped.** Their median rose by at most 1.6 times and their p99 about 3 times, while the copy
  shared the CPUs with them.
- The slots moved after 1.4 to 1.5 s, and the old owner was done after 2.2 s.
- **After the split a write takes about twice as long** (median 0.89 to 1.01 ms instead of 0.48 to 0.52 ms). The
  likely cause, not measured on its own: the clients ask one pod of the old partition for everything, and it passes
  the writes to moved keys on to the new owner.
- **After the split a search takes about a fifth longer** (median 4.9 to 5.8 ms instead of 4.1 to 4.8 ms): it is
  asked of two partitions.
