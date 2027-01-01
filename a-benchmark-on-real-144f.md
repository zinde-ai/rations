---
status: started
with: ahmetasik
group: 6-many-cores-0ff7
groupTitle: 6. Many cores and distributed
---
# Measure scaling over cores and partitions

> A benchmark on real hardware shows calls per second against 1 to 16 cores and 1 to 8 partitions, with the client on separate machines.

A new command, `make scaling-test`, measures how many calls per second Rations answers as it gets more cores and more partitions. You give it the name of one server machine and two client machines. It copies its programs there over SSH, starts Rations on a set number of cores, lets both clients call it at the same time, and prints two finished tables. One table shows 1, 2, 4, 8 and 16 cores with one partition. The other shows 1, 2, 4 and 8 partitions with 2 cores each on the same server. It stops what it started and removes its files at the end. The same command also runs on this PC alone on a small scale, which is how it is tested now. `docs/BENCHMARKS.md` describes the method and has both tables, marked as not measured until you rent the machines and run it. So the proof that Rations scales stays open until then.

## Done when

- [x] With `SERVER=local CLIENTS=local,local CORES=1,2 PARTITIONS=1,2 CORES_PER_PARTITION=1` and small `RECORDS`, `SECS=1` and `RUNS=1`, `deploy/scaling/run.sh` ends with status 0. Standard output holds two Markdown tables: one with a column for each number of cores, one with a column for each number of partitions. Each has one row for each of the three calls (set a hash, search, aggregate), and every cell is a number of calls per second above 0. (Test: `a_small_local_run_prints_both_tables` in `crates/rations-client/tests/scaling.rs`.)
- [x] While a step runs, each server process may use only its own CPUs: as many as the step says, each on a different physical core, and no CPU is shared between two partitions. In a step with several partitions, every partition has its own server process and holds part of the records. (Test: `each_partition_has_its_own_cores`.)
- [x] A rate is the sum of what all clients counted in the same time window. The window starts only when every client has connected and reported that it is ready, and calls outside the window do not count. With `RUNS` above 1, the table shows the median of the runs. (Test: `the_rate_is_the_sum_of_the_clients_and_the_median_of_the_runs`.)
- [x] A missing `SERVER` or `CLIENTS`, a setting that is not a list of whole numbers of at least 1, a missing tool, a machine that cannot be reached, or a server with fewer physical cores than the largest step needs ends the command with status 2. One line on standard error names the setting or the machine, and no server has been started. (Test: `wrong_settings_are_refused_before_anything_starts`.)
- [x] If a call fails, or a server or client stops during a run, the command ends with status 1 and a line `SCALING FAIL: <what>` on standard error, and prints no finished table. A failed call is never counted. (Test: `a_server_that_dies_fails_the_run`.)
- [x] After a good run, a failed run and an interrupt (Ctrl-C), no server or client that the command started is still running, and the temporary folder it made on each machine is gone. It does not touch other processes, also not another `rations-server`. (Test: `nothing_is_left_behind`.)
- [x] The output names the machine: CPU model, physical cores, memory and system of the server and of each client, and the settings of the run. It also shows the highest CPU use of the client machines for each step, and a rate is marked when a client machine was above 80 % busy, because then the client may be the limit. (Test: `the_output_names_the_machines_and_marks_busy_clients`.)
- [x] `docs/BENCHMARKS.md` lists `make scaling-test` with its settings. It has a section on scaling with the method, what the machines need, the exact command for three machines, and both tables with columns 1, 2, 4, 8, 16 cores and 1, 2, 4, 8 partitions. Every cell says `not measured`, and no number from the small run on this PC stands in for one. (Test: `the_document_describes_the_command_and_its_tables`.)

## Not included

- The real numbers. They need the three rented machines; whoever runs the command there puts its tables into `docs/BENCHMARKS.md`.
- Renting, setting up or deleting machines, and any script for a cloud provider.
- Every combination of cores and partitions, one machine for each partition, replicas, and splits or growth under load.
- Kubernetes and Helm in this benchmark.
- A comparison with Redis. The owner decided that benchmarks run Rations alone.
- Making Rations faster, clients that send a key straight to its partition, and any change to the server, the engine, the client library or the chart.
- Changes to `make bench-grpc`.

## Assumed

- The user decided: three machines on a private network, a server with 16 real cores and two clients; 1 to 8 partitions share the server with 2 cores each; the command is built and tried here now; the results stay marked as not measured.
- Decision: the steps are 1, 2, 4, 8 and 16 cores with one partition, then 1, 2, 4 and 8 partitions with 2 cores each. The step with one partition and 2 cores is measured once and used in both tables. Reason: this is the layout the user chose, and both lines can be read on their own.
- Decision: a "pod" here is one `rations-server` process held to its cores with `taskset`, without Kubernetes, and partitions are connected with `--partition-peers`. Reason: the server takes its number of shards from the CPUs it may use, so it behaves as in a pod of that size, and the rented machines need no cluster.
- Decision: one core means one physical core, and only one of its hardware threads is used. The CPUs come from `lscpu`. Reason: two threads of one core are not two cores, and would make the scaling look worse or the core count look better than it is. The document says that in the 16-core step the system and the network share those cores.
- Decision: the server runs with its default settings, one master for each partition, no replicas and no snapshots, apart from address, partition and peers. Reason: it shows what a user gets, and replicas on the same server would take cores away. The document says so.
- Decision: the command is `deploy/scaling/run.sh`, called by `make scaling-test`. Settings are environment variables: `SERVER` and `CLIENTS` (SSH names, comma-separated for the clients, or `local` for this PC), `SERVER_ADDR` (the server's private address that the clients call; `127.0.0.1` with `SERVER=local`, otherwise required), `CORES=1,2,4,8,16`, `PARTITIONS=1,2,4,8`, `CORES_PER_PARTITION=2`, `RECORDS=100000`, `SECS=10`, `RUNS=3`, `CALLS_PER_CORE=32`, `PORT=50051` (the first port, one more for each partition) and `BIN_DIR` (a folder with ready programs `rations-server` and `scaling`, which skips the build). Reason: the other scripts under `deploy/` work this way.
- Decision: the load program is an example named `scaling` in `crates/rations-client/examples`, and it uses the public Rust client. Reason: `records.rs` is there for the failover test, and this measures what an app would see. The client tries some failed calls again, so the builder has to make sure that a broken server still fails the run.
- Decision: the three calls are the same shapes as in `make bench-grpc`: set a hash with the index kept, search `@cat:{shoes}`, and aggregate by `cat` with count and sum, sorted. The total number of records is the same in every step. Reason: one write and two reads show the scaling in a table that is easy to read.
- Decision: the calls running at once grow with the server's cores in use (32 for each core), shared evenly by the clients, over enough connections that no call waits for a free place on one. Reason: a fixed number would leave 16 cores idle or overload one. At 16 cores this is 512, below the server's limit of 2,048.
- Decision: for remote machines the programs are built in a Debian 12 container with Docker; when all machines are `local`, with cargo on this PC. Reason: programs built on this PC's newer system may not start on an older one. The machines need Linux of this PC's processor type, as new as Debian 12 or Ubuntu 24.04, with `taskset` and `lscpu`. Nothing is installed on them.
- Decision: SSH uses the user's own settings and keys, never asks for a password, and keeps the check of host keys on. Servers listen only on `SERVER_ADDR`, and the document says to use a private network, because Rations has no login or encryption.
- Decision: tables go to standard output and progress to standard error; the command does not change the document itself. Reason: the user can look at the result first.
- The tests run only with `local`, since this PC has no SSH server. The path over SSH is checked with stand-ins for `ssh` and `scp` on the PATH, not against a real remote machine, and the report has to say so.
- The new script follows the rules that `crates/rations/tests/shell_portability.rs` checks. The decisions above go into `docs/DECISIONS.md`. `docs/SPEC.md` needs no new rule, because the product does not change. The `Makefile` changes, so the owner merges this.

## Decisions

- Which machines can the benchmark run on? It needs one server with 16 real cores and separate machines for the client. I found no such machines named in the project. This PC has only 10 real cores of two different speeds, so it cannot show a fair result for 16. Renting costs money, so that choice is yours. If you pick rented machines, please also type the names or addresses that this PC can reach over SSH, and say what may be installed there. **Three rented Linux machines on one private, fast network: a server with 16 real cores and two client machines. The 1 to 8 partitions share the server, with 2 cores each.**
- Are the three rented machines ready? I do not have their names yet, and without them no real numbers can be measured. If they are ready, please type your own answer with: the SSH name or address of the server and of the two clients, the login name, their addresses on the private network, and whether the benchmark may copy its programs there and start and stop them. **Not ready yet. Build the one command that runs the whole benchmark on three machines, test it here on a small scale, and describe the method. The results stay marked as not measured until I rent the machines and run it.**
