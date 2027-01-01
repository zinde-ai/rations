#!/usr/bin/env bash
# Measures how many calls per second Rations answers as it gets more cores and more partitions. It copies its
# programs to one server machine and the client machines over SSH, runs one `rations-server` per partition there,
# each held to its own physical cores, and lets all clients call them at the same time. The method and the needs of
# the machines are in docs/BENCHMARKS.md, "Scaling over cores and partitions".
#
# The machines, the settings and the two tables go to standard output, the progress to standard error.
#
# Needs: python3; ssh for other machines; docker to build for them, or cargo if every machine is `local`.
# The machines need Linux with lscpu, and the server also taskset. Usage:
#   SERVER=server CLIENTS=client-a,client-b SERVER_ADDR=10.0.0.1 deploy/scaling/run.sh
#   SERVER=local CLIENTS=local,local CORES=1,2 PARTITIONS=1,2 CORES_PER_PARTITION=1 deploy/scaling/run.sh
#
# Exit status: 0 with both tables; 1 with "SCALING FAIL: <what>" on stderr when a call, a server or a client failed;
# 2 when a setting is wrong, a tool is missing or a machine does not fit, before a server is started. It stops what it
# started and removes its folders in each case, also after Ctrl-C.
#
# Environment:
#   SERVER               SSH name of the server machine, or `local` for this PC (required)
#   CLIENTS              the same for the clients, with commas (required); a name may be there more than once
#   SERVER_ADDR          IP address that the servers listen on and the clients call (required, but 127.0.0.1 with
#                        SERVER=local). Use a private network: Rations has no login and no encryption
#   CORES                physical cores of each step with one partition (default 1,2,4,8,16)
#   PARTITIONS           partitions of each step of the second table (default 1,2,4,8)
#   CORES_PER_PARTITION  physical cores of each partition there (default 2)
#   RECORDS              records in all partitions together (default 100000)
#   SECS                 how long a window is in which calls are counted (default 10)
#   RUNS                 windows for each rate; the tables show the median (default 3)
#   CALLS_PER_CORE       calls under way at once for each core of the server, from all clients (default 32)
#   PORT                 port of the first partition; each further one has the next (default 50051)
#   BIN_DIR              folder with the programs `rations-server` and `scaling`; without it they are built
set -euo pipefail

command -v python3 >/dev/null 2>&1 || { echo "need python3 on the PATH" >&2; exit 2; }
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/measure.py"
