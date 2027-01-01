#!/usr/bin/env python3
"""The work of run.sh, which says what it does and what its settings are.

Each program that it starts here or on another machine is a child process of this one, a local shell or an `ssh`, and
all of them report into one queue: each line that they print, and their end. Their input stays open for as long as they
should run. When it ends, also because this process or the connection is gone, they end on their machine.
"""

import collections
import ipaddress
import json
import os
import platform
import queue
import re
import secrets
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CALLS = {
    "set": "Set a hash, index maintained",
    "search": "Search `@cat:{shoes}`",
    "aggregate": "Aggregate by `cat`, count + sum, sorted",
}
BUSY = 800  # thousandths of the CPU time of a client machine, above which a rate is marked
START_LIMIT = 90  # seconds until the clients are connected; they give up before that and say why
CALL_LIMIT = 90  # seconds that a client may need to end its calls; a call fails before that
STOP_LIMIT = 20  # seconds until a program has ended after its input has
SSH = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5"]
# A shared connection that one of these opened would end with it, and take the others along.
SSH += ["-o", "ServerAliveCountMax=3", "-o", "ControlMaster=no"]

# What a machine is and has, as lines `@name value`. The shell of a user may print other lines before them.
LOOK = r"""
echo "@kernel $(uname -s) $(uname -m)"
for tool in "$@"; do
  command -v "$tool" >/dev/null 2>&1 || { echo "@missing $tool"; exit 0; }
done
echo "@tmp $(cd "${TMPDIR:-/tmp}" && pwd)"
echo "@memory $(sed -n 's/^MemTotal: *\([0-9]*\) kB/\1/p' /proc/meminfo)"
echo "@system $(. /etc/os-release && echo "$PRETTY_NAME")"
echo "@model $(LC_ALL=C lscpu | sed -n 's/^Model name: *//p' | head -n 1)"
echo "@allowed $(sed -n 's/^Cpus_allowed_list:[^0-9]*//p' /proc/self/status)"
lscpu -p=CPU,CORE,SOCKET | sed -n 's/^[0-9]/@cpu &/p'
cat /proc/net/tcp /proc/net/tcp6 2>/dev/null |
  sed -n 's/^ *[0-9]*: [0-9A-F]*:\([0-9A-F]*\) [0-9A-F]*:[0-9A-F]* 0A .*/@listens \1/p'
"""

# Runs a server on some CPUs until the input ends. It has nothing to save, so it is killed.
SERVE = r"""
cd "$1" || exit 1
cpus=$2 log=$3
shift 3
# Settings of the server in the environment would not be its defaults.
for name in $(env | sed -n 's/^\(RATIONS_[A-Z0-9_]*\)=.*/\1/p'); do unset "$name"; done
exec 3<&0
taskset -c "$cpus" ./rations-server "$@" </dev/null >"$log" 2>&1 3<&- &
server=$!
{ cat <&3; kill -s KILL "$server"; } >/dev/null 2>&1 &
waits=$!
wait "$server"
status=$?
# Its number may soon be that of another process.
kill "$waits" 2>/dev/null
tail -n 20 "$log" >&2
exit "$status"
"""


class Refused(Exception):
    """A setting or a machine does not fit, and no server was started."""


class Failed(Exception):
    """The measurement went wrong. `details` are lines to print below."""

    def __init__(self, what, details=""):
        super().__init__(what)
        self.details = details


class Interrupted(Exception):
    """Somebody wants this to end."""


def note(text):
    print(text, file=sys.stderr, flush=True)


# ---------------------------------------------------------------- programs

# Pairs of a process and a line that it printed, or None once it has ended. Without a process: an interrupt.
EVENTS = queue.SimpleQueue()


def next_event(until=None):
    """The next event, or a pair of None when there is none until then."""
    try:
        process, line = EVENTS.get(timeout=None if until is None else max(0, until - time.monotonic()))
    except queue.Empty:
        return None, None
    if process is None:
        raise Interrupted
    return process, line


class Process:
    """A program that runs. It is in a session of its own, so that only this process gets the Ctrl-C."""

    def __init__(self, what, command, **options):
        self.what = what
        self.status = None
        # A file, because nobody reads it before the end.
        self.errors = tempfile.TemporaryFile()
        options = {"stdin": subprocess.PIPE, "stderr": self.errors, **options}
        self.child = subprocess.Popen(
            command, stdout=subprocess.PIPE, text=True, errors="replace", start_new_session=True, **options
        )
        self.watcher = threading.Thread(target=self._watch, daemon=True)
        self.watcher.start()

    def _watch(self):
        for line in self.child.stdout:
            EVENTS.put((self, line.rstrip("\n")))
        self.status = self.child.wait()
        EVENTS.put((self, None))

    def tell(self, line):
        try:
            self.child.stdin.write(line + "\n")
            self.child.stdin.flush()
        except OSError:
            pass  # It has ended, which is an event.

    def end_input(self):
        try:
            if self.child.stdin:
                self.child.stdin.close()
        except OSError:
            pass

    def kill(self):
        try:
            os.killpg(self.child.pid, signal.SIGKILL)
        except OSError:
            pass

    def said(self):
        """What it printed as errors."""
        self.errors.seek(0)
        return self.errors.read().decode(errors="replace").strip()

    def why(self):
        """Why it ended, in one line."""
        said = self.said().splitlines()
        return said[-1].strip() if said else f"status {self.status}"


def stop(processes):
    """Ends programs by ending their input, and waits for them. Whether all did."""
    for process in processes:
        process.end_input()
    until = time.monotonic() + STOP_LIMIT
    for process in processes:
        process.watcher.join(max(0, until - time.monotonic()))
    left = [process for process in processes if process.status is None]
    for process in left:
        process.kill()
    return not left


def output_of(what, command, **options):
    """Runs a program to its end, and returns it with the lines that it printed."""
    process = Process(what, command, **options)
    process.end_input()
    lines, interrupted = [], False
    until = None
    while True:
        try:
            source, line = next_event(until)
        except Interrupted:
            # It may be about to make a folder, so it gets a moment.
            interrupted, until = True, time.monotonic() + 2
            continue
        if source is process and line is not None:
            lines.append(line)
        elif source is process:
            break
        elif source is None:
            process.kill()
            until = None
    if interrupted:
        raise Interrupted
    return process, lines


# ---------------------------------------------------------------- settings


def settings():
    """The settings by their names, as they are written, and the numbers in them."""
    texts, numbers = {}, {}
    for name in ("SERVER", "CLIENTS"):
        texts[name] = os.environ.get(name, "")
        if not texts[name]:
            raise Refused(f"{name} is not set: give the SSH name of a machine, or `local` for this PC")
        names = texts[name].split(",") if name == "CLIENTS" else [texts[name]]
        if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@%+-]*", machine) for machine in names):
            raise Refused(f"{name} must be {'SSH names with commas' if name == 'CLIENTS' else 'one SSH name'}, "
                          f"not {texts[name]!r}")

    address = os.environ.get("SERVER_ADDR", "") or ("127.0.0.1" if texts["SERVER"] == "local" else "")
    if not address:
        raise Refused("SERVER_ADDR is not set: give the private IP address of the server, which the clients call")
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        ip = None
    if ip is None or ip.is_unspecified:
        raise Refused(f"SERVER_ADDR must be an IP address that the clients can call, not {address!r}")
    texts["SERVER_ADDR"] = address

    defaults = {
        "CORES": "1,2,4,8,16", "PARTITIONS": "1,2,4,8", "CORES_PER_PARTITION": "2", "RECORDS": "100000",
        "SECS": "10", "RUNS": "3", "CALLS_PER_CORE": "32", "PORT": "50051",
    }
    for name, default in defaults.items():
        text = os.environ.get(name, "") or default
        is_list = name in ("CORES", "PARTITIONS")
        parts = text.split(",") if is_list else [text]
        if not all(re.fullmatch(r"0*[1-9][0-9]{0,8}", part) for part in parts):
            what = "whole numbers with commas, each" if is_list else "a whole number"
            raise Refused(f"{name} must be {what} from 1 to 999999999, not {text!r}")
        values = [int(part) for part in parts]
        texts[name] = ",".join(map(str, values))
        numbers[name] = values if is_list else values[0]
    if numbers["PORT"] > 65535:
        raise Refused(f"PORT must be at most 65535, not {numbers['PORT']}")
    return texts, numbers


def count_of(number, thing):
    return f"{number} {thing}{'' if number == 1 else 's'}"


class Step(collections.namedtuple("Step", "partitions cores")):
    """A number of partitions, and of cores for each."""

    def __str__(self):
        each = "" if self.partitions == 1 else " each"
        return f"{count_of(self.partitions, 'partition')} with {count_of(self.cores, 'core')}{each}"


# ---------------------------------------------------------------- machines


def numbers_in(ranges):
    """The numbers in a text such as `0-3,8`."""
    found = set()
    for part in filter(None, ranges.split(",")):
        first, _, last = part.partition("-")
        found.update(range(int(first), int(last or first) + 1))
    return found


class Machine:
    def __init__(self, name):
        self.name = name
        self.folder = None

    def command(self, script, *args):
        here = ["sh", "-c", script, "sh", *args]
        return here if self.name == "local" else [*SSH, self.name, "exec " + shlex.join(here)]

    def look(self, tools):
        """Asks what the machine is and has."""
        process, lines = output_of(self.name, self.command(LOOK, *tools))
        facts = collections.defaultdict(list)
        for line in lines:
            if line.startswith("@"):
                name, _, value = line[1:].partition(" ")
                facts[name].append(value.strip())
        if not facts["kernel"]:
            raise Refused(f"{self.name} cannot be reached: {process.why()}")
        kernel, _, self.processor = facts["kernel"][0].partition(" ")
        if kernel != "Linux":
            raise Refused(f"{self.name} runs {kernel}, not Linux")
        if facts["missing"]:
            raise Refused(f"need {facts['missing'][0]} on the PATH of {self.name}")
        if not facts["tmp"] or not facts["tmp"][0].startswith("/") or not facts["cpu"]:
            raise Refused(f"{self.name} does not say what it has: {process.why()}")
        self.tmp = facts["tmp"][0]
        allowed = numbers_in(facts["allowed"][0])
        # One hardware thread of each physical core, those of a socket next to each other.
        cores, usable = set(), {}
        for cpu, core, socket in sorted(
            (line.split(",")[:3] for line in facts["cpu"]), key=lambda ids: (int(ids[2] or 0), int(ids[0]))
        ):
            cores.add((socket, core))
            if int(cpu) in allowed:
                usable.setdefault((socket, core), cpu)
        self.cpus = list(usable.values())
        self.listens = {int(port, 16) for port in facts["listens"]}
        memory = int(facts["memory"][0] or 0) / (1 << 20)
        self.facts = ", ".join([
            facts["model"][0] or "unknown CPU", f"{len(cores)} physical cores", f"{memory:.0f} GiB",
            facts["system"][0] or "unknown system",
        ])

    def make_folder(self):
        # Known before it is there, so that it is removed whatever happens.
        self.folder = f"{self.tmp}/rations-scaling.{secrets.token_hex(8)}"
        process, _ = output_of(self.name, self.command('mkdir -m 700 -- "$1"', self.folder))
        if process.status != 0:
            raise Failed(f"cannot make a folder on {self.name}: {process.why()}")

    def copy(self, program):
        script = 'cat >"$1" && chmod 700 -- "$1"'
        with open(program, "rb") as file:
            command = self.command(script, f"{self.folder}/{os.path.basename(program)}")
            process, _ = output_of(self.name, command, stdin=file)
        if process.status != 0:
            raise Failed(f"cannot copy {os.path.basename(program)} to {self.name}: {process.why()}")

    def remove_folder(self):
        """Whether it is gone."""
        if self.folder is None:
            return True
        process, _ = output_of(self.name, self.command('rm -rf -- "$1"', self.folder))
        if process.status != 0:
            note(f"left on {self.name}: {self.folder} ({process.why()})")
        return process.status == 0


# ---------------------------------------------------------------- the programs to copy


def build(for_others, folder):
    """Builds both programs, and returns their files."""
    note("== building the programs")
    if for_others:
        command = ["docker", "build", "-f", f"{ROOT}/deploy/scaling/Dockerfile", "--output", folder, ROOT]
        process, _ = output_of("docker", command, stderr=None, env={**os.environ, "DOCKER_BUILDKIT": "1"})
        programs = [f"{folder}/rations-server", f"{folder}/scaling"]
    else:
        command = ["cargo", "build", "--locked", "--release", "--message-format=json-render-diagnostics"]
        command += ["-p", "rations-server", "--bin", "rations-server", "-p", "rations-client", "--example", "scaling"]
        process, lines = output_of("cargo", command, stderr=None, cwd=ROOT)
        files = filter(None, (json.loads(line).get("executable") for line in lines if line.startswith("{")))
        programs = sorted(files, key=os.path.basename)  # `rations-server` and `scaling`
    if process.status != 0:
        raise Failed("the programs cannot be built")
    return programs


# ---------------------------------------------------------------- a step


class Measurement:
    def __init__(self, numbers, address, server, clients):
        self.numbers = numbers
        self.address = f"[{address}]" if ":" in address else address
        self.server = server
        self.machines = clients
        self.servers = []
        self.clients = []
        # By step and call: the calls per second of each run, and the CPU use of the busiest client in any of them.
        self.rates = collections.defaultdict(list)
        self.busiest = collections.Counter()

    def start(self, step):
        cpus = [self.server.cpus[n * step.cores:][:step.cores] for n in range(step.partitions)]
        note(f"== {step}, on the CPUs {' and '.join(','.join(own) for own in cpus)}")
        peers = [f"{self.address}:{self.numbers['PORT'] + n}" for n in range(step.partitions)]
        for n, (own, peer) in enumerate(zip(cpus, peers)):
            command = self.server.command(
                SERVE, self.server.folder, ",".join(own), f"server-{n}.log", "--listen", peer,
                "--partition", str(n), "--partitions", str(step.partitions), "--partition-peers", ";".join(peers),
            )
            self.servers.append(Process(f"the server of partition {n}", command))
        calls = self.numbers["CALLS_PER_CORE"] * step.partitions * step.cores
        for n, machine in enumerate(self.machines):
            share = calls // len(self.machines) + (n < calls % len(self.machines))
            first = self.numbers["RECORDS"] * n // len(self.machines)
            command = machine.command(
                'exec "$1/scaling" "$2" "$3" "$4" "$5"', machine.folder, ",".join(peers), str(share),
                str(self.numbers["RECORDS"]), str(first),
            )
            self.clients.append(Process(f"client {n + 1} on {machine.name}", command))

    def stop(self):
        """Whether all servers and clients have ended."""
        clients_ended = stop(self.clients)
        servers_ended = stop(self.servers)
        self.clients, self.servers = [], []
        return clients_ended and servers_ended

    def ended(self, process):
        """Fails because a program has ended."""
        # A server that dies takes the calls of the clients along, and is what matters.
        until = time.monotonic() + 1
        while process not in self.servers:
            other, line = next_event(until)
            if other is None:
                break
            if line is None and other in self.servers:
                process = other
        said = process.said()
        raise Failed(f"{process.what} has ended: {process.why()}", said if "\n" in said else "")

    def hear(self, clients, word, limit=None):
        """Waits until each of the clients has said the word, and returns what they said after it."""
        until = None if limit is None else time.monotonic() + limit
        answers = {}
        while len(answers) < len(clients):
            process, line = next_event(until)
            if process is None:
                silent = next(client for client in clients if client not in answers)
                raise Failed(f"{silent.what} does not answer")
            if process not in self.clients and process not in self.servers:
                continue  # It belonged to a step before.
            if line is None:
                self.ended(process)
            first, _, rest = line.partition(" ")
            if first == word and process in clients:
                answers[process] = rest
        return [answers[client] for client in clients]

    def tell(self, line):
        for client in self.clients:
            client.tell(line)

    def rate(self, step, call):
        """Measures one rate once."""
        secs = self.numbers["SECS"]
        self.tell(f"run {call} {secs}")
        self.hear(self.clients, "done", secs + CALL_LIMIT)
        self.tell("stop")
        answers = [map(int, answer.split()) for answer in self.hear(self.clients, "counted", CALL_LIMIT)]
        counts, busy = zip(*answers)
        if sum(counts) == 0:
            raise Failed(f"{step}: no call ({call}) ended within {secs} s; try more SECS or fewer RECORDS")
        self.busiest[step, call] = max(self.busiest[step, call], *busy)
        return sum(counts) / secs

    def measure(self, step):
        self.start(step)
        self.hear(self.clients, "ready", START_LIMIT)
        self.clients[0].tell("load")
        self.hear(self.clients[:1], "loaded")
        runs = self.numbers["RUNS"]
        for run in range(1, runs + 1):
            for call in CALLS:
                rate = self.rate(step, call)
                self.rates[step, call].append(rate)
                note(f"   {step}, run {run} of {runs}, {call}: {shown(rate)} calls/s")
        if not self.stop():
            raise Failed(f"{step}: a server or a client does not stop")


# ---------------------------------------------------------------- the report


def shown(rate):
    return f"{rate:.0f}" if rate >= 100 else f"{rate:.3g}"


def table(measured, corner, columns):
    """Prints a table with a column for each pair of a name and a step."""
    print(f"\n| {corner} | {' | '.join(name for name, _ in columns)} |")
    print(f"|---|{'---:|' * len(columns)}")
    for call, name in CALLS.items():
        cells = []
        for _, step in columns:
            mark = "*" if measured.busiest[step, call] > BUSY else ""
            cells.append(shown(statistics.median(measured.rates[step, call])) + mark)
        print(f"| {name} | {' | '.join(cells)} |")


def report(texts, measured, steps, of_cores, of_partitions):
    print("Settings: " + " ".join(f"{name}={text}" for name, text in texts.items()) + "\n")
    print(f"- Server, {measured.server.name}: {measured.server.facts}")
    for n, machine in enumerate(measured.machines, 1):
        print(f"- Client {n}, {machine.name}: {machine.facts}")
    print()
    for step in steps:
        print(f"- Busiest client, {step}: {max(measured.busiest[step, call] for call in CALLS) / 10:g} %")
    table(measured, "Calls per second", [(count_of(step.cores, "core"), step) for step in of_cores])
    each = count_of(of_partitions[0].cores, "core")
    columns = [(count_of(step.partitions, "partition"), step) for step in of_partitions]
    table(measured, f"Calls per second, {each} for each partition", columns)
    if any(busy > BUSY for busy in measured.busiest.values()):
        print("\n`*` A client machine was more than 80 % busy, so it may be the limit and not the server.")


# ---------------------------------------------------------------- all of it


def prepare(numbers, texts, steps, machines):
    """Checks everything that can be checked before a server starts. Returns the folder with the programs, if any."""
    server = machines[texts["SERVER"]]
    programs = None
    if os.environ.get("BIN_DIR"):
        folder = os.path.abspath(os.environ["BIN_DIR"])
        programs = [f"{folder}/rations-server", f"{folder}/scaling"]
        for program in programs:
            if not os.access(program, os.X_OK) or not os.path.isfile(program):
                raise Refused(f"BIN_DIR has no program {os.path.basename(program)}: {folder}")
    others = set(machines) != {"local"}
    tools = ["ssh"] if others else []
    if programs is None:
        tools.append("docker" if others else "cargo")
    for tool in tools:
        if shutil.which(tool) is None:
            raise Refused(f"need {tool} on the PATH")

    note("== looking at the machines")
    own = {"arm64": "aarch64"}.get(platform.machine(), platform.machine())
    for machine in machines.values():
        machine.look(["lscpu", "taskset"] if machine is server else ["lscpu"])
        if programs is None and machine.processor != own:
            raise Refused(f"{machine.name} has a processor of the type {machine.processor}, and this PC {own}")
    largest = max(steps, key=lambda step: step.partitions * step.cores)
    needed = largest.partitions * largest.cores
    if needed > len(server.cpus):
        names = "CORES" if largest.cores in numbers["CORES"] and largest.partitions == 1 else (
            "PARTITIONS times CORES_PER_PARTITION")
        raise Refused(f"{names} needs {needed} physical cores, and {server.name} has {len(server.cpus)} to use")
    last = numbers["PORT"] + max(step.partitions for step in steps) - 1
    if last > 65535:
        raise Refused(f"PORT is too high: the last partition would have {last}")
    taken = sorted(server.listens.intersection(range(numbers["PORT"], last + 1)))
    if taken:
        raise Refused(f"PORT: another program on {server.name} listens on {taken[0]}")
    return programs


def main():
    texts, numbers = settings()
    of_cores = [Step(1, cores) for cores in numbers["CORES"]]
    of_partitions = [Step(partitions, numbers["CORES_PER_PARTITION"]) for partitions in numbers["PARTITIONS"]]
    # What is in both tables is measured once.
    steps = list(dict.fromkeys(of_cores + of_partitions))
    clients = texts["CLIENTS"].split(",")
    machines = {name: Machine(name) for name in [texts["SERVER"], *clients]}

    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda *_: EVENTS.put((None, None)))
    programs = prepare(numbers, texts, steps, machines)
    server = machines[texts["SERVER"]]
    measured = Measurement(numbers, texts["SERVER_ADDR"], server, [machines[name] for name in clients])
    with tempfile.TemporaryDirectory(prefix="rations-scaling.") as folder:
        try:
            if programs is None:
                programs = build(set(machines) != {"local"}, folder)
            note("== copying the programs")
            for machine in machines.values():
                machine.make_folder()
                if machine is server:
                    machine.copy(programs[0])
                if machine in measured.machines:
                    machine.copy(programs[1])
            for step in steps:
                measured.measure(step)
        finally:
            for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                signal.signal(number, signal.SIG_IGN)
            # An interrupt that came meanwhile changes nothing any more.
            clean = measured.stop()
            for machine in machines.values():
                clean = remove(machine) and clean
    if not clean:
        raise Failed("not everything that was started or copied could be removed")
    report(texts, measured, steps, of_cores, of_partitions)


def remove(machine):
    while True:
        try:
            return machine.remove_folder()
        except Interrupted:
            pass


if __name__ == "__main__":
    try:
        main()
    except Refused as why:
        note(str(why))
        sys.exit(2)
    except Failed as why:
        note(f"SCALING FAIL: {why}")
        if why.details:
            note(why.details)
        sys.exit(1)
    except Interrupted:
        note("interrupted")
        sys.exit(130)
