#!/usr/bin/env python3
"""Prints how long a cluster took to grow, for grow.sh. Fails if a time is missing, if the pods were not deleted
while the keys moved, or if no write was refused before the last split was over.

Usage: grow_times.py LOOKS READY LOG HELD WRITTEN DELETED
  LOOKS    the output of `records watch`
  READY    lines of Unix milliseconds, StatefulSet, replicas and ready replicas
  LOG      the log of the controller
  HELD     the records of each partition at the end, separated by spaces
  WRITTEN  the output of `records write`
  DELETED  when the pods were deleted, in Unix milliseconds
"""

import collections
import re
import sys

THRESHOLD = 0.7  # the default of autoGrow.thresholdPercent
TOGETHER = (2, 3)  # the partitions that relieve the two that fill together
LAST = 4  # the partition that is added while pods die
MIB = 1 << 20

Look = collections.namedtuple("Look", "at data guard slots to cleaning")


def fail(what):
    sys.exit(f"FAIL: {what}")


def read_looks(path):
    looks = collections.defaultdict(list)
    for line in open(path):
        fields = line.split()
        if len(fields) == 10:  # not the last line, if it was cut
            at, partition, data, guard, slots, to, _, cleaning, _, _ = fields
            looks[int(partition)].append(Look(int(at), int(data), int(guard), int(slots), to, cleaning == "1"))
    return looks


def first(what, times):
    found = next(iter(times), None)
    if found is None:
        fail(f"no time at which {what}")
    return found


def grown(looks, ready, new):
    """The partition that was split for `new`, when that one was nearly full, and when each step that followed was."""
    moved = first(f"partition {new} got slots", (look.at for look in looks[new] if look.slots > 0))
    gave = [p for p in looks if any(look.to == str(new) for look in looks[p])]
    if not gave:  # The split was shorter than the time between two looks.
        def slots(partition, late):
            return [look.slots for look in looks[partition] if (look.at >= moved) == late]
        gave = [p for p in looks if p != new and slots(p, False) and slots(p, True)[0] < slots(p, False)[-1]]
    if len(gave) != 1:
        fail(f"partition {new} got its slots from {gave}")
    old = looks[gave[0]]
    before = [look for look in old if look.at < moved and look.guard]
    # The last time that it was not above the threshold.
    low = [look.at for look in before if look.data <= look.guard * THRESHOLD]
    full = first(f"partition {gave[0]} was nearly full", (look.at for look in before if not low or look.at > low[-1]))
    name = f"split-p{new}"
    # A StatefulSet is there before the number of its ready pods is.
    made = first(f"{name} was made", (int(line[0]) for line in ready if line[1] == name))
    up = first(f"the pods of {name} were ready", (int(l[0]) for l in ready if l[1] == name and len(l) == 4 and l[2] == l[3]))

    def rests(at):
        near = [look for p in (gave[0], new) for look in looks[p] if at <= look.at <= at + 1000]
        return near and all(look.to == "-" and not look.cleaning for look in near)

    freed = first(f"the memory of partition {gave[0]} was free", (look.at for look in old if look.at >= moved and rests(look.at)))
    data = [next(look.data for look in reversed(before)), next(look.data for look in old if look.at >= freed)]
    return gave[0], full, (made, up, moved, freed), data


def refused_until(path, at):
    """How many writes were refused by then."""
    lines = (re.match("([0-9]+) [0-9]+ acknowledged, ([0-9]+) refused", line) for line in open(path))
    return max((int(line[2]) for line in lines if line and int(line[1]) <= at), default=0)


def main():
    looks, held = read_looks(sys.argv[1]), [int(n) for n in sys.argv[4].split()]
    ready = [line.split() for line in open(sys.argv[2])]
    log = open(sys.argv[3]).read()
    guard = looks[0][-1].guard
    print(f"The guard refuses new data above {guard / MIB:.0f} MiB, nearly full is above {guard * THRESHOLD / MIB:.0f} MiB.")
    for new in sorted(p for p in looks if p > 1):
        empty = [look.data for look in looks[new] if look.slots == 0 and look.guard and all(
            other.to == "-" for p in looks for other in looks[p] if other.at == look.at)]
        seen = re.search(f"partition {new} holds ([0-9]+) bytes without any records", log)
        if not seen and new in TOGETHER:  # Later the script deletes the controller.
            fail(f"the controller has not looked at partition {new} before its split")
        if not empty:
            fail(f"no look at partition {new} before its split")
        saw = f"saw {int(seen[1]) / MIB:.1f} MiB" if seen else "has not looked at it then"
        print(f"Partition {new} held {empty[-1] / MIB:.1f} MiB before it got slots, "
              f"{100 * empty[-1] / guard:.1f}% of the guard's threshold; the controller {saw}.")
    print()
    print("Seconds since the partition that is split was nearly full:")
    print("| New | From | Added | Pods ready | Keys moved | Memory free | Data of the old one |")
    print("|---|---|---:|---:|---:|---:|---:|")
    steps = {}
    for new in sorted(p for p in looks if p > 1):
        old, full, times, data = grown(looks, ready, new)
        steps[new] = full, times
        cells = " | ".join(f"{(at - full) / 1000:.0f}" for at in times)
        note = "" if new in TOGETHER else " (pods died)"
        print(f"| {new}{note} | {old} | {cells} | {data[0] / MIB:.0f} to {data[1] / MIB:.0f} MiB |")
    print()

    made, _, moved, freed = steps[LAST][1]
    deleted = int(sys.argv[6])
    if deleted >= moved:
        fail(f"the pods were deleted {(deleted - moved) / 1000:.1f} s after the keys had moved")
    refused = refused_until(sys.argv[5], moved)
    if not refused:
        fail(f"no write was refused before partition {LAST} had its keys: write faster")
    print(f"The pods were deleted {(moved - deleted) / 1000:.1f} s before the keys moved to partition {LAST}. It had them "
          f"{(moved - made) / 1000:.0f} s after it was added, and the memory was free after {(freed - made) / 1000:.0f} s.")
    print(f"{refused} writes were refused before partition {LAST} had its keys.")

    one, other = (steps[new] for new in TOGETHER)
    print(f"Partition {TOGETHER[1]} was added {abs(other[1][0] - one[1][0]) / 1000:.0f} s after partition {TOGETHER[0]}; "
          f"theirs were nearly full {abs(other[0] - one[0]) / 1000:.0f} s apart.")
    # As if both had been nearly full at the same moment, the earlier of the two.
    longest = (max(one[1][-1], other[1][-1]) - min(one[0], other[0])) / 1000
    room = guard * (1 - THRESHOLD)
    record = sum(looks[p][-1].data for p in range(len(held))) / sum(held)
    rate = room / longest
    print(f"Two that are nearly full at the same moment have {room / MIB:.1f} MiB of room each, and the memory of both is "
          f"free after up to {longest:.0f} s: each may get {rate / 1024:.0f} KiB of data a second, {rate / record:.0f} of "
          f"these records ({record:.0f} bytes).")


main()
