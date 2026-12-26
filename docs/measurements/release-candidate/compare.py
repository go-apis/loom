"""Print a table of the medians and ranges in bench.sh's old.txt and new.txt."""
import collections
import re
import statistics
import sys


def read(path):
    seen = collections.defaultdict(list)
    for line in open(path):
        if m := re.match(r"Benchmark(\S+?)-\d+\s+\d+\s+(.*)", line):
            seen[m[1]].append({u: float(v) for v, u in re.findall(r"([\d.]+) (\S+)", m[2])})
    return seen


def cell(values, scale):
    v = [x / scale for x in values]
    spread = 100 * statistics.stdev(v) / statistics.mean(v)
    return f"{statistics.median(v):,.2f} ({min(v):,.2f} to {max(v):,.2f}, {spread:.0f}%)"


old, new = (read(f"{sys.argv[1]}/{b}.txt") for b in ("old", "new"))
print("| Benchmark | Unit | v0.223.0 | Candidate | Change of the median |\n| --- | --- | --- | --- | --- |")
for name in old:
    unit, scale, label = ("timers/s", 1, "timers/s") if name.startswith("Timers") else ("ns/op", 1e6, "ms")
    a, b = ([r[unit] for r in side[name]] for side in (old, new))
    change = 100 * (statistics.median(b) / statistics.median(a) - 1)
    print(f"| {name} | {label} | {cell(a, scale)} | {cell(b, scale)} | {change:+.0f}% |")
