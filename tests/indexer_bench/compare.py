#!/usr/bin/env python3
#
#     Copyright 2026-Present Couchbase, Inc.
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

"""Compare the JSON results of forestdb_indexer_bench runs.

Usage: compare.py BASELINE.json [BASELINE2.json ...] -- NEW.json [...]
       compare.py BASELINE.json NEW.json

When several files are given for a side, the median of each metric is
used (run the benchmark a few times; single runs are noisy).
"""

import json
import statistics
import sys

# (label, path in the JSON, True if higher is better, divisor for the
# unit in the label)
METRICS = [
    ("load: mutations/s", "load.mutations_per_sec", True, 1),
    ("load: mutation p99 (us)", "load.mutation_latency.p99_ns", False, 1e3),
    ("load: commit mean (ms)", "load.commit.mean_ns", False, 1e6),
    ("load: cpu user (s)", "load.cpu_user_sec", False, 1),
    ("load: cpu system (s)", "load.cpu_system_sec", False, 1),
    ("mutate: mutations/s", "mutate.mutations_per_sec", True, 1),
    ("mutate: mutation mean (us)", "mutate.mutation_latency.mean_ns", False, 1e3),
    ("mutate: mutation p50 (us)", "mutate.mutation_latency.p50_ns", False, 1e3),
    ("mutate: mutation p99 (us)", "mutate.mutation_latency.p99_ns", False, 1e3),
    ("mutate: mutation p99.9 (us)", "mutate.mutation_latency.p99_9_ns", False, 1e3),
    ("mutate: mutation max (ms)", "mutate.mutation_latency.max_ns", False, 1e6),
    ("mutate: inmem snapshot p99 (us)", "mutate.inmem_snapshot.p99_ns", False, 1e3),
    ("mutate: commit mean (ms)", "mutate.commit.mean_ns", False, 1e6),
    ("mutate: commit p99 (ms)", "mutate.commit.p99_ns", False, 1e6),
    ("mutate: scans/s", "mutate.scans.scans_per_sec", True, 1),
    ("mutate: scanned keys/s", "mutate.scans.keys_per_sec", True, 1),
    ("mutate: scan open p99 (us)", "mutate.scans.open.p99_ns", False, 1e3),
    ("mutate: equality p50 (us)", "mutate.scans.equality.latency.p50_ns", False, 1e3),
    ("mutate: equality p99 (us)", "mutate.scans.equality.latency.p99_ns", False, 1e3),
    ("mutate: range p50 (us)", "mutate.scans.range.latency.p50_ns", False, 1e3),
    ("mutate: range p99 (us)", "mutate.scans.range.latency.p99_ns", False, 1e3),
    ("mutate: full p50 (ms)", "mutate.scans.full.latency.p50_ns", False, 1e6),
    ("mutate: compactions", "mutate.compaction.compactions", True, 1),
    ("mutate: compaction mean (s)", "mutate.compaction.duration.mean_ns", False, 1e9),
    ("mutate: cpu user (s)", "mutate.cpu_user_sec", False, 1),
    ("mutate: cpu system (s)", "mutate.cpu_system_sec", False, 1),
    ("end: reopen (ms)", "end.reopen_sec", False, 1e-3),
    ("end: file size (MiB)", "end.file_bytes_final", False, 1024 * 1024),
    ("end: peak RSS (MiB)", "end.peak_rss_bytes", False, 1024 * 1024),
]


def lookup(result, path):
    value = result
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return None
        value = value[part]
    return value


def median(results, path, divisor):
    values = [lookup(result, path) for result in results]
    values = [value / divisor for value in values if value is not None]
    return statistics.median(values) if values else None



def number(value):
    if value is None:
        return ""
    return f"{value:.2f}" if abs(value) < 100 else f"{value:.0f}"


def load(files):
    results = []
    for name in files:
        with open(name) as file:
            results.append(json.load(file))
    return results


def main(argv):
    if "--" in argv:
        split = argv.index("--")
        old_files, new_files = argv[:split], argv[split + 1:]
    elif len(argv) == 2:
        old_files, new_files = argv[:1], argv[1:]
    else:
        print(__doc__, file=sys.stderr)
        return 2
    if not old_files or not new_files:
        print(__doc__, file=sys.stderr)
        return 2
    old, new = load(old_files), load(new_files)

    for side, results in (("baseline", old), ("new", new)):
        libraries = sorted({result.get("library", "?") for result in results})
        print(f"{side}: {', '.join(libraries)} ({len(results)} runs)")
    options = {json.dumps(result.get("options"), sort_keys=True)
               for result in old + new}
    if len(options) > 1:
        print("WARNING: the runs used different options")
    errors = sum(lookup(result, "end.errors") or 0 for result in old + new)
    if errors:
        print(f"WARNING: the runs reported {errors} errors")
    print()
    print(f"{'metric':<34} {'baseline':>12} {'new':>12} {'change':>9}")
    for label, path, higher_is_better, divisor in METRICS:
        before = median(old, path, divisor)
        after = median(new, path, divisor)
        if before is None and after is None:
            continue
        change = ""
        if before and after is not None:
            delta = (after - before) / before * 100
            better = delta > 0 if higher_is_better else delta < 0
            mark = "+" if better else "-" if delta != 0 else " "
            change = f"{delta:+.1f}% {mark}"
        print(f"{label:<34} {number(before):>12} {number(after):>12} "
              f"{change:>9}")
    print("\n(+ is an improvement, - a regression)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
