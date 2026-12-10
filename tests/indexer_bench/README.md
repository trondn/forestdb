# forestdb_indexer_bench

A benchmark which runs the workload of the Couchbase secondary indexer
(GSI) with its ForestDB storage, through the public C API. It is the
benchmarking counterpart of `tests/indexer_workload` (which checks
correctness through the indexer's Go bindings): the C calls, their
order, the handles and the settings are the ones the indexer uses
(`indexing/secondary/indexer/forestdb_*.go`).

The program uses only the part of the C API which is common to the old
(pre modernization) and the current library, and links only against the
shared library. The public structures (`fdb_config`, `fdb_kvs_info`,
`fdb_file_info`, the snapshot markers, ...) have the same layout in
both, so **the very same binary can be run against either library**.
That keeps the benchmark code, compiler and flags out of the comparison:
only the library differs.

## What it does

Every partition (index) is a ForestDB file opened like `fdbSlice`
does: `FDB_DRB_ASYNC`, WAL threshold 4096, `max_writer_lock_prob` 20,
`num_keeping_headers` = rollback points + 1, a 256 MiB buffer cache, and
three file handles (writes, compaction, read only for the statistics)
with the KV stores `main` (index entries, empty values), `back` (docid
-> index entry, not for primary indexes) and `default` (the list of
persisted snapshots).

1. **load**: the initial index build. One writer thread per partition
   inserts all documents in random order (back index lookup miss, back
   index set, main index set), creating an in-memory snapshot every
   200ms and committing a persisted snapshot every 5s, as the timekeeper
   does. No scans (the index isn't queryable yet).
2. **mutate**: the incremental phase, for `--duration`. The writers
   apply a stream of mutations of random documents (75% upserts with
   a new key, 10% unchanged upserts, 5% upserts with a "missing" key,
   10% deletes) like `insertSecIndex()` / `insertPrimaryIndex()` /
   `delete()`, at full speed or at `--rate` mutations/s per partition.
   Concurrently:
   * reader threads clone the latest snapshot and scan it with an
     iterator, like `ForestDBIterator` and `fdbSnapshot.Iterate()`
     (iterator started at the low key, a pre-allocated document, stop
     past the high key): equality scans (one secondary value) and range
     scans, plus full scans with `--full-scan-pct` (off by default,
     as a full scan of a large index takes long enough to dominate the
     readers' time);
   * a compactor thread per partition checks the fragmentation (on the
     read only handle) and compacts with `fdb_compact_upto()` up to the
     newest snapshot marker older than the oldest persisted snapshot,
     like `fdbSlice.Compact()`, then reopens the read only handle.
3. **end**: a final persisted snapshot, everything is closed, the files
   are reopened (timed, as after an indexer restart) and the number of
   index entries is verified.

Any error returned by ForestDB (or a wrong number of index entries) is
reported and makes the run fail, as the numbers aren't valid then.

Not part of the benchmark: rollbacks and restarts (rare in production,
and `tests/indexer_workload` covers them), array indexes and the
indexer's own overhead (queues, encoding).

## Output

For every phase: mutations/s and the latency distribution of a mutation,
of in-memory and persisted snapshots and of the commits, the scans/s and
scanned keys/s with the latency per scan kind, the compactions, and the
CPU time. At the end: reopen time, file size, peak RSS and buffer cache
use. `--json FILE` writes all of it to a file.

## Comparing two libraries

1. Build the benchmark (`ninja -C ../build forestdb_indexer_bench`), and
   get the library to compare with, for example:
   * the `lib` directory of an installed Couchbase Server (the shipped
     library, with jemalloc); or
   * a build of the old source (`couchbase/master`, the merge base of
     this branch being `f0a9519c`) in another server source tree.

   Use the same build type for both (a shipped server is
   `RelWithDebInfo`), otherwise the comparison measures the compiler
   flags.
2. Run the same binary against both libraries, a few times each, with
   the same options (the seed is fixed by default, so the runs do the
   same work):

       cd ../build/forestdb/tests/indexer_bench
       for run in 1 2 3; do
         ./forestdb_indexer_bench --json new-$run.json
         LD_LIBRARY_PATH=/opt/couchbase/lib \
           ./forestdb_indexer_bench --json old-$run.json
       done

   (`DYLD_LIBRARY_PATH` on macOS.) Check the `library:` line at the
   start of the output: it shows which library was actually loaded.
3. Compare (medians of the runs):

       compare.py old-*.json -- new-*.json

Use a quiet machine, put `--dir` on the disk you care about, and note
that the file system cache matters: compare datasets which fit the
buffer cache with ones which don't (`--docs`, `--buffercache`).

## Scenarios worth running

| Scenario                                                      | Options                                         |
| ------------------------------------------------------------- | ----------------------------------------------- |
| Defaults (4 partitions x 250k docs, max rate, 2 readers each) |                                                 |
| Write throughput only                                         | `--readers 0`                                   |
| Latency under a steady load                                   | `--rate 5000` (per partition)                   |
| Read heavy                                                    | `--rate 2000 --readers 8`                       |
| With full scans                                               | `--full-scan-pct 2`                             |
| Many small indexes                                            | `--partitions 16 --docs 50000`                  |
| Primary indexes                                               | `--primary 4`                                   |
| More than the buffer cache                                    | `--docs 2000000 --buffercache 64M`              |
| Compaction heavy                                              | `--persist 1s --compact-check 1s --min-frag 10` |
| Long run                                                      | `--duration 30m`                                |

Compaction needs a snapshot marker older than the oldest persisted
snapshot, so it can only start after `--maxrollbacks` + 1 persisted
snapshots (30s with the default 5s interval); the `no marker` count
of the compaction statistics shows how often that wasn't the case.
With the writers at full speed a compaction can take a long time, as
`max_writer_lock_prob` lets the writers continue while it catches up.

Use `--help` for all options.
