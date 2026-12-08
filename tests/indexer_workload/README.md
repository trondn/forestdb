# forestdb_indexer_workload

A test program which uses ForestDB the way the Couchbase secondary
indexer (GSI) does with its ForestDB storage, through the same Go
bindings, and verifies everything it reads against a model of the
expected content.

The `fdb` package is a copy of the indexer's Go bindings
(`indexing/secondary/fdb`), without its dependencies on the rest of the
indexer.

## What it does

Every partition (index) is a ForestDB file, opened like the indexer does
(`DRB_ASYNC`, a WAL threshold of 4096, `max_writer_lock_prob` 20 and
`num_keeping_headers` set to the number of rollback points + 1), with
three file handles: one for the writes, one for the compaction and a
read only one for the statistics. The file has three KV stores: `main`
(the index entries, with empty values), `back` (docid -> index key; not
for primary indexes) and `default` (the list of persisted snapshots).

* A single writer goroutine per partition applies a stream of document
  mutations (upserts, unchanged upserts, upserts of a "missing" key and
  deletes) like the indexer's `insertSecIndex()`, `insertPrimaryIndex()`
  and `delete()`, and checks every back index lookup against the model.
* A timekeeper pauses the writer to create an in-memory snapshot
  every `-inmem` interval and a persisted (committed) snapshot every
  `-persist` interval, and from time to time rolls the partition
  back to one of the persisted snapshots (or to zero), or restarts it
  (closes and reopens all handles and recovers to the latest persisted
  snapshot).
* Concurrent readers clone the latest snapshot and run full, range and
  seek scans with iterators, checking the result against the content of
  the model when the snapshot was created.
* A compactor compacts the file with `fdb_compact_upto()` up to the
  newest snapshot marker older than the oldest persisted snapshot,
  while the writer and the readers continue, and cancels some of the
  compactions.
* At the end everything is committed and closed, and every partition is
  reopened and verified.

## Running it

It is built (as `forestdb_indexer_workload`) by the Couchbase Server
build, and a short run with the indexer's settings is registered with
ctest:

    cd ../build/forestdb && ctest -R forestdb_indexer_workload --output-on-failure

From the command line (in the build tree the library path must be set):

    cd ../build/forestdb/tests/indexer_workload
    LD_LIBRARY_PATH=../.. ./forestdb_indexer_workload -duration 10m -v

(`DYLD_LIBRARY_PATH` on macOS.)

Use `-help` for all options. The most useful ones:

| Option                    | Default           |                                                                |
| ------------------------- | ----------------- | -------------------------------------------------------------- |
| `-duration`               | 30s               | how long to run                                                |
| `-partitions`, `-primary` | 4, 1              | number of partitions, and how many of them are primary indexes |
| `-docs`, `-keyspace`      | 20000, 2000       | documents per partition and distinct secondary key values      |
| `-readers`                | 4                 | concurrent readers per partition                               |
| `-inmem`, `-persist`      | 200ms, 5s         | snapshot intervals (the indexer's defaults)                    |
| `-compact`, `-cancel`     | 3s, 0.25          | compaction interval and probability of cancelling it           |
| `-rollback`, `-restart`   | 10s, 15s          | average rollback and restart interval (0 disables)             |
| `-keepheaders`            | `-maxrollbacks`+1 | DB headers kept by ForestDB (the indexer's setting)            |
| `-seed`                   | random            | random seed (printed at start)                                 |

A failing run exits with status 1 and prints the seed. Note that the
runs are not completely reproducible from the seed, as the goroutines
run concurrently.

## Known problems

With the indexer's settings compaction is rarely possible, as ForestDB
only keeps `-maxrollbacks`+1 headers (and also writes headers when
it flushes the WAL), so there is seldom a snapshot marker older than
the oldest persisted snapshot. With more headers kept (for example
`-keepheaders 20`) compaction runs regularly.

Compaction alone then works (this used to lose data, until the
tombstones were kept in the delta phase of `fdb_compact_upto()`):

    ./forestdb_indexer_workload -duration 20s -partitions 2 -primary 0 \
        -persist 1s -compact 1s -keepheaders 20 -rollback 0 -restart 0

But combined with rollbacks or restarts the program still finds errors,
so this isn't registered with ctest until they are fixed:

* With rollbacks (`-restart 0`), rolling back to a persisted snapshot
  fails with `FDB_RESULT_NO_DB_INSTANCE` after a compaction, although
  its commit marker existed before the rollback, and the back index has
  wrong entries.
* With restarts (`-rollback 0`), which also roll back to the latest
  persisted snapshot, the main and back index have wrong content
  afterwards.

Both are probably the same problem with rolling back a file which has
been compacted with `fdb_compact_upto()`.

For example:

    ./forestdb_indexer_workload -duration 30s -partitions 2 -primary 0 \
        -persist 1s -compact 1s -keepheaders 20 -restart 0
