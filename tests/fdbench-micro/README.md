# fdbench-micro
forestdb micro benchmark testing

The benchmark is built as part of the `forestdb_everything` target in
the Couchbase Server build (run from the root of the repository):

```bash
ninja -C ../build forestdb_everything
cd ../build/forestdb/tests/fdbench-micro
./fdb_microbench
```
