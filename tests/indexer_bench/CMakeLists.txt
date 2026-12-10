# A benchmark running the workload of the Couchbase secondary indexer
# through the public C API (see indexer_bench.cc and README.md). It links
# against the shared library only, so the same binary can be run against
# another build of libforestdb to compare them.
cb_add_test_executable(forestdb_indexer_bench indexer_bench.cc)
target_link_libraries(forestdb_indexer_bench PRIVATE forestdb fmt::fmt
                      ${PTHREAD_LIB} ${CMAKE_DL_LIBS})

# A short smoke run, so the benchmark keeps working
add_test(NAME forestdb_indexer_bench
         COMMAND forestdb_indexer_bench --partitions 2 --primary 1
                 --docs 5000 --keyspace 500 --duration 3s --persist 1s
                 --compact-check 1s --min-frag 0 --keepheaders 20
                 --full-scan-pct 5
                 --stats 0 --dir indexer_bench.data
         WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR})
set_tests_properties(forestdb_indexer_bench PROPERTIES TIMEOUT 300)
