cb_add_test_executable(fdb_functional_test
               fdb_functional_test.cc
               functional_util.cc)
target_link_libraries(fdb_functional_test forestdb_objects)

cb_add_test_executable(fdb_extended_test
               fdb_extended_test.cc
               functional_util.cc)
target_link_libraries(fdb_extended_test forestdb_objects)

cb_add_test_executable(compact_functional_test
               compact_functional_test.cc
               functional_util.cc)
target_link_libraries(compact_functional_test forestdb_objects)

cb_add_test_executable(iterator_functional_test
               iterator_functional_test.cc
               functional_util.cc)
target_link_libraries(iterator_functional_test forestdb_objects)

cb_add_test_executable(mvcc_functional_test
               mvcc_functional_test.cc
               functional_util.cc)
target_link_libraries(mvcc_functional_test forestdb_objects)

cb_add_test_executable(multi_kv_functional_test
               multi_kv_functional_test.cc
               functional_util.cc)
target_link_libraries(multi_kv_functional_test forestdb_objects)

cb_add_test_executable(big_concurrency_test
               big_concurrency_test.cc)
target_link_libraries(big_concurrency_test forestdb_test_fs forestdb_objects)

cb_add_test_executable(big_compaction_test
               big_compaction_test.cc)
target_link_libraries(big_compaction_test forestdb_test_fs forestdb_objects)

cb_add_test_executable(staleblock_test
               staleblock_test.cc
               functional_util.cc)
target_link_libraries(staleblock_test forestdb_objects)

# add test target
forestdb_add_test(fdb_functional_test)
forestdb_add_test(fdb_extended_test)
forestdb_add_test(compact_functional_test)
forestdb_add_test(iterator_functional_test)
forestdb_add_test(mvcc_functional_test)
forestdb_add_test(multi_kv_functional_test)
forestdb_add_test(staleblock_test)


add_custom_target(functional_tests
    COMMAND ctest
)
