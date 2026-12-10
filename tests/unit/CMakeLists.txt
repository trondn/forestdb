if (NOT TARGET GTest::gtest)
    find_package(GTest REQUIRED CONFIG)
endif()

cb_add_test_executable(forestdb_unit_tests
                       unit_test_main.cc
                       adaptive_mutex_gtest.cc
                       bcache_gtest.cc
                       block_lock_table_gtest.cc
                       btree_kv_gtest.cc
                       btree_str_kv_gtest.cc
                       btreeblock_gtest.cc
                       docio_gtest.cc
                       exception_barrier_gtest.cc
                       filemgr_gtest.cc
                       hash_gtest.cc
                       hbtrie_gtest.cc
                       intrusive_gtest.cc
                       raii_utils_gtest.cc
                       state_guards_gtest.cc
                       system_resource_stats_gtest.cc
                       ${ROOT_SRC}/blockcache.cc
                       ${ROOT_SRC}/btree.cc
                       ${ROOT_SRC}/btree_fast_str_kv.cc
                       ${ROOT_SRC}/btree_kv.cc
                       ${ROOT_SRC}/btree_str_kv.cc
                       ${ROOT_SRC}/btreeblock.cc
                       ${ROOT_SRC}/checksum.cc
                       ${ROOT_SRC}/docio.cc
                       ${ROOT_SRC}/filemgr.cc
                       ${ROOT_SRC}/filemgr_ops.cc
                       ${ROOT_SRC}/hash_functions.cc
                       ${ROOT_SRC}/hbtrie.cc
                       ${ROOT_SRC}/kvs_stat.cc
                       ${ROOT_SRC}/version.cc
                       ${ROOT_SRC}/wal.cc
                       ${ROOT_UTILS}/crc32.cc
                       ${ROOT_UTILS}/debug.cc
                       ${ROOT_UTILS}/system_resource_stats.cc
                       ${ROOT_UTILS}/time_utils.cc)
target_link_libraries(forestdb_unit_tests
                      forestdb_platform
                      ${PTHREAD_LIB}
                      ${LIBM}
                      ${SNAPPY_LIBRARIES}
                      ${DL_LIBRARIES}
                      GTest::gtest)
forestdb_add_test(forestdb_unit_tests)

cb_add_test_executable(c_api_compile_test c_api_compile_test.c)
target_link_libraries(c_api_compile_test forestdb)
if (NOT MSVC)
    # The public headers must be valid C: functions without parameters must
    # be declared with (void) to be prototypes.
    target_compile_options(c_api_compile_test
                           PRIVATE -Wstrict-prototypes -Werror)
endif ()
add_test(NAME c_api_compile_test COMMAND c_api_compile_test)

cb_add_test_executable(golden_compat_test golden_compat_gtest.cc)
target_compile_definitions(golden_compat_test
                           PRIVATE
                           FORESTDB_GOLDEN_DIR="${CMAKE_CURRENT_SOURCE_DIR}/golden")
target_link_libraries(golden_compat_test forestdb GTest::gtest)
forestdb_add_test(golden_compat_test)
