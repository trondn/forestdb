set(STAT_AGGREGATOR
    ${PROJECT_SOURCE_DIR}/tests/stats-agg/stat_aggregator.cc)
add_library(TEST_STAT_AGG OBJECT ${STAT_AGGREGATOR})
set_target_properties(TEST_STAT_AGG PROPERTIES EXCLUDE_FROM_ALL TRUE)

set(ROOT_SRC ${PROJECT_SOURCE_DIR}/src)
set(ROOT_UTILS ${PROJECT_SOURCE_DIR}/utils)
set(UNIT_TEST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/unit)
set(FUNCTIONAL_TEST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/functional)
set(ANOMALY_TEST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/anomaly)
set(E2E_TEST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/e2e)
set(MICRO_BENCH_DIR ${CMAKE_CURRENT_SOURCE_DIR}/fdbench-micro)
set(USECASE_TEST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/usecase)

include_directories(BEFORE ${CMAKE_CURRENT_SOURCE_DIR}/include)
include_directories(BEFORE ${PROJECT_SOURCE_DIR}/tests/stats-agg)

# Portable file system helpers used by the tests (see test_fs.h)
add_library(forestdb_test_fs STATIC
            ${CMAKE_CURRENT_SOURCE_DIR}/include/test_fs.cc)
target_include_directories(forestdb_test_fs
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(forestdb_test_fs PUBLIC platform fmt::fmt)
set_target_properties(forestdb_test_fs PROPERTIES EXCLUDE_FROM_ALL TRUE)

# Register a test program. Each program calls enter_test_directory() to
# run in a uniquely named directory of its own (see test_fs.h).
function(forestdb_add_test name)
    target_link_libraries(${name} forestdb_test_fs)
    add_test(NAME ${name} COMMAND ${name})
endfunction()

# Verify that the exports in the Windows .def file match the public API
# in forestdb.h (runs on all platforms so a mismatch is caught early)
add_test(NAME forestdb_def_file_check
         COMMAND ${CMAKE_COMMAND}
                 -DHEADER_FILE=${PROJECT_SOURCE_DIR}/include/libforestdb/forestdb.h
                 -DDEF_FILE=${PROJECT_SOURCE_DIR}/src/forestdb.def
                 -P ${CMAKE_CURRENT_SOURCE_DIR}/check_def_file.cmake)

# import each test suite
add_subdirectory("${UNIT_TEST_DIR}")
add_subdirectory("${FUNCTIONAL_TEST_DIR}")
add_subdirectory("${ANOMALY_TEST_DIR}")
add_subdirectory("${E2E_TEST_DIR}")
add_subdirectory("${MICRO_BENCH_DIR}")
add_subdirectory("${USECASE_TEST_DIR}")
add_subdirectory(indexer_workload)
add_subdirectory(indexer_bench)
