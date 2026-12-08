cb_add_test_executable(fdb_microbench
               fdb_bench.cc
               $<TARGET_OBJECTS:TEST_STAT_AGG>)
target_link_libraries(fdb_microbench forestdb_objects)


# add test target
forestdb_add_test(fdb_microbench)
ADD_CUSTOM_TARGET(fdbench-micro
    COMMAND ctest
)
