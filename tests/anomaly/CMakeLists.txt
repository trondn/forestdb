cb_add_test_executable(fdb_anomaly_test
               fdb_anomaly_test.cc)
target_link_libraries(fdb_anomaly_test forestdb_objects)

cb_add_test_executable(disk_sim_test
               disk_sim_test.cc)
target_link_libraries(disk_sim_test forestdb_objects)

# add test target
forestdb_add_test(fdb_anomaly_test)
forestdb_add_test(disk_sim_test)

add_custom_target(anomaly_tests
    COMMAND ctest
)
