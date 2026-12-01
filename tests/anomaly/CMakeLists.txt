cb_add_test_executable(fdb_anomaly_test
               $<TARGET_OBJECTS:FDB_TOOLS_CORE>
               ${PROJECT_SOURCE_DIR}/${FORESTDB_FILE_OPS}
               fdb_anomaly_test.cc
               ${GETTIMEOFDAY_VS}
               $<TARGET_OBJECTS:FDB_TOOLS_UTILS>)
target_link_libraries(fdb_anomaly_test ${PTHREAD_LIB} ${LIBM}
                      ${SNAPPY_LIBRARIES}
                      ${MALLOC_LIBRARIES} ${PLATFORM_LIBRARY}
                      ${LIBRT}
                      ${DL_LIBRARIES} ${BREAKPAD_LIBRARIES})
set_target_properties(fdb_anomaly_test PROPERTIES COMPILE_FLAGS "-D_FDB_TOOLS")

cb_add_test_executable(disk_sim_test
               $<TARGET_OBJECTS:FDB_TOOLS_CORE>
               ${PROJECT_SOURCE_DIR}/${FORESTDB_FILE_OPS}
               disk_sim_test.cc
               ${GETTIMEOFDAY_VS}
               $<TARGET_OBJECTS:FDB_TOOLS_UTILS>)
target_link_libraries(disk_sim_test ${PTHREAD_LIB} ${LIBM}
                      ${SNAPPY_LIBRARIES}
                      ${MALLOC_LIBRARIES} ${PLATFORM_LIBRARY}
                      ${LIBRT}
                      ${DL_LIBRARIES} ${BREAKPAD_LIBRARIES})
set_target_properties(disk_sim_test PROPERTIES COMPILE_FLAGS "-D_FDB_TOOLS")

# add test target
forestdb_add_test(fdb_anomaly_test)
forestdb_add_test(disk_sim_test)

ADD_CUSTOM_TARGET(anomaly_tests
    COMMAND ctest
)
