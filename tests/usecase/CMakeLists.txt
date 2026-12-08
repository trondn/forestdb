cb_add_test_executable(usecase_test
               usecase_test.cc
               $<TARGET_OBJECTS:TEST_STAT_AGG>)
target_link_libraries(usecase_test forestdb_objects)

# add test target
forestdb_add_test(usecase_test)
ADD_CUSTOM_TARGET(usecase_tests
    COMMAND ctest
)
