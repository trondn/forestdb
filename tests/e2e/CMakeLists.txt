cb_add_test_executable(e2etest
               e2etest.cc
               e2espec.cc)
target_link_libraries(e2etest forestdb_objects)

# add test target
forestdb_add_test(e2etest)
add_custom_target(e2etests
    COMMAND ctest
)
