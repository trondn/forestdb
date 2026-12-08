# A Go program exercising ForestDB the way the Couchbase secondary indexer
# does, through the indexer's Go bindings (see main.go and README.md). It
# needs the Go toolchain provided by the Couchbase Server build.
if (NOT COMMAND GoModBuild)
    return()
endif ()

GoModTidySetup(MODNAME forestdb_indexer_workload)
GoModBuild(TARGET forestdb_indexer_workload
           PACKAGE github.com/couchbase/forestdb/tests/indexer_workload
           DEPENDS forestdb
           CGO_INCLUDE_DIRS "${PROJECT_SOURCE_DIR}/include"
           GOVERSION SUPPORTED_NEWER
           OUTPUT forestdb_indexer_workload
           UNSHIPPED)

# The Go program can't load a sanitizer instrumented library
if (CB_ADDRESSSANITIZER OR CB_THREADSANITIZER OR CB_UNDEFINEDSANITIZER)
    return()
endif ()

# A short run with the indexer's settings. Longer runs (and other
# settings) can be run from the command line.
get_property(_workload TARGET forestdb_indexer_workload PROPERTY GO_BINARY)
add_test(NAME forestdb_indexer_workload
         COMMAND ${_workload}
                 -duration 20s -partitions 3 -docs 5000 -readers 2
                 -persist 1s -compact 1s -rollback 4s -restart 6s -stats 0
                 -dir indexer_workload.data
         WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR})
# The program finds libforestdb through $ORIGIN/../lib once installed;
# when run from the build tree it needs the library path.
set_tests_properties(forestdb_indexer_workload PROPERTIES
    TIMEOUT 300
    ENVIRONMENT_MODIFICATION
        "LD_LIBRARY_PATH=path_list_prepend:$<TARGET_FILE_DIR:forestdb>;DYLD_LIBRARY_PATH=path_list_prepend:$<TARGET_FILE_DIR:forestdb>;PATH=path_list_prepend:$<TARGET_FILE_DIR:forestdb>")
