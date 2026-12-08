# ForestDB is only built as part of the Couchbase Server build, so it
# uses the minimum CMake version (and policy settings) of that build.
project (ForestDB)

include(CTest)

if (EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/.git)
    execute_process(COMMAND git describe --abbrev=7 --always --tags
                    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
                    OUTPUT_VARIABLE FORESTDB_VERSION
                    ERROR_QUIET
                    OUTPUT_STRIP_TRAILING_WHITESPACE)
else()
    set(FORESTDB_VERSION "unknown")
endif()

# The version is only used by fdb_get_lib_version() in forestdb.cc
set_source_files_properties(src/forestdb.cc PROPERTIES
    COMPILE_DEFINITIONS "FORESTDB_VERSION=\"${FORESTDB_VERSION}\"")

include_directories(BEFORE ${PROJECT_SOURCE_DIR}/option)
include_directories(BEFORE ${PROJECT_SOURCE_DIR}/utils)
include_directories(BEFORE ${PROJECT_SOURCE_DIR}/src)
include_directories(BEFORE ${PROJECT_SOURCE_DIR}/include)

include_directories(AFTER SYSTEM ${SNAPPY_INCLUDE_DIR})

find_package(Threads REQUIRED)
set(PTHREAD_LIB Threads::Threads)
set(DL_LIBRARIES ${CMAKE_DL_LIBS})

if (NOT TARGET fmt::fmt)
    find_package(fmt REQUIRED)
endif ()

if (NOT WIN32)
    set(LIBM m)
    if (NOT APPLE)
        set(LIBRT rt)
    endif()
endif()

if ("${CMAKE_BUILD_TYPE}" STREQUAL "Debug")
    add_definitions(-D_LATENCY_STATS_DUMP_TO_FILE)
endif()

# Disable the MSVC warnings ForestDB still violates (for ForestDB and
# its tests only):
#   C4018 signed/unsigned mismatch in comparison
#   C4101 unreferenced local variable
#   C4102 unreferenced label
#   C4244 conversion with possible loss of data
#   C4267 conversion from size_t with possible loss of data
#   C4800 forcing value to bool
add_compile_options("$<$<CXX_COMPILER_ID:MSVC>:/wd4018;/wd4101;/wd4102;/wd4244;/wd4267;/wd4800>")

# The platform specific parts of ForestDB (file operations and crash
# handling). This is a static library rather than an object library so
# that it is also linked into the targets linking forestdb_objects, and
# the unit tests which compile a subset of the sources themselves.
add_library(forestdb_platform STATIC)
set_target_properties(forestdb_platform PROPERTIES
                      POSITION_INDEPENDENT_CODE ON)
if (WIN32)
    target_sources(forestdb_platform PRIVATE src/filemgr_ops_windows.cc)
else ()
    target_sources(forestdb_platform PRIVATE src/filemgr_ops_linux.cc)
endif ()

# Breakpad support only when on Windows/Linux.
if (BREAKPAD_FOUND AND (WIN32 OR "${CMAKE_SYSTEM_NAME}" STREQUAL "Linux"))
    if (WIN32)
        target_sources(forestdb_platform PRIVATE src/breakpad_win32.cc)
    else ()
        target_sources(forestdb_platform PRIVATE src/breakpad_linux.cc)
    endif ()
    target_include_directories(forestdb_platform SYSTEM PRIVATE
                               ${BREAKPAD_INCLUDE_DIR})
    target_link_libraries(forestdb_platform PRIVATE ${BREAKPAD_LIBRARIES})
else ()
    target_sources(forestdb_platform PRIVATE src/breakpad_dummy.cc)
endif ()

# All of the other ForestDB sources are compiled once into an object
# library, which is linked into the shared library as well as the tools
# and the tests (which use internal functions not exported from the
# library).
add_library(forestdb_objects OBJECT
            src/api_wrapper.cc
            src/avltree.cc
            src/blockcache.cc
            src/btree.cc
            src/btree_kv.cc
            src/btree_str_kv.cc
            src/btree_fast_str_kv.cc
            src/btreeblock.cc
            src/checksum.cc
            src/compactor.cc
            src/configuration.cc
            src/docio.cc
            src/fdb_errors.cc
            src/filemgr.cc
            src/filemgr_ops.cc
            src/forestdb.cc
            src/hash.cc
            src/hash_functions.cc
            src/hbtrie.cc
            src/iterator.cc
            src/kv_instance.cc
            src/kvs_stat.cc
            src/list.cc
            src/staleblock.cc
            src/superblock.cc
            src/version.cc
            src/wal.cc
            utils/crc32.cc
            utils/debug.cc
            utils/system_resource_stats.cc
            utils/time_utils.cc
            utils/timing.cc)
set_target_properties(forestdb_objects PROPERTIES
                      POSITION_INDEPENDENT_CODE ON)
target_link_libraries(forestdb_objects PUBLIC
                      forestdb_platform
                      ${PTHREAD_LIB} ${LIBM} ${SNAPPY_LIBRARIES}
                      ${LIBRT}
                      ${DL_LIBRARIES}
                      fmt::fmt)

add_library(forestdb SHARED)
target_link_libraries(forestdb PRIVATE forestdb_objects)
# Users of the library get the public API headers (libforestdb/*.h)
target_include_directories(forestdb PUBLIC
                           $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
                           $<INSTALL_INTERFACE:include>)
if (WIN32)
    # The exported functions are listed in the module definition file
    target_sources(forestdb PRIVATE ${PROJECT_SOURCE_DIR}/src/forestdb.def)
endif ()

add_executable(forestdb_dump
               tools/dump_common.cc
               tools/forestdb_dump.cc)
target_link_libraries(forestdb_dump PRIVATE forestdb_objects)

cb_add_test_executable(forestdb_hexamine
               tools/dump_common.cc
               tools/forestdb_hexamine.cc)
target_link_libraries(forestdb_hexamine PRIVATE forestdb_objects)

if (INSTALL_HEADER_FILES)
    install(FILES
            include/libforestdb/forestdb.h
            include/libforestdb/fdb_types.h
            include/libforestdb/fdb_errors.h
            DESTINATION include/libforestdb)
endif()

install(TARGETS forestdb
        RUNTIME DESTINATION bin
        LIBRARY DESTINATION lib
        ARCHIVE DESTINATION lib)

install(TARGETS forestdb_dump
        RUNTIME DESTINATION bin)

# add top-level testing dir
enable_testing()
add_subdirectory("${PROJECT_SOURCE_DIR}/tests")

enable_code_coverage_report()
