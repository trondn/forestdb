#
#     Copyright 2026-Present Couchbase, Inc.
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

# Verify that the Windows module definition file (DEF_FILE) exports
# exactly the functions marked with LIBFDB_API in the public header
# (HEADER_FILE). Run with:
#
#   cmake -DHEADER_FILE=<forestdb.h> -DDEF_FILE=<forestdb.def> -P <this file>

# Script mode doesn't inherit the project's policy settings (and
# if(... IN_LIST ...) requires CMP0057), so set them explicitly. Use
# the same minimum version as the Couchbase Server build.
cmake_minimum_required(VERSION 3.27)

foreach (var HEADER_FILE DEF_FILE)
    if (NOT DEFINED ${var})
        message(FATAL_ERROR "${var} must be set")
    endif ()
endforeach ()

# Collect the functions declared with LIBFDB_API in the header. Each
# match runs from the macro up to the opening parenthesis of the
# parameter list, so the function name is the last identifier in it.
file(READ "${HEADER_FILE}" header)
string(REGEX MATCHALL "LIBFDB_API[^;(]*\\(" declarations "${header}")
set(header_functions)
foreach (declaration IN LISTS declarations)
    if (declaration MATCHES "(fdb_[A-Za-z0-9_]+)[ \t\r\n]*\\($")
        list(APPEND header_functions "${CMAKE_MATCH_1}")
    endif ()
endforeach ()

# Collect the names listed in the EXPORTS section of the .def file,
# ignoring comments (starting with ';') and blank lines.
file(STRINGS "${DEF_FILE}" def_lines)
set(def_functions)
set(in_exports FALSE)
foreach (line IN LISTS def_lines)
    string(REGEX REPLACE ";.*$" "" line "${line}")
    string(STRIP "${line}" line)
    if (line STREQUAL "")
        continue()
    endif ()
    if (line STREQUAL "EXPORTS")
        set(in_exports TRUE)
    elseif (in_exports)
        list(APPEND def_functions "${line}")
    endif ()
endforeach ()

list(LENGTH header_functions num_header)
if (num_header EQUAL 0)
    message(FATAL_ERROR "No LIBFDB_API functions found in ${HEADER_FILE}")
endif ()

set(errors)
foreach (list_name header_functions def_functions)
    set(sorted ${${list_name}})
    list(SORT sorted)
    set(unique ${sorted})
    list(REMOVE_DUPLICATES unique)
    if (NOT sorted STREQUAL unique)
        list(APPEND errors "Duplicate entries in ${list_name}")
    endif ()
endforeach ()

foreach (function IN LISTS header_functions)
    if (NOT function IN_LIST def_functions)
        list(APPEND errors "${function} is missing from ${DEF_FILE}")
    endif ()
endforeach ()
foreach (function IN LISTS def_functions)
    if (NOT function IN_LIST header_functions)
        list(APPEND errors
             "${function} is exported in ${DEF_FILE} but not declared with LIBFDB_API in ${HEADER_FILE}")
    endif ()
endforeach ()

if (errors)
    list(JOIN errors "\n  " message)
    message(FATAL_ERROR "Export list mismatch:\n  ${message}")
endif ()

message(STATUS "${num_header} exported functions match ${DEF_FILE}")
