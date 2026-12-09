/*
 *     Copyright 2026-Present Couchbase, Inc.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#pragma once

#include <cstdio>
#include <exception>
#include <new>
#include <utility>

#include "libforestdb/fdb_errors.h"

/**
 * Execute a callable at a C-API boundary returning fdb_status, translating any
 * C++ exception into an fdb_status error code so no exception escapes.
 *
 * @param callable Callable returning fdb_status.
 * @return The callable's return value, FDB_RESULT_ALLOC_FAIL on std::bad_alloc,
 *         or FDB_NONRECOVERABLE_ERR on any other exception.
 */
template <typename Callable>
fdb_status fdb_catch_exceptions(Callable&& callable) noexcept {
    try {
        return std::forward<Callable>(callable)();
    } catch (const std::bad_alloc&) {
        return FDB_RESULT_ALLOC_FAIL;
    } catch (...) {
        return FDB_NONRECOVERABLE_ERR;
    }
}

/**
 * Execute a callable at a C-API boundary with a non-fdb_status return type,
 * returning an explicit fallback value if any C++ exception is thrown.
 *
 * @param fallback Value to return if an exception is caught.
 * @param callable Callable to invoke.
 * @return The callable's return value, or fallback if an exception is caught.
 */
template <typename Fallback, typename Callable>
auto fdb_catch_exceptions_with_fallback(Fallback&& fallback,
                                        Callable&& callable) noexcept
        -> decltype(std::forward<Callable>(callable)()) {
    try {
        return std::forward<Callable>(callable)();
    } catch (...) {
        return std::forward<Fallback>(fallback);
    }
}

/**
 * Execute a void-returning callable at a C-API boundary, suppressing any C++
 * exception so it cannot unwind across extern "C".
 *
 * @param callable Void-returning callable to invoke.
 */
template <typename Callable>
void fdb_catch_exceptions_void(Callable&& callable) noexcept {
    try {
        std::forward<Callable>(callable)();
    } catch (...) {
        // Exception must not unwind across the C ABI boundary.
    }
}

/**
 * Execute a background thread entry point inside an exception barrier so an
 * uncaught exception cannot invoke std::terminate().
 *
 * @param thread_name Human-readable thread name for error logging.
 * @param callable Void-returning thread body to invoke.
 */
template <typename Callable>
void fdb_catch_thread_exceptions(const char* thread_name,
                                 Callable&& callable) noexcept {
    try {
        std::forward<Callable>(callable)();
    } catch (const std::exception& ex) {
        std::fprintf(stderr,
                     "[ERRO][FDB] Uncaught exception in %s thread: %s\n",
                     thread_name != nullptr ? thread_name : "unknown",
                     ex.what());
    } catch (...) {
        std::fprintf(stderr,
                     "[ERRO][FDB] Uncaught unknown exception in %s thread\n",
                     thread_name != nullptr ? thread_name : "unknown");
    }
}
