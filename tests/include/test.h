/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2010 Couchbase, Inc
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

#ifndef _JSAHN_TEST_H
#define _JSAHN_TEST_H

#include <stdio.h>
#include <time.h>

#include "time_utils.h"
#include <fmt/format.h>
#include <chrono>
#include <string>
#include <type_traits>
#include <utility>

#include "common.h"
#include "libforestdb/forestdb.h"

/**
 * THREAD_SANITIZER is defined when the tests are built with
 * ThreadSanitizer, so tests which deliberately do things it reports can
 * be skipped. The Couchbase build defines it; detect it from the compiler
 * as well (GCC defines __SANITIZE_THREAD__, Clang has
 * __has_feature(thread_sanitizer)).
 */
#if !defined(THREAD_SANITIZER)
#if defined(__SANITIZE_THREAD__)
#define THREAD_SANITIZER
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define THREAD_SANITIZER
#endif
#endif
#endif

namespace test_detail {

/**
 * Format a value for a test failure message: fdb_status values with their
 * error message, other enums and integers as numbers, bools as true/false,
 * (C) strings as strings and other pointers as addresses.
 */
template <typename T>
std::string format_value(const T& value) {
    // (no iostreams: arch.h may redefine malloc & co. before this header)
    if constexpr (std::is_same_v<T, fdb_status>) {
        return std::to_string(static_cast<int>(value)) + " (" +
               fdb_error_msg(value) + ")";
    } else if constexpr (std::is_same_v<T, bool>) {
        return value ? "true" : "false";
    } else if constexpr (std::is_enum_v<T>) {
        return std::to_string(static_cast<long long>(value));
    } else if constexpr (std::is_same_v<T, std::string>) {
        return "\"" + value + "\"";
    } else if constexpr (std::is_same_v<std::decay_t<T>, char*> ||
                         std::is_same_v<std::decay_t<T>, const char*>) {
        return value ? std::string("\"") + value + "\"" : "nullptr";
    } else if constexpr (std::is_pointer_v<T> || std::is_null_pointer_v<T>) {
        return fmt::format("{}", static_cast<const void*>(value));
    } else if constexpr (std::is_integral_v<T>) {
        return std::to_string(value);
    } else if constexpr (std::is_floating_point_v<T>) {
        return std::to_string(value);
    } else {
        return "(value can't be printed)";
    }
}

/**
 * Compare two values, using std::cmp_equal for (non-bool) integers so that
 * comparing signed and unsigned values is correct and warning free.
 */
template <typename A, typename B>
bool values_equal(const A& a, const B& b) {
    if constexpr (std::is_integral_v<A> && std::is_integral_v<B> &&
                  !std::is_same_v<A, bool> && !std::is_same_v<B, bool>) {
        return std::cmp_equal(a, b);
    } else {
        return a == b;
    }
}

/**
 * Check that two values are equal, and print both expressions and values to
 * stderr if they aren't.
 *
 * @return true if the values are equal.
 */
template <typename E, typename A>
bool check_eq(const E& expected,
              const A& actual,
              const char* expected_expr,
              const char* actual_expr,
              const char* file,
              int line) {
    if (values_equal(expected, actual)) {
        return true;
    }
    fprintf(stderr,
            "Test failed: %s:%d: %s == %s\n"
            "  expected: %s\n"
            "  actual:   %s\n",
            file,
            line,
            expected_expr,
            actual_expr,
            format_value(expected).c_str(),
            format_value(actual).c_str());
    return false;
}

/**
 * Check that two values differ, and print both expressions and the value
 * to stderr if they don't.
 *
 * @return true if the values differ.
 */
template <typename U, typename A>
bool check_ne(const U& unexpected,
              const A& actual,
              const char* unexpected_expr,
              const char* actual_expr,
              const char* file,
              int line) {
    if (!values_equal(unexpected, actual)) {
        return true;
    }
    fprintf(stderr,
            "Test failed: %s:%d: %s != %s\n"
            "  both are: %s\n",
            file,
            line,
            unexpected_expr,
            actual_expr,
            format_value(actual).c_str());
    return false;
}

} // namespace test_detail

/**
 * Get the number of whole seconds elapsed since a point in time.
 *
 * @param start the point in time to measure from
 * @return the number of seconds elapsed since start
 */
inline uint64_t test_elapsed_seconds(
        std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::steady_clock::now() - start)
            .count();
}

/**
 * Format into a fixed-size character array and null-terminate the result.
 *
 * @param buf Destination character array.
 * @param fmt_str Format string.
 * @param args Format arguments.
 */
template <size_t N, typename... Args>
inline void test_format_buf(char (&buf)[N],
                            fmt::format_string<Args...> fmt_str,
                            Args&&... args) {
    auto res =
            fmt::format_to_n(buf, N - 1, fmt_str, std::forward<Args>(args)...);
    *res.out = '\0';
}

/**
 * Format into a character pointer buffer and null-terminate the result.
 *
 * @param buf Destination buffer pointer.
 * @param fmt_str Format string.
 * @param args Format arguments.
 */
template <typename... Args>
inline void test_format_ptr(char* buf,
                            fmt::format_string<Args...> fmt_str,
                            Args&&... args) {
    auto out = fmt::format_to(buf, fmt_str, std::forward<Args>(args)...);
    *out = '\0';
}

/**
 * Format into a fixed-size character array using a runtime format string.
 *
 * @param buf Destination character array.
 * @param fmt_str Runtime format string.
 * @param args Format arguments.
 */
template <size_t N, typename... Args>
inline void test_format_runtime_buf(char (&buf)[N],
                                    fmt::string_view fmt_str,
                                    Args&&... args) {
    auto res = fmt::format_to_n(
            buf, N - 1, fmt::runtime(fmt_str), std::forward<Args>(args)...);
    *res.out = '\0';
}

/**
 * Format into a character pointer buffer using a runtime format string and
 * null-terminate the result.
 *
 * @param buf Destination buffer pointer.
 * @param fmt_str Runtime format string.
 * @param args Format arguments.
 */
template <typename... Args>
inline void test_format_runtime_ptr(char* buf,
                                    fmt::string_view fmt_str,
                                    Args&&... args) {
    auto out = fmt::format_to(
            buf, fmt::runtime(fmt_str), std::forward<Args>(args)...);
    *out = '\0';
}

#define _TEST_GLOBAL
#ifdef _TEST_GLOBAL

#define TEST_INIT()                                             \
    static int __test_pass = 1;                                 \
    const auto __test_begin = std::chrono::steady_clock::now(); \
    auto __test_cur = __test_begin;                             \
    (void)__test_begin;                                         \
    (void)__test_cur;                                           \
    (void)__test_pass

#define TEST_CHK(cond) {if (!(cond)) {fprintf(stderr, "Test failed: %s %d\n", __FILE__, __LINE__); __test_pass=0; assert(cond);}}
/**
 * Check that 'actual' equals 'expected'. Unlike TEST_CHK(expected == actual)
 * it prints both values on failure, and it evaluates each argument once.
 */
#define TEST_CHK_EQ(expected, actual)           \
    {                                           \
        if (!test_detail::check_eq((expected),  \
                                   (actual),    \
                                   #expected,   \
                                   #actual,     \
                                   __FILE__,    \
                                   __LINE__)) { \
            __test_pass = 0;                    \
            assert(false);                      \
        }                                       \
    }
/**
 * Check that 'actual' differs from 'unexpected' (e.g. that an operation
 * failed: TEST_CHK_NE(FDB_RESULT_SUCCESS, status)). Prints the value on
 * failure, and evaluates each argument once.
 */
#define TEST_CHK_NE(unexpected, actual)          \
    {                                            \
        if (!test_detail::check_ne((unexpected), \
                                   (actual),     \
                                   #unexpected,  \
                                   #actual,      \
                                   __FILE__,     \
                                   __LINE__)) {  \
            __test_pass = 0;                     \
            assert(false);                       \
        }                                        \
    }
#define TEST_CMP(str1, str2, len) {if (memcmp(str1, str2, len)) {fprintf(stderr, "Test expected %s but got %s failed: %s %d\n", (char*)str2,(char*) str1, __FILE__, __LINE__); __test_pass=0; assert(false);}}
#define TEST_STATUS(status) {fdb_status s = (status); if (s != FDB_RESULT_SUCCESS) {fprintf(stderr, "Test failed with fdb_status %d (%s) at %s %d\n", s, fdb_error_msg(s), __FILE__, __LINE__); __test_pass=0; assert(false);}}
#define TEST_RESULT(name) {if ((__test_pass)) fprintf(stderr, "%s PASSED\n", (name)); else fprintf(stderr, "%s FAILED\n", (name)); }

#define TEST_TIME()                                                           \
    {                                                                         \
        [[maybe_unused]] const auto __test_prev = __test_cur;                 \
        __test_cur = std::chrono::steady_clock::now();                        \
        DBG("Time elapsed: total %.6f , interval %.6f\n",                     \
            std::chrono::duration<double>(__test_cur - __test_begin).count(), \
            std::chrono::duration<double>(__test_cur - __test_prev).count()); \
    }

#else

#define TEST_CHK(cond, sw) {if (!(cond)) {fprintf(stderr, "Test failed: %s %d\n", __FILE__, __LINE__); sw=0; assert(cond);}}
#define TEST_RESULT(name, sw) {if ((sw)) fprintf(stderr, "%s PASSED\n", (name)); else fprintf(stderr, "%s FAILED\n", (name)); }

#endif

#include "test_fs.h"

#endif


