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

#include <gtest/gtest.h>

#include <cstddef>
#include <new>
#include <stdexcept>

#include "exception_barrier.h"

namespace {

TEST(ExceptionBarrierTest, ReturnsSuccessOnNormalExecution) {
    const fdb_status status =
            fdb_catch_exceptions([]() { return FDB_RESULT_SUCCESS; });
    EXPECT_EQ(FDB_RESULT_SUCCESS, status);
}

TEST(ExceptionBarrierTest, MapsBadAllocToAllocFail) {
    const fdb_status status = fdb_catch_exceptions(
            []() -> fdb_status { throw std::bad_alloc(); });
    EXPECT_EQ(FDB_RESULT_ALLOC_FAIL, status);
}

TEST(ExceptionBarrierTest, MapsStdExceptionToNonrecoverableErr) {
    const fdb_status status = fdb_catch_exceptions([]() -> fdb_status {
        throw std::runtime_error("injected failure");
    });
    EXPECT_EQ(FDB_NONRECOVERABLE_ERR, status);
}

TEST(ExceptionBarrierTest, MapsUnknownExceptionToNonrecoverableErr) {
    const fdb_status status =
            fdb_catch_exceptions([]() -> fdb_status { throw 42; });
    EXPECT_EQ(FDB_NONRECOVERABLE_ERR, status);
}

TEST(ExceptionBarrierTest, FallbackValueReturnedOnException) {
    const size_t normal = fdb_catch_exceptions_with_fallback(
            size_t{0}, []() { return size_t{7}; });
    EXPECT_EQ(size_t{7}, normal);

    const size_t fallback = fdb_catch_exceptions_with_fallback(
            size_t{0}, []() -> size_t { throw std::runtime_error("boom"); });
    EXPECT_EQ(size_t{0}, fallback);

    const char* str_fallback = fdb_catch_exceptions_with_fallback(
            static_cast<const char*>(nullptr),
            []() -> const char* { throw std::bad_alloc(); });
    EXPECT_EQ(nullptr, str_fallback);
}

TEST(ExceptionBarrierTest, VoidAndThreadBarriersSuppressExceptions) {
    bool ran = false;
    fdb_catch_exceptions_void([&ran]() {
        ran = true;
        throw std::runtime_error("void boom");
    });
    EXPECT_TRUE(ran);

    bool thread_ran = false;
    fdb_catch_thread_exceptions("test", [&thread_ran]() {
        thread_ran = true;
        throw std::runtime_error("thread boom");
    });
    EXPECT_TRUE(thread_ran);

    fdb_catch_thread_exceptions("test", []() { throw 123; });
}

} // namespace
