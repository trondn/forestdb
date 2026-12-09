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

#include <memory>
#include <stdexcept>

#include "filemgr.h"
#include "filemgr_ops.h"
#include "state_guards.h"
#include "test_fs.h"

namespace {

/** Throw from inside a scope holding a guard. */
[[noreturn]] void throw_error() {
    throw std::runtime_error("injected");
}

TEST(HandleBusyGuardTest, ReleasesOnScopeExit) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    {
        HandleBusyGuard busy_guard(*handle);
        EXPECT_FALSE(handle->try_acquire_busy());
    }
    EXPECT_TRUE(handle->try_acquire_busy());
}

TEST(HandleBusyGuardTest, ReleasesOnException) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    EXPECT_THROW(
            {
                HandleBusyGuard busy_guard(*handle);
                throw_error();
            },
            std::runtime_error);
    EXPECT_TRUE(handle->try_acquire_busy());
}

TEST(HandleBusyGuardTest, ExplicitReleaseOnlyReleasesOnce) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    {
        HandleBusyGuard busy_guard(*handle);
        busy_guard.release();
        // Another user of the handle takes the busy flag; leaving the scope
        // must not release it on their behalf.
        ASSERT_TRUE(handle->try_acquire_busy());
    }
    EXPECT_FALSE(handle->try_acquire_busy());
}

TEST(HandleBusyGuardTest, Reacquire) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    {
        HandleBusyGuard busy_guard(*handle);
        busy_guard.release();
        EXPECT_TRUE(busy_guard.reacquire());
        EXPECT_FALSE(handle->try_acquire_busy());
    }
    EXPECT_TRUE(handle->try_acquire_busy());
}

TEST(HandleBusyGuardTest, DismissKeepsFlag) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    {
        HandleBusyGuard busy_guard(*handle);
        busy_guard.dismiss();
    }
    EXPECT_FALSE(handle->try_acquire_busy());
}

TEST(HandleBusyReleaserTest, ReleasesAndReacquires) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    {
        HandleBusyReleaser busy_released(*handle);
        // The handle is usable (e.g. by a callback) while released.
        ASSERT_TRUE(handle->try_acquire_busy());
        handle->release_busy();
    }
    EXPECT_FALSE(handle->try_acquire_busy());
}

TEST(HandleBusyReleaserTest, ReacquiresOnException) {
    auto handle = std::make_unique<fdb_kvs_handle>();
    ASSERT_TRUE(handle->try_acquire_busy());
    EXPECT_THROW(
            {
                HandleBusyReleaser busy_released(*handle);
                throw_error();
            },
            std::runtime_error);
    EXPECT_FALSE(handle->try_acquire_busy());
}

TEST(ScopeExitTest, RunsOnScopeExitAndException) {
    int calls = 0;
    {
        ScopeExit on_exit([&calls]() { ++calls; });
    }
    EXPECT_EQ(1, calls);
    EXPECT_THROW(
            {
                ScopeExit on_exit([&calls]() { ++calls; });
                throw_error();
            },
            std::runtime_error);
    EXPECT_EQ(2, calls);
}

TEST(ScopeExitTest, Dismiss) {
    int calls = 0;
    {
        ScopeExit on_exit([&calls]() { ++calls; });
        on_exit.dismiss();
    }
    EXPECT_EQ(0, calls);
}

/** Fixture providing an open FileMgr for the file state guards. */
class FileStateGuardTest : public ::testing::Test {
protected:
    void SetUp() override {
        remove_path("state_guards_testfile");
        FileMgrConfig config{};
        config.blocksize = 4096;
        config.ncacheblock = 0;
        config.options = FILEMGR_CREATE;
        config.num_wal_shards = 8;
        auto opened = FileMgr::open(
                "./state_guards_testfile", get_filemgr_ops(), &config, nullptr);
        ASSERT_TRUE(opened.has_value());
        file = opened.value();
    }

    void TearDown() override {
        if (file) {
            file->close(true, nullptr, nullptr);
        }
        FileMgr::shutdown();
        remove_path("state_guards_testfile");
    }

    /** Return true if the writer lock of the file is free. */
    bool writer_lock_is_free() {
        if (!file->writer_lock.mutex.try_lock()) {
            return false;
        }
        file->writer_lock.mutex.unlock();
        return true;
    }

    FileMgr* file = nullptr;
};

TEST_F(FileStateGuardTest, WriterLockGuard) {
    {
        WriterLockGuard writer_lock(*file);
        EXPECT_EQ(file, writer_lock.get());
        EXPECT_FALSE(writer_lock_is_free());
        writer_lock.unlock();
        EXPECT_EQ(nullptr, writer_lock.get());
        EXPECT_TRUE(writer_lock_is_free());
        writer_lock.lock(*file);
        EXPECT_FALSE(writer_lock_is_free());
    }
    EXPECT_TRUE(writer_lock_is_free());

    EXPECT_THROW(
            {
                WriterLockGuard writer_lock(*file);
                throw_error();
            },
            std::runtime_error);
    EXPECT_TRUE(writer_lock_is_free());
}

TEST_F(FileStateGuardTest, RollbackFlagGuard) {
    {
        RollbackFlagGuard rollback_flag(*file);
        EXPECT_TRUE(file->is_rollback_on());
        rollback_flag.clear();
        EXPECT_FALSE(file->is_rollback_on());
    }
    EXPECT_FALSE(file->is_rollback_on());

    EXPECT_THROW(
            {
                RollbackFlagGuard rollback_flag(*file);
                EXPECT_TRUE(file->is_rollback_on());
                throw_error();
            },
            std::runtime_error);
    EXPECT_FALSE(file->is_rollback_on());
}

} // namespace
