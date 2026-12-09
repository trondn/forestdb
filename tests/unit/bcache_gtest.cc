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

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <span>
#include <thread>
#include <vector>

#include "blockcache.h"
#include "crc32.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "test_fs.h"

namespace {

class BcacheTest : public ::testing::Test {
protected:
    void SetUp() override {
        remove_path("bcache_testfile");
    }

    void TearDown() override {
        FileMgr::shutdown();
        remove_path("bcache_testfile");
    }
};

#if !defined(THREAD_SANITIZER)
struct WorkerArgs {
    size_t id = 0;
    FileMgr* file = nullptr;
    bool writer = false;
    size_t nblocks = 0;
    size_t time_sec = 0;
};

void worker(const WorkerArgs* args) {
    std::array<uint8_t, 4096> buf{};
    const auto ts_begin = std::chrono::steady_clock::now();

    while (true) {
        const bid_t bid = std::rand() % args->nblocks;
        ssize_t ret = bcache_read(
                args->file,
                bid,
                std::span<uint8_t>(buf.data(), args->file->blocksize));
        if (ret <= 0) {
            auto nread = args->file->ops->pread(args->file->fd,
                                                buf.data(),
                                                args->file->blocksize,
                                                bid * args->file->blocksize);
            EXPECT_TRUE(nread && *nread == args->file->blocksize);
            ret = bcache_write(
                    args->file,
                    bid,
                    std::span<const uint8_t>(buf.data(), args->file->blocksize),
                    bcache_dirty_t::BCACHE_REQ_CLEAN,
                    false);
            EXPECT_EQ(static_cast<ssize_t>(args->file->blocksize), ret);
        }

        if (args->writer) {
            uint64_t counter = 0;
            std::memcpy(
                    &counter, buf.data() + sizeof(uint64_t), sizeof(counter));
            counter++;
            std::memcpy(
                    buf.data() + sizeof(uint64_t), &counter, sizeof(counter));
            const uint32_t crc = crc32_8(buf.data(), sizeof(uint64_t) * 2, 0);
            std::memcpy(buf.data() + (sizeof(uint64_t) * 2), &crc, sizeof(crc));

            ret = bcache_write(
                    args->file,
                    bid,
                    std::span<const uint8_t>(buf.data(), args->file->blocksize),
                    bcache_dirty_t::BCACHE_REQ_DIRTY,
                    true);
            EXPECT_EQ(static_cast<ssize_t>(args->file->blocksize), ret);
        } else {
            // Have some of the reader threads flush dirty immutable blocks.
            if (bid <= args->nblocks / 4) {
                args->file->flush_immutable(nullptr);
            }
        }

        if (std::chrono::steady_clock::now() - ts_begin >=
            std::chrono::seconds(args->time_sec)) {
            break;
        }
    }
}

void run_multi_thread_test(int nblocks,
                           int cachesize,
                           int blocksize,
                           int time_sec,
                           int nwriters,
                           int nreaders) {
    const int num_threads = nwriters + nreaders;
    std::array<uint8_t, 4096> buf{};
    std::vector<std::thread> threads(num_threads);
    std::vector<WorkerArgs> args(num_threads);

    remove_path("bcache_testfile");

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = cachesize;
    config.flag = 0x0;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;
    auto open_res = FileMgr::open(
            "./bcache_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    for (uint64_t idx = 0; idx < static_cast<uint64_t>(nblocks); ++idx) {
        std::memcpy(buf.data(), &idx, sizeof(idx));
        const uint64_t zero = 0;
        std::memcpy(buf.data() + sizeof(idx), &zero, sizeof(zero));
        const uint32_t crc = crc32_8(buf.data(), sizeof(idx) + sizeof(zero), 0);
        std::memcpy(buf.data() + sizeof(idx) + sizeof(zero), &crc, sizeof(crc));
        bcache_write(file,
                     static_cast<bid_t>(idx),
                     std::span<const uint8_t>(buf.data(), blocksize),
                     bcache_dirty_t::BCACHE_REQ_DIRTY,
                     false);
    }

    for (int idx = 0; idx < num_threads; ++idx) {
        args[idx].id = static_cast<size_t>(idx);
        args[idx].file = file;
        args[idx].writer = (idx < nwriters);
        args[idx].nblocks = static_cast<size_t>(nblocks);
        args[idx].time_sec = static_cast<size_t>(time_sec);
        threads[idx] = std::thread(worker, &args[idx]);
    }

    for (auto& thread : threads) {
        thread.join();
    }

    file->commit(true, nullptr);
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();
}
#endif

TEST_F(BcacheTest, Basic) {
    std::array<uint8_t, 4096> buf{};

    FileMgrConfig config{};
    config.blocksize = 4096;
    config.ncacheblock = 5;
    config.flag = 0x0;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;
    auto open_res = FileMgr::open(
            "./bcache_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    for (int idx = 0; idx < 5; ++idx) {
        file->alloc(nullptr);
        file->write(idx, buf.data(), nullptr);
    }
    for (int idx = 5; idx < 10; ++idx) {
        file->alloc(nullptr);
        file->write(idx, buf.data(), nullptr);
    }
    file->commit(true, nullptr);
    file->close(true, nullptr, nullptr);
}

#if !defined(THREAD_SANITIZER)
/**
 * The following tests are disabled when the code is run with thread
 * sanitizer, because they point out a data race in writing/reading from
 * a dirty block which will not happen in reality.
 *
 * The bcache partition lock is released iff a given dirty block has
 * already been marked as immutable. These unit tests attempt to write
 * to the same immutable block again causing this race. In reality, this
 * won't happen as these operations go through FileMgr::read() and
 * FileMgr::write().
 */
TEST_F(BcacheTest, MultiThreadSmallFile) {
    run_multi_thread_test(4, 1, 32, 20, 1, 7);
}

TEST_F(BcacheTest, MultiThreadLargeFile) {
    run_multi_thread_test(100, 1, 32, 10, 1, 7);
}
#endif

} // namespace
