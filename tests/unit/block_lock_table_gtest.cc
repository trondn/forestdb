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

#include <atomic>
#include <chrono>
#include <thread>
#include <utility>
#include <vector>

#include "block_lock_table.h"

using namespace std::chrono_literals;

// Note: only EXPECT_* is used while helper threads are running, as an
// ASSERT_* returning early would skip join() and terminate the process.

/**
 * Readers of the same block, and anyone locking different blocks, don't
 * block each other (if they did, the test would hang).
 */
TEST(BlockLockTableTest, NonConflicting) {
    BlockLockTable table;
    auto reader1 = table.lock_shared(1);
    auto reader2 = table.lock_shared(1);
    auto writer = table.lock(2);
    auto other_reader = table.lock_shared(3);
    EXPECT_TRUE(reader1.owns_lock());
    EXPECT_TRUE(reader2.owns_lock());
    EXPECT_TRUE(writer.owns_lock());
    EXPECT_TRUE(other_reader.owns_lock());

    reader1.reset();
    EXPECT_FALSE(reader1.owns_lock());
    // resetting twice is harmless
    reader1.reset();
    EXPECT_FALSE(reader1.owns_lock());
}

/** A writer waits for the readers of the block. */
TEST(BlockLockTableTest, WriterWaitsForReader) {
    BlockLockTable table;
    std::atomic<bool> acquired{false};

    auto reader = table.lock_shared(7);
    std::thread writer_thread([&table, &acquired]() {
        auto writer = table.lock(7);
        acquired = true;
    });
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(acquired);
    reader.reset();
    writer_thread.join();
    EXPECT_TRUE(acquired);
}

/** A reader waits for the writer of the block. */
TEST(BlockLockTableTest, ReaderWaitsForWriter) {
    BlockLockTable table;
    std::atomic<bool> acquired{false};

    auto writer = table.lock(7);
    std::thread reader_thread([&table, &acquired]() {
        auto reader = table.lock_shared(7);
        acquired = true;
    });
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(acquired);
    writer.reset();
    reader_thread.join();
    EXPECT_TRUE(acquired);
}

/** Moving a guard moves the ownership of the lock. */
TEST(BlockLockTableTest, Move) {
    BlockLockTable table;
    BlockLockTable::Guard guard;
    EXPECT_FALSE(guard.owns_lock());
    {
        auto writer = table.lock(5);
        guard = std::move(writer);
        EXPECT_FALSE(writer.owns_lock());
    }
    EXPECT_TRUE(guard.owns_lock());
    guard.reset();
    // the block is free again
    auto again = table.lock(5);
    EXPECT_TRUE(again.owns_lock());
}

/**
 * Many threads updating a few blocks: the writers of a block must be
 * mutually exclusive, and readers must never see a block while it is
 * being written.
 */
TEST(BlockLockTableTest, Stress) {
    constexpr int num_blocks = 4;
    constexpr int num_threads = 8;
    constexpr int iterations = 20000;

    BlockLockTable table;
    // values[block] is odd while a writer is updating it
    std::vector<std::atomic<uint64_t>> values(num_blocks);
    std::atomic<bool> failed{false};

    std::vector<std::thread> threads;
    for (int thread = 0; thread < num_threads; ++thread) {
        threads.emplace_back([&, thread]() {
            for (int iteration = 0; iteration < iterations; ++iteration) {
                const bid_t bid = (thread + iteration) % num_blocks;
                if (iteration % 3 == 0) {
                    auto writer = table.lock(bid);
                    if (values[bid].fetch_add(1) % 2 != 0) {
                        failed = true;
                    }
                    std::this_thread::yield();
                    values[bid].fetch_add(1);
                } else {
                    auto reader = table.lock_shared(bid);
                    if (values[bid].load() % 2 != 0) {
                        failed = true;
                    }
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_FALSE(failed);
}
