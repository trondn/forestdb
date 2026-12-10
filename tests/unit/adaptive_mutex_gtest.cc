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

#include "adaptive_mutex.h"

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

using namespace std::chrono_literals;

// Note: only EXPECT_* is used while helper threads are running, as an
// ASSERT_* returning early would skip join() and terminate the process.

/** try_lock() fails while another thread holds the mutex. */
TEST(AdaptiveMutexTest, TryLock) {
    AdaptiveMutex mutex;
    ASSERT_TRUE(mutex.try_lock());
    bool acquired = true;
    std::thread other([&mutex, &acquired] { acquired = mutex.try_lock(); });
    other.join();
    EXPECT_FALSE(acquired);
    mutex.unlock();

    std::thread again([&mutex, &acquired] {
        acquired = mutex.try_lock();
        if (acquired) {
            mutex.unlock();
        }
    });
    again.join();
    EXPECT_TRUE(acquired);
}

/**
 * Many threads incrementing a plain counter under the mutex never overlap
 * and lose no increments.
 */
TEST(AdaptiveMutexTest, MutualExclusion) {
    constexpr int numThreads = 8;
    constexpr int iterations = 50000;
    AdaptiveMutex mutex;
    uint64_t counter = 0;
    std::atomic<int> inside{0};
    std::atomic<bool> overlap{false};

    std::vector<std::thread> threads;
    for (int thread = 0; thread < numThreads; ++thread) {
        threads.emplace_back([&] {
            for (int iteration = 0; iteration < iterations; ++iteration) {
                std::scoped_lock guard(mutex);
                if (inside.fetch_add(1) != 0) {
                    overlap = true;
                }
                ++counter;
                inside.fetch_sub(1);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_FALSE(overlap);
    EXPECT_EQ(uint64_t{numThreads} * iterations, counter);
}

/**
 * Threads which wait longer than they spin (and so park in
 * std::atomic::wait()) all get the mutex once it is released.
 */
TEST(AdaptiveMutexTest, ParkedWaitersAreWoken) {
    constexpr int numWaiters = 4;
    AdaptiveMutex mutex;
    std::atomic<int> started{0};
    std::atomic<int> acquired{0};

    mutex.lock();
    std::vector<std::thread> waiters;
    for (int waiter = 0; waiter < numWaiters; ++waiter) {
        waiters.emplace_back([&] {
            ++started;
            std::scoped_lock guard(mutex);
            ++acquired;
        });
    }
    while (started.load() != numWaiters) {
        std::this_thread::yield();
    }
    // Long enough for the waiters to be done spinning
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(0, acquired.load());
    mutex.unlock();

    for (auto& waiter : waiters) {
        waiter.join();
    }
    EXPECT_EQ(numWaiters, acquired.load());
    // ... and the mutex is free again
    EXPECT_TRUE(mutex.try_lock());
    mutex.unlock();
}

/** It works with std::unique_lock (deferred and try locking). */
TEST(AdaptiveMutexTest, UniqueLock) {
    AdaptiveMutex mutex;
    std::unique_lock<AdaptiveMutex> deferred(mutex, std::defer_lock);
    EXPECT_FALSE(deferred.owns_lock());
    deferred.lock();
    EXPECT_TRUE(deferred.owns_lock());

    bool acquired = true;
    std::thread other([&mutex, &acquired] {
        std::unique_lock<AdaptiveMutex> attempt(mutex, std::try_to_lock);
        acquired = attempt.owns_lock();
    });
    other.join();
    EXPECT_FALSE(acquired);

    deferred.unlock();
    std::unique_lock<AdaptiveMutex> attempt(mutex, std::try_to_lock);
    EXPECT_TRUE(attempt.owns_lock());
}
