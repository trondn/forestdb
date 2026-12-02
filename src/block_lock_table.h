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

#include <algorithm>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <utility>
#include <vector>

#include "common.h"

/**
 * A reader/writer lock per block ID.
 *
 * Any number of readers may hold the lock of a block at the same time,
 * while a writer holds it exclusively. Locks of different blocks never
 * conflict, so a thread may hold the locks of several blocks.
 *
 * Only the blocks which are locked (or waited for) use any memory: they
 * are kept in a small vector which is searched linearly, as there are
 * only a few of them at a time (at most one per thread doing I/O). No
 * memory is allocated once the vector has grown to that size.
 *
 * There is no fairness between readers and writers: a writer waits until
 * there are no readers, and readers which keep arriving may delay it.
 */
class BlockLockTable {
public:
    /**
     * Holds the lock of a block until it is destroyed or reset().
     */
    class Guard {
    public:
        Guard() = default;

        Guard(Guard&& other) noexcept
            : table(std::exchange(other.table, nullptr)),
              bid(other.bid),
              exclusive(other.exclusive) {
        }

        Guard& operator=(Guard&& other) noexcept {
            if (this != &other) {
                reset();
                table = std::exchange(other.table, nullptr);
                bid = other.bid;
                exclusive = other.exclusive;
            }
            return *this;
        }

        Guard(const Guard&) = delete;
        Guard& operator=(const Guard&) = delete;

        ~Guard() {
            reset();
        }

        /**
         * Release the lock (does nothing if it isn't held).
         */
        void reset() {
            if (table) {
                table->unlock(bid, exclusive);
                table = nullptr;
            }
        }

        /** @return true if the guard holds a lock. */
        bool owns_lock() const {
            return table != nullptr;
        }

    private:
        friend class BlockLockTable;

        Guard(BlockLockTable* table, bid_t bid, bool exclusive)
            : table(table), bid(bid), exclusive(exclusive) {
        }

        BlockLockTable* table = nullptr;
        bid_t bid = 0;
        bool exclusive = false;
    };

    BlockLockTable() = default;
    BlockLockTable(const BlockLockTable&) = delete;
    BlockLockTable& operator=(const BlockLockTable&) = delete;

    /**
     * Lock a block for reading, waiting while a writer holds it.
     *
     * @param bid The block to lock.
     * @return The guard which holds the lock.
     */
    [[nodiscard]] Guard lock_shared(bid_t bid) {
        acquire(bid, false);
        return {this, bid, false};
    }

    /**
     * Lock a block for writing, waiting while anyone else holds it.
     *
     * @param bid The block to lock.
     * @return The guard which holds the lock.
     */
    [[nodiscard]] Guard lock(bid_t bid) {
        acquire(bid, true);
        return {this, bid, true};
    }

private:
    /** The state of a block which is locked or waited for. */
    struct Entry {
        bid_t bid;
        /** The number of readers holding the lock. */
        uint32_t readers;
        /** True if a writer holds the lock. */
        bool writer;
        /** The number of threads waiting for the lock. */
        uint32_t waiters;
    };

    std::vector<Entry>::iterator find(bid_t bid) {
        return std::ranges::find_if(entries, [bid](const Entry& entry) {
            return entry.bid == bid;
        });
    }

    void acquire(bid_t bid, bool exclusive) {
        std::unique_lock<std::mutex> guard(mutex);
        bool waited = false;
        while (true) {
            auto entry = find(bid);
            if (entry == entries.end()) {
                // Nobody holds or waits for the block (and as the entry of a
                // block is kept while it has waiters, we haven't waited).
                entries.push_back({.bid = bid,
                                   .readers = exclusive ? 0u : 1u,
                                   .writer = exclusive,
                                   .waiters = 0});
                return;
            }
            if (waited) {
                --entry->waiters;
            }
            const bool available =
                    !entry->writer && (!exclusive || entry->readers == 0);
            if (available) {
                if (exclusive) {
                    entry->writer = true;
                } else {
                    ++entry->readers;
                }
                return;
            }
            ++entry->waiters;
            waited = true;
            // The entry may move while we wait, so look it up again
            cond.wait(guard);
        }
    }

    void unlock(bid_t bid, bool exclusive) {
        std::unique_lock<std::mutex> guard(mutex);
        auto entry = find(bid);
        if (exclusive) {
            entry->writer = false;
        } else {
            --entry->readers;
        }
        if (entry->writer || entry->readers > 0) {
            // Still held by other readers; nobody can be granted the lock
            return;
        }
        if (entry->waiters == 0) {
            // Nobody holds or waits for the block: forget it
            *entry = entries.back();
            entries.pop_back();
            return;
        }
        guard.unlock();
        // The condition variable is shared by all the blocks, so wake all
        // the waiters (contention on the same block is rare).
        cond.notify_all();
    }

    std::mutex mutex;
    std::condition_variable cond;
    /** The blocks which are locked or waited for (protected by mutex). */
    std::vector<Entry> entries;
};
