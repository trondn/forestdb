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

#include "arch.h"
#include "option.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <vector>

/**
 * Custom deleter for memory allocated via malloc_align().
 */
struct AlignedDeleter {
    void operator()(void* ptr) const noexcept {
        free_align(ptr);
    }
};

/**
 * Smart pointer owning a byte buffer allocated with malloc_align().
 */
using AlignedBufferPtr = std::unique_ptr<uint8_t[], AlignedDeleter>;

/**
 * Allocate a byte buffer aligned to the requested boundary.
 *
 * @param size Number of bytes to allocate.
 * @param alignment Required alignment in bytes (defaults to FDB_SECTOR_SIZE).
 * @return Owning pointer to the aligned buffer, or nullptr on allocation
 *         failure.
 */
inline AlignedBufferPtr make_aligned_buffer(
        size_t size, size_t alignment = FDB_SECTOR_SIZE) {
    void* raw = nullptr;
    malloc_align(raw, alignment, size);
    return AlignedBufferPtr(static_cast<uint8_t*>(raw));
}

/**
 * Custom deleter for memory allocated via C malloc/calloc/realloc.
 */
struct MallocDeleter {
    void operator()(void* ptr) const noexcept {
        free(ptr);
    }
};

/**
 * Smart pointer owning memory allocated via C malloc/calloc/realloc.
 */
template <typename T = uint8_t>
using MallocPtr = std::unique_ptr<T, MallocDeleter>;

/**
 * Fixed capacity (in bytes) of buffers managed by PooledKeyBufferPtr.
 */
inline constexpr size_t pooled_key_buffer_size = 65536;

/**
 * Custom deleter that returns 64 KiB key buffers to a bounded thread-local
 * pool so short-lived iterators avoid repeated large heap allocations.
 */
struct PooledKeyBufferDeleter {
    void operator()(uint8_t* ptr) const noexcept {
        if (!ptr) {
            return;
        }
        auto& pool = local_pool();
        if (pool.size() < max_pooled) {
            pool.emplace_back(ptr);
        } else {
            // NOLINTNEXTLINE(modernize-avoid-c-arrays)
            delete[] ptr;
        }
    }

    static constexpr size_t max_pooled = 4;
    static std::vector<std::unique_ptr<uint8_t[]>>& local_pool() {
        // NOLINTNEXTLINE(modernize-avoid-c-arrays)
        thread_local std::vector<std::unique_ptr<uint8_t[]>> pool;
        return pool;
    }
};

/**
 * Smart pointer owning a pooled 64 KiB key buffer.
 */
using PooledKeyBufferPtr = std::unique_ptr<uint8_t[], PooledKeyBufferDeleter>;

/**
 * Acquire an uninitialized 64 KiB key buffer from the thread-local pool,
 * allocating a new one if the pool is empty.
 */
inline PooledKeyBufferPtr acquire_key_buffer() {
    auto& pool = PooledKeyBufferDeleter::local_pool();
    if (!pool.empty()) {
        uint8_t* ptr = pool.back().release();
        pool.pop_back();
        return PooledKeyBufferPtr(ptr);
    }
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    return PooledKeyBufferPtr(new uint8_t[pooled_key_buffer_size]);
}
