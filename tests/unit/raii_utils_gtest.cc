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

#include "raii_utils.h"

#include <gtest/gtest.h>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <utility>

TEST(RaiiUtilsTest, AlignedBuffer) {
    constexpr size_t buf_size = 4096;
    auto buffer = make_aligned_buffer(buf_size);
    ASSERT_NE(buffer, nullptr);
    EXPECT_EQ(uintptr_t{0},
              reinterpret_cast<uintptr_t>(buffer.get()) % FDB_SECTOR_SIZE);

    std::memset(buffer.get(), 0x5a, buf_size);
    EXPECT_EQ(uint8_t{0x5a}, buffer[0]);
    EXPECT_EQ(uint8_t{0x5a}, buffer[buf_size - 1]);

    // Move semantics transfer ownership cleanly.
    auto moved = std::move(buffer);
    EXPECT_EQ(buffer, nullptr);
    ASSERT_NE(moved, nullptr);
    EXPECT_EQ(uint8_t{0x5a}, moved[buf_size - 1]);

    // Custom alignment (e.g. 4096 bytes).
    auto page_buf = make_aligned_buffer(buf_size, 4096);
    ASSERT_NE(page_buf, nullptr);
    EXPECT_EQ(uintptr_t{0}, reinterpret_cast<uintptr_t>(page_buf.get()) % 4096);
}

TEST(RaiiUtilsTest, MallocPtr) {
    MallocPtr<char> str(static_cast<char*>(std::malloc(16)));
    ASSERT_NE(str, nullptr);
    std::strcpy(str.get(), "forestdb");
    EXPECT_STREQ("forestdb", str.get());

    MallocPtr<char> moved = std::move(str);
    EXPECT_EQ(str, nullptr);
    ASSERT_NE(moved, nullptr);
    EXPECT_STREQ("forestdb", moved.get());
}

TEST(RaiiUtilsTest, PooledKeyBuffer) {
    uint8_t* first_raw = nullptr;
    {
        auto buf = acquire_key_buffer();
        ASSERT_NE(buf, nullptr);
        first_raw = buf.get();
        buf[0] = 0xaa;
        buf[pooled_key_buffer_size - 1] = 0x55;
        EXPECT_EQ(uint8_t{0xaa}, buf[0]);
        EXPECT_EQ(uint8_t{0x55}, buf[pooled_key_buffer_size - 1]);
    }
    // Re-acquiring on the same thread should reuse the pooled buffer.
    auto reused = acquire_key_buffer();
    EXPECT_EQ(first_raw, reused.get());

    // Acquiring more than max_pooled buffers should still succeed and release
    // the excess cleanly when they go out of scope.
    std::vector<PooledKeyBufferPtr> buffers;
    for (size_t idx = 0; idx < PooledKeyBufferDeleter::max_pooled + 2; ++idx) {
        buffers.push_back(acquire_key_buffer());
        ASSERT_NE(buffers.back(), nullptr);
    }
}

TEST(RaiiUtilsTest, SmallBuffer) {
    SmallBuffer<uint8_t, 8> buf;
    EXPECT_TRUE(buf.empty());
    EXPECT_EQ(size_t{0}, buf.size());

    // Inline path
    buf.assign(4, 0x11);
    EXPECT_EQ(size_t{4}, buf.size());
    EXPECT_EQ(uint8_t{0x11}, buf[0]);
    EXPECT_EQ(uint8_t{0x11}, buf[3]);

    // Copy on inline path
    SmallBuffer<uint8_t, 8> copy(buf);
    EXPECT_EQ(size_t{4}, copy.size());
    EXPECT_EQ(uint8_t{0x11}, copy[3]);

    // Heap fallback path
    const uint8_t src[12] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};
    buf.assign(src, src + 12);
    EXPECT_EQ(size_t{12}, buf.size());
    EXPECT_EQ(uint8_t{11}, buf[11]);

    // Shrinking back to inline size
    buf.resize(2);
    EXPECT_EQ(size_t{2}, buf.size());
    EXPECT_EQ(uint8_t{0}, buf[0]);
    EXPECT_EQ(uint8_t{1}, buf[1]);
}
