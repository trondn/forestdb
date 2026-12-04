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

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <utility>

#include "raii_utils.h"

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
