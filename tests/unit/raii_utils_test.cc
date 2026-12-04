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

#include <cstdint>
#include <cstdlib>
#include <cstring>

#include "raii_utils.h"
#include "test.h"

static void aligned_buffer_test() {
    TEST_INIT();

    constexpr size_t buf_size = 4096;
    auto buffer = make_aligned_buffer(buf_size);
    TEST_CHK(buffer != nullptr);
    TEST_CHK_EQ(uintptr_t{0},
                reinterpret_cast<uintptr_t>(buffer.get()) % FDB_SECTOR_SIZE);

    std::memset(buffer.get(), 0x5a, buf_size);
    TEST_CHK_EQ(uint8_t{0x5a}, buffer[0]);
    TEST_CHK_EQ(uint8_t{0x5a}, buffer[buf_size - 1]);

    // Move semantics transfer ownership cleanly.
    auto moved = std::move(buffer);
    TEST_CHK(buffer == nullptr);
    TEST_CHK(moved != nullptr);
    TEST_CHK_EQ(uint8_t{0x5a}, moved[buf_size - 1]);

    // Custom alignment (e.g. 4096 bytes).
    auto page_buf = make_aligned_buffer(buf_size, 4096);
    TEST_CHK(page_buf != nullptr);
    TEST_CHK_EQ(uintptr_t{0},
                reinterpret_cast<uintptr_t>(page_buf.get()) % 4096);

    TEST_RESULT("aligned buffer test");
}

static void malloc_ptr_test() {
    TEST_INIT();

    MallocPtr<char> str(static_cast<char*>(std::malloc(16)));
    TEST_CHK(str != nullptr);
    std::strcpy(str.get(), "forestdb");
    TEST_CHK_EQ(0, std::strcmp(str.get(), "forestdb"));

    MallocPtr<char> moved = std::move(str);
    TEST_CHK(str == nullptr);
    TEST_CHK(moved != nullptr);
    TEST_CHK_EQ(0, std::strcmp(moved.get(), "forestdb"));

    TEST_RESULT("malloc ptr test");
}

int main() {
    aligned_buffer_test();
    malloc_ptr_test();
    return 0;
}
