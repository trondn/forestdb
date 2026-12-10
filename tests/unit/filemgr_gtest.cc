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

#include "checksum.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "forestdb_endian.h"
#include "test_fs.h"

#include <gtest/gtest.h>
#include <array>
#include <cstdio>
#include <cstring>
#include <span>
#include <vector>

namespace {

class FileMgrTest : public ::testing::Test {
protected:
    void SetUp() override {
        remove_path("filemgr_testfile");
    }

    void TearDown() override {
        FileMgr::shutdown();
        remove_path("filemgr_testfile");
    }
};

TEST_F(FileMgrTest, Basic) {
    const char* dbheader = "dbheader";
    const char* dbheader2 = "dbheader2222222222";
    std::array<char, 256> buf{};

    FileMgrConfig config{};
    config.blocksize = 4096;
    config.ncacheblock = 1024;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./filemgr_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    auto open_res2 = FileMgr::open(
            "./filemgr_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res2.has_value());
    FileMgr* file2 = open_res2.value();
    EXPECT_EQ(file, file2);

    file->update_header(
            std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(dbheader),
                                     std::strlen(dbheader) + 1),
            true);

    file->close(true, nullptr, nullptr);

    auto reopen_res = FileMgr::open(
            "./filemgr_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(reopen_res.has_value());
    file = reopen_res.value();

    ASSERT_EQ(std::strlen(dbheader) + 1, file->header.size);
    std::memcpy(buf.data(), file->header.data, file->header.size);
    EXPECT_STREQ(dbheader, buf.data());

    file->update_header(std::span<const uint8_t>(
                                reinterpret_cast<const uint8_t*>(dbheader2),
                                std::strlen(dbheader2) + 1),
                        true);

    file->close(true, nullptr, nullptr);
    // Release the reference still held by the second open above, so that
    // FileMgr::shutdown() in TearDown() can shut down the block cache.
    file2->close(true, nullptr, nullptr);
}

/**
 * Build a DB header payload of `len` bytes (filled with `fill`) whose last
 * four bytes hold the CRC FileMgr::open() checks.
 */
std::vector<uint8_t> make_header(size_t len, uint8_t fill) {
    std::vector<uint8_t> header(len, fill);
    const auto payload = len - sizeof(uint32_t);
    uint32_t crc = _endian_encode(get_checksum(header.data(), payload));
    std::memcpy(header.data() + payload, &crc, sizeof(crc));
    return header;
}

/**
 * A corrupt header length on disk must be reported as file corruption
 * (and open must fall back to the previous header) rather than reading
 * or copying past the end of the block.
 */
TEST_F(FileMgrTest, CorruptHeaderLength) {
    constexpr size_t blocksize = 4096;
    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 0;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    const auto first = make_header(32, 0x11);
    const auto second = make_header(48, 0x22);
    bid_t first_bid;
    bid_t second_bid;
    {
        auto open_res = FileMgr::open(
                "./filemgr_testfile", get_filemgr_ops(), &config, nullptr);
        ASSERT_TRUE(open_res.has_value());
        FileMgr* file = open_res.value();
        file->update_header(first, true);
        ASSERT_EQ(FDB_RESULT_SUCCESS, file->commit(true, nullptr));
        first_bid = file->get_header_bid();
        file->update_header(second, true);
        ASSERT_EQ(FDB_RESULT_SUCCESS, file->commit(true, nullptr));
        second_bid = file->get_header_bid();
        ASSERT_NE(first_bid, second_bid);
        file->close(true, nullptr, nullptr);
        FileMgr::shutdown();
    }

    // Overwrite the length of the second header with a value larger than
    // the block
    {
        FILE* fp = std::fopen("./filemgr_testfile", "r+b");
        ASSERT_NE(nullptr, fp);
        const long offset = static_cast<long>(
                second_bid * blocksize + blocksize - BLK_MARKER_SIZE -
                sizeof(filemgr_magic_t) - sizeof(filemgr_header_len_t));
        ASSERT_EQ(0, std::fseek(fp, offset, SEEK_SET));
        const std::array<uint8_t, 2> bad_len{0xff, 0xff};
        ASSERT_EQ(bad_len.size(),
                  std::fwrite(bad_len.data(), 1, bad_len.size(), fp));
        std::fclose(fp);
    }

    config.options = 0;
    auto open_res = FileMgr::open(
            "./filemgr_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    // open() skipped the corrupt header and used the previous one
    EXPECT_EQ(first_bid, file->get_header_bid());
    ASSERT_EQ(first.size(), file->header.size);
    EXPECT_EQ(0, std::memcmp(first.data(), file->header.data, first.size()));

    std::vector<uint8_t> buf(blocksize);
    auto fetched = file->fetch_header(second_bid, buf, nullptr);
    ASSERT_FALSE(fetched.has_value());
    EXPECT_EQ(FDB_RESULT_FILE_CORRUPTION, fetched.error());

    // The previous header can't be found through the corrupt one
    EXPECT_FALSE(file->fetch_prev_header(second_bid, buf, nullptr));

    file->close(true, nullptr, nullptr);
}

/**
 * Verify that compare_directory_paths() detects whether two files are in
 * the same directory. Windows accepts both '/' and '\\' as separators,
 * and mixing them must still be handled correctly.
 */
TEST(FileMgrPathTest, CompareDirectoryPaths) {
    EXPECT_EQ(0, compare_directory_paths("./dir/file1", "./dir/file2"));
    EXPECT_EQ(0, compare_directory_paths("file1", "file2"));
    EXPECT_NE(0,
              compare_directory_paths("./original_dir/file",
                                      "./backup_dir/file"));
    EXPECT_NE(0, compare_directory_paths("./dir/file", "file"));
#if defined(WIN32) || defined(_WIN32)
    EXPECT_EQ(0, compare_directory_paths(".\\dir\\file1", "./dir/file2"));
    EXPECT_NE(0,
              compare_directory_paths(".\\original_dir\\file",
                                      ".\\backup_dir\\file"));
#endif
}

} // namespace
