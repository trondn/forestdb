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
#include <cstring>
#include <span>

#include "filemgr.h"
#include "filemgr_ops.h"
#include "test_fs.h"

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
