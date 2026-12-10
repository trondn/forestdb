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

#include "docio.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "test_fs.h"

#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace {

class DocioTest : public ::testing::Test {
protected:
    void SetUp() override {
        remove_path("docio_testfile");
        remove_path("docio_stale_regions_testfile");
    }

    void TearDown() override {
        FileMgr::shutdown();
        remove_path("docio_testfile");
        remove_path("docio_stale_regions_testfile");
    }
};

uint32_t set_doc(DocioObject* doc,
                 const char* key,
                 const char* meta,
                 const char* body) {
    std::strcpy(static_cast<char*>(doc->key), key);
    doc->length.keylen = std::strlen(static_cast<char*>(doc->key)) + 1;
    std::strcpy(static_cast<char*>(doc->meta), meta);
    doc->length.metalen = std::strlen(static_cast<char*>(doc->meta)) + 1;
    std::strcpy(static_cast<char*>(doc->body), body);
    doc->length.bodylen = std::strlen(static_cast<char*>(doc->body)) + 1;

    return sizeof(DocioLength) + doc->length.keylen + doc->length.metalen +
           doc->length.bodylen;
}

TEST_F(DocioTest, Basic) {
    constexpr int blocksize = 128;
    std::array<char, 1024> keybuf{};
    std::array<char, 1024> metabuf{};
    std::array<char, 4096> bodybuf{};
    DocioObject doc{};
    doc.key = keybuf.data();
    doc.meta = metabuf.data();
    doc.body = bodybuf.data();

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 1024;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./docio_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    auto handle_res = DocioHandle::create(file, false);
    ASSERT_TRUE(handle_res.has_value());
    auto& handle = *handle_res.value();

    set_doc(&doc,
            "this_is_key",
            "this_is_metadata",
            "this_is_body_lawiefjaawleif");
    ASSERT_TRUE(handle.append_doc(&doc, 0).has_value());

    set_doc(&doc, "this_is_key2", "this_is_metadata2", "hello_world");
    ASSERT_TRUE(handle.append_doc(&doc, 0).has_value());

    set_doc(&doc, "key3", "a", "b");
    ASSERT_TRUE(handle.append_doc(&doc, 0).has_value());

    set_doc(&doc, "key4", "a", "b");
    ASSERT_TRUE(handle.append_doc(&doc, 0).has_value());

    set_doc(&doc, "key5", "a", "b");
    ASSERT_TRUE(handle.append_doc(&doc, 0).has_value());

    doc.length.keylen = 1;
    doc.length.metalen = 1;
    doc.length.bodylen = 190;
    ASSERT_TRUE(handle.append_doc(&doc, 0).has_value());

    auto key_res = handle.read_doc_key(
            81, {reinterpret_cast<uint8_t*>(keybuf.data()), keybuf.size()});
    (void)key_res;

    file->commit(true, nullptr);
    file->close(true, nullptr, nullptr);
}

/**
 * Verify that FileMgr::actual_stale_regions() splits a document which
 * spans multiple (non-consecutive capable) blocks into one region per
 * block, and returns no regions for an empty range.
 */
TEST_F(DocioTest, ActualStaleRegions) {
    constexpr size_t blocksize = 128;
    std::array<char, 1024> keybuf{};
    std::array<char, 1024> metabuf{};
    std::array<char, 4096> bodybuf{};
    DocioObject doc{};
    doc.key = keybuf.data();
    doc.meta = metabuf.data();
    doc.body = bodybuf.data();

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 1024;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open("./docio_stale_regions_testfile",
                                  get_filemgr_ops(),
                                  &config,
                                  nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    auto handle_res = DocioHandle::create(file, false);
    ASSERT_TRUE(handle_res.has_value());
    auto& handle = *handle_res.value();

    // A document much larger than a block, so that it spans many blocks.
    set_doc(&doc, "key", "meta", "body");
    std::fill_n(bodybuf.begin(), 1000, 'x');
    bodybuf[1000] = '\0';
    doc.length.bodylen = 1001;
    auto app_res = handle.append_doc(&doc, 0);
    ASSERT_TRUE(app_res.has_value());
    const uint64_t offset = *app_res;

    // Only the regions covering 'length' bytes from 'offset' are returned,
    // so any length up to the size of the document can be used.
    const size_t length = sizeof(DocioLength) + doc.length.keylen +
                          doc.length.metalen + doc.length.bodylen;
    const auto regions = file->actual_stale_regions(offset, length);

    ASSERT_GT(regions.size(), 1U);
    EXPECT_EQ(offset, regions.front().pos);

    size_t data_size = 0;
    for (size_t idx = 0; idx < regions.size(); ++idx) {
        const auto& region = regions[idx];
        const uint64_t block_offset = region.pos % blocksize;
        EXPECT_GT(region.len, 0U);
        // Each region lies within a single block.
        EXPECT_EQ(region.pos / blocksize,
                  (region.pos + region.len - 1) / blocksize);
        if (idx > 0) {
            // ... and all but the first start at the beginning of a block.
            EXPECT_EQ(0U, block_offset);
        }
        if (idx + 1 < regions.size()) {
            // All but the last extend to the end of the block (including
            // the block metadata).
            EXPECT_EQ(blocksize, block_offset + region.len);
        }
        data_size += std::min<size_t>(
                region.len, blocksize - DOCBLK_META_SIZE - block_offset);
    }
    // The regions cover exactly 'length' bytes of document data.
    EXPECT_EQ(length, data_size);

    // An empty range has no stale regions.
    EXPECT_TRUE(file->actual_stale_regions(offset, 0).empty());

    file->commit(true, nullptr);
    file->close(true, nullptr, nullptr);
}

TEST(DocioScratchGuardTest, ResetFreesAndClears) {
    DocioScratchGuard guard;
    guard.doc.key = malloc(8);
    guard.doc.meta = malloc(8);
    guard.doc.body = malloc(8);
    guard.reset();
    EXPECT_EQ(nullptr, guard.doc.key);
    EXPECT_EQ(nullptr, guard.doc.meta);
    EXPECT_EQ(nullptr, guard.doc.body);
    // Resetting an empty guard is a no-op
    guard.reset();
}

TEST(DocioScratchGuardTest, ReleaseKeyOnlyReleasesCurrentKey) {
    void* handed_over = nullptr;
    {
        DocioScratchGuard guard;
        guard.doc.key = malloc(8);
        handed_over = guard.doc.key;
        guard.release_key();
        EXPECT_EQ(nullptr, guard.doc.key);
        EXPECT_TRUE(guard.owns_key);

        // A key read into the same guard afterwards is still owned (and
        // freed) by the guard; LeakSanitizer flags it otherwise.
        guard.doc.key = malloc(8);
        guard.reset();
        EXPECT_EQ(nullptr, guard.doc.key);
    }
    // The released key is still valid and owned by the new owner
    memset(handed_over, 0, 8);
    free(handed_over);
}

TEST(DocioScratchGuardTest, BorrowedKeyIsNotFreed) {
    std::array<char, 8> key_buffer{};
    {
        DocioScratchGuard guard(false);
        guard.doc.key = key_buffer.data();
        guard.doc.meta = malloc(8);
        guard.reset();
        EXPECT_EQ(key_buffer.data(), guard.doc.key);
        EXPECT_EQ(nullptr, guard.doc.meta);
    }
}

TEST(DocioBatchGuardTest, FreesEverySlot) {
    std::vector<DocioObject> batch(4);
    batch[0].key = malloc(8);
    batch[1].meta = malloc(8);
    batch[3].key = malloc(8);
    batch[3].meta = malloc(8);
    batch[3].body = malloc(8);
    {
        DocioBatchGuard guard(batch);
    }
    for (const auto& doc : batch) {
        EXPECT_EQ(nullptr, doc.key);
        EXPECT_EQ(nullptr, doc.meta);
        EXPECT_EQ(nullptr, doc.body);
    }
}

} // namespace
