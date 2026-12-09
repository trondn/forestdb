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

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <array>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <span>
#include <utility>

#include "btree.h"
#include "btree_kv.h"
#include "btreeblock.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "raii_utils.h"
#include "test_fs.h"

namespace {

class BtreeBlockTest : public ::testing::Test {
protected:
    void SetUp() override {
        remove_path("btreeblock_testfile");
    }

    void TearDown() override {
        FileMgr::shutdown();
        remove_path("btreeblock_testfile");
    }
};

void print_btree(BTree* /*btree*/, void* key, void* value) {
    std::fprintf(stderr,
                 "(%" PRIu64 " %" PRIu64 ")",
                 *static_cast<uint64_t*>(key),
                 *static_cast<uint64_t*>(value));
}

template <typename... Args>
void format_buf(std::span<char> buf,
                fmt::format_string<Args...> fmt_str,
                Args&&... args) {
    auto res = fmt::format_to_n(
            buf.data(), buf.size() - 1, fmt_str, std::forward<Args>(args)...);
    *res.out = '\0';
}

inline int is_subblock(bid_t subbid) {
    const uint8_t flag = (subbid >> (8 * (sizeof(bid_t) - 2))) & 0x00ff;
    return flag;
}

inline void subbid2bid(bid_t subbid,
                       size_t* subblock_no,
                       size_t* idx,
                       bid_t* bid) {
    const uint8_t flag = (subbid >> (8 * (sizeof(bid_t) - 2))) & 0x00ff;
    *subblock_no = flag >> 5;
    // Distinguish subblock_no == 0 from non-subblock.
    *subblock_no -= 1;
    *idx = flag & (0x20 - 0x01);
    *bid = static_cast<bid_t>(subbid << 16) >> 16;
}

TEST_F(BtreeBlockTest, Basic) {
    constexpr int ksize = 8;
    constexpr int vsize = 8;
    const int nodesize = ((ksize + vsize) * 4) + sizeof(BNode);
    const int blocksize = nodesize * 2;

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 0;
    config.flag = 0x0;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle btree_handle;
    btree_handle.init(file, nodesize);

    BTree btree;
    btree.init(&btree_handle,
               btreeblk_get_ops(),
               btree_kv_get_ku64_vu64(),
               nodesize,
               ksize,
               vsize,
               0x0,
               nullptr);

    uint64_t key = 0;
    uint64_t val = 0;
    for (int idx = 0; idx < 6; ++idx) {
        key = idx;
        val = idx * 10;
        btree.insert(&key, &val);
    }
    btree.print_node(print_btree);

    for (int idx = 6; idx < 12; ++idx) {
        key = idx;
        val = idx * 10;
        btree.insert(&key, &val);
    }
    btree.print_node(print_btree);
    btree_handle.end();

    key = 4;
    val = 44;
    btree.insert(&key, &val);
    btree.print_node(print_btree);
    btree_handle.end();
    file->commit(true, nullptr);

    key = 5;
    val = 55;
    btree.insert(&key, &val);
    btree.print_node(print_btree);
    btree_handle.end();
    file->commit(true, nullptr);

    key = 5;
    val = 59;
    btree.insert(&key, &val);
    btree.print_node(print_btree);
    btree_handle.end();
    file->commit(true, nullptr);

    BTree btree2;
    btree2.init_from_bid(&btree_handle,
                         btreeblk_get_ops(),
                         btree_kv_get_ku64_vu64(),
                         nodesize,
                         btree.root_bid);
    btree2.print_node(print_btree);

    btree_handle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(BtreeBlockTest, Iterator) {
    constexpr int ksize = 8;
    constexpr int vsize = 8;
    const int nodesize = ((ksize + vsize) * 4) + sizeof(BNode);
    const int blocksize = nodesize * 2;

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 0;
    config.flag = 0x0;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle btree_handle;
    btree_handle.init(file, nodesize);

    BTree btree;
    btree.init(&btree_handle,
               btreeblk_get_ops(),
               btree_kv_get_ku64_vu64(),
               nodesize,
               ksize,
               vsize,
               0x0,
               nullptr);

    uint64_t key = 0;
    uint64_t val = 0;
    for (int idx = 0; idx < 6; ++idx) {
        key = idx * 2;
        val = idx * 10;
        btree.insert(&key, &val);
    }
    btree.print_node(print_btree);

    for (int idx = 6; idx < 12; ++idx) {
        key = idx * 2;
        val = idx * 10;
        btree.insert(&key, &val);
    }
    btree.print_node(print_btree);
    btree_handle.end();

    file->commit(true, nullptr);

    BTreeIterator iter;
    key = 4;
    iter.init(&btree, &key);
    for (int idx = 0; idx < 3; ++idx) {
        iter.next(&key, &val);
    }
    iter.reset();

    key = 7;
    iter.init(&btree, &key);
    for (int idx = 0; idx < 3; ++idx) {
        iter.next(&key, &val);
    }
    iter.reset();

    iter.init(&btree, nullptr);
    for (int idx = 0; idx < 30; ++idx) {
        const BTreeResult res = iter.next(&key, &val);
        if (res == BTreeResult::BTREE_RESULT_FAIL) {
            break;
        }
    }
    iter.reset();

    btree_handle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(BtreeBlockTest, TwoBtree) {
    const int nodesize = sizeof(BNode) + (16 * 4);
    const int blocksize = nodesize * 4;

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 1024;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle btreeblk_handle;
    btreeblk_handle.init(file, nodesize);

    BTree btree_a;
    BTree btree_b;
    btree_a.init(&btreeblk_handle,
                 btreeblk_get_ops(),
                 btree_kv_get_ku64_vu64(),
                 nodesize,
                 8,
                 8,
                 0x0,
                 nullptr);
    btree_b.init(&btreeblk_handle,
                 btreeblk_get_ops(),
                 btree_kv_get_ku64_vu64(),
                 nodesize,
                 8,
                 8,
                 0x0,
                 nullptr);

    for (int idx = 0; idx < 12; ++idx) {
        uint64_t key = idx * 2;
        uint64_t val = key * 10;
        btree_a.insert(&key, &val);

        key = idx * 2 + 1;
        val = key * 10 + 5;
        btree_b.insert(&key, &val);
    }

    // Print the trees while their blocks are still available.
    btree_a.print_node(print_btree);
    btree_b.print_node(print_btree);

    btreeblk_handle.end();
    file->commit(true, nullptr);
    btreeblk_handle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(BtreeBlockTest, Range) {
    constexpr int num_keys = 16;
    constexpr int den = 5;
    constexpr int blocksize = 512;

    FileMgrConfig fconfig{};
    fconfig.blocksize = blocksize;
    fconfig.ncacheblock = 0;
    fconfig.options = FILEMGR_CREATE;
    fconfig.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle bhandle;
    bhandle.init(file, blocksize);

    BTree btree;
    btree.init(&bhandle,
               btreeblk_get_ops(),
               btree_kv_get_ku64_vu64(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               nullptr);

    uint64_t key = 0;
    uint64_t value = 0;
    uint64_t key_end = 0;
    for (int idx = 0; idx < num_keys; ++idx) {
        key = idx;
        value = idx * 10;
        btree.insert(&key, &value);
        bhandle.end();
    }

    for (int idx = 0; idx < den; ++idx) {
        btree.get_key_range(idx, den, &key, &key_end);
    }

    bhandle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(BtreeBlockTest, Subblock) {
    constexpr int blocksize = 4096;
    std::array<char, 256> keybuf{};
    std::array<char, 256> valuebuf{};
    std::array<char, 256> temp{};

    FileMgrConfig fconfig{};
    fconfig.blocksize = blocksize;
    fconfig.ncacheblock = 0;
    fconfig.options = FILEMGR_CREATE;
    fconfig.num_wal_shards = 8;

    MallocPtr<BTreeKVOps> ops(btree_kv_get_kb64_vb64(nullptr));

    // Btree initialization using large metadata test.
    auto open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    std::array<uint8_t, 4096> meta_buf{};
    BTreeMeta meta{};
    meta.data = meta_buf.data();

    BTreeBlkHandle bhandle;
    BTree btree;
    size_t subblock_no = 0;
    size_t subblock_idx = 0;
    bid_t bid = 0;

    meta.size = 120;
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               &meta);
    EXPECT_TRUE(is_subblock(btree.root_bid));
    subbid2bid(btree.root_bid, &subblock_no, &subblock_idx, &bid);
    EXPECT_EQ(1U, subblock_no);
    bhandle.reset();

    meta.size = 250;
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               &meta);
    EXPECT_TRUE(is_subblock(btree.root_bid));
    subbid2bid(btree.root_bid, &subblock_no, &subblock_idx, &bid);
    EXPECT_EQ(2U, subblock_no);
    bhandle.reset();

    meta.size = 510;
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               &meta);
    EXPECT_TRUE(is_subblock(btree.root_bid));
    subbid2bid(btree.root_bid, &subblock_no, &subblock_idx, &bid);
    EXPECT_EQ(3U, subblock_no);
    bhandle.reset();

    meta.size = 1020;
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               &meta);
    EXPECT_TRUE(is_subblock(btree.root_bid));
    subbid2bid(btree.root_bid, &subblock_no, &subblock_idx, &bid);
    EXPECT_EQ(4U, subblock_no);
    bhandle.reset();

    meta.size = 2040;
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               &meta);
    EXPECT_FALSE(is_subblock(btree.root_bid));
    bhandle.reset();

    meta.size = 4090;
    bhandle.init(file, blocksize);
    const BTreeResult init_res = btree.init(&bhandle,
                                            btreeblk_get_ops(),
                                            ops.get(),
                                            blocksize,
                                            sizeof(uint64_t),
                                            sizeof(uint64_t),
                                            0x0,
                                            &meta);
    EXPECT_EQ(BTreeResult::BTREE_RESULT_FAIL, init_res);

    bhandle.reset();
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();

    // Coverage: enlarge case 1-1.
    remove_path("btreeblock_testfile");
    open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    file = open_res.value();
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               nullptr);
    for (int idx = 0; idx < 256; ++idx) {
        format_buf(keybuf, "{:08d}", idx);
        format_buf(valuebuf, "{:08x}", idx);
        btree.insert(keybuf.data(), valuebuf.data());
        bhandle.end();
        for (int check_idx = 0; check_idx <= idx; ++check_idx) {
            format_buf(keybuf, "{:08d}", check_idx);
            format_buf(valuebuf, "{:08x}", check_idx);
            btree.find(keybuf.data(), temp.data());
            bhandle.end();
            EXPECT_EQ(0,
                      std::memcmp(valuebuf.data(),
                                  temp.data(),
                                  std::strlen(valuebuf.data())));
        }
    }
    bhandle.reset();
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();

    // Coverage: enlarge case 1-2, move case 1.
    remove_path("btreeblock_testfile");
    open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    file = open_res.value();
    bhandle.init(file, blocksize);
    btree.init(&bhandle,
               btreeblk_get_ops(),
               ops.get(),
               blocksize,
               sizeof(uint64_t),
               sizeof(uint64_t),
               0x0,
               nullptr);
    for (int idx = 0; idx < 256; ++idx) {
        format_buf(keybuf, "{:08d}", idx);
        format_buf(valuebuf, "{:08x}", idx);
        btree.insert(keybuf.data(), valuebuf.data());
        bhandle.end();
        file->commit(true, nullptr);
        for (int check_idx = 0; check_idx <= idx; ++check_idx) {
            format_buf(keybuf, "{:08d}", check_idx);
            format_buf(valuebuf, "{:08x}", check_idx);
            btree.find(keybuf.data(), temp.data());
            bhandle.end();
            EXPECT_EQ(0,
                      std::memcmp(valuebuf.data(),
                                  temp.data(),
                                  std::strlen(valuebuf.data())));
        }
    }
    bhandle.reset();
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();

    // Coverage: enlarge case 1-1, 2-1, 2-2, 3-1.
    std::array<BTree, 64> btree_arr{};
    int nbtrees = 2;
    remove_path("btreeblock_testfile");
    open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    file = open_res.value();
    bhandle.init(file, blocksize);
    for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
        btree_arr[tree_idx].init(&bhandle,
                                 btreeblk_get_ops(),
                                 ops.get(),
                                 blocksize,
                                 sizeof(uint64_t),
                                 sizeof(uint64_t),
                                 0x0,
                                 nullptr);
    }
    for (int idx = 0; idx < 256; ++idx) {
        for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
            format_buf(keybuf, "{:02d}{:06d}", tree_idx, idx);
            format_buf(valuebuf, "{:02d}{:06x}", tree_idx, idx);
            btree_arr[tree_idx].insert(keybuf.data(), valuebuf.data());
            bhandle.end();
            for (int check_idx = 0; check_idx <= idx; ++check_idx) {
                format_buf(keybuf, "{:02d}{:06d}", tree_idx, check_idx);
                format_buf(valuebuf, "{:02d}{:06x}", tree_idx, check_idx);
                btree_arr[tree_idx].find(keybuf.data(), temp.data());
                bhandle.end();
                EXPECT_EQ(0,
                          std::memcmp(valuebuf.data(),
                                      temp.data(),
                                      std::strlen(valuebuf.data())));
            }
        }
    }
    bhandle.reset();
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();

    // Coverage: enlarge case 1-2, 2-1, 3-1, move case 1, 2-1, 2-2.
    nbtrees = 2;
    remove_path("btreeblock_testfile");
    open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    file = open_res.value();
    bhandle.init(file, blocksize);
    for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
        btree_arr[tree_idx].init(&bhandle,
                                 btreeblk_get_ops(),
                                 ops.get(),
                                 blocksize,
                                 sizeof(uint64_t),
                                 sizeof(uint64_t),
                                 0x0,
                                 nullptr);
    }
    for (int idx = 0; idx < 256; ++idx) {
        for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
            format_buf(keybuf, "{:02d}{:06d}", tree_idx, idx);
            format_buf(valuebuf, "{:02d}{:06x}", tree_idx, idx);
            btree_arr[tree_idx].insert(keybuf.data(), valuebuf.data());
            bhandle.end();
        }
        file->commit(true, nullptr);
        for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
            for (int check_idx = 0; check_idx <= idx; ++check_idx) {
                format_buf(keybuf, "{:02d}{:06d}", tree_idx, check_idx);
                format_buf(valuebuf, "{:02d}{:06x}", tree_idx, check_idx);
                btree_arr[tree_idx].find(keybuf.data(), temp.data());
                bhandle.end();
                EXPECT_EQ(0,
                          std::memcmp(valuebuf.data(),
                                      temp.data(),
                                      std::strlen(valuebuf.data())));
            }
        }
    }
    bhandle.reset();
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();

    // Coverage: enlarge case 1-1, 2-1, 3-2, move case 1, 2-1.
    nbtrees = 7;
    remove_path("btreeblock_testfile");
    open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    file = open_res.value();
    bhandle.init(file, blocksize);
    for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
        btree_arr[tree_idx].init(&bhandle,
                                 btreeblk_get_ops(),
                                 ops.get(),
                                 blocksize,
                                 sizeof(uint64_t),
                                 sizeof(uint64_t),
                                 0x0,
                                 nullptr);
    }
    for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
        const int nodesize = 128 * (1 << tree_idx);
        for (int idx = 0; idx < (nodesize - 16) / 16; ++idx) {
            format_buf(keybuf, "{:02d}{:06d}", tree_idx, idx);
            format_buf(valuebuf, "{:02d}{:06x}", tree_idx, idx);
            btree_arr[tree_idx].insert(keybuf.data(), valuebuf.data());
            bhandle.end();
        }
        file->commit(true, nullptr);
    }
    bhandle.reset();
    file->close(true, nullptr, nullptr);
    FileMgr::shutdown();

    // Coverage: enlarge case 1-1, 1-2, 2-1, 3-2, move case 1, 2-1.
    nbtrees = 7;
    remove_path("btreeblock_testfile");
    open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &fconfig, nullptr);
    ASSERT_TRUE(open_res.has_value());
    file = open_res.value();
    bhandle.init(file, blocksize);
    for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
        btree_arr[tree_idx].init(&bhandle,
                                 btreeblk_get_ops(),
                                 ops.get(),
                                 blocksize,
                                 sizeof(uint64_t),
                                 sizeof(uint64_t),
                                 0x0,
                                 nullptr);
    }
    for (int tree_idx = 0; tree_idx < nbtrees; ++tree_idx) {
        const int nodesize = 128 * (1 << tree_idx);
        for (int idx = 0; idx < (nodesize - 16) / 16; ++idx) {
            format_buf(keybuf, "{:02d}{:06d}", tree_idx, idx);
            format_buf(valuebuf, "{:02d}{:06x}", tree_idx, idx);
            btree_arr[tree_idx].insert(keybuf.data(), valuebuf.data());
            bhandle.end();
            file->commit(true, nullptr);
        }
    }
    bhandle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(BtreeBlockTest, ReverseIterator) {
    constexpr int ksize = 8;
    constexpr int vsize = 8;
    constexpr int nodesize = 256;

    FileMgrConfig config{};
    config.blocksize = nodesize;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./btreeblock_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle bhandle;
    bhandle.init(file, nodesize);
    MallocPtr<BTreeKVOps> kv_ops(btree_kv_get_kb64_vb64(nullptr));

    BTree btree;
    btree.init(&bhandle,
               btreeblk_get_ops(),
               kv_ops.get(),
               nodesize,
               ksize,
               vsize,
               0x0,
               nullptr);

    uint64_t key = 0;
    uint64_t val = 0;
    for (uint64_t idx = 10; idx < 40; ++idx) {
        key = _endian_encode(idx * 0x10);
        val = _endian_encode(idx * 0x100);
        btree.insert(&key, &val);
        bhandle.end();
    }

    BTreeIterator iter;
    BTreeResult res;
    int count = 0;
    iter.init(&btree, nullptr);
    while ((res = iter.next(&key, &val)) == BTreeResult::BTREE_RESULT_SUCCESS) {
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(static_cast<uint64_t>(count + 10) * 0x10, key);
        EXPECT_EQ(static_cast<uint64_t>(count + 10) * 0x100, val);
        count++;
    }
    bhandle.end();
    iter.reset();
    EXPECT_EQ(30, count);

    count = 0;
    key = _endian_encode(uint64_t{10000});
    iter.init(&btree, &key);
    while ((res = iter.next(&key, &val)) == BTreeResult::BTREE_RESULT_SUCCESS) {
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
    }
    bhandle.end();
    iter.reset();
    EXPECT_EQ(0, count);

    // Reverse iteration with NULL initial key.
    count = 0;
    iter.init(&btree, nullptr);
    while ((res = iter.prev(&key, &val)) == BTreeResult::BTREE_RESULT_SUCCESS) {
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
    }
    bhandle.end();
    iter.reset();
    EXPECT_EQ(0, count);

    count = 0;
    key = _endian_encode(uint64_t{10000});
    iter.init(&btree, &key);
    while ((res = iter.prev(&key, &val)) == BTreeResult::BTREE_RESULT_SUCCESS) {
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(static_cast<uint64_t>(39 - count) * 0x10, key);
        EXPECT_EQ(static_cast<uint64_t>(39 - count) * 0x100, val);
        count++;
    }
    bhandle.end();
    iter.reset();
    EXPECT_EQ(30, count);

    count = 0;
    key = _endian_encode(uint64_t{0x175});
    iter.init(&btree, &key);
    while ((res = iter.prev(&key, &val)) == BTreeResult::BTREE_RESULT_SUCCESS) {
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(static_cast<uint64_t>(0x17 - count) * 0x10, key);
        EXPECT_EQ(static_cast<uint64_t>(0x17 - count) * 0x100, val);
        count++;
    }
    bhandle.end();
    iter.reset();
    EXPECT_EQ(14, count);

    uint64_t expected = 0xa0 - 0x10;
    iter.init(&btree, nullptr);
    for (int idx = 0; idx < 15; ++idx) {
        expected += 0x10;
        res = iter.next(&key, &val);
        EXPECT_EQ(BTreeResult::BTREE_RESULT_SUCCESS, res);
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(expected, key);
        EXPECT_EQ(expected * 0x10, val);
    }
    for (int idx = 0; idx < 7; ++idx) {
        expected -= 0x10;
        res = iter.prev(&key, &val);
        EXPECT_EQ(BTreeResult::BTREE_RESULT_SUCCESS, res);
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(expected, key);
        EXPECT_EQ(expected * 0x10, val);
    }
    for (int idx = 0; idx < 10; ++idx) {
        expected += 0x10;
        res = iter.next(&key, &val);
        EXPECT_EQ(BTreeResult::BTREE_RESULT_SUCCESS, res);
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(expected, key);
        EXPECT_EQ(expected * 0x10, val);
    }
    for (int idx = 0; idx < 17; ++idx) {
        expected -= 0x10;
        res = iter.prev(&key, &val);
        EXPECT_EQ(BTreeResult::BTREE_RESULT_SUCCESS, res);
        bhandle.end();
        key = _endian_decode(key);
        val = _endian_decode(val);
        EXPECT_EQ(expected, key);
        EXPECT_EQ(expected * 0x10, val);
    }
    res = iter.prev(&key, &val);
    bhandle.end();
    EXPECT_EQ(BTreeResult::BTREE_RESULT_FAIL, res);

    iter.reset();
    bhandle.reset();
    file->close(true, nullptr, nullptr);
}

} // namespace
