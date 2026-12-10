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

#include "btreeblock.h"
#include "common.h"
#include "docio.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "hbtrie.h"
#include "test_fs.h"

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace {

class HbTrieTest : public ::testing::Test {
protected:
    void SetUp() override {
        remove_path("hbtrie_testfile");
    }

    void TearDown() override {
        FileMgr::shutdown();
        remove_path("hbtrie_testfile");
    }
};

std::span<const uint8_t> as_bytes(const char* str) {
    return {reinterpret_cast<const uint8_t*>(str), std::strlen(str)};
}

std::span<const uint8_t> as_bytes(const uint64_t& val) {
    return {reinterpret_cast<const uint8_t*>(&val), sizeof(val)};
}

std::span<uint8_t> as_writable_bytes(uint64_t& val) {
    return {reinterpret_cast<uint8_t*>(&val), sizeof(val)};
}

template <size_t N>
std::span<uint8_t> as_writable_bytes(std::array<char, N>& buf) {
    return {reinterpret_cast<uint8_t*>(buf.data()), buf.size()};
}

uint32_t set_doc(DocioObject* doc,
                 const char* key,
                 const char* meta,
                 const char* body) {
    std::strcpy(static_cast<char*>(doc->key), key);
    doc->length.keylen = std::strlen(static_cast<char*>(doc->key));
    std::strcpy(static_cast<char*>(doc->meta), meta);
    doc->length.metalen = std::strlen(static_cast<char*>(doc->meta));
    std::strcpy(static_cast<char*>(doc->body), body);
    doc->length.bodylen = std::strlen(static_cast<char*>(doc->body));

    return sizeof(DocioLength) + doc->length.keylen + doc->length.metalen +
           doc->length.bodylen;
}

size_t readkey_wrap(void* handle, uint64_t offset, void* buf) {
    offset = _endian_decode(offset);
    auto res = static_cast<DocioHandle*>(handle)->read_doc_key(
            offset, {static_cast<uint8_t*>(buf), FDB_MAX_KEYLEN_INTERNAL});
    return res.value_or(0);
}

void key_expand(const char* key_ori, char* key_out, int rpt) {
    const size_t len = std::strlen(key_ori);
    for (size_t idx = 0; idx < len; ++idx) {
        std::memset(key_out + (idx * rpt), key_ori[idx], rpt - 1);
        std::memset(key_out + ((idx + 1) * rpt) - 1, '_', 1);
    }
    key_out[len * rpt] = '\0';
}

char** g_skew_key_ptr = nullptr;

size_t readkey_wrap_memory(void* /*handle*/, uint64_t offset, void* buf) {
    offset = _endian_decode(offset);
    const size_t keylen = std::strlen(g_skew_key_ptr[offset]);
    std::memcpy(buf, g_skew_key_ptr[offset], keylen);
    return keylen;
}

template <typename... Args>
void format_buf(std::span<char> buf,
                fmt::format_string<Args...> fmt_str,
                Args&&... args) {
    auto res = fmt::format_to_n(
            buf.data(), buf.size() - 1, fmt_str, std::forward<Args>(args)...);
    *res.out = '\0';
}

size_t readkey_wrap_memory_itr(void* /*handle*/, uint64_t offset, void* buf) {
    offset = _endian_decode(offset);
    std::memset(buf, 0, 16);
    auto res = fmt::format_to_n(
            static_cast<char*>(buf), 15, "key{:06d}", static_cast<int>(offset));
    *res.out = '\0';
    return std::strlen(static_cast<char*>(buf));
}

size_t key_wrap_partial_update(void* /*handle*/, uint64_t offset, void* buf) {
    offset = _endian_decode(offset);
    offset = offset % 100; // Handle same key, different value.
    constexpr size_t buf_size = 25;
    std::memset(buf, 0, buf_size);
    auto res = fmt::format_to_n(static_cast<char*>(buf),
                                buf_size - 1,
                                "key{:05d}{:08d}{:08d}",
                                static_cast<int>(offset / 9),
                                static_cast<int>((offset / 3) % 3),
                                static_cast<int>(offset % 3));
    *res.out = '\0';
    return std::strlen(static_cast<char*>(buf));
}

TEST_F(HbTrieTest, Basic) {
    constexpr int blocksize = 256;
    constexpr int num_keys = 7;
    std::array<char, 256> keybuf{};
    std::array<char, 256> metabuf{};
    std::array<char, 256> bodybuf{};
    std::array<char, 256> dockey{};
    std::array<char, 256> meta{};
    std::array<char, 256> body{};
    std::array<uint8_t, 8> valuebuf{};

    const std::array<const char*, num_keys> key_ori = {
            "aaaa", "aaab", "aaac", "aba", "aaba", "bbbb", "aaac"};
    std::vector<std::vector<char>> key_bufs(num_keys, std::vector<char>(256));

    DocioObject doc{};
    doc.key = keybuf.data();
    doc.meta = metabuf.data();
    doc.body = bodybuf.data();

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 0;
    config.flag = 0x0;
    config.options = FILEMGR_CREATE;
    config.chunksize = sizeof(uint64_t);
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./hbtrie_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    auto dhandle_res = DocioHandle::create(file, false);
    ASSERT_TRUE(dhandle_res.has_value());
    auto& dhandle = *dhandle_res.value();

    BTreeBlkHandle bhandle;
    bhandle.init(file, blocksize);

    HBTrie trie;
    trie.init(8,
              8,
              blocksize,
              BLK_NOT_FOUND,
              &bhandle,
              btreeblk_get_ops(),
              &dhandle,
              readkey_wrap);

    for (int idx = 0; idx < num_keys; ++idx) {
        key_expand(key_ori[idx], key_bufs[idx].data(), 8);
        format_buf(dockey, "{}", key_bufs[idx].data());
        format_buf(meta, "metadata_{:03d}", idx);
        format_buf(body, "body_{:03d}", idx);
        const uint32_t docsize =
                set_doc(&doc, dockey.data(), meta.data(), body.data());
        ASSERT_NE(0U, docsize);
        auto app_res = dhandle.append_doc(&doc, 0);
        ASSERT_TRUE(app_res.has_value());
        const uint64_t offset = *app_res;
        uint64_t encoded_offset = _endian_encode(offset);
        uint64_t offset_old = 0;
        trie.insert(as_bytes(key_bufs[idx].data()),
                    as_bytes(encoded_offset),
                    as_writable_bytes(offset_old));
        bhandle.end();
    }

    trie.remove(as_bytes(key_bufs[0].data()));
    bhandle.end();

    file->commit(true, nullptr);

    for (int idx = 0; idx < num_keys; ++idx) {
        if (idx != 2) {
            const HBTrieResult res =
                    trie.find(as_bytes(key_bufs[idx].data()), valuebuf);
            if (idx > 0) {
                EXPECT_NE(HBTrieResult::HBTRIE_RESULT_FAIL, res);
                uint64_t offset = 0;
                std::memcpy(&offset, valuebuf.data(), 8);
                offset = _endian_decode(offset);
                ASSERT_TRUE(dhandle.read_doc(offset, &doc, true).has_value());
                format_buf(meta, "metadata_{:03d}", idx);
                format_buf(body, "body_{:03d}", idx);
                EXPECT_EQ(0,
                          std::memcmp(doc.key,
                                      key_bufs[idx].data(),
                                      doc.length.keylen));
                EXPECT_EQ(
                        0,
                        std::memcmp(doc.meta, meta.data(), doc.length.metalen));
                EXPECT_EQ(
                        0,
                        std::memcmp(doc.body, body.data(), doc.length.bodylen));
            } else {
                EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_FAIL, res);
            }
        }
    }

    HBTrieIterator iter;
    iter.init(&trie);
    while (true) {
        size_t keylen = 0;
        uint64_t offset = 0;
        const HBTrieResult res = iter.next(
                as_writable_bytes(keybuf), &keylen, as_writable_bytes(offset));
        if (res == HBTrieResult::HBTRIE_RESULT_FAIL) {
            break;
        }
        offset = _endian_decode(offset);
        ASSERT_TRUE(dhandle.read_doc(offset, &doc, true).has_value());
        keybuf[keylen] = '\0';
    }
    iter.reset();

    trie.reset();
    bhandle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(HbTrieTest, SkewBasic) {
    constexpr int blocksize = 256;
    constexpr int num_keys = 22;
    const std::array<const char*, num_keys> key_const = {
            "aaaaaaa_",
            "aaaaaaa_aaaaaaa_",
            "aaaaaaa_aaaaaaa_aaaaaaa_",
            "bbbbbbb_",
            "bbbbbbb_bbbbbbb_",
            "bbbbbbb_bbbbccc_",
            "ccccccc_",
            "ccccccc_aaa",
            "ccccccc_aa",
            "dddddd_d",
            "dddddd_ddddddd_d",
            "dddddd_ddddddd_ddddddd_ddddaaa_",
            "dddddd_ddddddd_dbddddb_",
            "dddddd_ddddddd_dcddddc_",
            "dddddd_ddddddd_ddddddd_ddddbbb_",
            "dddddd_ddddddd_dedddde_temp1",
            "dddddd_ddddddd_dfddddf_temp2",
            "dddddd_ddddddd_dgddddg_temp3",
            "dddddd_ddddddd_dhddddh_temp4",
            "dddddd_ddddddd_diddddi_",
            "dddddd_ddddddd_djddddj_",
            "dddddd_ddddddd_dkddddk_",
    };

    std::vector<char*> key_cpy_storage(num_keys);
    std::vector<std::vector<char>> key_cpy_bufs;
    key_cpy_bufs.reserve(num_keys);
    for (int idx = 0; idx < num_keys; ++idx) {
        key_cpy_bufs.emplace_back(std::strlen(key_const[idx]) + 1);
        key_cpy_storage[idx] = key_cpy_bufs.back().data();
        std::strcpy(key_cpy_storage[idx], key_const[idx]);
    }
    g_skew_key_ptr = key_cpy_storage.data();

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 0;
    config.flag = 0x0;
    config.options = FILEMGR_CREATE;
    config.chunksize = sizeof(uint64_t);
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./hbtrie_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    auto dhandle_res = DocioHandle::create(file, false);
    ASSERT_TRUE(dhandle_res.has_value());
    auto& dhandle = *dhandle_res.value();

    BTreeBlkHandle bhandle;
    bhandle.init(file, blocksize);

    HBTrie trie;
    trie.init(8,
              8,
              blocksize,
              BLK_NOT_FOUND,
              &bhandle,
              btreeblk_get_ops(),
              &dhandle,
              readkey_wrap_memory);
    trie.set_flag(HBTRIE_FLAG_COMPACT);
    trie.set_leaf_height_limit(1);

    std::array<uint8_t, 8> value_buf{};
    for (int idx = 0; idx < num_keys; ++idx) {
        const uint64_t offset = idx;
        uint64_t encoded_offset = _endian_encode(offset);
        trie.insert(as_bytes(key_cpy_storage[idx]),
                    as_bytes(encoded_offset),
                    value_buf);
        bhandle.end();
    }

    // Find all keys.
    for (int idx = 0; idx < num_keys; ++idx) {
        uint64_t offset = 0;
        trie.find(as_bytes(key_cpy_storage[idx]), as_writable_bytes(offset));
        bhandle.end();
        offset = _endian_decode(offset);
        std::printf("%s\n", key_cpy_storage[offset]);
    }

    // Range scan from the beginning.
    std::array<char, 256> key_buf{};
    size_t keylen = 0;
    uint64_t offset = 0;
    HBTrieIterator iter;
    std::printf("\n");
    HBTrieResult hr = iter.init(&trie);
    while (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        hr = iter.next(
                as_writable_bytes(key_buf), &keylen, as_writable_bytes(offset));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        key_buf[keylen] = '\0';
        std::printf("%s %d\n", key_buf.data(), static_cast<int>(keylen));
    }
    iter.reset();

    // Range scan from the middle.
    std::printf("\n");
    format_buf(key_buf, "aaaaaaa_aaaaaaa_a");
    hr = iter.init(&trie, as_bytes(key_buf.data()));
    while (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        hr = iter.next(
                as_writable_bytes(key_buf), &keylen, as_writable_bytes(offset));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        key_buf[keylen] = '\0';
        std::printf("%s %d\n", key_buf.data(), static_cast<int>(keylen));
    }
    iter.reset();

    // Remove metasection key.
    hr = trie.remove(as_bytes(key_cpy_storage[6]));
    EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
    bhandle.end();
    format_buf(key_buf, "aaaaaaa_a");
    hr = trie.remove(as_bytes(key_buf.data()));
    EXPECT_NE(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
    bhandle.end();
    hr = trie.remove(as_bytes(key_cpy_storage[4]));
    EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
    bhandle.end();

    // Update metasection key.
    offset = 3;
    uint64_t encoded_offset = _endian_encode(offset);
    hr = trie.insert(as_bytes(key_cpy_storage[offset]),
                     as_bytes(encoded_offset),
                     value_buf);
    EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
    bhandle.end();

    std::array<uint8_t, 8> ff_str{};
    ff_str.fill(0xff);

    // Update leaf tree key.
    offset = 1;
    encoded_offset = _endian_encode(offset);
    hr = trie.insert(as_bytes(key_cpy_storage[offset]),
                     as_bytes(encoded_offset),
                     value_buf);
    EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
    EXPECT_NE(0, std::memcmp(value_buf.data(), ff_str.data(), 8));
    bhandle.end();

    // Update normal tree key.
    offset = 16;
    encoded_offset = _endian_encode(offset);
    hr = trie.insert(as_bytes(key_cpy_storage[offset]),
                     as_bytes(encoded_offset),
                     value_buf);
    EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
    EXPECT_NE(0, std::memcmp(value_buf.data(), ff_str.data(), 8));
    bhandle.end();

    // Range scan from the beginning.
    std::printf("\n");
    hr = iter.init(&trie);
    while (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        hr = iter.next(
                as_writable_bytes(key_buf), &keylen, as_writable_bytes(offset));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        key_buf[keylen] = '\0';
        std::printf("%s %d\n", key_buf.data(), static_cast<int>(keylen));
    }
    iter.reset();

    // Range scan from the beginning (using value-only API).
    std::printf("\n");
    hr = iter.init(&trie);
    while (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        hr = iter.next_value_only(as_writable_bytes(offset));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        key_buf[keylen] = '\0';
        offset = _endian_decode(offset);
        std::printf(
                "%s %d\n", key_cpy_storage[offset], static_cast<int>(offset));
    }
    iter.reset();

    file->commit(true, nullptr);

    trie.reset();
    bhandle.reset();
    file->close(true, nullptr, nullptr);
    g_skew_key_ptr = nullptr;
}

TEST_F(HbTrieTest, ReverseIterator) {
    constexpr int ksize = 8;
    constexpr int vsize = 8;
    constexpr int num_keys = 30;
    constexpr int nodesize = 256;
    std::array<char, 256> key{};
    std::array<char, 256> key_temp{};

    FileMgrConfig config{};
    config.blocksize = nodesize;
    config.options = FILEMGR_CREATE;
    config.chunksize = ksize;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./hbtrie_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle bhandle;
    bhandle.init(file, nodesize);

    HBTrie trie;
    trie.init(ksize,
              vsize,
              nodesize,
              BLK_NOT_FOUND,
              &bhandle,
              btreeblk_get_ops(),
              nullptr,
              readkey_wrap_memory_itr);

    uint64_t val = 0;
    uint64_t val_out = 0;
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        val = _endian_encode(idx);
        format_buf(key, "key{:06d}", static_cast<int>(idx));
        trie.insert(as_bytes(key.data()),
                    as_bytes(val),
                    as_writable_bytes(val_out));
        bhandle.end();
    }

    HBTrieIterator hit;
    HBTrieResult hr;
    size_t keylen = 0;
    int count = 0;
    hit.init(&trie);
    while ((hr = hit.next(
                    as_writable_bytes(key), &keylen, as_writable_bytes(val))) ==
           HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        bhandle.end();
        val = _endian_decode(val);
        format_buf(key_temp, "key{:06d}", count);
        EXPECT_EQ(0, std::memcmp(key.data(), key_temp.data(), keylen));
        EXPECT_EQ(static_cast<uint64_t>(count), val);
        count++;
    }
    bhandle.end();
    hit.reset();
    EXPECT_EQ(num_keys, count);

    count = 0;
    hit.init(&trie);
    while (true) {
        hr = hit.prev(as_writable_bytes(key), &keylen, as_writable_bytes(val));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        val = _endian_decode(val);
        count++;
    }
    bhandle.end();
    hit.reset();
    EXPECT_EQ(0, count);

    count = 0;
    format_buf(key, "key{:06d}", num_keys * 2);
    hit.init(&trie, as_bytes(key.data()));
    while (true) {
        hr = hit.prev(as_writable_bytes(key), &keylen, as_writable_bytes(val));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        val = _endian_decode(val);
        format_buf(key_temp, "key{:06d}", num_keys - count - 1);
        EXPECT_EQ(0, std::memcmp(key.data(), key_temp.data(), keylen));
        EXPECT_EQ(static_cast<uint64_t>(num_keys - count - 1), val);
        count++;
    }
    bhandle.end();
    hit.reset();
    EXPECT_EQ(num_keys, count);

    count = 0;
    format_buf(key, "key{:06d}xx", num_keys / 2);
    hit.init(&trie, as_bytes(key.data()));
    while (true) {
        hr = hit.prev(as_writable_bytes(key), &keylen, as_writable_bytes(val));
        bhandle.end();
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            break;
        }
        val = _endian_decode(val);
        format_buf(key_temp, "key{:06d}", (num_keys / 2) - count);
        EXPECT_EQ(0, std::memcmp(key.data(), key_temp.data(), keylen));
        EXPECT_EQ(static_cast<uint64_t>((num_keys / 2) - count), val);
        count++;
    }
    bhandle.end();
    hit.reset();
    EXPECT_EQ((num_keys / 2) + 1, count);

    count = -1;
    hit.init(&trie);
    for (int idx = 0; idx < 21; ++idx) {
        count++;
        hr = hit.next(as_writable_bytes(key), &keylen, as_writable_bytes(val));
        EXPECT_NE(HBTrieResult::HBTRIE_RESULT_FAIL, hr);
        bhandle.end();
        val = _endian_decode(val);
        format_buf(key_temp, "key{:06d}", count);
        EXPECT_EQ(0, std::memcmp(key.data(), key_temp.data(), keylen));
        EXPECT_EQ(static_cast<uint64_t>(count), val);
    }
    for (int idx = 0; idx < 10; ++idx) {
        count--;
        hr = hit.prev(as_writable_bytes(key), &keylen, as_writable_bytes(val));
        EXPECT_NE(HBTrieResult::HBTRIE_RESULT_FAIL, hr);
        bhandle.end();
        val = _endian_decode(val);
        format_buf(key_temp, "key{:06d}", count);
        EXPECT_EQ(0, std::memcmp(key.data(), key_temp.data(), keylen));
        EXPECT_EQ(static_cast<uint64_t>(count), val);
    }
    for (int idx = 0; idx < 19; ++idx) {
        count++;
        hr = hit.next(as_writable_bytes(key), &keylen, as_writable_bytes(val));
        EXPECT_NE(HBTrieResult::HBTRIE_RESULT_FAIL, hr);
        bhandle.end();
        val = _endian_decode(val);
        format_buf(key_temp, "key{:06d}", count);
        EXPECT_EQ(0, std::memcmp(key.data(), key_temp.data(), keylen));
        EXPECT_EQ(static_cast<uint64_t>(count), val);
    }
    hr = hit.next(as_writable_bytes(key), &keylen, as_writable_bytes(val));
    bhandle.end();
    EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_FAIL, hr);
    hit.reset();

    trie.reset();
    bhandle.reset();
    file->close(true, nullptr, nullptr);
}

TEST_F(HbTrieTest, PartialUpdate) {
    constexpr int ksize = 8;
    constexpr int vsize = 8;
    constexpr int num_keys = 27;
    constexpr int nodesize = 256;
    std::array<uint64_t, 3> saved_level1{};
    std::array<uint64_t, 9> saved_level2{};
    std::array<char, 256> key{};

    FileMgrConfig config{};
    config.blocksize = nodesize;
    config.options = FILEMGR_CREATE;
    config.chunksize = ksize;
    config.num_wal_shards = 8;

    auto open_res = FileMgr::open(
            "./hbtrie_testfile", get_filemgr_ops(), &config, nullptr);
    ASSERT_TRUE(open_res.has_value());
    FileMgr* file = open_res.value();

    BTreeBlkHandle bhandle;
    bhandle.init(file, nodesize);

    HBTrie trie;
    trie.init(ksize,
              vsize,
              nodesize,
              BLK_NOT_FOUND,
              &bhandle,
              btreeblk_get_ops(),
              nullptr,
              key_wrap_partial_update);

    uint64_t val = 0;
    uint64_t val_out = 0;
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        val = _endian_encode(idx);
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        trie.insert(as_bytes(key.data()),
                    as_bytes(val),
                    as_writable_bytes(val_out));
        bhandle.end();
    }
    file->commit(true, nullptr);

    // Retrieve check.
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        trie.find(as_bytes(key.data()), as_writable_bytes(val));
        bhandle.end();
        val = _endian_decode(val);
        EXPECT_EQ(idx, val);
    }

    // Retrieve partial key & temporarily save.
    for (int idx = 0; idx < 3; ++idx) {
        format_buf(key, "key{:05d}", idx);
        trie.find_partial(as_bytes(key.data()), as_writable_bytes(val));
        bhandle.end();
        saved_level1[idx] = val;
    }
    for (int idx = 0; idx < 9; ++idx) {
        format_buf(key, "key{:05d}{:08d}", idx / 3, idx % 3);
        trie.find_partial(as_bytes(key.data()), as_writable_bytes(val));
        bhandle.end();
        saved_level2[idx] = val;
    }

    // Update: using value + 100 (will point to same key).
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        val = _endian_encode(idx + 100);
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        trie.insert(as_bytes(key.data()),
                    as_bytes(val),
                    as_writable_bytes(val_out));
        bhandle.end();
    }
    file->commit(true, nullptr);

    // Replace the first-level chunks by old values.
    for (int idx = 0; idx < 3; ++idx) {
        format_buf(key, "key{:05d}", idx);
        trie.insert_partial(as_bytes(key.data()),
                            as_bytes(saved_level1[idx]),
                            as_writable_bytes(val_out));
        bhandle.end();
    }
    file->commit(true, nullptr);

    // Retrieve check.
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        trie.find(as_bytes(key.data()), as_writable_bytes(val));
        bhandle.end();
        val = _endian_decode(val);
        EXPECT_EQ(idx, val);
    }

    // Update again: using value + 200 (will point to same key).
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        val = _endian_encode(idx + 200);
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        trie.insert(as_bytes(key.data()),
                    as_bytes(val),
                    as_writable_bytes(val_out));
        bhandle.end();
    }
    file->commit(true, nullptr);

    // Replace the second-level chunks by old values.
    for (int idx = 0; idx < 9; ++idx) {
        format_buf(key, "key{:05d}{:08d}", idx / 3, idx % 3);
        trie.insert_partial(as_bytes(key.data()),
                            as_bytes(saved_level2[idx]),
                            as_writable_bytes(val_out));
        bhandle.end();
    }
    file->commit(true, nullptr);

    // Retrieve check.
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        trie.find(as_bytes(key.data()), as_writable_bytes(val));
        bhandle.end();
        val = _endian_decode(val);
        EXPECT_EQ(idx, val);
    }

    // Partially remove.
    format_buf(key, "key{:05d}{:08d}", 1 / 3, 1 % 3);
    trie.remove_partial(as_bytes(key.data()));
    bhandle.end();

    format_buf(key, "key{:05d}", 1);
    trie.remove_partial(as_bytes(key.data()));
    bhandle.end();
    file->commit(true, nullptr);

    // Retrieve check.
    for (uint64_t idx = 0; idx < static_cast<uint64_t>(num_keys); ++idx) {
        format_buf(key,
                   "key{:05d}{:08d}{:08d}",
                   static_cast<int>(idx / 9),
                   static_cast<int>((idx / 3) % 3),
                   static_cast<int>(idx % 3));
        const HBTrieResult hr =
                trie.find(as_bytes(key.data()), as_writable_bytes(val));
        bhandle.end();
        val = _endian_decode(val);

        if (((idx / 9) == 0 && ((idx / 3) % 3) == 1) || (idx / 9) == 1) {
            EXPECT_NE(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
        } else {
            EXPECT_EQ(HBTrieResult::HBTRIE_RESULT_SUCCESS, hr);
        }
    }

    trie.reset();
    bhandle.reset();
    file->close(true, nullptr, nullptr);
}

} // namespace
