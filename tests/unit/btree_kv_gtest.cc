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

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "btree.h"
#include "btree_kv.h"
#include "common.h"
#include "option.h"
#include "raii_utils.h"

namespace {

/** Owning pointer to a malloc'ed B+tree node (header plus data area). */
using NodePtr = MallocPtr<BNode>;

/**
 * Allocate a zeroed node header followed by FDB_BLOCKSIZE zeroed bytes
 * of data (so entries the tests haven't set yet hold no garbage).
 *
 * @param ksize Key size stored in the node's kvsize field.
 * @param vsize Value size stored in the node's kvsize field.
 * @param level The node's level in the tree.
 * @return Owning pointer to the node.
 */
NodePtr make_dummy_node(uint8_t ksize, uint8_t vsize, uint16_t level) {
    NodePtr node(
            static_cast<BNode*>(std::calloc(1, sizeof(BNode) + FDB_BLOCKSIZE)));
    if (!node) {
        return node;
    }
    node->kvsize = ksize << 8 | vsize;
    node->level = level;
    node->data = reinterpret_cast<uint8_t*>(node.get()) + sizeof(BNode);
    return node;
}

/**
 * Create a zero-filled key buffer holding a NUL-terminated string.
 *
 * @param size Size of the buffer (the key size).
 * @param text The string to copy into the start of the buffer.
 * @return The key buffer.
 */
std::vector<char> make_key(size_t size, std::string_view text) {
    std::vector<char> key(size);
    std::memcpy(key.data(), text.data(), std::min(text.size(), size - 1));
    return key;
}

/**
 * Create the key buffer "key<index>" of the given size.
 *
 * @param size Size of the buffer (the key size).
 * @param index Number appended to "key".
 * @return The key buffer.
 */
std::vector<char> make_indexed_key(size_t size, int index) {
    return make_key(size, "key" + std::to_string(index));
}

/** The key/value operation sets the tests run against. */
struct KvOpsParam {
    /** Name used in the test name. */
    const char* name;
    /** Returns the fixed size integer key ops (static, not freed). */
    BTreeKVOps* (*get_ops)();
    /** Returns the matching binary key ops (malloc'ed when given null). */
    BTreeKVOps* (*get_binary_ops)(BTreeKVOps*);
};

class BtreeKvTest : public ::testing::TestWithParam<KvOpsParam> {
protected:
    void SetUp() override {
        kv_ops = GetParam().get_ops();
        ASSERT_NE(nullptr, kv_ops);
    }

    /** The ops under test; owned by btree_kv.cc. */
    BTreeKVOps* kv_ops = nullptr;
};

TEST_P(BtreeKvTest, InitOps) {
    MallocPtr<BTreeKVOps> binary_ops(GetParam().get_binary_ops(nullptr));
    ASSERT_NE(nullptr, binary_ops);

    // re-init with existing ops
    BTreeKVOps* ops_copy = GetParam().get_binary_ops(binary_ops.get());
    ASSERT_NE(nullptr, ops_copy);
    EXPECT_EQ(0, std::memcmp(binary_ops.get(), ops_copy, sizeof(BTreeKVOps)));
}

TEST_P(BtreeKvTest, InitVar) {
    BTree tree{};
    constexpr uint8_t ksize = 8;
    constexpr uint8_t vsize = 8;

    // uninitialized key/value
    void* key = nullptr;
    void* value = nullptr;
    kv_ops->init_kv_var(&tree, key, value);
    EXPECT_EQ(nullptr, key);
    EXPECT_EQ(nullptr, value);

    // initialized
    std::vector<uint8_t> key_storage(ksize);
    std::vector<uint8_t> value_storage(vsize);
    tree.set_ksize(ksize);
    tree.set_vsize(vsize);
    kv_ops->init_kv_var(&tree, key_storage.data(), value_storage.data());
    EXPECT_EQ(0, key_storage[0]);
    EXPECT_EQ(0, value_storage[0]);
}

TEST_P(BtreeKvTest, SetKv) {
    std::string key = "key";
    uint64_t value = 10;
    const uint8_t ksize = key.size();
    const uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    kv_ops->set_kv(node.get(), 0, key.data(), &value);

    const auto* data = static_cast<uint8_t*>(node->data);
    EXPECT_EQ(0, std::memcmp(data, key.data(), ksize));
    EXPECT_EQ(0, std::memcmp(data + ksize, &value, vsize));
}

/** Multiple key/value entries can be added to a node. */
TEST_P(BtreeKvTest, SetKvNEntries) {
    constexpr int num_entries = 10;
    constexpr uint8_t ksize = 8;
    uint8_t value = 100;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = num_entries;

    const auto* data = static_cast<uint8_t*>(node->data);
    size_t offset = 0;
    for (idx_t idx = 0; idx < num_entries; idx++) {
        auto key = make_indexed_key(ksize, idx);
        kv_ops->set_kv(node.get(), idx, key.data(), &value);

        EXPECT_EQ(0,
                  std::memcmp(data + offset, key.data(), strlen(key.data())));
        offset += ksize;
        EXPECT_EQ(0, std::memcmp(data + offset, &value, vsize));
        offset += vsize;

        value++;
    }
}

/**
 * Multiple key/value entries can be added to a node, and then be updated
 * with new key/values.
 */
TEST_P(BtreeKvTest, SetKvNEntriesUpdate) {
    constexpr int num_entries = 10;
    constexpr uint8_t ksize = 8;
    uint8_t value = 100;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = num_entries;
    const auto* data = static_cast<uint8_t*>(node->data);

    std::vector<std::vector<char>> keys;
    auto verify_all = [&]() {
        size_t offset = 0;
        for (const auto& key : keys) {
            EXPECT_EQ(
                    0,
                    std::memcmp(data + offset, key.data(), strlen(key.data())));
            offset += ksize;
            EXPECT_EQ(0, std::memcmp(data + offset, &value, vsize));
            offset += vsize;
        }
    };

    // first pass
    for (int index = 0; index < num_entries; index++) {
        keys.push_back(make_indexed_key(ksize, index));
        kv_ops->set_kv(node.get(), index, keys.back().data(), &value);
    }
    verify_all();

    // second pass
    for (int index = 0; index < num_entries; index++) {
        kv_ops->set_kv(node.get(), index, keys[index].data(), &value);
    }
    verify_all();

    // swap first/last entries
    kv_ops->set_kv(node.get(), num_entries - 1, keys[0].data(), &value);
    strcpy(keys[0].data(), keys[num_entries - 1].data());
    kv_ops->set_kv(node.get(), 0, keys[num_entries - 1].data(), &value);
    strcpy(keys[num_entries - 1].data(), "key0");
    verify_all();
}

TEST_P(BtreeKvTest, GetKv) {
    constexpr uint8_t ksize = 8;
    uint64_t value_in = 20;
    uint64_t value_out = 0;
    constexpr uint8_t vsize = sizeof(value_in);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);

    auto key = make_key(ksize, "keystr");
    std::vector<char> key_out1(ksize);
    std::vector<char> key_out2(ksize);

    kv_ops->set_kv(node.get(), 0, key.data(), &value_in);
    kv_ops->get_kv(node.get(), 0, key_out1.data(), &value_out);
    EXPECT_STREQ(key.data(), key_out1.data());
    EXPECT_EQ(value_in, value_out);

    // get with value is NULL
    kv_ops->get_kv(node.get(), 0, key_out2.data(), nullptr);
    EXPECT_STREQ(key.data(), key_out2.data());
}

TEST_P(BtreeKvTest, GetKvNEntries) {
    constexpr int num_entries = 10;
    constexpr uint8_t ksize = 8;
    uint8_t value = 100;
    uint8_t value_out = 0;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = num_entries;

    std::vector<std::vector<char>> keys;
    for (idx_t idx = 0; idx < num_entries; idx++) {
        keys.push_back(make_indexed_key(ksize, idx));
        kv_ops->set_kv(node.get(), idx, keys.back().data(), &value);
        value++;
    }

    std::vector<char> key_out(ksize);
    value = 100;
    for (idx_t idx = 0; idx < num_entries; idx++) {
        kv_ops->get_kv(node.get(), idx, key_out.data(), &value_out);
        EXPECT_STREQ(keys[idx].data(), key_out.data());
        EXPECT_EQ(value, value_out);
        value++;
    }
}

/** Insert into an empty node. */
TEST_P(BtreeKvTest, InsKv) {
    constexpr uint8_t ksize = 8;
    uint64_t value = 10;
    uint64_t value_out = 0;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);

    auto key = make_key(ksize, "key");
    std::vector<char> key_out(ksize);

    kv_ops->ins_kv(node.get(), 0, key.data(), &value);
    kv_ops->get_kv(node.get(), 0, key_out.data(), &value_out);
    EXPECT_STREQ(key.data(), key_out.data());
    EXPECT_EQ(value, value_out);
}

/** Inserting twice at index 0 shifts the entries. */
TEST_P(BtreeKvTest, InsKvNEntries) {
    constexpr uint8_t ksize = 8;
    uint64_t value = 100;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = 10;

    auto key1 = make_key(ksize, "key1");
    auto key2 = make_key(ksize, "key2");

    kv_ops->ins_kv(node.get(), 0, key1.data(), &value);
    value++;
    kv_ops->ins_kv(node.get(), 0, key2.data(), &value);

    // key2 is at entry 0, and key1 at entry 1
    const auto* data = static_cast<uint8_t*>(node->data);
    EXPECT_EQ(0, std::memcmp(data, key2.data(), ksize));
    EXPECT_EQ(0, std::memcmp(data + ksize + vsize, key1.data(), ksize));
}

TEST_P(BtreeKvTest, SetKey) {
    BTree tree{};
    std::string src = "srckey";
    std::vector<char> dst(src.size());
    tree.set_ksize(src.size());
    kv_ops->set_key(&tree, dst.data(), src.data());
    EXPECT_EQ(0, std::memcmp(dst.data(), src.data(), tree.get_ksize()));
}

TEST_P(BtreeKvTest, SetValue) {
    uint64_t value_dst = 0;
    uint64_t value_src = 100;
    BTree tree{};
    tree.set_vsize(sizeof(value_dst));

    // set_value() takes (tree, dst, src)
    kv_ops->set_value(&tree, &value_dst, &value_src);
    EXPECT_EQ(100u, value_dst);
    EXPECT_EQ(100u, value_src);

    // update the source and copy it again
    value_src = 200;
    kv_ops->set_value(&tree, &value_dst, &value_src);
    EXPECT_EQ(200u, value_dst);
}

/** Data size of adding new key/values to a node. */
TEST_P(BtreeKvTest, GetDataSize) {
    constexpr uint8_t num_entries = 10;
    constexpr uint8_t ksize = 8;
    constexpr uint8_t vsize = sizeof(uint8_t);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = 0;

    std::vector<std::vector<char>> key_bufs;
    std::vector<char*> keys;
    std::vector<int> values(num_entries);
    for (int index = 0; index < num_entries; index++) {
        key_bufs.push_back(make_indexed_key(ksize, index));
        keys.push_back(key_bufs.back().data());
        values[index] = index;
    }

    // data size to extend an empty node
    size_t size = kv_ops->get_data_size(
            node.get(), nullptr, keys.data(), values.data(), 2);
    EXPECT_EQ(size_t{2} * (ksize + vsize), size);

    for (int index = 0; index < num_entries; index++) {
        kv_ops->set_kv(node.get(), index, keys[index], &values[index]);
    }

    // data size to extend a node with num_entries entries
    node->nentry = num_entries;
    size = kv_ops->get_data_size(
            node.get(), nullptr, keys.data(), values.data(), num_entries);
    EXPECT_EQ(size_t{2} * num_entries * (ksize + vsize), size);
}

TEST_P(BtreeKvTest, GetKvSize) {
    BTree tree{};
    int value = 1;
    std::string key = "teststring";
    tree.set_ksize(key.size());
    tree.set_vsize(sizeof(value));

    EXPECT_EQ(key.size() + sizeof(value),
              kv_ops->get_kv_size(&tree, key.data(), &value));
    // NULL key
    EXPECT_EQ(size_t{tree.get_vsize()},
              kv_ops->get_kv_size(&tree, nullptr, &value));
    // NULL value
    EXPECT_EQ(key.size(), kv_ops->get_kv_size(&tree, key.data(), nullptr));
    // NULL key and value
    EXPECT_EQ(size_t{0}, kv_ops->get_kv_size(&tree, nullptr, nullptr));
}

/** A single entry from a source node can be copied into a destination. */
TEST_P(BtreeKvTest, CopyKv) {
    std::string key = "key";
    uint64_t value = 64;
    const uint8_t ksize = key.size();
    constexpr uint8_t vsize = sizeof(value);

    auto node_dst = make_dummy_node(ksize, vsize, 1);
    auto node_src = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node_dst);
    ASSERT_NE(nullptr, node_src);

    kv_ops->set_kv(node_src.get(), 0, key.data(), &value);
    kv_ops->copy_kv(node_dst.get(), node_src.get(), 0, 0, 1);

    const auto* data = static_cast<uint8_t*>(node_dst->data);
    EXPECT_EQ(0, std::memcmp(data, key.data(), ksize));
    EXPECT_EQ(0, std::memcmp(data + ksize, &value, vsize));
}

/**
 * Entries from a source node can be copied into a destination:
 * half of them into an empty node, then appended and prepended to an
 * occupied node.
 */
TEST_P(BtreeKvTest, CopyKvNEntries) {
    constexpr int num_entries = 10;
    constexpr int half = num_entries / 2;
    constexpr uint8_t ksize = 8;
    uint8_t value = 100;
    uint8_t value_out = 0;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = num_entries;

    std::vector<std::vector<char>> keys;
    for (idx_t idx = 0; idx < num_entries; idx++) {
        keys.push_back(make_indexed_key(ksize, idx));
        kv_ops->set_kv(node.get(), idx, keys.back().data(), &value);
        value++;
    }

    std::vector<char> key_out(ksize);

    // copy num_entries/2 entries into the destination node
    auto node_dst = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node_dst);
    kv_ops->copy_kv(node_dst.get(), node.get(), 0, half, half);

    value = 100 + half;
    for (idx_t idx = 0; idx < half; idx++) {
        kv_ops->get_kv(node_dst.get(), idx, key_out.data(), &value_out);
        EXPECT_STREQ(keys[idx + half].data(), key_out.data());
        EXPECT_EQ(value, value_out);
        value++;
    }

    // append num_entries entries into the destination node
    kv_ops->copy_kv(node_dst.get(), node.get(), half, 0, num_entries);

    value = 100;
    for (idx_t idx = half; idx < num_entries + half; idx++) {
        kv_ops->get_kv(node_dst.get(), idx, key_out.data(), &value_out);
        EXPECT_STREQ(keys[idx - half].data(), key_out.data());
        EXPECT_EQ(value, value_out);
        value++;
    }

    // prepend num_entries entries into the destination node
    kv_ops->copy_kv(node_dst.get(), node.get(), 0, 0, num_entries);

    value = 100;
    for (idx_t idx = 0; idx < num_entries; idx++) {
        kv_ops->get_kv(node_dst.get(), idx, key_out.data(), &value_out);
        EXPECT_STREQ(keys[idx].data(), key_out.data());
        EXPECT_EQ(value, value_out);
        value++;
    }
}

TEST_P(BtreeKvTest, GetNthIdx) {
    auto node = make_dummy_node(0, 0, 0);
    ASSERT_NE(nullptr, node);
    node->nentry = 4;
    idx_t location = 0;

    kv_ops->get_nth_idx(node.get(), 3, 4, &location);
    EXPECT_EQ(3, location);

    kv_ops->get_nth_idx(node.get(), 1, 4, &location);
    EXPECT_EQ(1, location);

    kv_ops->get_nth_idx(node.get(), 0, 3, &location);
    EXPECT_EQ(0, location);
}

TEST_P(BtreeKvTest, GetNthSplitter) {
    constexpr int num_entries = 10;
    constexpr uint8_t ksize = 8;
    uint8_t value = 100;
    constexpr uint8_t vsize = sizeof(value);

    auto node = make_dummy_node(ksize, vsize, 1);
    ASSERT_NE(nullptr, node);
    node->nentry = num_entries;

    for (idx_t idx = 0; idx < num_entries; idx++) {
        auto key = make_indexed_key(ksize, idx);
        kv_ops->set_kv(node.get(), idx, key.data(), &value);
        value++;
    }

    std::vector<char> split(ksize);
    kv_ops->get_nth_splitter(nullptr, node.get(), split.data());

    // the first key is used as splitter
    EXPECT_STREQ("key0", split.data());
}

/**
 * Key comparison of equal length keys with and without equal values, and
 * with null key pointers, for both the integer and binary key ops.
 */
TEST_P(BtreeKvTest, CmpKey) {
    MallocPtr<BTreeKVOps> binary_ops(GetParam().get_binary_ops(nullptr));
    ASSERT_NE(nullptr, binary_ops);

    std::vector<std::vector<char>> keys;
    for (int index = 0; index < 4; index++) {
        keys.push_back(make_indexed_key(8, index));
    }
    char* key0 = keys[0].data();
    void* null_key = nullptr;

    for (auto* ops : {kv_ops, binary_ops.get()}) {
        // equal length, equal values
        EXPECT_EQ(0, ops->cmp(key0, key0, nullptr));
        // equal length, different values
        EXPECT_NE(0, ops->cmp(key0, keys[1].data(), nullptr));
        // key1 is NULL
        EXPECT_NE(0, ops->cmp(&null_key, key0, nullptr));
        // key2 is NULL
        EXPECT_NE(0, ops->cmp(&key0, &null_key, nullptr));
        // key1 and key2 are NULL
        EXPECT_EQ(0, ops->cmp(&null_key, &null_key, nullptr));
    }
}

/** Conversion of bids to values and back. */
TEST_P(BtreeKvTest, BidToValueToBid) {
    bid_t bid = 10;
    void* value = kv_ops->bid2value(&bid);
    ASSERT_NE(nullptr, value);
    EXPECT_EQ(bid, *static_cast<bid_t*>(value));
    EXPECT_EQ(bid, kv_ops->value2bid(value));
}

INSTANTIATE_TEST_SUITE_P(
        KvOps,
        BtreeKvTest,
        ::testing::Values(KvOpsParam{.name = "U64",
                                     .get_ops = btree_kv_get_ku64_vu64,
                                     .get_binary_ops = btree_kv_get_kb64_vb64},
                          KvOpsParam{.name = "U32",
                                     .get_ops = btree_kv_get_ku32_vu64,
                                     .get_binary_ops = btree_kv_get_kb32_vb64}),
        [](const ::testing::TestParamInfo<KvOpsParam>& param_info) {
            return std::string(param_info.param.name);
        });

} // namespace
