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

#include "btree.h"
#include "btree_str_kv.h"
#include "common.h"
#include "raii_utils.h"

#include <gtest/gtest.h>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

namespace {

/** Length prefix of a key in the string kv format (see btree_str_kv.cc). */
using key_len_t = uint16_t;

/** Owning pointer to a dummy B+tree node allocated with malloc. */
using NodePtr = MallocPtr<BNode>;

/** Owning pointer to kv ops allocated by btree_str_kv_get_kb64_vb64(). */
using KvOpsPtr = MallocPtr<BTreeKVOps>;

/**
 * A single malloc'ed key pointer slot. The kv ops take the address of the
 * slot and may free and replace the pointer stored in it, so the slot only
 * frees whatever it holds when it goes out of scope.
 */
class KeySlot {
public:
    KeySlot() = default;
    explicit KeySlot(void* key) : ptr(key) {
    }
    KeySlot(const KeySlot&) = delete;
    KeySlot& operator=(const KeySlot&) = delete;
    ~KeySlot() {
        free(ptr);
    }

    /** Free the current key (if any) and take ownership of a new one. */
    void reset(void* key = nullptr) {
        free(ptr);
        ptr = key;
    }

    /** @return the address of the slot, as passed to the kv ops. */
    void** addr() {
        return &ptr;
    }

    void* ptr = nullptr;
};

/**
 * An array of malloc'ed key pointer slots, laid out contiguously as the kv
 * ops (e.g. get_data_size) expect. All keys are freed on destruction.
 */
class KeySlots {
public:
    explicit KeySlots(size_t count) : ptrs(count, nullptr) {
    }
    KeySlots(const KeySlots&) = delete;
    KeySlots& operator=(const KeySlots&) = delete;
    ~KeySlots() {
        reset();
    }

    /** Free all keys and set every slot to nullptr. */
    void reset() {
        for (auto*& ptr : ptrs) {
            free(ptr);
            ptr = nullptr;
        }
    }

    void*& operator[](size_t index) {
        return ptrs[index];
    }

    void** data() {
        return ptrs.data();
    }

private:
    std::vector<void*> ptrs;
};

/**
 * Allocate a key in the string kv format: a length prefix followed by
 * @p len bytes copied from @p str.
 *
 * @param str The key bytes.
 * @param len Number of bytes of @p str to copy (may include the NUL).
 * @return The malloc'ed key; the caller owns it.
 */
void* construct_key(const char* str, key_len_t len) {
    void* key = malloc(sizeof(key_len_t) + len);
    key_len_t encoded_len = _endian_encode(len);
    memcpy(key, &encoded_len, sizeof(key_len_t));
    memcpy(static_cast<uint8_t*>(key) + sizeof(key_len_t), str, len);
    return key;
}

/**
 * Allocate a zeroed node with a block sized data area. Zeroing the data
 * area means that entries the tests haven't set yet have an empty key,
 * instead of garbage the kv ops would walk over.
 */
NodePtr dummy_node(uint8_t ksize, uint8_t vsize, uint16_t level) {
    NodePtr node(static_cast<BNode*>(calloc(1, sizeof(BNode) + FDB_BLOCKSIZE)));

    node->kvsize = ksize << 8 | vsize;
    node->level = level;
    node->data = reinterpret_cast<uint8_t*>(node.get()) + sizeof(BNode);
    return node;
}

/** @return the key string stored at @p offset in the node's data area. */
const char* node_str_at(BNode* node, size_t offset) {
    return reinterpret_cast<const char*>(static_cast<uint8_t*>(node->data) +
                                         offset);
}

/** @return a pointer to @p offset in the node's data area. */
const uint8_t* node_data_at(BNode* node, size_t offset) {
    return static_cast<const uint8_t*>(node->data) + offset;
}

/** @return the key string of a key in the string kv format. */
const char* key_str(void* key) {
    return static_cast<const char*>(key) + sizeof(key_len_t);
}

/** Initialise kv ops in caller provided storage. */
BTreeKVOps* init_ops(BTreeKVOps& storage) {
    btree_str_kv_get_kb64_vb64(&storage);
    return &storage;
}

/** Keys of varying lengths used by the multi entry tests. */
constexpr std::array<const char*, 6> nentry_keys = {"string",
                                                    "longstring",
                                                    "longerstring",
                                                    "",
                                                    "123231234242423428492342",
                                                    "string with space"};

} // namespace

TEST(BtreeStrKvTest, SetKey) {
    std::string str = "teststring";
    const size_t str_len = str.size() + 1;
    KeySlot key;

    // set key ptr
    btree_str_kv_set_key(
            key.addr(),
            {reinterpret_cast<const uint8_t*>(str.data()), str_len});
    ASSERT_NE(nullptr, key.ptr);

    // check key len
    key_len_t kv_len;
    memcpy(&kv_len, key.ptr, sizeof(key_len_t));
    key_len_t kv_len_dec = _endian_decode(kv_len);
    EXPECT_EQ(str_len, kv_len_dec);

    // check key string
    std::vector<char> kv_str(str_len);
    memcpy(kv_str.data(), key_str(key.ptr), str_len);
    EXPECT_STREQ(str.c_str(), kv_str.data());
}

TEST(BtreeStrKvTest, GetKey) {
    // create kv ptr
    std::string str = "teststring";
    const key_len_t str_len = str.size() + 1;
    KeySlot key(construct_key(str.c_str(), str_len));

    // get_key unpacks kv formated key
    std::vector<uint8_t> strbuf(str_len);
    size_t len = btree_str_kv_get_key(key.addr(), strbuf);

    // check results
    EXPECT_STREQ(str.c_str(), reinterpret_cast<const char*>(strbuf.data()));
    EXPECT_EQ(str_len, len);
}

TEST(BtreeStrKvTest, GetKeyIsNull) {
    KeySlot key;
    size_t len = btree_str_kv_get_key(key.addr(), {});

    // check results
    EXPECT_EQ(0u, len);
}

TEST(BtreeStrKvTest, FreeKey) {
    std::string str = "teststring";
    KeySlot key(construct_key(str.c_str(), str.size() + 1));

    ASSERT_NE(nullptr, key.ptr);
    btree_str_kv_free_key(key.addr());
    EXPECT_EQ(nullptr, key.ptr);
}

TEST(BtreeStrKvTest, InitOps) {
    // init with null
    KvOpsPtr kv_ops(btree_str_kv_get_kb64_vb64(nullptr));
    ASSERT_NE(nullptr, kv_ops);

    // re-init with existing ops
    BTreeKVOps* kv_ops_copy = btree_str_kv_get_kb64_vb64(kv_ops.get());
    ASSERT_NE(nullptr, kv_ops_copy);
    EXPECT_EQ(0, memcmp(kv_ops.get(), kv_ops_copy, sizeof(BTreeKVOps)));
}

TEST(BtreeStrKvTest, InitVar) {
    KvOpsPtr kv_ops(btree_str_kv_get_kb64_vb64(nullptr));
    ASSERT_NE(nullptr, kv_ops);
    BTree tree{};
    const uint8_t ksize = sizeof(void*);
    const uint8_t vsize = 8;

    // unintialized key/value
    void* key = nullptr;
    void* value = nullptr;
    kv_ops->init_kv_var(&tree, key, value);
    EXPECT_EQ(nullptr, key);
    EXPECT_EQ(nullptr, value);

    // initialized
    std::vector<uint8_t> key_storage(ksize, 0xff);
    std::vector<uint8_t> value_storage(vsize, 0xff);
    tree.set_vsize(vsize);
    kv_ops->init_kv_var(&tree, key_storage.data(), value_storage.data());
    EXPECT_EQ(0, key_storage[0]);
    EXPECT_EQ(0, value_storage[0]);
}

TEST(BtreeStrKvTest, SetVar) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    std::string str = "teststring";
    const key_len_t str_len = str.size() + 1;
    uint64_t value = 10;
    const uint8_t vsize = sizeof(value);

    KeySlot key(construct_key(str.c_str(), str_len));

    // set key/value in node
    const idx_t idx = 0;
    const int level = 1;
    const uint8_t ksize = str_len + sizeof(key_len_t);
    auto node = dummy_node(ksize, vsize, level);
    kv_ops->set_kv(node.get(), idx, key.addr(), &value);

    // verify node->data
    EXPECT_STREQ(str.c_str(), node_str_at(node.get(), sizeof(key_len_t)));
    EXPECT_EQ(0, memcmp(node_data_at(node.get(), ksize), &value, vsize));
}

/**
 * Verifies multiple key/value entries can be added to bnode.
 */
TEST(BtreeStrKvTest, SetVarNentry) {
    BTreeKVOps kv_ops_storage{};
    const auto& keys = nentry_keys;
    const int count = keys.size();
    KeySlots key_ptrs(count);

    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
    }

    uint8_t value = 100;
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    auto node = dummy_node(ksize, vsize, 1);
    node->nentry = count;

    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    size_t offset_idx = 0;

    for (idx_t idx = 0; idx < count; idx++) {
        // verify node->data at each offset
        kv_ops->set_kv(node.get(), idx, &key_ptrs[idx], &value);

        // check key
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[idx], node_str_at(node.get(), offset_idx));

        // check value
        offset_idx += strlen(keys[idx]) + 1;
        EXPECT_EQ(0,
                  memcmp(node_data_at(node.get(), offset_idx), &value, vsize));

        // move offset to next entry
        offset_idx += vsize;

        // update value
        value++;
    }
}

/**
 * Verifies multiple key/value entries can be added to bnode, then the same
 * entries can be updated with new kvs.
 */
TEST(BtreeStrKvTest, SetVarNentryUpdate) {
    BTreeKVOps kv_ops_storage{};
    std::array<const char*, 6> keys = {"string",
                                       "longstring",
                                       "longerstring",
                                       "",
                                       "123231234242423428492342",
                                       "string WITH space"};
    const int count = keys.size();
    KeySlots key_ptrs(count);

    uint8_t value = 100;
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    auto node = dummy_node(ksize, vsize, 1);
    node->nentry = count;

    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    size_t offset_idx = 0;

    // first pass
    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
        kv_ops->set_kv(node.get(), index, &key_ptrs[index], &value);

        // basic node->data verification
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[index], node_str_at(node.get(), offset_idx));
        offset_idx += vsize + strlen(keys[index]) + 1;
    }

    key_ptrs.reset();
    offset_idx = 0;

    // second pass
    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
        kv_ops->set_kv(node.get(), index, &key_ptrs[index], &value);

        // basic node->data verification
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[index], node_str_at(node.get(), offset_idx));
        offset_idx += vsize + strlen(keys[index]) + 1;
    }

    // swap entries

    // copy first key to middle
    kv_ops->set_kv(node.get(), count / 2, &key_ptrs[0], &value);
    keys[count / 2] = keys[0];

    // copy last key to first
    kv_ops->set_kv(node.get(), 0, &key_ptrs[count - 1], &value);
    keys[0] = keys[count - 1];

    // copy middle key to last
    kv_ops->set_kv(node.get(), count - 1, &key_ptrs[0], &value);
    keys[count - 1] = keys[count / 2];

    // verify
    offset_idx = 0;
    for (int index = 0; index < count; index++) {
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[index], node_str_at(node.get(), offset_idx));
        offset_idx += vsize + strlen(keys[index]) + 1;
    }
}

TEST(BtreeStrKvTest, GetVar) {
    std::string str = "teststring";
    const key_len_t str_len = str.size() + 1;
    KeySlot k_in(construct_key(str.c_str(), str_len));
    KeySlot k_out;
    uint64_t v_in = 20;
    uint64_t v_out = 0;

    const uint8_t ksize = str_len + sizeof(key_len_t);
    const uint8_t vsize = sizeof(v_in);
    auto node = dummy_node(ksize, vsize, 1);
    const idx_t idx = 0;

    // set get key
    KvOpsPtr kv_ops(btree_str_kv_get_kb64_vb64(nullptr));
    ASSERT_NE(nullptr, kv_ops);
    kv_ops->set_kv(node.get(), idx, k_in.addr(), &v_in);
    kv_ops->get_kv(node.get(), idx, k_out.addr(), &v_out);
    ASSERT_NE(nullptr, k_out.ptr);
    EXPECT_STREQ(str.c_str(), key_str(k_out.ptr));
    EXPECT_EQ(0, memcmp(&v_out, &v_in, vsize));

    // get with old key
    kv_ops->get_kv(node.get(), idx, k_out.addr(), &v_out);
    ASSERT_NE(nullptr, k_out.ptr);
    EXPECT_STREQ(str.c_str(), key_str(k_out.ptr));
    EXPECT_EQ(0, memcmp(&v_out, &v_in, vsize));

    // get with value is NULL
    kv_ops->get_kv(node.get(), idx, k_out.addr(), nullptr);
    ASSERT_NE(nullptr, k_out.ptr);
    EXPECT_STREQ(str.c_str(), key_str(k_out.ptr));
    EXPECT_EQ(0, memcmp(&v_out, &v_in, vsize));
}

TEST(BtreeStrKvTest, GetVarNentry) {
    BTreeKVOps kv_ops_storage{};
    const auto& keys = nentry_keys;
    const int count = keys.size();
    KeySlots key_ptrs(count);
    KeySlot k_out;

    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
    }

    uint8_t value = 100;
    uint8_t v_out = 0;
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    auto node = dummy_node(ksize, vsize, 1);
    node->nentry = count;

    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);

    // set n keys
    for (idx_t idx = 0; idx < count; idx++) {
        kv_ops->set_kv(node.get(), idx, &key_ptrs[idx], &value);
        value++;
    }

    // get n keys
    value = 100;
    for (idx_t idx = 0; idx < count; idx++) {
        kv_ops->get_kv(node.get(), idx, k_out.addr(), &v_out);
        ASSERT_NE(nullptr, k_out.ptr);
        EXPECT_STREQ(keys[idx], key_str(k_out.ptr));
        EXPECT_EQ(0, memcmp(&v_out, &value, vsize));
        value++;
    }
}

/**
 * Verifies insert op on empty bnode.
 */
TEST(BtreeStrKvTest, InsVar) {
    std::string str = "teststring";
    const key_len_t str_len = str.size() + 1;
    KeySlot k_in(construct_key(str.c_str(), str_len));
    KeySlot k_out;
    uint64_t v_in = 20;
    uint64_t v_out = 0;

    const uint8_t ksize = str_len + sizeof(key_len_t);
    const uint8_t vsize = sizeof(v_in);
    auto node = dummy_node(ksize, vsize, 1);
    const idx_t idx = 0;

    // insert key into to empty node
    KvOpsPtr kv_ops(btree_str_kv_get_kb64_vb64(nullptr));
    ASSERT_NE(nullptr, kv_ops);
    kv_ops->ins_kv(node.get(), idx, k_in.addr(), &v_in);

    // get and verify
    kv_ops->get_kv(node.get(), idx, k_out.addr(), &v_out);
    ASSERT_NE(nullptr, k_out.ptr);
    EXPECT_STREQ(str.c_str(), key_str(k_out.ptr));
    EXPECT_EQ(0, memcmp(&v_out, &v_in, vsize));
}

/**
 * Verifies inserting twice at index 0 causes entries to shift.
 */
TEST(BtreeStrKvTest, InsVarNentry) {
    BTreeKVOps kv_ops_storage{};
    constexpr std::array<const char*, 2> keys = {"string", "longstring"};
    const int count = keys.size();
    KeySlots key_ptrs(count);

    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
    }

    uint8_t value = 100;
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    auto node = dummy_node(ksize, vsize, 1);
    node->nentry = count;

    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);

    // insert twice at beginning of node
    idx_t idx = 0;
    kv_ops->ins_kv(node.get(), 0, &key_ptrs[idx], &value);
    idx++;
    value++;
    kv_ops->ins_kv(node.get(), 0, &key_ptrs[idx], &value);

    // verify k1 is at entry 0
    size_t offset = sizeof(key_len_t);
    EXPECT_STREQ(keys[1], node_str_at(node.get(), offset));
    offset += strlen(keys[1]) + 1;
    EXPECT_EQ(0, memcmp(node_data_at(node.get(), offset), &value, vsize));

    value--;
    // verify k0 is at entry 1
    offset += vsize + sizeof(key_len_t);
    EXPECT_STREQ(keys[0], node_str_at(node.get(), offset));
    offset += strlen(keys[0]) + 1;
    EXPECT_EQ(0, memcmp(node_data_at(node.get(), offset), &value, vsize));
}

/**
 * Verify set key string from src to empty dst and copy back to source.
 */
TEST(BtreeStrKvTest, SetStrKey) {
    std::string str = "teststring";
    std::string str2 = "updated teststring";
    KvOpsPtr kv_ops(btree_str_kv_get_kb64_vb64(nullptr));
    ASSERT_NE(nullptr, kv_ops);
    KeySlot src(construct_key(str.c_str(), str.size() + 1));
    KeySlot dst;

    // set src
    kv_ops->set_key(nullptr, dst.addr(), src.addr());

    // verify dst
    ASSERT_NE(nullptr, dst.ptr);
    EXPECT_STREQ(str.c_str(), key_str(dst.ptr));

    // update dst
    dst.reset(construct_key(str2.c_str(), str2.size() + 1));

    // write back to src and verify
    kv_ops->set_key(nullptr, src.addr(), dst.addr());
    ASSERT_NE(nullptr, src.ptr);
    EXPECT_STREQ(str2.c_str(), key_str(src.ptr));
}

/**
 * Verify set kv value from src to empty dst and copy back to source.
 */
TEST(BtreeStrKvTest, SetStrValue) {
    uint64_t v_dst = 0;
    uint64_t v_src = 100;
    BTree tree{};
    tree.set_vsize(sizeof(v_dst));
    KvOpsPtr kv_ops(btree_str_kv_get_kb64_vb64(nullptr));
    ASSERT_NE(nullptr, kv_ops);

    // set_value() takes (tree, dst, src)
    kv_ops->set_value(&tree, &v_dst, &v_src);
    EXPECT_EQ(100u, v_dst);
    EXPECT_EQ(100u, v_src);

    // update the source and copy it again
    v_src = 200;
    kv_ops->set_value(&tree, &v_dst, &v_src);
    EXPECT_EQ(200u, v_dst);
}

/**
 * Verifies datasize of adding new kv values to a node.
 */
TEST(BtreeStrKvTest, GetStrDataSize) {
    BTreeKVOps kv_ops_storage{};
    constexpr std::array<const char*, 2> keys = {"string", "longstring"};
    std::array<int, 2> values = {1, 10};
    const int count = keys.size();
    KeySlots key_ptrs(count);
    uint8_t ksize_total = 0;

    const uint8_t vsize = sizeof(int);
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    auto node = dummy_node(ksize, vsize, 1);

    void* new_minkey = nullptr;
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);

    // construct key_ptrs
    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
        ksize_total += strlen(keys[index]) + 1 + sizeof(key_len_t);
    }

    // calculate datasize to extend empty node
    size_t size = kv_ops->get_data_size(
            node.get(), new_minkey, key_ptrs.data(), values.data(), 2);
    EXPECT_EQ(static_cast<size_t>(ksize_total + (2 * vsize)), size);

    // set kvs
    for (int index = 0; index < count; index++) {
        kv_ops->set_kv(node.get(), index, &key_ptrs[index], &values[index]);
    }

    // cacluate datasize to extend node with n entries
    size_t old_size = size;
    node->nentry = count;
    size = kv_ops->get_data_size(
            node.get(), new_minkey, key_ptrs.data(), values.data(), 2);
    EXPECT_EQ(old_size + ksize_total + (2 * vsize), size);

    // verify with new_min_key
    new_minkey = key_ptrs[1];
    size = kv_ops->get_data_size(
            node.get(), &new_minkey, key_ptrs.data(), values.data(), 2);
    old_size = old_size + (strlen(keys[1]) - strlen(keys[0]));
    EXPECT_EQ(old_size + ksize_total + (2 * vsize), size);
}

/**
 * Verifies retrieving size of a kv entry.
 */
TEST(BtreeStrKvTest, GetStrKvSize) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    BTree tree{};
    int value = 1;
    tree.set_vsize(sizeof(value));
    std::string str = "teststring";
    const size_t str_len = str.size() + 1;
    KeySlot key(construct_key(str.c_str(), str_len));

    // get/verify size of kv string
    size_t size = kv_ops->get_kv_size(&tree, key.addr(), &value);
    EXPECT_EQ(str_len + sizeof(key_len_t) + tree.get_vsize(), size);

    // verify with NULL key
    size = kv_ops->get_kv_size(&tree, nullptr, &value);
    EXPECT_EQ(size_t{tree.get_vsize()}, size);

    // verify with NULL value
    size = kv_ops->get_kv_size(&tree, key.addr(), nullptr);
    EXPECT_EQ(str_len + sizeof(key_len_t), size);

    // NULL key/value
    size = kv_ops->get_kv_size(&tree, nullptr, nullptr);
    EXPECT_EQ(0u, size);
}

/**
 * Verify single entry from source bnode can be put into destination.
 */
TEST(BtreeStrKvTest, CopyVar) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    std::string str = "teststring";
    uint64_t value = 64;
    const uint8_t str_len = str.size() + 1;
    const uint8_t ksize = str_len + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    const uint16_t level = 1;
    auto node_dst = dummy_node(ksize, vsize, level);
    auto node_src = dummy_node(ksize, vsize, level);
    const idx_t dst_idx = 0;
    const idx_t src_idx = 0;
    const idx_t len = 1;
    KeySlot key(construct_key(str.c_str(), str_len));

    // set kv into src node and copy into dest
    kv_ops->set_kv(node_src.get(), src_idx, key.addr(), &value);
    kv_ops->copy_kv(node_dst.get(), node_src.get(), dst_idx, src_idx, len);

    // verify
    EXPECT_STREQ(str.c_str(), node_str_at(node_dst.get(), sizeof(key_len_t)));
    EXPECT_EQ(0, memcmp(node_data_at(node_dst.get(), ksize), &value, vsize));
}

/**
 * Verify n entries from source bnode can be copied into dest at various
 * offsets:
 *   1. copy n/2-entries into empty destination
 *   2. append n-entries into occupied destination
 *   3. prepend n-entries into occupied destination
 */
TEST(BtreeStrKvTest, CopyVarNentry) {
    BTreeKVOps kv_ops_storage{};
    const auto& keys = nentry_keys;
    const int count = keys.size();
    KeySlots key_ptrs(count);

    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
    }

    uint8_t value = 100;
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    auto node = dummy_node(ksize, vsize, 1);
    node->nentry = count;

    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);

    // set n items into source node
    for (idx_t idx = 0; idx < count; idx++) {
        kv_ops->set_kv(node.get(), idx, &key_ptrs[idx], &value);
    }

    // copy n/2 entries into dest node
    idx_t src_idx = count / 2;
    idx_t dst_idx = 0;
    idx_t len = src_idx;
    auto node_dst = dummy_node(ksize, vsize, 1);
    kv_ops->copy_kv(node_dst.get(), node.get(), dst_idx, src_idx, len);

    // verify
    size_t offset_idx = 0;
    for (idx_t idx = src_idx; idx < count; idx++) {
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[idx], node_str_at(node_dst.get(), offset_idx));

        // check value
        offset_idx += strlen(keys[idx]) + 1;
        EXPECT_EQ(0,
                  memcmp(node_data_at(node_dst.get(), offset_idx),
                         &value,
                         vsize));

        offset_idx += vsize;
    }

    // append n entries into dst node
    dst_idx = src_idx;
    src_idx = 0;
    kv_ops->copy_kv(node_dst.get(), node.get(), dst_idx, src_idx, count);

    // verify
    for (idx_t idx = src_idx; idx < count; idx++) {
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[idx], node_str_at(node_dst.get(), offset_idx));

        // check value
        offset_idx += strlen(keys[idx]) + 1;
        EXPECT_EQ(0,
                  memcmp(node_data_at(node_dst.get(), offset_idx),
                         &value,
                         vsize));

        offset_idx += vsize;
    }

    // prepend n entries into dst node
    dst_idx = 0;
    src_idx = 0;
    kv_ops->copy_kv(node_dst.get(), node.get(), dst_idx, src_idx, count);

    // verify
    offset_idx = 0;
    for (idx_t idx = src_idx; idx < count; idx++) {
        offset_idx += sizeof(key_len_t);
        EXPECT_STREQ(keys[idx], node_str_at(node_dst.get(), offset_idx));

        // check value
        offset_idx += strlen(keys[idx]) + 1;
        EXPECT_EQ(0,
                  memcmp(node_data_at(node_dst.get(), offset_idx),
                         &value,
                         vsize));

        offset_idx += vsize;
    }
}

/**
 * Verifies freeing a kv entry.
 */
TEST(BtreeStrKvTest, FreeKvVar) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    BTree tree{};
    int value = 1;
    tree.set_vsize(sizeof(value));
    std::string str = "teststring";
    KeySlot key(construct_key(str.c_str(), str.size() + 1));

    // free kv string
    kv_ops->free_kv_var(&tree, key.addr(), &value);
    EXPECT_EQ(nullptr, key.ptr);

    // attempt double free
    kv_ops->free_kv_var(&tree, key.addr(), &value);
    EXPECT_EQ(nullptr, key.ptr);
}

/**
 * Verifies calculating nth index of bnode entry.
 */
TEST(BtreeStrKvTest, GetNthIdx) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    auto node = dummy_node(0, 0, 0);
    node->nentry = 4;
    idx_t location = 0;

    // verify 3/4th offset
    kv_ops->get_nth_idx(node.get(), 3, 4, &location);
    EXPECT_EQ(3, location);

    // verify 1/4 offset
    kv_ops->get_nth_idx(node.get(), 1, 4, &location);
    EXPECT_EQ(1, location);

    // verify with num == 0
    kv_ops->get_nth_idx(node.get(), 0, 3, &location);
    EXPECT_EQ(0, location);
}

/**
 * Verifies splitter entry can be retrieved.
 */
TEST(BtreeStrKvTest, GetNthSplitter) {
    BTreeKVOps kv_ops_storage{};
    const auto& keys = nentry_keys;
    const int count = keys.size();
    KeySlots key_ptrs(count);

    for (int index = 0; index < count; index++) {
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]) + 1);
    }

    uint8_t value = 100;
    const uint8_t ksize = strlen(keys[0]) + 1 + sizeof(key_len_t);
    const uint8_t vsize = sizeof(value);
    auto node = dummy_node(ksize, vsize, 1);
    node->nentry = count;

    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);

    // set n keys
    for (idx_t idx = 0; idx < count; idx++) {
        kv_ops->set_kv(node.get(), idx, &key_ptrs[idx], &value);
        value++;
    }

    // set *key to nth_splitter
    KeySlot key;
    kv_ops->get_nth_splitter(nullptr, node.get(), key.addr());

    // verify key[0] is set as splitter
    ASSERT_NE(nullptr, key.ptr);
    EXPECT_EQ(0, memcmp(key.ptr, key_ptrs[0], ksize));
}

/**
 * Test comparison of keys for the following scenarios:
 *  - equal keylens w/out equality
 *  - variable keylens with w/out equality
 *  - null key_ptrs
 */
TEST(BtreeStrKvTest, CmpKeyStr) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);
    constexpr std::array<const char*, 4> keys = {
            "string", "srting", "longstring", "longstringsuffix"};
    const int count = keys.size();
    KeySlots key_ptrs(count);
    void* null_key = nullptr;

    // construct key_ptrs
    for (int index = 0; index < count; index++) {
        // omit null terminator
        key_ptrs[index] = construct_key(keys[index], strlen(keys[index]));
    }

    // compare strings equal length equal values
    EXPECT_EQ(0, kv_ops->cmp(&key_ptrs[0], &key_ptrs[0], nullptr));

    // compare strings equal length diff values
    EXPECT_GT(kv_ops->cmp(&key_ptrs[0], &key_ptrs[1], nullptr), 0);

    // compare strings diff length equal substrings
    EXPECT_EQ(static_cast<int>(strlen(keys[2])) -
                      static_cast<int>(strlen(keys[3])),
              kv_ops->cmp(&key_ptrs[2], &key_ptrs[3], nullptr));

    // compare strings diff length diff substrings
    EXPECT_GT(kv_ops->cmp(&key_ptrs[0], &key_ptrs[3], nullptr), 0);

    // key1 is NULL
    EXPECT_EQ(-1, kv_ops->cmp(&null_key, &key_ptrs[0], nullptr));

    // key2 is NULL
    EXPECT_EQ(1, kv_ops->cmp(&key_ptrs[0], &null_key, nullptr));

    // key1 and key2 are NULL
    EXPECT_EQ(0, kv_ops->cmp(&null_key, &null_key, nullptr));
}

/**
 * Verifies conversion of values to bid types and vice-versa.
 */
TEST(BtreeStrKvTest, BidToValueToBid) {
    BTreeKVOps kv_ops_storage{};
    BTreeKVOps* kv_ops = init_ops(kv_ops_storage);

    // bid to str value
    bid_t bid1 = 10;
    void* value = kv_ops->bid2value(&bid1);
    ASSERT_NE(nullptr, value);
    EXPECT_EQ(bid1, *static_cast<bid_t*>(value));

    // value to bid
    bid_t bid2 = kv_ops->value2bid(value);
    EXPECT_EQ(bid1, bid2);
}
