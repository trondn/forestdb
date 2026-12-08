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
#include <cstdint>
#include <random>
#include <string>

#include "common.h"
#include "hash.h"
#include "hash_functions.h"

namespace {

/** Hash table entry used by the tests. */
struct Item {
    int val;
    HashElem elem;
};

uint32_t item_hash(Hash* hash, HashElem* elem) {
    const Item* item = _get_entry(elem, Item, elem);
    return item->val % hash->nbuckets;
}

int item_cmp(HashElem* lhs, HashElem* rhs) {
    const Item* left = _get_entry(lhs, Item, elem);
    const Item* right = _get_entry(rhs, Item, elem);
    if (left->val < right->val) {
        return -1;
    }
    if (left->val > right->val) {
        return 1;
    }
    return 0;
}

/** Run hash_djb2() on a std::string. */
uint32_t djb2(std::string str) {
    return hash_djb2(reinterpret_cast<uint8_t*>(str.data()),
                     static_cast<int>(str.size()));
}

/** Run hash_djb2_last8() on a std::string. */
uint32_t djb2_last8(std::string str) {
    return hash_djb2_last8(reinterpret_cast<uint8_t*>(str.data()),
                           static_cast<int>(str.size()));
}

} // namespace

TEST(HashTest, InsertFindRemove) {
    Hash hash;
    std::array<Item, 16> items{};

    hash_init(&hash, 4, item_hash, item_cmp);

    for (int idx = 0; idx < 16; ++idx) {
        items[idx].val = idx;
        hash_insert(&hash, &items[idx].elem);
    }

    Item query{};
    for (int idx = 0; idx < 16; ++idx) {
        query.val = idx;
        HashElem* found = hash_find(&hash, &query.elem);
        ASSERT_NE(nullptr, found) << "key " << idx;
        EXPECT_EQ(idx, _get_entry(found, Item, elem)->val);
    }

    // Remove the odd keys
    for (int idx = 1; idx < 16; idx += 2) {
        query.val = idx;
        HashElem* removed = hash_remove(&hash, &query.elem);
        ASSERT_NE(nullptr, removed) << "key " << idx;
        EXPECT_EQ(idx, _get_entry(removed, Item, elem)->val);
    }

    for (int idx = 0; idx < 16; ++idx) {
        query.val = idx;
        HashElem* found = hash_find(&hash, &query.elem);
        if (idx % 2 == 1) {
            EXPECT_EQ(nullptr, found) << "key " << idx;
        } else {
            ASSERT_NE(nullptr, found) << "key " << idx;
            EXPECT_EQ(idx, _get_entry(found, Item, elem)->val);
        }
    }

    hash_free(&hash);
}

TEST(HashTest, Djb2) {
    // The initial value is returned for empty input
    EXPECT_EQ(5381u, djb2(""));
    EXPECT_EQ(djb2("asdf0.42"), djb2("asdf0.42"));
    EXPECT_NE(djb2("1234aaaaaaaa"), djb2("5678aaaaaaaa"));
    EXPECT_NE(djb2("./dummy0"), djb2("./dummy01"));
}

TEST(HashTest, Djb2Last8) {
    // Only the last 8 bytes contribute to the hash
    EXPECT_EQ(djb2_last8("1234aaaaaaaa"), djb2_last8("5678aaaaaaaa"));
    EXPECT_EQ(djb2("aaaaaaaa"), djb2_last8("1234aaaaaaaa"));
    // Shorter input is hashed the same way as by hash_djb2()
    EXPECT_EQ(djb2("abc"), djb2_last8("abc"));
    EXPECT_EQ(5381u, djb2_last8(""));
    EXPECT_NE(djb2_last8("./dummy0"), djb2_last8("./dummy01"));
}

TEST(HashTest, Shuffle2UintSpreadsOverBuckets) {
    constexpr size_t num_buckets = 64;
    std::array<int, num_buckets> histogram{};
    std::mt19937 generator(0xf0e57db); // fixed seed: reproducible
    std::uniform_int_distribution<uint64_t> distribution(0, 32767);

    for (int iteration = 0; iteration < 100000; ++iteration) {
        const uint64_t first = distribution(generator);
        const uint64_t second = distribution(generator);
        const uint32_t hashed = hash_shuffle_2uint(first, second);
        EXPECT_EQ(hashed, hash_shuffle_2uint(first, second));
        histogram[hashed & (num_buckets - 1)]++;
    }

    for (size_t bucket = 0; bucket < num_buckets; ++bucket) {
        EXPECT_GT(histogram[bucket], 0) << "bucket " << bucket;
    }
}
