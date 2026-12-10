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

#include "intrusive.h"

#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <numeric>
#include <type_traits>
#include <vector>

namespace {

struct ListNode {
    int value = 0;
    IntrusiveListHook<ListNode> hook;
};

struct AvlTestNode {
    int key = 0;
    IntrusiveAvlHook<AvlTestNode> hook;
};

struct HashTestNode {
    int key = 0;
    int payload = 0;
    IntrusiveHashHook<HashTestNode> hook;
};

static_assert(std::is_trivially_destructible_v<IntrusiveListHook<ListNode>>);
static_assert(std::is_trivially_destructible_v<IntrusiveAvlHook<AvlTestNode>>);
static_assert(
        std::is_trivially_destructible_v<IntrusiveHashHook<HashTestNode>>);

TEST(IntrusiveTest, ListOperations) {
    IntrusiveList<ListNode, &ListNode::hook> list;
    EXPECT_TRUE(list.empty());
    EXPECT_EQ(nullptr, list.pop_front());
    EXPECT_EQ(nullptr, list.pop_back());

    std::array<ListNode, 4> nodes{{{.value = 1, .hook = {}},
                                   {.value = 2, .hook = {}},
                                   {.value = 3, .hook = {}},
                                   {.value = 4, .hook = {}}}};
    list.push_back(nodes[1]);
    list.push_front(nodes[0]);
    list.push_back(nodes[3]);
    list.insert_before(nodes[3], nodes[2]);

    std::vector<int> forward;
    for (auto* cur = list.front(); cur != nullptr;
         cur = IntrusiveList<ListNode, &ListNode::hook>::next(cur)) {
        forward.push_back(cur->value);
    }
    EXPECT_EQ((std::vector<int>{1, 2, 3, 4}), forward);

    std::vector<int> reverse;
    for (auto* cur = list.back(); cur != nullptr;
         cur = IntrusiveList<ListNode, &ListNode::hook>::prev(cur)) {
        reverse.push_back(cur->value);
    }
    EXPECT_EQ((std::vector<int>{4, 3, 2, 1}), reverse);

    auto* after = list.remove(nodes[1]);
    EXPECT_EQ(&nodes[2], after);
    auto* before = list.remove_reverse(nodes[2]);
    EXPECT_EQ(&nodes[0], before);

    EXPECT_EQ(&nodes[0], list.pop_front());
    EXPECT_EQ(&nodes[3], list.pop_back());
    EXPECT_TRUE(list.empty());
}

TEST(IntrusiveTest, AvlInsertSearchBoundsAndRemove) {
    using Tree = IntrusiveAvlTree<AvlTestNode, &AvlTestNode::hook>;
    Tree tree;
    EXPECT_TRUE(tree.empty());

    auto node_cmp = [](const AvlTestNode& lhs, const AvlTestNode& rhs) -> int {
        return lhs.key < rhs.key ? -1 : (lhs.key > rhs.key ? 1 : 0);
    };
    auto key_cmp = [](const AvlTestNode& node, int key) -> int {
        return node.key < key ? -1 : (node.key > key ? 1 : 0);
    };

    // Insert even keys 0, 2, 4, ..., 98 in shuffled order.
    constexpr int count = 50;
    std::vector<AvlTestNode> nodes(count);
    for (int idx = 0; idx < count; ++idx) {
        nodes[idx].key = ((idx * 17) % count) * 2;
        EXPECT_EQ(&nodes[idx], tree.insert(nodes[idx], node_cmp));
    }

    // Duplicate insert returns existing node.
    AvlTestNode dup{.key = 10, .hook = {}};
    EXPECT_EQ(10, tree.insert(dup, node_cmp)->key);

    // Verify in-order forward and reverse traversal.
    std::vector<int> keys;
    for (auto* cur = tree.first(); cur != nullptr; cur = Tree::next(cur)) {
        keys.push_back(cur->key);
    }
    ASSERT_EQ(count, static_cast<int>(keys.size()));
    for (int idx = 0; idx < count; ++idx) {
        EXPECT_EQ(idx * 2, keys[idx]);
    }

    int expected = (count - 1) * 2;
    for (auto* cur = tree.last(); cur != nullptr; cur = Tree::prev(cur)) {
        EXPECT_EQ(expected, cur->key);
        expected -= 2;
    }
    EXPECT_EQ(-2, expected);

    // Exact search, search_greater, search_smaller.
    EXPECT_EQ(nullptr, tree.search(3, key_cmp));
    ASSERT_NE(nullptr, tree.search(42, key_cmp));
    EXPECT_EQ(42, tree.search(42, key_cmp)->key);

    EXPECT_EQ(4, tree.search_greater(3, key_cmp)->key);
    EXPECT_EQ(4, tree.search_greater(4, key_cmp)->key);
    EXPECT_EQ(nullptr, tree.search_greater(100, key_cmp));

    EXPECT_EQ(2, tree.search_smaller(3, key_cmp)->key);
    EXPECT_EQ(4, tree.search_smaller(4, key_cmp)->key);
    EXPECT_EQ(nullptr, tree.search_smaller(-1, key_cmp));

    // Remove half the nodes and verify remaining order.
    for (int idx = 0; idx < count; idx += 2) {
        auto* target = tree.search(idx * 2, key_cmp);
        ASSERT_NE(nullptr, target);
        tree.remove(target);
        EXPECT_EQ(nullptr, tree.search(idx * 2, key_cmp));
    }

    int remaining = 0;
    for (auto* cur = tree.first(); cur != nullptr; cur = Tree::next(cur)) {
        EXPECT_EQ(1, (cur->key / 2) % 2);
        ++remaining;
    }
    EXPECT_EQ(count / 2, remaining);
}

TEST(IntrusiveTest, HashInsertFindRemoveAndDispose) {
    using Table = IntrusiveHash<HashTestNode, &HashTestNode::hook>;
    Table table;
    table.init(4);

    auto hash_node = [](const HashTestNode& node) -> size_t {
        return static_cast<size_t>(node.key);
    };
    auto hash_key = [](int key) -> size_t { return static_cast<size_t>(key); };
    auto cmp_nodes = [](const HashTestNode& lhs,
                        const HashTestNode& rhs) -> int {
        return lhs.key < rhs.key ? -1 : (lhs.key > rhs.key ? 1 : 0);
    };
    auto cmp_key = [](const HashTestNode& node, int key) -> int {
        return node.key < key ? -1 : (node.key > key ? 1 : 0);
    };

    constexpr int num_items = 32;
    std::vector<HashTestNode> items(num_items);
    for (int idx = 0; idx < num_items; ++idx) {
        items[idx].key = idx;
        items[idx].payload = idx * 10;
        table.insert(items[idx], hash_node, cmp_nodes);
    }

    for (int idx = 0; idx < num_items; ++idx) {
        auto* found = table.find(idx, hash_key, cmp_key);
        ASSERT_NE(nullptr, found);
        EXPECT_EQ(idx * 10, found->payload);
    }

    for (int idx = 0; idx < num_items; idx += 3) {
        table.remove(items[idx], hash_node);
        EXPECT_EQ(nullptr, table.find(idx, hash_key, cmp_key));
    }

    int disposed = 0;
    table.clear_and_dispose([&](HashTestNode*) { ++disposed; });
    EXPECT_EQ(num_items - ((num_items + 2) / 3), disposed);
}

} // namespace
