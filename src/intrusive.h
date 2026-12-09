/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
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

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

/**
 * Trivially destructible intrusive doubly-linked list hook.
 *
 * @tparam T Element type containing this hook.
 */
template <typename T>
struct IntrusiveListHook {
    T* prev = nullptr;
    T* next = nullptr;
};

/**
 * Type-safe intrusive doubly-linked list.
 *
 * Does not own its elements; elements must outlive their membership in the
 * list.
 *
 * @tparam T Element type.
 * @tparam Hook Member pointer to the IntrusiveListHook<T> inside T.
 */
template <typename T, IntrusiveListHook<T> T::* Hook>
class IntrusiveList {
public:
    /** Return true if the list has no elements. */
    bool empty() const {
        return head_ == nullptr;
    }

    /** Return the first element, or nullptr if the list is empty. */
    T* front() const {
        return head_;
    }

    /** Return the last element, or nullptr if the list is empty. */
    T* back() const {
        return tail_;
    }

    /**
     * Return the element following @p elem.
     *
     * @param elem An element in a list (may be nullptr).
     * @return The next element, or nullptr if @p elem is the last element
     *         or nullptr.
     */
    static T* next(T* elem) {
        return elem ? (elem->*Hook).next : nullptr;
    }

    /**
     * Return the element preceding @p elem.
     *
     * @param elem An element in a list (may be nullptr).
     * @return The previous element, or nullptr if @p elem is the first
     *         element or nullptr.
     */
    static T* prev(T* elem) {
        return elem ? (elem->*Hook).prev : nullptr;
    }

    /**
     * Forget all elements without touching them. The hooks of the elements
     * are left as they are, so they must not be used to walk the list.
     */
    void clear() {
        head_ = nullptr;
        tail_ = nullptr;
    }

    /** Insert an element at the front of the list. */
    void push_front(T& elem) {
        auto& hook = elem.*Hook;
        if (head_ == nullptr) {
            head_ = &elem;
            tail_ = &elem;
            hook.prev = nullptr;
            hook.next = nullptr;
        } else {
            (head_->*Hook).prev = &elem;
            hook.prev = nullptr;
            hook.next = head_;
            head_ = &elem;
        }
    }

    /** Insert an element at the back of the list. */
    void push_back(T& elem) {
        auto& hook = elem.*Hook;
        if (tail_ == nullptr) {
            head_ = &elem;
            tail_ = &elem;
            hook.prev = nullptr;
            hook.next = nullptr;
        } else {
            (tail_->*Hook).next = &elem;
            hook.prev = tail_;
            hook.next = nullptr;
            tail_ = &elem;
        }
    }

    /** Insert @p elem immediately before @p before. */
    void insert_before(T& before, T& elem) {
        auto& elem_hook = elem.*Hook;
        auto& before_hook = before.*Hook;
        elem_hook.next = &before;
        elem_hook.prev = before_hook.prev;
        if (before_hook.prev) {
            (before_hook.prev->*Hook).next = &elem;
        } else {
            head_ = &elem;
        }
        before_hook.prev = &elem;
    }

    /**
     * Remove @p elem from the list.
     *
     * @param elem Element currently in this list.
     * @return The element that followed @p elem, or nullptr if it was the tail.
     */
    T* remove(T& elem) {
        auto& hook = elem.*Hook;
        T* next_elem = hook.next;
        unlink(elem);
        return next_elem;
    }

    /**
     * Remove @p elem from the list, returning its predecessor.
     *
     * @param elem Element currently in this list.
     * @return The element that preceded @p elem, or nullptr if it was the head.
     */
    T* remove_reverse(T& elem) {
        auto& hook = elem.*Hook;
        T* prev_elem = hook.prev;
        unlink(elem);
        return prev_elem;
    }

    /** Remove and return the front element, or nullptr if empty. */
    T* pop_front() {
        T* elem = head_;
        if (elem) {
            remove(*elem);
        }
        return elem;
    }

    /** Remove and return the back element, or nullptr if empty. */
    T* pop_back() {
        T* elem = tail_;
        if (elem) {
            remove(*elem);
        }
        return elem;
    }

private:
    void unlink(T& elem) {
        auto& hook = elem.*Hook;
        if (hook.next) {
            (hook.next->*Hook).prev = hook.prev;
        }
        if (hook.prev) {
            (hook.prev->*Hook).next = hook.next;
        }
        if (head_ == &elem) {
            head_ = hook.next;
        }
        if (tail_ == &elem) {
            tail_ = hook.prev;
        }
        hook.prev = nullptr;
        hook.next = nullptr;
    }

    T* head_ = nullptr;
    T* tail_ = nullptr;
};

/**
 * Trivially destructible intrusive AVL tree hook.
 *
 * Packs the balance factor (-1, 0, +1) in the low 2 bits of the parent
 * pointer so the hook remains 3 pointer-words wide.
 *
 * @tparam T Element type containing this hook.
 */
template <typename T>
struct IntrusiveAvlHook {
    uintptr_t parent_bf = 0;
    T* left = nullptr;
    T* right = nullptr;
};

/**
 * Type-safe intrusive AVL tree.
 *
 * Does not own its elements; elements must outlive their membership in the
 * tree. Comparators follow three-way semantics: negative when lhs < rhs,
 * zero when equal, positive when lhs > rhs.
 *
 * @tparam T Element type (must have alignment >= 4).
 * @tparam Hook Member pointer to the IntrusiveAvlHook<T> inside T.
 */
template <typename T, IntrusiveAvlHook<T> T::* Hook>
class IntrusiveAvlTree {
public:
    /** Return true if the tree has no elements. */
    bool empty() const {
        return root_ == nullptr;
    }

    /**
     * Forget all elements without touching them. The hooks of the elements
     * are left as they are.
     */
    void clear() {
        root_ = nullptr;
    }

    /** Return the smallest element in the tree, or nullptr if empty. */
    T* first() const {
        T* prev_node = nullptr;
        T* cur = root_;
        while (cur) {
            prev_node = cur;
            cur = left(cur);
        }
        return prev_node;
    }

    /** Return the largest element in the tree, or nullptr if empty. */
    T* last() const {
        T* prev_node = nullptr;
        T* cur = root_;
        while (cur) {
            prev_node = cur;
            cur = right(cur);
        }
        return prev_node;
    }

    /** Return the in-order successor of @p node, or nullptr. */
    static T* next(T* node) {
        if (node == nullptr) {
            return nullptr;
        }
        if (right(node)) {
            T* prev_node = node;
            node = right(node);
            while (node) {
                prev_node = node;
                node = left(node);
            }
            return prev_node;
        }
        if (parent(node)) {
            T* child = node;
            node = parent(node);
            while (node) {
                if (left(node) == child) {
                    return node;
                }
                child = node;
                node = parent(node);
            }
        }
        return nullptr;
    }

    /** Return the in-order predecessor of @p node, or nullptr. */
    static T* prev(T* node) {
        if (node == nullptr) {
            return nullptr;
        }
        if (left(node)) {
            T* prev_node = node;
            node = left(node);
            while (node) {
                prev_node = node;
                node = right(node);
            }
            return prev_node;
        }
        if (parent(node)) {
            T* child = node;
            node = parent(node);
            while (node) {
                if (right(node) == child) {
                    return node;
                }
                child = node;
                node = parent(node);
            }
        }
        return nullptr;
    }

    /**
     * Find an element matching @p key.
     *
     * @param key Search key.
     * @param cmp Comparator callable: int(const T& node, const Key& key).
     * @return Matching element, or nullptr if not found.
     */
    template <typename Key, typename Cmp>
    T* search(const Key& key, Cmp&& cmp) const {
        T* cur = root_;
        while (cur) {
            const int cmp_res = cmp(*cur, key);
            if (cmp_res > 0) {
                cur = left(cur);
            } else if (cmp_res < 0) {
                cur = right(cur);
            } else {
                return cur;
            }
        }
        return nullptr;
    }

    /**
     * Find the smallest element >= @p key.
     *
     * @param key Search key.
     * @param cmp Comparator callable: int(const T& node, const Key& key).
     * @return Matching or smallest greater element, or nullptr.
     */
    template <typename Key, typename Cmp>
    T* search_greater(const Key& key, Cmp&& cmp) const {
        T* cur = root_;
        T* last_visited = nullptr;
        while (cur) {
            const int cmp_res = cmp(*cur, key);
            last_visited = cur;
            if (cmp_res > 0) {
                cur = left(cur);
            } else if (cmp_res < 0) {
                cur = right(cur);
            } else {
                return cur;
            }
        }
        if (!last_visited) {
            return nullptr;
        }
        if (cmp(*last_visited, key) > 0) {
            return last_visited;
        }
        return next(last_visited);
    }

    /**
     * Find the largest element <= @p key.
     *
     * @param key Search key.
     * @param cmp Comparator callable: int(const T& node, const Key& key).
     * @return Matching or largest smaller element, or nullptr.
     */
    template <typename Key, typename Cmp>
    T* search_smaller(const Key& key, Cmp&& cmp) const {
        T* cur = root_;
        T* last_visited = nullptr;
        while (cur) {
            const int cmp_res = cmp(*cur, key);
            last_visited = cur;
            if (cmp_res > 0) {
                cur = left(cur);
            } else if (cmp_res < 0) {
                cur = right(cur);
            } else {
                return cur;
            }
        }
        if (!last_visited) {
            return nullptr;
        }
        if (cmp(*last_visited, key) < 0) {
            return last_visited;
        }
        return prev(last_visited);
    }

    /**
     * Insert @p node into the tree if no equal key exists.
     *
     * @param node Element to insert.
     * @param cmp Comparator callable: int(const T& lhs, const T& rhs).
     * @return Existing equal element if present, or &node if inserted.
     */
    template <typename Cmp>
    T* insert(T& node, Cmp&& cmp) {
        static_assert(alignof(T) >= 4,
                      "IntrusiveAvlTree requires 4-byte aligned T");

        T* parent_node = nullptr;
        T* cur = root_;
        while (cur) {
            const int cmp_res = cmp(*cur, node);
            parent_node = cur;
            if (cmp_res > 0) {
                cur = left(cur);
            } else if (cmp_res < 0) {
                cur = right(cur);
            } else {
                return cur;
            }
        }

        set_parent(&node, parent_node);
        set_bf(&node, 0);
        set_left(&node, nullptr);
        set_right(&node, nullptr);

        if (parent_node) {
            if (cmp(*parent_node, node) > 0) {
                set_left(parent_node, &node);
            } else {
                set_right(parent_node, &node);
            }
        } else {
            root_ = &node;
        }

        int balance_delta = 0;
        T* walk = &node;
        while (walk) {
            parent_node = parent(walk);
            if (parent_node) {
                const int bf_old = bf(walk);
                if (right(parent_node) == walk) {
                    walk = balance_tree(walk, balance_delta);
                    set_right(parent_node, walk);
                } else {
                    walk = balance_tree(walk, balance_delta);
                    set_left(parent_node, walk);
                }

                if (left(parent_node) != walk && right(parent_node) != walk) {
                    /* Unreachable, keeps analyzer happy. */
                    break;
                }

                if (left(walk) == nullptr && right(walk) == nullptr) {
                    balance_delta = (left(parent_node) == walk) ? -1 : 1;
                } else {
                    balance_delta = 0;
                    if (abs_val(bf_old) < abs_val(bf(walk))) {
                        balance_delta = (left(parent_node) == walk) ? -1 : 1;
                    }
                }
            } else if (walk == root_) {
                root_ = balance_tree(root_, balance_delta);
                break;
            }
            if (balance_delta == 0) {
                break;
            }
            walk = parent_node;
        }

        return &node;
    }

    /** Remove @p node from the tree (no-op if nullptr). */
    void remove(T* node) {
        if (node == nullptr) {
            return;
        }

        T* pnode = nullptr;
        T* cur = nullptr;
        T* next_node = right(node);
        if (next_node) {
            while (left(next_node)) {
                next_node = left(next_node);
            }
        }

        int balance_delta = 0;
        if (next_node) {
            if (parent(next_node) && parent(next_node) != node) {
                set_left(parent(next_node), right(next_node));
                if (right(next_node)) {
                    set_parent(right(next_node), parent(next_node));
                }
            }
            if (parent(node)) {
                if (left(parent(node)) == node) {
                    set_left(parent(node), next_node);
                } else {
                    set_right(parent(node), next_node);
                }
            }

            if (right(node) != next_node) {
                set_right(next_node, right(node));
                if (right(node)) {
                    set_parent(right(node), next_node);
                }
                cur = parent(next_node);
                balance_delta = 1;
            } else {
                cur = next_node;
                balance_delta = -1;
            }

            set_left(next_node, left(node));
            if (left(node)) {
                set_parent(left(node), next_node);
            }
            set_parent(next_node, parent(node));
            set_bf(next_node, bf(node));
        } else {
            pnode = parent(node);
            if (pnode) {
                if (left(pnode) == node) {
                    set_left(pnode, left(node));
                    balance_delta = 1;
                } else {
                    set_right(pnode, left(node));
                    balance_delta = -1;
                }
            }
            if (left(node)) {
                set_parent(left(node), pnode);
            }
            cur = parent(node);
        }

        if (root_ == node) {
            root_ = next_node ? next_node : left(node);
        }

        while (cur) {
            pnode = parent(cur);
            if (pnode) {
                const int bf_old = bf(cur);
                if (right(pnode) == cur) {
                    cur = balance_tree(cur, balance_delta);
                    set_right(pnode, cur);
                } else {
                    cur = balance_tree(cur, balance_delta);
                    set_left(pnode, cur);
                }

                if (left(cur) == nullptr && right(cur) == nullptr) {
                    balance_delta = (left(pnode) == cur) ? 1 : -1;
                } else {
                    balance_delta = 0;
                    if (abs_val(bf_old) > abs_val(bf(cur))) {
                        balance_delta = (left(pnode) == cur) ? 1 : -1;
                    }
                }
            } else if (cur == root_) {
                root_ = balance_tree(root_, balance_delta);
                break;
            }
            if (balance_delta == 0) {
                break;
            }
            cur = pnode;
        }
    }

    /** Remove @p node from the tree. */
    void remove(T& node) {
        remove(&node);
    }

private:
    static constexpr uintptr_t kBfMask = 0x3;

    static int abs_val(int value) {
        return value < 0 ? -value : value;
    }

    static T* parent(const T* node) {
        return reinterpret_cast<T*>((node->*Hook).parent_bf & ~kBfMask);
    }

    static int bf(const T* node) {
        return static_cast<int>((node->*Hook).parent_bf & kBfMask) - 1;
    }

    static T* left(const T* node) {
        return (node->*Hook).left;
    }

    static T* right(const T* node) {
        return (node->*Hook).right;
    }

    static void set_parent(T* node, T* parent_node) {
        const uintptr_t flags = (node->*Hook).parent_bf & kBfMask;
        (node->*Hook).parent_bf =
                reinterpret_cast<uintptr_t>(parent_node) | flags;
    }

    static void set_bf(T* node, int balance) {
        const uintptr_t ptr_bits = (node->*Hook).parent_bf & ~kBfMask;
        (node->*Hook).parent_bf =
                ptr_bits | static_cast<uintptr_t>(balance + 1);
    }

    static void set_left(T* node, T* child) {
        (node->*Hook).left = child;
    }

    static void set_right(T* node, T* child) {
        (node->*Hook).right = child;
    }

    static int get_balance(const T* node) {
        return node ? bf(node) : 0;
    }

    static T* rotate_ll(T* pnode, int parent_bf, int* child_bf, int* delta) {
        T* child = left(pnode);
        int c_left = left(child) ? 1 : 0;
        int c_right = right(child) ? 1 : 0;
        int p_right = 0;

        if (*child_bf < 0) {
            c_left = c_right - (*child_bf);
            p_right = c_left + 1 + parent_bf;
            if (delta) {
                *delta = std::max(c_left, std::max(c_right, p_right) + 1) -
                         (c_left + 1);
            }
        } else {
            c_right = c_left + (*child_bf);
            p_right = c_right + 1 + parent_bf;
            if (delta) {
                *delta = std::max(c_left, std::max(c_right, p_right) + 1) -
                         (c_right + 1);
            }
        }
        *child_bf = (std::max(c_right, p_right) + 1) - c_left;
        set_bf(pnode, p_right - c_right);

        set_left(pnode, right(child));
        if (right(child)) {
            set_parent(right(child), pnode);
        }
        set_right(child, pnode);
        set_parent(child, parent(pnode));
        set_parent(pnode, child);
        return child;
    }

    static T* rotate_rr(T* pnode, int parent_bf, int* child_bf, int* delta) {
        T* child = right(pnode);
        int c_left = left(child) ? 1 : 0;
        int c_right = right(child) ? 1 : 0;
        int p_left = 0;

        if (*child_bf < 0) {
            c_left = c_right - (*child_bf);
            p_left = c_left + 1 - parent_bf;
            if (delta) {
                *delta = std::max(c_right, std::max(c_left, p_left) + 1) -
                         (c_left + 1);
            }
        } else {
            c_right = c_left + (*child_bf);
            p_left = c_right + 1 - parent_bf;
            if (delta) {
                *delta = std::max(c_right, std::max(c_left, p_left) + 1) -
                         (c_right + 1);
            }
        }
        *child_bf = c_right - (std::max(c_left, p_left) + 1);
        set_bf(pnode, c_left - p_left);

        set_right(pnode, left(child));
        if (left(child)) {
            set_parent(left(child), pnode);
        }
        set_left(child, pnode);
        set_parent(child, parent(pnode));
        set_parent(pnode, child);
        return child;
    }

    static T* rotate_lr(T* pnode, int parent_bf) {
        int child_bf = 0;
        int height_delta = 0;
        T* child = left(pnode);
        if (right(child)) {
            child_bf = bf(right(child));
            set_left(pnode,
                     rotate_rr(child, bf(child), &child_bf, &height_delta));
        } else {
            child_bf = bf(child);
        }
        T* rotated =
                rotate_ll(pnode, parent_bf - height_delta, &child_bf, nullptr);
        set_bf(rotated, child_bf);
        return rotated;
    }

    static T* rotate_rl(T* pnode, int parent_bf) {
        int child_bf = 0;
        int height_delta = 0;
        T* child = right(pnode);
        if (left(child)) {
            child_bf = bf(left(child));
            set_right(pnode,
                      rotate_ll(child, bf(child), &child_bf, &height_delta));
        } else {
            child_bf = bf(child);
        }
        T* rotated =
                rotate_rr(pnode, parent_bf + height_delta, &child_bf, nullptr);
        set_bf(rotated, child_bf);
        return rotated;
    }

    static T* balance_tree(T* node, int balance_delta) {
        if (!node) {
            return nullptr;
        }
        const int height_diff = get_balance(node) + balance_delta;
        if (height_diff < -1 && left(node)) {
            if (get_balance(left(node)) <= 0) {
                int child_bf = bf(left(node));
                node = rotate_ll(node, height_diff, &child_bf, nullptr);
                set_bf(node, child_bf);
            } else {
                node = rotate_lr(node, height_diff);
            }
        } else if (height_diff > 1 && right(node)) {
            if (get_balance(right(node)) >= 0) {
                int child_bf = bf(right(node));
                node = rotate_rr(node, height_diff, &child_bf, nullptr);
                set_bf(node, child_bf);
            } else {
                node = rotate_rl(node, height_diff);
            }
        } else {
            set_bf(node, bf(node) + balance_delta);
        }
        return node;
    }

    T* root_ = nullptr;
};

/** Alias for intrusive hash table hook (implemented as a per-bucket AVL tree).
 */
template <typename T>
using IntrusiveHashHook = IntrusiveAvlHook<T>;

/**
 * Type-safe intrusive hash table backed by per-bucket IntrusiveAvlTrees.
 *
 * @tparam T Element type.
 * @tparam Hook Member pointer to the IntrusiveHashHook<T> inside T.
 */
template <typename T, IntrusiveHashHook<T> T::* Hook>
class IntrusiveHash {
public:
    /**
     * (Re)initialize the table with @p nbuckets empty buckets, forgetting
     * any elements it held.
     *
     * @param nbuckets Number of buckets (must be greater than zero before
     *        any element is inserted or looked up).
     */
    void init(size_t nbuckets) {
        buckets_.assign(nbuckets, {});
    }

    /** Return the number of buckets. */
    size_t bucket_count() const {
        return buckets_.size();
    }

    /** Insert @p elem using @p hash_fn and @p cmp. */
    template <typename HashFn, typename Cmp>
    T* insert(T& elem, HashFn&& hash_fn, Cmp&& cmp) {
        const size_t bucket = hash_fn(elem) % buckets_.size();
        return buckets_[bucket].insert(elem, std::forward<Cmp>(cmp));
    }

    /** Find an element matching @p key using @p hash_fn and @p cmp. */
    template <typename Key, typename HashFn, typename Cmp>
    T* find(const Key& key, HashFn&& hash_fn, Cmp&& cmp) const {
        const size_t bucket = hash_fn(key) % buckets_.size();
        return buckets_[bucket].search(key, std::forward<Cmp>(cmp));
    }

    /** Remove @p elem using @p hash_fn. */
    template <typename HashFn>
    void remove(T& elem, HashFn&& hash_fn) {
        const size_t bucket = hash_fn(elem) % buckets_.size();
        buckets_[bucket].remove(&elem);
    }

    /** Remove all elements and invoke @p disposer(T*) on each removed item. */
    template <typename Disposer>
    void clear_and_dispose(Disposer&& disposer) {
        for (auto& bucket : buckets_) {
            while (!bucket.empty()) {
                T* node = bucket.first();
                bucket.remove(node);
                disposer(node);
            }
        }
        buckets_.clear();
    }

    /**
     * Forget all elements (and buckets) without touching the elements;
     * init() must be called again before the table is used.
     */
    void clear() {
        buckets_.clear();
    }

private:
    std::vector<IntrusiveAvlTree<T, Hook>> buckets_;
};
