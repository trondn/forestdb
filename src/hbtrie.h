/*
 *     Copyright 2010 Couchbase, Inc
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

#include "btree.h"
#include "common.h"
#include "raii_utils.h"

#include <array>
#include <cstddef>
#include <deque>
#include <list>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#define HBTRIE_MAX_KEYLEN (FDB_MAX_KEYLEN_INTERNAL+16)
#define HBTRIE_HEADROOM (256)

typedef size_t hbtrie_func_readkey(void *handle, uint64_t offset, void *buf);
typedef int hbtrie_cmp_func(void *key1, void *key2, void* aux);
// a function pointer to a routine that returns a function pointer
typedef fdb_custom_cmp_variable hbtrie_cmp_map(void* chunk, void* aux);

enum class HBTrieResult : uint8_t {
    /**
     * HB+trie operation success.
     */
    HBTRIE_RESULT_SUCCESS,
    /**
     * Meta data in index node is corrupted.
     */
    HBTRIE_RESULT_INDEX_CORRUPTED,
    /**
     * Meta data format is too old.
     */
    HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED,
    /**
     * HB+trie operation fails.
     */
    HBTRIE_RESULT_FAIL,
    /**
     * HB+trie recoverable corruption.
     */
    HBTRIE_CORRUPTED_RECOVERING_ERR

};

typedef uint16_t chunkno_t;

#define HBTRIE_FLAG_COMPACT (0x01)
struct BTreeBlkHandle;
struct BtreeListItem;
struct HBTrieMeta;

/** How the meta data of a b-tree node in the trie is stored. */
enum HBMetaOpt {
    HBMETA_NORMAL,
    HBMETA_LEAF,
};

class HBTrie {
public:
    HBTrie() = default;
    ~HBTrie() = default;
    HBTrie(const HBTrie& other)
        : chunksize(other.chunksize),
          valuelen(other.valuelen),
          flag(other.flag),
          leaf_height_limit(other.leaf_height_limit),
          btree_nodesize(other.btree_nodesize),
          root_bid(other.root_bid),
          btreeblk_handle(other.btreeblk_handle),
          doc_handle(other.doc_handle),
          aux(&cmp_args),
          btree_blk_ops(other.btree_blk_ops),
          btree_kv_ops_owner(other.btree_kv_ops_owner),
          btree_leaf_kv_ops_owner(other.btree_leaf_kv_ops_owner),
          btree_kv_ops(other.btree_kv_ops),
          btree_leaf_kv_ops(other.btree_leaf_kv_ops),
          readkey(other.readkey),
          map(other.map),
          cmp_args(other.cmp_args),
          last_map_chunk(other.last_map_chunk) {
    }
    HBTrie& operator=(const HBTrie& other) {
        if (this != &other) {
            chunksize = other.chunksize;
            valuelen = other.valuelen;
            flag = other.flag;
            leaf_height_limit = other.leaf_height_limit;
            btree_nodesize = other.btree_nodesize;
            root_bid = other.root_bid;
            btreeblk_handle = other.btreeblk_handle;
            doc_handle = other.doc_handle;
            aux = &cmp_args;
            btree_blk_ops = other.btree_blk_ops;
            btree_kv_ops_owner = other.btree_kv_ops_owner;
            btree_leaf_kv_ops_owner = other.btree_leaf_kv_ops_owner;
            btree_kv_ops = other.btree_kv_ops;
            btree_leaf_kv_ops = other.btree_leaf_kv_ops;
            readkey = other.readkey;
            map = other.map;
            cmp_args = other.cmp_args;
            last_map_chunk = other.last_map_chunk;
        }
        return *this;
    }

    /**
     * Initialize the trie.
     *
     * @param chunksize_arg the size of a key chunk
     * @param valuelen_arg the size of a value (must be 8)
     * @param btree_nodesize_arg the size of a b-tree node
     * @param root_bid_arg the block of the root node, or BLK_NOT_FOUND
     * @param btreeblk_handle_arg the b-tree block handle
     * @param btree_blk_ops_arg the b-tree block operations
     * @param doc_handle_arg the handle passed to readkey_arg
     * @param readkey_arg the function reading a key of a document
     */
    void init(int chunksize_arg,
              int valuelen_arg,
              int btree_nodesize_arg,
              bid_t root_bid_arg,
              BTreeBlkHandle* btreeblk_handle_arg,
              BTreeBlkOps* btree_blk_ops_arg,
              void* doc_handle_arg,
              hbtrie_func_readkey* readkey_arg);

    /** Release the resources set up by init(). */
    void reset();

    void set_flag(uint8_t flag_arg);
    void set_leaf_height_limit(uint8_t limit);
    void set_leaf_cmp(btree_cmp_func* cmp);
    void set_map_function(hbtrie_cmp_map* map_func);

    /**
     * Look up the value stored for a key.
     *
     * @param rawkey the key to look up
     * @param valuebuf receives the value; at least valuelen bytes
     * @return HBTRIE_RESULT_SUCCESS if found, an error code otherwise
     */
    HBTrieResult find(std::span<const uint8_t> rawkey,
                      std::span<uint8_t> valuebuf);
    /**
     * Look up the value (document offset) for a key by matching the
     * chunks indexed in the trie only, without reading the full key of
     * the document to verify it.
     *
     * @param rawkey the key to look up
     * @param valuebuf receives the value; at least valuelen bytes
     * @return HBTRIE_RESULT_SUCCESS if found, an error code otherwise
     */
    HBTrieResult find_offset(std::span<const uint8_t> rawkey,
                             std::span<uint8_t> valuebuf);
    /**
     * Look up the value stored for a key prefix by matching the indexed
     * chunks only, such as the root of a KV store's sub-tree when the
     * prefix is a KV store id.
     *
     * @param rawkey the key prefix to look up
     * @param valuebuf receives the value; at least valuelen bytes
     * @return HBTRIE_RESULT_SUCCESS if found, an error code otherwise
     */
    HBTrieResult find_partial(std::span<const uint8_t> rawkey,
                              std::span<uint8_t> valuebuf);

    HBTrieResult remove(std::span<const uint8_t> rawkey);
    HBTrieResult remove_partial(std::span<const uint8_t> rawkey);
    /**
     * Insert a key, or update the value of an existing key.
     *
     * @param rawkey the key to insert
     * @param value the value to store; at least valuelen bytes (only the
     *        first valuelen bytes are used)
     * @param oldvalue_out receives the previous value if the key already
     *        existed; at least valuelen bytes. Pass an empty span if the
     *        old value isn't needed.
     * @return HBTRIE_RESULT_SUCCESS on success, an error code otherwise
     */
    HBTrieResult insert(std::span<const uint8_t> rawkey,
                        std::span<const uint8_t> value,
                        std::span<uint8_t> oldvalue_out = {});
    /**
     * Update the value stored for a key prefix that already exists in the
     * trie (see find_partial()). Unlike insert() it never adds a new key.
     *
     * @param rawkey the key prefix to update
     * @param value the value to store; at least valuelen bytes (only the
     *        first valuelen bytes are used)
     * @param oldvalue_out receives the previous value if the key already
     *        existed; at least valuelen bytes. Pass an empty span if the
     *        old value isn't needed.
     * @return HBTRIE_RESULT_SUCCESS on success, HBTRIE_RESULT_FAIL if the
     *         prefix doesn't exist, or another error code
     */
    HBTrieResult insert_partial(std::span<const uint8_t> rawkey,
                                std::span<const uint8_t> value,
                                std::span<uint8_t> oldvalue_out = {});

    /**
     * Convert a raw key into the chunked key format used in the trie.
     *
     * @return the length of the reformed key, or -1 on error
     */
    int reform_key(std::span<const uint8_t> rawkey, void* outkey);

    /** Return the size (in bytes) of a key chunk. */
    uint8_t get_chunksize() const {
        return chunksize;
    }
    /** Return the size (in bytes) of a value. */
    uint8_t get_valuelen() const {
        return valuelen;
    }
    /** Return the HB+trie flags (HBTRIE_FLAG_*). */
    uint8_t get_flag() const {
        return flag;
    }
    /** Return the height limit of the leaf B+trees. */
    uint8_t get_leaf_height_limit() const {
        return leaf_height_limit;
    }
    /** Return the block ID of the root node. */
    bid_t get_root_bid() const {
        return root_bid;
    }
    /** Set the block ID of the root node. */
    void set_root_bid(bid_t bid) {
        root_bid = bid;
    }
    /** Return the block handle used by the B+trees of the trie. */
    BTreeBlkHandle* get_btreeblk_handle() const {
        return btreeblk_handle;
    }
    /**
     * Return the function which maps a key chunk to the custom compare
     * function of its KV store (nullptr if not set).
     */
    hbtrie_cmp_map* get_map_function() const {
        return map;
    }

private:
    uint8_t chunksize = 0;
    uint8_t valuelen = 0;
    uint8_t flag = 0;
    uint8_t leaf_height_limit = 0;
    uint32_t btree_nodesize = 0;
    bid_t root_bid = BLK_NOT_FOUND;
    BTreeBlkHandle* btreeblk_handle = nullptr;
    void* doc_handle = nullptr;
    BTreeCmpArgs* aux = nullptr;

    BTreeBlkOps* btree_blk_ops = nullptr;
    std::shared_ptr<BTreeKVOps> btree_kv_ops_owner;
    std::shared_ptr<BTreeKVOps> btree_leaf_kv_ops_owner;
    BTreeKVOps* btree_kv_ops = nullptr;
    BTreeKVOps* btree_leaf_kv_ops = nullptr;
    hbtrie_func_readkey* readkey = nullptr;
    hbtrie_cmp_map* map = nullptr;
    BTreeCmpArgs cmp_args{};
    SmallBuffer<uint8_t, 16> last_map_chunk;
    /**
     * Scratch buffers for the full raw and reformed key of a document,
     * which are read when the trie only has the offset of a document with
     * the key prefix. They are allocated on first use and reused by the
     * following calls (a trie is only used by one thread at a time), and
     * not copied with the trie.
     */
    std::vector<uint8_t> doc_rawkey_scratch;
    std::vector<uint8_t> doc_key_scratch;

    /**
     * Return the scratch buffers for the raw and the reformed key of a
     * document (HBTRIE_MAX_KEYLEN bytes each), allocating them on first
     * use.
     */
    std::pair<uint8_t*, uint8_t*> get_doc_key_buffers();

    /**
     * Scratch buffer for a b-tree node (its meta data), and for the
     * reformed key of an operation, reused like the document key buffers.
     */
    std::vector<uint8_t> node_scratch;
    std::vector<uint8_t> key_scratch;

    /**
     * Return the scratch buffer for a b-tree node (btree_nodesize bytes),
     * allocating it on first use.
     */
    std::span<uint8_t> get_node_buffer();

    /**
     * Return the scratch buffer for the reformed key of an operation,
     * with room for at least size bytes.
     */
    uint8_t* get_key_buffer(size_t size);

    int get_nchunk_raw(size_t rawkeylen);
    int get_nchunk(void* key, int keylen);
    int reform_key_reverse(void* key, int keylen);
    void fetch_meta(int metasize, HBTrieMeta* hbmeta, void* buf);
    void store_meta(metasize_t* metasize_out,
                    chunkno_t chunkno,
                    HBMetaOpt opt,
                    void* prefix,
                    int prefixlen,
                    void* value,
                    void* buf);
    int find_diff_chunk(void* key1, void* key2, int start_chunk, int end_chunk);
    void set_msb(void* value);
    void clear_msb(void* value);
    int is_msb_set(void* value);
    void btree_cascaded_update(std::list<BtreeListItem>& btreelist,
                               void* key,
                               int free_opt);
    HBTrieResult find_impl(void* key,
                           int keylen,
                           void* valuebuf,
                           std::list<BtreeListItem>* btreelist,
                           uint8_t flag_arg);
    HBTrieResult remove_impl(std::span<const uint8_t> rawkey, uint8_t flag_arg);
    HBTrieResult extend_leaf_tree(std::list<BtreeListItem>& btreelist,
                                  BtreeListItem* btreeitem,
                                  void* pre_str,
                                  size_t pre_str_len);
    HBTrieResult insert_impl(std::span<const uint8_t> rawkey,
                             void* value,
                             void* oldvalue_out,
                             uint8_t flag_arg);

    friend struct HBTrieIterator;
};

struct HBTrieIteratorItem {
    BTreeIterator btree_it{};
    chunkno_t chunkno = 0;
    uint8_t leaf = 0;
};

struct HBTrieIterator {
    HBTrieIterator() = default;
    ~HBTrieIterator();
    HBTrieIterator(const HBTrieIterator&) = delete;
    HBTrieIterator& operator=(const HBTrieIterator&) = delete;

    /**
     * Initialize the iterator on a copy of the given trie.
     *
     * @param trie_arg the trie to iterate
     * @param initial_key the key to start at, or an empty span to start at
     *        the first key
     */
    HBTrieResult init(HBTrie* trie_arg,
                      std::span<const uint8_t> initial_key = {});
    /** Release the resources of the iterator. */
    HBTrieResult reset();
    /** Move the cursor to the end; prev() then returns the last key. */
    HBTrieResult last();
    /**
     * Move the cursor to the previous key and return it.
     *
     * @param key_buf receives the key; it must be large enough for the
     *        largest key in the trie (HBTRIE_MAX_KEYLEN for a key trie)
     * @param keylen_arg receives the length of the key in key_buf
     * @param value_buf receives the value; at least valuelen bytes
     * @return HBTRIE_RESULT_SUCCESS, or HBTRIE_RESULT_FAIL when there are
     *         no more keys
     */
    HBTrieResult prev(std::span<uint8_t> key_buf,
                      size_t* keylen_arg,
                      std::span<uint8_t> value_buf);
    /**
     * Move the cursor to the next key and return it.
     *
     * @param key_buf receives the key; it must be large enough for the
     *        largest key in the trie (HBTRIE_MAX_KEYLEN for a key trie)
     * @param keylen_arg receives the length of the key in key_buf
     * @param value_buf receives the value; at least valuelen bytes
     * @return HBTRIE_RESULT_SUCCESS, or HBTRIE_RESULT_FAIL when there are
     *         no more keys
     */
    HBTrieResult next(std::span<uint8_t> key_buf,
                      size_t* keylen_arg,
                      std::span<uint8_t> value_buf);
    /**
     * Move the cursor to the next key and return only its value.
     *
     * @param value_buf receives the value; at least valuelen bytes
     * @return HBTRIE_RESULT_SUCCESS, or HBTRIE_RESULT_FAIL when there are
     *         no more keys
     */
    HBTrieResult next_value_only(std::span<uint8_t> value_buf);

    HBTrie trie;
    static constexpr size_t inline_level_count = 6;
    std::array<HBTrieIteratorItem, inline_level_count> inline_levels{};
    std::deque<HBTrieIteratorItem> overflow_levels;
    size_t num_levels = 0;
    /** The current key (HBTRIE_MAX_KEYLEN bytes), null when not set. */
    PooledKeyBufferPtr curkey;
    size_t keylen = 0;
    uint8_t flags = 0;
#define HBTRIE_ITERATOR_REV    0x01
#define HBTRIE_ITERATOR_FAILED 0x02
#define HBTRIE_ITERATOR_MOVED  0x04

private:
    HBTrieIteratorItem& level_at(size_t level) {
        return level < inline_level_count
                       ? inline_levels[level]
                       : overflow_levels[level - inline_level_count];
    }

    HBTrieIteratorItem& push_level() {
        if (num_levels < inline_level_count) {
            return inline_levels[num_levels++];
        }
        overflow_levels.emplace_back();
        num_levels++;
        return overflow_levels.back();
    }

    void pop_level() {
        if (num_levels > inline_level_count) {
            overflow_levels.pop_back();
        }
        num_levels--;
    }

    void clear_levels() {
        overflow_levels.clear();
        num_levels = 0;
    }

    HBTrieResult prev_impl(size_t level,
                           void* key_buf,
                           size_t* keylen_arg,
                           void* value_buf,
                           uint8_t flag);
    HBTrieResult next_impl(size_t level,
                           void* key_buf,
                           size_t* keylen_arg,
                           void* value_buf,
                           uint8_t flag);
};

#define HBTRIE_ITR_IS_REV(iterator) \
    ((iterator)->flags & HBTRIE_ITERATOR_REV)
#define HBTRIE_ITR_IS_FWD(iterator) \
    (!((iterator)->flags & HBTRIE_ITERATOR_REV))
#define HBTRIE_ITR_SET_REV(iterator) \
    ((iterator)->flags |= HBTRIE_ITERATOR_REV)
#define HBTRIE_ITR_SET_FWD(iterator) \
    ((iterator)->flags &= ~HBTRIE_ITERATOR_REV)
#define HBTRIE_ITR_IS_FAILED(iterator) \
    ((iterator)->flags & HBTRIE_ITERATOR_FAILED)
#define HBTRIE_ITR_SET_FAILED(iterator) \
    ((iterator)->flags |= HBTRIE_ITERATOR_FAILED)
#define HBTRIE_ITR_CLR_FAILED(iterator) \
    ((iterator)->flags &= ~HBTRIE_ITERATOR_FAILED)
#define HBTRIE_ITR_IS_MOVED(iterator) \
    ((iterator)->flags & HBTRIE_ITERATOR_MOVED)
#define HBTRIE_ITR_SET_MOVED(iterator) \
    ((iterator)->flags |= HBTRIE_ITERATOR_MOVED)
