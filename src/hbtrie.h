/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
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

#ifndef _JSAHN_HBTRIE_H
#define _JSAHN_HBTRIE_H

#include <list>
#include <memory>
#include <vector>

#include "btree.h"
#include "common.h"

#define HBTRIE_MAX_KEYLEN (FDB_MAX_KEYLEN_INTERNAL+16)
#define HBTRIE_HEADROOM (256)

typedef size_t hbtrie_func_readkey(void *handle, uint64_t offset, void *buf);
typedef int hbtrie_cmp_func(void *key1, void *key2, void* aux);
// a function pointer to a routine that returns a function pointer
typedef fdb_custom_cmp_variable hbtrie_cmp_map(void* chunk, void* aux);

enum class hbtrie_result : uint8_t {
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
struct btree_blk_ops;
struct btreeblk_handle;
struct btree_kv_ops;
struct btreelist_item;
struct hbtrie_meta;

/** How the meta data of a b-tree node in the trie is stored. */
enum hbmeta_opt {
    HBMETA_NORMAL,
    HBMETA_LEAF,
};

struct hbtrie {
    hbtrie() = default;
    ~hbtrie() = default;
    hbtrie(const hbtrie& other)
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
    hbtrie& operator=(const hbtrie& other) {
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
              struct btreeblk_handle* btreeblk_handle_arg,
              struct btree_blk_ops* btree_blk_ops_arg,
              void* doc_handle_arg,
              hbtrie_func_readkey* readkey_arg);

    /** Release the resources set up by init(). */
    void reset();

    void set_flag(uint8_t flag_arg);
    void set_leaf_height_limit(uint8_t limit);
    void set_leaf_cmp(btree_cmp_func* cmp);
    void set_map_function(hbtrie_cmp_map* map_func);

    hbtrie_result find(void* rawkey, int rawkeylen, void* valuebuf);
    hbtrie_result find_offset(void* rawkey, int rawkeylen, void* valuebuf);
    hbtrie_result find_partial(void* rawkey, int rawkeylen, void* valuebuf);

    hbtrie_result remove(void* rawkey, int rawkeylen);
    hbtrie_result remove_partial(void* rawkey, int rawkeylen);
    hbtrie_result insert(void* rawkey,
                         int rawkeylen,
                         void* value,
                         void* oldvalue_out);
    hbtrie_result insert_partial(void* rawkey,
                                 int rawkeylen,
                                 void* value,
                                 void* oldvalue_out);

    /**
     * Convert a raw key into the chunked key format used in the trie.
     *
     * @return the length of the reformed key, or -1 on error
     */
    int reform_key(void* rawkey, int rawkeylen, void* outkey);

    uint8_t chunksize = 0;
    uint8_t valuelen = 0;
    uint8_t flag = 0;
    uint8_t leaf_height_limit = 0;
    uint32_t btree_nodesize = 0;
    bid_t root_bid = BLK_NOT_FOUND;
    struct btreeblk_handle* btreeblk_handle = nullptr;
    void* doc_handle = nullptr;
    void* aux = nullptr;

    struct btree_blk_ops* btree_blk_ops = nullptr;
    std::shared_ptr<struct btree_kv_ops> btree_kv_ops_owner;
    std::shared_ptr<struct btree_kv_ops> btree_leaf_kv_ops_owner;
    struct btree_kv_ops* btree_kv_ops = nullptr;
    struct btree_kv_ops* btree_leaf_kv_ops = nullptr;
    hbtrie_func_readkey* readkey = nullptr;
    hbtrie_cmp_map* map = nullptr;
    btree_cmp_args cmp_args{};
    std::vector<uint8_t> last_map_chunk;

private:
    int get_nchunk_raw(void* rawkey, int rawkeylen);
    int get_nchunk(void* key, int keylen);
    int reform_key_reverse(void* key, int keylen);
    void fetch_meta(int metasize, struct hbtrie_meta* hbmeta, void* buf);
    void store_meta(metasize_t* metasize_out,
                    chunkno_t chunkno,
                    hbmeta_opt opt,
                    void* prefix,
                    int prefixlen,
                    void* value,
                    void* buf);
    int find_diff_chunk(void* key1, void* key2, int start_chunk, int end_chunk);
    void set_msb(void* value);
    void clear_msb(void* value);
    int is_msb_set(void* value);
    void btree_cascaded_update(std::list<btreelist_item>& btreelist,
                               void* key,
                               int free_opt);
    hbtrie_result find_impl(void* key,
                            int keylen,
                            void* valuebuf,
                            std::list<btreelist_item>* btreelist,
                            uint8_t flag_arg);
    hbtrie_result remove_impl(void* rawkey, int rawkeylen, uint8_t flag_arg);
    hbtrie_result extend_leaf_tree(std::list<btreelist_item>& btreelist,
                                   struct btreelist_item* btreeitem,
                                   void* pre_str,
                                   size_t pre_str_len);
    hbtrie_result insert_impl(void* rawkey,
                              int rawkeylen,
                              void* value,
                              void* oldvalue_out,
                              uint8_t flag_arg);

    friend struct hbtrie_iterator;
};

struct btreeit_item {
    struct btree_iterator btree_it{};
    chunkno_t chunkno = 0;
    uint8_t leaf = 0;
};

struct hbtrie_iterator {
    hbtrie_iterator() = default;
    ~hbtrie_iterator();
    hbtrie_iterator(const hbtrie_iterator&) = delete;
    hbtrie_iterator& operator=(const hbtrie_iterator&) = delete;

    /**
     * Initialize the iterator on a copy of the given trie.
     *
     * @param trie_arg the trie to iterate
     * @param initial_key the key to start at, or nullptr for the first key
     * @param keylen_arg the length of initial_key
     */
    hbtrie_result init(struct hbtrie* trie_arg,
                       void* initial_key,
                       size_t keylen_arg);
    /** Release the resources of the iterator. */
    hbtrie_result reset();
    /** Move the cursor to the end; prev() then returns the last key. */
    hbtrie_result last();
    hbtrie_result prev(void* key_buf, size_t* keylen_arg, void* value_buf);
    hbtrie_result next(void* key_buf, size_t* keylen_arg, void* value_buf);
    hbtrie_result next_value_only(void* value_buf);

    struct hbtrie trie;
    std::list<btreeit_item> btreeit_list;
    std::vector<uint8_t> curkey;
    size_t keylen = 0;
    uint8_t flags = 0;
#define HBTRIE_ITERATOR_REV    0x01
#define HBTRIE_ITERATOR_FAILED 0x02
#define HBTRIE_ITERATOR_MOVED  0x04

private:
    hbtrie_result prev_impl(std::list<btreeit_item>::iterator item_it,
                            void* key_buf,
                            size_t* keylen_arg,
                            void* value_buf,
                            uint8_t flag);
    hbtrie_result next_impl(std::list<btreeit_item>::iterator item_it,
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

#endif
