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

#define HBTRIE_FLAG_COMPACT (0x01)
struct btree_blk_ops;
struct btreeblk_handle;
struct btree_kv_ops;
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
};

typedef uint16_t chunkno_t;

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

    struct hbtrie trie;
    std::list<btreeit_item> btreeit_list;
    std::vector<uint8_t> curkey;
    size_t keylen = 0;
    uint8_t flags = 0;
#define HBTRIE_ITERATOR_REV    0x01
#define HBTRIE_ITERATOR_FAILED 0x02
#define HBTRIE_ITERATOR_MOVED  0x04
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

int _hbtrie_reform_key(struct hbtrie *trie, void *rawkey, int rawkeylen, void *outkey);

void hbtrie_init(struct hbtrie* trie,
                 int chunksize,
                 int valuelen,
                 int btree_nodesize,
                 bid_t root_bid,
                 struct btreeblk_handle* btreeblk_handle,
                 struct btree_blk_ops* btree_blk_ops,
                 void* doc_handle,
                 hbtrie_func_readkey* readkey);
void hbtrie_free(struct hbtrie *trie);

void hbtrie_set_flag(struct hbtrie *trie, uint8_t flag);
void hbtrie_set_leaf_height_limit(struct hbtrie *trie, uint8_t limit);
void hbtrie_set_leaf_cmp(struct hbtrie *trie, btree_cmp_func *cmp);
void hbtrie_set_map_function(struct hbtrie *trie,
                             hbtrie_cmp_map *map_func);

hbtrie_result hbtrie_iterator_init(struct hbtrie *trie,
                                   struct hbtrie_iterator *it,
                                   void *initial_key,
                                   size_t keylen);
hbtrie_result hbtrie_iterator_free(struct hbtrie_iterator *it);
hbtrie_result hbtrie_last(struct hbtrie_iterator *it);
hbtrie_result hbtrie_prev(struct hbtrie_iterator *it,
                          void *key_buf,
                          size_t *keylen,
                          void *value_buf);
hbtrie_result hbtrie_next(struct hbtrie_iterator *it,
                          void *key_buf,
                          size_t *keylen,
                          void *value_buf);
hbtrie_result hbtrie_next_value_only(struct hbtrie_iterator *it,
                                 void *value_buf);

hbtrie_result hbtrie_find(struct hbtrie *trie,
                          void *rawkey,
                          int rawkeylen,
                          void *valuebuf);
hbtrie_result hbtrie_find_offset(struct hbtrie *trie,
                                 void *rawkey,
                                 int rawkeylen,
                                 void *valuebuf);
hbtrie_result hbtrie_find_partial(struct hbtrie *trie, void *rawkey,
                                  int rawkeylen, void *valuebuf);

hbtrie_result hbtrie_remove(struct hbtrie *trie, void *rawkey, int rawkeylen);
hbtrie_result hbtrie_remove_partial(struct hbtrie *trie,
                                    void *rawkey,
                                    int rawkeylen);
hbtrie_result hbtrie_insert(struct hbtrie *trie,
                            void *rawkey,
                            int rawkeylen,
                            void *value,
                            void *oldvalue_out);
hbtrie_result hbtrie_insert_partial(struct hbtrie *trie,
                                    void *rawkey, int rawkeylen,
                                    void *value, void *oldvalue_out);

#endif
