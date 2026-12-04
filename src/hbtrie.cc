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

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>

#include "btree.h"
#include "btree_fast_str_kv.h"
#include "btree_kv.h"
#include "hbtrie.h"
#include "internal_types.h"

#ifdef __DEBUG
#ifndef __DEBUG_HBTRIE
    #undef DBG
    #undef DBGCMD
    #define DBG(...)
    #define DBGCMD(...)
#endif
#endif

#define HBTRIE_EOK (0xF0)

#define CHUNK_FLAG (0x8000)
struct hbtrie_meta {
    chunkno_t chunkno;
    uint16_t prefix_len;
    void *value;
    void *prefix;
};

#define _l2c(trie, len) (( (len) + ((trie)->chunksize-1) ) / (trie)->chunksize)

// MUST return same value to '_get_nchunk(_hbtrie_reform_key(RAWKEY))'
inline int _get_nchunk_raw(struct hbtrie* trie, void* rawkey, int rawkeylen) {
    return _l2c(trie, rawkeylen) + 1;
}

inline int _get_nchunk(struct hbtrie* trie, void* key, int keylen) {
    return (keylen-1) / trie->chunksize + 1;
}

int _hbtrie_reform_key(struct hbtrie *trie, void *rawkey,
                       int rawkeylen, void *outkey)
{
    int outkeylen;
    int nchunk;
    int i;
    uint8_t rsize;
    size_t csize = trie->chunksize;

    nchunk = _get_nchunk_raw(trie, rawkey, rawkeylen);
    outkeylen = nchunk * csize;

    if (nchunk > 2) {
        // copy chunk[0] ~ chunk[nchunk-2]
        rsize = rawkeylen - ((nchunk - 2) * csize);
    } else {
        rsize = rawkeylen;
    }
    if (!rsize || rsize > trie->chunksize){
        fprintf(stderr, " _hbtrie_reform_key: rsize %u chunksize %u\n", rsize, trie->chunksize);
        return -1;
    }
    //fdb_assert(rsize && rsize <= trie->chunksize, rsize, trie);
    memcpy((uint8_t*)outkey, (uint8_t*)rawkey, rawkeylen);

    if (rsize < csize) {
        // zero-fill rest space
        i = nchunk - 2;
        memset((uint8_t*)outkey + (i*csize) + rsize, 0x0, 2*csize - rsize);
    } else {
        // zero-fill the last chunk
        i = nchunk - 1;
        memset((uint8_t*)outkey + i * csize, 0x0, csize);
    }

    // assign rsize at the end of the outkey
    *((uint8_t*)outkey + outkeylen - 1) = rsize;

    return outkeylen;
}

// this function only returns (raw) key length
static int _hbtrie_reform_key_reverse(struct hbtrie *trie,
                                      void *key,
                                      int keylen)
{
    uint8_t rsize;
    rsize = *((uint8_t*)key + keylen - 1);
    if (!rsize){
        fprintf(stderr, " _hbtrie_reform_key_reverse: rsize %u chunksize %u\n", rsize, trie->chunksize);
        return -1;
    }
    //fdb_assert(rsize, rsize, trie);

    if (rsize == trie->chunksize) {
        return keylen - trie->chunksize;
    } else {
        // rsize: 1 ~ chunksize-1
        return keylen - (trie->chunksize * 2) + rsize;
    }
}

#define _get_leaf_kv_ops btree_fast_str_kv_get_kb64_vb64
#define _get_leaf_key btree_fast_str_kv_get_key
#define _set_leaf_key btree_fast_str_kv_set_key
#define _set_leaf_inf_key btree_fast_str_kv_set_inf_key
#define _free_leaf_key btree_fast_str_kv_free_key

void hbtrie_init(struct hbtrie* trie,
                 int chunksize,
                 int valuelen,
                 int btree_nodesize,
                 bid_t root_bid,
                 struct btreeblk_handle* btreeblk_handle,
                 struct btree_blk_ops* btree_blk_ops,
                 void* doc_handle,
                 hbtrie_func_readkey* readkey) {
    struct btree_kv_ops *btree_kv_ops, *btree_leaf_kv_ops;

    trie->chunksize = chunksize;
    trie->valuelen = valuelen;
    trie->btree_nodesize = btree_nodesize;
    trie->btree_blk_ops = btree_blk_ops;
    trie->btreeblk_handle = btreeblk_handle;
    trie->doc_handle = doc_handle;
    trie->root_bid = root_bid;
    trie->flag = 0x0;
    trie->leaf_height_limit = 0;
    trie->cmp_args.chunksize = chunksize;
    trie->cmp_args.custom_cmp = nullptr;
    trie->aux = &trie->cmp_args;

    // assign key-value operations
    trie->btree_kv_ops_owner = std::make_shared<struct btree_kv_ops>();
    trie->btree_leaf_kv_ops_owner = std::make_shared<struct btree_kv_ops>();
    btree_kv_ops = trie->btree_kv_ops_owner.get();
    btree_leaf_kv_ops = trie->btree_leaf_kv_ops_owner.get();

    fdb_assert(valuelen == 8, valuelen, trie);
    fdb_assert((size_t)chunksize >= sizeof(void *), chunksize, trie);

    if (chunksize == 8 && valuelen == 8){
        btree_kv_ops = btree_kv_get_kb64_vb64(btree_kv_ops);
        btree_leaf_kv_ops = _get_leaf_kv_ops(btree_leaf_kv_ops);
    } else if (chunksize == 4 && valuelen == 8) {
        btree_kv_ops = btree_kv_get_kb32_vb64(btree_kv_ops);
        btree_leaf_kv_ops = _get_leaf_kv_ops(btree_leaf_kv_ops);
    } else {
        btree_kv_ops = btree_kv_get_kbn_vb64(btree_kv_ops);
        btree_leaf_kv_ops = _get_leaf_kv_ops(btree_leaf_kv_ops);
    }

    trie->btree_kv_ops = btree_kv_ops;
    trie->btree_leaf_kv_ops = btree_leaf_kv_ops;
    trie->readkey = readkey;
    trie->map = nullptr;
    trie->last_map_chunk.assign(chunksize, 0xff); // set 0xffff...
}

void hbtrie_free(struct hbtrie *trie)
{
    trie->btree_kv_ops_owner.reset();
    trie->btree_leaf_kv_ops_owner.reset();
    trie->btree_kv_ops = nullptr;
    trie->btree_leaf_kv_ops = nullptr;
    trie->last_map_chunk.clear();
}

void hbtrie_set_flag(struct hbtrie *trie, uint8_t flag)
{
    trie->flag = flag;
    if (trie->leaf_height_limit == 0) {
        trie->leaf_height_limit = 1;
    }
}

void hbtrie_set_leaf_height_limit(struct hbtrie *trie, uint8_t limit)
{
    trie->leaf_height_limit = limit;
}

void hbtrie_set_leaf_cmp(struct hbtrie *trie, btree_cmp_func *cmp)
{
    trie->btree_leaf_kv_ops->cmp = cmp;
}

void hbtrie_set_map_function(struct hbtrie *trie,
                             hbtrie_cmp_map *map_func)
{
    trie->map = map_func;
}

// IMPORTANT: hbmeta doesn't have own allocated memory space (pointers only)
static void _hbtrie_fetch_meta(struct hbtrie *trie, int metasize,
                               struct hbtrie_meta *hbmeta, void *buf)
{
    // read hbmeta from buf
    int offset = 0;
    uint32_t valuelen = 0;

    memcpy(&hbmeta->chunkno, buf, sizeof(hbmeta->chunkno));
    hbmeta->chunkno = _endian_decode(hbmeta->chunkno);
    offset += sizeof(hbmeta->chunkno);

    memcpy(&valuelen, (uint8_t*)buf+offset, sizeof(trie->valuelen));
    offset += sizeof(trie->valuelen);

    if (valuelen > 0) {
        hbmeta->value = (uint8_t*)buf + offset;
        offset += trie->valuelen;
    } else {
        hbmeta->value = nullptr;
    }

    if (metasize - offset > 0) {
        //memcpy(hbmeta->prefix, buf+offset, metasize - offset);
        hbmeta->prefix = (uint8_t*)buf + offset;
        hbmeta->prefix_len = metasize - offset;
    } else {
        hbmeta->prefix = nullptr;
        hbmeta->prefix_len = 0;
    }
}

typedef enum {
    HBMETA_NORMAL,
    HBMETA_LEAF,
} hbmeta_opt;
/* << raw hbtrie meta structure >>
 * [Total meta length]: 2 bytes
 * [Chunk number]:      2 bytes
 * [Value length]:      1 bytes
 * [Value (optional)]:  x bytes
 * [Prefix (optional)]: y bytes
 */
static void _hbtrie_store_meta(struct hbtrie *trie,
                               metasize_t *metasize_out,
                               chunkno_t chunkno,
                               hbmeta_opt opt,
                               void *prefix,
                               int prefixlen,
                               void *value,
                               void *buf)
{
    chunkno_t _chunkno;

    // write hbmeta to buf
    *metasize_out = 0;

    if (opt == HBMETA_LEAF) {
        chunkno |= CHUNK_FLAG;
    }

    _chunkno = _endian_encode(chunkno);
    memcpy(buf, &_chunkno, sizeof(chunkno));
    *metasize_out += sizeof(chunkno);

    if (value) {
        memcpy((uint8_t*)buf + *metasize_out,
               &trie->valuelen, sizeof(trie->valuelen));
        *metasize_out += sizeof(trie->valuelen);
        memcpy((uint8_t*)buf + *metasize_out,
               value, trie->valuelen);
        *metasize_out += trie->valuelen;
    } else {
        memset((uint8_t*)buf + *metasize_out, 0x0, sizeof(trie->valuelen));
        *metasize_out += sizeof(trie->valuelen);
    }

    if (prefixlen > 0) {
        memcpy((uint8_t*)buf + *metasize_out, prefix, prefixlen);
        *metasize_out += prefixlen;
    }
}

inline int _hbtrie_find_diff_chunk(struct hbtrie* trie,
                                   void* key1,
                                   void* key2,
                                   int start_chunk,
                                   int end_chunk) {
    int i;
    for (i=start_chunk; i < end_chunk; ++i) {
        if (memcmp((uint8_t*)key1 + trie->chunksize*i,
                   (uint8_t*)key2 + trie->chunksize*i,
                   trie->chunksize)) {
             return i;
        }
    }
    return i;
}

//3 ASSUMPTION: 'VALUE' should be based on same endian to hb+trie

// endian safe option is turned on, OR,
// the architecture is based on big endian
inline void _hbtrie_set_msb(struct hbtrie* trie, void* value) {
    *((uint8_t*)value) |= (uint8_t)0x80;
}
inline void _hbtrie_clear_msb(struct hbtrie* trie, void* value) {
    *((uint8_t*)value) &= ~((uint8_t)0x80);
}
inline int _hbtrie_is_msb_set(struct hbtrie* trie, void* value) {
    return *((uint8_t*)value) & ((uint8_t)0x80);
}

struct btreelist_item {
    struct btree btree{};
    chunkno_t chunkno = 0;
    bid_t child_rootbid = BLK_NOT_FOUND;
    uint8_t leaf = 0;
};

#define _is_leaf_btree(chunkno) ((chunkno) & CHUNK_FLAG)
#define _get_chunkno(chunkno) ((chunkno) & (~(CHUNK_FLAG)))

hbtrie_iterator::~hbtrie_iterator() {
    hbtrie_iterator_free(this);
}

hbtrie_result hbtrie_iterator_init(struct hbtrie *trie,
                                   struct hbtrie_iterator *it,
                                   void *initial_key,
                                   size_t keylen)
{
    it->trie = *trie;

    // MUST NOT affect the original trie due to sharing the same memory segment
    it->trie.last_map_chunk.assign(it->trie.chunksize, 0xff);

    it->curkey.resize(HBTRIE_MAX_KEYLEN);

    if (initial_key) {
        it->keylen = _hbtrie_reform_key(
                trie, initial_key, keylen, it->curkey.data());
        if ((int)it->keylen == -1){
            it->curkey.clear();
            return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
        }
        if (it->keylen >= HBTRIE_MAX_KEYLEN) {
            it->curkey.clear();
            DBG("Error: HBTrie iterator init fails because the init key length %d is "
                "greater than the max key length %d\n", it->keylen, HBTRIE_MAX_KEYLEN);
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }
        memset(it->curkey.data() + it->keylen, 0, trie->chunksize);
    }else{
        it->keylen = 0;
        memset(it->curkey.data(), 0, trie->chunksize);
    }
    it->btreeit_list.clear();
    it->flags = 0;

    return hbtrie_result::HBTRIE_RESULT_SUCCESS;
}

hbtrie_result hbtrie_iterator_free(struct hbtrie_iterator *it)
{
    for (auto& item : it->btreeit_list) {
        btree_iterator_free(&item.btree_it);
    }
    it->btreeit_list.clear();
    it->trie.last_map_chunk.clear();
    it->curkey.clear();
    return hbtrie_result::HBTRIE_RESULT_SUCCESS;
}

// move iterator's cursor to the end of the key range.
// hbtrie_prev() call after hbtrie_last() will return the last key.
hbtrie_result hbtrie_last(struct hbtrie_iterator* it) {
    hbtrie_iterator_free(it);

    // MUST NOT affect the original trie due to sharing the same memory segment
    it->trie.last_map_chunk.assign(it->trie.chunksize, 0xff);

    it->curkey.resize(HBTRIE_MAX_KEYLEN);
    // init with the infinite (0xff..) key without reforming
    memset(it->curkey.data(), 0xff, it->trie.chunksize);
    it->keylen = it->trie.chunksize;

    it->btreeit_list.clear();
    it->flags = 0;

    return hbtrie_result::HBTRIE_RESULT_SUCCESS;
}

// recursive function
#define HBTRIE_PREFIX_MATCH_ONLY (0x1)
#define HBTRIE_PARTIAL_MATCH (0x2)
static hbtrie_result _hbtrie_prev(struct hbtrie_iterator* it,
                                  std::list<btreeit_item>::iterator item_it,
                                  void* key_buf,
                                  size_t* keylen,
                                  void* value_buf,
                                  uint8_t flag) {
    struct hbtrie* trie = &it->trie;
    struct btree btree;
    hbtrie_result hr = hbtrie_result::HBTRIE_RESULT_FAIL;
    btree_result br;
    struct hbtrie_meta hbmeta;
    struct btree_meta bmeta;
    void *chunk;
    uint8_t *k = alca(uint8_t, trie->chunksize);
    uint8_t *v = alca(uint8_t, trie->valuelen);
    memset(k, 0, trie->chunksize);
    memset(k, 0, trie->valuelen);
    bid_t bid;
    uint64_t offset;

    if (item_it == it->btreeit_list.end()) {
        // this happens only when first call
        // create iterator for root b-tree
        if (it->trie.root_bid == BLK_NOT_FOUND)
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        // set current chunk (key for b-tree)
        chunk = it->curkey.data();
        // load b-tree
        btree_init_from_bid(
            &btree, trie->btreeblk_handle, trie->btree_blk_ops,
            trie->btree_kv_ops,
            trie->btree_nodesize, trie->root_bid);
        btree.aux = trie->aux;
        if (btree.ksize != trie->chunksize || btree.vsize != trie->valuelen) {
            if (((trie->chunksize << 4) | trie->valuelen) == btree.ksize) {
                // this is an old meta format
                return hbtrie_result::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return hbtrie_result::HBTRIE_RESULT_INDEX_CORRUPTED;
        }

        item_it = it->btreeit_list.emplace(it->btreeit_list.end());
        item_it->chunkno = 0;
        item_it->leaf = 0;

        br = btree_iterator_init(&btree, &item_it->btree_it, chunk);
        if (br == btree_result::BTREE_RESULT_FAIL) {
            it->btreeit_list.erase(item_it);
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }
    }

    auto* item = &(*item_it);
    auto next_it = std::next(item_it);
    if (next_it != it->btreeit_list.end()) {
        // if prev sub b-tree exists
        hr = _hbtrie_prev(it, next_it, key_buf, keylen, value_buf, flag);
        if (hr == hbtrie_result::HBTRIE_RESULT_SUCCESS ||
            hr == hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR)
            return hr;
        it->keylen = (item->chunkno+1) * trie->chunksize;
    }

    while (hr != hbtrie_result::HBTRIE_RESULT_SUCCESS) {
        // get key-value from current b-tree iterator
        memset(k, 0, trie->chunksize);
        br = btree_prev(&item->btree_it, k, v);
        if (item->leaf) {
            _free_leaf_key(k);
        } else {
            chunk = it->curkey.data() + item->chunkno * trie->chunksize;
            if (item->btree_it.btree.kv_ops->cmp(k, chunk,
                    item->btree_it.btree.aux) != 0) {
                // not exact match key .. the rest of string is not necessary anymore
                it->keylen = (item->chunkno+1) * trie->chunksize;
                HBTRIE_ITR_SET_MOVED(it);
            }
        }

        if (br == btree_result::BTREE_RESULT_FAIL) {
            // no more KV pair in the b-tree
            btree_iterator_free(&item->btree_it);
            it->btreeit_list.erase(item_it);
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }

        // check whether v points to doc or sub b-tree
        if (_hbtrie_is_msb_set(trie, v)) {
            // MSB is set -> sub b-tree

            // load sub b-tree and create new iterator for the b-tree
            _hbtrie_clear_msb(trie, v);
            bid = trie->btree_kv_ops->value2bid(v);
            bid = _endian_decode(bid);
            btree_init_from_bid(&btree, trie->btreeblk_handle,
                                trie->btree_blk_ops, trie->btree_kv_ops,
                                trie->btree_nodesize, bid);

            // get sub b-tree's chunk number
            bmeta.data = (void *)mempool_alloc(trie->btree_nodesize);
            bmeta.size = btree_read_meta(&btree, bmeta.data);
            _hbtrie_fetch_meta(trie, bmeta.size, &hbmeta, bmeta.data);

            btreeit_item item_new_val{};
            auto* item_new = &item_new_val;
            if (_is_leaf_btree(hbmeta.chunkno)) {
                fdb_custom_cmp_variable custom_cmp;

                if (trie->map) { // custom cmp functions exist
                    if (!memcmp(trie->last_map_chunk.data(),
                                it->curkey.data(),
                                trie->chunksize)) {
                        // same custom function was used in the last call ..
                        // do nothing
                    } else {
                        // get cmp function corresponding to the key
                        custom_cmp = trie->map(it->curkey.data(), (void*)trie);
                        if (custom_cmp) {
                            memcpy(trie->last_map_chunk.data(),
                                   it->curkey.data(),
                                   trie->chunksize);
                            // set aux for _fdb_custom_cmp_wrap()
                            trie->cmp_args.custom_cmp = custom_cmp;
                            trie->aux = &trie->cmp_args;
                        }
                    }
                }

                btree.kv_ops = trie->btree_leaf_kv_ops;
                item_new->leaf = 1;
            } else {
                item_new->leaf = 0;
            }
            btree.aux = trie->aux;
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            item_new->chunkno = hbmeta.chunkno;

            // Note: if user's key is exactly aligned to chunk size, then the
            //       dummy chunk will be a zero-filled value, and it is used
            //       as a key in the next level of B+tree. Hence, there will be
            //       no problem to assign the dummy chunk to the 'chunk' variable.
            if ( (unsigned)((item_new->chunkno+1) * trie->chunksize) <=
                 it->keylen) {
                // happen only once for the first call (for each level of b-trees)
                chunk = it->curkey.data() + item_new->chunkno * trie->chunksize;
                if (item->chunkno+1 < item_new->chunkno) {
                    // skipped prefix exists
                    // Note: all skipped chunks should be compared using the default
                    //       cmp function
                    int i, offset_meta = 0, offset_key = 0, chunkcmp = 0;
                    for (i=item->chunkno+1; i<item_new->chunkno; ++i) {
                        offset_meta = trie->chunksize * (i - (item->chunkno+1));
                        offset_key = trie->chunksize * i;
                        chunkcmp = trie->btree_kv_ops->cmp(
                                it->curkey.data() + offset_key,
                                (uint8_t*)hbmeta.prefix + offset_meta,
                                trie->aux);
                        if (chunkcmp < 0) {
                            // start_key's prefix is smaller than the skipped prefix
                            // we have to go back to parent B+tree and pick prev entry
                            mempool_free(bmeta.data);
                            it->keylen = offset_key;
                            hr = hbtrie_result::HBTRIE_RESULT_FAIL;
                            HBTRIE_ITR_SET_MOVED(it);
                            break;
                        } else if (chunkcmp > 0 && trie->chunksize > 0) {
                            // start_key's prefix is gerater than the skipped prefix
                            // set largest key for next B+tree
                            chunk = alca(uint8_t, trie->chunksize);
                            memset(chunk, 0xff, trie->chunksize);
                            break;
                        }
                    }
                    if (chunkcmp < 0) {
                        // go back to parent B+tree
                        continue;
                    }
                }

            } else {
                // chunk number of the b-tree is shorter than current iterator's key
                if (!HBTRIE_ITR_IS_MOVED(it)) {
                    // The first prev call right after iterator init call.
                    // This means that the init key is smaller than
                    // the smallest key of the current tree, and larger than
                    // the largest key of the previous tree.
                    // So we have to go back to the parent tree, and
                    // return the largest key of the previous tree.
                    mempool_free(bmeta.data);
                    it->keylen = (item->chunkno+1) * trie->chunksize;
                    HBTRIE_ITR_SET_MOVED(it);
                    continue;
                }
                // set largest key
                chunk = alca(uint8_t, trie->chunksize);
                memset(chunk, 0xff, trie->chunksize);
            }

            auto item_new_it = it->btreeit_list.emplace(it->btreeit_list.end(),
                                                        item_new_val);
            item_new = &(*item_new_it);

            if (item_new->leaf && chunk && trie->chunksize > 0) {
                uint8_t *k_temp = alca(uint8_t, trie->chunksize);
                size_t _leaf_keylen, _leaf_keylen_raw = 0;

                _leaf_keylen = it->keylen - (item_new->chunkno * trie->chunksize);
                if (_leaf_keylen) {
                    _leaf_keylen_raw = _hbtrie_reform_key_reverse(
                                           trie, chunk, _leaf_keylen);
                    if ((int)_leaf_keylen_raw == -1) {
                        it->btreeit_list.erase(item_new_it);
                        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }
                    _set_leaf_key(k_temp, chunk, _leaf_keylen_raw);
                    if (_leaf_keylen_raw) {
                        btree_iterator_init(&btree, &item_new->btree_it, k_temp);
                    } else {
                        btree_iterator_init(
                                &btree, &item_new->btree_it, nullptr);
                    }
                } else {
                    // set initial key as the largest key
                    // for reverse scan from the end of the B+tree
                    _set_leaf_inf_key(k_temp);
                    btree_iterator_init(&btree, &item_new->btree_it, k_temp);
                }
                _free_leaf_key(k_temp);
            } else {
                btree_iterator_init(&btree, &item_new->btree_it, chunk);
            }

            if (hbmeta.value && chunk == nullptr) {
                // NULL key exists .. the smallest key in this tree .. return first
                offset = trie->btree_kv_ops->value2bid(hbmeta.value);
                if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                    *keylen = trie->readkey(trie->doc_handle, offset, key_buf);
                    it->keylen = _hbtrie_reform_key(
                            trie, key_buf, *keylen, it->curkey.data());
                    if ((int)it->keylen == -1){
                        mempool_free(bmeta.data);
                        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }
                }
                memcpy(value_buf, &offset, trie->valuelen);
                hr = hbtrie_result::HBTRIE_RESULT_SUCCESS;
            } else {
                hr = _hbtrie_prev(
                        it, item_new_it, key_buf, keylen, value_buf, flag);
                if (hr == hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                    mempool_free(bmeta.data);
                    return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
            }
            mempool_free(bmeta.data);
            if (hr == hbtrie_result::HBTRIE_RESULT_SUCCESS)
                return hr;

            // fail searching .. get back to parent tree
            // (this happens when the initial key is smaller than
            // the smallest key in the current tree (ITEM_NEW) ..
            // so return back to ITEM and retrieve next child)
            it->keylen = (item->chunkno+1) * trie->chunksize;
            HBTRIE_ITR_SET_MOVED(it);

        } else {
            // MSB is not set -> doc
            // read entire key and return the doc offset
            offset = trie->btree_kv_ops->value2bid(v);
            if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                *keylen = trie->readkey(trie->doc_handle, offset, key_buf);
                it->keylen = _hbtrie_reform_key(
                        trie, key_buf, *keylen, it->curkey.data());
                if ((int)it->keylen == -1){
                    return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
            }
            memcpy(value_buf, &offset, trie->valuelen);

            return hbtrie_result::HBTRIE_RESULT_SUCCESS;
        }
    }
    return hbtrie_result::HBTRIE_RESULT_FAIL;
}

hbtrie_result hbtrie_prev(struct hbtrie_iterator *it,
                          void *key_buf,
                          size_t *keylen,
                          void *value_buf)
{
    hbtrie_result hr;

    if (HBTRIE_ITR_IS_REV(it) && HBTRIE_ITR_IS_FAILED(it)) {
        return hbtrie_result::HBTRIE_RESULT_FAIL;
    }

    hr = _hbtrie_prev(
            it, it->btreeit_list.begin(), key_buf, keylen, value_buf, 0x0);
    HBTRIE_ITR_SET_REV(it);
    if (hr == hbtrie_result::HBTRIE_RESULT_SUCCESS) {
        HBTRIE_ITR_CLR_FAILED(it);
        HBTRIE_ITR_SET_MOVED(it);
    } else {
        HBTRIE_ITR_SET_FAILED(it);
    }
    return hr;
}

// recursive function
static hbtrie_result _hbtrie_next(struct hbtrie_iterator* it,
                                  std::list<btreeit_item>::iterator item_it,
                                  void* key_buf,
                                  size_t* keylen,
                                  void* value_buf,
                                  uint8_t flag) {
    struct hbtrie* trie = &it->trie;
    struct btree btree;
    hbtrie_result hr = hbtrie_result::HBTRIE_RESULT_FAIL;
    btree_result br;
    struct hbtrie_meta hbmeta;
    struct btree_meta bmeta;
    void *chunk;
    uint8_t *k = alca(uint8_t, trie->chunksize);
    uint8_t *v = alca(uint8_t, trie->valuelen);
    bid_t bid;
    uint64_t offset;

    if (item_it == it->btreeit_list.end()) {
        // this happens only when first call
        // create iterator for root b-tree
        if (it->trie.root_bid == BLK_NOT_FOUND)
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        // set current chunk (key for b-tree)
        chunk = it->curkey.data();
        // load b-tree
        btree_init_from_bid(
            &btree, trie->btreeblk_handle, trie->btree_blk_ops, trie->btree_kv_ops,
            trie->btree_nodesize, trie->root_bid);
        btree.aux = trie->aux;
        if (btree.ksize != trie->chunksize || btree.vsize != trie->valuelen) {
            if (((trie->chunksize << 4) | trie->valuelen) == btree.ksize) {
                // this is an old meta format
                return hbtrie_result::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return hbtrie_result::HBTRIE_RESULT_INDEX_CORRUPTED;
        }

        item_it = it->btreeit_list.emplace(it->btreeit_list.end());
        item_it->chunkno = 0;
        item_it->leaf = 0;

        br = btree_iterator_init(&btree, &item_it->btree_it, chunk);
        if (br == btree_result::BTREE_RESULT_FAIL) {
            it->btreeit_list.erase(item_it);
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }
    }

    auto* item = &(*item_it);
    auto next_it = std::next(item_it);
    if (next_it != it->btreeit_list.end()) {
        // if next sub b-tree exists
        hr = _hbtrie_next(it, next_it, key_buf, keylen, value_buf, flag);
        if (hr == hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
        }
        if (hr != hbtrie_result::HBTRIE_RESULT_SUCCESS) {
            it->keylen = (item->chunkno+1) * trie->chunksize;
        }
    }

    while (hr != hbtrie_result::HBTRIE_RESULT_SUCCESS) {
        // get key-value from current b-tree iterator
        memset(k, 0, trie->chunksize);
        br = btree_next(&item->btree_it, k, v);
        if (item->leaf) {
            _free_leaf_key(k);
        } else {
            chunk = it->curkey.data() + item->chunkno * trie->chunksize;
            if (item->btree_it.btree.kv_ops->cmp(k, chunk,
                    item->btree_it.btree.aux) != 0) {
                // not exact match key .. the rest of string is not necessary anymore
                it->keylen = (item->chunkno+1) * trie->chunksize;
                HBTRIE_ITR_SET_MOVED(it);
            }
        }

        if (br == btree_result::BTREE_RESULT_FAIL) {
            // no more KV pair in the b-tree
            btree_iterator_free(&item->btree_it);
            it->btreeit_list.erase(item_it);
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }

        if (flag & HBTRIE_PARTIAL_MATCH) {
            // in partial match mode, we don't read actual doc key,
            // and just store & return indexed part of key.
            memcpy(it->curkey.data() + item->chunkno * trie->chunksize,
                   k,
                   trie->chunksize);
        }

        // check whether v points to doc or sub b-tree
        if (_hbtrie_is_msb_set(trie, v)) {
            // MSB is set -> sub b-tree

            // load sub b-tree and create new iterator for the b-tree
            _hbtrie_clear_msb(trie, v);
            bid = trie->btree_kv_ops->value2bid(v);
            bid = _endian_decode(bid);
            btree_init_from_bid(&btree, trie->btreeblk_handle,
                                trie->btree_blk_ops, trie->btree_kv_ops,
                                trie->btree_nodesize, bid);

            // get sub b-tree's chunk number
            bmeta.data = (void *)mempool_alloc(trie->btree_nodesize);
            bmeta.size = btree_read_meta(&btree, bmeta.data);
            _hbtrie_fetch_meta(trie, bmeta.size, &hbmeta, bmeta.data);

            btreeit_item item_new_val{};
            auto* item_new = &item_new_val;
            if (_is_leaf_btree(hbmeta.chunkno)) {
                fdb_custom_cmp_variable custom_cmp;

                if (trie->map) { // custom cmp functions exist
                    if (!memcmp(trie->last_map_chunk.data(),
                                it->curkey.data(),
                                trie->chunksize)) {
                        // same custom function was used in the last call ..
                        // do nothing
                    } else {
                        // get cmp function corresponding to the key
                        custom_cmp = trie->map(it->curkey.data(), (void*)trie);
                        if (custom_cmp) {
                            memcpy(trie->last_map_chunk.data(),
                                   it->curkey.data(),
                                   trie->chunksize);
                            // set aux for _fdb_custom_cmp_wrap()
                            trie->cmp_args.custom_cmp = custom_cmp;
                            trie->aux = &trie->cmp_args;
                        }
                    }
                }

                btree.kv_ops = trie->btree_leaf_kv_ops;
                item_new->leaf = 1;
            } else {
                item_new->leaf = 0;
            }
            btree.aux = trie->aux;
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            item_new->chunkno = hbmeta.chunkno;

            // Note: if user's key is exactly aligned to chunk size, then the
            //       dummy chunk will be a zero-filled value, and it is used
            //       as a key in the next level of B+tree. Hence, there will be
            //       no problem to assign the dummy chunk to the 'chunk' variable.
            if ( (unsigned)((item_new->chunkno+1) * trie->chunksize)
                 <= it->keylen) {
                // happen only once for the first call (for each level of b-trees)
                chunk = it->curkey.data() + item_new->chunkno * trie->chunksize;
                if (item->chunkno+1 < item_new->chunkno) {
                    // skipped prefix exists
                    // Note: all skipped chunks should be compared using the default
                    //       cmp function
                    int i, offset_meta = 0, offset_key = 0, chunkcmp = 0;
                    for (i=item->chunkno+1; i<item_new->chunkno; ++i) {
                        offset_meta = trie->chunksize * (i - (item->chunkno+1));
                        offset_key = trie->chunksize * i;
                        chunkcmp = trie->btree_kv_ops->cmp(
                                it->curkey.data() + offset_key,
                                (uint8_t*)hbmeta.prefix + offset_meta,
                                trie->aux);
                        if (chunkcmp < 0) {
                            // start_key's prefix is smaller than the skipped prefix
                            // set smallest key for next B+tree
                            it->keylen = offset_key;
                            chunk = nullptr;
                            break;
                        } else if (chunkcmp > 0) {
                            // start_key's prefix is gerater than the skipped prefix
                            // we have to go back to parent B+tree and pick next entry
                            mempool_free(bmeta.data);
                            it->keylen = offset_key;
                            hr = hbtrie_result::HBTRIE_RESULT_FAIL;
                            HBTRIE_ITR_SET_MOVED(it);
                            break;
                        }
                    }
                    if (chunkcmp > 0) {
                        // go back to parent B+tree
                        continue;
                    }
                }
            } else {
                // chunk number of the b-tree is longer than current iterator's key
                // set smallest key
                chunk = nullptr;
            }

            auto item_new_it = it->btreeit_list.emplace(it->btreeit_list.end(),
                                                        item_new_val);
            item_new = &(*item_new_it);

            if (item_new->leaf && chunk && trie->chunksize > 0) {
                uint8_t *k_temp = alca(uint8_t, trie->chunksize);
                memset(k_temp, 0, trie->chunksize * sizeof(uint8_t));
                size_t _leaf_keylen, _leaf_keylen_raw = 0;

                _leaf_keylen = it->keylen - (item_new->chunkno * trie->chunksize);
                if (_leaf_keylen > 0) {
                    _leaf_keylen_raw = _hbtrie_reform_key_reverse(
                                           trie, chunk, _leaf_keylen);
                }
                if ((int)_leaf_keylen_raw == -1) {
                    it->btreeit_list.erase(item_new_it);
                    return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
                if (_leaf_keylen_raw) {
                    _set_leaf_key(k_temp, chunk, _leaf_keylen_raw);
                    btree_iterator_init(&btree, &item_new->btree_it, k_temp);
                    _free_leaf_key(k_temp);
                } else {
                    btree_iterator_init(&btree, &item_new->btree_it, nullptr);
                }
            } else {
                bool null_btree_init_key = false;
                if (!HBTRIE_ITR_IS_MOVED(it) && chunk && trie->chunksize > 0 &&
                    ((uint64_t)item_new->chunkno+1) * trie->chunksize == it->keylen) {
                    // Next chunk is the last chunk of the current iterator key
                    // (happens only on iterator_init(), it internally calls next()).
                    uint8_t *k_temp = alca(uint8_t, trie->chunksize);
                    memset(k_temp, 0x0, trie->chunksize);
                    k_temp[trie->chunksize - 1] = trie->chunksize;
                    if (!memcmp(k_temp, chunk, trie->chunksize)) {
                        // Extra chunk is same to the specific pattern
                        // ([0x0] [0x0] ... [trie->chunksize])
                        // which means that given iterator key is exactly aligned
                        // to chunk size and shorter than the position of the
                        // next chunk.
                        // To guarantee lexicographical order between
                        // NULL and zero-filled key (NULL < 0x0000...),
                        // we should init btree iterator with NULL key.
                        null_btree_init_key = true;
                    }
                }
                if (null_btree_init_key) {
                    btree_iterator_init(&btree, &item_new->btree_it, nullptr);
                } else {
                    btree_iterator_init(&btree, &item_new->btree_it, chunk);
                }
            }

            if (hbmeta.value && chunk == nullptr) {
                // NULL key exists .. the smallest key in this tree .. return first
                offset = trie->btree_kv_ops->value2bid(hbmeta.value);
                if (flag & HBTRIE_PARTIAL_MATCH) {
                    // return indexed key part only
                    *keylen = (item->chunkno+1) * trie->chunksize;
                    memcpy(key_buf, it->curkey.data(), *keylen);
                } else if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                    // read entire key from doc's meta
                    *keylen = trie->readkey(trie->doc_handle, offset, key_buf);
                    it->keylen = _hbtrie_reform_key(
                            trie, key_buf, *keylen, it->curkey.data());
                    if ((int)it->keylen == -1){
                        mempool_free(bmeta.data);
                        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }
                }
                memcpy(value_buf, &offset, trie->valuelen);
                hr = hbtrie_result::HBTRIE_RESULT_SUCCESS;
            } else {
                hr = _hbtrie_next(
                        it, item_new_it, key_buf, keylen, value_buf, flag);
            }
            mempool_free(bmeta.data);
            if (hr == hbtrie_result::HBTRIE_RESULT_SUCCESS) {
                return hr;
            }

            // fail searching .. get back to parent tree
            // (this happens when the initial key is greater than
            // the largest key in the current tree (ITEM_NEW) ..
            // so return back to ITEM and retrieve next child)
            it->keylen = (item->chunkno+1) * trie->chunksize;

        } else {
            // MSB is not set -> doc
            // read entire key and return the doc offset
            offset = trie->btree_kv_ops->value2bid(v);
            if (flag & HBTRIE_PARTIAL_MATCH) {
                // return indexed key part only
                *keylen = (item->chunkno+1) * trie->chunksize;
                memcpy(key_buf, it->curkey.data(), *keylen);
            } else if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                // read entire key from doc's meta
                *keylen = trie->readkey(trie->doc_handle, offset, key_buf);
                it->keylen = _hbtrie_reform_key(
                        trie, key_buf, *keylen, it->curkey.data());
                if ((int)it->keylen == -1){
                    return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
            }
            memcpy(value_buf, &offset, trie->valuelen);

            return hbtrie_result::HBTRIE_RESULT_SUCCESS;
        }
    }

    return hr;
}

hbtrie_result hbtrie_next(struct hbtrie_iterator *it,
                          void *key_buf,
                          size_t *keylen,
                          void *value_buf)
{
    hbtrie_result hr;

    if (HBTRIE_ITR_IS_FWD(it) && HBTRIE_ITR_IS_FAILED(it)) {
        return hbtrie_result::HBTRIE_RESULT_FAIL;
    }

    hr = _hbtrie_next(
            it, it->btreeit_list.begin(), key_buf, keylen, value_buf, 0x0);
    HBTRIE_ITR_SET_FWD(it);
    if (hr == hbtrie_result::HBTRIE_RESULT_SUCCESS) {
        HBTRIE_ITR_CLR_FAILED(it);
        HBTRIE_ITR_SET_MOVED(it);
    } else {
        HBTRIE_ITR_SET_FAILED(it);
    }
    return hr;
}

hbtrie_result hbtrie_next_value_only(struct hbtrie_iterator *it,
                                     void *value_buf)
{
    hbtrie_result hr;

    if (it->curkey.empty())
        return hbtrie_result::HBTRIE_RESULT_FAIL;

    hr = _hbtrie_next(it,
                      it->btreeit_list.begin(),
                      nullptr,
                      0,
                      value_buf,
                      HBTRIE_PREFIX_MATCH_ONLY);
    if (hr != hbtrie_result::HBTRIE_RESULT_SUCCESS) {
        // this iterator reaches the end of hb-trie
        it->curkey.clear();
    }
    return hr;
}

static void _hbtrie_btree_cascaded_update(struct hbtrie* trie,
                                          std::list<btreelist_item>& btreelist,
                                          void* key,
                                          int free_opt) {
    bid_t bid_new, _bid;

    fdb_assert(!btreelist.empty(), trie, btreelist.size());

    //3 cascaded update of each b-tree from leaf to root
    auto child_it = btreelist.rbegin();
    auto parent_it = std::next(child_it);

    while (parent_it != btreelist.rend()) {
        if (parent_it->child_rootbid != child_it->btree.root_bid) {
            // root node of child sub-tree has been moved to another block
            // update parent sub-tree
            bid_new = child_it->btree.root_bid;
            _bid = _endian_encode(bid_new);
            _hbtrie_set_msb(trie, (void*)&_bid);
            btree_insert(&parent_it->btree,
                         (uint8_t*)key + parent_it->chunkno * trie->chunksize,
                         (void*)&_bid);
        }
        child_it = parent_it;
        ++parent_it;
    }

    // update trie root bid
    trie->root_bid = btreelist.front().btree.root_bid;

    if (free_opt) {
        btreelist.clear();
    }
}

static hbtrie_result _hbtrie_find(struct hbtrie* trie,
                                  void* key,
                                  int keylen,
                                  void* valuebuf,
                                  std::list<btreelist_item>* btreelist,
                                  uint8_t flag) {
    int nchunk;
    int rawkeylen;
    int prevchunkno, curchunkno, cpt_node = 0;
    struct btree* btree = nullptr;
    struct btree btree_static;
    btree_result r;
    struct hbtrie_meta hbmeta;
    struct btree_meta meta;
    struct btreelist_item* btreeitem = nullptr;
    uint8_t *k = alca(uint8_t, trie->chunksize);
    uint8_t *buf = alca(uint8_t, trie->btree_nodesize);
    uint8_t *btree_value = alca(uint8_t, trie->valuelen);
    void* chunk = nullptr;
    fdb_custom_cmp_variable custom_cmp;
    bid_t bid_new;
    nchunk = _get_nchunk(trie, key, keylen);

    meta.data = buf;
    curchunkno = 0;

    if (trie->map) { // custom cmp functions exist
        if (!memcmp(trie->last_map_chunk.data(), key, trie->chunksize)) {
            // same custom function was used in the last call .. do nothing
        } else {
            // get cmp function corresponding to the key
            custom_cmp = trie->map(key, (void*)trie);
            if (custom_cmp) { // custom cmp function matches .. turn on leaf
                              // b+tree mode
                memcpy(trie->last_map_chunk.data(), key, trie->chunksize);
                // set aux for _fdb_custom_cmp_wrap()
                trie->cmp_args.custom_cmp = custom_cmp;
                trie->aux = &trie->cmp_args;
            }
        }
    }

    if (btreelist) {
        btreelist->clear();
        btreeitem = &btreelist->emplace_back();
        btree = &btreeitem->btree;
    } else {
        btree = &btree_static;
    }

    if (trie->root_bid == BLK_NOT_FOUND) {
        // retrieval fail
        return hbtrie_result::HBTRIE_RESULT_FAIL;
    } else {
        // read from root_bid
        r = btree_init_from_bid(btree, trie->btreeblk_handle, trie->btree_blk_ops,
                                trie->btree_kv_ops, trie->btree_nodesize,
                                trie->root_bid);
        if (r != btree_result::BTREE_RESULT_SUCCESS) {
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }
        btree->aux = trie->aux;
        if (btree->ksize != trie->chunksize || btree->vsize != trie->valuelen) {
            if (((trie->chunksize << 4) | trie->valuelen) == btree->ksize) {
                // this is an old meta format
                return hbtrie_result::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return hbtrie_result::HBTRIE_RESULT_INDEX_CORRUPTED;
        }
    }

    while (curchunkno < nchunk) {
        // get current chunk number
        meta.size = btree_read_meta(btree, meta.data);
        _hbtrie_fetch_meta(trie, meta.size, &hbmeta, meta.data);
        prevchunkno = curchunkno;
        if (_is_leaf_btree(hbmeta.chunkno)) {
            cpt_node = 1;
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            btree->kv_ops = trie->btree_leaf_kv_ops;
        }
        curchunkno = hbmeta.chunkno;

        if (btreelist) {
            btreeitem->chunkno = curchunkno;
            btreeitem->leaf = cpt_node;
        }

        //3 check whether there are skipped prefixes.
        if (curchunkno - prevchunkno > 1) {
            fdb_assert(hbmeta.prefix != nullptr, hbmeta.prefix, trie);
            // prefix comparison (find the first different chunk)
            int diffchunkno = _hbtrie_find_diff_chunk(
                trie, hbmeta.prefix,
                (uint8_t*)key + trie->chunksize * (prevchunkno+1),
                0, curchunkno - (prevchunkno+1));
            if (diffchunkno < curchunkno - (prevchunkno+1)) {
                // prefix does not match -> retrieval fail
                return hbtrie_result::HBTRIE_RESULT_FAIL;
            }
        }

        //3 search b-tree using current chunk (or postfix)
        rawkeylen = _hbtrie_reform_key_reverse(trie, key, keylen);
        if ((int)rawkeylen == -1)
            return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;

        if ((cpt_node && rawkeylen == curchunkno * trie->chunksize) ||
            (!cpt_node && nchunk == curchunkno)) {
            // KEY is exactly same as tree's prefix .. return value in metasection
            if (hbmeta.value && trie->valuelen > 0) {
                memcpy(valuebuf, hbmeta.value, trie->valuelen);
            }
            return hbtrie_result::HBTRIE_RESULT_SUCCESS;
        } else {
            chunk = (uint8_t*)key + curchunkno*trie->chunksize;
            if (cpt_node) {
                // leaf b-tree
                size_t rawchunklen =
                    _hbtrie_reform_key_reverse(trie, chunk,
                    (nchunk-curchunkno)*trie->chunksize);
                if ((int)rawchunklen == -1)
                    return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;

                _set_leaf_key(k, chunk, rawchunklen);
                r = btree_find(btree, k, btree_value);
                _free_leaf_key(k);
            } else {
                r = btree_find(btree, chunk, btree_value);
            }
        }

        if (r == btree_result::BTREE_RESULT_FAIL) {
            // retrieval fail
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        } else {
            // same chunk exists
            if (flag & HBTRIE_PARTIAL_MATCH &&
                curchunkno + 1 == nchunk - 1) {
                // partial match mode & the last meaningful chunk
                // return btree value
                memcpy(valuebuf, btree_value, trie->valuelen);
                return hbtrie_result::HBTRIE_RESULT_SUCCESS;
            }

            // check whether the value points to sub-tree or document
            // check MSB
            if (_hbtrie_is_msb_set(trie, btree_value)) {
                // this is BID of b-tree node (by clearing MSB)
                _hbtrie_clear_msb(trie, btree_value);
                bid_new = trie->btree_kv_ops->value2bid(btree_value);
                bid_new = _endian_decode(bid_new);

                if (btreelist) {
                    btreeitem->child_rootbid = bid_new;
                    btreeitem = &btreelist->emplace_back();
                    btree = &btreeitem->btree;
                }

                // fetch sub-tree
                r = btree_init_from_bid(btree, trie->btreeblk_handle, trie->btree_blk_ops,
                                        trie->btree_kv_ops, trie->btree_nodesize, bid_new);
                if (r != btree_result::BTREE_RESULT_SUCCESS) {
                    return hbtrie_result::HBTRIE_RESULT_FAIL;
                }
                btree->aux = trie->aux;
            } else {
                // this is offset of document (as it is), read entire key

                std::vector<uint8_t> docrawkey_buf(HBTRIE_MAX_KEYLEN);
                std::vector<uint8_t> dockey_buf(HBTRIE_MAX_KEYLEN);
                uint8_t* docrawkey = docrawkey_buf.data();
                uint8_t* dockey = dockey_buf.data();
                uint32_t docrawkeylen, dockeylen;
                uint64_t offset;
                int docnchunk, diffchunkno;

                hbtrie_result result = hbtrie_result::HBTRIE_RESULT_SUCCESS;

                // get offset value from btree_value
                offset = trie->btree_kv_ops->value2bid(btree_value);
                if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                    // read entire key
                    docrawkeylen = trie->readkey(trie->doc_handle, offset, docrawkey);
                    dockeylen = _hbtrie_reform_key(trie, docrawkey, docrawkeylen, dockey);
                    if ((int)dockeylen == -1){
                        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }

                    // find first different chunk
                    docnchunk = _get_nchunk(trie, dockey, dockeylen);

                    if (docnchunk == nchunk) {
                        diffchunkno = _hbtrie_find_diff_chunk(trie, key,
                                            dockey, curchunkno, nchunk);
                        if (diffchunkno == nchunk) {
                            // success
                            memcpy(valuebuf, btree_value, trie->valuelen);
                        } else {
                            result = hbtrie_result::HBTRIE_RESULT_FAIL;
                        }
                    } else {
                        result = hbtrie_result::HBTRIE_RESULT_FAIL;
                    }
                } else {
                    // just return value
                    memcpy(valuebuf, btree_value, trie->valuelen);
                }

                return result;
            }
        }
    }

    return hbtrie_result::HBTRIE_RESULT_FAIL;
}

hbtrie_result hbtrie_find(struct hbtrie *trie, void *rawkey,
                          int rawkeylen, void *valuebuf)
{
    int nchunk = _get_nchunk_raw(trie, rawkey, rawkeylen);
    uint8_t *key = alca(uint8_t, nchunk * trie->chunksize);
    int keylen;

    keylen = _hbtrie_reform_key(trie, rawkey, rawkeylen, key);
    if (keylen == -1){
        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    return _hbtrie_find(trie, key, keylen, valuebuf, nullptr, 0x0);
}

hbtrie_result hbtrie_find_offset(struct hbtrie *trie, void *rawkey,
                                 int rawkeylen, void *valuebuf)
{
    int nchunk = _get_nchunk_raw(trie, rawkey, rawkeylen);
    uint8_t *key = alca(uint8_t, nchunk * trie->chunksize);
    int keylen;

    keylen = _hbtrie_reform_key(trie, rawkey, rawkeylen, key);
    if (keylen == -1){
        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    return _hbtrie_find(
            trie, key, keylen, valuebuf, nullptr, HBTRIE_PREFIX_MATCH_ONLY);
}

hbtrie_result hbtrie_find_partial(struct hbtrie *trie, void *rawkey,
                                  int rawkeylen, void *valuebuf)
{
    int nchunk = _get_nchunk_raw(trie, rawkey, rawkeylen);
    uint8_t *key = alca(uint8_t, nchunk * trie->chunksize);
    int keylen;

    keylen = _hbtrie_reform_key(trie, rawkey, rawkeylen, key);
    if (keylen == -1){
        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    return _hbtrie_find(
            trie, key, keylen, valuebuf, nullptr, HBTRIE_PARTIAL_MATCH);
}

inline hbtrie_result _hbtrie_remove(struct hbtrie* trie,
                                    void* rawkey,
                                    int rawkeylen,
                                    uint8_t flag) {
    int nchunk = _get_nchunk_raw(trie, rawkey, rawkeylen);
    int keylen;
    uint8_t *key = alca(uint8_t, nchunk * trie->chunksize);
    uint8_t *valuebuf = alca(uint8_t, trie->valuelen);
    hbtrie_result r;
    btree_result br = btree_result::BTREE_RESULT_SUCCESS;
    std::list<btreelist_item> btreelist;
    struct btreelist_item* btreeitem;

    keylen = _hbtrie_reform_key(trie, rawkey, rawkeylen, key);
    if (keylen == -1){
        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }

    r = _hbtrie_find(trie, key, keylen, valuebuf, &btreelist, flag);

    if (r == hbtrie_result::HBTRIE_RESULT_SUCCESS) {
        fdb_assert(!btreelist.empty(), trie, flag);

        btreeitem = &btreelist.back();
        if (btreeitem &&
            ((btreeitem->leaf && rawkeylen == btreeitem->chunkno * trie->chunksize) ||
             (!(btreeitem->leaf) && nchunk == btreeitem->chunkno)) ) {
            // key is exactly same as b-tree's prefix .. remove from metasection
            struct hbtrie_meta hbmeta;
            struct btree_meta meta;
            hbmeta_opt opt;
            uint8_t *buf = alca(uint8_t, trie->btree_nodesize);

            meta.data = buf;
            meta.size = btree_read_meta(&btreeitem->btree, meta.data);
            _hbtrie_fetch_meta(trie, meta.size, &hbmeta, meta.data);

            opt = (_is_leaf_btree(hbmeta.chunkno))?(HBMETA_LEAF):(HBMETA_NORMAL);

            // remove value from metasection
            _hbtrie_store_meta(trie,
                               &meta.size,
                               _get_chunkno(hbmeta.chunkno),
                               opt,
                               hbmeta.prefix,
                               hbmeta.prefix_len,
                               nullptr,
                               buf);
            btree_update_meta(&btreeitem->btree, &meta);
        } else {
            if (btreeitem && btreeitem->leaf) {
                // leaf b-tree
                uint8_t *k = alca(uint8_t, trie->chunksize);
                _set_leaf_key(k, key + btreeitem->chunkno * trie->chunksize,
                    rawkeylen - btreeitem->chunkno * trie->chunksize);
                br = btree_remove(&btreeitem->btree, k);
                _free_leaf_key(k);
            } else if (btreeitem) {
                // normal b-tree
                br = btree_remove(&btreeitem->btree,
                                  key + trie->chunksize * btreeitem->chunkno);
            }
            if (br == btree_result::BTREE_RESULT_FAIL) {
                r = hbtrie_result::HBTRIE_RESULT_FAIL;
            }
        }
        _hbtrie_btree_cascaded_update(trie, btreelist, key, 1);
    }

    return r;
}

hbtrie_result hbtrie_remove(struct hbtrie *trie,
                            void *rawkey,
                            int rawkeylen)
{
    return _hbtrie_remove(trie, rawkey, rawkeylen, 0x0);
}

hbtrie_result hbtrie_remove_partial(struct hbtrie *trie,
                                    void *rawkey,
                                    int rawkeylen)
{
    return _hbtrie_remove(trie, rawkey, rawkeylen,
                          HBTRIE_PARTIAL_MATCH);
}

struct _key_item {
    std::vector<uint8_t> key;
    std::vector<uint8_t> value;
};

static hbtrie_result _hbtrie_extend_leaf_tree(
        struct hbtrie* trie,
        std::list<btreelist_item>& btreelist,
        struct btreelist_item* btreeitem,
        void* pre_str,
        size_t pre_str_len) {
    std::list<_key_item> keys;
    _key_item* smallest = nullptr;
    struct btree_iterator it;
    struct btree new_btree;
    struct btree_meta meta;
    struct hbtrie_meta hbmeta;
    btree_result br;
    void *prefix = nullptr, *meta_value = nullptr;
    uint8_t *key_str = alca(uint8_t, HBTRIE_MAX_KEYLEN);
    uint8_t *key_buf = alca(uint8_t, trie->chunksize);
    uint8_t *value_buf = alca(uint8_t, trie->valuelen);
    uint8_t *buf = alca(uint8_t, trie->btree_nodesize);
    size_t keylen, minchunkno = 0, chunksize;

    chunksize = trie->chunksize;

    // fetch metadata
    meta.data = buf;
    meta.size = btree_read_meta(&btreeitem->btree, meta.data);
    _hbtrie_fetch_meta(trie, meta.size, &hbmeta, meta.data);

    // scan all keys
    memset(key_buf, 0, chunksize);
    minchunkno = 0;

    br = btree_iterator_init(&btreeitem->btree, &it, nullptr);
    while (br == btree_result::BTREE_RESULT_SUCCESS) {
        // get key
        if ((br = btree_next(&it, key_buf, value_buf)) ==
            btree_result::BTREE_RESULT_FAIL) {
            break;
        }

        _get_leaf_key(key_buf, key_str, &keylen);
        _free_leaf_key(key_buf);

        // insert into list
        auto& item = keys.emplace_back();
        item.key.assign(key_str, key_str + keylen);
        item.value.assign(value_buf, value_buf + trie->valuelen);

        if (hbmeta.value == nullptr) {
            // check common prefix
            if (prefix == nullptr) {
                // initialize
                prefix = item.key.data();
                minchunkno = _l2c(trie, item.key.size());
            } else {
                // update the length of common prefix
                minchunkno = _hbtrie_find_diff_chunk(
                        trie,
                        prefix,
                        item.key.data(),
                        0,
                        std::min(_l2c(trie, item.key.size()), minchunkno));
            }

            // update smallest (shortest) key
            if (smallest == nullptr || item.key.size() < smallest->key.size()) {
                smallest = &item;
            }
        }
    }
    btree_iterator_free(&it);

    // construct new (non-leaf) b-tree
    if (hbmeta.value) {
        // insert tree's prefix into the list
        auto& item = keys.emplace_back();
        auto* val_bytes = static_cast<uint8_t*>(hbmeta.value);
        item.value.assign(val_bytes, val_bytes + trie->valuelen);

        meta_value = nullptr;
        smallest = nullptr;
    } else {
        if (smallest) {
            if (minchunkno > 0 &&
                (size_t)_get_nchunk_raw(trie,
                                        smallest->key.data(),
                                        smallest->key.size()) == minchunkno) {
                meta_value = smallest->value.data();
            } else {
                smallest = nullptr;
            }
        }
    }
    _hbtrie_store_meta(
            trie, &meta.size, _get_chunkno(hbmeta.chunkno) + minchunkno,
            HBMETA_NORMAL, prefix, minchunkno * chunksize, meta_value, buf);

    btree_init(&new_btree, trie->btreeblk_handle, trie->btree_blk_ops,
        trie->btree_kv_ops, trie->btree_nodesize, chunksize, trie->valuelen,
        0x0, &meta);
    new_btree.aux = trie->aux;

    // reset BTREEITEM
    btreeitem->btree = new_btree;
    btreeitem->chunkno = _get_chunkno(hbmeta.chunkno) + minchunkno;
    btreeitem->leaf = 0;

    _hbtrie_btree_cascaded_update(trie, btreelist, pre_str, 1);

    // insert all keys
    memcpy(key_str, pre_str, pre_str_len);
    for (auto& item : keys) {
        if (&item != smallest) {
            if (!item.key.empty()) {
                memcpy(key_str + pre_str_len, item.key.data(), item.key.size());
            }
            if (hbtrie_insert(trie,
                              key_str,
                              pre_str_len + item.key.size(),
                              item.value.data(),
                              value_buf) ==
                hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
            }
        }
    }
    return hbtrie_result::HBTRIE_RESULT_SUCCESS;
}

// suppose that VALUE and OLDVALUE_OUT are based on the same endian in hb+trie
#define HBTRIE_PARTIAL_UPDATE (0x1)
inline hbtrie_result _hbtrie_insert(struct hbtrie* trie,
                                    void* rawkey,
                                    int rawkeylen,
                                    void* value,
                                    void* oldvalue_out,
                                    uint8_t flag) {
    /*
    <insertion cases>
    1. normal insert: there is no creation of new b-tree
    2. replacing doc by new b-tree: a doc (which has same prefix) already exists
        2-1. a new b-tree that has file offset to a doc in its metadata
             is created, and the other doc is inserted into the tree
        2-2. two docs are inserted into the new b-tree
    3. create new b-tree between existing b-trees: when prefix mismatches
    */

    int nchunk;
    int keylen;
    int prevchunkno, curchunkno;
    int cpt_node = 0;
    int leaf_cond = 0;
    uint8_t *k = alca(uint8_t, trie->chunksize);

    std::list<btreelist_item> btreelist;
    struct btreelist_item *btreeitem, *btreeitem_new;
    hbtrie_result ret_result = hbtrie_result::HBTRIE_RESULT_SUCCESS;
    btree_result r;
    struct btree_kv_ops *kv_ops;

    struct hbtrie_meta hbmeta;
    struct btree_meta meta;
    hbmeta_opt opt;
    fdb_custom_cmp_variable custom_cmp;

    nchunk = _get_nchunk_raw(trie, rawkey, rawkeylen);

    uint8_t *key = alca(uint8_t, nchunk * trie->chunksize);
    uint8_t *buf = alca(uint8_t, trie->btree_nodesize);
    uint8_t *btree_value = alca(uint8_t, trie->valuelen);
    void *chunk, *chunk_new;
    bid_t bid_new, _bid;

    meta.data = buf;
    curchunkno = 0;
    keylen = _hbtrie_reform_key(trie, rawkey, rawkeylen, key);
    if (keylen == -1){
        return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    (void)keylen;

    if (trie->map) { // custom cmp functions exist
        if (!memcmp(trie->last_map_chunk.data(), key, trie->chunksize)) {
            // same custom function was used in the last call .. leaf b+tree
            leaf_cond = 1;
        } else {
            // get cmp function corresponding to the key
            custom_cmp = trie->map(key, (void*)trie);
            if (custom_cmp) {
                // custom cmp function matches .. turn on leaf b+tree mode
                leaf_cond = 1;
                memcpy(trie->last_map_chunk.data(), key, trie->chunksize);
                // set aux for _fdb_custom_cmp_wrap()
                trie->cmp_args.custom_cmp = custom_cmp;
                trie->aux = &trie->cmp_args;
            }
        }
    }

    // btreeitem for root btree
    btreeitem = &btreelist.emplace_back();

    if (trie->root_bid == BLK_NOT_FOUND) {
        // create root b-tree
        _hbtrie_store_meta(
                trie, &meta.size, 0, HBMETA_NORMAL, nullptr, 0, nullptr, buf);
        r = btree_init(&btreeitem->btree, trie->btreeblk_handle,
                       trie->btree_blk_ops, trie->btree_kv_ops,
                       trie->btree_nodesize, trie->chunksize,
                       trie->valuelen, 0x0, &meta);
        if (r != btree_result::BTREE_RESULT_SUCCESS) {
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }
    } else {
        // read from root_bid
        r = btree_init_from_bid(&btreeitem->btree, trie->btreeblk_handle,
                                trie->btree_blk_ops, trie->btree_kv_ops,
                                trie->btree_nodesize, trie->root_bid);
        if (r != btree_result::BTREE_RESULT_SUCCESS) {
            return hbtrie_result::HBTRIE_RESULT_FAIL;
        }
        if (btreeitem->btree.ksize != trie->chunksize ||
            btreeitem->btree.vsize != trie->valuelen) {
            if (((trie->chunksize << 4) | trie->valuelen) == btreeitem->btree.ksize) {
                // this is an old meta format
                return hbtrie_result::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return hbtrie_result::HBTRIE_RESULT_INDEX_CORRUPTED;
        }
    }
    btreeitem->btree.aux = trie->aux;

    // set 'oldvalue_out' to 0xff..
    if (oldvalue_out) {
        memset(oldvalue_out, 0xff, trie->valuelen);
    }

    // Allocate docrawkey, dockey on the heap just for windows
    // as stack over flow issues are sometimes seen (because of
    // smaller process stack size).
    // TODO: Maintaining a simple global buffer pool and reusing
    // it would be better than allocating space for every operation.
    std::vector<uint8_t> docrawkey_buf(HBTRIE_MAX_KEYLEN);
    std::vector<uint8_t> dockey_buf(HBTRIE_MAX_KEYLEN);
    uint8_t* docrawkey = docrawkey_buf.data();
    uint8_t* dockey = dockey_buf.data();

    while (curchunkno < nchunk) {
        // get current chunk number
        meta.size = btree_read_meta(&btreeitem->btree, meta.data);
        _hbtrie_fetch_meta(trie, meta.size, &hbmeta, meta.data);
        prevchunkno = curchunkno;
        if (_is_leaf_btree(hbmeta.chunkno)) {
            cpt_node = 1;
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            btreeitem->btree.kv_ops = trie->btree_leaf_kv_ops;
        }
        btreeitem->chunkno = curchunkno = hbmeta.chunkno;

        //3 check whether there is skipped prefix
        if (curchunkno - prevchunkno > 1) {
            // prefix comparison (find the first different chunk)
            int diffchunkno = _hbtrie_find_diff_chunk(trie, hbmeta.prefix,
                                  key + trie->chunksize * (prevchunkno+1),
                                  0, curchunkno - (prevchunkno+1));
            if (diffchunkno < curchunkno - (prevchunkno+1)) {
                //3 3. create sub-tree between parent and child tree

                // metadata (prefix) update in btreeitem->btree
                int new_prefixlen = trie->chunksize *
                                    (curchunkno - (prevchunkno+1) -
                                        (diffchunkno+1));
                // backup old prefix
                int old_prefixlen = hbmeta.prefix_len;
                uint8_t *old_prefix = alca(uint8_t, old_prefixlen);
                memcpy(old_prefix, hbmeta.prefix, old_prefixlen);

                if (new_prefixlen > 0) {
                    uint8_t *new_prefix = alca(uint8_t, new_prefixlen);
                    memcpy(new_prefix,
                           (uint8_t*)hbmeta.prefix +
                               trie->chunksize * (diffchunkno + 1),
                           new_prefixlen);
                    _hbtrie_store_meta(trie, &meta.size, curchunkno,
                                       HBMETA_NORMAL, new_prefix,
                                       new_prefixlen, hbmeta.value, buf);
                } else {
                    _hbtrie_store_meta(trie,
                                       &meta.size,
                                       curchunkno,
                                       HBMETA_NORMAL,
                                       nullptr,
                                       0,
                                       hbmeta.value,
                                       buf);
                }
                // update metadata for old b-tree
                btree_update_meta(&btreeitem->btree, &meta);

                // split prefix and create new sub-tree
                _hbtrie_store_meta(trie,
                                   &meta.size,
                                   prevchunkno + diffchunkno + 1,
                                   HBMETA_NORMAL,
                                   old_prefix,
                                   diffchunkno * trie->chunksize,
                                   nullptr,
                                   buf);

                // create new b-tree (inserted right before btreeitem)
                btreeitem_new =
                        &(*btreelist.emplace(std::prev(btreelist.end())));
                btreeitem_new->chunkno = prevchunkno + diffchunkno + 1;
                r = btree_init(&btreeitem_new->btree, trie->btreeblk_handle,
                               trie->btree_blk_ops, trie->btree_kv_ops,
                               trie->btree_nodesize, trie->chunksize,
                               trie->valuelen, 0x0, &meta);
                if (r != btree_result::BTREE_RESULT_SUCCESS) {
                    return hbtrie_result::HBTRIE_RESULT_FAIL;
                }
                btreeitem_new->btree.aux = trie->aux;

                // insert chunk for 'key'
                chunk_new = key + (prevchunkno + diffchunkno + 1) *
                                  trie->chunksize;
                r = btree_insert(&btreeitem_new->btree, chunk_new, value);
                if (r == btree_result::BTREE_RESULT_FAIL) {
                    return hbtrie_result::HBTRIE_RESULT_FAIL;
                }
                // insert chunk for existing btree
                chunk_new = (uint8_t*)old_prefix + diffchunkno *
                                                   trie->chunksize;
                bid_new = btreeitem->btree.root_bid;
                btreeitem_new->child_rootbid = bid_new;
                // set MSB
                _bid = _endian_encode(bid_new);
                _hbtrie_set_msb(trie, (void*)&_bid);
                r = btree_insert(&btreeitem_new->btree,
                                 chunk_new, (void*)&_bid);
                if (r == btree_result::BTREE_RESULT_FAIL) {
                    return hbtrie_result::HBTRIE_RESULT_FAIL;
                }

                break;
            }
        }

        //3 search b-tree using current chunk
        if ((cpt_node && rawkeylen == curchunkno * trie->chunksize) ||
            (!cpt_node && nchunk == curchunkno)) {
            // KEY is exactly same as tree's prefix .. insert into metasection
            _hbtrie_store_meta(trie, &meta.size, curchunkno,
                               (cpt_node)?(HBMETA_LEAF):(HBMETA_NORMAL),
                               hbmeta.prefix,
                               (curchunkno-prevchunkno - 1) * trie->chunksize,
                               value, buf);
            btree_update_meta(&btreeitem->btree, &meta);
            break;
        } else {
            chunk = key + curchunkno*trie->chunksize;
            if (cpt_node) {
                // leaf b-tree
                _set_leaf_key(k, chunk,
                              rawkeylen - curchunkno*trie->chunksize);
                r = btree_find(&btreeitem->btree, k, btree_value);
                _free_leaf_key(k);
            } else {
                r = btree_find(&btreeitem->btree, chunk, btree_value);
            }
        }

        if (r == btree_result::BTREE_RESULT_FAIL) {
            //3 1. normal insert: same chunk does not exist -> just insert
            if (flag & HBTRIE_PARTIAL_UPDATE) {
                // partial update doesn't allow inserting a new key
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                break; // while loop
            }

            if (cpt_node) {
                // leaf b-tree
                _set_leaf_key(k, chunk,
                              rawkeylen - curchunkno*trie->chunksize);
                r = btree_insert(&btreeitem->btree, k, value);
                if (r == btree_result::BTREE_RESULT_FAIL) {
                    _free_leaf_key(k);
                    ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                    break; // while loop
                }
                _free_leaf_key(k);

                if (btreeitem->btree.height > trie->leaf_height_limit) {
                    // height growth .. extend!
                    _hbtrie_extend_leaf_tree(trie,
                                             btreelist,
                                             btreeitem,
                                             key,
                                             curchunkno * trie->chunksize);
                    return ret_result;
                }
            } else {
                r = btree_insert(&btreeitem->btree, chunk, value);
                if (r == btree_result::BTREE_RESULT_FAIL) {
                    ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                }
            }
            break; // while loop
        }

        // same chunk already exists
        if (flag & HBTRIE_PARTIAL_UPDATE &&
            curchunkno + 1 == nchunk - 1) {
            // partial update mode & the last meaningful chunk
            // update the local btree value
            if (oldvalue_out) {
                memcpy(oldvalue_out, btree_value, trie->valuelen);
            }
            // assume that always normal b-tree
            r = btree_insert(&btreeitem->btree, chunk, value);
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
            } else {
                ret_result = hbtrie_result::HBTRIE_RESULT_SUCCESS;
            }
            break;
        }

        // check whether the value points to sub-tree or document
        // check MSB
        if (_hbtrie_is_msb_set(trie, btree_value)) {
            // this is BID of b-tree node (by clearing MSB)
            _hbtrie_clear_msb(trie, btree_value);
            bid_new = trie->btree_kv_ops->value2bid(btree_value);
            bid_new = _endian_decode(bid_new);
            btreeitem->child_rootbid = bid_new;
            //3 traverse to the sub-tree
            // fetch sub-tree
            btreeitem = &btreelist.emplace_back();

            r = btree_init_from_bid(&btreeitem->btree,
                                    trie->btreeblk_handle,
                                    trie->btree_blk_ops,
                                    trie->btree_kv_ops,
                                    trie->btree_nodesize, bid_new);
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
            }
            btreeitem->btree.aux = trie->aux;
            continue;
        }

        // this is offset of document (as it is)
        // create new sub-tree

        uint32_t docrawkeylen, dockeylen, minrawkeylen;
        uint64_t offset;
        int docnchunk, minchunkno, newchunkno, diffchunkno;

        // get offset value from btree_value
        offset = trie->btree_kv_ops->value2bid(btree_value);

        // read entire key
        docrawkeylen = trie->readkey(trie->doc_handle, offset, docrawkey);
        dockeylen = _hbtrie_reform_key(trie, docrawkey, docrawkeylen, dockey);
        if ((int)dockeylen == -1){
            return hbtrie_result::HBTRIE_CORRUPTED_RECOVERING_ERR;
        }
        // find first different chunk
        docnchunk = _get_nchunk(trie, dockey, dockeylen);

        if (trie->flag & HBTRIE_FLAG_COMPACT || leaf_cond) {
            // optimization mode
            // Note: custom cmp function doesn't support key
            //       longer than a block size.

            // newchunkno doesn't matter to leaf B+tree,
            // since leaf B+tree can't create sub-tree.
            newchunkno = curchunkno+1;
            minchunkno = std::min(_l2c(trie, rawkeylen),
                                  _l2c(trie, (int)docrawkeylen));
            minrawkeylen = std::min(rawkeylen, (int)docrawkeylen);

            if (curchunkno == 0) {
                // root B+tree
                diffchunkno = _hbtrie_find_diff_chunk(trie, rawkey, docrawkey,
                    curchunkno, minchunkno -
                                ((minrawkeylen%trie->chunksize == 0)?(0):(1)));
                if (rawkeylen == (int)docrawkeylen && diffchunkno+1 == minchunkno) {
                    if (!memcmp(rawkey, docrawkey, rawkeylen)) {
                        // same key
                        diffchunkno = minchunkno;
                    }
                }
            } else {
                // diffchunkno also doesn't matter to leaf B+tree,
                // since leaf B+tree is not based on a lexicographical key order.
                // Hence, we set diffchunkno to minchunkno iff two keys are
                // identified as the same key by the custom compare function.
                // Otherwise, diffchunkno is always set to curchunkno.
                uint8_t *k_doc = alca(uint8_t, trie->chunksize);
                _set_leaf_key(k, chunk,
                              rawkeylen - curchunkno*trie->chunksize);
                _set_leaf_key(k_doc, (uint8_t*)docrawkey + curchunkno*trie->chunksize,
                              docrawkeylen - curchunkno*trie->chunksize);
                if (trie->btree_leaf_kv_ops->cmp(k, k_doc, trie->aux) == 0) {
                    // same key
                    diffchunkno = minchunkno;
                    docnchunk = nchunk;
                } else {
                    // different key
                    diffchunkno = curchunkno;
                }
                _free_leaf_key(k);
                _free_leaf_key(k_doc);
            }
            opt = HBMETA_LEAF;
            kv_ops = trie->btree_leaf_kv_ops;
        } else {
            // original mode
            minchunkno = std::min(nchunk, docnchunk);
            newchunkno = diffchunkno =
                _hbtrie_find_diff_chunk(trie, key, dockey,
                                        curchunkno, minchunkno);
            opt = HBMETA_NORMAL;
            kv_ops = trie->btree_kv_ops;
        }

        // one key is substring of the other key
        if (minchunkno == diffchunkno && docnchunk == nchunk) {
            //3 same key!! .. update the value
            if (oldvalue_out) {
                memcpy(oldvalue_out, btree_value, trie->valuelen);
            }
            if (cpt_node) {
                // leaf b-tree
                _set_leaf_key(k, chunk,
                              rawkeylen - curchunkno*trie->chunksize);
                r = btree_insert(&btreeitem->btree, k, value);
                _free_leaf_key(k);
            } else {
                // normal b-tree
                r = btree_insert(&btreeitem->btree, chunk, value);
            }
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
            } else {
                ret_result = hbtrie_result::HBTRIE_RESULT_SUCCESS;
            }

            break;
        }

        // different key
        while (trie->btree_nodesize > HBTRIE_HEADROOM &&
               (newchunkno - curchunkno) * trie->chunksize >
                   (int)trie->btree_nodesize - HBTRIE_HEADROOM) {
            // prefix is too long .. we have to split it
            fdb_assert(opt == HBMETA_NORMAL, opt, trie);
            int midchunkno;
            midchunkno = curchunkno +
                        (trie->btree_nodesize - HBTRIE_HEADROOM) /
                            trie->chunksize;
            _hbtrie_store_meta(
                    trie,
                    &meta.size,
                    midchunkno,
                    opt,
                    key + trie->chunksize * (curchunkno + 1),
                    (midchunkno - (curchunkno + 1)) * trie->chunksize,
                    nullptr,
                    buf);

            btreeitem_new = &btreelist.emplace_back();
            btreeitem_new->chunkno = midchunkno;
            r = btree_init(&btreeitem_new->btree,
                           trie->btreeblk_handle,
                           trie->btree_blk_ops, kv_ops,
                           trie->btree_nodesize, trie->chunksize,
                           trie->valuelen, 0x0, &meta);
            if (r == btree_result::BTREE_RESULT_FAIL) {
                return hbtrie_result::HBTRIE_RESULT_FAIL;
            }

            btreeitem_new->btree.aux = trie->aux;
            btreeitem_new->child_rootbid = BLK_NOT_FOUND;

            // insert new btree's bid into the previous btree
            bid_new = btreeitem_new->btree.root_bid;
            btreeitem->child_rootbid = bid_new;
            _bid = _endian_encode(bid_new);
            _hbtrie_set_msb(trie, (void *)&_bid);
            r = btree_insert(&btreeitem->btree, chunk, &_bid);
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                break;
            }

            // switch & go to the next tree
            chunk = (uint8_t*)key +
                    midchunkno * trie->chunksize;
            curchunkno = midchunkno;
            btreeitem = btreeitem_new;
        } // 2nd while

        if (ret_result != hbtrie_result::HBTRIE_RESULT_SUCCESS) {
            break;
        }

        if (minchunkno == diffchunkno && minchunkno == newchunkno) {
            //3 2-1. create sub-tree
            // that containing file offset of one doc (sub-string)
            // in its meta section, and insert the other doc
            // (super-string) into the tree

            void *key_long, *value_long;
            void *key_short, *value_short;
            size_t nchunk_long, rawkeylen_long;

            if (docnchunk < nchunk) {
                // dockey is substring of key
                key_short = dockey;
                value_short = btree_value;

                key_long = key;
                value_long = value;

                nchunk_long = nchunk;
                rawkeylen_long = rawkeylen;
            } else {
                // key is substring of dockey
                key_short = key;
                value_short = value;

                key_long = dockey;
                value_long = btree_value;

                nchunk_long = docnchunk;
                rawkeylen_long = docrawkeylen;
            }
            (void)key_short;
            (void)nchunk_long;

            _hbtrie_store_meta(trie, &meta.size, newchunkno, opt,
                               key + trie->chunksize * (curchunkno+1),
                               (newchunkno - (curchunkno+1)) *
                                   trie->chunksize,
                               value_short, buf);

            btreeitem_new = &btreelist.emplace_back();
            btreeitem_new->chunkno = newchunkno;
            r = btree_init(&btreeitem_new->btree,
                           trie->btreeblk_handle,
                           trie->btree_blk_ops, kv_ops,
                           trie->btree_nodesize, trie->chunksize,
                           trie->valuelen, 0x0, &meta);
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                break;
            }
            btreeitem_new->btree.aux = trie->aux;

            chunk_new = (uint8_t*)key_long +
                        newchunkno * trie->chunksize;

            if (opt == HBMETA_LEAF) {
                // optimization mode
                _set_leaf_key(k, chunk_new, rawkeylen_long -
                                  newchunkno*trie->chunksize);
                r = btree_insert(&btreeitem_new->btree, k, value_long);
                if (r == btree_result::BTREE_RESULT_FAIL) {
                    ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                }
                _free_leaf_key(k);
            } else {
                // normal mode
                r = btree_insert(&btreeitem_new->btree,
                                 chunk_new, value_long);
                if (r == btree_result::BTREE_RESULT_FAIL) {
                    ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
                }
            }

        } else {
            //3 2-2. create sub-tree
            // and insert two docs into it
            _hbtrie_store_meta(
                    trie,
                    &meta.size,
                    newchunkno,
                    opt,
                    key + trie->chunksize * (curchunkno + 1),
                    (newchunkno - (curchunkno + 1)) * trie->chunksize,
                    nullptr,
                    buf);

            btreeitem_new = &btreelist.emplace_back();
            btreeitem_new->chunkno = newchunkno;
            r = btree_init(&btreeitem_new->btree, trie->btreeblk_handle,
                           trie->btree_blk_ops, kv_ops,
                           trie->btree_nodesize, trie->chunksize,
                           trie->valuelen, 0x0, &meta);
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
            }
            btreeitem_new->btree.aux = trie->aux;
            // insert KEY
            chunk_new = key + newchunkno * trie->chunksize;
            if (opt == HBMETA_LEAF) {
                // optimization mode
                _set_leaf_key(k, chunk_new,
                              rawkeylen - newchunkno*trie->chunksize);
                r = btree_insert(&btreeitem_new->btree, k, value);
                _free_leaf_key(k);
            } else {
                r = btree_insert(&btreeitem_new->btree, chunk_new, value);
            }
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
            }

            // insert the original DOCKEY
            chunk_new = dockey + newchunkno * trie->chunksize;
            if (opt == HBMETA_LEAF) {
                // optimization mode
                _set_leaf_key(k, chunk_new,
                              docrawkeylen - newchunkno*trie->chunksize);
                r = btree_insert(&btreeitem_new->btree, k, btree_value);
                _free_leaf_key(k);
            } else {
                r = btree_insert(&btreeitem_new->btree,
                                 chunk_new, btree_value);
            }
            if (r == btree_result::BTREE_RESULT_FAIL) {
                ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
            }
        }

        // update previous (parent) b-tree
        bid_new = btreeitem_new->btree.root_bid;
        btreeitem->child_rootbid = bid_new;

        // set MSB
        _bid = _endian_encode(bid_new);
        _hbtrie_set_msb(trie, (void *)&_bid);
        // ASSUMPTION: parent b-tree always MUST be non-leaf b-tree
        r = btree_insert(&btreeitem->btree, chunk, (void*)&_bid);
        if (r == btree_result::BTREE_RESULT_FAIL) {
            ret_result = hbtrie_result::HBTRIE_RESULT_FAIL;
        }

        break;
    } // 1st while

    _hbtrie_btree_cascaded_update(trie, btreelist, key, 1);

    return ret_result;
}

hbtrie_result hbtrie_insert(struct hbtrie *trie,
                            void *rawkey, int rawkeylen,
                            void *value, void *oldvalue_out) {
    return _hbtrie_insert(trie, rawkey, rawkeylen, value, oldvalue_out, 0x0);
}

hbtrie_result hbtrie_insert_partial(struct hbtrie *trie,
                                    void *rawkey, int rawkeylen,
                                    void *value, void *oldvalue_out) {
    return _hbtrie_insert(trie, rawkey, rawkeylen,
                          value, oldvalue_out, HBTRIE_PARTIAL_UPDATE);
}
