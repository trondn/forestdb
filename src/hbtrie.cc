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

#include "hbtrie.h"
#include "btree.h"
#include "btree_fast_str_kv.h"
#include "btree_kv.h"
#include "internal_types.h"

#include <fmt/format.h>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>

enum { HBTRIE_EOK = (0xF0) };

#define CHUNK_FLAG (0x8000)
struct HBTrieMeta {
    chunkno_t chunkno;
    uint16_t prefix_len;
    void *value;
    void *prefix;
};

#define _l2c(trie, len) (( (len) + ((trie)->chunksize-1) ) / (trie)->chunksize)

// MUST return same value to '_get_nchunk(_hbtrie_reform_key(RAWKEY))'
int HBTrie::get_nchunk_raw(size_t rawkeylen) {
    return _l2c(this, static_cast<int>(rawkeylen)) + 1;
}

int HBTrie::get_nchunk(void* key, int keylen) {
    return ((keylen - 1) / chunksize) + 1;
}

int HBTrie::reform_key(std::span<const uint8_t> rawkey, void* outkey) {
    int outkeylen;
    int nchunk;
    int i;
    uint8_t rsize;
    size_t csize = chunksize;
    int rawkeylen = static_cast<int>(rawkey.size());

    nchunk = get_nchunk_raw(rawkey.size());
    outkeylen = nchunk * csize;

    if (nchunk > 2) {
        // copy chunk[0] ~ chunk[nchunk-2]
        rsize = rawkeylen - ((nchunk - 2) * csize);
    } else {
        rsize = rawkeylen;
    }
    if (!rsize || rsize > chunksize) {
        fmt::print(stderr,
                   " _hbtrie_reform_key: rsize {} chunksize {}\n",
                   rsize,
                   chunksize);
        return -1;
    }
    //fdb_assert(rsize && rsize <= trie->chunksize, rsize, trie);
    memcpy((uint8_t*)outkey, rawkey.data(), rawkeylen);

    if (rsize < csize) {
        // zero-fill rest space
        i = nchunk - 2;
        memset((uint8_t*)outkey + (i * csize) + rsize,
               0x0,
               (2 * csize) - rsize);
    } else {
        // zero-fill the last chunk
        i = nchunk - 1;
        memset((uint8_t*)outkey + (i * csize), 0x0, csize);
    }

    // assign rsize at the end of the outkey
    *((uint8_t*)outkey + outkeylen - 1) = rsize;

    return outkeylen;
}

// this function only returns (raw) key length
int HBTrie::reform_key_reverse(void* key, int keylen) {
    uint8_t rsize;
    rsize = *((uint8_t*)key + keylen - 1);
    if (!rsize){
        fmt::print(stderr,
                   " _hbtrie_reform_key_reverse: rsize {} chunksize {}\n",
                   rsize,
                   chunksize);
        return -1;
    }
    //fdb_assert(rsize, rsize, trie);

    if (rsize == chunksize) {
        return keylen - chunksize;
    }
    // rsize: 1 ~ chunksize-1
    return keylen - (chunksize * 2) + rsize;
}

#define _get_leaf_kv_ops btree_fast_str_kv_get_kb64_vb64
#define _get_leaf_key btree_fast_str_kv_get_key
#define _set_leaf_key btree_fast_str_kv_set_key
#define _set_leaf_inf_key btree_fast_str_kv_set_inf_key
#define _free_leaf_key btree_fast_str_kv_free_key

void HBTrie::init(int chunksize_arg,
                  int valuelen_arg,
                  int btree_nodesize_arg,
                  bid_t root_bid_arg,
                  BTreeBlkHandle* btreeblk_handle_arg,
                  BTreeBlkOps* btree_blk_ops_arg,
                  void* doc_handle_arg,
                  hbtrie_func_readkey* readkey_arg) {
    BTreeKVOps *btree_kv_ops_arg, *btree_leaf_kv_ops_arg;

    chunksize = chunksize_arg;
    valuelen = valuelen_arg;
    btree_nodesize = btree_nodesize_arg;
    btree_blk_ops = btree_blk_ops_arg;
    btreeblk_handle = btreeblk_handle_arg;
    doc_handle = doc_handle_arg;
    root_bid = root_bid_arg;
    flag = 0x0;
    leaf_height_limit = 0;
    cmp_args.chunksize = chunksize_arg;
    cmp_args.custom_cmp = nullptr;
    aux = &cmp_args;

    // assign key-value operations
    btree_kv_ops_owner = std::make_shared<BTreeKVOps>();
    btree_leaf_kv_ops_owner = std::make_shared<BTreeKVOps>();
    btree_kv_ops_arg = btree_kv_ops_owner.get();
    btree_leaf_kv_ops_arg = btree_leaf_kv_ops_owner.get();

    fdb_assert(valuelen_arg == 8, valuelen_arg, this);
    fdb_assert((size_t)chunksize_arg >= sizeof(void*), chunksize_arg, this);

    if (chunksize_arg == 8 && valuelen_arg == 8) {
        btree_kv_ops_arg = btree_kv_get_kb64_vb64(btree_kv_ops_arg);
        btree_leaf_kv_ops_arg = _get_leaf_kv_ops(btree_leaf_kv_ops_arg);
    } else if (chunksize_arg == 4 && valuelen_arg == 8) {
        btree_kv_ops_arg = btree_kv_get_kb32_vb64(btree_kv_ops_arg);
        btree_leaf_kv_ops_arg = _get_leaf_kv_ops(btree_leaf_kv_ops_arg);
    } else {
        btree_kv_ops_arg = btree_kv_get_kbn_vb64(btree_kv_ops_arg);
        btree_leaf_kv_ops_arg = _get_leaf_kv_ops(btree_leaf_kv_ops_arg);
    }

    btree_kv_ops = btree_kv_ops_arg;
    btree_leaf_kv_ops = btree_leaf_kv_ops_arg;
    readkey = readkey_arg;
    map = nullptr;
    last_map_chunk.assign(chunksize_arg, 0xff); // set 0xffff...
}

void HBTrie::reset() {
    btree_kv_ops_owner.reset();
    btree_leaf_kv_ops_owner.reset();
    btree_kv_ops = nullptr;
    btree_leaf_kv_ops = nullptr;
    last_map_chunk.clear();
}

void HBTrie::set_flag(uint8_t flag_arg) {
    flag = flag_arg;
    if (leaf_height_limit == 0) {
        leaf_height_limit = 1;
    }
}

void HBTrie::set_leaf_height_limit(uint8_t limit) {
    leaf_height_limit = limit;
}

void HBTrie::set_leaf_cmp(btree_cmp_func* cmp) {
    btree_leaf_kv_ops->cmp = cmp;
}

void HBTrie::set_map_function(hbtrie_cmp_map* map_func) {
    map = map_func;
}

// IMPORTANT: hbmeta doesn't have own allocated memory space (pointers only)
void HBTrie::fetch_meta(int metasize, HBTrieMeta* hbmeta, void* buf) {
    // read hbmeta from buf
    int offset = 0;
    uint32_t valuelen_arg = 0;

    memcpy(&hbmeta->chunkno, buf, sizeof(hbmeta->chunkno));
    hbmeta->chunkno = _endian_decode(hbmeta->chunkno);
    offset += sizeof(hbmeta->chunkno);

    memcpy(&valuelen_arg, (uint8_t*)buf + offset, sizeof(valuelen));
    offset += sizeof(valuelen);

    if (valuelen_arg > 0) {
        hbmeta->value = (uint8_t*)buf + offset;
        offset += valuelen;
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

/* << raw hbtrie meta structure >>
 * [Total meta length]: 2 bytes
 * [Chunk number]:      2 bytes
 * [Value length]:      1 bytes
 * [Value (optional)]:  x bytes
 * [Prefix (optional)]: y bytes
 */
void HBTrie::store_meta(metasize_t* metasize_out,
                        chunkno_t chunkno,
                        HBMetaOpt opt,
                        void* prefix,
                        int prefixlen,
                        void* value,
                        void* buf) {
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
        memcpy((uint8_t*)buf + *metasize_out, &valuelen, sizeof(valuelen));
        *metasize_out += sizeof(valuelen);
        memcpy((uint8_t*)buf + *metasize_out, value, valuelen);
        *metasize_out += valuelen;
    } else {
        memset((uint8_t*)buf + *metasize_out, 0x0, sizeof(valuelen));
        *metasize_out += sizeof(valuelen);
    }

    if (prefixlen > 0) {
        memcpy((uint8_t*)buf + *metasize_out, prefix, prefixlen);
        *metasize_out += prefixlen;
    }
}

int HBTrie::find_diff_chunk(void* key1,
                            void* key2,
                            int start_chunk,
                            int end_chunk) {
    int i;
    for (i=start_chunk; i < end_chunk; ++i) {
        if (memcmp((uint8_t*)key1 + (chunksize * i),
                   (uint8_t*)key2 + (chunksize * i),
                   chunksize)) {
            return i;
        }
    }
    return i;
}

//3 ASSUMPTION: 'VALUE' should be based on same endian to hb+trie

// endian safe option is turned on, OR,
// the architecture is based on big endian
void HBTrie::set_msb(void* value) {
    *((uint8_t*)value) |= (uint8_t)0x80;
}
void HBTrie::clear_msb(void* value) {
    *((uint8_t*)value) &= ~((uint8_t)0x80);
}
int HBTrie::is_msb_set(void* value) {
    return *((uint8_t*)value) & ((uint8_t)0x80);
}

struct BtreeListItem {
    BTree btree{};
    chunkno_t chunkno = 0;
    bid_t child_rootbid = BLK_NOT_FOUND;
    uint8_t leaf = 0;
};

#define _is_leaf_btree(chunkno) ((chunkno) & CHUNK_FLAG)
#define _get_chunkno(chunkno) ((chunkno) & (~(CHUNK_FLAG)))

HBTrieIterator::~HBTrieIterator() {
    reset();
}

HBTrieResult HBTrieIterator::init(HBTrie* trie_arg,
                                  std::span<const uint8_t> initial_key) {
    trie = *trie_arg;

    // MUST NOT affect the original trie due to sharing the same memory segment
    trie.last_map_chunk.assign(trie.chunksize, 0xff);

    if (!curkey) {
        // Not zeroed (like the original malloc), as only the part of the
        // 64 KiB buffer which is written is read
        // NOLINTNEXTLINE(modernize-avoid-c-arrays)
        curkey = std::make_unique_for_overwrite<uint8_t[]>(HBTRIE_MAX_KEYLEN);
    }

    if (!initial_key.empty()) {
        keylen = trie_arg->reform_key(initial_key, curkey.get());
        if ((int)keylen == -1) {
            curkey.reset();
            return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
        }
        if (keylen >= HBTRIE_MAX_KEYLEN) {
            curkey.reset();
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }
        memset(curkey.get() + keylen, 0, trie_arg->chunksize);
    } else {
        keylen = 0;
        memset(curkey.get(), 0, trie_arg->chunksize);
    }
    btreeit_list.clear();
    flags = 0;

    return HBTrieResult::HBTRIE_RESULT_SUCCESS;
}

HBTrieResult HBTrieIterator::reset() {
    for (auto& item : btreeit_list) {
        item.btree_it.reset();
    }
    btreeit_list.clear();
    trie.last_map_chunk.clear();
    curkey.reset();
    return HBTrieResult::HBTRIE_RESULT_SUCCESS;
}

// move iterator's cursor to the end of the key range.
// hbtrie_prev() call after hbtrie_last() will return the last key.
HBTrieResult HBTrieIterator::last() {
    reset();

    // MUST NOT affect the original trie due to sharing the same memory segment
    trie.last_map_chunk.assign(trie.chunksize, 0xff);

    if (!curkey) {
        // NOLINTNEXTLINE(modernize-avoid-c-arrays)
        curkey = std::make_unique_for_overwrite<uint8_t[]>(HBTRIE_MAX_KEYLEN);
    }
    // init with the infinite (0xff..) key without reforming
    memset(curkey.get(), 0xff, trie.chunksize);
    keylen = trie.chunksize;

    btreeit_list.clear();
    flags = 0;

    return HBTrieResult::HBTRIE_RESULT_SUCCESS;
}

// recursive function
enum { HBTRIE_PREFIX_MATCH_ONLY = (0x1), HBTRIE_PARTIAL_MATCH = (0x2) };
HBTrieResult HBTrieIterator::prev_impl(
        std::list<HBTrieIteratorItem>::iterator item_it,
        void* key_buf,
        size_t* keylen_arg,
        void* value_buf,
        uint8_t flag) {
    HBTrie* trie_arg = &trie;
    BTree btree;
    HBTrieResult hr = HBTrieResult::HBTRIE_RESULT_FAIL;
    BTreeResult br;
    HBTrieMeta hbmeta;
    void* bmeta_data = nullptr;
    metasize_t bmeta_size = 0;
    void *chunk;
    // Buffer for the largest possible chunk (all 0xff), used as the start
    // key when moving to the previous B+tree.
    std::vector<uint8_t> largest_chunk;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    bid_t bid;
    uint64_t offset;

    if (item_it == btreeit_list.end()) {
        // this happens only when first call
        // create iterator for root b-tree
        if (trie.root_bid == BLK_NOT_FOUND)
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        // set current chunk (key for b-tree)
        chunk = curkey.get();
        // load b-tree
        btree.init_from_bid(trie_arg->btreeblk_handle,
                            trie_arg->btree_blk_ops,
                            trie_arg->btree_kv_ops,
                            trie_arg->btree_nodesize,
                            trie_arg->root_bid);
        btree.set_aux(trie_arg->aux);
        if (btree.get_ksize() != trie_arg->chunksize ||
            btree.get_vsize() != trie_arg->valuelen) {
            if (((trie_arg->chunksize << 4) | trie_arg->valuelen) ==
                btree.get_ksize()) {
                // this is an old meta format
                return HBTrieResult::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return HBTrieResult::HBTRIE_RESULT_INDEX_CORRUPTED;
        }

        item_it = btreeit_list.emplace(btreeit_list.end());
        item_it->chunkno = 0;
        item_it->leaf = 0;

        br = item_it->btree_it.init(&btree, chunk);
        if (br == BTreeResult::BTREE_RESULT_FAIL) {
            btreeit_list.erase(item_it);
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }
    }

    auto* item = &(*item_it);
    auto next_it = std::next(item_it);
    if (next_it != btreeit_list.end()) {
        // if prev sub b-tree exists
        hr = prev_impl(next_it, key_buf, keylen_arg, value_buf, flag);
        if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS ||
            hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR)
            return hr;
        keylen = (item->chunkno + 1) * trie_arg->chunksize;
    }

    while (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        // get key-value from current b-tree iterator
        memset(k, 0, trie_arg->chunksize);
        br = item->btree_it.prev(k, v);
        if (item->leaf) {
            _free_leaf_key(k);
        } else {
            chunk = curkey.get() + (item->chunkno * trie_arg->chunksize);
            if (item->btree_it.btree.get_kv_ops()->cmp(
                        k, chunk, item->btree_it.btree.get_aux()) != 0) {
                // not exact match key .. the rest of string is not necessary anymore
                keylen = (item->chunkno + 1) * trie_arg->chunksize;
                HBTRIE_ITR_SET_MOVED(this);
            }
        }

        if (br == BTreeResult::BTREE_RESULT_FAIL) {
            // no more KV pair in the b-tree
            item->btree_it.reset();
            btreeit_list.erase(item_it);
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }

        // check whether v points to doc or sub b-tree
        if (trie_arg->is_msb_set(v)) {
            // MSB is set -> sub b-tree

            // load sub b-tree and create new iterator for the b-tree
            trie_arg->clear_msb(v);
            bid = trie_arg->btree_kv_ops->value2bid(v);
            bid = _endian_decode(bid);
            btree.init_from_bid(trie_arg->btreeblk_handle,
                                trie_arg->btree_blk_ops,
                                trie_arg->btree_kv_ops,
                                trie_arg->btree_nodesize,
                                bid);

            // get sub b-tree's chunk number
            bmeta_data = mempool_alloc(trie_arg->btree_nodesize);
            bmeta_size = btree.read_meta({static_cast<uint8_t*>(bmeta_data),
                                          trie_arg->btree_nodesize});
            trie_arg->fetch_meta(bmeta_size, &hbmeta, bmeta_data);

            HBTrieIteratorItem item_new_val{};
            auto* item_new = &item_new_val;
            if (_is_leaf_btree(hbmeta.chunkno)) {
                fdb_custom_cmp_variable custom_cmp;

                if (trie_arg->map) { // custom cmp functions exist
                    if (!memcmp(trie_arg->last_map_chunk.data(),
                                curkey.get(),
                                trie_arg->chunksize)) {
                        // same custom function was used in the last call ..
                        // do nothing
                    } else {
                        // get cmp function corresponding to the key
                        custom_cmp = trie_arg->map(
                                curkey.get(), static_cast<void*>(trie_arg));
                        if (custom_cmp) {
                            memcpy(trie_arg->last_map_chunk.data(),
                                   curkey.get(),
                                   trie_arg->chunksize);
                            // set aux for _fdb_custom_cmp_wrap()
                            trie_arg->cmp_args.custom_cmp = custom_cmp;
                            trie_arg->aux = &trie_arg->cmp_args;
                        }
                    }
                }

                btree.set_kv_ops(trie_arg->btree_leaf_kv_ops);
                item_new->leaf = 1;
            } else {
                item_new->leaf = 0;
            }
            btree.set_aux(trie_arg->aux);
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            item_new->chunkno = hbmeta.chunkno;

            // Note: if user's key is exactly aligned to chunk size, then the
            //       dummy chunk will be a zero-filled value, and it is used
            //       as a key in the next level of B+tree. Hence, there will be
            //       no problem to assign the dummy chunk to the 'chunk' variable.
            if ((unsigned)((item_new->chunkno + 1) * trie_arg->chunksize) <=
                keylen) {
                // happen only once for the first call (for each level of b-trees)
                chunk = curkey.get() +
                        (item_new->chunkno * trie_arg->chunksize);
                if (item->chunkno+1 < item_new->chunkno) {
                    // skipped prefix exists
                    // Note: all skipped chunks should be compared using the default
                    //       cmp function
                    int i, offset_meta = 0, offset_key = 0, chunkcmp = 0;
                    for (i=item->chunkno+1; i<item_new->chunkno; ++i) {
                        offset_meta =
                                trie_arg->chunksize * (i - (item->chunkno + 1));
                        offset_key = trie_arg->chunksize * i;
                        chunkcmp = trie_arg->btree_kv_ops->cmp(
                                curkey.get() + offset_key,
                                (uint8_t*)hbmeta.prefix + offset_meta,
                                trie_arg->aux);
                        if (chunkcmp < 0) {
                            // start_key's prefix is smaller than the skipped prefix
                            // we have to go back to parent B+tree and pick prev entry
                            mempool_free(bmeta_data);
                            keylen = offset_key;
                            hr = HBTrieResult::HBTRIE_RESULT_FAIL;
                            HBTRIE_ITR_SET_MOVED(this);
                            break;
                        }
                        if (chunkcmp > 0 && trie_arg->chunksize > 0) {
                            // start_key's prefix is gerater than the skipped
                            // prefix set largest key for next B+tree
                            largest_chunk.assign(trie_arg->chunksize, 0xff);
                            chunk = largest_chunk.data();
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
                if (!HBTRIE_ITR_IS_MOVED(this)) {
                    // The first prev call right after iterator init call.
                    // This means that the init key is smaller than
                    // the smallest key of the current tree, and larger than
                    // the largest key of the previous tree.
                    // So we have to go back to the parent tree, and
                    // return the largest key of the previous tree.
                    mempool_free(bmeta_data);
                    keylen = (item->chunkno + 1) * trie_arg->chunksize;
                    HBTRIE_ITR_SET_MOVED(this);
                    continue;
                }
                // set largest key
                largest_chunk.assign(trie_arg->chunksize, 0xff);
                chunk = largest_chunk.data();
            }

            auto item_new_it =
                    btreeit_list.emplace(btreeit_list.end(), item_new_val);
            item_new = &(*item_new_it);

            if (item_new->leaf && chunk && trie_arg->chunksize > 0) {
                BTreeKVBuffer k_temp_storage{};
                uint8_t* k_temp = k_temp_storage.data();
                size_t _leaf_keylen, _leaf_keylen_raw = 0;

                _leaf_keylen =
                        keylen - (item_new->chunkno * trie_arg->chunksize);
                if (_leaf_keylen) {
                    _leaf_keylen_raw =
                            trie_arg->reform_key_reverse(chunk, _leaf_keylen);
                    if ((int)_leaf_keylen_raw == -1) {
                        btreeit_list.erase(item_new_it);
                        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }
                    _set_leaf_key(k_temp,
                                  {static_cast<const uint8_t*>(chunk),
                                   _leaf_keylen_raw});
                    if (_leaf_keylen_raw) {
                        item_new->btree_it.init(&btree, k_temp);
                    } else {
                        item_new->btree_it.init(&btree, nullptr);
                    }
                } else {
                    // set initial key as the largest key
                    // for reverse scan from the end of the B+tree
                    _set_leaf_inf_key(k_temp);
                    item_new->btree_it.init(&btree, k_temp);
                }
                _free_leaf_key(k_temp);
            } else {
                item_new->btree_it.init(&btree, chunk);
            }

            if (hbmeta.value && chunk == nullptr) {
                // NULL key exists .. the smallest key in this tree .. return first
                offset = trie_arg->btree_kv_ops->value2bid(hbmeta.value);
                if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                    *keylen_arg = trie_arg->readkey(
                            trie_arg->doc_handle, offset, key_buf);
                    keylen = trie_arg->reform_key(
                            {static_cast<const uint8_t*>(key_buf), *keylen_arg},
                            curkey.get());
                    if ((int)keylen == -1) {
                        mempool_free(bmeta_data);
                        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }
                }
                memcpy(value_buf, &offset, trie_arg->valuelen);
                hr = HBTrieResult::HBTRIE_RESULT_SUCCESS;
            } else {
                hr = prev_impl(
                        item_new_it, key_buf, keylen_arg, value_buf, flag);
                if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                    mempool_free(bmeta_data);
                    return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
            }
            mempool_free(bmeta_data);
            if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS)
                return hr;

            // fail searching .. get back to parent tree
            // (this happens when the initial key is smaller than
            // the smallest key in the current tree (ITEM_NEW) ..
            // so return back to ITEM and retrieve next child)
            keylen = (item->chunkno + 1) * trie_arg->chunksize;
            HBTRIE_ITR_SET_MOVED(this);

        } else {
            // MSB is not set -> doc
            // read entire key and return the doc offset
            offset = trie_arg->btree_kv_ops->value2bid(v);
            if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                *keylen_arg = trie_arg->readkey(
                        trie_arg->doc_handle, offset, key_buf);
                keylen = trie_arg->reform_key(
                        {static_cast<const uint8_t*>(key_buf), *keylen_arg},
                        curkey.get());
                if ((int)keylen == -1) {
                    return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
            }
            memcpy(value_buf, &offset, trie_arg->valuelen);

            return HBTrieResult::HBTRIE_RESULT_SUCCESS;
        }
    }
    return HBTrieResult::HBTRIE_RESULT_FAIL;
}

HBTrieResult HBTrieIterator::prev(std::span<uint8_t> key_buf,
                                  size_t* keylen_arg,
                                  std::span<uint8_t> value_buf) {
    HBTrieResult hr;
    fdb_assert(value_buf.size() >= trie.get_valuelen(),
               value_buf.size(),
               trie.get_valuelen());

    if (HBTRIE_ITR_IS_REV(this) && HBTRIE_ITR_IS_FAILED(this)) {
        return HBTrieResult::HBTRIE_RESULT_FAIL;
    }

    hr = prev_impl(btreeit_list.begin(),
                   key_buf.data(),
                   keylen_arg,
                   value_buf.data(),
                   0x0);
    HBTRIE_ITR_SET_REV(this);
    if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        // The key is copied (or read) into key_buf without a bound, so
        // catch a too small buffer instead of silently corrupting memory.
        fdb_assert(*keylen_arg <= key_buf.size(), *keylen_arg, key_buf.size());
        HBTRIE_ITR_CLR_FAILED(this);
        HBTRIE_ITR_SET_MOVED(this);
    } else {
        HBTRIE_ITR_SET_FAILED(this);
    }
    return hr;
}

// recursive function
HBTrieResult HBTrieIterator::next_impl(
        std::list<HBTrieIteratorItem>::iterator item_it,
        void* key_buf,
        size_t* keylen_arg,
        void* value_buf,
        uint8_t flag) {
    HBTrie* trie_arg = &trie;
    BTree btree;
    HBTrieResult hr = HBTrieResult::HBTRIE_RESULT_FAIL;
    BTreeResult br;
    HBTrieMeta hbmeta;
    void* bmeta_data = nullptr;
    metasize_t bmeta_size = 0;
    void *chunk;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    bid_t bid;
    uint64_t offset;

    if (item_it == btreeit_list.end()) {
        // this happens only when first call
        // create iterator for root b-tree
        if (trie.root_bid == BLK_NOT_FOUND)
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        // set current chunk (key for b-tree)
        chunk = curkey.get();
        // load b-tree
        btree.init_from_bid(trie_arg->btreeblk_handle,
                            trie_arg->btree_blk_ops,
                            trie_arg->btree_kv_ops,
                            trie_arg->btree_nodesize,
                            trie_arg->root_bid);
        btree.set_aux(trie_arg->aux);
        if (btree.get_ksize() != trie_arg->chunksize ||
            btree.get_vsize() != trie_arg->valuelen) {
            if (((trie_arg->chunksize << 4) | trie_arg->valuelen) ==
                btree.get_ksize()) {
                // this is an old meta format
                return HBTrieResult::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return HBTrieResult::HBTRIE_RESULT_INDEX_CORRUPTED;
        }

        item_it = btreeit_list.emplace(btreeit_list.end());
        item_it->chunkno = 0;
        item_it->leaf = 0;

        br = item_it->btree_it.init(&btree, chunk);
        if (br == BTreeResult::BTREE_RESULT_FAIL) {
            btreeit_list.erase(item_it);
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }
    }

    auto* item = &(*item_it);
    auto next_it = std::next(item_it);
    if (next_it != btreeit_list.end()) {
        // if next sub b-tree exists
        hr = next_impl(next_it, key_buf, keylen_arg, value_buf, flag);
        if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
        }
        if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            keylen = (item->chunkno + 1) * trie_arg->chunksize;
        }
    }

    while (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        // get key-value from current b-tree iterator
        memset(k, 0, trie_arg->chunksize);
        br = item->btree_it.next(k, v);
        if (item->leaf) {
            _free_leaf_key(k);
        } else {
            chunk = curkey.get() + (item->chunkno * trie_arg->chunksize);
            if (item->btree_it.btree.get_kv_ops()->cmp(
                        k, chunk, item->btree_it.btree.get_aux()) != 0) {
                // not exact match key .. the rest of string is not necessary anymore
                keylen = (item->chunkno + 1) * trie_arg->chunksize;
                HBTRIE_ITR_SET_MOVED(this);
            }
        }

        if (br == BTreeResult::BTREE_RESULT_FAIL) {
            // no more KV pair in the b-tree
            item->btree_it.reset();
            btreeit_list.erase(item_it);
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }

        if (flag & HBTRIE_PARTIAL_MATCH) {
            // in partial match mode, we don't read actual doc key,
            // and just store & return indexed part of key.
            memcpy(curkey.get() + (item->chunkno * trie_arg->chunksize),
                   k,
                   trie_arg->chunksize);
        }

        // check whether v points to doc or sub b-tree
        if (trie_arg->is_msb_set(v)) {
            // MSB is set -> sub b-tree

            // load sub b-tree and create new iterator for the b-tree
            trie_arg->clear_msb(v);
            bid = trie_arg->btree_kv_ops->value2bid(v);
            bid = _endian_decode(bid);
            btree.init_from_bid(trie_arg->btreeblk_handle,
                                trie_arg->btree_blk_ops,
                                trie_arg->btree_kv_ops,
                                trie_arg->btree_nodesize,
                                bid);

            // get sub b-tree's chunk number
            bmeta_data = mempool_alloc(trie_arg->btree_nodesize);
            bmeta_size = btree.read_meta({static_cast<uint8_t*>(bmeta_data),
                                          trie_arg->btree_nodesize});
            trie_arg->fetch_meta(bmeta_size, &hbmeta, bmeta_data);

            HBTrieIteratorItem item_new_val{};
            auto* item_new = &item_new_val;
            if (_is_leaf_btree(hbmeta.chunkno)) {
                fdb_custom_cmp_variable custom_cmp;

                if (trie_arg->map) { // custom cmp functions exist
                    if (!memcmp(trie_arg->last_map_chunk.data(),
                                curkey.get(),
                                trie_arg->chunksize)) {
                        // same custom function was used in the last call ..
                        // do nothing
                    } else {
                        // get cmp function corresponding to the key
                        custom_cmp = trie_arg->map(
                                curkey.get(), static_cast<void*>(trie_arg));
                        if (custom_cmp) {
                            memcpy(trie_arg->last_map_chunk.data(),
                                   curkey.get(),
                                   trie_arg->chunksize);
                            // set aux for _fdb_custom_cmp_wrap()
                            trie_arg->cmp_args.custom_cmp = custom_cmp;
                            trie_arg->aux = &trie_arg->cmp_args;
                        }
                    }
                }

                btree.set_kv_ops(trie_arg->btree_leaf_kv_ops);
                item_new->leaf = 1;
            } else {
                item_new->leaf = 0;
            }
            btree.set_aux(trie_arg->aux);
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            item_new->chunkno = hbmeta.chunkno;

            // Note: if user's key is exactly aligned to chunk size, then the
            //       dummy chunk will be a zero-filled value, and it is used
            //       as a key in the next level of B+tree. Hence, there will be
            //       no problem to assign the dummy chunk to the 'chunk' variable.
            if ((unsigned)((item_new->chunkno + 1) * trie_arg->chunksize) <=
                keylen) {
                // happen only once for the first call (for each level of b-trees)
                chunk = curkey.get() +
                        (item_new->chunkno * trie_arg->chunksize);
                if (item->chunkno+1 < item_new->chunkno) {
                    // skipped prefix exists
                    // Note: all skipped chunks should be compared using the default
                    //       cmp function
                    int i, offset_meta = 0, offset_key = 0, chunkcmp = 0;
                    for (i=item->chunkno+1; i<item_new->chunkno; ++i) {
                        offset_meta =
                                trie_arg->chunksize * (i - (item->chunkno + 1));
                        offset_key = trie_arg->chunksize * i;
                        chunkcmp = trie_arg->btree_kv_ops->cmp(
                                curkey.get() + offset_key,
                                (uint8_t*)hbmeta.prefix + offset_meta,
                                trie_arg->aux);
                        if (chunkcmp < 0) {
                            // start_key's prefix is smaller than the skipped prefix
                            // set smallest key for next B+tree
                            keylen = offset_key;
                            chunk = nullptr;
                            break;
                        }
                        if (chunkcmp > 0) {
                            // start_key's prefix is gerater than the skipped
                            // prefix we have to go back to parent B+tree and
                            // pick next entry
                            mempool_free(bmeta_data);
                            keylen = offset_key;
                            hr = HBTrieResult::HBTRIE_RESULT_FAIL;
                            HBTRIE_ITR_SET_MOVED(this);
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

            auto item_new_it =
                    btreeit_list.emplace(btreeit_list.end(), item_new_val);
            item_new = &(*item_new_it);

            if (item_new->leaf && chunk && trie_arg->chunksize > 0) {
                BTreeKVBuffer k_temp_storage{};
                uint8_t* k_temp = k_temp_storage.data();
                size_t _leaf_keylen, _leaf_keylen_raw = 0;

                _leaf_keylen =
                        keylen - (item_new->chunkno * trie_arg->chunksize);
                if (_leaf_keylen > 0) {
                    _leaf_keylen_raw =
                            trie_arg->reform_key_reverse(chunk, _leaf_keylen);
                }
                if ((int)_leaf_keylen_raw == -1) {
                    btreeit_list.erase(item_new_it);
                    return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
                if (_leaf_keylen_raw) {
                    _set_leaf_key(k_temp,
                                  {static_cast<const uint8_t*>(chunk),
                                   _leaf_keylen_raw});
                    item_new->btree_it.init(&btree, k_temp);
                    _free_leaf_key(k_temp);
                } else {
                    item_new->btree_it.init(&btree, nullptr);
                }
            } else {
                bool null_btree_init_key = false;
                if (!HBTRIE_ITR_IS_MOVED(this) && chunk &&
                    trie_arg->chunksize > 0 &&
                    ((uint64_t)item_new->chunkno + 1) * trie_arg->chunksize ==
                            keylen) {
                    // Next chunk is the last chunk of the current iterator key
                    // (happens only on iterator_init(), it internally calls next()).
                    BTreeKVBuffer k_temp_storage{};
                    uint8_t* k_temp = k_temp_storage.data();
                    k_temp[trie_arg->chunksize - 1] = trie_arg->chunksize;
                    if (!memcmp(k_temp, chunk, trie_arg->chunksize)) {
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
                    item_new->btree_it.init(&btree, nullptr);
                } else {
                    item_new->btree_it.init(&btree, chunk);
                }
            }

            if (hbmeta.value && chunk == nullptr) {
                // NULL key exists .. the smallest key in this tree .. return first
                offset = trie_arg->btree_kv_ops->value2bid(hbmeta.value);
                if (flag & HBTRIE_PARTIAL_MATCH) {
                    // return indexed key part only
                    *keylen_arg = (item->chunkno + 1) * trie_arg->chunksize;
                    memcpy(key_buf, curkey.get(), *keylen_arg);
                } else if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                    // read entire key from doc's meta
                    *keylen_arg = trie_arg->readkey(
                            trie_arg->doc_handle, offset, key_buf);
                    keylen = trie_arg->reform_key(
                            {static_cast<const uint8_t*>(key_buf), *keylen_arg},
                            curkey.get());
                    if ((int)keylen == -1) {
                        mempool_free(bmeta_data);
                        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                    }
                }
                memcpy(value_buf, &offset, trie_arg->valuelen);
                hr = HBTrieResult::HBTRIE_RESULT_SUCCESS;
            } else {
                hr = next_impl(
                        item_new_it, key_buf, keylen_arg, value_buf, flag);
            }
            mempool_free(bmeta_data);
            if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
                return hr;
            }

            // fail searching .. get back to parent tree
            // (this happens when the initial key is greater than
            // the largest key in the current tree (ITEM_NEW) ..
            // so return back to ITEM and retrieve next child)
            keylen = (item->chunkno + 1) * trie_arg->chunksize;

        } else {
            // MSB is not set -> doc
            // read entire key and return the doc offset
            offset = trie_arg->btree_kv_ops->value2bid(v);
            if (flag & HBTRIE_PARTIAL_MATCH) {
                // return indexed key part only
                *keylen_arg = (item->chunkno + 1) * trie_arg->chunksize;
                memcpy(key_buf, curkey.get(), *keylen_arg);
            } else if (!(flag & HBTRIE_PREFIX_MATCH_ONLY)) {
                // read entire key from doc's meta
                *keylen_arg = trie_arg->readkey(
                        trie_arg->doc_handle, offset, key_buf);
                keylen = trie_arg->reform_key(
                        {static_cast<const uint8_t*>(key_buf), *keylen_arg},
                        curkey.get());
                if ((int)keylen == -1) {
                    return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }
            }
            memcpy(value_buf, &offset, trie_arg->valuelen);

            return HBTrieResult::HBTRIE_RESULT_SUCCESS;
        }
    }

    return hr;
}

HBTrieResult HBTrieIterator::next(std::span<uint8_t> key_buf,
                                  size_t* keylen_arg,
                                  std::span<uint8_t> value_buf) {
    HBTrieResult hr;
    fdb_assert(value_buf.size() >= trie.get_valuelen(),
               value_buf.size(),
               trie.get_valuelen());

    if (HBTRIE_ITR_IS_FWD(this) && HBTRIE_ITR_IS_FAILED(this)) {
        return HBTrieResult::HBTRIE_RESULT_FAIL;
    }

    hr = next_impl(btreeit_list.begin(),
                   key_buf.data(),
                   keylen_arg,
                   value_buf.data(),
                   0x0);
    HBTRIE_ITR_SET_FWD(this);
    if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        // The key is copied (or read) into key_buf without a bound, so
        // catch a too small buffer instead of silently corrupting memory.
        fdb_assert(*keylen_arg <= key_buf.size(), *keylen_arg, key_buf.size());
        HBTRIE_ITR_CLR_FAILED(this);
        HBTRIE_ITR_SET_MOVED(this);
    } else {
        HBTRIE_ITR_SET_FAILED(this);
    }
    return hr;
}

HBTrieResult HBTrieIterator::next_value_only(std::span<uint8_t> value_buf) {
    HBTrieResult hr;
    fdb_assert(value_buf.size() >= trie.get_valuelen(),
               value_buf.size(),
               trie.get_valuelen());

    if (!curkey)
        return HBTrieResult::HBTRIE_RESULT_FAIL;

    hr = next_impl(btreeit_list.begin(),
                   nullptr,
                   nullptr,
                   value_buf.data(),
                   HBTRIE_PREFIX_MATCH_ONLY);
    if (hr != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        // this iterator reaches the end of hb-trie
        curkey.reset();
    }
    return hr;
}

void HBTrie::btree_cascaded_update(std::list<BtreeListItem>& btreelist,
                                   void* key,
                                   int free_opt) {
    bid_t bid_new, _bid;

    fdb_assert(!btreelist.empty(), this, btreelist.size());

    //3 cascaded update of each b-tree from leaf to root
    auto child_it = btreelist.rbegin();
    auto parent_it = std::next(child_it);

    while (parent_it != btreelist.rend()) {
        if (parent_it->child_rootbid != child_it->btree.get_root_bid()) {
            // root node of child sub-tree has been moved to another block
            // update parent sub-tree
            bid_new = child_it->btree.get_root_bid();
            _bid = _endian_encode(bid_new);
            set_msb((void*)&_bid);
            parent_it->btree.insert(
                    (uint8_t*)key + (parent_it->chunkno * chunksize),
                    (void*)&_bid);
        }
        child_it = parent_it;
        ++parent_it;
    }

    // update trie root bid
    root_bid = btreelist.front().btree.get_root_bid();

    if (free_opt) {
        btreelist.clear();
    }
}

HBTrieResult HBTrie::find_impl(void* key,
                               int keylen,
                               void* valuebuf,
                               std::list<BtreeListItem>* btreelist,
                               uint8_t flag_arg) {
    int nchunk;
    int rawkeylen;
    int prevchunkno, curchunkno, cpt_node = 0;
    BTree* btree = nullptr;
    BTree btree_static;
    BTreeResult r;
    HBTrieMeta hbmeta;
    metasize_t meta_size = 0;
    BtreeListItem* btreeitem = nullptr;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    std::span<uint8_t> buf_storage = get_node_buffer();
    uint8_t* buf = buf_storage.data();
    BTreeKVBuffer btree_value_storage{};
    uint8_t* btree_value = btree_value_storage.data();
    void* chunk = nullptr;
    fdb_custom_cmp_variable custom_cmp;
    bid_t bid_new;
    nchunk = get_nchunk(key, keylen);

    curchunkno = 0;

    if (map) { // custom cmp functions exist
        if (!memcmp(last_map_chunk.data(), key, chunksize)) {
            // same custom function was used in the last call .. do nothing
        } else {
            // get cmp function corresponding to the key
            custom_cmp = map(key, (void*)this);
            if (custom_cmp) { // custom cmp function matches .. turn on leaf
                              // b+tree mode
                memcpy(last_map_chunk.data(), key, chunksize);
                // set aux for _fdb_custom_cmp_wrap()
                cmp_args.custom_cmp = custom_cmp;
                aux = &cmp_args;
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

    if (root_bid == BLK_NOT_FOUND) {
        // retrieval fail
        return HBTrieResult::HBTRIE_RESULT_FAIL;
    }
    // read from root_bid
    r = btree->init_from_bid(btreeblk_handle,
                             btree_blk_ops,
                             btree_kv_ops,
                             btree_nodesize,
                             root_bid);
    if (r != BTreeResult::BTREE_RESULT_SUCCESS) {
        return HBTrieResult::HBTRIE_RESULT_FAIL;
    }
    btree->set_aux(aux);
    if (btree->get_ksize() != chunksize || btree->get_vsize() != valuelen) {
        if (((chunksize << 4) | valuelen) == btree->get_ksize()) {
            // this is an old meta format
            return HBTrieResult::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
        }
        // B+tree root node is corrupted.
        return HBTrieResult::HBTRIE_RESULT_INDEX_CORRUPTED;
    }

    while (curchunkno < nchunk) {
        // get current chunk number
        meta_size = btree->read_meta(buf_storage);
        fetch_meta(meta_size, &hbmeta, buf);
        prevchunkno = curchunkno;
        if (_is_leaf_btree(hbmeta.chunkno)) {
            cpt_node = 1;
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            btree->set_kv_ops(btree_leaf_kv_ops);
        }
        curchunkno = hbmeta.chunkno;

        if (btreelist) {
            btreeitem->chunkno = curchunkno;
            btreeitem->leaf = cpt_node;
        }

        //3 check whether there are skipped prefixes.
        if (curchunkno - prevchunkno > 1) {
            fdb_assert(hbmeta.prefix != nullptr, hbmeta.prefix, this);
            // prefix comparison (find the first different chunk)
            int diffchunkno = find_diff_chunk(
                    hbmeta.prefix,
                    (uint8_t*)key + (chunksize * (prevchunkno + 1)),
                    0,
                    curchunkno - (prevchunkno + 1));
            if (diffchunkno < curchunkno - (prevchunkno+1)) {
                // prefix does not match -> retrieval fail
                return HBTrieResult::HBTRIE_RESULT_FAIL;
            }
        }

        //3 search b-tree using current chunk (or postfix)
        rawkeylen = reform_key_reverse(key, keylen);
        if (rawkeylen == -1)
            return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;

        if ((cpt_node && rawkeylen == curchunkno * chunksize) ||
            (!cpt_node && nchunk == curchunkno)) {
            // KEY is exactly same as tree's prefix .. return value in metasection
            if (hbmeta.value && valuelen > 0) {
                memcpy(valuebuf, hbmeta.value, valuelen);
            }
            return HBTrieResult::HBTRIE_RESULT_SUCCESS;
        }
        chunk = (uint8_t*)key + curchunkno * chunksize;
        if (cpt_node) {
            // leaf b-tree
            size_t rawchunklen = reform_key_reverse(
                    chunk, (nchunk - curchunkno) * chunksize);
            if ((int)rawchunklen == -1)
                return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;

            _set_leaf_key(k, {static_cast<const uint8_t*>(chunk), rawchunklen});
            r = btree->find(k, btree_value);
            _free_leaf_key(k);
        } else {
            r = btree->find(chunk, btree_value);
        }

        if (r == BTreeResult::BTREE_RESULT_FAIL) {
            // retrieval fail
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }
        // same chunk exists
        if (flag_arg & HBTRIE_PARTIAL_MATCH && curchunkno + 1 == nchunk - 1) {
            // partial match mode & the last meaningful chunk
            // return btree value
            memcpy(valuebuf, btree_value, valuelen);
            return HBTrieResult::HBTRIE_RESULT_SUCCESS;
        }

        // check whether the value points to sub-tree or document
        // check MSB
        if (is_msb_set(btree_value)) {
            // this is BID of b-tree node (by clearing MSB)
            clear_msb(btree_value);
            bid_new = btree_kv_ops->value2bid(btree_value);
            bid_new = _endian_decode(bid_new);

            if (btreelist) {
                btreeitem->child_rootbid = bid_new;
                btreeitem = &btreelist->emplace_back();
                btree = &btreeitem->btree;
            }

            // fetch sub-tree
            r = btree->init_from_bid(btreeblk_handle,
                                     btree_blk_ops,
                                     btree_kv_ops,
                                     btree_nodesize,
                                     bid_new);
            if (r != BTreeResult::BTREE_RESULT_SUCCESS) {
                return HBTrieResult::HBTRIE_RESULT_FAIL;
            }
            btree->set_aux(aux);
        } else {
            // this is offset of document (as it is), read entire key
            uint32_t docrawkeylen, dockeylen;
            uint64_t offset;
            int docnchunk, diffchunkno;

            HBTrieResult result = HBTrieResult::HBTRIE_RESULT_SUCCESS;

            // get offset value from btree_value
            offset = btree_kv_ops->value2bid(btree_value);
            if (!(flag_arg & HBTRIE_PREFIX_MATCH_ONLY)) {
                // read entire key
                auto [docrawkey, dockey] = get_doc_key_buffers();
                docrawkeylen = readkey(doc_handle, offset, docrawkey);
                dockeylen = reform_key({docrawkey, docrawkeylen}, dockey);
                if ((int)dockeylen == -1) {
                    return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
                }

                // find first different chunk
                docnchunk = get_nchunk(dockey, dockeylen);

                if (docnchunk == nchunk) {
                    diffchunkno =
                            find_diff_chunk(key, dockey, curchunkno, nchunk);
                    if (diffchunkno == nchunk) {
                        // success
                        memcpy(valuebuf, btree_value, valuelen);
                    } else {
                        result = HBTrieResult::HBTRIE_RESULT_FAIL;
                    }
                } else {
                    result = HBTrieResult::HBTRIE_RESULT_FAIL;
                }
            } else {
                // just return value
                memcpy(valuebuf, btree_value, valuelen);
            }

            return result;
        }
    }

    return HBTrieResult::HBTRIE_RESULT_FAIL;
}

HBTrieResult HBTrie::find(std::span<const uint8_t> rawkey,
                          std::span<uint8_t> valuebuf) {
    fdb_assert(valuebuf.size() >= valuelen, valuebuf.size(), valuelen);
    int nchunk = get_nchunk_raw(rawkey.size());
    uint8_t* key = get_key_buffer(nchunk * chunksize);
    int keylen;

    keylen = reform_key(rawkey, key);
    if (keylen == -1){
        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    return find_impl(key, keylen, valuebuf.data(), nullptr, 0x0);
}

HBTrieResult HBTrie::find_offset(std::span<const uint8_t> rawkey,
                                 std::span<uint8_t> valuebuf) {
    fdb_assert(valuebuf.size() >= valuelen, valuebuf.size(), valuelen);
    int nchunk = get_nchunk_raw(rawkey.size());
    uint8_t* key = get_key_buffer(nchunk * chunksize);
    int keylen;

    keylen = reform_key(rawkey, key);
    if (keylen == -1){
        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    return find_impl(
            key, keylen, valuebuf.data(), nullptr, HBTRIE_PREFIX_MATCH_ONLY);
}

HBTrieResult HBTrie::find_partial(std::span<const uint8_t> rawkey,
                                  std::span<uint8_t> valuebuf) {
    fdb_assert(valuebuf.size() >= valuelen, valuebuf.size(), valuelen);
    int nchunk = get_nchunk_raw(rawkey.size());
    uint8_t* key = get_key_buffer(nchunk * chunksize);
    int keylen;

    keylen = reform_key(rawkey, key);
    if (keylen == -1){
        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    return find_impl(
            key, keylen, valuebuf.data(), nullptr, HBTRIE_PARTIAL_MATCH);
}

HBTrieResult HBTrie::remove_impl(std::span<const uint8_t> rawkey,
                                 uint8_t flag_arg) {
    int rawkeylen = static_cast<int>(rawkey.size());
    int nchunk = get_nchunk_raw(rawkey.size());
    int keylen;
    uint8_t* key = get_key_buffer(nchunk * chunksize);
    BTreeKVBuffer valuebuf_storage{};
    uint8_t* valuebuf = valuebuf_storage.data();
    HBTrieResult r;
    BTreeResult br = BTreeResult::BTREE_RESULT_SUCCESS;
    std::list<BtreeListItem> btreelist;
    BtreeListItem* btreeitem;

    keylen = reform_key(rawkey, key);
    if (keylen == -1){
        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }

    r = find_impl(key, keylen, valuebuf, &btreelist, flag_arg);

    if (r == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        fdb_assert(!btreelist.empty(), this, flag_arg);

        btreeitem = &btreelist.back();
        if (btreeitem &&
            ((btreeitem->leaf && rawkeylen == btreeitem->chunkno * chunksize) ||
             (!(btreeitem->leaf) && nchunk == btreeitem->chunkno))) {
            // key is exactly same as b-tree's prefix .. remove from metasection
            HBTrieMeta hbmeta;
            metasize_t meta_size = 0;
            HBMetaOpt opt;
            std::span<uint8_t> buf_storage = get_node_buffer();
            uint8_t* buf = buf_storage.data();

            meta_size = btreeitem->btree.read_meta(buf_storage);
            fetch_meta(meta_size, &hbmeta, buf);

            opt = (_is_leaf_btree(hbmeta.chunkno))?(HBMETA_LEAF):(HBMETA_NORMAL);

            // remove value from metasection
            store_meta(&meta_size,
                       _get_chunkno(hbmeta.chunkno),
                       opt,
                       hbmeta.prefix,
                       hbmeta.prefix_len,
                       nullptr,
                       buf);
            btreeitem->btree.update_meta({buf, meta_size});
        } else {
            if (btreeitem && btreeitem->leaf) {
                // leaf b-tree
                BTreeKVBuffer k_storage{};
                uint8_t* k = k_storage.data();
                _set_leaf_key(
                        k,
                        {key + (btreeitem->chunkno * chunksize),
                         static_cast<size_t>(rawkeylen - (btreeitem->chunkno *
                                                          chunksize))});
                br = btreeitem->btree.remove(k);
                _free_leaf_key(k);
            } else if (btreeitem) {
                // normal b-tree
                br = btreeitem->btree.remove(key +
                                             (chunksize * btreeitem->chunkno));
            }
            if (br == BTreeResult::BTREE_RESULT_FAIL) {
                r = HBTrieResult::HBTRIE_RESULT_FAIL;
            }
        }
        btree_cascaded_update(btreelist, key, 1);
    }

    return r;
}

HBTrieResult HBTrie::remove(std::span<const uint8_t> rawkey) {
    return remove_impl(rawkey, 0x0);
}

HBTrieResult HBTrie::remove_partial(std::span<const uint8_t> rawkey) {
    return remove_impl(rawkey, HBTRIE_PARTIAL_MATCH);
}

struct KeyItem {
    std::vector<uint8_t> key;
    std::vector<uint8_t> value;
};

HBTrieResult HBTrie::extend_leaf_tree(std::list<BtreeListItem>& btreelist,
                                      BtreeListItem* btreeitem,
                                      void* pre_str,
                                      size_t pre_str_len) {
    std::list<KeyItem> keys;
    KeyItem* smallest = nullptr;
    BTreeIterator it;
    BTree new_btree;
    metasize_t meta_size = 0;
    HBTrieMeta hbmeta;
    BTreeResult br;
    void *prefix = nullptr, *meta_value = nullptr;
    // Not zeroed: the key is copied into it before it is used
    auto key_str_buf = std::make_unique_for_overwrite<uint8_t[]>( // NOLINT
            HBTRIE_MAX_KEYLEN);
    uint8_t* key_str = key_str_buf.get();
    BTreeKVBuffer key_buf_storage{};
    uint8_t* key_buf = key_buf_storage.data();
    BTreeKVBuffer value_buf_storage{};
    uint8_t* value_buf = value_buf_storage.data();
    std::vector<uint8_t> buf_storage(btree_nodesize);
    uint8_t* buf = buf_storage.data();
    size_t minchunkno = 0, chunksize_arg;

    chunksize_arg = chunksize;

    // fetch metadata
    meta_size = btreeitem->btree.read_meta(buf_storage);
    fetch_meta(meta_size, &hbmeta, buf);

    // scan all keys
    memset(key_buf, 0, chunksize_arg);
    minchunkno = 0;

    br = it.init(&btreeitem->btree, nullptr);
    while (br == BTreeResult::BTREE_RESULT_SUCCESS) {
        // get key
        if ((br = it.next(key_buf, value_buf)) ==
            BTreeResult::BTREE_RESULT_FAIL) {
            break;
        }

        // insert into list
        auto& item = keys.emplace_back();
        const auto leaf_key = _get_leaf_key(key_buf);
        item.key.assign(leaf_key.begin(), leaf_key.end());
        _free_leaf_key(key_buf);
        item.value.assign(value_buf, value_buf + valuelen);

        if (hbmeta.value == nullptr) {
            // check common prefix
            if (prefix == nullptr) {
                // initialize
                prefix = item.key.data();
                minchunkno = item.key.size() / chunksize_arg;
            } else {
                // update the length of common prefix
                minchunkno = find_diff_chunk(
                        prefix,
                        item.key.data(),
                        0,
                        std::min(item.key.size() / chunksize_arg, minchunkno));
            }

            // update smallest (shortest) key
            if (smallest == nullptr || item.key.size() < smallest->key.size()) {
                smallest = &item;
            }
        }
    }
    it.reset();

    // construct new (non-leaf) b-tree
    if (hbmeta.value) {
        // insert tree's prefix into the list
        auto& item = keys.emplace_back();
        auto* val_bytes = static_cast<uint8_t*>(hbmeta.value);
        item.value.assign(val_bytes, val_bytes + valuelen);

        meta_value = nullptr;
        smallest = nullptr;
    } else {
        if (smallest) {
            if (minchunkno > 0 &&
                (size_t)get_nchunk_raw(smallest->key.size()) == minchunkno) {
                meta_value = smallest->value.data();
            } else {
                smallest = nullptr;
            }
        }
    }
    store_meta(&meta_size,
               _get_chunkno(hbmeta.chunkno) + minchunkno,
               HBMETA_NORMAL,
               prefix,
               minchunkno * chunksize_arg,
               meta_value,
               buf);

    new_btree.init(btreeblk_handle,
                   btree_blk_ops,
                   btree_kv_ops,
                   btree_nodesize,
                   chunksize_arg,
                   valuelen,
                   0x0,
                   {buf, meta_size});
    new_btree.set_aux(aux);

    // reset BTREEITEM
    btreeitem->btree = new_btree;
    btreeitem->chunkno = _get_chunkno(hbmeta.chunkno) + minchunkno;
    btreeitem->leaf = 0;

    btree_cascaded_update(btreelist, pre_str, 1);

    // insert all keys
    memcpy(key_str, pre_str, pre_str_len);
    for (auto& item : keys) {
        if (&item != smallest) {
            if (!item.key.empty()) {
                memcpy(key_str + pre_str_len, item.key.data(), item.key.size());
            }
            if (insert({key_str, pre_str_len + item.key.size()},
                       item.value,
                       {value_buf, valuelen}) ==
                HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
            }
        }
    }
    return HBTrieResult::HBTRIE_RESULT_SUCCESS;
}

// suppose that VALUE and OLDVALUE_OUT are based on the same endian in hb+trie
enum { HBTRIE_PARTIAL_UPDATE = (0x1) };
std::span<uint8_t> HBTrie::get_node_buffer() {
    if (node_scratch.size() != btree_nodesize) {
        node_scratch.resize(btree_nodesize);
    }
    return node_scratch;
}

uint8_t* HBTrie::get_key_buffer(size_t size) {
    if (key_scratch.size() < size) {
        key_scratch.resize(size);
    }
    return key_scratch.data();
}

std::pair<uint8_t*, uint8_t*> HBTrie::get_doc_key_buffers() {
    if (doc_rawkey_scratch.empty()) {
        doc_rawkey_scratch.resize(HBTRIE_MAX_KEYLEN);
        doc_key_scratch.resize(HBTRIE_MAX_KEYLEN);
    }
    return {doc_rawkey_scratch.data(), doc_key_scratch.data()};
}

HBTrieResult HBTrie::insert_impl(std::span<const uint8_t> rawkey,
                                 void* value,
                                 void* oldvalue_out,
                                 uint8_t flag_arg) {
    int rawkeylen = static_cast<int>(rawkey.size());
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
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();

    std::list<BtreeListItem> btreelist;
    BtreeListItem *btreeitem, *btreeitem_new;
    HBTrieResult ret_result = HBTrieResult::HBTRIE_RESULT_SUCCESS;
    BTreeResult r;
    BTreeKVOps* kv_ops;

    HBTrieMeta hbmeta;
    metasize_t meta_size = 0;
    HBMetaOpt opt;
    fdb_custom_cmp_variable custom_cmp;

    nchunk = get_nchunk_raw(rawkey.size());

    uint8_t* key = get_key_buffer(nchunk * chunksize);
    std::span<uint8_t> buf_storage = get_node_buffer();
    uint8_t* buf = buf_storage.data();
    BTreeKVBuffer btree_value_storage{};
    uint8_t* btree_value = btree_value_storage.data();
    void *chunk, *chunk_new;
    bid_t bid_new, _bid;

    curchunkno = 0;
    keylen = reform_key(rawkey, key);
    if (keylen == -1){
        return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
    }
    (void)keylen;

    if (map) { // custom cmp functions exist
        if (!memcmp(last_map_chunk.data(), key, chunksize)) {
            // same custom function was used in the last call .. leaf b+tree
            leaf_cond = 1;
        } else {
            // get cmp function corresponding to the key
            custom_cmp = map(key, (void*)this);
            if (custom_cmp) {
                // custom cmp function matches .. turn on leaf b+tree mode
                leaf_cond = 1;
                memcpy(last_map_chunk.data(), key, chunksize);
                // set aux for _fdb_custom_cmp_wrap()
                cmp_args.custom_cmp = custom_cmp;
                aux = &cmp_args;
            }
        }
    }

    // btreeitem for root btree
    btreeitem = &btreelist.emplace_back();

    if (root_bid == BLK_NOT_FOUND) {
        // create root b-tree
        store_meta(&meta_size, 0, HBMETA_NORMAL, nullptr, 0, nullptr, buf);
        r = btreeitem->btree.init(btreeblk_handle,
                                  btree_blk_ops,
                                  btree_kv_ops,
                                  btree_nodesize,
                                  chunksize,
                                  valuelen,
                                  0x0,
                                  {buf, meta_size});
        if (r != BTreeResult::BTREE_RESULT_SUCCESS) {
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }
    } else {
        // read from root_bid
        r = btreeitem->btree.init_from_bid(btreeblk_handle,
                                           btree_blk_ops,
                                           btree_kv_ops,
                                           btree_nodesize,
                                           root_bid);
        if (r != BTreeResult::BTREE_RESULT_SUCCESS) {
            return HBTrieResult::HBTRIE_RESULT_FAIL;
        }
        if (btreeitem->btree.get_ksize() != chunksize ||
            btreeitem->btree.get_vsize() != valuelen) {
            if (((chunksize << 4) | valuelen) == btreeitem->btree.get_ksize()) {
                // this is an old meta format
                return HBTrieResult::HBTRIE_RESULT_INDEX_VERSION_NOT_SUPPORTED;
            }
            // B+tree root node is corrupted.
            return HBTrieResult::HBTRIE_RESULT_INDEX_CORRUPTED;
        }
    }
    btreeitem->btree.set_aux(aux);

    // set 'oldvalue_out' to 0xff..
    if (oldvalue_out) {
        memset(oldvalue_out, 0xff, valuelen);
    }

    while (curchunkno < nchunk) {
        // get current chunk number
        meta_size = btreeitem->btree.read_meta(buf_storage);
        fetch_meta(meta_size, &hbmeta, buf);
        prevchunkno = curchunkno;
        if (_is_leaf_btree(hbmeta.chunkno)) {
            cpt_node = 1;
            hbmeta.chunkno = _get_chunkno(hbmeta.chunkno);
            btreeitem->btree.set_kv_ops(btree_leaf_kv_ops);
        }
        btreeitem->chunkno = curchunkno = hbmeta.chunkno;

        //3 check whether there is skipped prefix
        if (curchunkno - prevchunkno > 1) {
            // prefix comparison (find the first different chunk)
            int diffchunkno =
                    find_diff_chunk(hbmeta.prefix,
                                    key + (chunksize * (prevchunkno + 1)),
                                    0,
                                    curchunkno - (prevchunkno + 1));
            if (diffchunkno < curchunkno - (prevchunkno+1)) {
                //3 3. create sub-tree between parent and child tree

                // metadata (prefix) update in btreeitem->btree
                int new_prefixlen =
                        chunksize *
                        (curchunkno - (prevchunkno + 1) - (diffchunkno + 1));
                // backup old prefix
                int old_prefixlen = hbmeta.prefix_len;
                std::vector<uint8_t> old_prefix_storage(old_prefixlen);
                uint8_t* old_prefix = old_prefix_storage.data();
                memcpy(old_prefix, hbmeta.prefix, old_prefixlen);

                if (new_prefixlen > 0) {
                    std::vector<uint8_t> new_prefix_storage(new_prefixlen);
                    uint8_t* new_prefix = new_prefix_storage.data();
                    memcpy(new_prefix,
                           (uint8_t*)hbmeta.prefix +
                                   (chunksize * (diffchunkno + 1)),
                           new_prefixlen);
                    store_meta(&meta_size,
                               curchunkno,
                               HBMETA_NORMAL,
                               new_prefix,
                               new_prefixlen,
                               hbmeta.value,
                               buf);
                } else {
                    store_meta(&meta_size,
                               curchunkno,
                               HBMETA_NORMAL,
                               nullptr,
                               0,
                               hbmeta.value,
                               buf);
                }
                // update metadata for old b-tree
                btreeitem->btree.update_meta({buf, meta_size});

                // split prefix and create new sub-tree
                store_meta(&meta_size,
                           prevchunkno + diffchunkno + 1,
                           HBMETA_NORMAL,
                           old_prefix,
                           diffchunkno * chunksize,
                           nullptr,
                           buf);

                // create new b-tree (inserted right before btreeitem)
                btreeitem_new =
                        &(*btreelist.emplace(std::prev(btreelist.end())));
                btreeitem_new->chunkno = prevchunkno + diffchunkno + 1;
                r = btreeitem_new->btree.init(btreeblk_handle,
                                              btree_blk_ops,
                                              btree_kv_ops,
                                              btree_nodesize,
                                              chunksize,
                                              valuelen,
                                              0x0,
                                              {buf, meta_size});
                if (r != BTreeResult::BTREE_RESULT_SUCCESS) {
                    return HBTrieResult::HBTRIE_RESULT_FAIL;
                }
                btreeitem_new->btree.set_aux(aux);

                // insert chunk for 'key'
                chunk_new = key + (prevchunkno + diffchunkno + 1) * chunksize;
                r = btreeitem_new->btree.insert(chunk_new, value);
                if (r == BTreeResult::BTREE_RESULT_FAIL) {
                    return HBTrieResult::HBTRIE_RESULT_FAIL;
                }
                // insert chunk for existing btree
                chunk_new = old_prefix + diffchunkno * chunksize;
                bid_new = btreeitem->btree.get_root_bid();
                btreeitem_new->child_rootbid = bid_new;
                // set MSB
                _bid = _endian_encode(bid_new);
                set_msb((void*)&_bid);
                r = btreeitem_new->btree.insert(chunk_new, (void*)&_bid);
                if (r == BTreeResult::BTREE_RESULT_FAIL) {
                    return HBTrieResult::HBTRIE_RESULT_FAIL;
                }

                break;
            }
        }

        //3 search b-tree using current chunk
        if ((cpt_node && rawkeylen == curchunkno * chunksize) ||
            (!cpt_node && nchunk == curchunkno)) {
            // KEY is exactly same as tree's prefix .. insert into metasection
            store_meta(&meta_size,
                       curchunkno,
                       (cpt_node) ? (HBMETA_LEAF) : (HBMETA_NORMAL),
                       hbmeta.prefix,
                       (curchunkno - prevchunkno - 1) * chunksize,
                       value,
                       buf);
            btreeitem->btree.update_meta({buf, meta_size});
            break;
        }
        chunk = key + curchunkno * chunksize;
        if (cpt_node) {
            // leaf b-tree
            _set_leaf_key(k,
                          {static_cast<const uint8_t*>(chunk),
                           static_cast<size_t>(rawkeylen -
                                               (curchunkno * chunksize))});
            r = btreeitem->btree.find(k, btree_value);
            _free_leaf_key(k);
        } else {
            r = btreeitem->btree.find(chunk, btree_value);
        }

        if (r == BTreeResult::BTREE_RESULT_FAIL) {
            //3 1. normal insert: same chunk does not exist -> just insert
            if (flag_arg & HBTRIE_PARTIAL_UPDATE) {
                // partial update doesn't allow inserting a new key
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                break; // while loop
            }

            if (cpt_node) {
                // leaf b-tree
                _set_leaf_key(k,
                              {static_cast<const uint8_t*>(chunk),
                               static_cast<size_t>(rawkeylen -
                                                   (curchunkno * chunksize))});
                r = btreeitem->btree.insert(k, value);
                if (r == BTreeResult::BTREE_RESULT_FAIL) {
                    _free_leaf_key(k);
                    ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                    break; // while loop
                }
                _free_leaf_key(k);

                if (btreeitem->btree.get_height() > leaf_height_limit) {
                    // height growth .. extend!
                    extend_leaf_tree(
                            btreelist, btreeitem, key, curchunkno * chunksize);
                    return ret_result;
                }
            } else {
                r = btreeitem->btree.insert(chunk, value);
                if (r == BTreeResult::BTREE_RESULT_FAIL) {
                    ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                }
            }
            break; // while loop
        }

        // same chunk already exists
        if (flag_arg & HBTRIE_PARTIAL_UPDATE && curchunkno + 1 == nchunk - 1) {
            // partial update mode & the last meaningful chunk
            // update the local btree value
            if (oldvalue_out) {
                memcpy(oldvalue_out, btree_value, valuelen);
            }
            // assume that always normal b-tree
            r = btreeitem->btree.insert(chunk, value);
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
            } else {
                ret_result = HBTrieResult::HBTRIE_RESULT_SUCCESS;
            }
            break;
        }

        // check whether the value points to sub-tree or document
        // check MSB
        if (is_msb_set(btree_value)) {
            // this is BID of b-tree node (by clearing MSB)
            clear_msb(btree_value);
            bid_new = btree_kv_ops->value2bid(btree_value);
            bid_new = _endian_decode(bid_new);
            btreeitem->child_rootbid = bid_new;
            //3 traverse to the sub-tree
            // fetch sub-tree
            btreeitem = &btreelist.emplace_back();

            r = btreeitem->btree.init_from_bid(btreeblk_handle,
                                               btree_blk_ops,
                                               btree_kv_ops,
                                               btree_nodesize,
                                               bid_new);
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
            }
            btreeitem->btree.set_aux(aux);
            continue;
        }

        // this is offset of document (as it is)
        // create new sub-tree

        uint32_t docrawkeylen, dockeylen, minrawkeylen;
        uint64_t offset;
        int docnchunk, minchunkno, newchunkno, diffchunkno;

        // get offset value from btree_value
        offset = btree_kv_ops->value2bid(btree_value);

        // read entire key (into the trie's scratch buffers, as they are
        // too large to allocate for every insert)
        auto [docrawkey, dockey] = get_doc_key_buffers();
        docrawkeylen = readkey(doc_handle, offset, docrawkey);
        dockeylen = reform_key({docrawkey, docrawkeylen}, dockey);
        if ((int)dockeylen == -1){
            return HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR;
        }
        // find first different chunk
        docnchunk = get_nchunk(dockey, dockeylen);

        if (flag & HBTRIE_FLAG_COMPACT || leaf_cond) {
            // optimization mode
            // Note: custom cmp function doesn't support key
            //       longer than a block size.

            // newchunkno doesn't matter to leaf B+tree,
            // since leaf B+tree can't create sub-tree.
            newchunkno = curchunkno+1;
            minchunkno = std::min(_l2c(this, rawkeylen),
                                  _l2c(this, (int)docrawkeylen));
            minrawkeylen = std::min(rawkeylen, (int)docrawkeylen);

            if (curchunkno == 0) {
                // root B+tree
                diffchunkno = find_diff_chunk(
                        const_cast<uint8_t*>(rawkey.data()),
                        docrawkey,
                        curchunkno,
                        minchunkno -
                                ((minrawkeylen % chunksize == 0) ? (0) : (1)));
                if (rawkeylen == (int)docrawkeylen && diffchunkno+1 == minchunkno) {
                    if (!memcmp(rawkey.data(), docrawkey, rawkeylen)) {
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
                BTreeKVBuffer k_doc_storage{};
                uint8_t* k_doc = k_doc_storage.data();
                _set_leaf_key(k,
                              {static_cast<const uint8_t*>(chunk),
                               static_cast<size_t>(rawkeylen -
                                                   (curchunkno * chunksize))});
                _set_leaf_key(k_doc,
                              {static_cast<const uint8_t*>(docrawkey) +
                                       (curchunkno * chunksize),
                               static_cast<size_t>(docrawkeylen -
                                                   (curchunkno * chunksize))});
                if (btree_leaf_kv_ops->cmp(k, k_doc, aux) == 0) {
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
            kv_ops = btree_leaf_kv_ops;
        } else {
            // original mode
            minchunkno = std::min(nchunk, docnchunk);
            newchunkno = diffchunkno =
                    find_diff_chunk(key, dockey, curchunkno, minchunkno);
            opt = HBMETA_NORMAL;
            kv_ops = btree_kv_ops;
        }

        // one key is substring of the other key
        if (minchunkno == diffchunkno && docnchunk == nchunk) {
            //3 same key!! .. update the value
            if (oldvalue_out) {
                memcpy(oldvalue_out, btree_value, valuelen);
            }
            if (cpt_node) {
                // leaf b-tree
                _set_leaf_key(k,
                              {static_cast<const uint8_t*>(chunk),
                               static_cast<size_t>(rawkeylen -
                                                   (curchunkno * chunksize))});
                r = btreeitem->btree.insert(k, value);
                _free_leaf_key(k);
            } else {
                // normal b-tree
                r = btreeitem->btree.insert(chunk, value);
            }
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
            } else {
                ret_result = HBTrieResult::HBTRIE_RESULT_SUCCESS;
            }

            break;
        }

        // different key
        while (btree_nodesize > HBTRIE_HEADROOM &&
               (newchunkno - curchunkno) * chunksize >
                       (int)btree_nodesize - HBTRIE_HEADROOM) {
            // prefix is too long .. we have to split it
            fdb_assert(opt == HBMETA_NORMAL, opt, this);
            int midchunkno;
            midchunkno =
                    curchunkno + (btree_nodesize - HBTRIE_HEADROOM) / chunksize;
            store_meta(&meta_size,
                       midchunkno,
                       opt,
                       key + (chunksize * (curchunkno + 1)),
                       (midchunkno - (curchunkno + 1)) * chunksize,
                       nullptr,
                       buf);

            btreeitem_new = &btreelist.emplace_back();
            btreeitem_new->chunkno = midchunkno;
            r = btreeitem_new->btree.init(btreeblk_handle,
                                          btree_blk_ops,
                                          kv_ops,
                                          btree_nodesize,
                                          chunksize,
                                          valuelen,
                                          0x0,
                                          {buf, meta_size});
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                return HBTrieResult::HBTRIE_RESULT_FAIL;
            }

            btreeitem_new->btree.set_aux(aux);
            btreeitem_new->child_rootbid = BLK_NOT_FOUND;

            // insert new btree's bid into the previous btree
            bid_new = btreeitem_new->btree.get_root_bid();
            btreeitem->child_rootbid = bid_new;
            _bid = _endian_encode(bid_new);
            set_msb((void*)&_bid);
            r = btreeitem->btree.insert(chunk, &_bid);
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                break;
            }

            // switch & go to the next tree
            chunk = key + midchunkno * chunksize;
            curchunkno = midchunkno;
            btreeitem = btreeitem_new;
        } // 2nd while

        if (ret_result != HBTrieResult::HBTRIE_RESULT_SUCCESS) {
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

            store_meta(&meta_size,
                       newchunkno,
                       opt,
                       key + (chunksize * (curchunkno + 1)),
                       (newchunkno - (curchunkno + 1)) * chunksize,
                       value_short,
                       buf);

            btreeitem_new = &btreelist.emplace_back();
            btreeitem_new->chunkno = newchunkno;
            r = btreeitem_new->btree.init(btreeblk_handle,
                                          btree_blk_ops,
                                          kv_ops,
                                          btree_nodesize,
                                          chunksize,
                                          valuelen,
                                          0x0,
                                          {buf, meta_size});
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                break;
            }
            btreeitem_new->btree.set_aux(aux);

            chunk_new = (uint8_t*)key_long + newchunkno * chunksize;

            if (opt == HBMETA_LEAF) {
                // optimization mode
                _set_leaf_key(k,
                              {static_cast<const uint8_t*>(chunk_new),
                               static_cast<size_t>(rawkeylen_long -
                                                   (newchunkno * chunksize))});
                r = btreeitem_new->btree.insert(k, value_long);
                if (r == BTreeResult::BTREE_RESULT_FAIL) {
                    ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                }
                _free_leaf_key(k);
            } else {
                // normal mode
                r = btreeitem_new->btree.insert(chunk_new, value_long);
                if (r == BTreeResult::BTREE_RESULT_FAIL) {
                    ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
                }
            }

        } else {
            //3 2-2. create sub-tree
            // and insert two docs into it
            store_meta(&meta_size,
                       newchunkno,
                       opt,
                       key + (chunksize * (curchunkno + 1)),
                       (newchunkno - (curchunkno + 1)) * chunksize,
                       nullptr,
                       buf);

            btreeitem_new = &btreelist.emplace_back();
            btreeitem_new->chunkno = newchunkno;
            r = btreeitem_new->btree.init(btreeblk_handle,
                                          btree_blk_ops,
                                          kv_ops,
                                          btree_nodesize,
                                          chunksize,
                                          valuelen,
                                          0x0,
                                          {buf, meta_size});
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
            }
            btreeitem_new->btree.set_aux(aux);
            // insert KEY
            chunk_new = key + newchunkno * chunksize;
            if (opt == HBMETA_LEAF) {
                // optimization mode
                _set_leaf_key(k,
                              {static_cast<const uint8_t*>(chunk_new),
                               static_cast<size_t>(rawkeylen -
                                                   (newchunkno * chunksize))});
                r = btreeitem_new->btree.insert(k, value);
                _free_leaf_key(k);
            } else {
                r = btreeitem_new->btree.insert(chunk_new, value);
            }
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
            }

            // insert the original DOCKEY
            chunk_new = dockey + newchunkno * chunksize;
            if (opt == HBMETA_LEAF) {
                // optimization mode
                _set_leaf_key(k,
                              {static_cast<const uint8_t*>(chunk_new),
                               static_cast<size_t>(docrawkeylen -
                                                   (newchunkno * chunksize))});
                r = btreeitem_new->btree.insert(k, btree_value);
                _free_leaf_key(k);
            } else {
                r = btreeitem_new->btree.insert(chunk_new, btree_value);
            }
            if (r == BTreeResult::BTREE_RESULT_FAIL) {
                ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
            }
        }

        // update previous (parent) b-tree
        bid_new = btreeitem_new->btree.get_root_bid();
        btreeitem->child_rootbid = bid_new;

        // set MSB
        _bid = _endian_encode(bid_new);
        set_msb((void*)&_bid);
        // ASSUMPTION: parent b-tree always MUST be non-leaf b-tree
        r = btreeitem->btree.insert(chunk, (void*)&_bid);
        if (r == BTreeResult::BTREE_RESULT_FAIL) {
            ret_result = HBTrieResult::HBTRIE_RESULT_FAIL;
        }

        break;
    } // 1st while

    btree_cascaded_update(btreelist, key, 1);

    return ret_result;
}

HBTrieResult HBTrie::insert(std::span<const uint8_t> rawkey,
                            std::span<const uint8_t> value,
                            std::span<uint8_t> oldvalue_out) {
    fdb_assert(value.size() >= valuelen, value.size(), valuelen);
    if (!oldvalue_out.empty()) {
        fdb_assert(
                oldvalue_out.size() >= valuelen, oldvalue_out.size(), valuelen);
    }
    return insert_impl(rawkey,
                       const_cast<uint8_t*>(value.data()),
                       oldvalue_out.empty() ? nullptr : oldvalue_out.data(),
                       0x0);
}

HBTrieResult HBTrie::insert_partial(std::span<const uint8_t> rawkey,
                                    std::span<const uint8_t> value,
                                    std::span<uint8_t> oldvalue_out) {
    fdb_assert(value.size() >= valuelen, value.size(), valuelen);
    if (!oldvalue_out.empty()) {
        fdb_assert(
                oldvalue_out.size() >= valuelen, oldvalue_out.size(), valuelen);
    }
    return insert_impl(rawkey,
                       const_cast<uint8_t*>(value.data()),
                       oldvalue_out.empty() ? nullptr : oldvalue_out.data(),
                       HBTRIE_PARTIAL_UPDATE);
}
