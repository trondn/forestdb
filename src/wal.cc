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

#include "wal.h"
#include "common.h"
#include "docio.h"
#include "fdb_internal.h"
#include "filemgr.h"
#include "hash_functions.h"
#include "kvs_stat.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>

Transaction::Transaction() = default;
Transaction::~Transaction() = default;

inline int _wal_keycmp(const void* key1,
                       size_t keylen1,
                       const void* key2,
                       size_t keylen2) {
    size_t len = std::min(keylen1, keylen2);
    if (len > 0) {
        int cmp = std::memcmp(key1, key2, len);
        if (cmp != 0) {
            return cmp;
        }
    }
    if (keylen1 < keylen2) {
        return -1;
    }
    if (keylen1 > keylen2) {
        return 1;
    }
    return 0;
}

inline int __wal_cmp_bykey(const WalItemHeader& aa,
                           const WalItemHeader& bb,
                           const KeyCmpInfo& info) {
    if (info.kvs_config.custom_cmp) {
        // custom compare function for variable-length key
        if (info.kvs) {
            // multi KV instance mode
            // KV ID should be compared separately
            size_t size_chunk = info.kvs->root->config.chunksize;
            fdb_kvs_id_t a_id, b_id;
            buf2kvid(size_chunk, aa.key, &a_id);
            buf2kvid(size_chunk, bb.key, &b_id);

            if (a_id < b_id) {
                return -1;
            }
            if (a_id > b_id) {
                return 1;
            }
            return info.kvs_config.custom_cmp(
                    static_cast<uint8_t*>(aa.key) + size_chunk,
                    aa.keylen - size_chunk,
                    static_cast<uint8_t*>(bb.key) + size_chunk,
                    bb.keylen - size_chunk);
        }
        return info.kvs_config.custom_cmp(aa.key, aa.keylen, bb.key, bb.keylen);
    }
    return _wal_keycmp(aa.key, aa.keylen, bb.key, bb.keylen);
}

inline int __wal_cmp_byseq(const WalItem& aa, const WalItem& bb) {
    if (aa.flag & WAL_ITEM_MULTI_KV_INS_MODE) {
        // multi KV instance mode
        int size_chunk = aa.header->chunksize;
        fdb_kvs_id_t id_aa, id_bb;
        // KV ID is stored at the first 8 bytes in the key
        buf2kvid(size_chunk, aa.header->key, &id_aa);
        buf2kvid(size_chunk, bb.header->key, &id_bb);
        if (id_aa < id_bb) {
            return -1;
        }
        if (id_aa > id_bb) {
            return 1;
        }
        return _CMP_U64(aa.seqnum, bb.seqnum);
    }
    return _CMP_U64(aa.seqnum, bb.seqnum);
}

inline int _wal_snap_cmp(const SnapHandle& aa, const SnapHandle& bb) {
    if (aa.id < bb.id) { // first compare by kv id
        return -1;
    }
    if (aa.id > bb.id) {
        return 1;
    }
    // within same kv store compare by snapshot id
    if (aa.snap_tag_idx < bb.snap_tag_idx) {
        return -1;
    }
    if (aa.snap_tag_idx > bb.snap_tag_idx) {
        return 1;
    }
    return 0;
}

fdb_status Wal::init() {
    size_t num_shards_arg;
    isPopulated.store(0);
    initialized = true;
    size.store(0);
    num_flushable.store(0);
    datasize.store(0);
    wal_dirty = WalDirtyStatus::Clean;

    if (file->config->num_wal_shards) {
        num_shards = file->config->num_wal_shards;
    } else {
        num_shards = DEFAULT_NUM_WAL_PARTITIONS;
    }

    num_shards_arg = get_num_shards();
    key_shards = std::vector<WalKeyShard>(num_shards_arg);
    if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
        seq_shards = std::vector<WalSeqShard>(num_shards_arg);
    } else {
        seq_shards.clear();
    }

    wal_snapshot_tree.clear();

    return FDB_RESULT_SUCCESS;
}

fdb_status Wal::destroy() {
    // Free all WAL shards
    key_shards.clear();
    seq_shards.clear();
    return FDB_RESULT_SUCCESS;
}

bool Wal::is_initialized() {
    return initialized;
}

SnapHandle* Wal::get_latest_snapshot(fdb_kvs_id_t kv_id) {
    SnapHandle query;
    // In order to get the highest snapshot id in this kv store..
    query.snap_tag_idx = 0; // search for snapshot id smaller than the smallest
    query.id = kv_id + 1;  // in the next kv store.
    SnapHandle* shandle =
            wal_snapshot_tree.search_smaller(query, _wal_snap_cmp);
    if (shandle && shandle->id == kv_id) {
        return shandle;
    }
    return nullptr;
}

SnapHandle::~SnapHandle() = default;

inline SnapHandle* _wal_snapshot_create(fdb_kvs_id_t kv_id,
                                        wal_snapid_t snap_tag,
                                        wal_snapid_t snap_flush_tag) {
    auto shandle = std::make_unique<SnapHandle>();
    shandle->id = kv_id;
    shandle->snap_tag_idx = snap_tag;
    shandle->snap_stop_idx = snap_flush_tag;
    shandle->ref_cnt_kvs.store(0);
    shandle->wal_ndocs.store(0);
    return shandle.release();
}

// When a snapshot reader has opened the snapshot, the ref count on the
// snapshot handle will be incremented
inline bool _wal_snap_is_immutable(SnapHandle* shandle) {
    return shandle->ref_cnt_kvs.load();
}

/**
 * Returns highest mutable snapshot or creates one if...
 * No snapshot exists (First item for a given kv store is inserted)
 * If the highest snapshot was made immutable by snapshot_open (Write barrier)
 * If the highest snapshot was made un-readable by wal_flush (Read barrier)
 */
SnapHandle* Wal::fetch_snapshot(fdb_kvs_id_t kv_id) {
    SnapHandle* open_snapshot;
    wal_snapid_t snap_id, snap_flush_id = 0;
    std::scoped_lock wal_guard(mutex);
    open_snapshot = get_latest_snapshot(kv_id);
    if (!open_snapshot || // if first WAL item inserted for KV store
        _wal_snap_is_immutable(open_snapshot) ||//Write barrier (snapshot_open)
        open_snapshot->is_flushed) { // wal_flushed (read-write barrier)
        if (!open_snapshot) {
            snap_id = 1; // begin snapshots id at 1
            snap_flush_id = 0; // all past elements can be returned
        } else { // read/write barrier means a new WAL snapshot gets created
            snap_id = open_snapshot->snap_tag_idx + 1;
            if (!open_snapshot->is_flushed) { // Write barrier only
                snap_flush_id = open_snapshot->snap_stop_idx;
            } else { // WAL flushed! Read & Write barrier
                snap_flush_id = open_snapshot->snap_tag_idx;
            }
        }
        open_snapshot = _wal_snapshot_create(kv_id, snap_id, snap_flush_id);
        wal_snapshot_tree.insert(*open_snapshot, _wal_snap_cmp);
    }
    // Increment ndocs for garbage collection of the snapshot
    // When no more docs refer to a snapshot, it can be safely deleted
    open_snapshot->wal_ndocs.fetch_add(1);
    return open_snapshot;
}

inline fdb_status _wal_snapshot_init(SnapHandle* shandle,
                                     FileMgr* file,
                                     Transaction* txn,
                                     fdb_seqnum_t seqnum,
                                     KeyCmpInfo* key_cmp_info) {
    shandle->snap_txn = txn;
    shandle->cmp_info = *key_cmp_info;
    shandle->ref_cnt_kvs.fetch_add(1);
    kvs_stat_get(file, shandle->id, &shandle->stat);
    if (seqnum == FDB_SNAPSHOT_INMEM) {
        shandle->seqnum = fdb_kvs_get_seqnum(file, shandle->id);
        shandle->is_persisted_snapshot = false;
    } else {
        shandle->stat.wal_ndocs = 0; // WAL copy will populate
        shandle->stat.wal_ndeletes = 0; // these 2 stats
        shandle->seqnum = seqnum;
        shandle->is_persisted_snapshot = true;
    }
    shandle->key_tree.clear();
    shandle->seq_tree.clear();

    return FDB_RESULT_SUCCESS;
}

void Wal::update_stat(fdb_kvs_id_t kv_id, WalUpdateType type) {
    switch (type) {
    case WalUpdateType::NewDel: // inserted deleted doc: ++wal_ndocs,
                                // ++wal_ndeletes
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDeletes, 1);
    case WalUpdateType::NewSet: // inserted new doc: ++wal_ndocs
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDocs, 1);
        break;
    case WalUpdateType::SetToDel: // update prev doc to deleted: ++wal_ndeletes
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDeletes, 1);
        break;
    case WalUpdateType::DelToSet: // update prev deleted doc to set:
                                  // --wal_ndeletes
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDeletes, -1);
        break;
    case WalUpdateType::DropDelete: // drop deleted item:
                                    // --wal_ndocs,--wal_ndeletes
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDeletes, -1);
    case WalUpdateType::DropSet: // drop item: --wal_ndocs
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDocs, -1);
        break;
    }
}

fdb_status Wal::insert_impl(Transaction* txn,
                            KeyCmpInfo* cmp_info,
                            fdb_doc* doc,
                            uint64_t offset,
                            WalInsertBy caller,
                            bool immediate_remove) {
    WalItem* item = nullptr;
    WalItemHeader query, *header;
    SnapHandle* shandle;
    void *key = doc->key;
    size_t keylen = doc->keylen;
    size_t chk_sum;
    size_t shard_num;
    wal_snapid_t snap_tag;
    fdb_kvs_id_t kv_id;

    if (file->kv_header) { // multi KV instance mode
        buf2kvid(file->config->chunksize, doc->key, &kv_id);
    } else {
        kv_id = 0;
    }
    shandle = fetch_snapshot(kv_id);
    snap_tag = shandle->snap_tag_idx;
    query.key = key;
    query.keylen = keylen;
    chk_sum = get_checksum((uint8_t*)key, keylen);
    shard_num = chk_sum % num_shards;
    std::unique_lock<AdaptiveMutex> shard_guard(key_shards[shard_num].mutex,
                                                std::defer_lock);
    if (caller == WalInsertBy::WAL_INS_WRITER) {
        shard_guard.lock();
    }

    auto cmp_bykey = [cmp_info](const WalItemHeader& lhs,
                                const WalItemHeader& rhs) -> int {
        return __wal_cmp_bykey(lhs, rhs, *cmp_info);
    };
    auto cmp_byseq = [](const WalItem& lhs, const WalItem& rhs) -> int {
        return __wal_cmp_byseq(lhs, rhs);
    };

    header = key_shards[shard_num]._map.search(query, cmp_bykey);

    if (header) {
        // find uncommitted item belonging to the same txn
        item = header->items.front();
        while (item) {
            if (item->txn_id == txn->txn_id &&
                !(item->flag & WAL_ITEM_COMMITTED ||
                  caller == WalInsertBy::WAL_INS_COMPACT_PHASE1) &&
                item->shandle->snap_tag_idx == snap_tag) {
                item->flag &= ~WAL_ITEM_FLUSH_READY;

                if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
                    // Re-index the item by new sequence number..
                    size_t seq_shard_num = item->seqnum % num_shards;
                    std::unique_lock<AdaptiveMutex> seq_shard_guard(
                            seq_shards[seq_shard_num].mutex, std::defer_lock);
                    if (caller == WalInsertBy::WAL_INS_WRITER) {
                        seq_shard_guard.lock();
                    }
                    seq_shards[seq_shard_num]._map.remove(item);
                    if (caller == WalInsertBy::WAL_INS_WRITER) {
                        seq_shard_guard.unlock();
                    }

                    item->seqnum = doc->seqnum;
                    seq_shard_num = doc->seqnum % num_shards;
                    std::unique_lock<AdaptiveMutex> new_seq_shard_guard(
                            seq_shards[seq_shard_num].mutex, std::defer_lock);
                    if (caller == WalInsertBy::WAL_INS_WRITER) {
                        new_seq_shard_guard.lock();
                    }
                    seq_shards[seq_shard_num]._map.insert(*item, cmp_byseq);
                    if (caller == WalInsertBy::WAL_INS_WRITER) {
                        new_seq_shard_guard.unlock();
                    }
                } else {
                    // just overwrite existing WAL item
                    item->seqnum = doc->seqnum;
                }

                // mark previous doc region as stale
                size_t doc_size_ondisk = doc->size_ondisk;
                uint32_t stale_len = item->doc_size;
                uint64_t stale_offset = item->offset;
                if (item->action == WAL_ACT_INSERT ||
                    item->action == WAL_ACT_LOGICAL_REMOVE) {
                    // insert or logical remove
                    file->mark_stale(stale_offset, stale_len);
                }

                if (doc->deleted) {
                    if (item->txn_id == file->global_txn.txn_id &&
                        item->action == WAL_ACT_INSERT) {
                        update_stat(kv_id, WalUpdateType::SetToDel);
                    }
                    if (offset != BLK_NOT_FOUND && !immediate_remove) {
                        // purge interval not met yet
                        item->action = WAL_ACT_LOGICAL_REMOVE;// insert deleted
                    } else { // drop the deleted doc right away
                        item->action = WAL_ACT_REMOVE; // immediate prune index

                        if (offset != BLK_NOT_FOUND) {
                            // immediately mark as stale if offset is given
                            // (which means that a deletion mark was appended into
                            //  the file before calling wal_insert()).
                            file->mark_stale(offset, doc_size_ondisk);
                        }
                        doc_size_ondisk = 0;
                    }
                } else {
                    if (item->txn_id == file->global_txn.txn_id &&
                        item->action != WAL_ACT_INSERT) {
                        update_stat(kv_id, WalUpdateType::DelToSet);
                    }
                    item->action = WAL_ACT_INSERT;
                }
                datasize.fetch_add(doc_size_ondisk - item->doc_size,
                                   std::memory_order_relaxed);
                item->doc_size = doc->size_ondisk;
                item->offset = offset;
                item->shandle = shandle;

                // move the item to the front of the list (header)
                header->items.remove(*item);
                header->items.push_front(*item);
                shandle->wal_ndocs.fetch_sub(1);
                break;
            }
            item = IntrusiveList<WalItem, &WalItem::list_elem>::next(item);
        }

        if (item == nullptr) {
            // not exist
            // create new item
            item = new WalItem{};

            if (file->kv_header) { // multi KV instance mode
                item->flag |= WAL_ITEM_MULTI_KV_INS_MODE;
            }
            item->txn = txn;
            item->txn_id = txn->txn_id;
            if (txn->txn_id == file->global_txn.txn_id) {
                num_flushable.fetch_add(1);
            }
            item->header = header;
            item->seqnum = doc->seqnum;

            if (doc->deleted) {
                if (item->txn_id == file->global_txn.txn_id) {
                    update_stat(kv_id, WalUpdateType::NewDel);
                }
                if (offset != BLK_NOT_FOUND && !immediate_remove) {
                    // purge interval not met yet
                    item->action = WAL_ACT_LOGICAL_REMOVE;// insert deleted
                } else { // compactor purge deleted doc
                    item->action = WAL_ACT_REMOVE; // immediate prune index

                    if (offset != BLK_NOT_FOUND) {
                        // immediately mark as stale if offset is given
                        // (which means that a deletion mark was appended into
                        //  the file before calling wal_insert()).
                        file->mark_stale(offset, doc->size_ondisk);
                    }
                }
            } else {
                if (item->txn_id == file->global_txn.txn_id) {
                    update_stat(kv_id, WalUpdateType::NewSet);
                }
                item->action = WAL_ACT_INSERT;
            }
            item->offset = offset;
            item->doc_size = doc->size_ondisk;
            item->shandle = shandle;
            if (item->action != WAL_ACT_REMOVE) {
                datasize.fetch_add(doc->size_ondisk, std::memory_order_relaxed);
            }

            if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
                size_t seq_shard_num = doc->seqnum % num_shards;
                std::unique_lock<AdaptiveMutex> seq_shard_guard(
                        seq_shards[seq_shard_num].mutex, std::defer_lock);
                if (caller == WalInsertBy::WAL_INS_WRITER) {
                    seq_shard_guard.lock();
                }
                seq_shards[seq_shard_num]._map.insert(*item, cmp_byseq);
                if (caller == WalInsertBy::WAL_INS_WRITER) {
                    seq_shard_guard.unlock();
                }
            }
            // insert into header's list
            header->items.push_front(*item);
            // also insert into transaction's list
            txn->items->list.push_back(*item);

            size.fetch_add(1);
        }
    } else {
        // not exist .. create new one
        // create new header and new item
        header = new WalItemHeader{};
        header->chunksize = file->config->chunksize;
        header->keylen = keylen;
        header->key = malloc(header->keylen);
        memcpy(header->key, key, header->keylen);

        key_shards[shard_num]._map.insert(*header, cmp_bykey);

        item = new WalItem{};
        // entries inserted by compactor is already committed
        if (caller == WalInsertBy::WAL_INS_COMPACT_PHASE1) {
            item->flag = WAL_ITEM_COMMITTED;
        } else {
            item->flag = 0x0;
        }
        if (file->kv_header) { // multi KV instance mode
            item->flag |= WAL_ITEM_MULTI_KV_INS_MODE;
        }
        item->txn = txn;
        item->txn_id = txn->txn_id;
        if (txn->txn_id == file->global_txn.txn_id) {
            num_flushable.fetch_add(1);
        }
        item->header = header;

        item->seqnum = doc->seqnum;

        if (doc->deleted) {
            if (item->txn_id == file->global_txn.txn_id) {
                update_stat(kv_id, WalUpdateType::NewDel);
            }
            if (offset != BLK_NOT_FOUND && !immediate_remove) {// purge interval not met yet
                item->action = WAL_ACT_LOGICAL_REMOVE;// insert deleted
            } else { // compactor purge deleted doc
                item->action = WAL_ACT_REMOVE; // immediate prune index

                if (offset != BLK_NOT_FOUND) {
                    // immediately mark as stale if offset is given
                    // (which means that an empty doc was appended before
                    //  calling wal_insert()).
                    file->mark_stale(offset, doc->size_ondisk);
                }
            }
        } else {
            if (item->txn_id == file->global_txn.txn_id) {
                update_stat(kv_id, WalUpdateType::NewSet);
            }
            item->action = WAL_ACT_INSERT;
        }
        item->offset = offset;
        item->doc_size = doc->size_ondisk;
        item->shandle = shandle;
        if (item->action != WAL_ACT_REMOVE) {
            datasize.fetch_add(doc->size_ondisk, std::memory_order_relaxed);
        }

        if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
            size_t seq_shard_num = doc->seqnum % num_shards;
            std::unique_lock<AdaptiveMutex> seq_shard_guard(
                    seq_shards[seq_shard_num].mutex, std::defer_lock);
            if (caller == WalInsertBy::WAL_INS_WRITER) {
                seq_shard_guard.lock();
            }
            seq_shards[seq_shard_num]._map.insert(*item, cmp_byseq);
            if (caller == WalInsertBy::WAL_INS_WRITER) {
                seq_shard_guard.unlock();
            }
        }

        // insert into header's list
        header->items.push_front(*item);
        if (caller == WalInsertBy::WAL_INS_WRITER ||
            caller == WalInsertBy::WAL_INS_COMPACT_PHASE2) {
            // also insert into transaction's list
            txn->items->list.push_back(*item);
        }

        size.fetch_add(1);
    }

    if (caller == WalInsertBy::WAL_INS_WRITER) {
        shard_guard.unlock();
    }

    return FDB_RESULT_SUCCESS;
}

fdb_status Wal::insert(Transaction* txn,
                       KeyCmpInfo* cmp_info,
                       fdb_doc* doc,
                       uint64_t offset,
                       WalInsertBy caller) {
    return insert_impl(txn, cmp_info, doc, offset, caller, false);
}

fdb_status Wal::immediate_remove(Transaction* txn,
                                 KeyCmpInfo* cmp_info,
                                 fdb_doc* doc,
                                 uint64_t offset,
                                 WalInsertBy caller) {
    return insert_impl(txn, cmp_info, doc, offset, caller, true);
}

/**
 * Since items are shared with current & future snapshots...
 * Find item belonging to snapshot OR
 * The item from the previous most recent snapshot
 *
 * TODO: Due to the fact that transactional items can overwrite
 *       more recent items created upon fdb_end_trans, we must scan entire list
 *       to find a qualifying item from the previous most recent snapshot
 *       This is not efficient and we need a better way of ordering the list
 */
inline WalItem* _wal_get_snap_item(WalItemHeader* header, SnapHandle* shandle) {
    WalItem* max_shared_item = nullptr;
    Transaction* txn = shandle->snap_txn;
    wal_snapid_t tag = shandle->snap_tag_idx;
    wal_snapid_t snap_stop_tag = shandle->snap_stop_idx;
    WalItem* item = header->items.front();

    // discard wal keys that have no items in them
    if (!item) {
        return nullptr;
    }

    for (; item;
         item = IntrusiveList<WalItem, &WalItem::list_elem>::next(item)) {
        if (item->txn_id != txn->txn_id && !(item->flag & WAL_ITEM_COMMITTED)) {
            continue;
        }
        if (item->shandle->snap_tag_idx > tag) {
            continue; // this item was inserted after snapshot creation -> skip
        }
        if (item->shandle->snap_tag_idx == tag) {// Found exact snapshot item
            max_shared_item = item; // look no further
            break;
        }

        // if my snapshot was taken after a WAL flush..
        if (item->shandle->snap_tag_idx <= snap_stop_tag) {
            continue; // then do not consider pre-flush items
        }
        if (item->shandle->snap_tag_idx < tag) {
            if (!max_shared_item) {
                max_shared_item = item;
            } else if (item->shandle->snap_tag_idx >
                       max_shared_item->shandle->snap_tag_idx) {
                max_shared_item = item;
            }
        }
    }
    return max_shared_item;
}

std::expected<uint64_t, fdb_status> Wal::find_impl(Transaction* txn,
                                                   fdb_kvs_id_t kv_id,
                                                   KeyCmpInfo* cmp_info,
                                                   SnapHandle* shandle,
                                                   fdb_doc* doc) {
    WalItem item_query, *item = nullptr;
    WalItemHeader query, *header = nullptr;
    void *key = doc->key;
    size_t keylen = doc->keylen;

    if (doc->seqnum == SEQNUM_NOT_USED || (key && keylen>0)) {
        size_t chk_sum = get_checksum((uint8_t*)key, keylen);
        size_t shard_num = chk_sum % num_shards;
        std::unique_lock<AdaptiveMutex> shard_guard(
                key_shards[shard_num].mutex);
        // search by key
        query.key = key;
        query.keylen = keylen;
        auto cmp_bykey = [cmp_info](const WalItemHeader& lhs,
                                    const WalItemHeader& rhs) -> int {
            return __wal_cmp_bykey(lhs, rhs, *cmp_info);
        };
        header = key_shards[shard_num]._map.search(query, cmp_bykey);
        if (header) {
            WalItem* committed_item = nullptr;
            if (shandle) {
                item = _wal_get_snap_item(header, shandle);
            } else { // regular non-snapshot lookup
                WalItem* next_item = nullptr;
                for (item = header->items.front(); item; item = next_item) {
                    // Items get ordered as follows in the header's list..
                    // (begin) 6 --- 5 --- 4 --- 1 --- 2 --- 3 <-- (end)
                    //  Uncommitted items-->     <--- Committed items
                    if (!committed_item) {
                        if (item->flag & WAL_ITEM_COMMITTED) {
                            committed_item = item;
                            next_item = header->items.back();
                            if (next_item ==
                                item) { // just one element at the end
                                next_item = nullptr; // process current element
                                                     // & exit
                            } else { // current element is not the last item..
                                continue; // start reverse scan from the end
                            }
                        } else { // uncommitted items - still continue forward
                            next_item = IntrusiveList<
                                    WalItem,
                                    &WalItem::list_elem>::next(item);
                        }
                    } else { // reverse scan list over committed items..
                        next_item =
                                IntrusiveList<WalItem,
                                              &WalItem::list_elem>::prev(item);
                        // is it back to the first committed item..
                        if (next_item == committed_item) {
                            next_item = nullptr; // need not re-iterate over
                                                 // uncommitted
                        }
                    }
                    if (item->flag & WAL_ITEM_FLUSHED_OUT) {
                        item = nullptr; // item reflected in main index and is
                                        // not
                        break; // to be returned for non-snapshot reads
                    }
                    // only committed items can be seen by the other handles, OR
                    // items belonging to the same txn can be found.
                    if ((item->flag & WAL_ITEM_COMMITTED) ||
                        (item->txn_id == txn->txn_id)) {
                        break;
                    }
                    item = nullptr;
                } // done for all items in the header's list
            } // done for regular (non-snapshot) lookup
            if (item) {
                uint64_t offset = item->offset;
                if (item->action == WAL_ACT_INSERT) {
                    doc->deleted = false;
                } else {
                    doc->deleted = true;
                    if (item->action == WAL_ACT_REMOVE) {
                        // Immediately deleted & purged docs have no real
                        // presence on-disk. find() must return success
                        // here to indicate that the doc was deleted to
                        // prevent main index lookup. Also, it must return
                        // BLK_NOT_FOUND to ensure that caller does NOT
                        // attempt to fetch the doc OR its metadata from file.
                        offset = BLK_NOT_FOUND;
                    }
                }
                doc->seqnum = item->seqnum;
                shard_guard.unlock();
                return offset;
            }
        }
        shard_guard.unlock();
    } else {
        if (file->config->seqtree_opt != FDB_SEQTREE_USE) {
            return std::unexpected(FDB_RESULT_INVALID_CONFIG);
        }
        // search by seqnum
        WalItemHeader temp_header;
        std::vector<uint8_t> temp_key;

        if (file->kv_header) { // multi KV instance mode
            temp_key.resize(file->config->chunksize);
            temp_header.key = temp_key.data();
            kvid2buf(file->config->chunksize, kv_id, temp_header.key);
            item_query.header = &temp_header;
        }
        item_query.seqnum = doc->seqnum;

        size_t shard_num = doc->seqnum % num_shards;
        std::unique_lock<AdaptiveMutex> seq_shard_guard(
                seq_shards[shard_num].mutex);
        auto cmp_byseq = [](const WalItem& lhs, const WalItem& rhs) -> int {
            return __wal_cmp_byseq(lhs, rhs);
        };
        item = seq_shards[shard_num]._map.search(item_query, cmp_byseq);
        if (item) {
            if ((item->flag & WAL_ITEM_COMMITTED) ||
                (item->txn_id == txn->txn_id)) {
                uint64_t offset = item->offset;
                if (item->action == WAL_ACT_INSERT) {
                    doc->deleted = false;
                } else {
                    doc->deleted = true;
                    if (item->action == WAL_ACT_REMOVE) {
                        // Immediately deleted & purged doc have no real
                        // presence on-disk. find() must return success
                        // here to indicate that the doc was deleted to
                        // prevent main index lookup. Also, it must return
                        // BLK_NOT_FOUND to ensure that caller does NOT
                        // attempt to fetch the doc OR its metadata from file.
                        offset = BLK_NOT_FOUND;
                    }
                }
                seq_shard_guard.unlock();
                return offset;
            }
        }
        seq_shard_guard.unlock();
    }

    return std::unexpected(FDB_RESULT_KEY_NOT_FOUND);
}

static std::expected<uint64_t, fdb_status> _wal_snap_find(SnapHandle* shandle,
                                                          fdb_doc* doc);

std::expected<uint64_t, fdb_status> Wal::find(Transaction* txn,
                                              KeyCmpInfo* cmp_info,
                                              SnapHandle* shandle,
                                              fdb_doc* doc) {
    if (shandle) {
        if (shandle->is_persisted_snapshot) {
            return _wal_snap_find(shandle, doc);
        }
    }
    return find_impl(txn, 0, cmp_info, shandle, doc);
}

std::expected<uint64_t, fdb_status> Wal::find_kv_id(Transaction* txn,
                                                    fdb_kvs_id_t kv_id,
                                                    KeyCmpInfo* cmp_info,
                                                    SnapHandle* shandle,
                                                    fdb_doc* doc) {
    if (shandle) {
        if (shandle->is_persisted_snapshot) {
            return _wal_snap_find(shandle, doc);
        }
    }
    return find_impl(txn, kv_id, cmp_info, shandle, doc);
}

// Pre-condition: writer lock (filemgr mutex) must be held for this call
// Readers can interleave without lock
void Wal::free_item(WalItem* item) {
    SnapHandle* shandle = item->shandle;
    if (--shandle->wal_ndocs == 0) {
        std::scoped_lock wal_guard(mutex);
        wal_snapshot_tree.remove(shandle);
        delete shandle;
    }
    delete item;
}

fdb_status Wal::commit(Transaction* txn, ErrLogCallback* log_callback) {
    WalItem *item, *_item;
    fdb_kvs_id_t kv_id;
    fdb_status status = FDB_RESULT_SUCCESS;
    size_t shard_num;

    item = txn->items->list.front();
    while (item) {
        fdb_assert(item->txn_id == txn->txn_id, item->txn_id, txn->txn_id);
        // Grab the WAL key shard lock.
        shard_num = get_checksum((uint8_t*)item->header->key,
                                 item->header->keylen) %
                    num_shards;
        std::unique_lock<AdaptiveMutex> shard_guard(
                key_shards[shard_num].mutex);

        if (!(item->flag & WAL_ITEM_COMMITTED)) {
            // get KVS ID
            if (item->flag & WAL_ITEM_MULTI_KV_INS_MODE) {
                buf2kvid(item->header->chunksize, item->header->key, &kv_id);
            } else {
                kv_id = 0;
            }

            item->flag |= WAL_ITEM_COMMITTED;
            // remove previously committed item if no snapshots refer to it,
            // move the committed item to the end of the wal_item_header's list
            item->header->items.remove(*item);
            item->header->items.push_back(*item);
            // now reverse scan among other committed items to de-duplicate..
            _item = IntrusiveList<WalItem, &WalItem::list_elem>::prev(item);
            while (_item) {
                if (!(_item->flag & WAL_ITEM_COMMITTED)) {
                    break;
                }
                WalItem* prev_item =
                        IntrusiveList<WalItem, &WalItem::list_elem>::prev(
                                _item);
                // committed but not flush-ready
                // (flush-readied item will be removed by flushing)
                if (!(_item->flag & WAL_ITEM_FLUSH_READY)) {
                    // remove from list & hash
                    item->header->items.remove(*_item);
                    if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
                        size_t seq_shard_num = _item->seqnum % num_shards;
                        std::scoped_lock seq_shard_guard(
                                seq_shards[seq_shard_num].mutex);
                        seq_shards[seq_shard_num]._map.remove(_item);
                    }

                    // mark previous doc region as stale
                    uint32_t stale_len = _item->doc_size;
                    uint64_t stale_offset = _item->offset;
                    if (_item->action == WAL_ACT_INSERT ||
                        _item->action == WAL_ACT_LOGICAL_REMOVE) {
                        // insert or logical remove
                        file->mark_stale(stale_offset, stale_len);
                    }

                    size.fetch_sub(1);
                    num_flushable.fetch_sub(1);
                    if (item->action != WAL_ACT_REMOVE) {
                        datasize.fetch_sub(_item->doc_size,
                                           std::memory_order_relaxed);
                    }
                    // simply reduce the stat count...
                    if (_item->action == WAL_ACT_INSERT) {
                        update_stat(kv_id, WalUpdateType::DropSet);
                    } else {
                        update_stat(kv_id, WalUpdateType::DropDelete);
                    }
                    free_item(_item);
                } else {
                    fdb_log(log_callback,
                            status,
                            "Wal commit called when wal_flush in progress. "
                            "item seqnum {} keylen {} flags {:x} action {} in "
                            "file '{}'",
                            _item->seqnum,
                            item->header->keylen,
                            _item->flag.load(),
                            _item->action,
                            file->filename.c_str());
                }
                _item = prev_item;
            }
        }

        // remove from transaction's list
        item = txn->items->list.remove(*item);
        shard_guard.unlock();
    }

    return status;
}

static int _wal_flush_cmp(const WalItem& aa, const WalItem& bb) {
    if (aa.old_offset < bb.old_offset) {
        return -1;
    }
    if (aa.old_offset > bb.old_offset) {
        return 1;
    }
    // old_offset can be 0 if the document was newly inserted
    if (aa.offset < bb.offset) {
        return -1;
    }
    if (aa.offset > bb.offset) {
        return 1;
    }
    // Note: get_old_offset() may return same old_offset on different
    // keys; this is because hbtrie_find_offset() (internally called by
    // get_old_offset()) does not compare entire key string but just
    // prefix only due to performance issue. As a result, this case
    // (keys are different but both old_offset and offset are same) very
    // rarely happens and causes crash. In this case, we need to
    // additionally compare sequence numbers to distinguish those two
    // different items.
    if (aa.seqnum < bb.seqnum) {
        return -1;
    }
    if (aa.seqnum > bb.seqnum) {
        return 1;
    }
    return 0;
}

void Wal::release_item(size_t shard_num, fdb_kvs_id_t kv_id, WalItem* item) {
    item->header->items.remove(*item);
    if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
        size_t seq_shard_num;
        seq_shard_num = item->seqnum % num_shards;
        std::scoped_lock seq_shard_guard(seq_shards[seq_shard_num].mutex);
        seq_shards[seq_shard_num]._map.remove(item);
    }

    if (item->action == WAL_ACT_LOGICAL_REMOVE ||
        item->action == WAL_ACT_REMOVE) {
        kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDeletes, -1);
    }
    kvs_stat_update_attr(file, kv_id, KvsStatAttr::WalNumDocs, -1);
    size.fetch_sub(1);
    num_flushable.fetch_sub(1);
    if (item->action != WAL_ACT_REMOVE) {
        datasize.fetch_sub(item->doc_size, std::memory_order_relaxed);
    }
    free_item(item);
}

WalItem* Wal::release_items(size_t shard_num, WalItem* item) {
    fdb_kvs_id_t kv_id;
    WalItemHeader* header = item->header;

    // get KVS ID
    if (item->flag & WAL_ITEM_MULTI_KV_INS_MODE) {
        buf2kvid(item->header->chunksize, item->header->key, &kv_id);
    } else {
        kv_id = 0;
    }
    WalItem* prev_item =
            IntrusiveList<WalItem, &WalItem::list_elem>::prev(item);
    release_item(shard_num, kv_id, item);
    // try to cleanup items from prior snapshots as well..
    while (prev_item) {
        if (!(prev_item->flag & WAL_ITEM_COMMITTED)) { // uncommitted items will
            prev_item = nullptr; // be flushed in the next wal_flush operation
            break;
        }
        WalItem* next_prev =
                IntrusiveList<WalItem, &WalItem::list_elem>::prev(prev_item);
        release_item(shard_num, kv_id, prev_item);
        prev_item = next_prev;
    }
    if (header->items.empty()) {
        // wal_item_header becomes empty
        // free header and remove from key map
        key_shards[shard_num]._map.remove(header);
        free(header->key);
        delete header;
        prev_item = nullptr;
    }
    return prev_item;
}

// Mark all snapshots are flushed to indicate that all items have been
// reflected in the main index and future snapshots must not access these
void Wal::snap_mark_flushed() {
    std::scoped_lock wal_guard(mutex);
    for (SnapHandle* shandle = wal_snapshot_tree.first(); shandle;
         shandle = IntrusiveAvlTree<SnapHandle, &SnapHandle::avl_id>::next(
                 shandle)) {
        shandle->is_flushed = true;
    }
}

fdb_status Wal::release_flushed_items(WalFlushItems* flush_items) {
    WalItem* item;
    size_t shard_num;

    snap_mark_flushed(); // Read-write barrier: items are in trie

    if (flush_items->sorted) {
        auto* tree = &flush_items->tree;
        // scan and remove entries in the avl-tree
        while ((item = tree->first()) != nullptr) {
            tree->remove(item);

            // Grab the WAL key shard lock.
            shard_num = get_checksum((uint8_t*)item->header->key,
                                     item->header->keylen) %
                        num_shards;
            std::scoped_lock shard_guard(key_shards[shard_num].mutex);

            release_items(shard_num, item);
        }
    } else {
        auto* list_head = &flush_items->list;
        // scan and remove entries in the list
        while ((item = list_head->pop_front()) != nullptr) {
            // Grab the WAL key shard lock.
            shard_num = get_checksum((uint8_t*)item->header->key,
                                     item->header->keylen) %
                        num_shards;
            std::scoped_lock shard_guard(key_shards[shard_num].mutex);
            release_items(shard_num, item);
        }
    }

    return FDB_RESULT_SUCCESS;
}

inline fdb_status _wal_do_flush(WalItem* item,
                                wal_flush_func* flush_func,
                                fdb_kvs_handle* handle,
                                WalStaleSeqList* stale_seqnum_list,
                                WalKvsDeltaStats* kvs_delta_stats) {
    // check weather this item is updated after insertion into tree
    if (item->flag & WAL_ITEM_FLUSH_READY) {
        fdb_status fs =
                flush_func(handle, item, stale_seqnum_list, kvs_delta_stats);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(&handle->log_callback,
                    fs,
                    "Failed to flush WAL item (key '{}') into a database file "
                    "'{}'",
                    (const char*)item->header->key,
                    handle->file->filename.c_str());
            return fs;
        }
    }
    return FDB_RESULT_SUCCESS;
}

struct WalRootInfo {
    bid_t orig_id_root;
    bid_t orig_seq_root;
    bid_t orig_stale_root;
};

inline void _wal_backup_root_info(fdb_kvs_handle* handle,
                                  WalRootInfo* root_info) {
    root_info->orig_id_root = handle->trie->get_root_bid();
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->kvs) {
            root_info->orig_seq_root = handle->seqtrie->get_root_bid();
        } else {
            root_info->orig_seq_root = handle->seqtree->get_root_bid();
        }
    }
    if (handle->staletree) {
        root_info->orig_stale_root = handle->staletree->get_root_bid();
    }
}

inline void _wal_restore_root_info(fdb_kvs_handle* handle,
                                   WalRootInfo* root_info) {
    handle->trie->set_root_bid(root_info->orig_id_root);
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->kvs) {
            handle->seqtrie->set_root_bid(root_info->orig_seq_root);
        } else {
            handle->seqtree->set_root_bid(root_info->orig_seq_root);
        }
    }
    if (handle->staletree) {
        handle->staletree->set_root_bid(root_info->orig_stale_root);
    }
}

fdb_status Wal::flush_impl(fdb_kvs_handle* handle,
                           wal_flush_func* flush_func,
                           wal_get_old_offset_func* get_old_offset,
                           wal_flush_seq_purge_func* seq_purge_func,
                           wal_flush_kvs_delta_stats_func* delta_stats_func,
                           WalFlushItems* flush_items,
                           bool by_compactor) {
    auto* tree = &flush_items->tree;
    auto* list_head = &flush_items->list;
    WalItem* item;
    WalItemHeader* header;
    WalRootInfo root_info;
    size_t i = 0;
    size_t num_shards_arg = num_shards;
    bool do_sort = !file->is_fully_resident();

    flush_items->sorted = do_sort;
    if (do_sort) {
        tree->clear();
    } else {
        list_head->clear();
    }

    memset(&root_info, 0xff, sizeof(root_info));
    _wal_backup_root_info(handle, &root_info);

    for (; i < num_shards_arg; ++i) {
        std::unique_lock<AdaptiveMutex> shard_guard(key_shards[i].mutex);
        header = key_shards[i]._map.first();
        while (header) {
            WalItemHeader* next_header =
                    IntrusiveAvlTree<WalItemHeader,
                                     &WalItemHeader::avl_key>::next(header);
            item = header->items.back();
            while (item) {
                WalItem* prev_item =
                        IntrusiveList<WalItem, &WalItem::list_elem>::prev(item);
                // committed but not flushed items
                if (!(item->flag & WAL_ITEM_COMMITTED)) {
                    break;
                }
                // Don't re-flush flushed items, try to free them up instead
                if (item->flag & WAL_ITEM_FLUSHED_OUT) {
                    release_items(i, item);
                    break; // most recent item is already reflected in trie
                }
                if (!(item->flag & WAL_ITEM_FLUSH_READY)) {
                    item->flag |= WAL_ITEM_FLUSH_READY;
                    // if WAL_ITEM_FLUSH_READY flag is set,
                    // this item becomes immutable, so that
                    // no other concurrent thread modifies it.
                    if (by_compactor) {
                        // During the first phase of compaction, we don't need
                        // to retrieve the old offsets of WAL items because they
                        // are all new insertions into new file's hbtrie index.
                        item->old_offset = 0;
                        if (do_sort) {
                            tree->insert(*item, _wal_flush_cmp);
                        } else {
                            list_head->push_back(*item);
                        }
                    } else {
                        shard_guard.unlock();
                        if (get_old_offset(handle, item, &(item->old_offset)) ==
                            FDB_RECOVERABLE_ERR) {
                            return FDB_RECOVERABLE_ERR;
                        }
                        shard_guard.lock();
                        if (item->old_offset == item->offset) {
                            // Sometimes if there are uncommitted transactional
                            // items along with flushed committed items when
                            // file was closed, wal_restore can end up inserting
                            // already flushed items back into WAL.
                            // We should not try to flush them back again
                            item->flag |= WAL_ITEM_FLUSHED_OUT;
                        }
                        if (item->old_offset == 0 && // doc not in main index
                            item->action == WAL_ACT_REMOVE) {// insert & delete
                            item->old_offset = BLK_NOT_FOUND;
                            item->flag |= WAL_ITEM_FLUSHED_OUT;
                        }
                        if (do_sort) {
                            tree->insert(*item, _wal_flush_cmp);
                        } else {
                            list_head->push_back(*item);
                        }
                        break; // only pick one item per key
                    }
                }
                item = prev_item;
            }
            header = next_header;
        }
        shard_guard.unlock();
    }

    file->set_io_inprog(); // MB-16622:prevent parallel writes by flusher
    fdb_status fs = FDB_RESULT_SUCCESS;
    WalStaleSeqList stale_seqnum_list;
    WalKvsDeltaStats kvs_delta_stats;

    // scan and flush entries in the avl-tree or list
    if (do_sort) {
        WalItem* cur_item = tree->first();
        while (cur_item) {
            WalItem* next_item =
                    IntrusiveAvlTree<WalItem, &WalItem::avl_flush>::next(
                            cur_item);
            if (cur_item->flag & WAL_ITEM_FLUSHED_OUT) {
                cur_item = next_item;
                continue; // need not flush this item into main index..
            } // item exists solely for in-memory snapshots
            fs = _wal_do_flush(cur_item,
                               flush_func,
                               handle,
                               &stale_seqnum_list,
                               &kvs_delta_stats);
            if (fs != FDB_RESULT_SUCCESS) {
                _wal_restore_root_info(handle, &root_info);
                break;
            }
            cur_item = next_item;
        }
    } else {
        WalItem* cur_item = list_head->front();
        while (cur_item) {
            WalItem* next_item =
                    IntrusiveList<WalItem, &WalItem::list_elem_flush>::next(
                            cur_item);
            if (cur_item->flag & WAL_ITEM_FLUSHED_OUT) {
                cur_item = next_item;
                continue; // need not flush this item into main index..
            } // item exists solely for in-memory snapshots
            fs = _wal_do_flush(cur_item,
                               flush_func,
                               handle,
                               &stale_seqnum_list,
                               &kvs_delta_stats);
            if (fs != FDB_RESULT_SUCCESS) {
                _wal_restore_root_info(handle, &root_info);
                break;
            }
            cur_item = next_item;
        }
    }

    // Remove all stale seq entries from the seq tree
    if (seq_purge_func(handle, &stale_seqnum_list, &kvs_delta_stats) ==
        FDB_RECOVERABLE_ERR)
        return FDB_RECOVERABLE_ERR;
    // Update each KV store stats after WAL flush
    delta_stats_func(file, &kvs_delta_stats);

    file->clear_io_inprog();
    return fs;
}

fdb_status Wal::flush(fdb_kvs_handle* handle,
                      wal_flush_func* flush_func,
                      wal_get_old_offset_func* get_old_offset,
                      wal_flush_seq_purge_func* seq_purge_func,
                      wal_flush_kvs_delta_stats_func* delta_stats_func,
                      WalFlushItems* flush_items) {
    return flush_impl(handle,
                      flush_func,
                      get_old_offset,
                      seq_purge_func,
                      delta_stats_func,
                      flush_items,
                      false);
}

fdb_status Wal::flush_by_compactor(
        fdb_kvs_handle* handle,
        wal_flush_func* flush_func,
        wal_get_old_offset_func* get_old_offset,
        wal_flush_seq_purge_func* seq_purge_func,
        wal_flush_kvs_delta_stats_func* delta_stats_func,
        WalFlushItems* flush_items) {
    return flush_impl(handle,
                      flush_func,
                      get_old_offset,
                      seq_purge_func,
                      delta_stats_func,
                      flush_items,
                      true);
}

std::expected<SnapHandle*, fdb_status> SnapHandle::clone(
        fdb_seqnum_t snap_seqnum) {
    if (snap_seqnum == FDB_SNAPSHOT_INMEM || seqnum == snap_seqnum) {
        ref_cnt_kvs.fetch_add(1);
        return this;
    }
    return std::unexpected(FDB_RESULT_INVALID_ARGS);
}

SnapHandle* SnapHandle::open_durable(FileMgr& file,
                                     Transaction* txn,
                                     fdb_seqnum_t seqnum,
                                     KeyCmpInfo& key_cmp_info) {
    fdb_assert(seqnum != FDB_SNAPSHOT_INMEM, seqnum, key_cmp_info.kvs);
    const fdb_kvs_id_t kv_id = key_cmp_info.kvs ? key_cmp_info.kvs->id : 0;
    auto* shandle = _wal_snapshot_create(kv_id, 0, 0);
    std::scoped_lock wal_guard(file.wal->mutex);
    _wal_snapshot_init(shandle, &file, txn, seqnum, &key_cmp_info);
    return shandle;
}

void SnapHandle::insert(const fdb_doc& doc, uint64_t offset) {
    WalItem query;
    WalItemHeader query_hdr;
    WalItem* item;
    query_hdr.key = doc.key;
    query_hdr.keylen = doc.keylen;
    query.header = &query_hdr;

    auto snap_cmp_bykey = [this](const WalItem& lhs,
                                 const WalItem& rhs) -> int {
        return __wal_cmp_bykey(*lhs.header, *rhs.header, cmp_info);
    };
    auto cmp_byseq = [](const WalItem& lhs, const WalItem& rhs) -> int {
        return __wal_cmp_byseq(lhs, rhs);
    };

    item = key_tree.search(query, snap_cmp_bykey);

    if (!item) {
        // Don't leak the item if allocating the header throws
        auto new_item = std::make_unique<WalItem>();
        new_item->header = new WalItemHeader{};
        item = new_item.release();
        item->header->key = doc.key;
        item->header->keylen = doc.keylen;
        item->seqnum = doc.seqnum;
        if (doc.deleted) {
            if (!offset) { // deleted item can never be at offset 0
                item->action = WAL_ACT_REMOVE; // must be a purged item
            } else {
                item->action = WAL_ACT_LOGICAL_REMOVE;
            }
        } else {
            item->action = WAL_ACT_INSERT;
        }
        item->offset = offset;
        key_tree.insert(*item, snap_cmp_bykey);
        seq_tree.insert(*item, cmp_byseq);

        // Note: same logic in wal_commit
        stat.wal_ndocs++;
        if (doc.deleted) {
            stat.wal_ndeletes++;
        }
        item->shandle = this;
    } else {
        // replace existing node with new values so there are no duplicates
        free(item->header->key);
        item->header->key = doc.key;
        item->header->keylen = doc.keylen;
        if (item->seqnum != doc.seqnum) { // Re-index duplicate into seqtree
            item->seqnum = doc.seqnum;
            seq_tree.remove(item);
            seq_tree.insert(*item, cmp_byseq);
        }

        // Note: same logic in wal_commit
        if (item->action == WAL_ACT_INSERT && doc.deleted) {
            stat.wal_ndeletes++;
        } else if (item->action == WAL_ACT_LOGICAL_REMOVE && !doc.deleted) {
            stat.wal_ndeletes--;
        }

        item->action = doc.deleted ? WAL_ACT_LOGICAL_REMOVE : WAL_ACT_INSERT;
        item->offset = offset;
    }
}

void SnapHandle::copy_from_wal(FileMgr& file, bool is_multi_kv) {
    WalItem* item;
    WalItemHeader* header;
    fdb_kvs_id_t kv_id = 0;
    fdb_doc doc;
    size_t i = 0;
    size_t num_shards = file.wal->num_shards;

    stat.wal_ndocs = 0; // WAL copy will populate
    stat.wal_ndeletes = 0; // these 2 stats

    // Get the list of active transactions now
    for (; i < num_shards; ++i) {
        std::unique_lock<AdaptiveMutex> shard_guard(
                file.wal->key_shards[i].mutex);
        header = file.wal->key_shards[i]._map.first();
        while (header) {
            if (is_multi_kv) {
                buf2kvid(header->chunksize, header->key, &kv_id);
                if (kv_id != id) {
                    header = IntrusiveAvlTree<
                            WalItemHeader,
                            &WalItemHeader::avl_key>::next(header);
                    continue;
                }
            }
            item = header->items.front();
            while (item) {
                uint64_t offset;
                // Skip any uncommitted item, if not part of either global or
                // the current transaction
                if (!(item->flag & WAL_ITEM_COMMITTED) &&
                    item->txn != &file.global_txn && item->txn != snap_txn) {
                    item = IntrusiveList<WalItem, &WalItem::list_elem>::next(
                            item);
                    continue;
                }

                if (item->seqnum > seqnum) {
                    item = IntrusiveList<WalItem, &WalItem::list_elem>::next(
                            item);
                    continue;
                }

                doc.keylen = item->header->keylen;
                doc.key = malloc(doc.keylen); // (freed in fdb_snapshot_close)
                memcpy(doc.key, item->header->key, doc.keylen);
                doc.seqnum = item->seqnum;
                doc.deleted = (item->action == WAL_ACT_LOGICAL_REMOVE ||
                               item->action == WAL_ACT_REMOVE);
                if (item->action == WAL_ACT_REMOVE) {
                    offset = 0;
                } else {
                    offset = item->offset;
                }

                insert(doc, offset);
                break; // We just require a single latest copy in the snapshot
            }
            header = IntrusiveAvlTree<WalItemHeader,
                                      &WalItemHeader::avl_key>::next(header);
        }
        shard_guard.unlock();
    }
}

static std::expected<uint64_t, fdb_status> _wal_snap_find(SnapHandle* shandle,
                                                          fdb_doc* doc) {
    WalItem query, *item;
    if (doc->seqnum == SEQNUM_NOT_USED || (doc->key && doc->keylen > 0)) {
        if (shandle->key_tree.empty()) {
            return std::unexpected(FDB_RESULT_KEY_NOT_FOUND);
        }
        WalItemHeader query_hdr;
        query.header = &query_hdr;
        // search by key
        query_hdr.key = doc->key;
        query_hdr.keylen = doc->keylen;
        auto snap_cmp_bykey = [shandle](const WalItem& lhs,
                                        const WalItem& rhs) -> int {
            return __wal_cmp_bykey(*lhs.header, *rhs.header, shandle->cmp_info);
        };
        item = shandle->key_tree.search(query, snap_cmp_bykey);
        if (!item) {
            return std::unexpected(FDB_RESULT_KEY_NOT_FOUND);
        }
        uint64_t offset = item->offset;
        if (item->action == WAL_ACT_INSERT) {
            doc->deleted = false;
        } else {
            doc->deleted = true;
            if (item->action == WAL_ACT_REMOVE) {
                offset = BLK_NOT_FOUND;
            }
        }
        doc->seqnum = item->seqnum;
        return offset;
    }
    if (!shandle->seq_tree.empty()) {
        // search by sequence number
        query.seqnum = doc->seqnum;
        auto cmp_byseq = [](const WalItem& lhs, const WalItem& rhs) -> int {
            return __wal_cmp_byseq(lhs, rhs);
        };
        item = shandle->seq_tree.search(query, cmp_byseq);
        if (!item) {
            return std::unexpected(FDB_RESULT_KEY_NOT_FOUND);
        }
        uint64_t offset = item->offset;
        if (item->action == WAL_ACT_INSERT) {
            doc->deleted = false;
        } else {
            doc->deleted = true;
            if (item->action == WAL_ACT_REMOVE) {
                offset = BLK_NOT_FOUND;
            }
        }
        return offset;
    }
    return std::unexpected(FDB_RESULT_KEY_NOT_FOUND);
}

void SnapHandle::release() {
    if (--ref_cnt_kvs == 0) {
        if (!is_persisted_snapshot &&
            snap_tag_idx) { // the KVS did have items in WAL..
            return;
        }
        for (WalItem* item = key_tree.first(); item;) {
            WalItem* next_item =
                    IntrusiveAvlTree<WalItem, &WalItem::avl_keysnap>::next(
                            item);
            key_tree.remove(item);
            free(item->header->key);
            delete item->header;
            delete item;
            item = next_item;
        }
        delete this;
    }
}

WalIterator::WalIterator(FileMgr& file, SnapHandle& snapshot, bool key_order)
    : shandle(&snapshot),
      by_key(key_order),
      multi_kvs(snapshot.cmp_info.kvs != nullptr) {
    if (by_key) {
        key_shards = file.wal->key_shards.data();
    } else {
        seq_shards = file.wal->seq_shards.data();
    }
    num_shards = file.wal->num_shards;
    if (!snapshot.is_persisted_snapshot) {
        cursors.assign(num_shards, WalCursor{});
    }
}

std::expected<std::unique_ptr<WalIterator>, fdb_status> WalIterator::create(
        FileMgr& file, SnapHandle& shandle, bool by_key) {
    // Iteration over a sequence range requires the sequence tree
    if (!by_key && file.config->seqtree_opt != FDB_SEQTREE_USE) {
        return std::unexpected(FDB_RESULT_INVALID_CONFIG);
    }
    return std::unique_ptr<WalIterator>(new WalIterator(file, shandle, by_key));
}

bool WalIterator::is_my_kvs(WalItemHeader* header) const {
    if (multi_kvs) {
        fdb_kvs_id_t kv_id;
        buf2kvid(header->chunksize, header->key, &kv_id);
        if (kv_id != shandle->id) {
            return false;
        }
    }
    return true;
}

WalItem* WalIterator::search_greater_bykey(WalItem* query) {
    auto key_cmp = [this](const WalItemHeader& lhs,
                          const WalItemHeader& rhs) -> int {
        return __wal_cmp_bykey(lhs, rhs, shandle->cmp_info);
    };
    auto merge_cmp_bykey = [this](const WalCursor& lhs,
                                  const WalCursor& rhs) -> int {
        return __wal_cmp_bykey(
                *lhs.item->header, *rhs.item->header, shandle->cmp_info);
    };

    // search is a stateless operation, so re-initialize shard's merge-sort tree
    merge_tree.clear();
    for (size_t i = 0; i < num_shards; ++i) {
        WalItem* item = nullptr;
        std::unique_lock<AdaptiveMutex> shard_guard(key_shards[i].mutex);
        WalItemHeader* header = query ? key_shards[i]._map.search_greater(
                                                *query->header, key_cmp)
                                      : key_shards[i]._map.first();
        while (header) {
            if (!is_my_kvs(header)) {
                item = nullptr;
                break;
            }
            item = _wal_get_snap_item(header, shandle);
            if (item) {
                break;
            }
            header = IntrusiveAvlTree<WalItemHeader,
                                      &WalItemHeader::avl_key>::next(header);
        }
        shard_guard.unlock();
        if (item) {
            cursors[i].item = item;
            // re-insert into the merge-sorted AVL tree across all shards
            merge_tree.insert(cursors[i], merge_cmp_bykey);
        } else {
            cursors[i].item = nullptr;
        }
    } // done for all WAL shards

    cursor_pos = merge_tree.first();
    if (!cursor_pos) {
        item_prev = nullptr;
        return nullptr;
    }
    // save the current cursor position for reverse iteration
    item_prev = cursor_pos->item;
    return cursor_pos->item;
}

WalItem* WalIterator::search_greater_byseq(WalItem* query) {
    auto merge_cmp_byseq = [](const WalCursor& lhs,
                              const WalCursor& rhs) -> int {
        return __wal_cmp_byseq(*lhs.item, *rhs.item);
    };

    // search is a stateless operation, so re-initialize shard's merge-sort tree
    merge_tree.clear();
    for (size_t i = 0; i < num_shards; ++i) {
        WalItem *item = nullptr, *_item;
        std::unique_lock<AdaptiveMutex> shard_guard(seq_shards[i].mutex);
        WalItem* cur = query ? seq_shards[i]._map.search_greater(
                                       *query, __wal_cmp_byseq)
                             : seq_shards[i]._map.first();
        while (cur) {
            item = cur;
            if (!is_my_kvs(item->header)) {
                item = nullptr;
                break;
            }
            _item = _wal_get_snap_item(item->header, shandle);
            if (item == _item) {
                break;
            }
            item = nullptr;
            cur = IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::next(cur);
        }
        shard_guard.unlock();
        if (item) {
            cursors[i].item = item;
            // re-insert into the merge-sorted AVL tree across all shards
            merge_tree.insert(cursors[i], merge_cmp_byseq);
        } else {
            cursors[i].item = nullptr;
        }
    } // done for all WAL shards

    cursor_pos = merge_tree.first();
    if (!cursor_pos) {
        return nullptr;
    }
    // save the current cursor position for reverse iteration
    item_prev = cursor_pos->item;
    return cursor_pos->item;
}

WalItem* WalIterator::search_greater(WalItem* query) {
    if (shandle->is_persisted_snapshot) {
        if (by_key) {
            auto snap_cmp_bykey = [this](const WalItem& lhs,
                                         const WalItem& rhs) -> int {
                return __wal_cmp_bykey(
                        *lhs.header, *rhs.header, shandle->cmp_info);
            };
            snap_cursor_pos =
                    shandle->key_tree.search_greater(*query, snap_cmp_bykey);
            return snap_cursor_pos;
        }
        snap_cursor_pos =
                shandle->seq_tree.search_greater(*query, __wal_cmp_byseq);
        return snap_cursor_pos;
    }
    if (shandle->snap_tag_idx) {
        direction = IteratorDirection::Forward;
        if (by_key) {
            return search_greater_bykey(query);
        }
        return search_greater_byseq(query);
    } // else no items in WAL in snapshot..
    return nullptr;
}

WalItem* WalIterator::search_smaller_bykey(WalItem* query) {
    auto key_cmp = [this](const WalItemHeader& lhs,
                          const WalItemHeader& rhs) -> int {
        return __wal_cmp_bykey(lhs, rhs, shandle->cmp_info);
    };
    auto merge_cmp_bykey = [this](const WalCursor& lhs,
                                  const WalCursor& rhs) -> int {
        return __wal_cmp_bykey(
                *lhs.item->header, *rhs.item->header, shandle->cmp_info);
    };

    // search is a stateless operation, so re-initialize shard's merge-sort tree
    merge_tree.clear();
    for (size_t i = 0; i < num_shards; ++i) {
        WalItem* item = nullptr;
        std::unique_lock<AdaptiveMutex> shard_guard(key_shards[i].mutex);
        WalItemHeader* header = query ? key_shards[i]._map.search_smaller(
                                                *query->header, key_cmp)
                                      : key_shards[i]._map.last();
        while (header) {
            if (!is_my_kvs(header)) {
                item = nullptr;
                break;
            }
            item = _wal_get_snap_item(header, shandle);
            if (item) {
                break;
            }
            header = IntrusiveAvlTree<WalItemHeader,
                                      &WalItemHeader::avl_key>::prev(header);
        }
        shard_guard.unlock();
        if (item) {
            cursors[i].item = item;
            // re-insert into the merge-sorted AVL tree across all shards
            merge_tree.insert(cursors[i], merge_cmp_bykey);
        } else {
            cursors[i].item = nullptr;
        }
    } // done for all WAL shards

    cursor_pos = merge_tree.last();
    if (!cursor_pos) {
        item_prev = nullptr;
        return nullptr;
    }

    // save the current cursor position for reverse iteration
    item_prev = cursor_pos->item;
    return cursor_pos->item;
}

WalItem* WalIterator::search_smaller_byseq(WalItem* query) {
    auto merge_cmp_byseq = [](const WalCursor& lhs,
                              const WalCursor& rhs) -> int {
        return __wal_cmp_byseq(*lhs.item, *rhs.item);
    };

    // search is a stateless operation, so re-initialize shard's merge-sort tree
    merge_tree.clear();
    for (size_t i = 0; i < num_shards; ++i) {
        WalItem *item = nullptr, *_item;
        std::unique_lock<AdaptiveMutex> shard_guard(seq_shards[i].mutex);
        WalItem* cur = query ? seq_shards[i]._map.search_smaller(
                                       *query, __wal_cmp_byseq)
                             : seq_shards[i]._map.last();
        while (cur) {
            item = cur;

            if (!is_my_kvs(item->header)) {
                item = nullptr;
                break;
            }
            _item = _wal_get_snap_item(item->header, shandle);
            if (item == _item) {
                break;
            }
            item = nullptr;
            cur = IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::prev(cur);
        }
        shard_guard.unlock();
        if (item) {
            cursors[i].item = item;
            // re-insert into the merge-sorted AVL tree across all shards
            merge_tree.insert(cursors[i], merge_cmp_byseq);
        } else {
            cursors[i].item = nullptr;
        }
    } // done for all WAL shards

    cursor_pos = merge_tree.last();
    if (!cursor_pos) {
        item_prev = nullptr;
        return nullptr;
    }
    // save the current cursor position for reverse iteration
    item_prev = cursor_pos->item;
    return cursor_pos->item;
}

WalItem* WalIterator::search_smaller(WalItem* query) {
    if (shandle->is_persisted_snapshot) {
        if (by_key) {
            auto snap_cmp_bykey = [this](const WalItem& lhs,
                                         const WalItem& rhs) -> int {
                return __wal_cmp_bykey(
                        *lhs.header, *rhs.header, shandle->cmp_info);
            };
            snap_cursor_pos =
                    shandle->key_tree.search_smaller(*query, snap_cmp_bykey);
            return snap_cursor_pos;
        }
        snap_cursor_pos =
                shandle->seq_tree.search_smaller(*query, __wal_cmp_byseq);
        return snap_cursor_pos;
    }

    if (shandle->snap_tag_idx) {
        direction = IteratorDirection::Reverse;
        if (!by_key) {
            return search_smaller_byseq(query);
        }
        return search_smaller_bykey(query);
    } // else no items in WAL in for this snapshot..
    return nullptr;
}

// The following iterator movements are stateful..
WalItem* WalIterator::next_bykey() {
    auto merge_cmp_bykey = [this](const WalCursor& lhs,
                                  const WalCursor& rhs) -> int {
        return __wal_cmp_bykey(
                *lhs.item->header, *rhs.item->header, shandle->cmp_info);
    };
    WalCursor* cursor = cursor_pos;
    WalCursor cur_item = *cursor; // save cur item for merge sort
    WalItemHeader* header = cur_item.item->header;
    size_t cur_shard_num = cursor - cursors.data();
    WalItem* item = nullptr;

    item_prev = cursor->item; // save for direction change

    std::unique_lock<AdaptiveMutex> shard_guard(
            key_shards[cur_shard_num].mutex);
    header = IntrusiveAvlTree<WalItemHeader, &WalItemHeader::avl_key>::next(
            header);
    while (header) {
        if (!is_my_kvs(header)) {
            item = nullptr;
            break;
        }
        item = _wal_get_snap_item(header, shandle);
        if (item) {
            break;
        }
        header = IntrusiveAvlTree<WalItemHeader, &WalItemHeader::avl_key>::next(
                header);
    }
    shard_guard.unlock();
    merge_tree.remove(cursor);
    if (item) {
        // re-insert this merge sorted item back into merge-sort tree..
        cursors[cur_shard_num].item = item;
        merge_tree.insert(cursors[cur_shard_num], merge_cmp_bykey);
    } else {
        cursors[cur_shard_num].item = nullptr;
    }

    cursor_pos = merge_tree.search_greater(cur_item, merge_cmp_bykey);
    if (!cursor_pos) {
        return nullptr;
    }
    return cursor_pos->item;
}

WalItem* WalIterator::next_byseq() {
    auto merge_cmp_byseq = [](const WalCursor& lhs,
                              const WalCursor& rhs) -> int {
        return __wal_cmp_byseq(*lhs.item, *rhs.item);
    };
    WalCursor* cursor = cursor_pos;
    WalCursor cur_item = *cursor; // save cur item for merge sort
    size_t cur_shard_num = cursor - cursors.data();
    WalItem *item = nullptr, *_item;

    item_prev = cursor->item; // save for direction change

    std::unique_lock<AdaptiveMutex> shard_guard(
            seq_shards[cur_shard_num].mutex);
    WalItem* cur =
            IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::next(cur_item.item);
    while (cur) {
        item = cur;
        if (!is_my_kvs(item->header)) {
            item = nullptr;
            break;
        }
        _item = _wal_get_snap_item(item->header, shandle);
        if (item == _item) {
            break;
        }
        item = nullptr;
        cur = IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::next(cur);
    }
    shard_guard.unlock();
    merge_tree.remove(cursor);
    if (item) {
        cursors[cur_shard_num].item = item;
        // re-insert this merge sorted item back into merge-sort tree..
        merge_tree.insert(cursors[cur_shard_num], merge_cmp_byseq);
    } else {
        cursors[cur_shard_num].item = nullptr;
    }

    cursor_pos = merge_tree.search_greater(cur_item, merge_cmp_byseq);
    if (!cursor_pos) {
        return nullptr;
    }
    return cursor_pos->item;
}

WalItem* WalIterator::next() {
    WalItem* result = nullptr;
    if (shandle->is_persisted_snapshot) {
        if (by_key) {
            snap_cursor_pos =
                    IntrusiveAvlTree<WalItem, &WalItem::avl_keysnap>::next(
                            snap_cursor_pos);
        } else {
            snap_cursor_pos =
                    IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::next(
                            snap_cursor_pos);
        }
        return snap_cursor_pos;
    }

    if (!shandle->snap_tag_idx) { // no items in WAL in snapshot..
        return nullptr;
    }
    if (direction == IteratorDirection::Forward) {
        if (!cursor_pos) {
            return result;
        }
        if (by_key) {
            result = next_bykey();
        } else {
            result = next_byseq();
        }
    } else { // change of direction involves searching across all shards..
        if (!item_prev) {
            return result;
        }
        if (by_key) {
            result = search_greater_bykey(item_prev);
        } else {
            result = search_greater_byseq(item_prev);
        }
    }
    direction = IteratorDirection::Forward;
    return result;
}

WalItem* WalIterator::prev_bykey() {
    auto merge_cmp_bykey = [this](const WalCursor& lhs,
                                  const WalCursor& rhs) -> int {
        return __wal_cmp_bykey(
                *lhs.item->header, *rhs.item->header, shandle->cmp_info);
    };
    WalCursor* cursor = cursor_pos;
    WalCursor cur_item = *cursor; // save cur item for merge sort
    WalItemHeader* header = cur_item.item->header;
    size_t cur_shard_num = cursor - cursors.data();
    WalItem* item = nullptr;

    item_prev = cursor->item; // save for direction change

    std::unique_lock<AdaptiveMutex> shard_guard(
            key_shards[cur_shard_num].mutex);
    header = IntrusiveAvlTree<WalItemHeader, &WalItemHeader::avl_key>::prev(
            header);
    while (header) {
        if (!is_my_kvs(header)) {
            item = nullptr;
            break;
        }
        item = _wal_get_snap_item(header, shandle);
        if (item) {
            break;
        }
        header = IntrusiveAvlTree<WalItemHeader, &WalItemHeader::avl_key>::prev(
                header);
    }
    shard_guard.unlock();
    merge_tree.remove(cursor);
    if (item) {
        // re-insert this merge sorted item back into merge-sort tree..
        cursors[cur_shard_num].item = item;
        merge_tree.insert(cursors[cur_shard_num], merge_cmp_bykey);
    } else {
        cursors[cur_shard_num].item = nullptr;
    }

    cursor_pos = merge_tree.search_smaller(cur_item, merge_cmp_bykey);
    if (!cursor_pos) {
        return nullptr;
    }
    return cursor_pos->item;
}

WalItem* WalIterator::prev_byseq() {
    auto merge_cmp_byseq = [](const WalCursor& lhs,
                              const WalCursor& rhs) -> int {
        return __wal_cmp_byseq(*lhs.item, *rhs.item);
    };
    WalCursor* cursor = cursor_pos;
    WalCursor cur_item = *cursor; // save cur item for merge sort
    size_t cur_shard_num = cursor - cursors.data();
    WalItem *item = nullptr, *_item;

    item_prev = cursor->item; // save for direction change

    std::unique_lock<AdaptiveMutex> shard_guard(
            seq_shards[cur_shard_num].mutex);
    WalItem* cur =
            IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::prev(cur_item.item);
    while (cur) {
        item = cur;
        if (!is_my_kvs(item->header)) {
            item = nullptr;
            break;
        }
        _item = _wal_get_snap_item(item->header, shandle);
        if (item == _item) {
            break;
        }
        item = nullptr;
        cur = IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::prev(cur);
    }
    shard_guard.unlock();
    merge_tree.remove(cursor);
    if (item) {
        cursors[cur_shard_num].item = item;
        // re-insert this merge sorted item back into merge-sort tree..
        merge_tree.insert(cursors[cur_shard_num], merge_cmp_byseq);
    } else {
        cursors[cur_shard_num].item = nullptr;
    }

    cursor_pos = merge_tree.search_smaller(cur_item, merge_cmp_byseq);
    if (!cursor_pos) {
        return nullptr;
    }
    return cursor_pos->item;
}

WalItem* WalIterator::prev() {
    WalItem* result = nullptr;
    if (shandle->is_persisted_snapshot) {
        if (by_key) {
            snap_cursor_pos =
                    IntrusiveAvlTree<WalItem, &WalItem::avl_keysnap>::prev(
                            snap_cursor_pos);
        } else {
            snap_cursor_pos =
                    IntrusiveAvlTree<WalItem, &WalItem::avl_seq>::prev(
                            snap_cursor_pos);
        }
        return snap_cursor_pos;
    }

    if (!shandle->snap_tag_idx) { // no items in WAL in snapshot..
        return nullptr;
    }
    if (direction == IteratorDirection::Reverse) {
        if (!cursor_pos) {
            return result;
        }
        if (by_key) {
            result = prev_bykey();
        } else {
            result = prev_byseq();
        }
    } else { // change of direction involves searching across all shards..
        if (!item_prev) {
            return result;
        }
        if (by_key) {
            result = search_smaller_bykey(item_prev);
        } else {
            result = search_smaller_byseq(item_prev);
        }
    }
    direction = IteratorDirection::Reverse;
    return result;
}

WalItem* WalIterator::first_bykey() {
    WalItemHeader dummy_key;
    WalItem dummy_item;
    fdb_kvs_id_t kv_id = shandle->id;
    dummy_key.key = &kv_id;
    dummy_key.keylen = sizeof(fdb_kvs_id_t);
    dummy_item.header = &dummy_key;
    if (multi_kvs) {
        return search_greater_bykey(&dummy_item);
    } // else we are in single kv instance mode
    return search_greater_bykey(nullptr);
}

WalItem* WalIterator::first_byseq() {
    return search_greater_byseq(nullptr);
}

WalItem* WalIterator::first() {
    if (shandle->is_persisted_snapshot) {
        if (by_key) {
            snap_cursor_pos = shandle->key_tree.first();
        } else {
            snap_cursor_pos = shandle->seq_tree.first();
        }
        return snap_cursor_pos;
    }

    if (shandle->snap_tag_idx) {
        direction = IteratorDirection::Forward;
        if (by_key) {
            return first_bykey();
        }
        return first_byseq();
    } // else no items in WAL for this snapshot
    return nullptr;
}

WalItem* WalIterator::last_bykey() {
    WalItemHeader dummy_key;
    WalItem dummy_item;
    fdb_kvs_id_t kv_id = shandle->id + 1; // set to next higher KVS
    dummy_key.key = &kv_id;
    dummy_key.keylen = sizeof(fdb_kvs_id_t);
    dummy_item.header = &dummy_key;
    if (multi_kvs) {
        return search_smaller_bykey(&dummy_item);
    } // else search go to last element in single kv instance mode..
    return search_smaller_bykey(nullptr);
}

WalItem* WalIterator::last_byseq() {
    return search_smaller_byseq(nullptr);
}

WalItem* WalIterator::last() {
    if (shandle->is_persisted_snapshot) {
        if (by_key) {
            snap_cursor_pos = shandle->key_tree.last();
        } else {
            snap_cursor_pos = shandle->seq_tree.last();
        }
        return snap_cursor_pos;
    }

    if (shandle->snap_tag_idx) { // no items in WAL in snapshot..
        direction = IteratorDirection::Reverse;
        if (by_key) {
            return last_bykey();
        }
        return last_byseq();
    }
    return nullptr;
}

// discard all entries
fdb_status Wal::close_impl(WalDiscardType type,
                           void* aux,
                           ErrLogCallback* log_callback) {
    WalItem* item;
    WalItemHeader* header;
    SnapHandle* shandle;
    // kv_id_req is only used (and set) when type is WalDiscardType::KvIns
    fdb_kvs_id_t kv_id, kv_id_req = 0;
    bool committed;
    size_t i = 0, seq_shard_num;
    size_t num_shards_arg = get_num_shards();
    SnapHandle query;

    if (type == WalDiscardType::KvIns) { // multi KV ins mode
        if (aux == nullptr) { // aux must contain pointer to KV ID
            return FDB_RESULT_INVALID_ARGS;
        }
        kv_id_req = *(fdb_kvs_id_t*)aux;
        query.id = kv_id_req;
        query.snap_tag_idx = 0;
        shandle = wal_snapshot_tree.search_greater(query, _wal_snap_cmp);
        if (shandle && shandle->id != kv_id_req) {
            shandle = nullptr;
        }
        // cleanup any snapshot handles not reclaimed by wal_flush
        for (SnapHandle* next_shandle = nullptr; shandle;
             shandle = next_shandle) {
            if (_wal_snap_is_immutable(shandle)) {
                fdb_log(log_callback,
                        FDB_RESULT_INVALID_ARGS,
                        "WAL closed before snapshot close in kv id {} in file "
                        "{}",
                        shandle->id,
                        file->filename.c_str());
            }
            if (shandle->id != kv_id_req) {
                break;
            }
            next_shandle =
                    IntrusiveAvlTree<SnapHandle, &SnapHandle::avl_id>::next(
                            shandle);
            wal_snapshot_tree.remove(shandle);
            delete shandle;
        }
    } else {
        // cleanup all snapshot handles not reclaimed by wal_flush
        for (SnapHandle *s = wal_snapshot_tree.first(), *next_s = nullptr; s;
             s = next_s) {
            if (_wal_snap_is_immutable(s)) {
                fdb_log(log_callback,
                        FDB_RESULT_INVALID_ARGS,
                        "WAL closed before snapshot close in kv id {} with {} "
                        "docs in file {}",
                        s->id,
                        s->wal_ndocs.load(),
                        file->filename.c_str());
            }
            next_s = IntrusiveAvlTree<SnapHandle, &SnapHandle::avl_id>::next(s);
            wal_snapshot_tree.remove(s);
            delete s;
        }
    }

    for (; i < num_shards_arg; ++i) {
        std::unique_lock<AdaptiveMutex> shard_guard(key_shards[i].mutex);
        header = key_shards[i]._map.first();
        while (header) {
            if (type == WalDiscardType::KvIns) { // multi KV ins mode
                buf2kvid(header->chunksize, header->key, &kv_id);
                // begin while loop only on matching KV ID
                item = (kv_id == kv_id_req) ? header->items.front() : nullptr;
            } else {
                kv_id = 0;
                item = header->items.front();
            }

            committed = false;
            while (item) {
                if (type == WalDiscardType::All ||
                    (type == WalDiscardType::UncommittedOnly &&
                     !(item->flag & WAL_ITEM_COMMITTED)) ||
                    type == WalDiscardType::KvIns) {
                    // remove from header's list
                    WalItem* next_item = header->items.remove(*item);
                    if (!(item->flag & WAL_ITEM_COMMITTED)) {
                        // and also remove from transaction's list
                        item->txn->items->list.remove(*item);
                        if (item->action != WAL_ACT_REMOVE) {
                            // mark as stale if item is not committed and not an immediate remove
                            file->mark_stale(item->offset, item->doc_size);
                        }
                    } else {
                        // committed item exists and will be removed
                        committed = true;
                    }

                    if (file->config->seqtree_opt == FDB_SEQTREE_USE) {
                        // remove from seq hash table
                        seq_shard_num = item->seqnum % num_shards_arg;
                        std::scoped_lock seq_shard_guard(
                                seq_shards[seq_shard_num].mutex);
                        seq_shards[seq_shard_num]._map.remove(item);
                    }

                    if (item->action != WAL_ACT_REMOVE) {
                        datasize.fetch_sub(item->doc_size,
                                           std::memory_order_relaxed);
                    }
                    if (item->txn_id == file->global_txn.txn_id || committed) {
                        if (item->action != WAL_ACT_INSERT) {
                            update_stat(kv_id, WalUpdateType::DropDelete);
                        } else {
                            update_stat(kv_id, WalUpdateType::DropSet);
                        }
                        num_flushable.fetch_sub(1);
                    }
                    delete item;
                    size.fetch_sub(1);
                    item = next_item;
                } else {
                    item = IntrusiveList<WalItem, &WalItem::list_elem>::next(
                            item);
                }
            }
            WalItemHeader* next_header =
                    IntrusiveAvlTree<WalItemHeader,
                                     &WalItemHeader::avl_key>::next(header);

            if (header->items.empty()) {
                // wal_item_header becomes empty
                // free header and remove from key map
                key_shards[i]._map.remove(header);
                free(header->key);
                delete header;
            }
            header = next_header;
        }
        shard_guard.unlock();
    }

    return FDB_RESULT_SUCCESS;
}

fdb_status Wal::close(ErrLogCallback* log_callback) {
    return close_impl(WalDiscardType::UncommittedOnly, nullptr, log_callback);
}

// discard all WAL entries
fdb_status Wal::shutdown(ErrLogCallback* log_callback) {
    fdb_status wr = close_impl(WalDiscardType::All, nullptr, log_callback);
    size.store(0);
    num_flushable.store(0);
    datasize.store(0);
    isPopulated.store(0);
    return wr;
}

// discard all WAL entries belonging to KV_ID
fdb_status Wal::close_kv_ins(fdb_kvs_id_t kv_id, ErrLogCallback* log_callback) {
    return close_impl(WalDiscardType::KvIns, &kv_id, log_callback);
}

bool Wal::try_restore() {
    uint8_t expected = 0;
    return isPopulated.compare_exchange_strong(expected, 1);
}

size_t Wal::get_size() {
    return size.load();
}

size_t Wal::get_num_shards() {
    return num_shards;
}

size_t Wal::get_num_flushable() {
    return num_flushable.load();
}

size_t Wal::get_num_docs() {
    return kvs_stat_get_sum(file, KvsStatAttr::WalNumDocs);
}

size_t Wal::get_num_deletes() {
    return kvs_stat_get_sum(file, KvsStatAttr::WalNumDeletes);
}

size_t Wal::get_datasize() {
    return datasize.load(std::memory_order_relaxed);
}

void Wal::set_dirty_status(WalDirtyStatus status, bool set_on_non_pending) {
    std::unique_lock<AdaptiveMutex> wal_guard(mutex);
    if (set_on_non_pending && wal_dirty == WalDirtyStatus::Pending) {
        wal_guard.unlock();
        return;
    }
    wal_dirty = status;
    wal_guard.unlock();
}

WalDirtyStatus Wal::get_dirty_status() {
    WalDirtyStatus ret;
    std::scoped_lock wal_guard(mutex);
    ret = wal_dirty;
    return ret;
}
