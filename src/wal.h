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

#include "adaptive_mutex.h"
#include "internal_types.h"
#include "intrusive.h"
#include "libforestdb/fdb_errors.h"
#include "raii_utils.h"

#include <atomic>
#include <cstdint>
#include <expected>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <utility>
#include <vector>

class DocioHandle;

typedef uint8_t wal_item_action;
enum{
    WAL_ACT_INSERT,
    WAL_ACT_LOGICAL_REMOVE, // An item is marked as "DELETED" by removing its doc body only.
    WAL_ACT_REMOVE // An item (key, metadata, body) is removed immediately.
};
enum class WalInsertBy : uint8_t {
    WAL_INS_WRITER = 0, // normal writer inserting
    WAL_INS_COMPACT_PHASE1, // compactor in first phase moving unique docs
    WAL_INS_COMPACT_PHASE2 // compactor in delta phase (catchup, uncommitted)
};

struct WalItemHeader;
struct SnapHandle;

#define WAL_ITEM_COMMITTED (0x01)
#define WAL_ITEM_FLUSH_READY (0x02)
#define WAL_ITEM_MULTI_KV_INS_MODE (0x04)
#define WAL_ITEM_FLUSHED_OUT (0x08)
struct WalItem {
    IntrusiveListHook<WalItem> list_elem; // for wal_item_header's 'items'
    IntrusiveAvlHook<WalItem> avl_seq; // used for indexing by sequence number
    WalItemHeader* header{nullptr};
    Transaction* txn{nullptr};
    uint64_t txn_id{0}; // used to track closed transactions
    SnapHandle* shandle{nullptr}; // Pointer into wal_snapshot_tree for KV Store
    wal_item_action action{WAL_ACT_INSERT};
    std::atomic<uint8_t> flag{0};
    uint32_t doc_size{0};
    uint64_t offset{0};
    fdb_seqnum_t seqnum{0};
    uint64_t old_offset{0};
    union { // for offset-based sorting for WAL flush
        IntrusiveListHook<WalItem> list_elem_txn{}; // for transaction
        IntrusiveAvlHook<WalItem> avl_flush;
        IntrusiveListHook<WalItem> list_elem_flush;
        IntrusiveAvlHook<WalItem>
                avl_keysnap; // for durable snapshot unique key lookup
    };
};

struct WalTxnItems {
    IntrusiveList<WalItem, &WalItem::list_elem_txn> list;
};

struct WalItemHeader {
    IntrusiveAvlHook<WalItemHeader> avl_key;
    void* key{nullptr};
    uint16_t keylen{0};
    uint8_t chunksize{0};
    IntrusiveList<WalItem, &WalItem::list_elem> items;
};

typedef uint64_t wal_snapid_t;
struct SnapHandle {
    SnapHandle() = default;
    ~SnapHandle();
    SnapHandle(const SnapHandle&) = delete;
    SnapHandle& operator=(const SnapHandle&) = delete;

    /**
     * Create a persisted (durable) WAL snapshot for a specific KV store.
     *
     * The snapshot starts out with a reference count of one, and must be
     * released with release().
     *
     * @param file the underlying file
     * @param txn the active transaction at the time of snapshot creation
     * @param seqnum the highest sequence number for this persisted snapshot
     *               (must not be FDB_SNAPSHOT_INMEM)
     * @param key_cmp_info custom comparison function
     * @return the new snapshot
     */
    static SnapHandle* open_durable(FileMgr& file,
                                    Transaction* txn,
                                    fdb_seqnum_t seqnum,
                                    KeyCmpInfo& key_cmp_info);

    /**
     * Clone this snapshot by taking another reference to it.
     *
     * @param snap_seqnum the sequence number at which the snapshot is to be
     *                    taken; must be FDB_SNAPSHOT_INMEM or the sequence
     *                    number of this snapshot
     * @return this snapshot (to be released with release()), or
     *         FDB_RESULT_INVALID_ARGS if the sequence number doesn't match
     */
    std::expected<SnapHandle*, fdb_status> clone(fdb_seqnum_t snap_seqnum);

    /**
     * Copy the latest committed version of every item of this KV store in
     * the WAL into the snapshot's immutable trees.
     *
     * @param file the underlying file
     * @param is_multi_kv whether the WAL holds multiple KV stores
     */
    void copy_from_wal(FileMgr& file, bool is_multi_kv);

    /**
     * Insert an immutable document into the snapshot's own trees.
     *
     * Used by _fdb_restore_wal() to load the items of a persisted snapshot
     * opened from disk. The snapshot takes ownership of doc.key.
     *
     * @param doc the document to insert
     * @param offset the offset of the document
     */
    void insert(const fdb_doc& doc, uint64_t offset);

    /**
     * Release a reference to the snapshot, and free it when the last
     * reference is gone (unless it is a snapshot of items still in the WAL,
     * which the WAL frees).
     *
     * The snapshot must not be used after this call.
     */
    void release();

    /**
     * Link to the tree of snapshots indexed by (kvs_id, snap_id) pair.
     */
    IntrusiveAvlHook<SnapHandle> avl_id{};
    /**
     * Unique KV Store ID (keep as second member).
     */
    fdb_kvs_id_t id = 0;
    /**
     * Back pointer to index into the global WAL snapshot array
     */
    wal_snapid_t snap_tag_idx = 0;
    /**
     * Snapshot stop index that denotes a WAL flush
     */
    wal_snapid_t snap_stop_idx = 0;
    /**
     * Incremented on snapshot_open, decremented on snapshot_close(Write Barrier)
     * Reference count to avoid copy if same KV store WAL snapshot is cloned.
     */
    std::atomic<uint16_t> ref_cnt_kvs{0};
    /**
     * Did wal_flush make me inaccessible to later snapshots, (Read-Write Barrier)
     */
    bool is_flushed = false;
    /**
     * Is this a persistent snapshot completely separate from WAL.
     */
    bool is_persisted_snapshot = false;
    /**
     * Number of WAL items put into this snapshot before it became immutable.
     */
    std::atomic<uint64_t> wal_ndocs{0};
    /**
     * Highest sequence number seen in this KV store snapshot.
     */
    fdb_seqnum_t seqnum = 0;
    /**
     * Transaction that the handle was in at the time of snapshot creation.
     */
    Transaction* snap_txn = nullptr;
    /**
     * Local DB stats for cloned snapshots
     */
    KvsStat stat{};
    /**
     * Custom compare function context and callback set by user.
     * TODO: Store original pointer on which snapshot was taken & use to clone
     * index nodes as well!
     */
    KeyCmpInfo cmp_info{};
    /**
     * AVL tree to store unflushed WAL entries of a snapshot by key range
     */
    IntrusiveAvlTree<WalItem, &WalItem::avl_keysnap> key_tree{};
    /**
     * AVL tree to store unflushed WAL entries of a snapshot by sequence number
     */
    IntrusiveAvlTree<WalItem, &WalItem::avl_seq> seq_tree{};
};

struct WalKvsDeltaStat {
    int64_t nlivenodes = 0;
    int64_t ndocs = 0;
    int64_t ndeletes = 0;
    int64_t datasize = 0;
    int64_t deltasize = 0;
};

using WalStaleSeqList = std::set<std::pair<fdb_kvs_id_t, fdb_seqnum_t>>;
using WalKvsDeltaStats = std::map<fdb_kvs_id_t, WalKvsDeltaStat>;

typedef fdb_status wal_flush_func(fdb_kvs_handle* handle,
                                  WalItem* item,
                                  WalStaleSeqList* stale_seqnum_list,
                                  WalKvsDeltaStats* kvs_delta_stats);

/**
 * Pointer of function that purges stale entries from the sequence tree
 * as part of WAL flush.
 */
typedef fdb_status wal_flush_seq_purge_func(fdb_kvs_handle* handle,
                                            WalStaleSeqList* stale_seqnum_list,
                                            WalKvsDeltaStats* kvs_delta_stats);

/**
 * Pointer of function that updates a KV store stats for each WAL flush
 */
typedef void wal_flush_kvs_delta_stats_func(FileMgr* file,
                                            WalKvsDeltaStats* kvs_delta_stats);

typedef fdb_status wal_get_old_offset_func(fdb_kvs_handle* handle,
                                           WalItem* item,
                                           uint64_t* old_offset);

/**
 * Dirty status of the WAL.
 */
enum class WalDirtyStatus : uint8_t {
    /** No updates since the last WAL flush. */
    Clean,
    /** The WAL holds updates that are not yet flushed to the index. */
    Dirty,
    /**
     * WAL items were flushed into the index but not committed yet, so the
     * next commit must also flush the WAL.
     */
    Pending,
};

template <typename T, IntrusiveAvlHook<T> T::* Hook>
struct WalShard {
    IntrusiveAvlTree<T, Hook> _map{};
    // protects _map
    AdaptiveMutex mutex;
};

using WalKeyShard = WalShard<WalItemHeader, &WalItemHeader::avl_key>;
using WalSeqShard = WalShard<WalItem, &WalItem::avl_seq>;

struct WalFlushItems;

/** How an item update changes the WAL statistics of a KV store. */
enum class WalUpdateType {
    /** A new deleted item inserted into WAL. */
    NewDel,
    /** A new non-deleted item inserted into WAL. */
    NewSet,
    /** A set item updated to be deleted. */
    SetToDel,
    /** A deleted item updated to a set. */
    DelToSet,
    /** A deleted item is de-duplicated or dropped. */
    DropDelete,
    /** A set item is de-duplicated or dropped. */
    DropSet,
};

/** Which WAL items to discard when closing the WAL. */
enum class WalDiscardType {
    /** Discard only the items of uncommitted transactions. */
    UncommittedOnly,
    /** Discard all items. */
    All,
    /** Discard all items belonging to a single KV store. */
    KvIns,
};

struct Wal {
    /** Set up the shards and the snapshot tree of an empty WAL. */
    fdb_status init();
    bool is_initialized();
    /** Free all WAL shards. */
    fdb_status destroy();
    bool try_restore();

    fdb_status insert(Transaction* txn,
                      KeyCmpInfo* cmp_info,
                      fdb_doc* doc,
                      uint64_t offset,
                      WalInsertBy caller);
    fdb_status immediate_remove(Transaction* txn,
                                KeyCmpInfo* cmp_info,
                                fdb_doc* doc,
                                uint64_t offset,
                                WalInsertBy caller);
    std::expected<uint64_t, fdb_status> find(Transaction* txn,
                                             KeyCmpInfo* cmp_info,
                                             SnapHandle* shandle,
                                             fdb_doc* doc);
    std::expected<uint64_t, fdb_status> find_kv_id(Transaction* txn,
                                                   fdb_kvs_id_t kv_id,
                                                   KeyCmpInfo* cmp_info,
                                                   SnapHandle* shandle,
                                                   fdb_doc* doc);
    fdb_status commit(Transaction* txn, ErrLogCallback* log_callback);
    fdb_status release_flushed_items(WalFlushItems* flush_items);
    fdb_status flush(fdb_kvs_handle* handle,
                     wal_flush_func* flush_func,
                     wal_get_old_offset_func* get_old_offset,
                     wal_flush_seq_purge_func* seq_purge_func,
                     wal_flush_kvs_delta_stats_func* delta_stats_func,
                     WalFlushItems* flush_items);
    fdb_status flush_by_compactor(
            fdb_kvs_handle* handle,
            wal_flush_func* flush_func,
            wal_get_old_offset_func* get_old_offset,
            wal_flush_seq_purge_func* seq_purge_func,
            wal_flush_kvs_delta_stats_func* delta_stats_func,
            WalFlushItems* flush_items);
    fdb_status close(ErrLogCallback* log_callback);
    /** Discard all WAL entries. */
    fdb_status shutdown(ErrLogCallback* log_callback);
    fdb_status close_kv_ins(fdb_kvs_id_t kv_id, ErrLogCallback* log_callback);

    size_t get_size();
    size_t get_num_shards();
    size_t get_num_flushable();
    size_t get_num_docs();
    size_t get_num_deletes();
    size_t get_datasize();
    void set_dirty_status(WalDirtyStatus status,
                          bool set_on_non_pending = false);
    WalDirtyStatus get_dirty_status();

    /** The file owning this WAL (set by filemgr::open()). */
    FileMgr* file = nullptr;
    bool initialized = false;
    std::atomic<uint8_t>
            isPopulated; // Set when WAL is first populated OR restored
    std::atomic<uint32_t> size; // total # entries in WAL (uint32_t)
    std::atomic<uint32_t>
            num_flushable; // # flushable entries in WAL (uint32_t)
    std::atomic<uint64_t> datasize; // total data size in WAL (uint64_t)
    WalDirtyStatus wal_dirty;
    // tree of all 'wal_item_header' (keys) in shard
    std::vector<WalKeyShard> key_shards;
    // indexes 'wal_item's seq num in WAL shard (empty if the sequence tree
    // isn't used)
    std::vector<WalSeqShard> seq_shards;
    size_t num_shards;
    // Global shared WAL Snapshot Data
    IntrusiveAvlTree<SnapHandle, &SnapHandle::avl_id> wal_snapshot_tree;
    // protects the transaction list and the snapshot tree
    AdaptiveMutex mutex;

private:
    SnapHandle* get_latest_snapshot(fdb_kvs_id_t kv_id);
    SnapHandle* fetch_snapshot(fdb_kvs_id_t kv_id);
    void update_stat(fdb_kvs_id_t kv_id, WalUpdateType type);
    fdb_status insert_impl(Transaction* txn,
                           KeyCmpInfo* cmp_info,
                           fdb_doc* doc,
                           uint64_t offset,
                           WalInsertBy caller,
                           bool immediate_remove);
    std::expected<uint64_t, fdb_status> find_impl(Transaction* txn,
                                                  fdb_kvs_id_t kv_id,
                                                  KeyCmpInfo* cmp_info,
                                                  SnapHandle* shandle,
                                                  fdb_doc* doc);
    void free_item(WalItem* item);
    void release_item(size_t shard_num, fdb_kvs_id_t kv_id, WalItem* item);
    WalItem* release_items(size_t shard_num, WalItem* item);
    void snap_mark_flushed();
    fdb_status flush_impl(fdb_kvs_handle* handle,
                          wal_flush_func* flush_func,
                          wal_get_old_offset_func* get_old_offset,
                          wal_flush_seq_purge_func* seq_purge_func,
                          wal_flush_kvs_delta_stats_func* delta_stats_func,
                          WalFlushItems* flush_items,
                          bool by_compactor);
    fdb_status close_impl(WalDiscardType type,
                          void* aux,
                          ErrLogCallback* log_callback);
};

struct WalCursor {
    IntrusiveAvlHook<WalCursor>
            avl_merge; // avl node for merge sort across all shards
    WalItem* item; // pointer to the shared WAL snapshot item
    WalItem* first_item; // first key/seqnum item in snapshot of shard
    WalItem* last_item; // last key/seqnum item in snapshot of shard
};

/**
 * Iterator over the items of a KV store snapshot in the shared, sharded WAL.
 *
 * The iterator merge-sorts the items of all WAL shards, ordered by key or by
 * sequence number. For a persisted snapshot it walks the snapshot's own key
 * or sequence tree instead.
 */
struct WalIterator {
public:
    /**
     * Create an iterator over the WAL items of a snapshot.
     *
     * @param file the underlying ForestDB database file shared by all KV
     *             stores
     * @param shandle the snapshot to iterate (must outlive the iterator)
     * @param by_key iterate by key if true, otherwise by sequence number
     * @return the new iterator, or FDB_RESULT_INVALID_CONFIG if iterating by
     *         sequence number when the file doesn't use a sequence tree
     */
    static std::expected<std::unique_ptr<WalIterator>, fdb_status> create(
            FileMgr& file, SnapHandle& shandle, bool by_key);

    WalIterator(const WalIterator&) = delete;
    WalIterator& operator=(const WalIterator&) = delete;

    /**
     * Position the iterator at the query key/seqnum, or at the next greater
     * one if the query doesn't exist.
     *
     * @param query the item holding the key/seqnum to search for
     * @return the item at the new position, or nullptr if there is none
     */
    WalItem* search_greater(WalItem* query);

    /**
     * Position the iterator at the query key/seqnum, or at the next smaller
     * one if the query doesn't exist.
     *
     * @param query the item holding the key/seqnum to search for
     * @return the item at the new position, or nullptr if there is none
     */
    WalItem* search_smaller(WalItem* query);

    /**
     * Move the iterator to the next key/seqnum.
     *
     * @return the item at the new position, or nullptr if there is none
     */
    WalItem* next();

    /**
     * Move the iterator to the previous key/seqnum.
     *
     * @return the item at the new position, or nullptr if there is none
     */
    WalItem* prev();

    /**
     * Position the iterator at the first key/seqnum of the KV store snapshot.
     *
     * @return the first item, or nullptr if there is none
     */
    WalItem* first();

    /**
     * Position the iterator at the last key/seqnum of the KV store snapshot.
     *
     * @return the last item, or nullptr if there is none
     */
    WalItem* last();

private:
    WalIterator(FileMgr& file, SnapHandle& snapshot, bool key_order);

    bool is_my_kvs(WalItemHeader* header) const;
    WalItem* search_greater_bykey(WalItem* query);
    WalItem* search_greater_byseq(WalItem* query);
    WalItem* search_smaller_bykey(WalItem* query);
    WalItem* search_smaller_byseq(WalItem* query);
    WalItem* next_bykey();
    WalItem* next_byseq();
    WalItem* prev_bykey();
    WalItem* prev_byseq();
    WalItem* first_bykey();
    WalItem* first_byseq();
    WalItem* last_bykey();
    WalItem* last_byseq();

    SnapHandle* shandle = nullptr; // Pointer to KVS snapshot handle.
    WalKeyShard* key_shards = nullptr;
    WalSeqShard* seq_shards = nullptr;
    size_t num_shards = 0; // number of shards in the global shared WAL key/seq
    bool by_key =
            false; // if not set means iteration is by sequence number range
    bool multi_kvs = false; // single kv mode vs multi kv instance mode
    IteratorDirection direction =
            IteratorDirection::None; // forward/backward/none to
                                     // avoid grabbing all locks
    IntrusiveAvlTree<WalCursor, &WalCursor::avl_merge>
            merge_tree{}; // AVL tree to perform merge-sort over cursors
    WalCursor* cursor_pos =
            nullptr; // points to shard that returns current item
    WalItem* snap_cursor_pos = nullptr; // cursor for persisted snapshot trees
    WalItem* item_prev = nullptr; // points to previous iterator item returned
    SmallBuffer<WalCursor, 64> cursors; // cursor to item from each shard's tree
};

struct WalFlushItems {
    bool sorted = false;
    union {
        IntrusiveAvlTree<WalItem, &WalItem::avl_flush>
                tree; // if WAL items are to be sorted by offset
        IntrusiveList<WalItem, &WalItem::list_elem_flush>
                list; // if WAL items need not be sorted
    };
    WalFlushItems() : list{} {
    }
};
