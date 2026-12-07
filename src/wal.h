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

#ifndef _JSAHN_WAL_H
#define _JSAHN_WAL_H

#include <stdint.h>

#include <expected>
#include <list>
#include <memory>
#include <mutex>
#include <vector>

#include "avltree.h"
#include "hash.h"
#include "internal_types.h"
#include "libforestdb/fdb_errors.h"
#include "list.h"
#include <atomic>

struct DocioHandle;

typedef uint8_t wal_item_action;
enum{
    WAL_ACT_INSERT,
    WAL_ACT_LOGICAL_REMOVE, // An item is marked as "DELETED" by removing its doc body only.
    WAL_ACT_REMOVE // An item (key, metadata, body) is removed immediately.
};
enum class wal_insert_by : uint8_t {
    WAL_INS_WRITER = 0, // normal writer inserting
    WAL_INS_COMPACT_PHASE1, // compactor in first phase moving unique docs
    WAL_INS_COMPACT_PHASE2 // compactor in delta phase (catchup, uncommitted)
};

struct wal_item_header{
    struct avl_node avl_key;
    void *key;
    uint16_t keylen;
    uint8_t chunksize;
    struct list items;
};

typedef uint64_t wal_snapid_t;
struct snap_handle {
    snap_handle() {
        avl_init(&key_tree, nullptr);
        avl_init(&seq_tree, nullptr);
    }
    ~snap_handle();
    snap_handle(const snap_handle&) = delete;
    snap_handle& operator=(const snap_handle&) = delete;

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
    static snap_handle* open_durable(filemgr& file,
                                     fdb_txn* txn,
                                     fdb_seqnum_t seqnum,
                                     _fdb_key_cmp_info& key_cmp_info);

    /**
     * Clone this snapshot by taking another reference to it.
     *
     * @param snap_seqnum the sequence number at which the snapshot is to be
     *                    taken; must be FDB_SNAPSHOT_INMEM or the sequence
     *                    number of this snapshot
     * @return this snapshot (to be released with release()), or
     *         FDB_RESULT_INVALID_ARGS if the sequence number doesn't match
     */
    std::expected<snap_handle*, fdb_status> clone(fdb_seqnum_t snap_seqnum);

    /**
     * Copy the latest committed version of every item of this KV store in
     * the WAL into the snapshot's immutable trees.
     *
     * @param file the underlying file
     * @param is_multi_kv whether the WAL holds multiple KV stores
     */
    void copy_from_wal(filemgr& file, bool is_multi_kv);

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
    struct avl_node avl_id{};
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
    fdb_txn* snap_txn = nullptr;
    /**
     * Local DB stats for cloned snapshots
     */
    struct kvs_stat stat{};
    /**
     * Custom compare function context and callback set by user.
     * TODO: Store original pointer on which snapshot was taken & use to clone
     * index nodes as well!
     */
    struct _fdb_key_cmp_info cmp_info{};
    /**
     * AVL tree to store unflushed WAL entries of a snapshot by key range
     */
    struct avl_tree key_tree{};
    /**
     * AVL tree to store unflushed WAL entries of a snapshot by sequence number
     */
    struct avl_tree seq_tree{};
};

static_assert(std::is_standard_layout_v<snap_handle>,
              "_get_entry() requires snap_handle to be standard layout");

#define WAL_ITEM_COMMITTED (0x01)
#define WAL_ITEM_FLUSH_READY (0x02)
#define WAL_ITEM_MULTI_KV_INS_MODE (0x04)
#define WAL_ITEM_FLUSHED_OUT (0x08)
struct wal_item{
    struct list_elem list_elem; // for wal_item_header's 'items'
    struct avl_node avl_seq; // used for indexing by sequence number
    struct wal_item_header *header;
    fdb_txn *txn;
    uint64_t txn_id; // used to track closed transactions
    struct snap_handle *shandle; // Pointer into wal_snapshot_tree for KV Store
    wal_item_action action;
    std::atomic<uint8_t> flag;
    uint32_t doc_size;
    uint64_t offset;
    fdb_seqnum_t seqnum;
    uint64_t old_offset;
    union { // for offset-based sorting for WAL flush
        struct list_elem list_elem_txn; // for transaction
        struct avl_node avl_flush;
        struct list_elem list_elem_flush;
        struct avl_node avl_keysnap; // for durable snapshot unique key lookup
    };
};

typedef fdb_status wal_flush_func(fdb_kvs_handle* handle,
                                  struct wal_item* item,
                                  struct avl_tree* stale_seqnum_list,
                                  struct avl_tree* kvs_delta_stats);

/**
 * Pointer of function that purges stale entries from the sequence tree
 * as part of WAL flush.
 */
typedef fdb_status wal_flush_seq_purge_func(fdb_kvs_handle* handle,
                                            struct avl_tree* stale_seqnum_list,
                                            struct avl_tree* kvs_delta_stats);

/**
 * Pointer of function that updates a KV store stats for each WAL flush
 */
typedef void wal_flush_kvs_delta_stats_func(struct filemgr *file,
                                            avl_tree *kvs_delta_stats);

typedef fdb_status wal_get_old_offset_func(fdb_kvs_handle* handle,
                                           struct wal_item* item,
                                           uint64_t* old_offset);

typedef uint8_t wal_dirty_t;
enum {
    FDB_WAL_CLEAN = 0,
    FDB_WAL_DIRTY = 1,
    FDB_WAL_PENDING = 2
};

struct wal_shard {
    struct avl_tree _map{};
    // protects _map
    std::mutex mutex;
};

/** How an item update changes the WAL statistics of a KV store. */
typedef enum _wal_update_type_t {
    _WAL_NEW_DEL, // A new deleted item inserted into WAL
    _WAL_NEW_SET, // A new non-deleted item inserted into WAL
    _WAL_SET_TO_DEL, // A set item updated to be deleted
    _WAL_DEL_TO_SET, // A deleted item updated to a set
    _WAL_DROP_DELETE, // A deleted item is de-duplicated or dropped
    _WAL_DROP_SET // A set item is de-duplicated or dropped
} _wal_update_type;

/** Which WAL items to discard when closing the WAL. */
typedef enum wal_discard_type {
    WAL_DISCARD_UNCOMMITTED_ONLY,
    WAL_DISCARD_ALL,
    WAL_DISCARD_KV_INS,
} wal_discard_t;

struct wal {
    /** Set up the shards and the snapshot tree of an empty WAL. */
    fdb_status init();
    bool is_initialized();
    /** Free all WAL shards. */
    fdb_status destroy();
    bool try_restore();

    fdb_status insert(fdb_txn* txn,
                      struct _fdb_key_cmp_info* cmp_info,
                      fdb_doc* doc,
                      uint64_t offset,
                      wal_insert_by caller);
    fdb_status immediate_remove(fdb_txn* txn,
                                struct _fdb_key_cmp_info* cmp_info,
                                fdb_doc* doc,
                                uint64_t offset,
                                wal_insert_by caller);
    fdb_status find(fdb_txn* txn,
                    struct _fdb_key_cmp_info* cmp_info,
                    struct snap_handle* shandle,
                    fdb_doc* doc,
                    uint64_t* offset);
    fdb_status find_kv_id(fdb_txn* txn,
                          fdb_kvs_id_t kv_id,
                          struct _fdb_key_cmp_info* cmp_info,
                          struct snap_handle* shandle,
                          fdb_doc* doc,
                          uint64_t* offset);
    fdb_status commit(fdb_txn* txn, err_log_callback* log_callback);
    fdb_status release_flushed_items(union wal_flush_items* flush_items);
    fdb_status flush(fdb_kvs_handle* handle,
                     wal_flush_func* flush_func,
                     wal_get_old_offset_func* get_old_offset,
                     wal_flush_seq_purge_func* seq_purge_func,
                     wal_flush_kvs_delta_stats_func* delta_stats_func,
                     union wal_flush_items* flush_items);
    fdb_status flush_by_compactor(
            fdb_kvs_handle* handle,
            wal_flush_func* flush_func,
            wal_get_old_offset_func* get_old_offset,
            wal_flush_seq_purge_func* seq_purge_func,
            wal_flush_kvs_delta_stats_func* delta_stats_func,
            union wal_flush_items* flush_items);
    fdb_status close(err_log_callback* log_callback);
    /** Discard all WAL entries. */
    fdb_status shutdown(err_log_callback* log_callback);
    fdb_status close_kv_ins(fdb_kvs_id_t kv_id, err_log_callback* log_callback);

    size_t get_size();
    size_t get_num_shards();
    size_t get_num_flushable();
    size_t get_num_docs();
    size_t get_num_deletes();
    size_t get_datasize();
    void set_dirty_status(wal_dirty_t status, bool set_on_non_pending = false);
    wal_dirty_t get_dirty_status();

    /** The file owning this WAL (set by filemgr::open()). */
    struct filemgr* file = nullptr;
    bool initialized = false;
    std::atomic<uint8_t>
            isPopulated; // Set when WAL is first populated OR restored
    std::atomic<uint32_t> size; // total # entries in WAL (uint32_t)
    std::atomic<uint32_t>
            num_flushable; // # flushable entries in WAL (uint32_t)
    std::atomic<uint64_t> datasize; // total data size in WAL (uint64_t)
    wal_dirty_t wal_dirty;
    // tree of all 'wal_item_header' (keys) in shard
    std::vector<wal_shard> key_shards;
    // indexes 'wal_item's seq num in WAL shard (empty if the sequence tree
    // isn't used)
    std::vector<wal_shard> seq_shards;
    size_t num_shards;
    // Global shared WAL Snapshot Data
    struct avl_tree wal_snapshot_tree;
    // protects the transaction list and the snapshot tree
    std::mutex mutex;

private:
    struct snap_handle* get_latest_snapshot(fdb_kvs_id_t kv_id);
    struct snap_handle* fetch_snapshot(fdb_kvs_id_t kv_id);
    void update_stat(fdb_kvs_id_t kv_id, _wal_update_type type);
    fdb_status insert_impl(fdb_txn* txn,
                           struct _fdb_key_cmp_info* cmp_info,
                           fdb_doc* doc,
                           uint64_t offset,
                           wal_insert_by caller,
                           bool immediate_remove);
    fdb_status find_impl(fdb_txn* txn,
                         fdb_kvs_id_t kv_id,
                         struct _fdb_key_cmp_info* cmp_info,
                         struct snap_handle* shandle,
                         fdb_doc* doc,
                         uint64_t* offset);
    void free_item(struct wal_item* item);
    void release_item(size_t shard_num,
                      fdb_kvs_id_t kv_id,
                      struct wal_item* item);
    list_elem* release_items(size_t shard_num, struct wal_item* item);
    void snap_mark_flushed();
    fdb_status flush_impl(fdb_kvs_handle* handle,
                          wal_flush_func* flush_func,
                          wal_get_old_offset_func* get_old_offset,
                          wal_flush_seq_purge_func* seq_purge_func,
                          wal_flush_kvs_delta_stats_func* delta_stats_func,
                          union wal_flush_items* flush_items,
                          bool by_compactor);
    fdb_status close_impl(wal_discard_t type,
                          void* aux,
                          err_log_callback* log_callback);
};

struct wal_cursor {
    struct avl_node avl_merge; // avl node for merge sort across all shards
    struct wal_item *item; // pointer to the shared WAL snapshot item
    struct wal_item *first_item; // first key/seqnum item in snapshot of shard
    struct wal_item *last_item; // last key/seqnum item in snapshot of shard
};

/**
 * Iterator over the items of a KV store snapshot in the shared, sharded WAL.
 *
 * The iterator merge-sorts the items of all WAL shards, ordered by key or by
 * sequence number. For a persisted snapshot it walks the snapshot's own key
 * or sequence tree instead.
 */
struct wal_iterator {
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
    static std::expected<std::unique_ptr<wal_iterator>, fdb_status> create(
            filemgr& file, snap_handle& shandle, bool by_key);

    wal_iterator(const wal_iterator&) = delete;
    wal_iterator& operator=(const wal_iterator&) = delete;

    /**
     * Position the iterator at the query key/seqnum, or at the next greater
     * one if the query doesn't exist.
     *
     * @param query the item holding the key/seqnum to search for
     * @return the item at the new position, or nullptr if there is none
     */
    struct wal_item* search_greater(struct wal_item* query);

    /**
     * Position the iterator at the query key/seqnum, or at the next smaller
     * one if the query doesn't exist.
     *
     * @param query the item holding the key/seqnum to search for
     * @return the item at the new position, or nullptr if there is none
     */
    struct wal_item* search_smaller(struct wal_item* query);

    /**
     * Move the iterator to the next key/seqnum.
     *
     * @return the item at the new position, or nullptr if there is none
     */
    struct wal_item* next();

    /**
     * Move the iterator to the previous key/seqnum.
     *
     * @return the item at the new position, or nullptr if there is none
     */
    struct wal_item* prev();

    /**
     * Position the iterator at the first key/seqnum of the KV store snapshot.
     *
     * @return the first item, or nullptr if there is none
     */
    struct wal_item* first();

    /**
     * Position the iterator at the last key/seqnum of the KV store snapshot.
     *
     * @return the last item, or nullptr if there is none
     */
    struct wal_item* last();

private:
    wal_iterator(filemgr& file, snap_handle& snapshot, bool key_order);

    bool is_my_kvs(struct wal_item_header* header) const;
    struct wal_item* search_greater_bykey(struct wal_item* query);
    struct wal_item* search_greater_byseq(struct wal_item* query);
    struct wal_item* search_smaller_bykey(struct wal_item* query);
    struct wal_item* search_smaller_byseq(struct wal_item* query);
    struct wal_item* next_bykey();
    struct wal_item* next_byseq();
    struct wal_item* prev_bykey();
    struct wal_item* prev_byseq();
    struct wal_item* first_bykey();
    struct wal_item* first_byseq();
    struct wal_item* last_bykey();
    struct wal_item* last_byseq();

    struct snap_handle* shandle = nullptr; // Pointer to KVS snapshot handle.
    struct wal_shard* map_shards =
            nullptr; // pointer to the shared WAL key/seq shards
    size_t num_shards = 0; // number of shards in the global shared WAL key/seq
    bool by_key =
            false; // if not set means iteration is by sequence number range
    bool multi_kvs = false; // single kv mode vs multi kv instance mode
    fdb_iterator_dir_t direction =
            fdb_iterator_dir_t::FDB_ITR_DIR_NONE; // forward/backward/none to
                                                  // avoid grabbing all locks
    struct avl_tree merge_tree{}; // AVL tree to perform merge-sort over cursors
    struct avl_node* cursor_pos =
            nullptr; // points to shard that returns current item
    struct wal_item* item_prev =
            nullptr; // points to previous iterator item returned
    std::vector<wal_cursor> cursors; // cursor to item from each shard's tree
};

union wal_flush_items {
    struct avl_tree tree; // if WAL items are to be sorted by offset
    struct list list; // if WAL items need not be sorted
};

#endif
