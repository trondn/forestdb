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

#pragma once

#include <sys/types.h>
#include <sys/stat.h>
#include <stdint.h>
#include <errno.h>

#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>

#include "libforestdb/fdb_errors.h"

#include "atomic.h"
#include "block_lock_table.h"
#include "checksum.h"
#include "common.h"
#include "filemgr_ops.h"
#include "hash.h"
#include "internal_types.h"
#include "raii_utils.h"
#include "superblock.h"

#define FILEMGR_SYNC 0x01
#define FILEMGR_READONLY 0x02
#define FILEMGR_ROLLBACK_IN_PROG 0x04
#define FILEMGR_CREATE 0x08
#define FILEMGR_REMOVAL_IN_PROG 0x10
#define FILEMGR_CREATE_CRC32 0x20 // Used in testing upgrade path
#define FILEMGR_CANCEL_COMPACTION 0x40 // Cancel the compaction
#define FILEMGR_SUCCESSFULLY_COMPACTED 0x80 // Compaction is done

struct sb_ops;

struct filemgr_config {

    filemgr_config& operator=(const filemgr_config& config) {
        blocksize = config.blocksize;
        ncacheblock = config.ncacheblock;
        flag = config.flag;
        seqtree_opt = config.seqtree_opt;
        chunksize = config.chunksize;
        options = config.options;
        num_wal_shards = config.num_wal_shards;
        num_bcache_shards = config.num_bcache_shards;
        sb_ops = config.sb_ops;
        atomic_store_uint64_t(&block_reusing_threshold,
                              atomic_get_uint64_t(&config.block_reusing_threshold,
                                                  std::memory_order_relaxed),
                              std::memory_order_relaxed);
        atomic_store_uint64_t(&num_keeping_headers,
                              atomic_get_uint64_t(&config.num_keeping_headers,
                                                  std::memory_order_relaxed),
                              std::memory_order_relaxed);
        return *this;
    }

    // TODO: Move these variables to private members as we refactor the code in C++.
    int blocksize;
    int ncacheblock;
    int flag;
    int chunksize;
    uint8_t options;
    uint8_t seqtree_opt;
    uint16_t num_wal_shards;
    uint16_t num_bcache_shards;
    // Stale block reusing threshold
    atomic_uint64_t block_reusing_threshold;
    // Number of the last commit headders whose stale blocks should
    // be kept for snapshot readers.
    atomic_uint64_t num_keeping_headers;
    /**
     * The superblock operations, installed by the call to filemgr::init()
     * which initializes the file manager (nullptr: files have no
     * superblock).
     */
    const struct sb_ops* sb_ops = nullptr;
};

#ifndef _LATENCY_STATS
#define LATENCY_STAT_START()
#define LATENCY_STAT_END(file, type)
#else
#define LATENCY_STAT_START() ts_nsec begin = get_monotonic_ts();
#define LATENCY_STAT_END(file, type)                            \
    do {                                                        \
        ts_nsec end = get_monotonic_ts();                       \
        (file)->update_latency_stat(type, ts_diff(begin, end)); \
    } while (0)

struct latency_stat {
    atomic_uint32_t lat_min;
    atomic_uint32_t lat_max;
    atomic_uint64_t lat_sum;
    atomic_uint64_t lat_num;
};

#endif // _LATENCY_STATS

struct filemgr_buffer{
    void *block;
    bid_t lastbid;
};

typedef uint16_t filemgr_header_len_t;
typedef uint64_t filemgr_magic_t;
typedef uint64_t filemgr_header_revnum_t;

struct filemgr_header{
    filemgr_header_len_t size;
    filemgr_header_revnum_t revnum;
    atomic_uint64_t seqnum;
    atomic_uint64_t bid;
    struct kvs_ops_stat op_stat; // op stats for default KVS
    struct kvs_stat stat; // stats for the default KVS
    void *data;
};

struct wal;
struct fnamedic_item;
struct kvs_header;

/**
 * The lock which serializes the writers (and the compaction) of a file (see
 * filemgr::lock_writer()).
 */
struct writer_lock_t {
    std::mutex mutex;
    /** Whether the mutex is held (unlock_writer() does nothing if not). */
    bool locked = false;
};

typedef char* filemgr_redirect_hdr_func(struct filemgr* old_file,
                                        uint8_t* buf,
                                        struct filemgr* new_file);

/**
 * A failed file operation: the status to report through the ForestDB API,
 * and the error reported by the operating system (empty if the operation
 * failed without one, e.g. a short read or write).
 */
struct FileError {
    fdb_status status;
    std::error_code error;
};

struct filemgr_dirty_update_node {
    union {
        // AVL-tree element
        struct avl_node avl;
        // list element
        struct list_elem le;
    };
    // ID from the counter number
    uint64_t id;
    // flag indicating if this set of dirty blocks can be accessible.
    bool immutable;
    // flag indicating if this set of dirty blocks are already copied to newer
    // node.
    bool expired;
    // number of threads (snapshots) accessing this dirty block set.
    atomic_uint32_t ref_count;
    // dirty root node BID for ID tree
    bid_t idtree_root;
    // dirty root node BID for sequence tree
    bid_t seqtree_root;
    // index for dirty blocks
    struct avl_tree dirty_blocks;
};

struct filemgr_dirty_update_block {
    // AVL-tree element
    struct avl_node avl{};
    // contents of the block
    AlignedBufferPtr addr;
    // Block ID
    bid_t bid = BLK_NOT_FOUND;
    // flag indicating if this block is immutable
    bool immutable = false;
};

static_assert(std::is_standard_layout_v<filemgr_dirty_update_block>,
              "_get_entry() requires filemgr_dirty_update_block to be "
              "standard layout");

typedef fdb_status (*register_file_removal_func)(
        struct filemgr* file, err_log_callback* log_callback);
typedef bool (*check_file_removal_func)(const char* filename);

/**
 * The information about a DB header read from the file.
 */
struct filemgr_header_info {
    /** The block ID of the header. */
    bid_t bid = BLK_NOT_FOUND;
    /** The length of the header data (0 if there is no header). */
    size_t len = 0;
    /** The sequence number of the default KV store. */
    fdb_seqnum_t seqnum = 0;
    /** The revision number of the header. */
    filemgr_header_revnum_t revnum = 0;
    /** The size of the data written since the previous header (0 if the
     *  file format doesn't record it). */
    uint64_t deltasize = 0;
    /** The file format version (magic number) of the header. */
    filemgr_magic_t version = 0;
    /** The superblock bitmap revision number (0 if the file format doesn't
     *  support superblocks). */
    uint64_t sb_bmp_revnum = 0;
};

/**
 * A file managed by the file manager.
 *
 * The objects are created by filemgr::open() and shared by all the handles
 * which open the same file (see ref_count). A default constructed object
 * owns nothing but its locks, and the destructor frees everything the
 * object owns (it doesn't close the file descriptor).
 */
struct filemgr {
    filemgr();
    ~filemgr();
    filemgr(const filemgr&) = delete;
    filemgr& operator=(const filemgr&) = delete;

    size_t get_ref_count();

    void incr_ref_count() {
        atomic_incr_uint32_t(&ref_count);
    }

    bool set_kv_header(struct kvs_header* kv_header,
                       void (*free_kv_header)(struct filemgr* file));

    struct kvs_header* get_kv_header();

    file_status_t get_file_status() {
        return atomic_get_uint8_t(&status);
    }

    void update_file_status(file_status_t status);

    /**
     * Updates the old_filename and new_filename of the current instance,
     * with the arguments (non-null) provided.
     *
     * Returns false if oldFileName has already been set.
     */
    bool update_file_linkage(const char* old_filename,
                             const char* new_filename);

    /**
     * Forget the names of the files this file was compacted from and to
     * (old_filename and new_filename).
     */
    void clear_file_linkage();

    void set_compaction_state(struct filemgr* new_file, file_status_t status);

    void remove_pending(struct filemgr* new_file,
                        err_log_callback* log_callback);

    struct filemgr* search_stale_links();

    char* redirect_old_file(struct filemgr* new_file,
                            filemgr_redirect_hdr_func redirect_func);

    struct kvs_ops_stat* migrate_op_stats(struct filemgr* new_file,
                                          struct kvs_info* kvs);

    struct kvs_ops_stat* get_ops_stats(struct kvs_info* info);

    bool is_rollback_on();

    void set_rollback(uint8_t new_val);

    /**
     * Set the file manager's flag to cancel the compaction task that is
     * currently running.
     *
     * @param cancel True if the compaction should be cancelled.
     */
    void set_cancel_compaction(bool cancel);

    /**
     * Return true if a compaction cancellation is requested.
     *
     * @return True if a compaction cancellation is requested.
     */
    bool is_compaction_cancellation_requested();

    void set_successfully_compacted();

    bool is_successfully_compacted();

    void set_in_place_compaction(bool in_place_compaction);

    bool is_in_place_compaction_set();

    void set_throttling_delay(uint64_t delay_us);

    uint32_t get_throttling_delay();

    void set_io_inprog() {
        atomic_incr_uint8_t(&io_in_prog);
    }

    void clear_io_inprog() {
        atomic_decr_uint8_t(&io_in_prog);
    }

    /**
     * Add a FDB file handle into the superblock's global index.
     *
     * @param fhandle Pointer to FDB file handle.
     * @return True if successfully added.
     */
    bool fhandle_add(void* fhandle);

    /**
     * Remove a FDB file handle from the superblock's global index.
     *
     * @param fhandle Pointer to FDB file handle.
     * @return True if successfully removed.
     */
    bool fhandle_remove(void* fhandle);

    uint64_t get_pos() {
        return atomic_get_uint64_t(&pos);
    }

    uint64_t update_header(void* buf, size_t len, bool inc_revnum);

    filemgr_header_revnum_t get_header_revnum();

    fdb_seqnum_t get_seqnum();

    void set_seqnum(fdb_seqnum_t seqnum);

    bid_t get_header_bid() {
        return ((header.size > 0) ? atomic_get_uint64_t(&header.bid)
                                  : BLK_NOT_FOUND);
    }

    /**
     * Get the current (in-memory) DB header of the file.
     *
     * @param buf The buffer to copy the header data to (at least blocksize
     *        bytes).
     * @return The header information (len is 0 if there is no header).
     */
    filemgr_header_info get_header(void* buf);

    /**
     * Get the current bitmap revision number of superblock.
     *
     * @return Current bitmap revision number.
     */
    uint64_t get_sb_bmp_revnum();

    /**
     * Read the DB header in the given block from the file.
     *
     * @param bid The block ID of the header. If it is 0 or BLK_NOT_FOUND
     *        there is no header to read, and the returned len is 0.
     * @param buf The buffer to copy the header data to (at least blocksize
     *        bytes).
     * @param log_callback Pointer to the log callback function.
     * @return The header information, or the error if the block can't be
     *         read or isn't a valid DB header.
     */
    std::expected<filemgr_header_info, fdb_status> fetch_header(
            bid_t bid, void* buf, err_log_callback* log_callback);

    /**
     * Read the DB header which precedes the one in the given block.
     *
     * @param bid The block ID of the current header.
     * @param buf The buffer to copy the header data to (at least blocksize
     *        bytes), or nullptr.
     * @param log_callback Pointer to the log callback function.
     * @return The previous header, or std::nullopt if there is none (or it
     *         can't be read, which is logged).
     */
    std::optional<filemgr_header_info> fetch_prev_header(
            bid_t bid, void* buf, err_log_callback* log_callback);

    fdb_status invalidate_dbheader(bid_t bid, err_log_callback* log_callback);

    bid_t get_next_alloc_block() {
        return atomic_get_uint64_t(&pos) / blocksize;
    }

    bid_t alloc(err_log_callback* log_callback);

    void alloc_multiple(int nblock,
                        bid_t* begin,
                        bid_t* end,
                        err_log_callback* log_callback);

    bid_t alloc_multiple_cond(bid_t nextbid,
                              int nblock,
                              bid_t* begin,
                              bid_t* end,
                              err_log_callback* log_callback);

    bool is_fully_resident();

    // returns number of immutable blocks that remain in file
    uint64_t flush_immutable(err_log_callback* log_callback);

    fdb_status read(bid_t bid,
                    void* buf,
                    err_log_callback* log_callback,
                    bool read_on_cache_miss);

    fdb_status write_offset(bid_t bid,
                            uint64_t offset,
                            uint64_t len,
                            void* buf,
                            bool final_write,
                            err_log_callback* log_callback);

    fdb_status write(bid_t bid, void* buf, err_log_callback* log_callback);

    /**
     * Write consecutive blocks to the file.
     *
     * @param buf The data to write (num_blocks blocks).
     * @param num_blocks The number of blocks to write.
     * @param start_bid The block ID of the first block.
     */
    std::expected<void, FileError> write_blocks(void* buf,
                                                unsigned num_blocks,
                                                bid_t start_bid);

    bool is_writable(bid_t bid);

    fdb_status commit(bool sync, err_log_callback* log_callback);

    /**
     * Commit DB file, and write a DB header at the given BID.
     *
     * @param bid ID of the block that DB header will be written. If this value
     * is set to BLK_NOT_FOUND, then DB header is appended at the end of the
     * file.
     * @param bmp_revnum Revision number of superblock's bitmap when this commit
     * is called.
     * @param sync Flag for calling fsync().
     * @param log_callback Pointer to log callback function.
     * @return FDB_RESULT_SUCCESS on success.
     */
    fdb_status commit_bid(bid_t bid,
                          uint64_t bmp_revnum,
                          bool sync,
                          err_log_callback* log_callback);

    fdb_status sync(bool sync_option, err_log_callback* log_callback);

    void remove_all_buffer_blocks();

    /**
     * Acquire the writer lock, which serializes the writers (and the
     * compaction) of the file.
     */
    void lock_writer();

    /**
     * Release the writer lock (does nothing if it isn't held).
     */
    void unlock_writer();

    struct list* get_stale_list() {
        return stale_list.get();
    }

    /**
     * Add an item into the stale-block list of the file.
     *
     * @param pos Byte offset to the beginning of the stale region.
     * @param len Length of the stale region.
     * @return void.
     */
    void add_stale_block(bid_t pos, size_t len);

    /**
     * Calculate the actual space (including block markers) used for the given
     * document data, and return the list of regions to be marked as stale (if
     * the given document is not physically consecutive, more than one regions
     * will be returned).
     *
     * @param offset Byte offset to the beginning of the data.
     * @param length Length of the data.
     * @return List of stale regions.
     */
    struct stale_regions actual_stale_regions(bid_t offset, size_t length);

    /**
     * Mark the given region (offset, length) as stale.
     * This function automatically calculates the additional space used for
     * block markers or block matadata, by internally calling
     * actual_stale_regions().
     *
     * @param offset Byte offset to the beginning of the data.
     * @param length Length of the data.
     * @return void.
     */
    void mark_stale(bid_t offset, size_t length);

    /**
     * Create a new dirty update entry.
     *
     * @return Newly created dirty update entry.
     */
    struct filemgr_dirty_update_node* dirty_update_new_node();

    /**
     * Return the latest complete (i.e., immutable) dirty update entry. Note
     * that a dirty update that is being updated by a writer thread will not be
     * returned.
     *
     * @return Latest dirty update entry.
     */
    struct filemgr_dirty_update_node* dirty_update_get_latest();

    /**
     * Commit the latest complete dirty update entry and write back all updated
     * blocks into DB file. This API will remove all complete (i.e., immutable)
     * dirty update entries whose reference counter is zero.
     *
     * @param commit_node Pointer to dirty update entry to be flushed.
     * @param log_callback Pointer to the log callback function.
     * @return void.
     */
    void dirty_update_commit(struct filemgr_dirty_update_node* commit_node,
                             err_log_callback* log_callback);

    /**
     * Complete the given dirty update entry and make it immutable. This API
     * will remove all complete (i.e., immutable) dirty update entries which are
     * prior than the given dirty update entry and whose reference counter is
     * zero.
     *
     * @param prev_node Pointer to previous dirty update entry.
     * @param node Pointer to dirty update entry to complete.
     * @return void.
     */
    void dirty_update_set_immutable(struct filemgr_dirty_update_node* prev_node,
                                    struct filemgr_dirty_update_node* node);

    /**
     * Remove a dirty update entry and discard all dirty blocks from memory.
     *
     * @param node Pointer to dirty update entry to be removed.
     * @return void.
     */
    void dirty_update_remove_node(struct filemgr_dirty_update_node* node);

    /**
     * Close a dirty update entry. This API will remove all complete (i.e.,
     * immutable) dirty update entries except for the last immutable update
     * entry.
     *
     * @param node Pointer to dirty update entry to be closed.
     * @return void.
     */
    void dirty_update_close_node(struct filemgr_dirty_update_node* node);

    /**
     * Set dirty root nodes for the given dirty update entry.
     *
     * @param node Pointer to dirty update entry.
     * @param dirty_idtree_root BID of ID tree root node.
     * @param dirty_seqtree_root BID of sequence tree root node.
     * @return void.
     */
    void dirty_update_set_root(struct filemgr_dirty_update_node* node,
                               bid_t dirty_idtree_root,
                               bid_t dirty_seqtree_root) {
        if (node) {
            node->idtree_root = dirty_idtree_root;
            node->seqtree_root = dirty_seqtree_root;
        }
    }

    /**
     * Get dirty root nodes for the given dirty update entry.
     *
     * @param node Pointer to dirty update entry.
     * @param dirty_idtree_root Pointer to the BID of ID tree root node.
     * @param dirty_seqtree_root Pointer to the BID of sequence tree root node.
     * @return void.
     */
    void dirty_update_get_root(struct filemgr_dirty_update_node* node,
                               bid_t* dirty_idtree_root,
                               bid_t* dirty_seqtree_root) {
        if (node) {
            *dirty_idtree_root = node->idtree_root;
            *dirty_seqtree_root = node->seqtree_root;
        } else {
            *dirty_idtree_root = *dirty_seqtree_root = BLK_NOT_FOUND;
        }
    }

    /**
     * Write a dirty block into the given dirty update entry.
     *
     * @param bid BID of the block to be written.
     * @param buf Pointer to the buffer containing the data to be written.
     * @param node Pointer to the dirty update entry.
     * @param log_callback Pointer to the log callback function.
     * @return FDB_RESULT_SUCCESS on success.
     */
    fdb_status write_dirty(bid_t bid,
                           void* buf,
                           struct filemgr_dirty_update_node* node,
                           err_log_callback* log_callback);

    /**
     * Read a block through the given dirty update entries. It first tries to
     * read the block from the writer's (which is being updated) dirty update
     * entry, and then tries to read it from the reader's (which already became
     * immutable) dirty update entry. If the block doesn't exist in both
     * entries, then it reads the block from DB file.
     *
     * @param bid BID of the block to be read.
     * @param buf Pointer to the buffer where the read data will be copied.
     * @param node_reader Pointer to the immutable dirty update entry.
     * @param node_writer Pointer to the mutable dirty update entry.
     * @param log_callback Pointer to the log callback function.
     * @param read_on_cache_miss True if we want to read the block from file
     * after cache miss.
     * @return FDB_RESULT_SUCCESS on success.
     */
    fdb_status read_dirty(bid_t bid,
                          void* buf,
                          struct filemgr_dirty_update_node* node_reader,
                          struct filemgr_dirty_update_node* node_writer,
                          err_log_callback* log_callback,
                          bool read_on_cache_miss);

#ifdef _LATENCY_STATS
    /**
     * Copy the latency stats of this file to the destination file.
     *
     * @param dest Pointer to the destination file manager
     */
    void migrate_latency_stats(struct filemgr* dest);

    /**
     * Update a latency stat of the file.
     *
     * @param type Type of a latency stat to be updated
     * @param val New value of a latency stat
     */
    void update_latency_stat(fdb_latency_stat_type type, uint32_t val);

    /**
     * Get a latency stat of the file.
     *
     * @param type Type of a latency stat to be retrieved
     * @param stat Pointer to the stats instance to be populated
     */
    void get_latency_stat(fdb_latency_stat_type type, fdb_latency_stat* stat);
#endif // _LATENCY_STATS

    /**
     * Release a reference to the file (taken by open()). When the last
     * reference is released the file is closed, and the object is deleted
     * if the file is removed or cleanup_cache_onclose is set (so the object
     * must not be used after the call).
     *
     * @param cleanup_cache_onclose Remove the file from the file hash and
     *        free its cached blocks.
     * @param orig_file_name The name the file was opened with (to rename
     *        an in-place compacted file back to), or nullptr.
     * @param log_callback Pointer to the log callback function.
     * @return FDB_RESULT_SUCCESS on success.
     */
    fdb_status close(bool cleanup_cache_onclose,
                     const char* orig_file_name,
                     err_log_callback* log_callback);

    /**
     * Initialize the global state of the file manager (the block cache and
     * the file hash) the first time it is called.
     *
     * @param config The configuration to use.
     */
    static void init(struct filemgr_config* config);

    /**
     * Set the callbacks used to remove compacted files in the background.
     * Until they are set (or if they are set to nullptr), compacted files
     * are removed in the foreground.
     *
     * @param regis_func Called to register a file for removal.
     * @param check_func Called to check if a file has been removed.
     */
    static void set_file_removal_callbacks(
            register_file_removal_func regis_func,
            check_file_removal_func check_func);

    /**
     * Get the number of bytes used in the block cache.
     */
    static uint64_t get_bcache_used_space();

    /**
     * Get filemgr instance corresponding to the given file name.
     *
     * @param filename File name to find.
     * @return filemgr instance. NULL if not found.
     */
    static struct filemgr* get_instance(const char* filename);

    /**
     * Take a reference to the file with the given name if it is open (in
     * memory and not closed), so it can't be closed and freed until the
     * reference is released with close().
     *
     * @param filename File name to find.
     * @return the file, or nullptr if it isn't open.
     */
    static struct filemgr* acquire_if_open(const char* filename);

    /**
     * Check if the file with the given name has been compacted and is
     * waiting to be removed (while other handles still refer to it).
     *
     * @param filename File name to check.
     * @return true if the file is open and its removal is pending.
     */
    static bool is_removal_pending(const char* filename);

    /**
     * Open a file, or get the already open object for it (and increment
     * its reference count). Release it with close().
     *
     * @param filename The name of the file.
     * @param ops The file operations to use.
     * @param config The configuration to use.
     * @param log_callback Pointer to the log callback function.
     * @return The file, or the error.
     */
    static std::expected<filemgr*, fdb_status> open(
            const char* filename,
            FileOps* ops,
            struct filemgr_config* config,
            err_log_callback* log_callback);

    /**
     * Shut down the file manager and free all the files.
     *
     * @return FDB_RESULT_SUCCESS, or FDB_RESULT_FILE_IS_BUSY if a file is
     *         still open.
     */
    static fdb_status shutdown();

    /**
     * Remove a file which isn't open, and the files it was compacted from.
     * The open lock (see lock_open()) must be held.
     *
     * @param filename The name of the file.
     * @param config The configuration to use.
     * @param destroy_set The files already being removed (nullptr in the
     *        initial call).
     * @return FDB_RESULT_SUCCESS on success.
     */
    static fdb_status destroy_file(const char* filename,
                                   struct filemgr_config* config,
                                   struct hash* destroy_set);

    /**
     * Acquire the lock which serializes opening, closing and removing files
     * (initializing the file manager first, if needed).
     *
     * @param config The configuration to use for the initialization.
     * @return The lock, which is released when it goes out of scope.
     */
    [[nodiscard]] static std::unique_lock<std::mutex> lock_open(
            struct filemgr_config* config);

    /**
     * Check if a block is a commit (DB) header.
     *
     * @param head_buffer The contents of the block.
     * @param blocksize The size of the block.
     * @return True if the block is a DB header.
     */
    static bool is_commit_header(void* head_buffer, size_t blocksize);

    // The data members are public, as the other modules use them directly.
    // They must all have the same access control, so the class stays
    // standard layout (which _get_entry() relies on).
    std::string filename; // Current file name.
    atomic_uint32_t ref_count{0};
    /**
     * FILEMGR_* flags. Atomic, as some code reads and sets flags without
     * holding file_lock (e.g. the compactor and sync()).
     */
    atomic_uint8_t fflags{0};
    uint32_t blocksize = 0;
    int fd = -1;
    atomic_uint64_t pos{0};
    atomic_uint64_t last_commit{0};
    atomic_uint64_t last_writable_bmp_revnum{0};
    atomic_uint8_t io_in_prog{0};
    std::unique_ptr<struct wal> wal;
    struct filemgr_header header{};
    FileOps* ops = nullptr;
    struct hash_elem e{};
    atomic_uint8_t status{0};
    std::unique_ptr<struct filemgr_config> config;

    // Old file name before compaction (empty if none)
    std::string old_filename;
    // New file name after compaction (empty if none)
    std::string new_filename;

    std::atomic<struct fnamedic_item*> bcache{nullptr};
    fdb_txn global_txn{};
    bool in_place_compaction = false;
    struct kvs_header* kv_header = nullptr;
    void (*free_kv_header)(struct filemgr* file) = nullptr; // callback function
    atomic_uint32_t throttling_delay{0};

    // File format version
    filemgr_magic_t version = 0;

    // superblock
    struct superblock* sb = nullptr;

#ifdef _LATENCY_STATS
    struct latency_stat lat_stats[FDB_LATENCY_NUM_STATS];
#endif //_LATENCY_STATS

    // protects the file's state and header (e.g. header, filenames, fflags
    // and status changes) against concurrent updates
    std::mutex file_lock;

    // reader/writer locks of the (uncommitted) blocks, serializing the
    // block cache updates and reads of the same block
    BlockLockTable block_locks;

    // mutex for synchronization among multiple writers.
    writer_lock_t writer_lock;

    // CRC the file is using.
    crc_mode_e crc_mode = CRC_DEFAULT;

    // temporary in-memory list of stale blocks
    std::unique_ptr<struct list> stale_list;
    // in-memory clone of system docs for reusable block info
    // (they are pointed to by stale-block-tree)
    struct avl_tree stale_info_tree{};
    // temporary tree for merging stale regions
    struct avl_tree mergetree{};
    std::atomic<bool> stale_info_tree_loaded{false};

    // in-memory index for a set of dirty index block updates
    struct avl_tree dirty_update_idx{};
    // counter for the set of dirty index updates
    atomic_uint64_t dirty_update_counter{0};
    // latest dirty (immutable but not committed yet) update
    struct filemgr_dirty_update_node* latest_dirty_update = nullptr;
    // protects dirty_update_idx and latest_dirty_update
    std::mutex dirty_update_lock;

    /**
     * Index for fdb_file_handle belonging to the same filemgr handle.
     */
    struct avl_tree fhandle_idx{};
    /**
     * Protects the file handle index.
     */
    std::mutex fhandle_idx_lock;

private:
    /**
     * Initialize the structures for dirty update management.
     */
    void dirty_update_init();

    /**
     * Free the structures for dirty update management.
     */
    void dirty_update_free();

    /**
     * Free the items in the stale-block list and forget the list (the list
     * itself isn't freed).
     */
    void clear_stale_list();

    /**
     * Free the in-memory clone of the reusable block info.
     */
    void clear_stale_info_tree();

    /**
     * Free the temporary tree used to merge stale regions.
     */
    void clear_mergetree();

    /**
     * Remove a file which is no longer referenced from the file hash, and
     * delete the object (or hand it over for background removal).
     *
     * @param log_callback Pointer to the log callback function.
     */
    void remove_file(err_log_callback* log_callback);

#ifdef _LATENCY_STATS_DUMP_TO_FILE
    /**
     * Write all the latency stats of the file to the stat log file.
     *
     * @param log_callback Pointer to the log callback function
     */
    void dump_latency_stat(err_log_callback* log_callback);
#endif // _LATENCY_STATS_DUMP_TO_FILE
};

static_assert(std::is_standard_layout_v<filemgr>,
              "_get_entry() requires filemgr to be standard layout");

/**
 * Compare the directory parts of two file names.
 *
 * @param file1 First file name.
 * @param file2 Second file name.
 * @return 0 if both files are in the same directory, non-zero otherwise.
 */
int compare_directory_paths(const char* file1, const char* file2);

/**
 * Return name of the latency stat given its type.
 * @param stat The type of the latency stat to be named.
 */
const char *filemgr_latency_stat_name(fdb_latency_stat_type stat);

#ifdef _LATENCY_STATS
/**
 * Initialize a latency stats instance
 *
 * @param val Pointer to a latency stats instance to be initialized
 */
void filemgr_init_latency_stat(struct latency_stat *val);

/**
 * Destroy a latency stats instance
 *
 * @param val Pointer to a latency stats instance to be destroyed
 */
void filemgr_destroy_latency_stat(struct latency_stat *val);
#endif // _LATENCY_STATS

/**
 * The node structure of fhandle index.
 */
struct filemgr_fhandle_idx_node {
    /**
     * Void pointer to file handle.
     */
    void *fhandle;
    /**
     * AVL tree element.
     */
    struct avl_node avl;
};

/**
 * Increase the reference counter for the given dirty update entry.
 *
 * @param node Pointer to dirty update entry to increase reference counter.
 * @return void.
 */
void filemgr_dirty_update_inc_ref_count(struct filemgr_dirty_update_node *node);

