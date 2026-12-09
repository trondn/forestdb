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

#include "avltree.h"
#include "btreeblock.h"
#include "common.h"
#include "docio.h"
#include "hbtrie.h"
#include "internal_types.h"
#include "staleblock.h"
#include <fmt/format.h>
#include <cstdint>
#include <expected>
#include <memory>
#include <span>

/* If non-NULL, callback invoked when handling a fatal error. */
extern fdb_fatal_error_callback fatal_error_callback;

void buf2kvid(size_t chunksize, void *buf, fdb_kvs_id_t *id);
void kvid2buf(size_t chunksize, fdb_kvs_id_t id, void *buf);
void buf2buf(size_t chunksize_src, void *buf_src,
             size_t chunksize_dst, void *buf_dst);

size_t _fdb_readkey_wrap(void *handle, uint64_t offset, void *buf);
size_t _fdb_readseq_wrap(void *handle, uint64_t offset, void *buf);
int _fdb_custom_cmp_wrap(void *key1, void *key2, void *aux);

/**
 * Format an fdb_status with fmt as its numeric value (as the log messages
 * did with printf's %d).
 */
inline int format_as(fdb_status status) {
    return static_cast<int>(status);
}

/**
 * Format a log message and pass it to the log callback (or print it to
 * stderr if there is no callback). Use fdb_log() instead of calling this
 * directly.
 *
 * @param callback The log callback (may be nullptr)
 * @param status The status the message is about
 * @param format The fmt format string
 * @param args The arguments for the format string
 * @return status
 */
fdb_status fdb_log_impl(ErrLogCallback* callback,
                        fdb_status status,
                        fmt::string_view format,
                        fmt::format_args args);

/**
 * Log a message (formatted with fmt) through the log callback, or to
 * stderr if there is no callback. The format string is checked against
 * the arguments at compile time.
 *
 * @param callback The log callback (may be nullptr)
 * @param status The status the message is about
 * @param format The fmt format string
 * @param args The arguments for the format string
 * @return status (so it can be used as "return fdb_log(...);")
 */
template <typename... Args>
fdb_status fdb_log(ErrLogCallback* callback,
                   fdb_status status,
                   fmt::format_string<Args...> format,
                   Args&&... args) {
    return fdb_log_impl(
            callback, status, format.get(), fmt::make_format_args(args...));
}

fdb_status _fdb_clone_snapshot(fdb_kvs_handle *handle_in,
                               fdb_kvs_handle *handle_out);
fdb_status _fdb_open(fdb_kvs_handle* handle,
                     const char* filename,
                     FilenameMode filename_mode,
                     const fdb_config* config);
fdb_status _fdb_close_root(fdb_kvs_handle *handle);
fdb_status _fdb_close(fdb_kvs_handle *handle);
fdb_status _fdb_commit(fdb_kvs_handle *handle,
                       fdb_commit_opt_t opt,
                       bool sync);

std::expected<file_status_t, fdb_status> fdb_check_file_reopen(
        fdb_kvs_handle* handle);
void fdb_sync_db_header(fdb_kvs_handle *handle);

void fdb_fetch_header(uint64_t version,
                      void *header_buf,
                      bid_t *trie_root_bid,
                      bid_t *seq_root_bid,
                      bid_t *stale_root_bid,
                      uint64_t *ndocs,
                      uint64_t *ndeletes,
                      uint64_t *nlivenodes,
                      uint64_t *datasize,
                      uint64_t *last_wal_flush_hdr_bid,
                      uint64_t *kv_info_offset,
                      uint64_t *header_flags,
                      char **new_filename,
                      char **old_filename);
uint64_t fdb_set_file_header(fdb_kvs_handle *handle, bool inc_revnum);

void _fdb_invalidate_dbheader(fdb_kvs_handle *handle);

std::expected<fdb_file_handle*, fdb_status> fdb_open_for_compactor(
        const char* filename,
        fdb_config* fconfig,
        const std::vector<CmpFuncNode>* cmp_func_list);

fdb_status fdb_compact_file(fdb_file_handle* fhandle,
                            const char* new_filename,
                            bool in_place_compaction,
                            bid_t marker_bid);


enum class fdb_restore_mode_t : uint8_t {
    FDB_RESTORE_NORMAL,
    FDB_RESTORE_KV_INS,
};

void fdb_file_handle_init(fdb_file_handle *fhandle,
                           fdb_kvs_handle *root);
void fdb_file_handle_close_all(fdb_file_handle *fhandle);
void fdb_file_handle_parse_cmp_func(fdb_file_handle *fhandle,
                                    size_t n_func,
                                    char **kvs_names,
                                    fdb_custom_cmp_variable *functions);
void fdb_file_handle_clone_cmp_func_list(
        fdb_file_handle* fhandle,
        const std::vector<CmpFuncNode>& cmp_func_list);
void fdb_file_handle_add_cmp_func(fdb_file_handle *fhandle,
                                  char *kvs_name,
                                  fdb_custom_cmp_variable cmp_func);
void fdb_file_handle_free(fdb_file_handle *fhandle);

std::vector<CmpFuncNode> fdb_cmp_func_list_from_filemgr(FileMgr* file);

fdb_status fdb_kvs_cmp_check(fdb_kvs_handle *handle);
fdb_custom_cmp_variable fdb_kvs_find_cmp_chunk(void* chunk, void* aux);

void fdb_kvs_info_create(fdb_kvs_handle* root_handle,
                         fdb_kvs_handle* handle,
                         FileMgr* file,
                         const char* kvs_name);
void fdb_kvs_info_free(fdb_kvs_handle *handle);
void fdb_kvs_header_reset_all_stats(FileMgr* file);
void fdb_kvs_header_create(FileMgr* file);
uint64_t fdb_kvs_header_append(fdb_kvs_handle *handle);

struct KvsHeader;

void fdb_kvs_header_read(KvsHeader* kv_header,
                         DocioHandle* dhandle,
                         uint64_t kv_info_offset,
                         uint64_t version,
                         bool only_seq_nums);
void fdb_kvs_header_copy(fdb_kvs_handle* handle,
                         FileMgr* new_file,
                         DocioHandle* new_dhandle,
                         uint64_t* new_file_kv_info_offset,
                         bool create_new);
void _fdb_kvs_init_root(fdb_kvs_handle* handle, FileMgr* file);
std::unique_ptr<KvsHeader> _fdb_kvs_header_create();
void _fdb_kvs_header_import(KvsHeader* kv_header,
                            std::span<const uint8_t> data,
                            uint64_t version,
                            bool only_seq_nums);

fdb_status _fdb_kvs_get_snap_info(std::span<const uint8_t> data,
                                  uint64_t version,
                                  fdb_snapshot_info_t* snap_info);
fdb_seqnum_t _fdb_kvs_get_seqnum(KvsHeader* kv_header, fdb_kvs_id_t id);
uint64_t _kvs_stat_get_sum_attr(void* data, uint64_t version, KvsStatAttr attr);

bool _fdb_kvs_is_busy(fdb_file_handle *fhandle);

void fdb_kvs_header_free(FileMgr* file);

char* _fdb_kvs_get_name(fdb_kvs_handle* kv_ins, FileMgr* file);
/**
 * Extracts the KV Store name from a key sample and offset to start of user key
 * @param handle - pointer to root handle
 * @param keybuf - pointer to key which may include the KV Store Id prefix
 * @param key_offset - return variable of offset to where real key begins
 */
const char* _fdb_kvs_extract_name_off(fdb_kvs_handle *handle, void *keybuf,
                                      size_t *key_offset);

fdb_status _fdb_kvs_clone_snapshot(fdb_kvs_handle *handle_in,
                                   fdb_kvs_handle *handle_out);
fdb_status _fdb_kvs_open(fdb_kvs_handle* root_handle,
                         fdb_config* config,
                         fdb_kvs_config* kvs_config,
                         FileMgr* file,
                         const char* filename,
                         const char* kvs_name,
                         fdb_kvs_handle* handle);

/**
 * Link a given KV Store handle into the file handle's list of
 * handles. This list may be used to auto close all child KV Store
 * handles when the file handle is closed.
 * @param fhandle - parent file handle of the ForestDB database.
 * @param handle - the newly opened KV Store handle
 */
void _fdb_kvs_createNLinkKVHandle(fdb_file_handle* fhandle,
                                  fdb_kvs_handle* handle);
fdb_status _fdb_kvs_close(fdb_kvs_handle *handle);
fdb_status fdb_kvs_close_all(fdb_kvs_handle *root_handle);

fdb_seqnum_t fdb_kvs_get_seqnum(FileMgr* file, fdb_kvs_id_t id);
fdb_seqnum_t fdb_kvs_get_committed_seqnum(fdb_kvs_handle *handle);

void fdb_kvs_set_seqnum(FileMgr* file, fdb_kvs_id_t id, fdb_seqnum_t seqnum);

fdb_status fdb_kvs_rollback(fdb_kvs_handle **handle_ptr, fdb_seqnum_t seqnum);

/**
 * Return the smallest commit revision number that are currently being referred.
 *
 * @param handle Pointer to ForestDB KV store handle.
 * @return Header revision number and block ID.
 */
StaleHeaderInfo fdb_get_smallest_active_header(fdb_kvs_handle* handle);

inline size_t _fdb_get_docsize(DocioLength len) {
    size_t ret =
            len.keylen + len.metalen + len.bodylen_ondisk + sizeof(DocioLength);

    ret += sizeof(timestamp_t);

    ret += sizeof(fdb_seqnum_t);

    ret += sizeof(uint32_t);

    return ret;
}

inline void _fdb_import_dirty_root(fdb_kvs_handle* handle,
                                   bid_t dirty_idtree_root,
                                   bid_t dirty_seqtree_root) {
    if (dirty_idtree_root != BLK_NOT_FOUND) {
        handle->trie->root_bid = dirty_idtree_root;
    }
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (dirty_seqtree_root != BLK_NOT_FOUND) {
            if (handle->kvs) {
                handle->seqtrie->root_bid = dirty_seqtree_root;
            } else {
                handle->seqtree->init_from_bid(handle->seqtree->blk_handle,
                                               handle->seqtree->blk_ops,
                                               handle->seqtree->kv_ops,
                                               handle->seqtree->blksize,
                                               dirty_seqtree_root);
            }
        }
    }
}

inline void _fdb_export_dirty_root(fdb_kvs_handle* handle,
                                   bid_t* dirty_idtree_root,
                                   bid_t* dirty_seqtree_root) {
    *dirty_idtree_root = handle->trie->root_bid;
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->kvs) {
            *dirty_seqtree_root = handle->seqtrie->root_bid;
        } else {
            *dirty_seqtree_root = handle->seqtree->root_bid;
        }
    }
}

// 1. fetch dirty update if exist,
// 2. and assign dirty root nodes to FDB handle
inline void _fdb_dirty_update_ready(fdb_kvs_handle* handle,
                                    FileMgrDirtyUpdateNode** prev_node,
                                    FileMgrDirtyUpdateNode** new_node,
                                    bid_t* dirty_idtree_root,
                                    bid_t* dirty_seqtree_root,
                                    bool dirty_wal_flush) {
    *prev_node = *new_node = nullptr;
    *dirty_idtree_root = *dirty_seqtree_root = BLK_NOT_FOUND;

    *prev_node = handle->file->dirty_update_get_latest();

    // discard all cached index blocks
    // to avoid data inconsistency with other writers
    handle->bhandle->discard_blocks();

    // create a new dirty update entry if previous one exists
    // (if we don't this, we cannot identify which block on
    //  dirty copy or actual file is more recent during the WAL flushing.)

    // on dirty wal flush, create a new dirty update entry
    // although there is no previous immutable dirty updates.

    if (*prev_node || dirty_wal_flush) {
        *new_node = handle->file->dirty_update_new_node();
        // sync dirty root nodes
        handle->file->dirty_update_get_root(
                *prev_node, dirty_idtree_root, dirty_seqtree_root);
    }
    handle->bhandle->set_dirty_update(*prev_node);
    handle->bhandle->set_dirty_update_writer(*new_node);

    // assign dirty root nodes to FDB handle
    _fdb_import_dirty_root(handle, *dirty_idtree_root, *dirty_seqtree_root);
}

// 1. get dirty root from FDB handle,
// 2. update corresponding dirty update entry,
// 3. make new_node immutable, and close previous immutable node
inline void _fdb_dirty_update_finalize(fdb_kvs_handle* handle,
                                       FileMgrDirtyUpdateNode* prev_node,
                                       FileMgrDirtyUpdateNode* new_node,
                                       bid_t* dirty_idtree_root,
                                       bid_t* dirty_seqtree_root,
                                       bool commit) {
    // read dirty root nodes from FDB handle
    _fdb_export_dirty_root(handle, dirty_idtree_root, dirty_seqtree_root);
    // assign dirty root nodes to dirty update entry
    if (new_node) {
        handle->file->dirty_update_set_root(
                new_node, *dirty_idtree_root, *dirty_seqtree_root);
    }
    // clear dirty update setting in bhandle
    handle->bhandle->clear_dirty_update();
    // finalize new_node
    if (new_node) {
        handle->file->dirty_update_set_immutable(prev_node, new_node);
    }
    // close previous immutable node
    if (prev_node) {
        handle->file->dirty_update_close_node(prev_node);
    }
    if (commit) {
        // write back new_node's dirty blocks
        handle->file->dirty_update_commit(new_node, &handle->log_callback);
    } else {
        // if this update set is still dirty,
        // discard all cached index blocks to avoid data inconsistency.
        handle->bhandle->discard_blocks();
    }
}
