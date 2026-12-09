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
#include <fcntl.h>
#include <time.h>

#include <array>
#include <chrono>
#include <mutex>
#include <new>
#include <thread>
#include <vector>

#ifdef __APPLE__
#include <string>
#include <map>
#endif

#include "breakpad.h"
#include "btree.h"
#include "btree_kv.h"
#include "btree_var_kv_ops.h"
#include "btreeblock.h"
#include "common.h"
#include "compactor.h"
#include "configuration.h"
#include "docio.h"
#include "exception_barrier.h"
#include "fdb_internal.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "hbtrie.h"
#include "internal_types.h"
#include "kvs_stat.h"
#include "libforestdb/forestdb.h"
#include "staleblock.h"
#include "system_resource_stats.h"
#include "time_utils.h"
#include "timing.h"
#include "version.h"
#include "wal.h"

/**
 * Get the current wall clock time as stored in the timestamp of deleted
 * documents (and compared with it to decide when they can be purged).
 *
 * @return the number of seconds since the Unix epoch
 */
static timestamp_t _fdb_get_timestamp() {
    return static_cast<timestamp_t>(
            std::chrono::duration_cast<std::chrono::seconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());
}

static std::atomic<bool> fdb_initialized{false};
/**
 * Serializes initialization, open, destroy, and shutdown of ForestDB.
 */
static std::mutex initial_lock;

inline int _cmp_uint64_t_endian_safe(void* key1, void* key2, void* aux) {
    (void) aux;
    uint64_t a,b;
    a = *(uint64_t*)key1;
    b = *(uint64_t*)key2;
    a = _endian_decode(a);
    b = _endian_decode(b);
    return _CMP_U64(a, b);
}

size_t _fdb_readkey_wrap(void* handle, uint64_t offset, void* buf) {
    DocioHandle* dhandle = (DocioHandle*)handle;

    offset = _endian_decode(offset);
    auto key_res = dhandle->read_doc_key(
            offset, {static_cast<uint8_t*>(buf), FDB_MAX_KEYLEN_INTERNAL});
    if (key_res) {
        return *key_res;
    }
    fdb_log(nullptr,
            FDB_RESULT_READ_FAIL,
            "docio_read_doc_key error: read failure on offset {} in a database "
            "file '{}' : FDB status {}, lastbid 0x{:x}, curblock 0x{:x}, "
            "curpos 0x{:x}\n",
            offset,
            dhandle->get_file()->filename.c_str(),
            key_res.error(),
            dhandle->get_lastbid(),
            dhandle->get_curblock(),
            dhandle->get_curpos());
    dbg_print_buf(const_cast<uint8_t*>(dhandle->get_read_buffer().data()),
                  dhandle->get_file()->blocksize,
                  true,
                  16);
    return 0;
}

void _fdb_invalidate_dbheader(fdb_kvs_handle *handle ){
    bid_t hdr_bid;
    hdr_bid = handle->last_hdr_bid;
    if (hdr_bid != BLK_NOT_FOUND){
        // invalidate the last dbheader
        handle->file->invalidate_dbheader(hdr_bid, &handle->log_callback);
    }
}
size_t _fdb_readseq_wrap(void *handle, uint64_t offset, void *buf)
{
    int size_id, size_seq, size_chunk;
    fdb_seqnum_t _seqnum;
    DocioObject doc;
    DocioHandle* dhandle = (DocioHandle*)handle;

    size_id = sizeof(fdb_kvs_id_t);
    size_seq = sizeof(fdb_seqnum_t);
    size_chunk = dhandle->get_file()->config->chunksize;
    memset(&doc, 0, sizeof(DocioObject));

    offset = _endian_decode(offset);
    auto meta_res = static_cast<DocioHandle*>(handle)->read_doc_key_meta(
            offset, &doc, true);
    if (!meta_res || *meta_res == 0) {
        return 0;
    }
    buf2buf(size_chunk, doc.key, size_id, buf);
    _seqnum = _endian_encode(doc.seqnum);
    memcpy((uint8_t*)buf + size_id, &_seqnum, size_seq);

    free(doc.key);
    free(doc.meta);

    return size_id + size_seq;
}

int _fdb_custom_cmp_wrap(void *key1, void *key2, void *aux)
{
    int is_key1_inf, is_key2_inf;
    BTreeCmpArgs* args = (BTreeCmpArgs*)aux;
    fdb_custom_cmp_variable cmp = args->custom_cmp;

    is_key1_inf = _is_inf_key(key1);
    is_key2_inf = _is_inf_key(key2);
    if (is_key1_inf && is_key2_inf) { // both are infinite
        return 0;
    }
    if (!is_key1_inf && is_key2_inf) { // key2 is infinite
        return -1;
    }
    if (is_key1_inf && !is_key2_inf) { // key1 is infinite
        return 1;
    }

    const auto keystr1 = _get_var_key(key1);
    const auto keystr2 = _get_var_key(key2);

    if (keystr1.empty() && keystr2.empty()) {
        return 0;
    }
    if (keystr1.empty()) {
        return -1;
    }
    if (keystr2.empty()) {
        return 1;
    }

    return cmp(keystr1.data(), keystr1.size(), keystr2.data(), keystr2.size());
}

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
                      char **old_filename)
{
    size_t offset = 0;
    uint16_t new_filename_len;
    uint16_t old_filename_len;

    seq_memcpy(trie_root_bid, (uint8_t *)header_buf + offset,
               sizeof(bid_t), offset);
    *trie_root_bid = _endian_decode(*trie_root_bid);

    seq_memcpy(seq_root_bid, (uint8_t *)header_buf + offset,
               sizeof(bid_t), offset);
    *seq_root_bid = _endian_decode(*seq_root_bid);

    if (ver_staletree_support(version)) {
        seq_memcpy(stale_root_bid, (uint8_t *)header_buf + offset,
                   sizeof(bid_t), offset);
        *stale_root_bid = _endian_decode(*stale_root_bid);
    } else {
        *stale_root_bid = BLK_NOT_FOUND;
    }

    seq_memcpy(ndocs, (uint8_t *)header_buf + offset,
               sizeof(uint64_t), offset);
    *ndocs = _endian_decode(*ndocs);
    if (ver_is_atleast_magic_001(version)) {
        seq_memcpy(ndeletes, (uint8_t *)header_buf + offset,
                   sizeof(uint64_t), offset);
        *ndeletes = _endian_decode(*ndeletes);
    } else {
        *ndeletes = 0;
    }

    seq_memcpy(nlivenodes, (uint8_t *)header_buf + offset,
               sizeof(uint64_t), offset);
    *nlivenodes = _endian_decode(*nlivenodes);

    seq_memcpy(datasize, (uint8_t *)header_buf + offset,
               sizeof(uint64_t), offset);
    *datasize = _endian_decode(*datasize);

    seq_memcpy(last_wal_flush_hdr_bid, (uint8_t *)header_buf + offset,
               sizeof(uint64_t), offset);
    *last_wal_flush_hdr_bid = _endian_decode(*last_wal_flush_hdr_bid);

    seq_memcpy(kv_info_offset, (uint8_t *)header_buf + offset,
               sizeof(uint64_t), offset);
    *kv_info_offset = _endian_decode(*kv_info_offset);

    seq_memcpy(header_flags, (uint8_t *)header_buf + offset,
               sizeof(uint64_t), offset);
    *header_flags = _endian_decode(*header_flags);

    seq_memcpy(&new_filename_len, (uint8_t *)header_buf + offset,
               sizeof(new_filename_len), offset);
    new_filename_len = _endian_decode(new_filename_len);
    seq_memcpy(&old_filename_len, (uint8_t *)header_buf + offset,
               sizeof(old_filename_len), offset);
    old_filename_len = _endian_decode(old_filename_len);
    if (new_filename_len) {
        *new_filename = (char*)((uint8_t *)header_buf + offset);
    } else {
        *new_filename = nullptr;
    }
    offset += new_filename_len;
    if (old_filename && old_filename_len) {
        *old_filename = (char *) malloc(old_filename_len);
        seq_memcpy(*old_filename,
                   (uint8_t *)header_buf + offset,
                   old_filename_len, offset);
    }
}

// read the revnum of the given header of BID
inline filemgr_header_revnum_t _fdb_get_header_revnum(fdb_kvs_handle* handle,
                                                      bid_t bid) {
    std::vector<uint8_t> buf_storage(handle->file->blocksize);
    uint8_t* buf = buf_storage.data();
    auto header = handle->file->fetch_header(bid, buf, &handle->log_callback);
    if (!header) {
        return 0;
    }
    return header->revnum;
}

inline filemgr_header_revnum_t _fdb_get_bmp_revnum(fdb_kvs_handle* handle,
                                                   bid_t bid) {
    std::vector<uint8_t> buf_storage(handle->file->blocksize);
    uint8_t* buf = buf_storage.data();
    auto header = handle->file->fetch_header(bid, buf, &handle->log_callback);
    if (!header) {
        return 0;
    }
    return header->sb_bmp_revnum;
}

void fdb_dummy_log_callback(int err_code, const char *err_msg, void *ctx_data)
{
    (void)err_code;
    (void)err_msg;
    (void)ctx_data;
    return;
}

inline void _fdb_restore_wal(fdb_kvs_handle* handle,
                             fdb_restore_mode_t mode,
                             bid_t hdr_bid,
                             fdb_kvs_id_t kv_id_req) {
    FileMgr* file = handle->file;
    uint32_t blocksize = handle->file->blocksize;
    uint64_t last_wal_flush_hdr_bid = handle->last_wal_flush_hdr_bid;
    uint64_t hdr_off = hdr_bid * FDB_BLOCKSIZE;
    uint64_t offset = 0; //assume everything from first block needs restoration
    uint64_t filesize = handle->file->get_pos();
    uint64_t doc_scan_limit;
    uint64_t start_bmp_revnum, stop_bmp_revnum;
    uint64_t cur_bmp_revnum = (uint64_t)-1;
    bid_t next_doc_block = BLK_NOT_FOUND;
    KeyCmpInfo cmp_info;
    ErrLogCallback* log_callback;

    if (mode == fdb_restore_mode_t::FDB_RESTORE_NORMAL && !handle->shandle &&
        !handle->file->wal->try_restore()) { // Atomically try to restore WAL
        // Some other thread or previous open had successfully initialized WAL
        // We can simply return here
        return;
    }

    if (!hdr_off) { // Nothing to do if we don't have a header block offset
        return;
    }

    if (last_wal_flush_hdr_bid != BLK_NOT_FOUND) {
        offset = (last_wal_flush_hdr_bid + 1) * blocksize;
    }

    // If a valid last header was retrieved and it matches the current header
    if (hdr_off == offset || hdr_bid == last_wal_flush_hdr_bid) {
        return; // No WAL section in the file
    }

    if (mode == fdb_restore_mode_t::FDB_RESTORE_NORMAL && !handle->shandle) {
        // for normal WAL restore, set status to dirty
        // (only when the previous status is clean or dirty)
        handle->file->wal->set_dirty_status(WalDirtyStatus::Dirty, true);
    }

    // Temporarily disable the error logging callback as there are false
    // positive checksum errors in DocioHandle::read_doc.
    // TODO: Need to adapt DocioHandle::read_doc to separate false checksum
    // errors.
    ErrLogCallback dummy_cb;
    log_callback = handle->dhandle->get_log_callback();
    dummy_cb.callback = fdb_dummy_log_callback;
    dummy_cb.ctx_data = nullptr;
    handle->dhandle->set_log_callback(&dummy_cb);

    if (!handle->shandle) {
        file->lock_writer();
    }
    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;

    start_bmp_revnum = _fdb_get_bmp_revnum(handle, last_wal_flush_hdr_bid);
    stop_bmp_revnum= _fdb_get_bmp_revnum(handle, hdr_bid);
    cur_bmp_revnum = start_bmp_revnum;

    // A: reused blocks during the 1st block reclaim (bmp_revnum: 1)
    // B: reused blocks during the 2nd block reclaim (bmp_revnum: 2)
    // otherwise: live block (bmp_revnum: 0)
    //  1 2   3    4    5 6  7  8   9  10
    // +-------------------------------------------+
    // |  BBBBAAAAABBBBB  AAABBB    AAA            |
    // +-------------------------------------------+
    //              ^                     ^
    //              hdr_bid               last_wal_flush
    //
    // scan order: 1 -> 5 -> 8 -> 10 -> 3 -> 6 -> 9 -> 2 -> 4 -> 7
    // iteration #1: scan docs with bmp_revnum==0 in [last_wal_flush ~ filesize]
    // iteration #2: scan docs with bmp_revnum==1 in [0 ~ filesize]
    // iteration #3: scan docs with bmp_revnum==2 in [0 ~ hdr_bid]

    do {
        if (cur_bmp_revnum > stop_bmp_revnum) {
            break;
        }
        if (cur_bmp_revnum == stop_bmp_revnum) {
            bid_t sb_last_hdr_bid = BLK_NOT_FOUND;
            if (handle->file->sb) {
                sb_last_hdr_bid = handle->file->sb->last_hdr_bid.load();
            }
            if (!handle->shandle && handle->file->sb &&
                sb_last_hdr_bid != BLK_NOT_FOUND) {
                hdr_off = (sb_last_hdr_bid + 1) * blocksize;
            }

            doc_scan_limit = hdr_off;
            if (offset >= hdr_off) {
                break;
            }
        } else {
            doc_scan_limit = filesize;
        }

        if (!handle->dhandle->check_buffer(offset / blocksize,
                                           cur_bmp_revnum)) {
            // not a document block .. move to next block
        } else {
            do {
                DocioObject doc;
                uint64_t _offset;
                uint64_t doc_offset;
                memset(&doc, 0, sizeof(doc));
                auto read_res = handle->dhandle->read_doc(offset, &doc, true);
                if (!read_res ||
                    *read_res == 0) { // reached unreadable doc, skip block
                    // TODO: Need to have this function return fdb_status, so that
                    // WAL restore operation should fail if offset < 0
                    break;
                }
                _offset = *read_res;
                if (_offset < offset) {
                    // If more than one writer is appending docs concurrently,
                    // they have their own doc block linked list and doc blocks
                    // may not be consecutive. For example,
                    //
                    // Writer 1): 100 -> 102 -> 2 -> 4     | commit
                    // Writer 2):    101 - > 103 -> 3 -> 5 |
                    //
                    // In this case, if we read doc BID 102, then 'offset' will
                    // jump to doc BID 2, without reading BID 103.
                    //
                    // To address this issue, in case that 'offset' decreases,
                    // remember the next doc block, and follow the doc linked
                    // list first. After the linked list ends, 'offset' cursor
                    // will be reset to 'next_doc_block'.
                    next_doc_block = (offset / blocksize) + 1;
                }
                if (doc.key || (doc.length.flag & DOCIO_TXN_COMMITTED)) {
                    // check if the doc is transactional or not, and
                    // also check if the doc contains system info
                    if (!(doc.length.flag & DOCIO_TXN_DIRTY) &&
                        !(doc.length.flag & DOCIO_SYSTEM)) {
                        if (doc.length.flag & DOCIO_TXN_COMMITTED) {
                            // commit mark .. read doc offset
                            doc_offset = doc.doc_offset;
                            // read the previously skipped doc
                            auto doc_res = handle->dhandle->read_doc(
                                    doc_offset, &doc, true);
                            if (!doc_res || *doc_res == 0) {
                                // doc read error
                                free(doc.key);
                                free(doc.meta);
                                free(doc.body);
                                offset = _offset;
                                continue;
                            }
                        } else {
                            doc_offset = offset;
                        }

                        // If say a snapshot is taken on a db handle after
                        // rollback, then skip WAL items after rollback point
                        if ((mode == fdb_restore_mode_t::FDB_RESTORE_KV_INS ||
                             !handle->kvs) &&
                            doc.seqnum > handle->seqnum) {
                            free(doc.key);
                            free(doc.meta);
                            free(doc.body);
                            offset = _offset;
                            continue;
                        }

                        // restore document
                        fdb_doc wal_doc;
                        wal_doc.keylen = doc.length.keylen;
                        wal_doc.bodylen = doc.length.bodylen;
                        wal_doc.key = doc.key;
                        wal_doc.seqnum = doc.seqnum;
                        wal_doc.deleted = doc.length.flag & DOCIO_DELETED;

                        if (!handle->shandle) {
                            wal_doc.metalen = doc.length.metalen;
                            wal_doc.meta = doc.meta;
                            wal_doc.size_ondisk = _fdb_get_docsize(doc.length);

                            if (handle->kvs) {
                                // check seqnum before insert
                                fdb_kvs_id_t kv_id;
                                fdb_seqnum_t kv_seqnum;
                                buf2kvid(handle->config.chunksize,
                                         wal_doc.key, &kv_id);

                                kv_seqnum = fdb_kvs_get_seqnum(handle->file, kv_id);
                                if (doc.seqnum <= kv_seqnum &&
                                    ((mode == fdb_restore_mode_t::
                                                      FDB_RESTORE_KV_INS &&
                                      kv_id == kv_id_req) ||
                                     (mode == fdb_restore_mode_t::
                                                      FDB_RESTORE_NORMAL))) {
                                    // if mode is NORMAL, restore all items
                                    // if mode is KV_INS, restore items matching ID
                                    file->wal->insert(
                                            &file->global_txn,
                                            &cmp_info,
                                            &wal_doc,
                                            doc_offset,
                                            WalInsertBy::WAL_INS_WRITER);
                                }
                            } else {
                                file->wal->insert(&file->global_txn,
                                                  &cmp_info,
                                                  &wal_doc,
                                                  doc_offset,
                                                  WalInsertBy::WAL_INS_WRITER);
                            }
                            if (doc.key) free(doc.key);
                        } else {
                            // snapshot
                            if (handle->kvs) {
                                fdb_kvs_id_t kv_id;
                                buf2kvid(handle->config.chunksize,
                                         wal_doc.key, &kv_id);
                                if (kv_id == handle->kvs->id) {
                                    // snapshot: insert ID matched documents only
                                    handle->shandle->insert(wal_doc,
                                                            doc_offset);
                                } else {
                                    free(doc.key);
                                }
                            } else {
                                handle->shandle->insert(wal_doc, doc_offset);
                            }
                        }
                        free(doc.meta);
                        free(doc.body);
                        offset = _offset;
                    } else {
                        // skip transactional document or system document
                        free(doc.key);
                        free(doc.meta);
                        free(doc.body);
                        offset = _offset;
                        // do not break.. read next doc
                    }
                } else {
                    free(doc.key);
                    free(doc.meta);
                    free(doc.body);
                    offset = _offset;
                    break;
                }
            } while (offset + sizeof(DocioLength) < doc_scan_limit);
        }

        if (next_doc_block != BLK_NOT_FOUND) {
            offset = next_doc_block * blocksize;
            next_doc_block = BLK_NOT_FOUND;
        } else {
            offset = ((offset / blocksize) + 1) * blocksize;
        }
        if (ver_superblock_support(handle->file->version) &&
            offset >= filesize) {
            // circular scan
            Superblock* sb = handle->file->sb;
            if (sb && sb->config) {
                offset = blocksize * sb->config->num_sb;
                cur_bmp_revnum++;
            }
        }
    } while(true);

    // wal commit
    if (!handle->shandle) {
        file->wal->commit(&file->global_txn, &handle->log_callback);
        file->unlock_writer();
    }
    handle->dhandle->set_log_callback(log_callback);
}

inline fdb_status _fdb_recover_compaction(fdb_kvs_handle* handle,
                                          const char* new_filename) {
    fdb_kvs_handle new_db{};
    fdb_config config = handle->config;
    FileMgr* new_file;

    // As partially compacted file may contain various errors,
    // we temporarily disable log callback for compaction recovery.
    new_db.log_callback.callback = nullptr;
    new_db.log_callback.ctx_data = nullptr;
    config.flags |= FDB_OPEN_FLAG_RDONLY;
    new_db.fhandle = handle->fhandle;
    new_db.kvs_config = handle->kvs_config;
    fdb_status status =
            _fdb_open(&new_db, new_filename, FilenameMode::Actual, &config);
    if (status != FDB_RESULT_SUCCESS) {
        return fdb_log(&handle->log_callback,
                       status,
                       "Error in opening a partially compacted file '{}' for "
                       "recovery.",
                       new_filename);
    }

    new_file = new_db.file;

    if (!new_file->old_filename.empty() &&
        !strncmp(new_file->old_filename.c_str(),
                 handle->file->filename.c_str(),
                 FDB_MAX_FILENAME_LEN)) {
        FileMgr* old_file = handle->file;
        // If new file has a recorded old_filename then it means that
        // compaction has completed successfully. Mark self for deletion
        new_file->lock_writer();

        status = handle->bhandle->end();
        if (status != FDB_RESULT_SUCCESS) {
            new_file->unlock_writer();
            _fdb_close(&new_db);
            fdb_kvs_info_free(&new_db);
            return status;
        }
        delete handle->bhandle;
        handle->bhandle = new_db.bhandle;

        delete handle->dhandle;
        handle->dhandle = new_db.dhandle;

        delete handle->trie;
        handle->trie = new_db.trie;

        handle->file->wal->shutdown(&handle->log_callback);
        handle->file = new_file;

        if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
            if (handle->kvs) {
                // multi KV instance mode
                delete handle->seqtrie;
                if (new_db.config.seqtree_opt == FDB_SEQTREE_USE) {
                    handle->seqtrie = new_db.seqtrie;
                }
            } else {
                free(handle->seqtree->kv_ops);
                free(handle->seqtree);
                if (new_db.config.seqtree_opt == FDB_SEQTREE_USE) {
                    handle->seqtree = new_db.seqtree;
                }
            }
        }
        if (handle->staletree) {
            free(handle->staletree->kv_ops);
            free(handle->staletree);
        }
        handle->staletree = new_db.staletree;

        new_file->unlock_writer();
        if (new_db.kvs) {
            fdb_kvs_info_free(&new_db);
        }
        fdb_log(&handle->log_callback,
                FDB_RESULT_FAIL_BY_COMPACTION,
                "Successfully used partially compacted file '{}' for recovery "
                "replacing old file {}.",
                new_filename,
                new_file->old_filename.c_str());
        // remove self: WARNING must not close this handle if snapshots
        // are yet to open this file
        old_file->remove_pending(new_db.file, &new_db.log_callback);
        old_file->close(0, handle->filename, &handle->log_callback);
        free(new_db.filename);
        return FDB_RESULT_FAIL_BY_COMPACTION;
    }

    // As the new file is partially compacted, it should be removed upon close.
    // Just in-case the new file gets opened before removal, point it to the old
    // file to ensure availability of data.
    fdb_log(&handle->log_callback,
            FDB_RESULT_SUCCESS,
            "Partially compacted file '{}' could not be used for recovery. "
            "Using old file {}.",
            new_filename,
            handle->file->filename.c_str());
    new_db.file->remove_pending(handle->file, &handle->log_callback);
    _fdb_close(&new_db);
    fdb_kvs_info_free(&new_db);

    return FDB_RESULT_SUCCESS;
}

/**
 * Get the superblock operations for the file manager (nullptr if the file
 * format doesn't support superblocks).
 */
static const SbOps* _fdb_get_sb_ops() {
    static const SbOps ops = {sb_init,
                              sb_get_default_config,
                              sb_read_latest,
                              sb_alloc_block,
                              sb_bmp_is_writable,
                              sb_get_bmp_revnum,
                              sb_get_min_live_revnum,
                              sb_free};
    if (ver_superblock_support(ver_get_latest_magic())) {
        return &ops;
    }
    return nullptr;
}

/**
 * Perform one-time global ForestDB initialization. Caller must hold
 * initial_lock.
 *
 * @param config Validated ForestDB configuration.
 * @return FDB_RESULT_SUCCESS or an error status.
 */
static fdb_status fdb_init_locked(const fdb_config& config) {
    if (fdb_initialized) {
        return FDB_RESULT_SUCCESS;
    }

    CompactorConfig c_config;
    FileMgrConfig f_config{};
    double ram_size = (double)get_memory_size();

#if defined(__linux__)
    /* handle the control group case if needed */
    uint64_t mem_limit_size = 0;
    FILE* mem_limit_file;
    char cgroup_file[] = "/sys/fs/cgroup/memory/memory.limit_in_bytes";

    mem_limit_file = fopen(cgroup_file, "r");
    if (mem_limit_file) {
        if (fscanf(mem_limit_file, "%" _F64, &mem_limit_size) == 1 &&
            ram_size > mem_limit_size) {
            ram_size = mem_limit_size;
        }
        fclose(mem_limit_file);
    }
#endif /* __linux__ */

    if (ram_size * BCACHE_MEMORY_THRESHOLD < (double)config.buffercache_size) {
        return FDB_RESULT_TOO_BIG_BUFFER_CACHE;
    }
    // initialize file manager and block cache
    f_config.blocksize = config.blocksize;
    f_config.ncacheblock = config.buffercache_size / config.blocksize;
    f_config.seqtree_opt = config.seqtree_opt;
    f_config.sb_ops = _fdb_get_sb_ops();
    FileMgr::init(&f_config);
    FileMgr::set_file_removal_callbacks(
            [](std::unique_ptr<FileMgr> file, ErrLogCallback* log_callback) {
                return Compactor::instance().register_file_removing(
                        std::move(file), log_callback);
            },
            [](const char* filename) {
                return Compactor::instance().is_file_removed(filename);
            });
    // initialize compaction daemon
    c_config.sleep_duration = config.compactor_sleep_duration;
    c_config.num_threads = config.num_compactor_threads;
    Compactor::instance().init(c_config);
    // initialize background flusher daemon
    // Temporarily disable background flushers until blockcache contention
    // issue is resolved.

    // Initialize breakpad
    _dbg_handle_crashes(config.breakpad_minidump_dir);

    fdb_initialized = true;
    return FDB_RESULT_SUCCESS;
}

static fdb_status fdb_init_impl(fdb_config* config) {
    fdb_config _config;

    if (config) {
        if (validate_fdb_config(config)) {
            _config = *config;
        } else {
            return FDB_RESULT_INVALID_CONFIG;
        }
    } else {
        _config = get_default_config();
    }

    // global initialization
    // initialized only once at first time
    std::scoped_lock guard(initial_lock);
    return fdb_init_locked(_config);
}

LIBFDB_API
fdb_status fdb_init(fdb_config* config) {
    return fdb_catch_exceptions([&]() { return fdb_init_impl(config); });
}

static fdb_config fdb_get_default_config_impl(void) {
    return get_default_config();
}

LIBFDB_API
fdb_config fdb_get_default_config(void) {
    return fdb_catch_exceptions_with_fallback(
            fdb_config{}, [&]() { return fdb_get_default_config_impl(); });
}

static fdb_kvs_config fdb_get_default_kvs_config_impl(void) {
    return get_default_kvs_config();
}

LIBFDB_API
fdb_kvs_config fdb_get_default_kvs_config(void) {
    return fdb_catch_exceptions_with_fallback(fdb_kvs_config{}, [&]() {
        return fdb_get_default_kvs_config_impl();
    });
}

static fdb_status fdb_open_impl(fdb_file_handle** ptr_fhandle,
                                const char* filename,
                                fdb_config* fconfig) {
    fdb_config config;
    LATENCY_STAT_START();

    if (fconfig) {
        if (validate_fdb_config(fconfig)) {
            config = *fconfig;
        } else {
            return FDB_RESULT_INVALID_CONFIG;
        }
    } else {
        config = get_default_config();
    }

    auto fhandle = std::make_unique<fdb_file_handle>();
    auto handle = std::make_unique<fdb_kvs_handle>();

    std::scoped_lock guard(initial_lock);

    handle->handle_busy.store(false);
    handle->shandle = nullptr;
    handle->kvs_config = get_default_kvs_config();

    fdb_status fs = fdb_init_locked(config);
    if (fs != FDB_RESULT_SUCCESS) {
        return fs;
    }
    fdb_file_handle_init(fhandle.get(), handle.get());

    fs = _fdb_open(handle.get(), filename, FilenameMode::Virtual, &config);
    if (fs == FDB_RESULT_SUCCESS) {
        handle->file->fhandle_add(fhandle.get());
        *ptr_fhandle = fhandle.release();
        LATENCY_STAT_END(handle->file, FDB_LATENCY_OPEN);
        handle.release();
    } else {
        *ptr_fhandle = nullptr;
    }
    return fs;
}

LIBFDB_API
fdb_status fdb_open(fdb_file_handle** ptr_fhandle,
                    const char* filename,
                    fdb_config* fconfig) {
    return fdb_catch_exceptions(
            [&]() { return fdb_open_impl(ptr_fhandle, filename, fconfig); });
}

static fdb_status fdb_open_custom_cmp_impl(fdb_file_handle** ptr_fhandle,
                                           const char* filename,
                                           fdb_config* fconfig,
                                           size_t num_functions,
                                           char** kvs_names,
                                           fdb_custom_cmp_variable* functions) {
    fdb_config config;

    if (fconfig) {
        if (validate_fdb_config(fconfig)) {
            config = *fconfig;
        } else {
            return FDB_RESULT_INVALID_CONFIG;
        }
    } else {
        config = get_default_config();
    }

    if (config.multi_kv_instances == false) {
        // single KV instance mode does not support customized cmp function
        return FDB_RESULT_INVALID_CONFIG;
    }

    auto fhandle = std::make_unique<fdb_file_handle>();
    auto handle = std::make_unique<fdb_kvs_handle>();

    std::scoped_lock guard(initial_lock);

    handle->handle_busy.store(false);
    handle->shandle = nullptr;
    handle->kvs_config = get_default_kvs_config();

    fdb_status fs = fdb_init_locked(config);
    if (fs != FDB_RESULT_SUCCESS) {
        return fs;
    }
    fdb_file_handle_init(fhandle.get(), handle.get());

    // insert kvs_names and functions into fhandle's list
    fdb_file_handle_parse_cmp_func(
            fhandle.get(), num_functions, kvs_names, functions);

    fs = _fdb_open(handle.get(), filename, FilenameMode::Virtual, &config);
    if (fs == FDB_RESULT_SUCCESS) {
        handle->file->fhandle_add(fhandle.get());
        *ptr_fhandle = fhandle.release();
        handle.release();
    } else {
        *ptr_fhandle = nullptr;
    }
    return fs;
}

LIBFDB_API
fdb_status fdb_open_custom_cmp(fdb_file_handle** ptr_fhandle,
                               const char* filename,
                               fdb_config* fconfig,
                               size_t num_functions,
                               char** kvs_names,
                               fdb_custom_cmp_variable* functions) {
    return fdb_catch_exceptions([&]() {
        return fdb_open_custom_cmp_impl(ptr_fhandle,
                                        filename,
                                        fconfig,
                                        num_functions,
                                        kvs_names,
                                        functions);
    });
}

std::expected<fdb_file_handle*, fdb_status> fdb_open_for_compactor(
        const char* filename,
        fdb_config* fconfig,
        const std::vector<CmpFuncNode>* cmp_func_list) {
    auto fhandle = std::make_unique<fdb_file_handle>();
    auto handle = std::make_unique<fdb_kvs_handle>();

    handle->handle_busy.store(false);
    handle->shandle = nullptr;

    fdb_file_handle_init(fhandle.get(), handle.get());
    if (cmp_func_list && !cmp_func_list->empty()) {
        fdb_file_handle_clone_cmp_func_list(fhandle.get(), *cmp_func_list);
    }
    fdb_status fs =
            _fdb_open(handle.get(), filename, FilenameMode::Virtual, fconfig);
    if (fs != FDB_RESULT_SUCCESS) {
        return std::unexpected(fs);
    }
    handle->file->fhandle_add(fhandle.get());
    handle.release();
    return fhandle.release();
}

static fdb_status fdb_snapshot_open_impl(fdb_kvs_handle* handle_in,
                                         fdb_kvs_handle** ptr_handle,
                                         fdb_seqnum_t seqnum) {
    if (!handle_in || !ptr_handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    fdb_config config = handle_in->config;
    fdb_kvs_config kvs_config = handle_in->kvs_config;
    fdb_kvs_handle *handle;
    Transaction* txn = nullptr;
    fdb_status fs = FDB_RESULT_SUCCESS;
    FileMgr* file;
    file_status_t fstatus = file_status_t::FILE_NORMAL;
    KeyCmpInfo cmp_info;
    LATENCY_STAT_START();

fdb_snapshot_open_start:
    // dummy WAL snapshot handle for in-memory snapshots (a new one for
    // every attempt)
    SnapHandle dummy_shandle{};
    if (!handle_in->shandle) {
        fdb_check_file_reopen(handle_in);
        fdb_sync_db_header(handle_in);
        file = handle_in->file;

        if (handle_in->kvs && handle_in->kvs->type == KvsType::Sub) {
            handle_in->seqnum = fdb_kvs_get_seqnum(file,
                                                   handle_in->kvs->id);
        } else {
            handle_in->seqnum = file->get_seqnum();
        }
    } else {
        file = handle_in->file;
    }

    // if the max sequence number seen by this handle is lower than the
    // requested snapshot marker, it means the snapshot is not yet visible
    // even via the current fdb_kvs_handle
    if (seqnum != FDB_SNAPSHOT_INMEM && seqnum > handle_in->seqnum) {
        return FDB_RESULT_NO_DB_INSTANCE;
    }

    auto handle_owner = std::make_unique<fdb_kvs_handle>();
    handle = handle_owner.get();

    handle->handle_busy.store(false);
    handle->log_callback = handle_in->log_callback;
    handle->max_seqnum = seqnum;
    handle->fhandle = handle_in->fhandle;

    config.flags |= FDB_OPEN_FLAG_RDONLY;
    // do not perform compaction for snapshot
    config.compaction_mode = FDB_COMPACTION_MANUAL;

    // If cloning an existing snapshot handle, then rewind indexes
    // to its last DB header and point its avl tree to existing snapshot's tree
    bool clone_snapshot = false;
    if (handle_in->shandle) {
        handle->last_hdr_bid.store( // do fast rewind
                handle_in->last_hdr_bid.load());
        auto clone = handle_in->shandle->clone(seqnum);
        if (clone) {
            handle->shandle = *clone;
            clone_snapshot = true;
            handle->max_seqnum = FDB_SNAPSHOT_INMEM; // temp value to skip WAL
        } else {
            fs = clone.error();
            fdb_log(&handle_in->log_callback,
                    fs,
                    "Warning: Snapshot clone at sequence number {} does not "
                    "match its snapshot handle {} in file '{}'.",
                    seqnum,
                    handle_in->seqnum,
                    handle_in->file->filename.c_str());
            return fs;
        }
    }

    cmp_info.kvs_config = handle_in->kvs_config;
    cmp_info.kvs = handle_in->kvs;

    if (!handle->shandle) {
        txn = &handle_in->file->global_txn;
        if (seqnum == FDB_SNAPSHOT_INMEM) {
            // tmp value to denote snapshot & not rollback to _fdb_open
            handle->shandle = &dummy_shandle; // dummy
        } else {
            handle->shandle =
                    SnapHandle::open_durable(*file, txn, seqnum, cmp_info);
        }
    }

    if (handle_in->kvs) {
        // sub-handle in multi KV instance mode
        if (clone_snapshot) {
            fs = _fdb_kvs_clone_snapshot(handle_in, handle);
        } else {
            fs = _fdb_kvs_open(handle_in->kvs->root,
                               &config,
                               &kvs_config,
                               file,
                               file->filename.c_str(),
                               _fdb_kvs_get_name(handle_in, file),
                               handle);
        }
    } else {
        if (clone_snapshot) {
            fs = _fdb_clone_snapshot(handle_in, handle);
        } else {
            fs = _fdb_open(handle,
                           file->filename.c_str(),
                           FilenameMode::Actual,
                           &config);
        }
    }

    if (fs == FDB_RESULT_SUCCESS) {
        if (seqnum == FDB_SNAPSHOT_INMEM &&
            !handle_in->shandle) {
            handle->max_seqnum = handle_in->seqnum;

            // synchronize dirty root nodes if exist
            bid_t dirty_idtree_root = BLK_NOT_FOUND;
            bid_t dirty_seqtree_root = BLK_NOT_FOUND;
            FileMgrDirtyUpdateNode* dirty_update;

            dirty_update = handle->file->dirty_update_get_latest();
            handle->bhandle->set_dirty_update(dirty_update);

            if (dirty_update) {
                handle->file->dirty_update_get_root(
                        dirty_update, &dirty_idtree_root, &dirty_seqtree_root);
                _fdb_import_dirty_root(handle, dirty_idtree_root,
                                       dirty_seqtree_root);
                handle->bhandle->discard_blocks();
            }
            // Having synced the dirty root, make an in-memory WAL snapshot
            // TODO: Re-enable WAL sharing once ready...
            handle->shandle = SnapHandle::open_durable(
                    *file, txn, handle->seqnum, cmp_info);
            handle->shandle->copy_from_wal(*file, handle_in->kvs != nullptr);
        } else if (clone_snapshot) {
            // Snapshot is created on the other snapshot handle

            handle->max_seqnum = handle_in->seqnum;

            if (seqnum == FDB_SNAPSHOT_INMEM) {
                // in-memory snapshot
                // Clone dirty root nodes from the source snapshot by incrementing
                // their ref counters
                handle->trie->root_bid = handle_in->trie->root_bid;
                if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
                    if (handle->kvs) {
                        handle->seqtrie->root_bid = handle_in->seqtrie->root_bid;
                    } else {
                        handle->seqtree->root_bid = handle_in->seqtree->root_bid;
                    }
                }
                handle->bhandle->discard_blocks();

                // increase ref count for dirty update
                FileMgrDirtyUpdateNode* dirty_update;
                dirty_update = handle_in->bhandle->get_dirty_update();
                filemgr_dirty_update_inc_ref_count(dirty_update);
                handle->bhandle->set_dirty_update(dirty_update);
            }
        }
        *ptr_handle = handle_owner.release();
    } else {
        *ptr_handle = nullptr;
        if (clone_snapshot || seqnum != FDB_SNAPSHOT_INMEM) {
            handle->shandle->release();
        }
        handle_owner.reset();
        // If compactor thread had finished compaction just before this routine
        // calls _fdb_open, then it is possible that the snapshot's DB header
        // is only present in the new_file. So we must retry the snapshot
        // open attempt IFF _fdb_open indicates FDB_RESULT_NO_DB_INSTANCE..
        if (fs == FDB_RESULT_NO_DB_INSTANCE &&
            fstatus == file_status_t::FILE_COMPACT_OLD) {
            if (file->get_file_status() ==
                file_status_t::FILE_REMOVED_PENDING) {
                goto fdb_snapshot_open_start;
            }
        }
    }

    if (handle_in->shandle) {
        LATENCY_STAT_END(file, FDB_LATENCY_SNAP_CLONE);
    } else if (seqnum == FDB_SNAPSHOT_INMEM) {
        LATENCY_STAT_END(file, FDB_LATENCY_SNAP_INMEM);
    } else {
        LATENCY_STAT_END(file, FDB_LATENCY_SNAP_DUR);
    }
    return fs;
}

LIBFDB_API
fdb_status fdb_snapshot_open(fdb_kvs_handle* handle_in,
                             fdb_kvs_handle** ptr_handle,
                             fdb_seqnum_t seqnum) {
    return fdb_catch_exceptions([&]() {
        return fdb_snapshot_open_impl(handle_in, ptr_handle, seqnum);
    });
}

static fdb_status _fdb_reset(fdb_kvs_handle *handle, fdb_kvs_handle *handle_in);

static fdb_status fdb_rollback_impl(fdb_kvs_handle** handle_ptr,
                                    fdb_seqnum_t seqnum) {
    fdb_config config;
    fdb_kvs_handle *handle_in, *handle;
    fdb_status fs;
    fdb_seqnum_t old_seqnum;

    if (!handle_ptr) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    handle_in = *handle_ptr;

    if (!handle_in) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    config = handle_in->config;

    if (handle_in->kvs) {
        return fdb_kvs_rollback(handle_ptr, seqnum);
    }

    if (handle_in->config.flags & FDB_OPEN_FLAG_RDONLY) {
        return fdb_log(&handle_in->log_callback,
                       FDB_RESULT_RONLY_VIOLATION,
                       "Warning: Rollback is not allowed on the read-only DB "
                       "file '{}'.",
                       handle_in->file->filename.c_str());
    }

    if (!handle_in->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    // If the file was compacted (possibly through another file handle, or
    // while waiting below), move the handle to the new file and start over
    // there, so the rollback flag is set and cleared on the file which is
    // rolled back.
    file_status_t fstatus;
    do {
        auto reopened = fdb_check_file_reopen(handle_in);
        if (!reopened) {
            handle_in->release_busy();
            return reopened.error();
        }
        FileMgr* file = handle_in->file;
        file->lock_writer();
        file->set_rollback(1); // disallow writes operations
        // If compaction is running, wait until it is aborted.
        // TODO: Find a better way of waiting for the compaction abortion.
        unsigned int sleep_time = 10000; // 10 ms.
        fstatus = file->get_file_status();
        while (fstatus == file_status_t::FILE_COMPACT_OLD) {
            file->unlock_writer();
            decaying_usleep(&sleep_time, 1000000);
            file->lock_writer();
            fstatus = file->get_file_status();
        }
        if (fstatus == file_status_t::FILE_REMOVED_PENDING) {
            file->set_rollback(0);
        }
        file->unlock_writer();
    } while (fstatus == file_status_t::FILE_REMOVED_PENDING);

    fdb_sync_db_header(handle_in);

    // if the max sequence number seen by this handle is lower than the
    // requested snapshot marker, it means the snapshot is not yet visible
    // even via the current fdb_kvs_handle
    if (seqnum > handle_in->seqnum) {
        handle_in->file->set_rollback(0); // allow mutations
        handle_in->release_busy();
        return FDB_RESULT_NO_DB_INSTANCE;
    }

    auto handle_owner = std::make_unique<fdb_kvs_handle>();
    handle = handle_owner.get();

    handle->handle_busy.store(false);
    handle->log_callback = handle_in->log_callback;
    handle->fhandle = handle_in->fhandle;
    if (seqnum == 0) {
        fs = _fdb_reset(handle, handle_in);
    } else {
        handle->max_seqnum = seqnum;
        fs = _fdb_open(handle,
                       handle_in->file->filename.c_str(),
                       FilenameMode::Actual,
                       &config);
    }

    handle_in->file->set_rollback(0); // allow mutations
    if (fs == FDB_RESULT_SUCCESS) {
        // rollback the file's sequence number
        handle_in->file->lock_writer();
        old_seqnum = handle_in->file->get_seqnum();
        handle_in->file->set_seqnum(seqnum);
        handle_in->file->unlock_writer();

        fs = _fdb_commit(handle, FDB_COMMIT_MANUAL_WAL_FLUSH,
                !(handle_in->config.durability_opt & FDB_DRB_ASYNC));
        if (fs == FDB_RESULT_SUCCESS) {
            // Close, unlink and free the caller's rollback handle.
            _fdb_kvs_close(handle_in);
            delete handle_in;
            // Link the newly opened handle into the file handle's list
            _fdb_kvs_createNLinkKVHandle(handle->fhandle, handle);
            handle->max_seqnum = 0;
            handle->seqnum = seqnum;
            // Set the newly opened rolled-back handle as caller's handle
            *handle_ptr = handle_owner.release();
        } else {
            // cancel the rolling-back of the sequence number
            handle_in->file->lock_writer();
            handle_in->file->set_seqnum(old_seqnum);
            handle_in->file->unlock_writer();
            handle_in->release_busy();
        }
    } else {
        handle_in->release_busy();
    }

    return fs;
}

LIBFDB_API
fdb_status fdb_rollback(fdb_kvs_handle** handle_ptr, fdb_seqnum_t seqnum) {
    return fdb_catch_exceptions(
            [&]() { return fdb_rollback_impl(handle_ptr, seqnum); });
}

static fdb_status fdb_rollback_all_impl(fdb_file_handle* fhandle,
                                        fdb_snapshot_marker_t marker) {
    fdb_config config;
    fdb_kvs_handle *super_handle;
    fdb_kvs_handle rhandle{};
    fdb_kvs_handle *handle = &rhandle;
    FileMgr* file;
    fdb_kvs_config kvs_config;
    fdb_status fs;
    ErrLogCallback log_callback;
    KvsInfo* kvs;
    SnapHandle shandle{}; // dummy snap handle

    if (!fhandle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    super_handle = fhandle->root;
    kvs = super_handle->kvs;

    // fdb_rollback_all cannot be allowed when there are kv store instances
    // still open, because we do not have means of invalidating open kv handles
    // which may not be present in the rollback point
    if (kvs && _fdb_kvs_is_busy(fhandle)) {
        return FDB_RESULT_KV_STORE_BUSY;
    }
    file = super_handle->file;
    config = super_handle->config;
    kvs_config = super_handle->kvs_config;
    log_callback = super_handle->log_callback;

    if (super_handle->config.flags & FDB_OPEN_FLAG_RDONLY) {
        return fdb_log(&super_handle->log_callback,
                       FDB_RESULT_RONLY_VIOLATION,
                       "Warning: Rollback is not allowed on the read-only DB "
                       "file '{}'.",
                       super_handle->file->filename.c_str());
    }

    super_handle->file->lock_writer();
    super_handle->file->set_rollback(1); // disallow writes operations
    // If compaction is running, wait until it is aborted.
    // TODO: Find a better way of waiting for the compaction abortion.
    unsigned int sleep_time = 10000; // 10 ms.
    file_status_t fstatus = super_handle->file->get_file_status();
    while (fstatus == file_status_t::FILE_COMPACT_OLD) {
        super_handle->file->unlock_writer();
        decaying_usleep(&sleep_time, 1000000);
        super_handle->file->lock_writer();
        fstatus = super_handle->file->get_file_status();
    }
    if (fstatus == file_status_t::FILE_REMOVED_PENDING) {
        super_handle->file->unlock_writer();
        fdb_check_file_reopen(super_handle);
    } else {
        super_handle->file->unlock_writer();
    }

    fdb_sync_db_header(super_handle);
    // Shutdown WAL discarding entries from all KV Stores..
    fs = super_handle->file->wal->shutdown(&super_handle->log_callback);
    if (fs != FDB_RESULT_SUCCESS) {
        return fs;
    }

    handle->log_callback = log_callback;
    handle->fhandle = fhandle;
    // Fast rewind on open...
    handle->last_hdr_bid.store((bid_t)marker);
    handle->max_seqnum = FDB_SNAPSHOT_INMEM; // Prevent WAL restore on open
    handle->shandle = &shandle; // a dummy handle to prevent WAL restore
    if (kvs) {
        fdb_kvs_header_free(file); // KV header will be recreated below.
        handle->kvs = kvs; // re-use super_handle's kvs info
        handle->kvs_config = kvs_config;
    }
    handle->config = config;

    fs = _fdb_open(
            handle, file->filename.c_str(), FilenameMode::Actual, &config);

    // (if the open failed the handle has no document handle, and the KV
    // header is restored from the super handle below)
    if (fs == FDB_RESULT_SUCCESS && handle->config.multi_kv_instances) {
        handle->file->lock_writer();
        fdb_kvs_header_create(handle->file);
        fdb_kvs_header_read(handle->file->kv_header, handle->dhandle,
                            handle->kv_info_offset,
                            handle->file->version, false);
        handle->file->unlock_writer();
    }

    file->set_rollback(0); // allow mutations
    handle->shandle = nullptr; // just a dummy handle never allocated

    if (fs == FDB_RESULT_SUCCESS) {
        fdb_seqnum_t old_seqnum;
        // Restore WAL for all KV instances...
        _fdb_restore_wal(handle,
                         fdb_restore_mode_t::FDB_RESTORE_NORMAL,
                         (bid_t)marker,
                         0);

        // rollback the file's sequence number
        file->lock_writer();
        old_seqnum = file->get_seqnum();
        file->set_seqnum(handle->seqnum);
        file->unlock_writer();

        fs = _fdb_commit(handle, FDB_COMMIT_NORMAL,
                         !(handle->config.durability_opt & FDB_DRB_ASYNC));
        if (fs == FDB_RESULT_SUCCESS) {
            _fdb_close(super_handle);
            super_handle->shallow_copy_from(*handle);
        } else {
            file->lock_writer();
            file->set_seqnum(old_seqnum);
            file->unlock_writer();
        }
    } else { // Rollback failed, restore KV header
        fdb_kvs_header_create(file);
        fdb_kvs_header_read(file->kv_header, super_handle->dhandle,
                            super_handle->kv_info_offset,
                            ver_get_latest_magic(),
                            false);
    }

    return fs;
}

LIBFDB_API
fdb_status fdb_rollback_all(fdb_file_handle* fhandle,
                            fdb_snapshot_marker_t marker) {
    return fdb_catch_exceptions(
            [&]() { return fdb_rollback_all_impl(fhandle, marker); });
}

static void _fdb_init_file_config(const fdb_config* config,
                                  FileMgrConfig* fconfig) {
    // Every configuration carries the superblock operations, as whichever
    // call initializes the file manager (fdb_open(), fdb_destroy(), ...)
    // installs them.
    fconfig->sb_ops = _fdb_get_sb_ops();
    fconfig->blocksize = config->blocksize;
    fconfig->ncacheblock = config->buffercache_size / config->blocksize;
    fconfig->chunksize = config->chunksize;

    fconfig->options = 0x0;
    fconfig->seqtree_opt = config->seqtree_opt;

    if (config->flags & FDB_OPEN_FLAG_CREATE) {
        fconfig->options |= FILEMGR_CREATE;
    }
    if (config->flags & FDB_OPEN_FLAG_RDONLY) {
        fconfig->options |= FILEMGR_READONLY;
    }
    if (!(config->durability_opt & FDB_DRB_ASYNC)) {
        fconfig->options |= FILEMGR_SYNC;
    }

    fconfig->flag = 0x0;
    if ((config->durability_opt & FDB_DRB_ODIRECT) &&
        config->buffercache_size) {
        fconfig->flag |= _ARCH_O_DIRECT;
    }

    fconfig->num_wal_shards = config->num_wal_partitions;
    fconfig->num_bcache_shards = config->num_bcache_partitions;
    fconfig->block_reusing_threshold.store(config->block_reusing_threshold,
                                           std::memory_order_relaxed);
    fconfig->num_keeping_headers.store(config->num_keeping_headers,
                                       std::memory_order_relaxed);
}

fdb_status _fdb_clone_snapshot(fdb_kvs_handle *handle_in,
                               fdb_kvs_handle *handle_out)
{
    fdb_status status;

    handle_out->config = handle_in->config;
    handle_out->kvs_config = handle_in->kvs_config;
    handle_out->fileops = handle_in->fileops;
    handle_out->file = handle_in->file;
    // Note that the file ref count will be decremented when the cloned snapshot
    // is closed through filemgr::close().
    handle_out->file->incr_ref_count();

    bool filename_allocated = false;
    if (handle_out->filename) {
        handle_out->filename = (char *)realloc(handle_out->filename,
                                               strlen(handle_in->filename)+1);
    } else {
        handle_out->filename = (char*)malloc(strlen(handle_in->filename)+1);
        filename_allocated = true;
    }
    strcpy(handle_out->filename, handle_in->filename);

    // initialize the docio handle.
    auto created_dhandle =
            DocioHandle::create(handle_out->file,
                                handle_out->config.compress_document_body,
                                &handle_out->log_callback);
    if (!created_dhandle) {
        if (filename_allocated) {
            free(handle_out->filename);
        }
        return created_dhandle.error();
    }
    handle_out->dhandle = created_dhandle->release();

    // initialize the btree block handle.
    handle_out->btreeblkops = btreeblk_get_ops();
    handle_out->bhandle = BTreeBlkHandle::create(handle_out->file,
                                                 handle_out->file->blocksize,
                                                 &handle_out->log_callback)
                                  .release();

    handle_out->dirty_updates = handle_in->dirty_updates;
    handle_out->cur_header_revnum.store(handle_in->cur_header_revnum);
    handle_out->last_wal_flush_hdr_bid = handle_in->last_wal_flush_hdr_bid;
    handle_out->kv_info_offset = handle_in->kv_info_offset;
    handle_out->op_stats = handle_in->op_stats;

    // initialize the trie handle
    handle_out->trie = new HBTrie();
    handle_out->trie->init(
            handle_out->config.chunksize,
            OFFSET_SIZE,
            handle_out->file->blocksize,
            handle_in->trie->root_bid, // Source snapshot's trie root bid
            handle_out->bhandle,
            handle_out->btreeblkops,
            (void*)handle_out->dhandle,
            _fdb_readkey_wrap);
    // set aux for cmp wrapping function
    handle_out->trie->set_leaf_height_limit(0xff);
    handle_out->trie->set_leaf_cmp(_fdb_custom_cmp_wrap);

    if (handle_out->kvs) {
        handle_out->trie->set_map_function(fdb_kvs_find_cmp_chunk);
    }

    handle_out->seqnum = handle_in->seqnum;
    if (handle_out->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle_out->config.multi_kv_instances) {
            // multi KV instance mode .. HB+trie
            handle_out->seqtrie = new HBTrie();
            handle_out->seqtrie->init(
                    sizeof(fdb_kvs_id_t),
                    OFFSET_SIZE,
                    handle_out->file->blocksize,
                    handle_in->seqtrie
                            ->root_bid, // Source snapshot's seqtrie root bid
                    handle_out->bhandle,
                    handle_out->btreeblkops,
                    (void*)handle_out->dhandle,
                    _fdb_readseq_wrap);

        } else {
            // single KV instance mode .. normal B+tree
            BTreeKVOps* seq_kv_ops = (BTreeKVOps*)malloc(sizeof(BTreeKVOps));
            seq_kv_ops = btree_kv_get_kb64_vb64(seq_kv_ops);
            seq_kv_ops->cmp = _cmp_uint64_t_endian_safe;

            handle_out->seqtree = (BTree*)malloc(sizeof(BTree));
            // Init the seq tree using the root bid of the source snapshot.
            handle_out->seqtree->init_from_bid(handle_out->bhandle,
                                               handle_out->btreeblkops,
                                               seq_kv_ops,
                                               handle_out->config.blocksize,
                                               handle_in->seqtree->root_bid);
        }
    } else{
        handle_out->seqtree = nullptr;
    }

    status = handle_out->bhandle->end();
    if (status != FDB_RESULT_SUCCESS) {
        fdb_log(&handle_in->log_callback,
                status,
                "Snapshot clone operation fails due to the errors in "
                "btreeblk_end() in a database file '{}'\n",
                handle_in->file->filename.c_str());
    }

    return status;
}

/**
 * Free the trees, the B+tree block handle, the document handle and the
 * file name of a KV store handle, and reset the pointers. Members which are
 * NULL (not set up yet) are skipped, so this can undo a partial
 * _fdb_open(). The caller must already have called btreeblk_free() (if the
 * block handle was initialized) and released the file.
 *
 * @param handle the handle to free the members of
 */
static void _fdb_free_handle_members(fdb_kvs_handle* handle) {
    if (handle->trie) {
        delete handle->trie;
        handle->trie = nullptr;
    }

    // seqtrie and seqtree share storage; which one is used depends on the
    // KV instance mode
    if (handle->kvs) {
        if (handle->seqtrie) {
            delete handle->seqtrie;
        }
    } else if (handle->seqtree) {
        free(handle->seqtree->kv_ops);
        free(handle->seqtree);
    }
    handle->seqtree = nullptr;

    if (handle->staletree) {
        free(handle->staletree->kv_ops);
        free(handle->staletree);
        handle->staletree = nullptr;
    }

    delete handle->bhandle;
    handle->bhandle = nullptr;
    delete handle->dhandle;
    handle->dhandle = nullptr;
    free(handle->filename);
    handle->filename = nullptr;
}

/**
 * Undo a _fdb_open() which fails after the file was opened: free what was
 * set up in the handle and release the handle's reference to the file.
 *
 * @param handle the handle being opened
 * @param created_kvs true if _fdb_open() created handle->kvs (then it's
 *                    freed as well; otherwise it belongs to the caller)
 */
static void _fdb_open_abort(fdb_kvs_handle* handle, bool created_kvs) {
    if (handle->bhandle) {
        handle->bhandle->reset();
    }
    handle->file->close(false, nullptr, &handle->log_callback);
    _fdb_free_handle_members(handle);
    if (created_kvs) {
        fdb_kvs_info_free(handle);
    }
}

fdb_status _fdb_open(fdb_kvs_handle* handle,
                     const char* filename,
                     FilenameMode filename_mode,
                     const fdb_config* config) {
    FileMgrConfig fconfig;
    KvsStat stat, empty_stat;
    bid_t trie_root_bid = BLK_NOT_FOUND;
    bid_t seq_root_bid = BLK_NOT_FOUND;
    bid_t stale_root_bid = BLK_NOT_FOUND;
    fdb_seqnum_t seqnum = 0;
    filemgr_header_revnum_t header_revnum = 0;
    filemgr_header_revnum_t latest_header_revnum = 0;
    fdb_seqtree_opt_t seqtree_opt = config->seqtree_opt;
    uint64_t ndocs = 0;
    uint64_t ndeletes = 0;
    uint64_t datasize = 0;
    uint64_t deltasize = 0;
    uint64_t last_wal_flush_hdr_bid = BLK_NOT_FOUND;
    uint64_t kv_info_offset = BLK_NOT_FOUND;
    uint64_t version;
    uint64_t header_flags = 0;
    uint8_t header_buf[FDB_BLOCKSIZE];
    char* compacted_filename = nullptr;
    char* prev_filename = nullptr;
    size_t header_len = 0;
    bool multi_kv_instances = config->multi_kv_instances;
    // set if handle->kvs is created by this function
    bool created_kvs = false;

    uint64_t nlivenodes = 0;
    bid_t hdr_bid = 0; // initialize to zero for in-memory snapshot
    char actual_filename[FDB_MAX_FILENAME_LEN];
    char virtual_filename[FDB_MAX_FILENAME_LEN];
    char* target_filename = nullptr;
    fdb_status status;

    if (filename == nullptr) {
        return FDB_RESULT_INVALID_ARGS;
    }
    if (strlen(filename) > (FDB_MAX_FILENAME_LEN - 8)) {
        // filename (including path) length is supported up to
        // (FDB_MAX_FILENAME_LEN - 8) bytes.
        return FDB_RESULT_TOO_LONG_FILENAME;
    }

    if (filename_mode == FilenameMode::Virtual &&
        !compactor_is_valid_mode(filename, (fdb_config*)config)) {
        return FDB_RESULT_INVALID_COMPACTION_MODE;
    }

    if (config->encryption_key.algorithm != FDB_ENCRYPTION_NONE) {
        // encryption is not supported
        return FDB_RESULT_CRYPTO_ERROR;
    }

    _fdb_init_file_config(config, &fconfig);

    if (filename_mode == FilenameMode::Virtual) {
        compactor_get_actual_filename(filename, actual_filename,
                                      config->compaction_mode, &handle->log_callback);
    } else {
        strcpy(actual_filename, filename);
    }

    if (config->compaction_mode == FDB_COMPACTION_MANUAL ||
        (config->compaction_mode == FDB_COMPACTION_AUTO &&
         filename_mode == FilenameMode::Virtual)) {
        // 1) manual compaction mode, OR
        // 2) auto compaction mode + 'filename' is virtual filename
        // -> copy 'filename'
        target_filename = (char *)filename;
    } else {
        // otherwise (auto compaction mode + 'filename' is actual filename)
        // -> copy 'virtual_filename'
        compactor_get_virtual_filename(filename, virtual_filename);
        target_filename = virtual_filename;
    }

    // If the user is requesting legacy CRC pass that down to filemgr
    if(config->flags & FDB_OPEN_WITH_LEGACY_CRC) {
        fconfig.options |= FILEMGR_CREATE_CRC32;
    }

    handle->fileops = get_filemgr_ops();
    auto opened = FileMgr::open((char*)actual_filename,
                                handle->fileops,
                                &fconfig,
                                &handle->log_callback);
    if (!opened) {
        return opened.error();
    }
    handle->file = *opened;

    if (config->compaction_mode == FDB_COMPACTION_MANUAL &&
        strcmp(filename, actual_filename)) {
        // It is in-place compacted file if
        // 1) compaction mode is manual, and
        // 2) actual filename is different to the filename given by user.
        // In this case, set the in-place compaction flag.
        handle->file->set_in_place_compaction(true);
    }
    if (handle->file->is_in_place_compaction_set()) {
        // This file was in-place compacted.
        // set 'handle->filename' to the original filename to trigger file renaming
        compactor_get_virtual_filename(filename, virtual_filename);
        target_filename = virtual_filename;
    }

    if (handle->filename) {
        handle->filename = (char *)realloc(handle->filename,
                                           strlen(target_filename)+1);
    } else {
        handle->filename = (char*)malloc(strlen(target_filename)+1);
    }
    strcpy(handle->filename, target_filename);

    // If cloning from a snapshot handle, fdb_snapshot_open would have already
    // set handle->last_hdr_bid to the block id of required header, so rewind..
    bid_t last_hdr_bid = handle->last_hdr_bid.load();
    if (handle->shandle && last_hdr_bid) {
        auto header = handle->file->fetch_header(
                last_hdr_bid, header_buf, &handle->log_callback);
        if (!header) {
            _fdb_open_abort(handle, created_kvs);
            return header.error();
        }
        header_len = header->len;
        seqnum = header->seqnum;
        latest_header_revnum = header->revnum;
        deltasize = header->deltasize;
        version = header->version;
    } else { // Normal open
        const auto header = handle->file->get_header(header_buf);
        header_len = header.len;
        last_hdr_bid = header.bid;
        seqnum = header.seqnum;
        latest_header_revnum = header.revnum;
        handle->last_hdr_bid.store(last_hdr_bid);
        version = handle->file->version;
    }

    // initialize the docio handle so kv headers may be read
    auto created_dhandle = DocioHandle::create(handle->file,
                                               config->compress_document_body,
                                               &handle->log_callback);
    if (!created_dhandle) {
        _fdb_open_abort(handle, created_kvs);
        return created_dhandle.error();
    }
    handle->dhandle = created_dhandle->release();

    // fetch previous superblock bitmap info if exists
    // (this should be done after 'handle->dhandle' is initialized)
    if (handle->file->sb) {
        status = sb_bmp_fetch_doc(handle);
        if (status != FDB_RESULT_SUCCESS) {
            _fdb_open_abort(handle, created_kvs);
            return status;
        }
    }


    if (header_len > 0) {
        fdb_fetch_header(version, header_buf, &trie_root_bid, &seq_root_bid,
                         &stale_root_bid, &ndocs, &ndeletes, &nlivenodes,
                         &datasize, &last_wal_flush_hdr_bid, &kv_info_offset,
                         &header_flags, &compacted_filename, &prev_filename);
        // use existing setting for seqtree_opt
        if (header_flags & FDB_FLAG_SEQTREE_USE) {
            seqtree_opt = FDB_SEQTREE_USE;
        } else {
            seqtree_opt = FDB_SEQTREE_NOT_USE;
        }
        // Retrieve seqnum for multi-kv mode
        if (handle->kvs && handle->kvs->id > 0) {
            if (kv_info_offset != BLK_NOT_FOUND) {
                if (!handle->file->get_kv_header()) {
                    auto kv_header = _fdb_kvs_header_create();
                    // KV header already exists but not loaded .. read & import
                    fdb_kvs_header_read(kv_header.get(),
                                        handle->dhandle,
                                        kv_info_offset,
                                        version,
                                        false);
                    if (handle->file->set_kv_header(kv_header.get(),
                                                    fdb_kvs_header_free)) {
                        kv_header.release();
                    }
                }
                seqnum = _fdb_kvs_get_seqnum(handle->file->kv_header,
                                             handle->kvs->id);
            } else { // no kv_info offset, ok to set seqnum to zero
                seqnum = 0;
            }
        }
        // other flags
        if (header_flags & FDB_FLAG_ROOT_INITIALIZED) {
            handle->fhandle->flags |= FHANDLE_ROOT_INITIALIZED;
        }
        if (header_flags & FDB_FLAG_ROOT_CUSTOM_CMP) {
            handle->fhandle->flags |= FHANDLE_ROOT_CUSTOM_CMP;
        }
        if (header_flags & FDB_FLAG_SUCCESSFULLY_COMPACTED) {
            handle->file->set_successfully_compacted();
        }
        // use existing setting for multi KV instance mode
        if (kv_info_offset == BLK_NOT_FOUND) {
            multi_kv_instances = false;
        } else {
            multi_kv_instances = true;
        }
    }

    handle->config = *config;
    handle->config.seqtree_opt = seqtree_opt;
    handle->config.multi_kv_instances = multi_kv_instances;

    if (handle->shandle && handle->max_seqnum == FDB_SNAPSHOT_INMEM) {
        // Either an in-memory snapshot or cloning from an existing snapshot..
        hdr_bid = 0; // This prevents _fdb_restore_wal() as incoming handle's
                     // *_open() should have already restored it
    } else { // Persisted snapshot or file rollback..

        // get the BID of the latest block
        // (it is OK if the block is not a DB header)
        bool dirty_data_exists = false;
        Superblock* sb = handle->file->sb;

        if (sb_bmp_exists(sb)) {
            dirty_data_exists = false;
            bid_t sb_last_hdr_bid = sb->last_hdr_bid.load();
            if (sb_last_hdr_bid != BLK_NOT_FOUND) {
                // add 1 since we subtract 1 from 'hdr_bid' below soon
                hdr_bid = sb_last_hdr_bid + 1;
                if (sb->cur_alloc_bid.load() != hdr_bid) {
                    // seq number has been increased since the last commit
                    seqnum = fdb_kvs_get_committed_seqnum(handle);
                }
            } else {
                hdr_bid = BLK_NOT_FOUND;
            }
        } else {
            hdr_bid = handle->file->get_pos() / FDB_BLOCKSIZE;
            dirty_data_exists = (hdr_bid > handle->last_hdr_bid.load());
        }

        if (hdr_bid == BLK_NOT_FOUND ||
            (sb && hdr_bid <= sb->config->num_sb)) {
            hdr_bid = 0;
        } else if (hdr_bid > 0) {
            --hdr_bid;
        }

        if (handle->max_seqnum) {
            KvsStat stat_ori;
            // backup original stats
            if (handle->kvs) {
                kvs_stat_get(handle->file, handle->kvs->id, &stat_ori);
            } else {
                kvs_stat_get(handle->file, 0, &stat_ori);
            }

            if (dirty_data_exists){
                // uncommitted data exists beyond the last DB header
                // get the last committed seq number
                fdb_seqnum_t seq_commit;
                seq_commit = fdb_kvs_get_committed_seqnum(handle);
                if (seq_commit == 0 || seq_commit < handle->max_seqnum) {
                    // In case, snapshot_open is attempted with latest uncommitted
                    // sequence number
                    header_len = 0;
                } else if (seq_commit == handle->max_seqnum) {
                    // snapshot/rollback on the latest commit header
                    seqnum = seq_commit; // skip file reverse scan
                }
                hdr_bid = handle->file->get_header_bid();
            }
            // Reverse scan the file to locate the DB header with seqnum marker
            header_revnum = latest_header_revnum;
            while (header_len && seqnum != handle->max_seqnum) {
                auto prev = handle->file->fetch_prev_header(
                        hdr_bid, header_buf, &handle->log_callback);
                if (!prev) {
                    // header doesn't exist
                    hdr_bid = BLK_NOT_FOUND;
                    header_len = 0;
                    continue;
                }
                hdr_bid = prev->bid;
                header_len = prev->len;
                seqnum = prev->seqnum;
                header_revnum = prev->revnum;
                version = prev->version;
                fdb_fetch_header(version,
                                 header_buf,
                                 &trie_root_bid,
                                 &seq_root_bid,
                                 &stale_root_bid,
                                 &ndocs,
                                 &ndeletes,
                                 &nlivenodes,
                                 &datasize,
                                 &last_wal_flush_hdr_bid,
                                 &kv_info_offset,
                                 &header_flags,
                                 &compacted_filename,
                                 nullptr);
                handle->last_hdr_bid.store(hdr_bid);

                if (!handle->kvs || handle->kvs->id == 0) {
                    // single KVS mode OR default KVS
                    if (!handle->shandle) {
                        // rollback
                        KvsStat stat_dst;
                        kvs_stat_get(handle->file, 0, &stat_dst);
                        stat_dst.ndocs = ndocs;
                        stat_dst.ndeletes = ndeletes;
                        stat_dst.datasize = datasize;
                        stat_dst.nlivenodes = nlivenodes;
                        stat_dst.deltasize = deltasize;
                        kvs_stat_set(handle->file, 0, stat_dst);
                    }
                    continue;
                }

                auto kv_header = _fdb_kvs_header_create();
                DocioObject doc;

                memset(&doc, 0, sizeof(DocioObject));
                auto doc_res =
                        handle->dhandle->read_doc(kv_info_offset, &doc, true);

                if (!doc_res || *doc_res == 0) {
                    header_len = 0; // fail
                } else {
                    _fdb_kvs_header_import(
                            kv_header.get(),
                            {static_cast<const uint8_t*>(doc.body),
                             doc.length.bodylen},
                            version,
                            false);
                    // get local sequence number for the KV instance
                    seqnum = _fdb_kvs_get_seqnum(kv_header.get(),
                                                 handle->kvs->id);
                    if (!handle->shandle) {
                        // rollback: replace kv_header stats
                        // read from the current header's kv_header
                        KvsStat stat_src, stat_dst;
                        kvs_stat_get_kv_header(
                                kv_header.get(), handle->kvs->id, &stat_src);
                        kvs_stat_get(handle->file, handle->kvs->id, &stat_dst);
                        // update ndocs, datasize, nlivenodes
                        // into the current file's kv_header
                        // Note: stats related to WAL should not be updated
                        //       at this time. They will be adjusted through
                        //       discard & restore routines below.
                        stat_dst.ndocs = stat_src.ndocs;
                        stat_dst.datasize = stat_src.datasize;
                        stat_dst.nlivenodes = stat_src.nlivenodes;
                        kvs_stat_set(handle->file, handle->kvs->id, stat_dst);
                    }
                    free_docio_object(&doc, 1, 1, 1);
                }
            }

            if (header_len && // header exists
                config->block_reusing_threshold > 0 && // block reuse is enabled
                config->block_reusing_threshold < 100 &&
                header_revnum < sb_get_min_live_revnum(handle->file)) {
                // cannot perform rollback/snapshot beyond the last live header
                header_len = 0;
            }

            if (!header_len) { // Marker MUST match that of DB commit!
                // rollback original stats
                if (handle->kvs) {
                    kvs_stat_get(handle->file, handle->kvs->id, &stat_ori);
                } else {
                    kvs_stat_get(handle->file, 0, &stat_ori);
                }

                free(prev_filename);
                _fdb_open_abort(handle, created_kvs);
                return FDB_RESULT_NO_DB_INSTANCE;
            }

            if (!handle->shandle) { // Rollback mode, destroy file WAL..
                if (handle->config.multi_kv_instances) {
                    // multi KV instance mode
                    // clear only WAL items belonging to the instance
                    handle->file->wal->close_kv_ins(
                            (handle->kvs) ? (handle->kvs->id) : (0),
                            &handle->log_callback);
                } else {
                    handle->file->wal->shutdown(&handle->log_callback);
                }
            }
        } else { // snapshot to sequence number 0 requested..
            if (handle->shandle) { // fdb_snapshot_open API call
                if (seqnum) {
                    // Database currently has a non-zero seq number,
                    // but the snapshot was requested with a seq number zero.
                    free(prev_filename);
                    _fdb_open_abort(handle, created_kvs);
                    return FDB_RESULT_NO_DB_INSTANCE;
                }
            } // end of zero max_seqnum but non-rollback check
        } // end of zero max_seqnum check
    } // end of durable snapshot locating

    handle->btreeblkops = btreeblk_get_ops();
    handle->dirty_updates = false;

    if (handle->config.compaction_buf_maxsize == 0) {
        handle->config.compaction_buf_maxsize = FDB_COMP_BUF_MINSIZE;
    }

    handle->bhandle = BTreeBlkHandle::create(handle->file,
                                             handle->file->blocksize,
                                             &handle->log_callback)
                              .release();

    handle->cur_header_revnum = latest_header_revnum;
    if (header_revnum) {
        if (handle->file->is_rollback_on()) {
            // rollback mode
            // set rollback header revnum
            handle->rollback_revnum = header_revnum;
        } else {
            // snapshot mode (only for snapshot)
            handle->cur_header_revnum = header_revnum;
        }
    }
    handle->last_wal_flush_hdr_bid = last_wal_flush_hdr_bid;

    memset(&empty_stat, 0x0, sizeof(empty_stat));
    kvs_stat_get(handle->file, 0, &stat);
    if (!memcmp(&stat, &empty_stat, sizeof(stat))) { // first open
        // sync (default) KVS stat with DB header
        stat.nlivenodes = nlivenodes;
        stat.ndocs = ndocs;
        stat.datasize = datasize;
        kvs_stat_set(handle->file, 0, stat);
    }

    handle->kv_info_offset = kv_info_offset;
    if (handle->config.multi_kv_instances && !handle->shandle) {
        // multi KV instance mode
        handle->file->lock_writer();
        if (kv_info_offset == BLK_NOT_FOUND) {
            // there is no KV header .. create & initialize
            fdb_kvs_header_create(handle->file);
            // TODO: If another handle is opened before the first header is appended,
            // an unnecessary KV info doc is appended. We need to address it.
            kv_info_offset = fdb_kvs_header_append(handle);
        } else if (handle->file->kv_header == nullptr) {
            // KV header already exists but not loaded .. read & import
            fdb_kvs_header_create(handle->file);
            fdb_kvs_header_read(handle->file->kv_header, handle->dhandle,
                                kv_info_offset, version, false);
        }
        handle->file->unlock_writer();

        // validation check for key order of all KV stores
        if (handle == handle->fhandle->root) {
            fdb_status fs = fdb_kvs_cmp_check(handle);
            if (fs != FDB_RESULT_SUCCESS) { // cmp function mismatch
                free(prev_filename);
                _fdb_open_abort(handle, created_kvs);
                return fs;
            }
        }
    }
    handle->kv_info_offset = kv_info_offset;

    if (handle->kv_info_offset != BLK_NOT_FOUND && handle->kvs == nullptr) {
        // multi KV instance mode .. turn on config flag
        handle->config.multi_kv_instances = true;
        // only super handle can be opened using fdb_open(...)
        fdb_kvs_info_create(nullptr, handle, handle->file, nullptr);
        created_kvs = true;
    }

    if (handle->shandle) { // Populate snapshot stats..
        if (kv_info_offset == BLK_NOT_FOUND) { // Single KV mode
            memset(&handle->shandle->stat, 0x0,
                    sizeof(handle->shandle->stat));
            handle->shandle->stat.ndocs = ndocs;
            handle->shandle->stat.datasize = datasize;
            handle->shandle->stat.nlivenodes = nlivenodes;
        } else { // Multi KV instance mode, populate specific kv stats
            memset(&handle->shandle->stat, 0x0,
                    sizeof(handle->shandle->stat));
            kvs_stat_get(handle->file, handle->kvs->id, &handle->shandle->stat);
            // Since wal is restored below, we have to reset
            // wal stats to zero.
            handle->shandle->stat.wal_ndeletes = 0;
            handle->shandle->stat.wal_ndocs = 0;
        }
    }

    // initialize pointer to the global operational stats of this KV store
    handle->op_stats = handle->file->get_ops_stats(handle->kvs);
    if (!handle->op_stats) {
        fdb_log(&handle->log_callback,
                FDB_RESULT_OPEN_FAIL,
                "Database open fails due to the error in retrieving the global "
                "operational stats of KV store in a database file '{}'\n",
                handle->file->filename.c_str());
        free(prev_filename);
        _fdb_open_abort(handle, created_kvs);
        return FDB_RESULT_OPEN_FAIL;
    }

    handle->trie = new HBTrie();
    handle->trie->init(config->chunksize,
                       OFFSET_SIZE,
                       handle->file->blocksize,
                       trie_root_bid,
                       handle->bhandle,
                       handle->btreeblkops,
                       (void*)handle->dhandle,
                       _fdb_readkey_wrap);
    // set aux for cmp wrapping function
    handle->trie->set_leaf_height_limit(0xff);
    handle->trie->set_leaf_cmp(_fdb_custom_cmp_wrap);

    if (handle->kvs) {
        handle->trie->set_map_function(fdb_kvs_find_cmp_chunk);
    }

    handle->seqnum = seqnum;
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->config.multi_kv_instances) {
            // multi KV instance mode .. HB+trie
            handle->seqtrie = new HBTrie();
            handle->seqtrie->init(sizeof(fdb_kvs_id_t),
                                  OFFSET_SIZE,
                                  handle->file->blocksize,
                                  seq_root_bid,
                                  handle->bhandle,
                                  handle->btreeblkops,
                                  (void*)handle->dhandle,
                                  _fdb_readseq_wrap);

        } else {
            // single KV instance mode .. normal B+tree
            BTreeKVOps* seq_kv_ops = (BTreeKVOps*)malloc(sizeof(BTreeKVOps));
            seq_kv_ops = btree_kv_get_kb64_vb64(seq_kv_ops);
            seq_kv_ops->cmp = _cmp_uint64_t_endian_safe;

            handle->seqtree = (BTree*)malloc(sizeof(BTree));
            if (seq_root_bid == BLK_NOT_FOUND) {
                handle->seqtree->init(handle->bhandle,
                                      handle->btreeblkops,
                                      seq_kv_ops,
                                      handle->config.blocksize,
                                      sizeof(fdb_seqnum_t),
                                      OFFSET_SIZE,
                                      0x0,
                                      nullptr);
            }else{
                if (handle->seqtree->init_from_bid(handle->bhandle,
                                                   handle->btreeblkops,
                                                   seq_kv_ops,
                                                   handle->config.blocksize,
                                                   seq_root_bid) !=
                    BTreeResult::BTREE_RESULT_SUCCESS) {
                    _fdb_invalidate_dbheader(handle);
                    free(prev_filename);
                    _fdb_open_abort(handle, created_kvs);
                    return FDB_RECOVERABLE_ERR;
                }
            }
        }
    }else{
        handle->seqtree = nullptr;
    }

    // Stale-block tree (supported since MAGIC_002)
    // this tree is independent to multi/single KVS mode option
    if (ver_staletree_support(handle->file->version)) {
        // normal B+tree
        BTreeKVOps* stale_kv_ops = (BTreeKVOps*)calloc(1, sizeof(BTreeKVOps));
        stale_kv_ops = btree_kv_get_kb64_vb64(stale_kv_ops);
        stale_kv_ops->cmp = _cmp_uint64_t_endian_safe;

        handle->staletree = (BTree*)calloc(1, sizeof(BTree));
        if (stale_root_bid == BLK_NOT_FOUND) {
            handle->staletree->init(handle->bhandle,
                                    handle->btreeblkops,
                                    stale_kv_ops,
                                    handle->config.blocksize,
                                    sizeof(filemgr_header_revnum_t),
                                    OFFSET_SIZE,
                                    0x0,
                                    nullptr);
         }else{
             if (handle->staletree->init_from_bid(handle->bhandle,
                                                  handle->btreeblkops,
                                                  stale_kv_ops,
                                                  handle->config.blocksize,
                                                  stale_root_bid) !=
                 BTreeResult::BTREE_RESULT_SUCCESS) {
                 _fdb_invalidate_dbheader(handle);
                 free(prev_filename);
                 _fdb_open_abort(handle, created_kvs);
                 return FDB_RECOVERABLE_ERR;
             }
            // prefetch stale info into memory
            fdb_load_inmem_stale_info(handle);
         }
    } else {
        handle->staletree = nullptr;
    }

    if (handle->config.multi_kv_instances && handle->max_seqnum) {
        // restore only docs belonging to the KV instance
        // handle->kvs should not be NULL
        _fdb_restore_wal(handle,
                         fdb_restore_mode_t::FDB_RESTORE_KV_INS,
                         hdr_bid,
                         (handle->kvs) ? (handle->kvs->id) : (0));
    } else {
        // normal restore
        _fdb_restore_wal(
                handle, fdb_restore_mode_t::FDB_RESTORE_NORMAL, hdr_bid, 0);
    }

    // Recover an interrupted compaction only when opening the latest state
    // of the file: a rollback (or snapshot) may open an older header which
    // still names the file of a compaction which was aborted since.
    if (compacted_filename && !handle->max_seqnum &&
        handle->file->get_file_status() == file_status_t::FILE_NORMAL &&
        !(config->flags & FDB_OPEN_FLAG_RDONLY)) { // do not recover read-only
        status = _fdb_recover_compaction(handle, compacted_filename);
        if (status == FDB_RESULT_FAIL_BY_COMPACTION) {
            // recovery would have unlinked the previous file
            free(prev_filename);
            prev_filename = nullptr;
        }
        // Either
        // 1. recovered the newly compacted file and deleted the old file or
        // 2. recovery failed and are going to stick to the old file or
        // In both cases, the old_filename and new_filename are not needed.
        if (handle->file) {
            handle->file->clear_file_linkage();
        }
    }

    if (prev_filename) {
        if (!handle->shandle &&
            strcmp(prev_filename, handle->file->filename.c_str())) {
            // record the old filename into the file handle of current file
            // and REMOVE old file on the first open
            // WARNING: snapshots must have been opened before this call
            if (handle->file->update_file_linkage(prev_filename, nullptr)) {
                // Open the old file with read-only mode.
                // (Temporarily disable log callback at this time since
                //  the old file might be already removed.)
                ErrLogCallback dummy_cb;
                dummy_cb.callback = fdb_dummy_log_callback;
                dummy_cb.ctx_data = nullptr;
                fconfig.options = FILEMGR_READONLY;
                auto old_file = FileMgr::open(
                        prev_filename, handle->fileops, &fconfig, &dummy_cb);
                if (old_file) {
                    (*old_file)->remove_pending(handle->file,
                                                &handle->log_callback);
                    (*old_file)->close(
                            0, handle->filename, &handle->log_callback);
                }
            }
        }
        // we allocated a memory region for file->old_filename and
        // prev_filename would be copied to there,
        // so it is OK to free it here whatever the result is.
        free(prev_filename);
    }

    status = handle->bhandle->end();
    if (status != FDB_RESULT_SUCCESS) {
        // When fdb_kvs_open() is being issued in parallel with fdb_open()
        // it is possible that this call (fdb_open()) hits a write failure
        // because the btreeblock to be written was already made immutable
        // by the commit from the fdb_kvs_open(). Simpy ignore this error case.
        if (status == FDB_RESULT_WRITE_FAIL) {
            if (handle->file->get_header_revnum() == latest_header_revnum) {
                _fdb_open_abort(handle, created_kvs);
                return status;
            }
            status = FDB_RESULT_SUCCESS;
        } else {
            _fdb_open_abort(handle, created_kvs);
            return status;
        }
    }

    // do not register read-only handles
    if (!(config->flags & FDB_OPEN_FLAG_RDONLY)) {
        if (config->compaction_mode == FDB_COMPACTION_AUTO) {
            status = Compactor::instance().register_file(
                    handle->file, (fdb_config*)config, &handle->log_callback);
        }
    }

    return status;
}

static fdb_status fdb_set_log_callback_impl(fdb_kvs_handle* handle,
                                            fdb_log_callback log_callback,
                                            void* ctx_data) {
    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    handle->log_callback.callback = log_callback;
    handle->log_callback.ctx_data = ctx_data;
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_set_log_callback(fdb_kvs_handle* handle,
                                fdb_log_callback log_callback,
                                void* ctx_data) {
    return fdb_catch_exceptions([&]() {
        return fdb_set_log_callback_impl(handle, log_callback, ctx_data);
    });
}

static void fdb_set_fatal_error_callback_impl(
        fdb_fatal_error_callback err_callback) {
    fatal_error_callback = err_callback;
}

LIBFDB_API
void fdb_set_fatal_error_callback(fdb_fatal_error_callback err_callback) {
    fdb_catch_exceptions_void(
            [&]() { fdb_set_fatal_error_callback_impl(err_callback); });
}

static fdb_status fdb_doc_create_impl(fdb_doc** doc,
                                      const void* key,
                                      size_t keylen,
                                      const void* meta,
                                      size_t metalen,
                                      const void* body,
                                      size_t bodylen) {
    if (doc == nullptr || keylen > FDB_MAX_KEYLEN ||
        metalen > FDB_MAX_METALEN || bodylen > FDB_MAX_BODYLEN) {
        return FDB_RESULT_INVALID_ARGS;
    }

    *doc = (fdb_doc*)calloc(1, sizeof(fdb_doc));
    if (*doc == nullptr) { // LCOV_EXCL_START
        return FDB_RESULT_ALLOC_FAIL;
    } // LCOV_EXCL_STOP

    (*doc)->seqnum = SEQNUM_NOT_USED;

    if (key && keylen > 0) {
        (*doc)->key = (void *)malloc(keylen);
        if ((*doc)->key == nullptr) { // LCOV_EXCL_START
            return FDB_RESULT_ALLOC_FAIL;
        } // LCOV_EXCL_STOP
        memcpy((*doc)->key, key, keylen);
        (*doc)->keylen = keylen;
    } else {
        (*doc)->key = nullptr;
        (*doc)->keylen = 0;
    }

    if (meta && metalen > 0) {
        (*doc)->meta = (void *)malloc(metalen);
        if ((*doc)->meta == nullptr) { // LCOV_EXCL_START
            return FDB_RESULT_ALLOC_FAIL;
        } // LCOV_EXCL_STOP
        memcpy((*doc)->meta, meta, metalen);
        (*doc)->metalen = metalen;
    } else {
        (*doc)->meta = nullptr;
        (*doc)->metalen = 0;
    }

    if (body && bodylen > 0) {
        (*doc)->body = (void *)malloc(bodylen);
        if ((*doc)->body == nullptr) { // LCOV_EXCL_START
            return FDB_RESULT_ALLOC_FAIL;
        } // LCOV_EXCL_STOP
        memcpy((*doc)->body, body, bodylen);
        (*doc)->bodylen = bodylen;
    } else {
        (*doc)->body = nullptr;
        (*doc)->bodylen = 0;
    }

    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_doc_create(fdb_doc** doc,
                          const void* key,
                          size_t keylen,
                          const void* meta,
                          size_t metalen,
                          const void* body,
                          size_t bodylen) {
    return fdb_catch_exceptions([&]() {
        return fdb_doc_create_impl(
                doc, key, keylen, meta, metalen, body, bodylen);
    });
}

static fdb_status fdb_doc_update_impl(fdb_doc** doc,
                                      const void* meta,
                                      size_t metalen,
                                      const void* body,
                                      size_t bodylen) {
    if (doc == nullptr || metalen > FDB_MAX_METALEN ||
        bodylen > FDB_MAX_BODYLEN) {
        return FDB_RESULT_INVALID_ARGS;
    }
    if (*doc == nullptr) {
        return FDB_RESULT_INVALID_ARGS;
    }

    if (meta && metalen > 0) {
        // free previous metadata
        free((*doc)->meta);
        // allocate new metadata
        (*doc)->meta = (void *)malloc(metalen);
        if ((*doc)->meta == nullptr) { // LCOV_EXCL_START
            return FDB_RESULT_ALLOC_FAIL;
        } // LCOV_EXCL_STOP
        memcpy((*doc)->meta, meta, metalen);
        (*doc)->metalen = metalen;
    }

    if (body && bodylen > 0) {
        // free previous body
        free((*doc)->body);
        // allocate new body
        (*doc)->body = (void *)malloc(bodylen);
        if ((*doc)->body == nullptr) { // LCOV_EXCL_START
            return FDB_RESULT_ALLOC_FAIL;
        } // LCOV_EXCL_STOP
        memcpy((*doc)->body, body, bodylen);
        (*doc)->bodylen = bodylen;
    }

    (*doc)->seqnum = SEQNUM_NOT_USED;
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_doc_update(fdb_doc** doc,
                          const void* meta,
                          size_t metalen,
                          const void* body,
                          size_t bodylen) {
    return fdb_catch_exceptions([&]() {
        return fdb_doc_update_impl(doc, meta, metalen, body, bodylen);
    });
}

static void fdb_doc_set_seqnum_impl(fdb_doc* doc, const fdb_seqnum_t seqnum) {
    if (doc) {
        doc->seqnum = seqnum;
        if (seqnum != SEQNUM_NOT_USED) {
            doc->flags |= FDB_CUSTOM_SEQNUM; // fdb_set will now use above seqnum
        } else { // reset custom seqnum flag, fdb_set will now generate new seqnum
            doc->flags &= ~FDB_CUSTOM_SEQNUM;
        }
    }
}

LIBFDB_API
void fdb_doc_set_seqnum(fdb_doc* doc, const fdb_seqnum_t seqnum) {
    fdb_catch_exceptions_void([&]() { fdb_doc_set_seqnum_impl(doc, seqnum); });
}

// doc MUST BE allocated by malloc
static fdb_status fdb_doc_free_impl(fdb_doc* doc) {
    if (doc) {
        free(doc->key);
        free(doc->meta);
        free(doc->body);
        free(doc);
    }
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_doc_free(fdb_doc* doc) {
    return fdb_catch_exceptions([&]() { return fdb_doc_free_impl(doc); });
}

inline fdb_status _fdb_wal_get_old_offset(fdb_kvs_handle* handle,
                                          WalItem* item,
                                          uint64_t* ret_old_offset) {
    uint64_t old_offset = 0;

    if (item->action == WAL_ACT_REMOVE) {
        // For immediate remove, old_offset value is critical
        // so that we should get an exact value.
        if (handle->trie->find(item->header->key,
                               item->header->keylen,
                               (void*)&old_offset) ==
            HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            _fdb_invalidate_dbheader(handle);
            return FDB_RECOVERABLE_ERR;
        }
    } else {
        if (handle->trie->find_offset(item->header->key,
                                      item->header->keylen,
                                      (void*)&old_offset) ==
            HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            _fdb_invalidate_dbheader(handle);
            return FDB_RECOVERABLE_ERR;
        }
    }
    handle->bhandle->end();
    *ret_old_offset = _endian_decode(old_offset);

    return FDB_RESULT_SUCCESS;
}

// A stale sequence number entry that can be purged from the sequence tree
// during the WAL flush.
struct WalStaleSeqEntry {
    fdb_kvs_id_t kv_id;
    fdb_seqnum_t seqnum;
    AvlNode avl_entry;
};

// Delta changes in KV store stats during the WAL flush
struct WalKvsDeltaStat {
    fdb_kvs_id_t kv_id;
    int64_t nlivenodes;
    int64_t ndocs;
    int64_t ndeletes;
    int64_t datasize;
    int64_t deltasize;
    AvlNode avl_entry;
};

inline int _fdb_seq_entry_cmp(AvlNode* a, AvlNode* b, void* aux) {
    (void) aux;
    WalStaleSeqEntry* entry1 = _get_entry(a, WalStaleSeqEntry, avl_entry);
    WalStaleSeqEntry* entry2 = _get_entry(b, WalStaleSeqEntry, avl_entry);
    if (entry1->kv_id < entry2->kv_id) {
        return -1;
    }
    if (entry1->kv_id > entry2->kv_id) {
        return 1;
    }
    return _CMP_U64(entry1->seqnum, entry2->seqnum);
}

// Compare function to sort KVS delta stat entries in the AVL tree during WAL flush
inline int _kvs_delta_stat_cmp(AvlNode* a, AvlNode* b, void* aux) {
    (void) aux;
    WalKvsDeltaStat* stat1 = _get_entry(a, WalKvsDeltaStat, avl_entry);
    WalKvsDeltaStat* stat2 = _get_entry(b, WalKvsDeltaStat, avl_entry);
    if (stat1->kv_id < stat2->kv_id) {
        return -1;
    }
    if (stat1->kv_id > stat2->kv_id) {
        return 1;
    }
    return 0;
}

inline fdb_status _fdb_wal_flush_seq_purge(fdb_kvs_handle* handle,
                                           AvlTree* stale_seqnum_list,
                                           AvlTree* kvs_delta_stats) {
    fdb_seqnum_t _seqnum;
    int64_t nlivenodes;
    int64_t ndeltanodes;
    int64_t delta;
    uint8_t kvid_seqnum[sizeof(fdb_kvs_id_t) + sizeof(fdb_seqnum_t)];
    WalStaleSeqEntry* seq_entry;
    WalKvsDeltaStat* delta_stat;
    WalKvsDeltaStat kvs_delta_query;

    AvlNode* node = avl_first(stale_seqnum_list);
    while (node) {
        seq_entry = _get_entry(node, WalStaleSeqEntry, avl_entry);
        node = avl_next(node);
        nlivenodes = handle->bhandle->nlivenodes;
        ndeltanodes = handle->bhandle->ndeltanodes;
        _seqnum = _endian_encode(seq_entry->seqnum);
        if (handle->kvs) {
            // multi KV instance mode .. HB+trie
            kvid2buf(sizeof(fdb_kvs_id_t), seq_entry->kv_id, kvid_seqnum);
            memcpy(kvid_seqnum + sizeof(fdb_kvs_id_t), &_seqnum, sizeof(fdb_seqnum_t));
            if (handle->seqtrie->remove(
                        (void*)kvid_seqnum,
                        sizeof(fdb_kvs_id_t) + sizeof(fdb_seqnum_t)) ==
                HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
        } else {
            handle->seqtree->remove((void*)&_seqnum);
        }
        handle->bhandle->end();

        kvs_delta_query.kv_id = seq_entry->kv_id;
        AvlNode* delta_stat_node = avl_search(kvs_delta_stats,
                                              &kvs_delta_query.avl_entry,
                                              _kvs_delta_stat_cmp);
        if (delta_stat_node) {
            delta_stat =
                    _get_entry(delta_stat_node, WalKvsDeltaStat, avl_entry);
            delta = handle->bhandle->nlivenodes - nlivenodes;
            delta_stat->nlivenodes += delta;
            delta = handle->bhandle->ndeltanodes - ndeltanodes;
            delta *= handle->config.blocksize;
            delta_stat->deltasize += delta;
        }
        avl_remove(stale_seqnum_list, &seq_entry->avl_entry);
        free(seq_entry);
    }
    return FDB_RESULT_SUCCESS;
}

inline void _fdb_wal_flush_kvs_delta_stats(FileMgr* file,
                                           AvlTree* kvs_delta_stats) {
    AvlNode* node;
    WalKvsDeltaStat* delta_stat;
    node = avl_first(kvs_delta_stats);
    while (node) {
        delta_stat = _get_entry(node, WalKvsDeltaStat, avl_entry);
        node = avl_next(node);
        kvs_stat_update_attr(file,
                             delta_stat->kv_id,
                             KvsStatAttr::DataSize,
                             delta_stat->datasize);
        kvs_stat_update_attr(file,
                             delta_stat->kv_id,
                             KvsStatAttr::NumDocs,
                             delta_stat->ndocs);
        kvs_stat_update_attr(file,
                             delta_stat->kv_id,
                             KvsStatAttr::NumDeletes,
                             delta_stat->ndeletes);
        kvs_stat_update_attr(file,
                             delta_stat->kv_id,
                             KvsStatAttr::NumLiveNodes,
                             delta_stat->nlivenodes);
        kvs_stat_update_attr(file,
                             delta_stat->kv_id,
                             KvsStatAttr::DeltaSize,
                             delta_stat->deltasize);
        avl_remove(kvs_delta_stats, &delta_stat->avl_entry);
        free(delta_stat);
    }
}

inline fdb_status _fdb_wal_flush_func(fdb_kvs_handle* handle,
                                      WalItem* item,
                                      AvlTree* stale_seqnum_list,
                                      AvlTree* kvs_delta_stats) {
    HBTrieResult hr;
    fdb_seqnum_t _seqnum;
    fdb_kvs_id_t kv_id = 0;
    fdb_status fs = FDB_RESULT_SUCCESS;
    int size_id, size_seq;
    std::array<uint8_t, sizeof(fdb_kvs_id_t) + sizeof(fdb_seqnum_t)>
            kvid_seqnum_storage;
    uint8_t* kvid_seqnum = kvid_seqnum_storage.data();
    uint64_t old_offset;
    int64_t _offset;
    int64_t delta;
    DocioObject _doc;
    FileMgr* file = handle->dhandle->get_file();

    if (handle->kvs) {
        buf2kvid(handle->config.chunksize, item->header->key, &kv_id);
    } else {
        kv_id = 0;
    }

    WalKvsDeltaStat* kvs_delta_stat;
    WalKvsDeltaStat kvs_delta_query;
    kvs_delta_query.kv_id = kv_id;
    AvlNode* delta_stat_node = avl_search(
            kvs_delta_stats, &kvs_delta_query.avl_entry, _kvs_delta_stat_cmp);
    if (delta_stat_node) {
        kvs_delta_stat =
                _get_entry(delta_stat_node, WalKvsDeltaStat, avl_entry);
    } else {
        kvs_delta_stat = (WalKvsDeltaStat*)calloc(1, sizeof(WalKvsDeltaStat));
        kvs_delta_stat->kv_id = kv_id;
        avl_insert(kvs_delta_stats, &kvs_delta_stat->avl_entry,
                   _kvs_delta_stat_cmp);
    }

    int64_t nlivenodes = handle->bhandle->nlivenodes;
    int64_t ndeltanodes = handle->bhandle->ndeltanodes;

    if (item->action == WAL_ACT_INSERT ||
        item->action == WAL_ACT_LOGICAL_REMOVE) {
        _offset = _endian_encode(item->offset);

        if (handle->trie->insert(item->header->key,
                                 item->header->keylen,
                                 (void*)&_offset,
                                 (void*)&old_offset) ==
            HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            _fdb_invalidate_dbheader(handle);
            return FDB_RECOVERABLE_ERR;
        }

        fs = handle->bhandle->end();
        if (fs != FDB_RESULT_SUCCESS) {
            return fs;
        }
        old_offset = _endian_decode(old_offset);

        if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
            _seqnum = _endian_encode(item->seqnum);
            if (handle->kvs) {
                // multi KV instance mode .. HB+trie
                uint64_t old_offset_local;

                size_id = sizeof(fdb_kvs_id_t);
                size_seq = sizeof(fdb_seqnum_t);
                kvid2buf(size_id, kv_id, kvid_seqnum);
                memcpy(kvid_seqnum + size_id, &_seqnum, size_seq);
                handle->seqtrie->insert(kvid_seqnum,
                                        size_id + size_seq,
                                        (void*)&_offset,
                                        (void*)&old_offset_local);
            } else {
                handle->seqtree->insert((void*)&_seqnum, (void*)&_offset);
            }
            fs = handle->bhandle->end();
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }
        }

        delta = handle->bhandle->nlivenodes - nlivenodes;
        kvs_delta_stat->nlivenodes += delta;
        delta = handle->bhandle->ndeltanodes - ndeltanodes;
        delta *= handle->config.blocksize;
        kvs_delta_stat->deltasize += delta;

        if (old_offset == BLK_NOT_FOUND) {
            if (item->action == WAL_ACT_INSERT) {
                ++kvs_delta_stat->ndocs;
            } else { // inserted a logical deleted doc into main index
                ++kvs_delta_stat->ndeletes;
            }
            kvs_delta_stat->datasize += item->doc_size;
            kvs_delta_stat->deltasize += item->doc_size;
        } else { // update or logical delete
            // This block is already cached when we call HBTRIE_INSERT.
            // No additional block access.
            char dummy_key[FDB_MAX_KEYLEN];
            _doc.meta = _doc.body = nullptr;
            _doc.key = &dummy_key;
            auto meta_res =
                    handle->dhandle->read_doc_key_meta(old_offset, &_doc, true);
            if (!meta_res) {
                return meta_res.error();
            }
            if (*meta_res == 0) {
                // Note that this is not an error as old_offset is pointing to
                // the zero-filled region in a document block.
                return FDB_RESULT_KEY_NOT_FOUND;
            }
            free(_doc.meta);
            file->mark_stale(old_offset, _fdb_get_docsize(_doc.length));

            if (!(_doc.length.flag & DOCIO_DELETED)) {//prev doc was not deleted
                if (item->action == WAL_ACT_LOGICAL_REMOVE) { // now deleted
                    --kvs_delta_stat->ndocs;
                    ++kvs_delta_stat->ndeletes;
                } // else no change (prev doc was insert, now just an update)
            } else { // prev doc in main index was a logically deleted doc
                if (item->action == WAL_ACT_INSERT) { // now undeleted
                    ++kvs_delta_stat->ndocs;
                    --kvs_delta_stat->ndeletes;
                } // else no change (prev doc was deleted, now re-deleted)
            }

            delta = (int)item->doc_size - (int)_fdb_get_docsize(_doc.length);
            kvs_delta_stat->datasize += delta;
            bid_t last_hdr_bid = handle->last_hdr_bid.load();
            if (last_hdr_bid * handle->config.blocksize < old_offset) {
                kvs_delta_stat->deltasize += delta;
            } else {
                kvs_delta_stat->deltasize += (int)item->doc_size;
            }

            // Avoid duplicates (remove previous sequence number)
            if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
                WalStaleSeqEntry* entry =
                        (WalStaleSeqEntry*)calloc(1, sizeof(WalStaleSeqEntry));
                entry->kv_id = kv_id;
                entry->seqnum = _doc.seqnum;
                avl_insert(stale_seqnum_list, &entry->avl_entry,
                           _fdb_seq_entry_cmp);
            }
        }
    } else {
        // Immediate remove
        old_offset = item->old_offset;
        hr = handle->trie->remove(item->header->key, item->header->keylen);
        if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            _fdb_invalidate_dbheader(handle);
            return FDB_RECOVERABLE_ERR;
        }
        fs = handle->bhandle->end();
        if (fs != FDB_RESULT_SUCCESS) {
            return fs;
        }

        if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            // This block is already cached when we call _fdb_wal_get_old_offset
            // No additional block access should be done.
            char dummy_key[FDB_MAX_KEYLEN];
            _doc.meta = _doc.body = nullptr;
            _doc.key = &dummy_key;
            auto meta_res =
                    handle->dhandle->read_doc_key_meta(old_offset, &_doc, true);
            if (!meta_res) {
                return meta_res.error();
            }
            if (*meta_res == 0) {
                return FDB_RESULT_KEY_NOT_FOUND;
            }
            free(_doc.meta);
            file->mark_stale(old_offset, _fdb_get_docsize(_doc.length));

            if (_doc.length.flag & DOCIO_DELETED) {
                // prev deleted doc (a tombstone, e.g. kept by
                // fdb_compact_upto()) is dropped: it wasn't counted as a
                // document
                --kvs_delta_stat->ndeletes;
            } else {
                // Reduce the total number of docs by one
                --kvs_delta_stat->ndocs;
            }

            // Reduce the total datasize by size of previously present doc
            delta = -(int)_fdb_get_docsize(_doc.length);
            kvs_delta_stat->datasize += delta;
            // if multiple wal flushes happen before commit, then it's possible
            // that this doc deleted was inserted & flushed after last commit
            // In this case we need to update the deltasize too which tracks
            // the amount of new data inserted between commits.
            bid_t last_hdr_bid = handle->last_hdr_bid.load();
            if (last_hdr_bid * handle->config.blocksize < old_offset) {
                kvs_delta_stat->deltasize += delta;
            }

            // remove sequence number for the removed doc
            if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
                WalStaleSeqEntry* entry =
                        (WalStaleSeqEntry*)calloc(1, sizeof(WalStaleSeqEntry));
                entry->kv_id = kv_id;
                entry->seqnum = _doc.seqnum;
                avl_insert(stale_seqnum_list, &entry->avl_entry, _fdb_seq_entry_cmp);
            }

            // Update index size to new size after the remove operation
            delta = handle->bhandle->nlivenodes - nlivenodes;
            kvs_delta_stat->nlivenodes += delta;

            // ndeltanodes measures number of new index nodes created due to
            // this hbtrie_remove() operation
            delta = (int)handle->bhandle->ndeltanodes - ndeltanodes;
            delta *= handle->config.blocksize;
            kvs_delta_stat->deltasize += delta;
        }
    }
    return FDB_RESULT_SUCCESS;
}

void fdb_sync_db_header(fdb_kvs_handle *handle)
{
    uint64_t cur_revnum = handle->file->get_header_revnum();
    if (handle->cur_header_revnum != cur_revnum) {
        std::vector<uint8_t> buffer(handle->file->blocksize);
        void* header_buf = buffer.data();
        const auto header = handle->file->get_header(header_buf);
        const size_t header_len = header.len;
        const bid_t hdr_bid = header.bid;
        const filemgr_header_revnum_t revnum = header.revnum;
        if (header_len > 0) {
            uint64_t header_flags, dummy64, version;
            bid_t idtree_root;
            bid_t new_seq_root;
            bid_t new_stale_root;
            char *compacted_filename;
            char* prev_filename = nullptr;

            version = handle->file->version;
            handle->last_hdr_bid.store(hdr_bid);
            handle->cur_header_revnum = revnum;

            fdb_fetch_header(version, header_buf, &idtree_root,
                             &new_seq_root, &new_stale_root, &dummy64,
                             &dummy64, &dummy64,
                             &dummy64, &handle->last_wal_flush_hdr_bid,
                             &handle->kv_info_offset, &header_flags,
                             &compacted_filename, &prev_filename);

            if (handle->dirty_updates) {
                // discard all cached writable b+tree nodes
                // to avoid data inconsistency with other writers
                handle->bhandle->discard_blocks();
            }

            handle->trie->root_bid = idtree_root;

            if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
                if (new_seq_root != handle->seqtree->root_bid) {
                    if (handle->config.multi_kv_instances) {
                        handle->seqtrie->root_bid = new_seq_root;
                    } else {
                        handle->seqtree->init_from_bid(
                                handle->seqtree->blk_handle,
                                handle->seqtree->blk_ops,
                                handle->seqtree->kv_ops,
                                handle->seqtree->blksize,
                                new_seq_root);
                    }
                }
            }

            if (ver_staletree_support(version)) {
                handle->staletree->init_from_bid(handle->staletree->blk_handle,
                                                 handle->staletree->blk_ops,
                                                 handle->staletree->kv_ops,
                                                 handle->staletree->blksize,
                                                 new_stale_root);
            } else {
                handle->staletree = nullptr;
            }

            if (prev_filename) {
                free(prev_filename);
            }

            handle->dirty_updates = false;
            if (handle->kvs) {
                // multiple KV instance mode AND sub handle
                handle->seqnum = fdb_kvs_get_seqnum(handle->file,
                                                    handle->kvs->id);
            } else {
                // super handle OR single KV instance mode
                handle->seqnum = handle->file->get_seqnum();
            }
        } else {
            handle->last_hdr_bid.store(handle->file->get_header_bid());
        }
    } else {
        if (handle == handle->fhandle->root) {
            // MB-20091: Commits use root handle that points to default kv store
            // The same default KV Store can have a different user-level handle.
            // To ensure that the root handle which will do the commit always
            // remains updated with the latest sequence number generated by the
            // user KVS Handle, we must always update the root handle's seqnum
            // even if there are no new commit headers to sync up in the file.
            handle->seqnum = handle->file->get_seqnum();
        }
    }
}

std::expected<file_status_t, fdb_status> fdb_check_file_reopen(
        fdb_kvs_handle* handle) {
    bool fhandle_ret;
    fdb_status fs = FDB_RESULT_SUCCESS;
    file_status_t fstatus = handle->file->get_file_status();
    // check whether the compaction is done
    if (fstatus == file_status_t::FILE_REMOVED_PENDING) {
        uint64_t ndocs, ndeletes, datasize, nlivenodes, last_wal_flush_hdr_bid;
        uint64_t kv_info_offset, header_flags;
        size_t header_len;
        char *new_filename;
        std::vector<uint8_t> buf_storage(handle->config.blocksize);
        uint8_t* buf = buf_storage.data();
        bid_t trie_root_bid, seq_root_bid, stale_root_bid;
        fdb_config config = handle->config;

        // close the current file and newly open the new file
        if (handle->config.compaction_mode == FDB_COMPACTION_AUTO) {
            // compaction daemon mode .. just close and then open
            char filename[FDB_MAX_FILENAME_LEN];
            strcpy(filename, handle->filename);

            // We don't need to maintain fhandle list for the old file
            // as there will be no more mutation on the file.
            fhandle_ret = handle->file->fhandle_remove(handle->fhandle);
            fs = _fdb_close(handle);
            if (fs != FDB_RESULT_SUCCESS) {
                if (fhandle_ret) {
                    handle->file->fhandle_add(handle->fhandle);
                }
                return std::unexpected(fs);
            }

            fs = _fdb_open(handle, filename, FilenameMode::Virtual, &config);
            if (fs != FDB_RESULT_SUCCESS) {
                return std::unexpected(fs);
            }
            handle->file->fhandle_add(handle->fhandle);

        } else {
            // Find the file this one was compacted to. Take a reference to
            // it (if it is open) before closing this one, so it can't be
            // closed and freed before it is reopened below. If it isn't
            // open but the name in the header changed in the meantime, it
            // has been compacted again (and this file's header redirected
            // to the newer file), so look again. Otherwise nobody has it
            // open (or is compacting it), and it is opened from disk.
            std::string target;
            FileMgr* target_file = nullptr;
            while (true) {
                header_len = handle->file->get_header(buf).len;
                (void)header_len;
                fdb_fetch_header(handle->file->version,
                                 buf,
                                 &trie_root_bid,
                                 &seq_root_bid,
                                 &stale_root_bid,
                                 &ndocs,
                                 &ndeletes,
                                 &nlivenodes,
                                 &datasize,
                                 &last_wal_flush_hdr_bid,
                                 &kv_info_offset,
                                 &header_flags,
                                 &new_filename,
                                 nullptr);
                if (!new_filename || new_filename == target) {
                    break;
                }
                target = new_filename;
                target_file = FileMgr::acquire_if_open(target.c_str());
                if (target_file) {
                    break;
                }
            }

            fhandle_ret = handle->file->fhandle_remove(handle->fhandle);
            fs = _fdb_close(handle);
            if (fs != FDB_RESULT_SUCCESS) {
                if (fhandle_ret) {
                    handle->file->fhandle_add(handle->fhandle);
                }
                if (target_file) {
                    target_file->close(false, nullptr, &handle->log_callback);
                }
                return std::unexpected(fs);
            }

            fs = _fdb_open(
                    handle, target.c_str(), FilenameMode::Actual, &config);
            if (target_file) {
                // _fdb_open() took its own reference (if it succeeded)
                target_file->close(false, nullptr, &handle->log_callback);
            }
            if (fs != FDB_RESULT_SUCCESS) {
                return std::unexpected(fs);
            }
            handle->file->fhandle_add(handle->fhandle);
        }
    }
    if (fs != FDB_RESULT_SUCCESS) {
        return std::unexpected(fs);
    }
    return fstatus;
}

static void _fdb_sync_dirty_root(fdb_kvs_handle *handle)
{
    bid_t dirty_idtree_root = BLK_NOT_FOUND;
    bid_t dirty_seqtree_root = BLK_NOT_FOUND;

    if (handle->shandle) {
        // skip snapshot
        return;
    }

    FileMgrDirtyUpdateNode* dirty_update;
    dirty_update = handle->file->dirty_update_get_latest();
    handle->bhandle->set_dirty_update(dirty_update);

    if (dirty_update) {
        handle->file->dirty_update_get_root(
                dirty_update, &dirty_idtree_root, &dirty_seqtree_root);
        _fdb_import_dirty_root(handle, dirty_idtree_root, dirty_seqtree_root);
        handle->bhandle->discard_blocks();
    }

    return;
}

static void _fdb_release_dirty_root(fdb_kvs_handle *handle)
{
    if (!handle->shandle) {
        FileMgrDirtyUpdateNode* dirty_update;
        dirty_update = handle->bhandle->get_dirty_update();
        if (dirty_update) {
            handle->file->dirty_update_close_node(dirty_update);
            handle->bhandle->clear_dirty_update();
        }
    }
}

static fdb_status fdb_get_impl(fdb_kvs_handle* handle, fdb_doc* doc) {
    uint64_t offset;
    DocioObject _doc;
    FileMgr* wal_file = nullptr;
    DocioHandle* dhandle;
    KeyCmpInfo cmp_info;
    fdb_status wr;
    HBTrieResult hr = HBTrieResult::HBTRIE_RESULT_FAIL;
    Transaction* txn;
    fdb_doc doc_kv;
    LATENCY_STAT_START();

    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!doc || !doc->key || doc->keylen == 0 ||
        doc->keylen > FDB_MAX_KEYLEN ||
        (handle->kvs_config.custom_cmp &&
            doc->keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
        return FDB_RESULT_INVALID_ARGS;
    }

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    doc_kv = *doc;

    std::vector<uint8_t> kv_key;
    if (handle->kvs) {
        // multi KV instance mode
        int size_chunk = handle->config.chunksize;
        doc_kv.keylen = doc->keylen + size_chunk;
        kv_key.resize(doc_kv.keylen);
        doc_kv.key = kv_key.data();
        kvid2buf(size_chunk, handle->kvs->id, doc_kv.key);
        memcpy((uint8_t*)doc_kv.key + size_chunk, doc->key, doc->keylen);
    }

    if (!handle->shandle) {
        fdb_check_file_reopen(handle);
        txn = &handle->file->global_txn;
    } else {
        txn = handle->shandle->snap_txn;
    }

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;
    wal_file = handle->file;
    dhandle = handle->dhandle;

    auto wal_res =
            handle->kvs
                    ? wal_file->wal->find(
                              txn, &cmp_info, handle->shandle, &doc_kv)
                    : wal_file->wal->find(txn, &cmp_info, handle->shandle, doc);
    wr = wal_res ? FDB_RESULT_SUCCESS : wal_res.error();
    if (wal_res) {
        offset = *wal_res;
    }

    if (!handle->shandle) {
        fdb_sync_db_header(handle);
    }

    handle->op_stats->num_gets.fetch_add(1, std::memory_order_relaxed);

    if (wr == FDB_RESULT_KEY_NOT_FOUND) {
        _fdb_sync_dirty_root(handle);

        if (handle->kvs) {
            hr = handle->trie->find(doc_kv.key, doc_kv.keylen, (void*)&offset);
            if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                handle->release_busy();
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
        } else {
            hr = handle->trie->find(doc->key, doc->keylen, (void*)&offset);
            if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                handle->release_busy();
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
        }
        handle->bhandle->end();
        offset = _endian_decode(offset);

        _fdb_release_dirty_root(handle);
    }

    if ((wr == FDB_RESULT_SUCCESS && offset != BLK_NOT_FOUND) ||
        hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        bool alloced_meta = doc->meta ? false : true;
        bool alloced_body = doc->body ? false : true;
        if (handle->kvs) {
            _doc.key = doc_kv.key;
            _doc.length.keylen = doc_kv.keylen;
            doc->deleted = doc_kv.deleted; // update deleted field if wal_find
        } else {
            _doc.key = doc->key;
            _doc.length.keylen = doc->keylen;
        }
        _doc.meta = doc->meta;
        _doc.body = doc->body;

        if (wr == FDB_RESULT_SUCCESS && doc->deleted) {
            handle->release_busy();
            return FDB_RESULT_KEY_NOT_FOUND;
        }

        auto read_res = dhandle->read_doc(offset, &_doc, true);
        if (!read_res || *read_res == 0) {
            handle->release_busy();
            return !read_res ? read_res.error() : FDB_RESULT_KEY_NOT_FOUND;
        }

        if (_doc.length.keylen != doc_kv.keylen ||
            _doc.length.flag & DOCIO_DELETED) {
            free_docio_object(&_doc, 0, alloced_meta, alloced_body);
            handle->release_busy();
            return FDB_RESULT_KEY_NOT_FOUND;
        }

        doc->seqnum = _doc.seqnum;
        doc->metalen = _doc.length.metalen;
        doc->bodylen = _doc.length.bodylen;
        doc->meta = _doc.meta;
        doc->body = _doc.body;
        doc->deleted = _doc.length.flag & DOCIO_DELETED;
        doc->size_ondisk = _fdb_get_docsize(_doc.length);
        doc->offset = offset;

        LATENCY_STAT_END(handle->file, FDB_LATENCY_GETS);
        handle->release_busy();
        return FDB_RESULT_SUCCESS;
    }

    handle->release_busy();
    return FDB_RESULT_KEY_NOT_FOUND;
}

LIBFDB_API
fdb_status fdb_get(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions([&]() { return fdb_get_impl(handle, doc); });
}

// search document metadata using key
static fdb_status fdb_get_metaonly_impl(fdb_kvs_handle* handle, fdb_doc* doc) {
    uint64_t offset;
    DocioObject _doc;
    DocioHandle* dhandle;
    FileMgr* wal_file = nullptr;
    fdb_status wr;
    HBTrieResult hr = HBTrieResult::HBTRIE_RESULT_FAIL;
    Transaction* txn;
    KeyCmpInfo cmp_info;
    fdb_doc doc_kv;
    LATENCY_STAT_START();

    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!doc || !doc->key ||
        doc->keylen == 0 || doc->keylen > FDB_MAX_KEYLEN ||
        (handle->kvs_config.custom_cmp &&
            doc->keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
        return FDB_RESULT_INVALID_ARGS;
    }

    doc_kv = *doc;

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    std::vector<uint8_t> kv_key;
    if (handle->kvs) {
        // multi KV instance mode
        int size_chunk = handle->config.chunksize;
        doc_kv.keylen = doc->keylen + size_chunk;
        kv_key.resize(doc_kv.keylen);
        doc_kv.key = kv_key.data();
        kvid2buf(size_chunk, handle->kvs->id, doc_kv.key);
        memcpy((uint8_t*)doc_kv.key + size_chunk, doc->key, doc->keylen);
    }

    if (!handle->shandle) {
        fdb_check_file_reopen(handle);
        txn = &handle->file->global_txn;
    } else {
        txn = handle->shandle->snap_txn;
    }

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;
    wal_file = handle->file;
    dhandle = handle->dhandle;

    auto wal_res =
            handle->kvs
                    ? wal_file->wal->find(
                              txn, &cmp_info, handle->shandle, &doc_kv)
                    : wal_file->wal->find(txn, &cmp_info, handle->shandle, doc);
    wr = wal_res ? FDB_RESULT_SUCCESS : wal_res.error();
    if (wal_res) {
        offset = *wal_res;
    }

    if (!handle->shandle) {
        fdb_sync_db_header(handle);
    }
    handle->op_stats->num_gets.fetch_add(1, std::memory_order_relaxed);

    if (wr == FDB_RESULT_KEY_NOT_FOUND) {
        _fdb_sync_dirty_root(handle);

        if (handle->kvs) {
            hr = handle->trie->find(doc_kv.key, doc_kv.keylen, (void*)&offset);
            if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                handle->release_busy();
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
        } else {
            hr = handle->trie->find(doc->key, doc->keylen, (void*)&offset);
            if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                handle->release_busy();
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
        }
        handle->bhandle->end();
        offset = _endian_decode(offset);

        _fdb_release_dirty_root(handle);
    }

    if ((wr == FDB_RESULT_SUCCESS && offset != BLK_NOT_FOUND) ||
        hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        if (handle->kvs) {
            _doc.key = doc_kv.key;
            _doc.length.keylen = doc_kv.keylen;
        } else {
            _doc.key = doc->key;
            _doc.length.keylen = doc->keylen;
        }
        bool alloced_meta = doc->meta ? false : true;
        _doc.meta = doc->meta;
        _doc.body = doc->body;

        auto meta_res = dhandle->read_doc_key_meta(offset, &_doc, true);
        if (!meta_res || *meta_res == 0) {
            handle->release_busy();
            return !meta_res ? meta_res.error() : FDB_RESULT_KEY_NOT_FOUND;
        }

        if (_doc.length.keylen != doc_kv.keylen) {
            free_docio_object(&_doc, 0, alloced_meta, 0);
            handle->release_busy();
            return FDB_RESULT_KEY_NOT_FOUND;
        }

        doc->seqnum = _doc.seqnum;
        doc->metalen = _doc.length.metalen;
        doc->bodylen = _doc.length.bodylen;
        doc->meta = _doc.meta;
        doc->body = _doc.body;
        doc->deleted = _doc.length.flag & DOCIO_DELETED;
        doc->size_ondisk = _fdb_get_docsize(_doc.length);
        doc->offset = offset;

        LATENCY_STAT_END(handle->file, FDB_LATENCY_GETS);
        handle->release_busy();
        return FDB_RESULT_SUCCESS;
    }

    handle->release_busy();
    return FDB_RESULT_KEY_NOT_FOUND;
}

LIBFDB_API
fdb_status fdb_get_metaonly(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions(
            [&]() { return fdb_get_metaonly_impl(handle, doc); });
}

// search document using sequence number
static fdb_status fdb_get_byseq_impl(fdb_kvs_handle* handle, fdb_doc* doc) {
    uint64_t offset;
    DocioObject _doc;
    DocioHandle* dhandle;
    FileMgr* wal_file = nullptr;
    fdb_status wr;
    BTreeResult br = BTreeResult::BTREE_RESULT_FAIL;
    fdb_seqnum_t _seqnum;
    Transaction* txn;
    KeyCmpInfo cmp_info;
    LATENCY_STAT_START();

    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!doc || doc->seqnum == SEQNUM_NOT_USED) {
        return FDB_RESULT_INVALID_ARGS;
    }

    // Sequence trees are a must for byseq operations
    if (handle->config.seqtree_opt != FDB_SEQTREE_USE) {
        return FDB_RESULT_INVALID_CONFIG;
    }

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    if (!handle->shandle) {
        fdb_check_file_reopen(handle);

        txn = &handle->file->global_txn;
    } else {
        txn = handle->shandle->snap_txn;
    }

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;
    wal_file = handle->file;
    dhandle = handle->dhandle;

    // prevent searching by key in WAL if 'doc' is not empty
    size_t key_len = doc->keylen;
    doc->keylen = 0;
    auto wal_res = handle->kvs ? wal_file->wal->find_kv_id(txn,
                                                           handle->kvs->id,
                                                           &cmp_info,
                                                           handle->shandle,
                                                           doc)
                               : wal_file->wal->find(
                                         txn, &cmp_info, handle->shandle, doc);
    wr = wal_res ? FDB_RESULT_SUCCESS : wal_res.error();
    if (wal_res) {
        offset = *wal_res;
    }

    doc->keylen = key_len;
    if (!handle->shandle) {
        fdb_sync_db_header(handle);
    }

    handle->op_stats->num_gets.fetch_add(1, std::memory_order_relaxed);

    if (wr == FDB_RESULT_KEY_NOT_FOUND) {
        _fdb_sync_dirty_root(handle);

        _seqnum = _endian_encode(doc->seqnum);
        if (handle->kvs) {
            int size_id, size_seq;
            std::array<uint8_t, sizeof(fdb_kvs_id_t) + sizeof(fdb_seqnum_t)>
                    kv_seqnum_storage;
            uint8_t* kv_seqnum = kv_seqnum_storage.data();
            HBTrieResult hr;
            fdb_kvs_id_t _kv_id;

            _kv_id = _endian_encode(handle->kvs->id);
            size_id = sizeof(fdb_kvs_id_t);
            size_seq = sizeof(fdb_seqnum_t);
            memcpy(kv_seqnum, &_kv_id, size_id);
            memcpy(kv_seqnum + size_id, &_seqnum, size_seq);
            hr = handle->seqtrie->find(
                    (void*)kv_seqnum, size_id + size_seq, (void*)&offset);
            if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                handle->release_busy();
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
            br = (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS)
                         ? (BTreeResult::BTREE_RESULT_SUCCESS)
                         : (br);
        } else {
            br = handle->seqtree->find((void*)&_seqnum, (void*)&offset);
        }
        handle->bhandle->end();
        offset = _endian_decode(offset);

        _fdb_release_dirty_root(handle);
    }

    if ((wr == FDB_RESULT_SUCCESS && offset != BLK_NOT_FOUND) ||
        br != BTreeResult::BTREE_RESULT_FAIL) {
        bool alloc_key, alloc_meta, alloc_body;
        if (!handle->kvs) { // single KVS mode
            _doc.key = doc->key;
            _doc.length.keylen = doc->keylen;
            alloc_key = doc->key ? false : true;
        } else {
            _doc.key = nullptr;
            alloc_key = true;
        }
        alloc_meta = doc->meta ? false : true;
        _doc.meta = doc->meta;
        alloc_body = doc->body ? false : true;
        _doc.body = doc->body;

        if (wr == FDB_RESULT_SUCCESS && doc->deleted) {
            handle->release_busy();
            return FDB_RESULT_KEY_NOT_FOUND;
        }

        auto read_res = dhandle->read_doc(offset, &_doc, true);
        if (!read_res || *read_res == 0) {
            handle->release_busy();
            return !read_res ? read_res.error() : FDB_RESULT_KEY_NOT_FOUND;
        }

        if (_doc.length.flag & DOCIO_DELETED) {
            handle->release_busy();
            free_docio_object(&_doc, alloc_key, alloc_meta, alloc_body);
            return FDB_RESULT_KEY_NOT_FOUND;
        }

        doc->seqnum = _doc.seqnum;
        if (handle->kvs) {
            int size_chunk = handle->config.chunksize;
            doc->keylen = _doc.length.keylen - size_chunk;
            if (doc->key) { // doc->key is given by user
                memcpy(doc->key, (uint8_t*)_doc.key + size_chunk, doc->keylen);
                free_docio_object(&_doc, 1, 0, 0);
            } else {
                doc->key = _doc.key;
                memmove(doc->key, (uint8_t*)doc->key + size_chunk, doc->keylen);
            }
        } else {
            doc->keylen = _doc.length.keylen;
            doc->key = _doc.key;
        }
        doc->metalen = _doc.length.metalen;
        doc->bodylen = _doc.length.bodylen;
        doc->meta = _doc.meta;
        doc->body = _doc.body;
        doc->deleted = _doc.length.flag & DOCIO_DELETED;
        doc->size_ondisk = _fdb_get_docsize(_doc.length);
        doc->offset = offset;

        handle->release_busy();
        LATENCY_STAT_END(handle->file, FDB_LATENCY_GETS);
        return FDB_RESULT_SUCCESS;
    }

    handle->release_busy();
    return FDB_RESULT_KEY_NOT_FOUND;
}

LIBFDB_API
fdb_status fdb_get_byseq(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions(
            [&]() { return fdb_get_byseq_impl(handle, doc); });
}

// search document metadata using sequence number
static fdb_status fdb_get_metaonly_byseq_impl(fdb_kvs_handle* handle,
                                              fdb_doc* doc) {
    uint64_t offset;
    DocioObject _doc;
    DocioHandle* dhandle;
    FileMgr* wal_file = nullptr;
    fdb_status wr;
    BTreeResult br = BTreeResult::BTREE_RESULT_FAIL;
    fdb_seqnum_t _seqnum;
    Transaction* txn;
    KeyCmpInfo cmp_info;

    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!doc || doc->seqnum == SEQNUM_NOT_USED) {
        return FDB_RESULT_INVALID_ARGS;
    }

    // Sequence trees are a must for byseq operations
    if (handle->config.seqtree_opt != FDB_SEQTREE_USE) {
        return FDB_RESULT_INVALID_CONFIG;
    }

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    if (!handle->shandle) {
        fdb_check_file_reopen(handle);

        txn = &handle->file->global_txn;
    } else {
        txn = handle->shandle->snap_txn;
    }

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;
    wal_file = handle->file;
    dhandle = handle->dhandle;

    // prevent searching by key in WAL if 'doc' is not empty
    size_t key_len = doc->keylen;
    doc->keylen = 0;
    auto wal_res = handle->kvs ? wal_file->wal->find_kv_id(txn,
                                                           handle->kvs->id,
                                                           &cmp_info,
                                                           handle->shandle,
                                                           doc)
                               : wal_file->wal->find(
                                         txn, &cmp_info, handle->shandle, doc);
    wr = wal_res ? FDB_RESULT_SUCCESS : wal_res.error();
    if (wal_res) {
        offset = *wal_res;
    }
    doc->keylen = key_len;
    if (!handle->shandle) {
        fdb_sync_db_header(handle);
    }

    handle->op_stats->num_gets.fetch_add(1, std::memory_order_relaxed);

    if (wr == FDB_RESULT_KEY_NOT_FOUND) {
        _fdb_sync_dirty_root(handle);

        _seqnum = _endian_encode(doc->seqnum);
        if (handle->kvs) {
            int size_id, size_seq;
            std::array<uint8_t, sizeof(fdb_kvs_id_t) + sizeof(fdb_seqnum_t)>
                    kv_seqnum_storage;
            uint8_t* kv_seqnum = kv_seqnum_storage.data();
            HBTrieResult hr;
            fdb_kvs_id_t _kv_id;

            _kv_id = _endian_encode(handle->kvs->id);
            size_id = sizeof(fdb_kvs_id_t);
            size_seq = sizeof(fdb_seqnum_t);
            memcpy(kv_seqnum, &_kv_id, size_id);
            memcpy(kv_seqnum + size_id, &_seqnum, size_seq);
            hr = handle->seqtrie->find(
                    (void*)kv_seqnum, size_id + size_seq, (void*)&offset);
            if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
                handle->release_busy();
                _fdb_invalidate_dbheader(handle);
                return FDB_RECOVERABLE_ERR;
            }
            br = (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS)
                         ? (BTreeResult::BTREE_RESULT_SUCCESS)
                         : (br);
        } else {
            br = handle->seqtree->find((void*)&_seqnum, (void*)&offset);
        }
        handle->bhandle->end();
        offset = _endian_decode(offset);

        _fdb_release_dirty_root(handle);
    }

    if ((wr == FDB_RESULT_SUCCESS && offset != BLK_NOT_FOUND) ||
        br != BTreeResult::BTREE_RESULT_FAIL) {
        bool alloc_key, alloc_meta;
        if (!handle->kvs) { // single KVS mode
            _doc.key = doc->key;
            _doc.length.keylen = doc->keylen;
            alloc_key = doc->key ? false : true;
        } else {
            _doc.key = nullptr;
            alloc_key = true;
        }
        _doc.meta = doc->meta;
        alloc_meta = doc->meta ? false : true;
        _doc.body = doc->body;

        auto meta_res = dhandle->read_doc_key_meta(offset, &_doc, true);
        if (!meta_res || *meta_res == 0) {
            handle->release_busy();
            return !meta_res ? meta_res.error() : FDB_RESULT_KEY_NOT_FOUND;
        }
        if (doc->seqnum != _doc.seqnum) {
            free_docio_object(&_doc, alloc_key, alloc_meta, false);
            handle->release_busy();
            return FDB_RESULT_KEY_NOT_FOUND;
        }

        if (handle->kvs) {
            int size_chunk = handle->config.chunksize;
            doc->keylen = _doc.length.keylen - size_chunk;
            if (doc->key) { // doc->key is given by user
                memcpy(doc->key, (uint8_t*)_doc.key + size_chunk, doc->keylen);
                free_docio_object(&_doc, 1, 0, 0);
            } else {
                doc->key = _doc.key;
                memmove(doc->key, (uint8_t*)doc->key + size_chunk, doc->keylen);
            }
        } else {
            doc->keylen = _doc.length.keylen;
            doc->key = _doc.key;
        }
        doc->metalen = _doc.length.metalen;
        doc->bodylen = _doc.length.bodylen;
        doc->meta = _doc.meta;
        doc->body = _doc.body;
        doc->deleted = _doc.length.flag & DOCIO_DELETED;
        doc->size_ondisk = _fdb_get_docsize(_doc.length);
        doc->offset = offset;

        handle->release_busy();
        return FDB_RESULT_SUCCESS;
    }

    handle->release_busy();
    return FDB_RESULT_KEY_NOT_FOUND;
}

LIBFDB_API
fdb_status fdb_get_metaonly_byseq(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions(
            [&]() { return fdb_get_metaonly_byseq_impl(handle, doc); });
}

static uint8_t equal_docs(fdb_doc* doc, DocioObject* _doc) {
    uint8_t rv = 1;
    // Compare a seq num if seq tree is enabled.
    if (doc->seqnum != SEQNUM_NOT_USED) {
        if (doc->seqnum != _doc->seqnum) {
            free(_doc->key);
            free(_doc->meta);
            free(_doc->body);
            _doc->key = _doc->meta = _doc->body = nullptr;
            rv = 0;
        }
    } else { // Compare key and metadata
        if ((doc->key && memcmp(doc->key, _doc->key, doc->keylen)) ||
            (doc->meta && memcmp(doc->meta, _doc->meta, doc->metalen))) {
            free(_doc->key);
            free(_doc->meta);
            free(_doc->body);
            _doc->key = _doc->meta = _doc->body = nullptr;
            rv = 0;
        }
    }
    return rv;
}

inline void _remove_kv_id(fdb_kvs_handle* handle, DocioObject* doc) {
    size_t size_chunk = handle->config.chunksize;
    doc->length.keylen -= size_chunk;
    memmove(doc->key, (uint8_t*)doc->key + size_chunk, doc->length.keylen);
}

// Retrieve a doc's metadata and body with a given doc offset in the database file.
static fdb_status fdb_get_byoffset_impl(fdb_kvs_handle* handle, fdb_doc* doc) {
    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!doc) {
        return FDB_RESULT_INVALID_ARGS;
    }

    uint64_t offset = doc->offset;
    DocioObject _doc;

    if (!offset || offset == BLK_NOT_FOUND) {
        return FDB_RESULT_INVALID_ARGS;
    }

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    handle->op_stats->num_gets.fetch_add(1, std::memory_order_relaxed);
    memset(&_doc, 0, sizeof(DocioObject));

    auto read_res = handle->dhandle->read_doc(offset, &_doc, true);
    if (!read_res || *read_res == 0 || !_doc.key ||
        (_doc.length.flag & DOCIO_TXN_COMMITTED)) {
        handle->release_busy();
        return !read_res ? read_res.error() : FDB_RESULT_KEY_NOT_FOUND;
    }
    if (handle->kvs) {
        fdb_kvs_id_t kv_id;
        buf2kvid(handle->config.chunksize, _doc.key, &kv_id);
        if (kv_id != handle->kvs->id) {
            handle->release_busy();
            free_docio_object(&_doc, 1, 1, 1);
            return FDB_RESULT_KEY_NOT_FOUND;
        }
        _remove_kv_id(handle, &_doc);
    }
    if (!equal_docs(doc, &_doc)) {
        free_docio_object(&_doc, 1, 1, 1);
        handle->release_busy();
        return FDB_RESULT_KEY_NOT_FOUND;
    }

    doc->seqnum = _doc.seqnum;
    doc->keylen = _doc.length.keylen;
    doc->metalen = _doc.length.metalen;
    doc->bodylen = _doc.length.bodylen;
    if (doc->key) {
        free(_doc.key);
    } else {
        doc->key = _doc.key;
    }
    if (doc->meta) {
        free(_doc.meta);
    } else {
        doc->meta = _doc.meta;
    }
    if (doc->body) {
        if (_doc.length.bodylen > 0) {
            memcpy(doc->body, _doc.body, _doc.length.bodylen);
        }
        free(_doc.body);
    } else {
        doc->body = _doc.body;
    }
    doc->deleted = _doc.length.flag & DOCIO_DELETED;
    doc->size_ondisk = _fdb_get_docsize(_doc.length);
    if (handle->kvs) {
        // Since _doc.length was adjusted in _remove_kv_id(),
        // we need to compensate it.
        doc->size_ondisk += handle->config.chunksize;
    }

    if (_doc.length.flag & DOCIO_DELETED) {
        handle->release_busy();
        return FDB_RESULT_KEY_NOT_FOUND;
    }

    handle->release_busy();
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_get_byoffset(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions(
            [&]() { return fdb_get_byoffset_impl(handle, doc); });
}

inline uint64_t _fdb_get_wal_threshold(fdb_kvs_handle* handle) {
    return handle->config.wal_threshold;
}

static fdb_status fdb_set_impl(fdb_kvs_handle* handle, fdb_doc* doc) {
    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    uint64_t offset;
    DocioObject _doc;
    FileMgr* file;
    DocioHandle* dhandle;
    bool sub_handle = false;
    bool wal_flushed = false;
    bool immediate_remove = false;
    KeyCmpInfo cmp_info;
    fdb_status wr = FDB_RESULT_SUCCESS;
    LATENCY_STAT_START();

    if (handle->config.flags & FDB_OPEN_FLAG_RDONLY) {
        return fdb_log(
                &handle->log_callback,
                FDB_RESULT_RONLY_VIOLATION,
                "Warning: SET is not allowed on the read-only DB file '{}'.",
                handle->file->filename.c_str());
    }

    if (!doc || doc->key == nullptr || doc->keylen == 0 ||
        doc->keylen > FDB_MAX_KEYLEN ||
        (doc->metalen > 0 && doc->meta == nullptr) ||
        (doc->bodylen > 0 && doc->body == nullptr) ||
        (handle->kvs_config.custom_cmp &&
         doc->keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
        return FDB_RESULT_INVALID_ARGS;
    }

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    _doc.length.keylen = doc->keylen;
    _doc.length.metalen = doc->metalen;
    _doc.length.bodylen = doc->deleted ? 0 : doc->bodylen;
    _doc.key = doc->key;
    _doc.meta = doc->meta;
    _doc.body = doc->deleted ? nullptr : doc->body;

    std::vector<uint8_t> kv_key;
    if (handle->kvs) {
        // multi KV instance mode
        // allocate more (temporary) space for key, to store ID number
        int size_chunk = handle->config.chunksize;
        _doc.length.keylen = doc->keylen + size_chunk;
        kv_key.resize(_doc.length.keylen);
        _doc.key = kv_key.data();
        // copy ID
        kvid2buf(size_chunk, handle->kvs->id, _doc.key);
        // copy key
        memcpy((uint8_t*)_doc.key + size_chunk, doc->key, doc->keylen);

        if (handle->kvs->type == KvsType::Sub) {
            sub_handle = true;
        } else {
            sub_handle = false;
        }
    }

fdb_set_start:
    fdb_check_file_reopen(handle);

    size_t throttling_delay = handle->file->get_throttling_delay();
    if (throttling_delay) {
        std::this_thread::sleep_for(
                std::chrono::microseconds(throttling_delay));
    }

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;

    handle->file->lock_writer();
    fdb_sync_db_header(handle);

    if (handle->file->is_rollback_on()) {
        handle->file->unlock_writer();
        handle->release_busy();
        return FDB_RESULT_FAIL_BY_ROLLBACK;
    }

    file = handle->file;
    dhandle = handle->dhandle;

    file_status_t fstatus = file->get_file_status();
    if (fstatus == file_status_t::FILE_REMOVED_PENDING) {
        // we must not write into this file
        // file status was changed by other thread .. start over
        file->unlock_writer();
        goto fdb_set_start;
    }

    if (sub_handle) {
        // multiple KV instance mode AND sub handle
        fdb_seqnum_t kv_seqnum = fdb_kvs_get_seqnum(file,
                                                    handle->kvs->id);
        if (doc->seqnum != SEQNUM_NOT_USED &&
            doc->flags & FDB_CUSTOM_SEQNUM) { // User specified own seqnum
            if (kv_seqnum < doc->seqnum) { // track highest seqnum in handle,kv
                handle->seqnum = doc->seqnum;
                fdb_kvs_set_seqnum(file, handle->kvs->id,
                                   handle->seqnum);
            }
            doc->flags &= ~FDB_CUSTOM_SEQNUM; // clear flag for fdb_doc reuse
        } else { // normal monotonically increasing sequence numbers..
            doc->seqnum = ++kv_seqnum;
            handle->seqnum = doc->seqnum; // keep handle's seqnum the highest
            fdb_kvs_set_seqnum(file, handle->kvs->id, handle->seqnum);
        }
    } else {
        fdb_seqnum_t kv_seqnum = file->get_seqnum();
        // super handle OR single KV instance mode
        if (doc->seqnum != SEQNUM_NOT_USED &&
            doc->flags & FDB_CUSTOM_SEQNUM) { // User specified own seqnum
            if (kv_seqnum < doc->seqnum) { // track highest seqnum in handle,kv
                handle->seqnum = doc->seqnum;
                file->set_seqnum(handle->seqnum);
            }
            doc->flags &= ~FDB_CUSTOM_SEQNUM; // clear flag for fdb_doc reuse
        } else { // normal monotonically increasing sequence numbers..
            doc->seqnum = ++kv_seqnum;
            handle->seqnum = doc->seqnum;
            file->set_seqnum(handle->seqnum);
        }
    }
    _doc.seqnum = doc->seqnum;

    if (doc->deleted) {
        // set timestamp
        _doc.timestamp = _fdb_get_timestamp();
    } else {
        _doc.timestamp = 0;
    }

    auto app_res = dhandle->append_doc(&_doc, doc->deleted);
    if (!app_res) {
        file->unlock_writer();
        handle->release_busy();
        return FDB_RESULT_WRITE_FAIL;
    }
    offset = *app_res;

    if (doc->deleted && !handle->config.purging_interval) {
        // immediately remove from hbtrie upon WAL flush
        immediate_remove = true;
    }

    doc->size_ondisk = _fdb_get_docsize(_doc.length);
    doc->offset = offset;
    Transaction* txn = &file->global_txn;
    if (handle->kvs) {
        // multi KV instance mode
        fdb_doc kv_ins_doc = *doc;
        kv_ins_doc.key = _doc.key;
        kv_ins_doc.keylen = _doc.length.keylen;
        if (!immediate_remove) {
            file->wal->insert(txn,
                              &cmp_info,
                              &kv_ins_doc,
                              offset,
                              WalInsertBy::WAL_INS_WRITER);
        } else {
            file->wal->immediate_remove(txn,
                                        &cmp_info,
                                        &kv_ins_doc,
                                        offset,
                                        WalInsertBy::WAL_INS_WRITER);
        }
    } else {
        if (!immediate_remove) {
            file->wal->insert(
                    txn, &cmp_info, doc, offset, WalInsertBy::WAL_INS_WRITER);
        } else {
            file->wal->immediate_remove(
                    txn, &cmp_info, doc, offset, WalInsertBy::WAL_INS_WRITER);
        }
    }

    if (file->wal->get_dirty_status() == WalDirtyStatus::Clean) {
        file->wal->set_dirty_status(WalDirtyStatus::Dirty);
    }

    if (handle->config.auto_commit &&
        file->wal->get_num_flushable() > _fdb_get_wal_threshold(handle)) {
        // we don't need dirty WAL flushing in auto commit mode
        // (_fdb_commit() is internally called at the end of this function)
        wal_flushed = true;

    } else if (handle->config.wal_flush_before_commit) {
        bid_t dirty_idtree_root = BLK_NOT_FOUND;
        bid_t dirty_seqtree_root = BLK_NOT_FOUND;

        handle->dirty_updates = true;

        if (file->wal->get_num_flushable() > _fdb_get_wal_threshold(handle)) {
            WalFlushItems flush_items;

            // commit only for non-transactional WAL entries
            wr = file->wal->commit(&file->global_txn, &handle->log_callback);
            if (wr != FDB_RESULT_SUCCESS) {
                file->unlock_writer();
                handle->release_busy();
                return wr;
            }

            FileMgrDirtyUpdateNode *prev_node = nullptr, *new_node = nullptr;

            _fdb_dirty_update_ready(handle, &prev_node, &new_node,
                                    &dirty_idtree_root, &dirty_seqtree_root, true);

            wr = file->wal->flush(handle,
                                  _fdb_wal_flush_func,
                                  _fdb_wal_get_old_offset,
                                  _fdb_wal_flush_seq_purge,
                                  _fdb_wal_flush_kvs_delta_stats,
                                  &flush_items);

            if (wr != FDB_RESULT_SUCCESS) {
                handle->bhandle->clear_dirty_update();
                handle->file->dirty_update_close_node(prev_node);
                handle->file->dirty_update_remove_node(new_node);
                file->unlock_writer();
                handle->release_busy();
                return wr;
            }

            _fdb_dirty_update_finalize(handle, prev_node, new_node,
                                       &dirty_idtree_root, &dirty_seqtree_root, false);

            file->wal->set_dirty_status(WalDirtyStatus::Pending);
            // it is ok to release flushed items becuase
            // these items are not actually committed yet.
            // they become visible after fdb_commit is invoked.
            file->wal->release_flushed_items(&flush_items);

            wal_flushed = true;
            handle->bhandle->reset_subblock_info();
        }
    }

    file->unlock_writer();

    LATENCY_STAT_END(file, FDB_LATENCY_SETS);

    if (!doc->deleted) {
        handle->op_stats->num_sets.fetch_add(1, std::memory_order_relaxed);
    }

    if (wal_flushed && handle->config.auto_commit) {
        handle->release_busy();
        return _fdb_commit(handle->fhandle->root, FDB_COMMIT_NORMAL,
                           false); // asynchronous commit only
    }
    handle->release_busy();
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_set(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions([&]() { return fdb_set_impl(handle, doc); });
}

static fdb_status fdb_del_impl(fdb_kvs_handle* handle, fdb_doc* doc) {
    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!doc) {
        return FDB_RESULT_INVALID_ARGS;
    }

    if (handle->config.flags & FDB_OPEN_FLAG_RDONLY) {
        return fdb_log(
                &handle->log_callback,
                FDB_RESULT_RONLY_VIOLATION,
                "Warning: DEL is not allowed on the read-only DB file '{}'.",
                handle->file->filename.c_str());
    }

    if (doc->key == nullptr || doc->keylen == 0 ||
        doc->keylen > FDB_MAX_KEYLEN ||
        (handle->kvs_config.custom_cmp &&
         doc->keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
        return FDB_RESULT_INVALID_ARGS;
    }

    doc->deleted = true;
    fdb_doc _doc;
    _doc = *doc;
    _doc.bodylen = 0;
    _doc.body = nullptr;

    handle->op_stats->num_dels.fetch_add(1, std::memory_order_relaxed);

    return fdb_set(handle, &_doc);
}

LIBFDB_API
fdb_status fdb_del(fdb_kvs_handle* handle, fdb_doc* doc) {
    return fdb_catch_exceptions([&]() { return fdb_del_impl(handle, doc); });
}

static uint64_t _fdb_export_header_flags(fdb_kvs_handle *handle)
{
    uint64_t rv = 0;
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        // seq tree is used
        rv |= FDB_FLAG_SEQTREE_USE;
    }
    if (handle->fhandle->flags & FHANDLE_ROOT_INITIALIZED) {
        // the default KVS is once opened
        rv |= FDB_FLAG_ROOT_INITIALIZED;
    }
    if (handle->fhandle->flags & FHANDLE_ROOT_CUSTOM_CMP) {
        // the default KVS is based on custom key order
        rv |= FDB_FLAG_ROOT_CUSTOM_CMP;
    }
    if (handle->file->is_successfully_compacted()) {
        // this file has been compacted successfully
        rv |= FDB_FLAG_SUCCESSFULLY_COMPACTED;
    }
    return rv;
}

uint64_t fdb_set_file_header(fdb_kvs_handle *handle, bool inc_revnum)
{
    /*
    <ForestDB header>
    [offset]: (description)
    [     0]: BID of root node of root B+Tree of HB+Trie: 8 bytes
    [     8]: BID of root node of seq B+Tree: 8 bytes (0xFF.. if not used)
    [    16]: BID of root node of stale block B+Tree: 8 bytes (since V3)
    [    24]: # of live documents: 8 bytes
    [    32]: # of deleted documents: 8 bytes (version specific)
    [    40]: # of live B+Tree nodes: 8 bytes
    [    48]: Data size (byte): 8 bytes
    [    56]: BID of the DB header created when last WAL flush: 8 bytes
    [    64]: Offset of the document containing KV instances' info: 8 bytes
    [    72]: Header flags: 8 bytes
    [    80]: Size of newly compacted target file name : 2 bytes
    [    82]: Size of old file name before compaction :  2 bytes
    [    84]: File name of newly compacted file : x bytes
    [  84+x]: File name of old file before compcation : y bytes
    [84+x+y]: crc_mode_e::CRC32: 4 bytes
    total size (header's length): 88+x+y bytes

    Note: the list of functions that need to be modified
          if the header structure is changed:

        fdb_fetch_header() and associated callers in forestdb.cc
        ver_get_new_filename_off() in version.cc
        _fdb_redirect_header() in forestdb.cc
        FileMgr::destroy_file() in filemgr.cc
        print_header() in dump_common.cc
        decode_dblock() and dblock in forestdb_hexamine.cc
        fdb_get_reusable_block() in staleblock.cc
    */

    std::vector<uint8_t> buf_storage(handle->config.blocksize);
    uint8_t* buf = buf_storage.data();
    uint16_t new_filename_len = 0;
    uint16_t old_filename_len = 0;
    uint16_t _edn_safe_16;
    uint32_t crc;
    uint64_t _edn_safe_64;
    size_t offset = 0;
    FileMgr* cur_file;
    KvsStat stat;

    cur_file = handle->file;

    // hb+trie or idtree root bid
    _edn_safe_64 = _endian_encode(handle->trie->root_bid);
    seq_memcpy(buf + offset, &_edn_safe_64, sizeof(handle->trie->root_bid), offset);

    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        // b+tree root bid
        _edn_safe_64 = _endian_encode(handle->seqtree->root_bid);
        seq_memcpy(buf + offset, &_edn_safe_64,
            sizeof(handle->seqtree->root_bid), offset);
    } else {
        memset(buf + offset, 0xff, sizeof(uint64_t));
        offset += sizeof(uint64_t);
    }

    // stale block tree root bid (MAGIC_002)
    if (ver_staletree_support(handle->file->version)) {
        _edn_safe_64 = _endian_encode(handle->staletree->root_bid);
        seq_memcpy(buf + offset, &_edn_safe_64,
                   sizeof(handle->staletree->root_bid), offset);
    }

    // get stat
    kvs_stat_get(cur_file, 0, &stat);

    // # docs
    _edn_safe_64 = _endian_encode(stat.ndocs);
    seq_memcpy(buf + offset, &_edn_safe_64, sizeof(_edn_safe_64), offset);

    // # deleted docs (since MAGIC_001)
    if (ver_is_atleast_magic_001(handle->file->version)) {
        _edn_safe_64 = _endian_encode(stat.ndeletes);
        seq_memcpy(buf + offset, &_edn_safe_64, sizeof(_edn_safe_64), offset);
    }

    // # live nodes
    _edn_safe_64 = _endian_encode(stat.nlivenodes);
    seq_memcpy(buf + offset, &_edn_safe_64,
               sizeof(_edn_safe_64), offset);
    // data size
    _edn_safe_64 = _endian_encode(stat.datasize);
    seq_memcpy(buf + offset, &_edn_safe_64, sizeof(_edn_safe_64), offset);

    // last header bid
    _edn_safe_64 = _endian_encode(handle->last_wal_flush_hdr_bid);
    seq_memcpy(buf + offset, &_edn_safe_64,
               sizeof(handle->last_wal_flush_hdr_bid), offset);
    // kv info offset
    _edn_safe_64 = _endian_encode(handle->kv_info_offset);
    seq_memcpy(buf + offset, &_edn_safe_64,
               sizeof(handle->kv_info_offset), offset);
    // header flags
    _edn_safe_64 = _fdb_export_header_flags(handle);
    _edn_safe_64 = _endian_encode(_edn_safe_64);
    seq_memcpy(buf + offset, &_edn_safe_64,
               sizeof(_edn_safe_64), offset);

    // size of newly compacted target file name
    if (!handle->file->new_filename.empty()) {
        new_filename_len = strlen(handle->file->new_filename.c_str()) + 1;
    }
    _edn_safe_16 = _endian_encode(new_filename_len);
    seq_memcpy(buf + offset, &_edn_safe_16, sizeof(new_filename_len), offset);

    // size of old filename before compaction
    if (!handle->file->old_filename.empty()) {
        old_filename_len = strlen(handle->file->old_filename.c_str()) + 1;
    }
    _edn_safe_16 = _endian_encode(old_filename_len);
    seq_memcpy(buf + offset, &_edn_safe_16, sizeof(old_filename_len), offset);

    if (new_filename_len) {
        seq_memcpy(buf + offset,
                   handle->file->new_filename.c_str(),
                   new_filename_len,
                   offset);
    }

    if (old_filename_len) {
        seq_memcpy(buf + offset,
                   handle->file->old_filename.c_str(),
                   old_filename_len,
                   offset);
    }

    // crc32
    crc = get_checksum(buf, offset, handle->file->crc_mode);
    crc = _endian_encode(crc);
    seq_memcpy(buf + offset, &crc, sizeof(crc), offset);

    return handle->file->update_header(std::span<const uint8_t>(buf, offset),
                                       inc_revnum);
}

static char* _fdb_redirect_header(FileMgr* old_file,
                                  uint8_t* buf,
                                  FileMgr* new_file) {
    uint16_t old_compact_filename_len; // size of existing old_filename in buf
    uint16_t new_compact_filename_len; // size of existing new_filename in buf
    uint16_t new_filename_len = strlen(new_file->filename.c_str()) + 1;
    uint16_t new_filename_len_enc = _endian_encode(new_filename_len);
    uint32_t crc;
    size_t crc_offset;
    size_t new_fnamelen_off = ver_get_new_filename_off(old_file->version);
    size_t new_fname_off = new_fnamelen_off + 4;
    size_t offset = new_fnamelen_off;
    char *old_filename;
    // Read existing DB header's size of newly compacted filename
    seq_memcpy(&new_compact_filename_len, buf + offset, sizeof(uint16_t),
               offset);
    new_compact_filename_len = _endian_decode(new_compact_filename_len);

    // Read existing DB header's size of filename before its compaction
    seq_memcpy(&old_compact_filename_len, buf + offset, sizeof(uint16_t),
               offset);
    old_compact_filename_len = _endian_decode(old_compact_filename_len);

    // Update DB header's size of newly compacted filename to redirected one
    memcpy(buf + new_fnamelen_off, &new_filename_len_enc, sizeof(uint16_t));

    // Copy over existing DB header's old_filename to its new location
    old_filename = (char*)buf + offset + new_filename_len;
    if (new_compact_filename_len != new_filename_len) {
        memmove(old_filename, buf + offset + new_compact_filename_len,
                old_compact_filename_len);
    }
    // Update the DB header's new_filename to the redirected one
    memcpy(buf + new_fname_off, new_file->filename.c_str(), new_filename_len);
    // Compute the DB header's new crc32 value
    crc_offset = new_fname_off + new_filename_len + old_compact_filename_len;
    crc = get_checksum(buf, crc_offset, new_file->crc_mode);
    crc = _endian_encode(crc);
    // Update the DB header's new crc32 value
    memcpy(buf + crc_offset, &crc, sizeof(crc));
    // If the DB header indicated an old_filename, return it
    return old_compact_filename_len ? old_filename : nullptr;
}

static fdb_status fdb_commit_impl(fdb_file_handle* fhandle,
                                  fdb_commit_opt_t opt) {
    if (!fhandle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    return _fdb_commit(fhandle->root, opt,
            !(fhandle->root->config.durability_opt & FDB_DRB_ASYNC));
}

LIBFDB_API
fdb_status fdb_commit(fdb_file_handle* fhandle, fdb_commit_opt_t opt) {
    return fdb_catch_exceptions(
            [&]() { return fdb_commit_impl(fhandle, opt); });
}

fdb_status _fdb_commit(fdb_kvs_handle *handle,
                       fdb_commit_opt_t opt,
                       bool sync)
{
    if (!handle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    uint64_t cur_bmp_revnum;
    fdb_status fs = FDB_RESULT_SUCCESS;
    bool wal_flushed = false;
    bid_t dirty_idtree_root = BLK_NOT_FOUND;
    bid_t dirty_seqtree_root = BLK_NOT_FOUND;
    WalFlushItems flush_items;
    fdb_status wr = FDB_RESULT_SUCCESS;
    LATENCY_STAT_START();

    if (handle->kvs) {
        if (handle->kvs->type == KvsType::Sub) {
            // deny commit on sub handle
            return FDB_RESULT_INVALID_HANDLE;
        }
    }
    if (handle->config.flags & FDB_OPEN_FLAG_RDONLY) {
        return fdb_log(
                &handle->log_callback,
                FDB_RESULT_RONLY_VIOLATION,
                "Warning: Commit is not allowed on the read-only DB file '{}'.",
                handle->file->filename.c_str());
    }

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

fdb_commit_start:
    fdb_check_file_reopen(handle);
    handle->file->lock_writer();
    fdb_sync_db_header(handle);

    if (handle->file->is_rollback_on()) {
        handle->file->unlock_writer();
        handle->release_busy();
        return FDB_RESULT_FAIL_BY_ROLLBACK;
    }

    file_status_t fstatus = handle->file->get_file_status();
    if (fstatus == file_status_t::FILE_REMOVED_PENDING) {
        // we must not commit this file
        // file status was changed by other thread .. start over
        handle->file->unlock_writer();
        goto fdb_commit_start;
    }

    fs = handle->bhandle->end();
    if (fs != FDB_RESULT_SUCCESS) {
        handle->file->unlock_writer();
        handle->release_busy();
        return fs;
    }

    // commit wal
    handle->file->wal->commit(&handle->file->global_txn, &handle->log_callback);

    if (handle->file->wal->get_num_flushable() >
                _fdb_get_wal_threshold(handle) ||
        handle->file->wal->get_dirty_status() == WalDirtyStatus::Pending ||
        opt & FDB_COMMIT_MANUAL_WAL_FLUSH) {
        // wal flush when
        // 1. wal size exceeds threshold
        // 2. wal is already flushed before commit
        //    (in this case, flush the rest of entries)
        // 3. user forces to manually flush wal

        FileMgrDirtyUpdateNode *prev_node = nullptr, *new_node = nullptr;

        _fdb_dirty_update_ready(handle, &prev_node, &new_node,
                                &dirty_idtree_root, &dirty_seqtree_root, false);

        wr = handle->file->wal->flush(handle,
                                      _fdb_wal_flush_func,
                                      _fdb_wal_get_old_offset,
                                      _fdb_wal_flush_seq_purge,
                                      _fdb_wal_flush_kvs_delta_stats,
                                      &flush_items);

        if (wr != FDB_RESULT_SUCCESS) {
            handle->bhandle->clear_dirty_update();
            handle->file->dirty_update_close_node(prev_node);
            handle->file->dirty_update_remove_node(new_node);
            handle->file->unlock_writer();
            handle->release_busy();
            return wr;
        }
        handle->file->wal->set_dirty_status(WalDirtyStatus::Clean);
        wal_flushed = true;

        _fdb_dirty_update_finalize(handle, prev_node, new_node,
                                   &dirty_idtree_root, &dirty_seqtree_root, true);
    }

    // Note: Appending KVS header must be done after flushing WAL
    //       because KVS stats info is updated during WAL flushing.
    if (handle->kvs) {
        // multi KV instance mode .. append up-to-date KV header
        handle->kv_info_offset = fdb_kvs_header_append(handle);
    }

    filemgr_header_revnum_t next_revnum;
    next_revnum = handle->file->get_header_revnum() + 1;

    if (handle->rollback_revnum) {
        // if this commit is called by rollback API,
        // remove all stale-tree entries related to the rollback
        fdb_rollback_stale_blocks(handle, next_revnum);
        handle->rollback_revnum = 0;
    }

    if (wal_flushed) {
        fdb_gather_stale_blocks(handle,
                                next_revnum,
                                handle->last_hdr_bid.load(),
                                handle->kv_info_offset,
                                handle->file->get_seqnum(),
                                std::nullopt,
                                false);
    }

    // Note: Getting header BID must be done after
    //       all other data are written into the file!!
    //       Or, header BID inconsistency will occur (it will
    //       point to wrong block).
    bid_t last_hdr_bid = handle->file->alloc(&handle->log_callback);
    handle->last_hdr_bid.store(last_hdr_bid);
    cur_bmp_revnum = sb_get_bmp_revnum(handle->file);

    if (handle->file->wal->get_dirty_status() == WalDirtyStatus::Clean) {
        // the WAL is empty
        handle->last_wal_flush_hdr_bid = last_hdr_bid;
    }

    // file header should be set after stale-block tree is updated.
    handle->cur_header_revnum = fdb_set_file_header(handle, true);

    // update global_txn's previous header BID
    handle->file->global_txn.prev_hdr_bid = handle->last_hdr_bid;
    // reset TID (this is thread-safe as filemgr_mutex is grabbed)
    handle->file->global_txn.prev_revnum = handle->cur_header_revnum;

    if (handle->file->sb) {
        // sync superblock
        sb_update_header(handle);
        if (sb_check_sync_period(handle) && wal_flushed) {
            SbDecision decision;
            bool block_reclaimed = false;

            decision = sb_check_block_reusing(handle);
            if (decision == SbDecision::Reclaim) {
                // gather reusable blocks
                handle->bhandle->discard_blocks();
                block_reclaimed = sb_reclaim_reusable_blocks(handle);
                if (block_reclaimed) {
                    fs = sb_bmp_append_doc(handle);
                    if (fs != FDB_RESULT_SUCCESS) {
                        handle->file->unlock_writer();
                        handle->release_busy();
                        return fs;
                    }
                }
            } else if (decision == SbDecision::Reserve) {
                // reserve reusable blocks
                handle->bhandle->discard_blocks();
                block_reclaimed = sb_reserve_next_reusable_blocks(handle);
                if (block_reclaimed) {
                    fs = sb_rsv_append_doc(handle);
                    if (fs != FDB_RESULT_SUCCESS) {
                        handle->file->unlock_writer();
                        handle->release_busy();
                        return fs;
                    }
                }
            } else if (decision == SbDecision::Switch) {
                // switch reserved reusable blocks
                handle->bhandle->discard_blocks();
                sb_switch_reserved_blocks(handle->file);
            }
            // header should be updated one more time
            // since block reclaiming or stale block gathering changes root nodes
            // of each tree. but at this time we don't increase header revision number.
            handle->cur_header_revnum = fdb_set_file_header(handle, false);
            sb_update_header(handle);
            sb_sync_circular(handle);
            // reset allocation counter for next reclaim check
            sb_reset_num_alloc(handle);
        } else {
            // update superblock for every commit
            sb_sync_circular(handle);
        }
    }

    // file commit
    fs = handle->file->commit_bid(
            handle->last_hdr_bid, cur_bmp_revnum, sync, &handle->log_callback);
    if (wal_flushed) {
        handle->file->wal->release_flushed_items(&flush_items);
    }

    handle->bhandle->reset_subblock_info();

    handle->dirty_updates = false;
    handle->file->unlock_writer();

    LATENCY_STAT_END(handle->file, FDB_LATENCY_COMMITS);
    handle->op_stats->num_commits.fetch_add(1, std::memory_order_relaxed);
    handle->release_busy();
    return fs;
}

static fdb_status _fdb_commit_and_remove_pending(fdb_kvs_handle* handle,
                                                 FileMgr* old_file,
                                                 FileMgr* new_file) {
    // Note: new_file == handle->file

    bool wal_flushed = false;
    bid_t dirty_idtree_root = BLK_NOT_FOUND;
    bid_t dirty_seqtree_root = BLK_NOT_FOUND;
    WalFlushItems flush_items;
    fdb_status status = FDB_RESULT_SUCCESS;
    FileMgr* very_old_file;

    handle->bhandle->end();

    // sync dirty root nodes
    FileMgrDirtyUpdateNode *prev_node = nullptr, *new_node = nullptr;

    _fdb_dirty_update_ready(handle, &prev_node, &new_node,
                            &dirty_idtree_root, &dirty_seqtree_root, false);

    new_file->wal->commit(&new_file->global_txn, &handle->log_callback);
    if (new_file->wal->get_num_flushable()) {
        // flush wal if not empty
        if (new_file->wal->flush(handle,
                                 _fdb_wal_flush_func,
                                 _fdb_wal_get_old_offset,
                                 _fdb_wal_flush_seq_purge,
                                 _fdb_wal_flush_kvs_delta_stats,
                                 &flush_items) == FDB_RECOVERABLE_ERR) {
            _fdb_invalidate_dbheader(handle);
            return FDB_RECOVERABLE_ERR;
        }
        new_file->wal->set_dirty_status(WalDirtyStatus::Clean);
        wal_flushed = true;
    } else if (new_file->wal->get_size() == 0) {
        // empty WAL
        new_file->wal->set_dirty_status(WalDirtyStatus::Clean);
    }

    _fdb_dirty_update_finalize(handle, prev_node, new_node,
                               &dirty_idtree_root, &dirty_seqtree_root, true);

    // Note: Appending KVS header must be done after flushing WAL
    //       because KVS stats info is updated during WAL flushing.
    if (handle->kvs) {
        // multi KV instance mode .. append up-to-date KV header
        handle->kv_info_offset = fdb_kvs_header_append(handle);
    }

    fdb_gather_stale_blocks(handle,
                            handle->file->get_header_revnum() + 1,
                            handle->file->get_header_bid(),
                            handle->kv_info_offset,
                            handle->file->get_seqnum(),
                            std::nullopt,
                            false);
    handle->last_hdr_bid = new_file->get_next_alloc_block();
    if (new_file->wal->get_dirty_status() == WalDirtyStatus::Clean) {
        // the WAL is empty
        handle->last_wal_flush_hdr_bid = handle->last_hdr_bid;
    }

    // update global_txn's previous header BID
    new_file->global_txn.prev_hdr_bid = handle->last_hdr_bid;
    // file header should be set after stale-block tree is updated.
    handle->cur_header_revnum = fdb_set_file_header(handle, true);
    if (handle->file->sb) {
        // sync superblock
        sb_update_header(handle);
        sb_sync_circular(handle);
    }
    status = new_file->commit(!(handle->config.durability_opt & FDB_DRB_ASYNC),
                              &handle->log_callback);
    if (status != FDB_RESULT_SUCCESS) {
        old_file->unlock_writer();
        old_file->close(0, handle->filename, &handle->log_callback);
        new_file->unlock_writer();
        return status;
    }

    if (wal_flushed) {
        new_file->wal->release_flushed_items(&flush_items);
    }

    Compactor::instance().switch_file(
            old_file, new_file, &handle->log_callback);
    do { // Find all files pointing to old_file and redirect them to new file..
        very_old_file = old_file->search_stale_links();
        if (very_old_file) {
            very_old_file->redirect_old_file(new_file, _fdb_redirect_header);
            very_old_file->commit(
                    !(handle->config.durability_opt & FDB_DRB_ASYNC),
                    &handle->log_callback);
            // I/O errors here are not propogated since this is best-effort
            // Since search_stale_links() will have opened the file
            // we must close it here to ensure decrement of ref counter
            very_old_file->close(
                    1, very_old_file->filename.c_str(), &handle->log_callback);
        }
    } while (very_old_file);

    // Migrate the operational statistics to the new_file, because
    // from this point onward all callers will re-open new_file
    handle->op_stats = old_file->migrate_op_stats(new_file, handle->kvs);
    fdb_assert(handle->op_stats, 0, 0);
    // Migrate latency stats from old file to new file..
    old_file->migrate_latency_stats(new_file);

    // Mark the old file as "remove_pending".
    // Note that a file deletion will be pended until there is no handle
    // referring the file.
    old_file->remove_pending(new_file, &handle->log_callback);
    // This mutex was acquired by the caller (i.e., _fdb_compact_file()).
    old_file->unlock_writer();

    // After compaction is done, we don't need to maintain
    // fhandle list in superblock.
    old_file->fhandle_remove(handle->fhandle);

    // Don't clean up the buffer cache entries for the old file.
    // They will be cleaned up later.
    old_file->close(0, handle->filename, &handle->log_callback);

    handle->bhandle->reset_subblock_info();

    new_file->unlock_writer();

    handle->op_stats->num_compacts.fetch_add(1, std::memory_order_relaxed);

    if (handle->config.compaction_cb &&
        handle->config.compaction_cb_mask & FDB_CS_COMPLETE) {
        handle->release_busy();
        handle->config.compaction_cb(handle->fhandle,
                                     FDB_CS_COMPLETE,
                                     nullptr,
                                     nullptr,
                                     BLK_NOT_FOUND,
                                     BLK_NOT_FOUND,
                                     handle->config.compaction_cb_ctx);
        handle->try_acquire_busy();
    }
    return status;
}

inline int _fdb_cmp_uint64_t(const void* key1, const void* key2) {
    uint64_t a,b;
    // must ensure that key1 and key2 are pointers to uint64_t values
    a = deref64(key1);
    b = deref64(key2);

    return _CMP_U64(a, b);
}

static fdb_status _fdb_move_wal_docs(fdb_kvs_handle* handle,
                                     bid_t start_bid,
                                     bid_t stop_bid,
                                     FileMgr* new_file,
                                     HBTrie* new_trie,
                                     BTree* new_idtree,
                                     BTree* new_seqtree,
                                     BTree* new_staletree,
                                     DocioHandle* new_dhandle,
                                     BTreeBlkHandle* new_bhandle) {
    timestamp_t cur_timestamp;
    fdb_kvs_handle new_handle;
    uint32_t blocksize = handle->file->blocksize;
    uint64_t offset; // starting point
    uint64_t new_offset;
    uint64_t stop_offset = stop_bid * blocksize; // stopping point
    uint64_t n_moved_docs = 0;
    uint64_t filesize = handle->file->get_pos();
    uint64_t doc_scan_limit;
    uint64_t start_bmp_revnum, stop_bmp_revnum;
    uint64_t cur_bmp_revnum = (uint64_t)-1;
    KeyCmpInfo cmp_info;
    fdb_compact_decision decision;
    ErrLogCallback* log_callback;
    fdb_status fs = FDB_RESULT_SUCCESS;

    cur_timestamp = _fdb_get_timestamp();

    if (start_bid == BLK_NOT_FOUND || start_bid == stop_bid) {
        return fs;
    }
    offset = (start_bid + 1) * blocksize;

    // TODO: Need to adapt DocioHandle::read_doc to separate false checksum
    // errors.
    log_callback = handle->dhandle->get_log_callback();
    handle->dhandle->set_log_callback(nullptr);
    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;

    start_bmp_revnum = _fdb_get_bmp_revnum(handle, start_bid);
    stop_bmp_revnum= _fdb_get_bmp_revnum(handle, stop_bid);
    cur_bmp_revnum = start_bmp_revnum;

    do {
        // The fundamental logic is same to that in WAL restore process.
        // Please refer to comments in _fdb_restore_wal().
         if (cur_bmp_revnum == stop_bmp_revnum && offset >= stop_offset) {
             break;
        }
        if (cur_bmp_revnum == stop_bmp_revnum) {
            doc_scan_limit = stop_offset;
        } else {
            doc_scan_limit = filesize;
        }

        if (!handle->dhandle->check_buffer(offset / blocksize,
                                           cur_bmp_revnum)) {
            // not a document block .. move to next block
        } else {
            uint64_t offset_original = offset;
            do {
                fdb_doc wal_doc;
                uint8_t deleted;
                DocioObject doc;
                uint64_t _offset;
                memset(&doc, 0, sizeof(doc));
                auto read_res = handle->dhandle->read_doc(offset, &doc, true);
                if (!read_res) {
                    // Read error
                    free(doc.key);
                    free(doc.meta);
                    free(doc.body);
                    if (ver_non_consecutive_doc(handle->file->version)) {
                        // Since MAGIC_002: should terminate the compaction.
                        return read_res.error();
                    }
                    // MAGIC_000, 001: due to garbage (allocated but not
                    // written) block, false alarm should be tolerable.
                    break;
                }
                _offset = *read_res;
                if (_offset == 0 ||
                    (!doc.key && !(doc.length.flag & DOCIO_TXN_COMMITTED))) {
                    // No more documents in this block, break and move to the next block
                    free(doc.key);
                    free(doc.meta);
                    free(doc.body);
                    break;
                }
                // check if the doc is transactional or not, and
                // also check if the doc contains system info
                if (doc.length.flag & DOCIO_TXN_DIRTY ||
                    doc.length.flag & DOCIO_SYSTEM) {
                    // skip transactional document or system document
                    free(doc.key);
                    free(doc.meta);
                    free(doc.body);
                    offset = _offset;
                    continue;
                    // do not break.. read next doc
                }
                if (doc.length.flag & DOCIO_TXN_COMMITTED) {
                    // commit mark .. read the previously skipped doc
                    auto committed_res = handle->dhandle->read_doc(
                            doc.doc_offset, &doc, true);
                    if (!committed_res ||
                        *committed_res == 0) { // doc read error
                        // Should terminate the compaction
                        free(doc.key);
                        free(doc.meta);
                        free(doc.body);
                        return !committed_res ? committed_res.error()
                                              : FDB_RESULT_KEY_NOT_FOUND;
                    }
                    _offset = *committed_res;
                }

                // If a rollback was requested on this file, skip
                // any db items written past the rollback point
                if (!handle->kvs) {
                    if (doc.seqnum > handle->seqnum) {
                        free(doc.key);
                        free(doc.meta);
                        free(doc.body);
                        offset = _offset;
                        continue;
                    }
                } else {
                    // check seqnum before insert
                    fdb_kvs_id_t kv_id;
                    fdb_seqnum_t kv_seqnum;
                    buf2kvid(handle->config.chunksize, doc.key, &kv_id);

                    kv_seqnum = fdb_kvs_get_seqnum(handle->file, kv_id);
                    // Only pick up items written before any rollback
                    if (doc.seqnum > kv_seqnum) {
                        free(doc.key);
                        free(doc.meta);
                        free(doc.body);
                        offset = _offset;
                        continue;
                    }
                }
                deleted = doc.length.flag & DOCIO_DELETED;
                wal_doc.keylen = doc.length.keylen;
                wal_doc.metalen = doc.length.metalen;
                wal_doc.bodylen = doc.length.bodylen;
                wal_doc.key = doc.key;
                wal_doc.meta = doc.meta;
                wal_doc.seqnum = doc.seqnum;
                wal_doc.deleted = deleted;
                wal_doc.size_ondisk = _fdb_get_docsize(doc.length);
                // If user has specified a callback for move doc then
                // the decision on to whether or not the document is moved
                // into new file will rest completely on the return value
                // from the callback
                if (handle->config.compaction_cb &&
                    handle->config.compaction_cb_mask & FDB_CS_MOVE_DOC) {
                    size_t key_offset;
                    const char *kvs_name = _fdb_kvs_extract_name_off(handle,
                                                   wal_doc.key, &key_offset);
                    wal_doc.keylen -= key_offset;
                    wal_doc.key = (void *)((uint8_t*)wal_doc.key + key_offset);
                    handle->release_busy();
                    decision = handle->config.compaction_cb(
                               handle->fhandle, FDB_CS_MOVE_DOC,
                               kvs_name, &wal_doc, offset, BLK_NOT_FOUND,
                               handle->config.compaction_cb_ctx);
                    handle->try_acquire_busy();
                    wal_doc.key = (void *)((uint8_t*)wal_doc.key - key_offset);
                    wal_doc.keylen += key_offset;
                } else {
                    // compare timestamp
                    if (!deleted ||
                        (cur_timestamp < doc.timestamp +
                         handle->config.purging_interval &&
                         deleted)) {
                        // re-write the document to new file when
                        // 1. the document is not deleted
                        // 2. the document is logically deleted but
                        //    its timestamp isn't overdue
                        decision = FDB_CS_KEEP_DOC;
                    } else {
                        decision = FDB_CS_DROP_DOC;
                    }
                }
                if (decision == FDB_CS_KEEP_DOC) {
                    // Re-Write Document to new_file based on decision above
                    auto app_res = new_dhandle->append_doc(&doc, deleted);
                    if (!app_res) {
                        free(doc.key);
                        free(doc.meta);
                        free(doc.body);
                        return FDB_RESULT_WRITE_FAIL;
                    }
                    new_offset = *app_res;
                } else {
                    new_offset = BLK_NOT_FOUND;
                }

                new_file->wal->insert(&new_file->global_txn,
                                      &cmp_info,
                                      &wal_doc,
                                      new_offset,
                                      WalInsertBy::WAL_INS_COMPACT_PHASE1);

                n_moved_docs++;
                free(doc.key);
                free(doc.meta);
                free(doc.body);
                offset = _offset;
            } while (offset + sizeof(DocioLength) < doc_scan_limit);

            // Due to non-consecutive doc blocks, offset value may decrease
            // and cause an infinite loop. To avoid this issue, we have to
            // restore the last offset value if offset value is decreased.
            if (offset < offset_original) {
                offset = offset_original;
            }
        }

        offset = ((offset / blocksize) + 1) * blocksize;
        if (ver_superblock_support(handle->file->version) &&
            offset >= filesize && cur_bmp_revnum < stop_bmp_revnum) {
            // circular scan
            offset = blocksize * handle->file->sb->config->num_sb;
            cur_bmp_revnum++;
        }
    } while(true);

    // wal flush into new file so all documents are reflected in its main index
    if (n_moved_docs) {
        WalFlushItems flush_items;
        new_handle.shallow_copy_from(*handle);
        new_handle.file = new_file;
        new_handle.trie = new_trie;
        if (handle->kvs) {
            new_handle.seqtrie = (HBTrie*)new_seqtree;
        } else {
            new_handle.seqtree = new_seqtree;
        }
        new_handle.staletree = new_staletree;
        new_handle.dhandle = new_dhandle;
        new_handle.bhandle = new_bhandle;

        if (new_file->wal->flush(&new_handle,
                                 _fdb_wal_flush_func,
                                 _fdb_wal_get_old_offset,
                                 _fdb_wal_flush_seq_purge,
                                 _fdb_wal_flush_kvs_delta_stats,
                                 &flush_items) == FDB_RECOVERABLE_ERR) {
            _fdb_invalidate_dbheader(handle);
            return FDB_RECOVERABLE_ERR;
        }
        new_file->wal->set_dirty_status(WalDirtyStatus::Pending);
        new_file->wal->release_flushed_items(&flush_items);
    }

    handle->dhandle->set_log_callback(log_callback);
    return fs;
}

static uint64_t _fdb_calculate_throttling_delay(
        uint64_t n_moved_docs, std::chrono::steady_clock::time_point start) {
    uint64_t elapsed_us, delay_us;

    if (n_moved_docs == 0) {
        return 0;
    }

    elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                         std::chrono::steady_clock::now() - start)
                         .count();
    // Set writer's delay = 2x of compactor's delay per doc
    // For example,
    // 1) if compactor's speed is 10,000 docs/sec,
    // 2) then the average delay per doc is 100 us.
    // 3) In this case, we set the writer sleep delay to 200 (= 2*100) us.
    // To avoid quick fluctuation of writer's delay,
    // we use the entire average speed of compactor, not an instant speed.
    delay_us = elapsed_us * 2 / n_moved_docs;
    if (delay_us > 1000) { // Limit the max delay to 1ms
        delay_us = 1000;
    }

    return delay_us;
}

inline void _fdb_adjust_prob(size_t cur_ratio, size_t* prob, size_t max_prob) {
    if (cur_ratio < FDB_COMP_RATIO_MIN) {
        // writer is slower than the minimum speed
        // decrease the probability variable
        if ((*prob) >= FDB_COMP_PROB_UNIT_DEC) {
            (*prob) -= FDB_COMP_PROB_UNIT_DEC;
        } else {
            *prob = 0;
        }
    }

    if (cur_ratio > FDB_COMP_RATIO_MAX) {
        // writer is faster than the maximum speed
        if (cur_ratio > 200) {
            // writer is at least twice faster than compactor!
            // double the probability variable
            if (*prob == 0) {
                *prob = FDB_COMP_PROB_UNIT_INC;
            }
            (*prob) += (*prob);
        } else {
            // increase the probability variable
            (*prob) += FDB_COMP_PROB_UNIT_INC;
        }

        if (*prob > max_prob) {
            *prob = max_prob;
        }
    }
}

inline void _fdb_update_block_distance(bid_t writer_curr_bid,
                                       bid_t compactor_curr_bid,
                                       bid_t* writer_prev_bid,
                                       bid_t* compactor_prev_bid,
                                       size_t* prob,
                                       size_t max_prob) {
    bid_t writer_bid_gap = writer_curr_bid - (*writer_prev_bid);
    bid_t compactor_bid_gap = compactor_curr_bid - (*compactor_prev_bid);

    if (compactor_bid_gap) {
        // throughput ratio of writer / compactor (percentage)
        size_t cur_ratio = writer_bid_gap*100 / compactor_bid_gap;
        // adjust probability
        _fdb_adjust_prob(cur_ratio, prob, max_prob);
    }
    *writer_prev_bid = writer_curr_bid;
    *compactor_prev_bid = compactor_curr_bid;
}

static fdb_status _fdb_compact_move_docs(fdb_kvs_handle* handle,
                                         FileMgr* new_file,
                                         HBTrie* new_trie,
                                         BTree* new_idtree,
                                         BTree* new_seqtree,
                                         BTree* new_staletree,
                                         DocioHandle* new_dhandle,
                                         BTreeBlkHandle* new_bhandle,
                                         size_t* prob) {
    uint8_t deleted;
    uint64_t window_size;
    uint64_t offset;
    uint64_t old_offset, new_offset;
    uint64_t n_moved_docs;
    size_t i, j, c, count, rv;
    size_t offset_array_max;
    HBTrieResult hr;
    HBTrieIterator it;
    KeyCmpInfo cmp_info;
    fdb_doc wal_doc;
    fdb_kvs_handle new_handle;
    timestamp_t cur_timestamp;
    fdb_status fs = FDB_RESULT_SUCCESS;

    bid_t compactor_curr_bid, writer_curr_bid;
    bid_t compactor_prev_bid, writer_prev_bid;
    bool locked = false;

    compactor_prev_bid = 0;
    writer_prev_bid = handle->file->get_pos() / handle->file->config->blocksize;

    if (handle->config.compaction_cb &&
        handle->config.compaction_cb_mask & FDB_CS_BEGIN) {
        handle->release_busy();
        handle->config.compaction_cb(handle->fhandle,
                                     FDB_CS_BEGIN,
                                     nullptr,
                                     nullptr,
                                     0,
                                     0,
                                     handle->config.compaction_cb_ctx);
        handle->try_acquire_busy();
    }

    cur_timestamp = _fdb_get_timestamp();
    const auto start_time = std::chrono::steady_clock::now();

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;

    new_handle.shallow_copy_from(*handle);
    new_handle.file = new_file;
    new_handle.trie = new_trie;
    if (handle->kvs) {
        new_handle.seqtrie = (HBTrie*)new_seqtree;
    } else {
        new_handle.seqtree = new_seqtree;
    }
    new_handle.staletree = new_staletree;
    new_handle.dhandle = new_dhandle;
    new_handle.bhandle = new_bhandle;

    // 1/10 of the block cache size or
    // if block cache is disabled, set to the minimum size
    window_size = handle->config.buffercache_size / 10;
    if (window_size < FDB_COMP_BUF_MINSIZE) {
        window_size = FDB_COMP_BUF_MINSIZE;
    } else if (window_size > FDB_COMP_BUF_MAXSIZE) {
        window_size = FDB_COMP_BUF_MAXSIZE;
    }
    fdb_file_info db_info;
    if (fdb_get_file_info(handle->fhandle, &db_info) == FDB_RESULT_SUCCESS) {
        uint64_t doc_offset_mem = db_info.doc_count * sizeof(uint64_t);
        if (doc_offset_mem < window_size) {
            // Offsets of all the docs can be sorted with the buffer whose size
            // is num_of_docs * sizeof(offset)
            window_size = doc_offset_mem < FDB_COMP_BUF_MINSIZE ?
                FDB_COMP_BUF_MINSIZE : doc_offset_mem;
        }
    }

    offset_array_max = window_size / sizeof(uint64_t);
    std::unique_ptr<uint64_t[]> offset_array;
    do {
        offset_array.reset(new (std::nothrow) uint64_t[offset_array_max]);
        if (!offset_array) {
            // Allocation failed.
            if (offset_array_max > FDB_COMP_WINDOW_MINSIZE) {
                // Retry with reduced array size.
                offset_array_max /= 2;
            } else {
                // Cannot reduce more.
                return FDB_RESULT_ALLOC_FAIL;
            }
        }
    } while (!offset_array);

    uint64_t doc_array_size = FDB_COMP_BATCHSIZE;
    std::unique_ptr<DocioObject[]> doc;
    do {
        doc.reset(new (std::nothrow) DocioObject[doc_array_size]{});
        if (!doc) {
            // Allocation failed.
            if (doc_array_size > FDB_COMP_BATCHSIZE_MIN) {
                // Retry with reduced array size.
                doc_array_size /= 2;
            } else {
                // Cannot reduce more.
                return FDB_RESULT_ALLOC_FAIL;
            }
        }
    } while (!doc);

    c = count = n_moved_docs = old_offset = new_offset = 0;

    hr = it.init(handle->trie, nullptr, 0);
    if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
        _fdb_invalidate_dbheader(handle);
        return FDB_RECOVERABLE_ERR;
    }

    while (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
        hr = it.next_value_only((void*)&offset);
        fs = handle->bhandle->end();
        if (fs != FDB_RESULT_SUCCESS) {
            break;
        }
        offset = _endian_decode(offset);

        if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            // add to offset array
            offset_array[c] = offset;
            c++;
        }

        // if array exceeds the threshold, OR
        // there's no next item (hr == HBTrieResult::HBTRIE_RESULT_FAIL),
        // sort and move the documents in the array
        if (c >= offset_array_max ||
            (c > 0 && hr != HBTrieResult::HBTRIE_RESULT_SUCCESS)) {
            // Sort offsets to minimize random accesses.
            qsort(offset_array.get(), c, sizeof(uint64_t), _fdb_cmp_uint64_t);

            // 1) read all documents in offset_array, and
            // 2) move them into the new file.
            // 3) flush WAL periodically
            i = 0;
            do {
                // === read docs from the old file ===
                size_t start_idx = i;
                size_t num_batch_reads = handle->dhandle->batch_read_docs(
                        std::span<const uint64_t>(&offset_array[start_idx],
                                                  c - start_idx),
                        std::span<DocioObject>(doc.get(), doc_array_size),
                        FDB_COMP_MOVE_UNIT,
                        doc_array_size,
                        false);
                i += num_batch_reads;

                // === write docs into the new file ===
                for (j=0; j<num_batch_reads; ++j) {
                    fdb_compact_decision decision;
                    if (!doc[j].key) {
                        continue;
                    }

                    deleted = doc[j].length.flag & DOCIO_DELETED;
                    wal_doc.keylen = doc[j].length.keylen;
                    wal_doc.metalen = doc[j].length.metalen;
                    wal_doc.bodylen = doc[j].length.bodylen;
                    wal_doc.key = doc[j].key;
                    wal_doc.seqnum = doc[j].seqnum;
                    wal_doc.deleted = deleted;
                    wal_doc.meta = doc[j].meta;

                    // If user has specified a callback for move doc then
                    // the decision on to whether or not the document is moved
                    // into new file will rest completely on the return value
                    // from the callback
                    if (handle->config.compaction_cb &&
                        handle->config.compaction_cb_mask & FDB_CS_MOVE_DOC) {
                        size_t key_offset;
                        const char *kvs_name = _fdb_kvs_extract_name_off(handle,
                                                      wal_doc.key, &key_offset);
                        wal_doc.keylen -= key_offset;
                        wal_doc.key = (void *)((uint8_t*)wal_doc.key
                                    + key_offset);
                        handle->release_busy();
                        decision = handle->config.compaction_cb(
                                   handle->fhandle, FDB_CS_MOVE_DOC,
                                   kvs_name, &wal_doc,
                                   offset_array[start_idx + j],
                                   BLK_NOT_FOUND,
                                   handle->config.compaction_cb_ctx);
                        handle->try_acquire_busy();
                        wal_doc.key = (void *)((uint8_t*)wal_doc.key
                                    - key_offset);
                        wal_doc.keylen += key_offset;
                    } else {
                        // compare timestamp
                        if (!deleted ||
                            (cur_timestamp < doc[j].timestamp +
                             handle->config.purging_interval &&
                             deleted)) {
                            // re-write the document to new file when
                            // 1. the document is not deleted
                            // 2. the document is logically deleted but
                            //    its timestamp isn't overdue
                            decision = FDB_CS_KEEP_DOC;
                        } else {
                            decision = FDB_CS_DROP_DOC;
                        }
                    }
                    if (decision == FDB_CS_KEEP_DOC) {
                        new_offset = new_dhandle->append_doc(&doc[j], deleted)
                                             .value_or(BLK_NOT_FOUND);
                        old_offset = offset_array[start_idx + j];

                        wal_doc.body = doc[j].body;
                        wal_doc.size_ondisk= _fdb_get_docsize(doc[j].length);
                        wal_doc.offset = new_offset;

                        new_file->wal->insert(
                                &new_file->global_txn,
                                &cmp_info,
                                &wal_doc,
                                new_offset,
                                WalInsertBy::WAL_INS_COMPACT_PHASE1);
                        n_moved_docs++;
                    }
                    free(doc[j].key);
                    free(doc[j].meta);
                    free(doc[j].body);
                    doc[j].key = doc[j].meta = doc[j].body = nullptr;
                }

                if (handle->config.compaction_cb &&
                    handle->config.compaction_cb_mask & FDB_CS_BATCH_MOVE) {
                    handle->release_busy();
                    handle->config.compaction_cb(
                            handle->fhandle,
                            FDB_CS_BATCH_MOVE,
                            nullptr,
                            nullptr,
                            old_offset,
                            new_offset,
                            handle->config.compaction_cb_ctx);
                    handle->try_acquire_busy();
                }

                // === flush WAL entries by compactor ===
                if (new_file->wal->get_num_flushable() > 0) {
                    uint64_t delay_us;
                    delay_us = _fdb_calculate_throttling_delay(n_moved_docs,
                                                               start_time);

                    // Note that we don't need to grab a lock on the new file
                    // during the compaction because the new file is only accessed
                    // by the compactor.
                    // However, we intentionally try to slow down the normal writer if
                    // the compactor can't catch up with the writer. This is a
                    // short-term approach and we plan to address this issue without
                    // sacrificing the writer's performance soon.
                    rv = (size_t)random(100);
                    if (rv < *prob) {
                        // Set the sleep time for the normal writer
                        // according to the current speed of compactor
                        handle->file->set_throttling_delay(delay_us);
                        locked = true;
                    } else {
                        locked = false;
                    }
                    WalFlushItems flush_items;
                    new_file->wal->flush_by_compactor(
                            &new_handle,
                            _fdb_wal_flush_func,
                            _fdb_wal_get_old_offset,
                            _fdb_wal_flush_seq_purge,
                            _fdb_wal_flush_kvs_delta_stats,
                            &flush_items);
                    new_file->wal->set_dirty_status(WalDirtyStatus::Pending);
                    new_file->wal->release_flushed_items(&flush_items);
                    if (locked) {
                        handle->file->set_throttling_delay(0);
                    }

                    if (handle->config.compaction_cb &&
                        handle->config.compaction_cb_mask & FDB_CS_FLUSH_WAL) {
                        handle->release_busy();
                        handle->config.compaction_cb(
                                handle->fhandle,
                                FDB_CS_FLUSH_WAL,
                                nullptr,
                                nullptr,
                                old_offset,
                                new_offset,
                                handle->config.compaction_cb_ctx);
                        handle->try_acquire_busy();
                    }
                }

                writer_curr_bid = handle->file->get_pos() /
                                  handle->file->config->blocksize;
                compactor_curr_bid =
                        new_file->get_pos() / new_file->config->blocksize;
                _fdb_update_block_distance(writer_curr_bid, compactor_curr_bid,
                                           &writer_prev_bid,
                                           &compactor_prev_bid,
                                           prob,
                                           handle->config.max_writer_lock_prob);

                // If the rollback operation is issued, abort the compaction task.
                if (handle->file->is_rollback_on()) {
                    fs = FDB_RESULT_FAIL_BY_ROLLBACK;
                    break;
                }
                if (handle->file->is_compaction_cancellation_requested()) {
                    fs = FDB_RESULT_COMPACTION_CANCELLATION;
                    break;
                }

                // repeat until no more offset in the offset_array
            } while (i < c);
            // reset offset_array
            c = 0;
        }
        if (fs != FDB_RESULT_SUCCESS) {
            break;
        }
    }

    it.reset();

    if (handle->config.compaction_cb &&
        handle->config.compaction_cb_mask & FDB_CS_END) {
        handle->release_busy();
        handle->config.compaction_cb(handle->fhandle,
                                     FDB_CS_END,
                                     nullptr,
                                     nullptr,
                                     old_offset,
                                     new_offset,
                                     handle->config.compaction_cb_ctx);
        handle->try_acquire_busy();
    }

    return fs;
}

static fdb_status _fdb_compact_move_docs_upto_marker(
        fdb_kvs_handle* rhandle,
        FileMgr* new_file,
        HBTrie* new_trie,
        BTree* new_idtree,
        BTree* new_seqtree,
        BTree* new_staletree,
        DocioHandle* new_dhandle,
        BTreeBlkHandle* new_bhandle,
        bid_t marker_bid,
        bid_t last_hdr_bid,
        fdb_seqnum_t last_seq,
        size_t* prob) {
    bid_t old_hdr_bid = 0;
    fdb_seqnum_t old_seqnum = 0;
    filemgr_header_revnum_t old_hdr_revnum = 0;
    filemgr_header_revnum_t last_hdr_revnum, marker_revnum;
    filemgr_header_revnum_t last_wal_hdr_revnum;
    ErrLogCallback* log_callback = &rhandle->log_callback;
    uint64_t version = 0;
    fdb_status fs;

    last_hdr_revnum = _fdb_get_header_revnum(rhandle, last_hdr_bid);
    marker_revnum = _fdb_get_header_revnum(rhandle, marker_bid);
    if (last_hdr_revnum == 0 || marker_revnum == 0){
        return FDB_RESULT_NO_DB_INSTANCE;
    }

    if (last_hdr_revnum < marker_revnum) {
        return FDB_RESULT_NO_DB_INSTANCE;
    }
    if (last_hdr_bid == marker_bid) {
        // compact_upto marker is the same as the latest commit header.
        return _fdb_compact_move_docs(rhandle,
                                      new_file,
                                      new_trie,
                                      new_idtree,
                                      new_seqtree,
                                      new_staletree,
                                      new_dhandle,
                                      new_bhandle,
                                      prob);
    }

    old_hdr_bid = last_hdr_bid;
    old_seqnum = last_seq;
    old_hdr_revnum = last_hdr_revnum;

    while (marker_revnum < old_hdr_revnum) {
        auto prev = rhandle->file->fetch_prev_header(
                old_hdr_bid, nullptr, log_callback);
        if (!prev) { // LCOV_EXCL_START
            return FDB_RESULT_READ_FAIL;
        } // LCOV_EXCL_STOP
        old_hdr_bid = prev->bid;
        old_seqnum = prev->seqnum;
        old_hdr_revnum = prev->revnum;
        version = prev->version;

        if (rhandle->config.block_reusing_threshold > 0 &&
            rhandle->config.block_reusing_threshold < 100) {
            // block reuse is enabled
            if (old_hdr_revnum < sb_get_min_live_revnum(rhandle->file)) {
                // gone past the last live header
                return FDB_RESULT_NO_DB_INSTANCE;
            }
        } else {
            // block reuse is disabled
            if (old_hdr_bid < marker_bid) {
                // gone past the snapshot marker
                return FDB_RESULT_NO_DB_INSTANCE;
            }
        }
    }

    // First, move all the docs belonging to a given marker to the new file.
    fdb_kvs_handle handle{}, new_handle;
    SnapHandle shandle{};
    KvsInfo kvs{};
    fdb_kvs_config kvs_config = rhandle->kvs_config;
    fdb_config config = rhandle->config;
    FileMgr* file = rhandle->file;
    bid_t last_wal_hdr_bid;

    // Setup a temporary handle to look like a snapshot of the old_file
    // at the compaction marker.
    handle.last_hdr_bid = old_hdr_bid; // Fast rewind on open
    handle.max_seqnum = FDB_SNAPSHOT_INMEM; // Prevent WAL restore on open
    handle.shandle = &shandle;
    handle.fhandle = rhandle->fhandle;
    handle.handle_busy.store(false);
    if (rhandle->kvs) {
        handle.kvs = &kvs;
        _fdb_kvs_init_root(&handle, file);
    }
    handle.log_callback = *log_callback;
    handle.config = config;
    handle.kvs_config = kvs_config;
    handle.cur_header_revnum = old_hdr_revnum;

    config.flags |= FDB_OPEN_FLAG_RDONLY;
    // do not perform compaction for snapshot
    config.compaction_mode = FDB_COMPACTION_MANUAL;
    if (rhandle->kvs) {
        // sub-handle in multi KV instance mode
        fs = _fdb_kvs_open(nullptr,
                           &config,
                           &kvs_config,
                           file,
                           file->filename.c_str(),
                           nullptr,
                           &handle);
    } else {
        fs = _fdb_open(
                &handle, file->filename.c_str(), FilenameMode::Actual, &config);
    }
    if (fs != FDB_RESULT_SUCCESS) {
        return fs;
    }

    // Set the old_file's sequence numbers into the header of a new_file
    // so they gets migrated correctly for the fdb_set_file_header below.
    new_file->set_seqnum(old_seqnum);
    if (rhandle->kvs) {
        // Copy the old file's sequence numbers to the new file.
        fdb_kvs_header_read(new_file->kv_header, handle.dhandle,
                            handle.kv_info_offset, version, true);
        // Reset KV stats as they are updated while moving documents below.
        fdb_kvs_header_reset_all_stats(new_file);
    }

    // Move all docs from old file to new file
    fs = _fdb_compact_move_docs(&handle,
                                new_file,
                                new_trie,
                                new_idtree,
                                new_seqtree,
                                new_staletree,
                                new_dhandle,
                                new_bhandle,
                                prob);
    if (fs != FDB_RESULT_SUCCESS) {
        handle.bhandle->end();
        _fdb_close(&handle);
        return fs;
    }

    // Restore docs between [last WAL flush header] ~ [compact_upto marker]
    last_wal_hdr_bid = handle.last_wal_flush_hdr_bid;
    if (last_wal_hdr_bid == BLK_NOT_FOUND) {
        // WAL has not been flushed ever
        last_wal_hdr_bid = 0; // scan from the beginning
        last_wal_hdr_revnum = 0;
    } else {
        last_wal_hdr_revnum = _fdb_get_header_revnum(rhandle, last_wal_hdr_bid);
    }

    if (last_wal_hdr_revnum < old_hdr_revnum) {
        fs = _fdb_move_wal_docs(&handle,
                                last_wal_hdr_bid,
                                old_hdr_bid,
                                new_file, new_trie, new_idtree,
                                new_seqtree, new_staletree,
                                new_dhandle,
                                new_bhandle);
        if (fs != FDB_RESULT_SUCCESS) {
            handle.bhandle->end();
            _fdb_close(&handle);
            return fs;
        }
    }

    // Note that WAL commit and flush are already done in fdb_compact_move_docs() AND
    // fdb_move_wal_docs().
    new_file->wal->set_dirty_status(WalDirtyStatus::Clean);

    // Write the new file's pending B+tree blocks before its header is
    // written. They are normally written when the WAL is flushed, but if
    // no documents were moved (e.g. the marker is before the first
    // document), the blocks allocated for the roots of the new trees are
    // still pending. After the commit they would no longer be writable,
    // and every later update of the new file's index would fail.
    fs = new_bhandle->end();
    if (fs != FDB_RESULT_SUCCESS) {
        handle.bhandle->end();
        _fdb_close(&handle);
        return fs;
    }

    // Initialize a KVS handle for a new file.
    new_handle.shallow_copy_from(handle);
    new_handle.file = new_file;
    new_handle.dhandle = new_dhandle;
    new_handle.bhandle = new_bhandle;
    new_handle.trie = new_trie;
    new_handle.kv_info_offset = BLK_NOT_FOUND;

    // Note: Appending KVS header must be done after flushing WAL
    //       because KVS stats info is updated during WAL flushing.
    if (new_handle.kvs) {
        // multi KV instance mode .. append up-to-date KV header
        new_handle.kv_info_offset = fdb_kvs_header_append(&new_handle);
        new_handle.seqtrie = (HBTrie*)new_seqtree;
    } else {
        new_handle.seqtree = new_seqtree;
    }
    new_handle.staletree = new_staletree;

    new_handle.last_hdr_bid = new_handle.file->get_next_alloc_block();
    new_handle.last_wal_flush_hdr_bid = new_handle.last_hdr_bid; // WAL was flushed
    new_handle.cur_header_revnum = fdb_set_file_header(&new_handle, true);

    // Commit a new file.
    fs = new_handle.file->commit(false, // asynchronous commit is ok
                                 log_callback);
    handle.bhandle->end();
    new_handle.bhandle->reset_subblock_info();

    handle.shandle = nullptr;
    _fdb_close(&handle);
    return fs;
}

/**
 * Get the sequence numbers of the KV stores (except the default one) in
 * the in-memory KV header of the given file.
 */
static std::map<fdb_kvs_id_t, fdb_seqnum_t> _fdb_get_kvs_seqnums(
        FileMgr* file) {
    std::map<fdb_kvs_id_t, fdb_seqnum_t> seqnums;
    KvsHeader* kv_header = file->kv_header;
    if (kv_header == nullptr) {
        return seqnums;
    }
    std::scoped_lock kv_header_guard(kv_header->mutex);
    for (AvlNode* a = avl_first(kv_header->idx_id); a; a = avl_next(a)) {
        auto* node = _get_entry(a, KvsNode, avl_id);
        seqnums[node->id] = node->seqnum;
    }
    return seqnums;
}

/**
 * Replace the index roots of a KV store in the new file of
 * fdb_compact_upto() by the given ones (BLK_NOT_FOUND for an empty KV
 * store), as fdb_rollback() does in the old file.
 */
static fdb_status _fdb_compact_reset_kvs_roots(fdb_kvs_handle* new_handle,
                                               fdb_kvs_id_t kv_id,
                                               bid_t trie_root,
                                               bid_t seq_root) {
    if (!new_handle->kvs) {
        // single KV store: the roots of the file's indexes
        new_handle->trie->root_bid = trie_root;
        if (new_handle->config.seqtree_opt == FDB_SEQTREE_USE) {
            BTree* seqtree = new_handle->seqtree;
            BTreeResult br;
            if (seq_root == BLK_NOT_FOUND) {
                br = seqtree->init(new_handle->bhandle,
                                   seqtree->blk_ops,
                                   seqtree->kv_ops,
                                   seqtree->blksize,
                                   seqtree->ksize,
                                   seqtree->vsize,
                                   0x0,
                                   nullptr);
            } else {
                br = seqtree->init_from_bid(new_handle->bhandle,
                                            seqtree->blk_ops,
                                            seqtree->kv_ops,
                                            seqtree->blksize,
                                            seq_root);
            }
            if (br != BTreeResult::BTREE_RESULT_SUCCESS) {
                return FDB_RESULT_COMPACTION_FAIL;
            }
        }
        return new_handle->bhandle->end();
    }

    // multi KV instance mode: the KV store's sub-trees in the HB+tries,
    // read from (a copy of) the tries with the given roots
    const auto replace = [&](HBTrie* trie, size_t keylen, bid_t root) {
        std::vector<uint8_t> kv_id_buf(keylen);
        kvid2buf(keylen, kv_id, kv_id_buf.data());
        bid_t sub_root = BLK_NOT_FOUND;
        HBTrieResult hr = HBTrieResult::HBTRIE_RESULT_FAIL;
        if (root != BLK_NOT_FOUND) {
            HBTrie old_trie(*trie);
            old_trie.root_bid = root;
            hr = old_trie.find_partial(kv_id_buf.data(), keylen, &sub_root);
        }
        if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            return FDB_RECOVERABLE_ERR;
        }
        if (hr == HBTrieResult::HBTRIE_RESULT_SUCCESS) {
            bid_t dummy;
            hr = trie->insert_partial(
                    kv_id_buf.data(), keylen, &sub_root, &dummy);
        } else {
            // the KV store was empty
            hr = trie->remove_partial(kv_id_buf.data(), keylen);
        }
        if (hr == HBTrieResult::HBTRIE_CORRUPTED_RECOVERING_ERR) {
            return FDB_RECOVERABLE_ERR;
        }
        return new_handle->bhandle->end();
    };
    fdb_status fs =
            replace(new_handle->trie, new_handle->trie->chunksize, trie_root);
    if (fs == FDB_RESULT_SUCCESS &&
        new_handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        fs = replace(new_handle->seqtrie, sizeof(fdb_kvs_id_t), seq_root);
    }
    return fs;
}

/**
 * Replay a rollback of a KV store found in the delta phase of
 * fdb_compact_upto() in the new file.
 *
 * fdb_rollback() doesn't remove anything from the file: it replaces the
 * index roots of the KV store by those of the newest earlier commit
 * header where its sequence number is the requested one, and commits.
 * The documents written to the KV store after that header stay in the
 * file, and the delta phase moves them to the new file as well. Do what
 * fdb_rollback() did in the new file (which has a copy of every commit
 * header since the compaction marker): replace the KV store's index
 * roots (and its stats) by those of the newest commit header in the new
 * file where its sequence number is the given one. That also drops the
 * documents of the KV store moved after that header.
 *
 * A rollback to sequence number 0 empties the KV store.
 *
 * @param new_handle The handle on the new file.
 * @param kv_id The ID of the KV store which was rolled back.
 * @param seqnum The sequence number it was rolled back to.
 * @param log_callback The log callback.
 * @param revnum Set to the revision number of the commit header whose
 *        index roots were restored (0 for a rollback to 0). The index
 *        nodes which are live again may have been recorded as stale since
 *        then; the caller must drop those records (as fdb_rollback() does),
 *        or the blocks are reused.
 * @return FDB_RESULT_SUCCESS, or FDB_RESULT_COMPACTION_FAIL if the commit
 *         header isn't in the new file (it's older than the compaction
 *         marker).
 */
static fdb_status _fdb_compact_replay_rollback(
        fdb_kvs_handle* new_handle,
        fdb_kvs_id_t kv_id,
        fdb_seqnum_t seqnum,
        ErrLogCallback* log_callback,
        filemgr_header_revnum_t* revnum) {
    FileMgr* new_file = new_handle->file;
    *revnum = 0;
    KvsStat stat{};
    bid_t trie_root = BLK_NOT_FOUND;
    bid_t seq_root = BLK_NOT_FOUND;

    if (seqnum != 0) {
        std::vector<uint8_t> hdr_buf(new_file->blocksize);
        std::optional<FileMgrHeaderInfo> header;
        if (auto latest = new_file->fetch_header(
                    new_file->get_header_bid(), hdr_buf.data(), log_callback)) {
            header = *latest;
        }
        bool found = false;
        while (header && header->len && !found) {
            bid_t stale_root;
            uint64_t ndocs, ndeletes, nlivenodes, datasize, dummy64;
            uint64_t kv_info_offset, header_flags;
            char* new_filename = nullptr;
            fdb_fetch_header(header->version,
                             hdr_buf.data(),
                             &trie_root,
                             &seq_root,
                             &stale_root,
                             &ndocs,
                             &ndeletes,
                             &nlivenodes,
                             &datasize,
                             &dummy64,
                             &kv_info_offset,
                             &header_flags,
                             &new_filename,
                             nullptr);
            fdb_seqnum_t hdr_seqnum = header->seqnum;
            if (kv_id == 0) {
                stat.ndocs = ndocs;
                stat.ndeletes = ndeletes;
                stat.nlivenodes = nlivenodes;
                stat.datasize = datasize;
            } else if (kv_info_offset != BLK_NOT_FOUND) {
                auto kv_header = _fdb_kvs_header_create();
                fdb_kvs_header_read(kv_header.get(),
                                    new_handle->dhandle,
                                    kv_info_offset,
                                    header->version,
                                    false);
                hdr_seqnum = _fdb_kvs_get_seqnum(kv_header.get(), kv_id);
                kvs_stat_get_kv_header(kv_header.get(), kv_id, &stat);
            } else {
                hdr_seqnum = 0;
            }
            if (hdr_seqnum == seqnum) {
                found = true;
                *revnum = header->revnum;
            } else {
                header = new_file->fetch_prev_header(
                        header->bid, hdr_buf.data(), log_callback);
            }
        }
        if (!found) {
            return fdb_log(log_callback,
                           FDB_RESULT_COMPACTION_FAIL,
                           "Can't compact up to the given snapshot marker of "
                           "the database file '{}': the KV store {} was "
                           "rolled back to sequence number {} after the "
                           "marker, which is older than the marker.",
                           new_file->filename.c_str(),
                           kv_id,
                           seqnum);
        }
    }

    fdb_status fs = _fdb_compact_reset_kvs_roots(
            new_handle, kv_id, trie_root, seq_root);
    if (fs != FDB_RESULT_SUCCESS) {
        return fs;
    }

    // restore the stats as of the header (as fdb_rollback() does)
    KvsStat current;
    kvs_stat_get(new_file, kv_id, &current);
    current.ndocs = stat.ndocs;
    current.ndeletes = stat.ndeletes;
    current.nlivenodes = stat.nlivenodes;
    current.datasize = stat.datasize;
    kvs_stat_set(new_file, kv_id, current);
    return FDB_RESULT_SUCCESS;
}

/**
 * Append a batch of documents moved during the delta phase of the
 * compaction to the new file, and flush them into its indexes.
 *
 * @param compact_upto true for fdb_compact_upto(), where the delta phase
 *        also recreates the commit headers (snapshot markers) of the old
 *        file in the new file. Deleted documents (tombstones) must then be
 *        kept even if their purging interval has passed: a later
 *        fdb_compact_upto() to one of those markers rebuilds the documents
 *        after the marker from this part of the new file, and without the
 *        tombstones the documents deleted there would come back.
 */
inline void _fdb_append_batched_delta(fdb_kvs_handle* handle,
                                      fdb_kvs_handle* new_handle,
                                      DocioObject* doc,
                                      uint64_t* old_offset_array,
                                      uint64_t n_buf,
                                      bool got_lock,
                                      size_t* prob,
                                      uint64_t delay_us,
                                      bool compact_upto) {
    uint64_t i;
    uint64_t doc_offset = 0;
    bool locked = false;
    KeyCmpInfo cmp_info;
    timestamp_t cur_timestamp;

    cmp_info.kvs_config = handle->kvs_config;
    cmp_info.kvs = handle->kvs;

    cur_timestamp = _fdb_get_timestamp();
    for (i=0; i<n_buf; ++i) {
        bool deleted = doc[i].length.flag & DOCIO_DELETED;
        fdb_compact_decision decision;
        fdb_doc wal_doc;
        wal_doc.keylen = doc[i].length.keylen;
        wal_doc.bodylen = doc[i].length.bodylen;
        wal_doc.key = doc[i].key;
        wal_doc.seqnum = doc[i].seqnum;
        wal_doc.deleted = deleted;
        wal_doc.metalen = doc[i].length.metalen;
        wal_doc.meta = doc[i].meta;
        wal_doc.size_ondisk = _fdb_get_docsize(doc[i].length);
        if (handle->config.compaction_cb &&
            handle->config.compaction_cb_mask & FDB_CS_MOVE_DOC) {
            if (got_lock) {
                handle->file->unlock_writer();
            }
            size_t key_offset;
            const char *kvs_name = _fdb_kvs_extract_name_off(handle,
                                                wal_doc.key, &key_offset);
            wal_doc.keylen -= key_offset;
            wal_doc.key = (void *)((uint8_t*)wal_doc.key + key_offset);
            handle->release_busy();
            decision = handle->config.compaction_cb(
                       handle->fhandle, FDB_CS_MOVE_DOC,
                       kvs_name, &wal_doc, old_offset_array[i],
                       BLK_NOT_FOUND, handle->config.compaction_cb_ctx);
            handle->try_acquire_busy();
            wal_doc.key = (void *)((uint8_t*)wal_doc.key - key_offset);
            wal_doc.keylen += key_offset;
            if (got_lock) {
                handle->file->lock_writer();
            }
        } else {
            if (!deleted || (cur_timestamp < doc[i].timestamp +
                             handle->config.purging_interval &&
                             deleted)) {
                decision = FDB_CS_KEEP_DOC;
            } else {
                decision = FDB_CS_DROP_DOC;
            }
        }
        if (compact_upto && deleted) {
            // keep the tombstone (see the function description)
            decision = FDB_CS_KEEP_DOC;
        }
        if (decision == FDB_CS_KEEP_DOC) {
            // append into the new file
            doc_offset =
                    new_handle->dhandle
                            ->append_doc(&doc[i],
                                         doc[i].length.flag & DOCIO_DELETED)
                            .value_or(BLK_NOT_FOUND);
        } else {
            doc_offset = BLK_NOT_FOUND;
        }
        // insert into the new file's WAL
        new_handle->file->wal->insert(&new_handle->file->global_txn,
                                      &cmp_info,
                                      &wal_doc,
                                      doc_offset,
                                      WalInsertBy::WAL_INS_COMPACT_PHASE2);

        // free
        free(doc[i].key);
        free(doc[i].meta);
        free(doc[i].body);
    }

    if (!got_lock) {
        // We intentionally try to slow down the normal writer if
        // the compactor can't catch up with the writer. This is a
        // short-term approach and we plan to address this issue without
        // sacrificing the writer's performance soon.
        size_t rv = (size_t)random(100);
        if (rv < *prob && delay_us) {
            // Set the sleep time for the normal writer
            // according to the current speed of compactor.
            handle->file->set_throttling_delay(delay_us);
            locked = true;
        }
    }

    // WAL flush
    WalFlushItems flush_items;
    new_handle->file->wal->commit(&new_handle->file->global_txn,
                                  &handle->log_callback);
    new_handle->file->wal->flush(new_handle,
                                 _fdb_wal_flush_func,
                                 _fdb_wal_get_old_offset,
                                 _fdb_wal_flush_seq_purge,
                                 _fdb_wal_flush_kvs_delta_stats,
                                 &flush_items);
    new_handle->file->wal->set_dirty_status(WalDirtyStatus::Pending);
    new_handle->file->wal->release_flushed_items(&flush_items);

    if (locked) {
        handle->file->set_throttling_delay(0);
    }

    if (handle->config.compaction_cb &&
        handle->config.compaction_cb_mask & FDB_CS_FLUSH_WAL) {
        handle->release_busy();
        handle->config.compaction_cb(handle->fhandle,
                                     FDB_CS_FLUSH_WAL,
                                     nullptr,
                                     nullptr,
                                     old_offset_array[i],
                                     doc_offset,
                                     handle->config.compaction_cb_ctx);
        handle->try_acquire_busy();
    }
}

static fdb_status _fdb_compact_move_delta(fdb_kvs_handle* handle,
                                          FileMgr* new_file,
                                          HBTrie* new_trie,
                                          BTree* new_idtree,
                                          BTree* new_seqtree,
                                          BTree* new_staletree,
                                          DocioHandle* new_dhandle,
                                          BTreeBlkHandle* new_bhandle,
                                          bid_t begin_hdr,
                                          bid_t end_hdr,
                                          bool compact_upto,
                                          bool got_lock,
                                          bool last_loop,
                                          size_t* prob) {
    uint64_t offset, offset_end;
    uint64_t old_offset, new_offset;
    uint64_t sum_docsize, n_moved_docs;
    uint64_t file_limit = end_hdr * handle->file->blocksize;
    uint64_t doc_scan_limit;
    uint64_t start_bmp_revnum, stop_bmp_revnum;
    uint64_t cur_bmp_revnum = (uint64_t)-1;
    size_t c;
    size_t blocksize = handle->file->config->blocksize;
    fdb_kvs_handle new_handle;
    fdb_status fs = FDB_RESULT_SUCCESS;
    ErrLogCallback* log_callback;
    std::vector<uint8_t> hdr_buf_storage(blocksize);
    uint8_t* hdr_buf = hdr_buf_storage.data();

    bid_t compactor_bid_prev, writer_bid_prev;
    bid_t compactor_curr_bid, writer_curr_bid;
    bool distance_updated = false;

    if (handle->config.compaction_cb &&
        handle->config.compaction_cb_mask & FDB_CS_BEGIN) {
        handle->release_busy();
        handle->config.compaction_cb(handle->fhandle,
                                     FDB_CS_BEGIN,
                                     nullptr,
                                     nullptr,
                                     0,
                                     0,
                                     handle->config.compaction_cb_ctx);
        handle->try_acquire_busy();
    }

    // Temporarily disable log callback function
    log_callback = handle->dhandle->get_log_callback();
    handle->dhandle->set_log_callback(nullptr);

    const auto start_time = std::chrono::steady_clock::now();

    new_handle.shallow_copy_from(*handle);
    new_handle.file = new_file;
    new_handle.trie = new_trie;
    if (handle->kvs) {
        new_handle.seqtrie = (HBTrie*)new_seqtree;
    } else {
        new_handle.seqtree = new_seqtree;
    }
    new_handle.staletree = new_staletree;
    new_handle.dhandle = new_dhandle;
    new_handle.bhandle = new_bhandle;
    new_handle.kv_info_offset = BLK_NOT_FOUND;

    // The highest sequence number of each KV store in the documents moved
    // since the last commit header (to detect rollbacks)
    std::map<fdb_kvs_id_t, fdb_seqnum_t> moved_seqnums;

    std::vector<DocioObject> doc(FDB_COMP_BATCHSIZE);
    std::vector<uint64_t> old_offset_array(FDB_COMP_BATCHSIZE);
    c = old_offset = new_offset = sum_docsize = n_moved_docs = 0;
    offset = (begin_hdr+1) * blocksize;
    offset_end = (end_hdr+1) * blocksize;

    compactor_bid_prev = offset / blocksize;
    writer_bid_prev = (handle->file->get_pos() / blocksize);

    start_bmp_revnum = _fdb_get_bmp_revnum(handle, begin_hdr);
    if (last_loop) {
        // if last loop, 'end_hdr' may not be a header block .. just linear scan
        stop_bmp_revnum = start_bmp_revnum;
    } else {
        stop_bmp_revnum= _fdb_get_bmp_revnum(handle, end_hdr);
    }
    cur_bmp_revnum = start_bmp_revnum;
    if (stop_bmp_revnum < start_bmp_revnum) {
        // this can happen at the end of delta moving
        // (since end_hdr is just a non-existing file position)
        stop_bmp_revnum = start_bmp_revnum;
    }

    do {
        // Please refer to comments in _fdb_restore_wal().
        // The fundamental logic is similar to that in WAL restore process,
        // but scanning is limited to 'end_hdr', not the current file size.
        if (cur_bmp_revnum == stop_bmp_revnum && offset >= offset_end) {
            break;
        }
        if (cur_bmp_revnum == stop_bmp_revnum) {
            doc_scan_limit = offset_end;
        } else {
            doc_scan_limit = file_limit;
        }

        if (!handle->dhandle->check_buffer(offset / blocksize,
                                           cur_bmp_revnum)) {
            if (compact_upto &&
                FileMgr::is_commit_header(handle->dhandle->get_read_buffer())) {
                // Read the KV sequence numbers from the old file's commit header
                // and copy them into the new_file.
                auto header = handle->file->fetch_header(
                        offset / blocksize, hdr_buf, nullptr);
                if (!header) {
                    fs = header.error();
                    // Invalid and corrupted header.
                    fdb_log(log_callback,
                            fs,
                            "A commit header with block id ({}) in the file "
                            "'{}' seems corrupted!",
                            offset / blocksize,
                            handle->file->filename.c_str());
                    return fs;
                }

                const uint64_t version = header->version;
                const fdb_seqnum_t seqnum = header->seqnum;
                if (header->sb_bmp_revnum != cur_bmp_revnum) {
                    // different version of superblock BMP revnum
                    // we have to ignore this header to preserve the
                    // order of header sequence.
                    goto move_delta_next_loop;
                }

                // A KV store whose sequence number in this header is
                // lower than the highest one it had since the previous
                // header (in that header, or in the documents moved since)
                // was rolled back (see _fdb_compact_replay_rollback()).
                std::vector<std::pair<fdb_kvs_id_t, fdb_seqnum_t>> rollbacks;
                const auto check_rollback = [&](fdb_kvs_id_t kv_id,
                                                fdb_seqnum_t prev_seqnum,
                                                fdb_seqnum_t hdr_seqnum) {
                    auto moved = moved_seqnums.find(kv_id);
                    if (moved != moved_seqnums.end()) {
                        prev_seqnum = std::max(prev_seqnum, moved->second);
                    }
                    if (hdr_seqnum < prev_seqnum) {
                        rollbacks.emplace_back(kv_id, hdr_seqnum);
                    }
                };
                check_rollback(0, new_file->get_seqnum(), seqnum);

                new_file->set_seqnum(seqnum);
                if (new_handle.kvs) {
                    uint64_t dummy64;
                    uint64_t kv_info_offset;
                    char* compacted_filename = nullptr;
                    fdb_fetch_header(version,
                                     hdr_buf,
                                     &dummy64,
                                     &dummy64,
                                     &dummy64,
                                     &dummy64,
                                     &dummy64,
                                     &dummy64,
                                     &dummy64,
                                     &dummy64,
                                     &kv_info_offset,
                                     &dummy64,
                                     &compacted_filename,
                                     nullptr);

                    const auto prev_seqnums = _fdb_get_kvs_seqnums(new_file);
                    fdb_kvs_header_read(new_file->kv_header, handle->dhandle,
                                        kv_info_offset, version, true);
                    for (const auto& [kv_id, hdr_seqnum] :
                         _fdb_get_kvs_seqnums(new_file)) {
                        auto prev = prev_seqnums.find(kv_id);
                        check_rollback(
                                kv_id,
                                prev == prev_seqnums.end() ? 0 : prev->second,
                                hdr_seqnum);
                    }
                }
                moved_seqnums.clear();

                // As this block is a commit header, flush the WAL and write
                // the commit header to the new file.
                if (c) {
                    uint64_t delay_us;
                    delay_us = _fdb_calculate_throttling_delay(n_moved_docs,
                                                               start_time);
                    // TODO: return error code from this function...
                    _fdb_append_batched_delta(handle,
                                              &new_handle,
                                              doc.data(),
                                              old_offset_array.data(),
                                              c,
                                              got_lock,
                                              prob,
                                              delay_us,
                                              compact_upto);
                    c = sum_docsize = 0;
                }
                handle->bhandle->end();

                filemgr_header_revnum_t rollback_revnum = 0;
                for (const auto& [kv_id, kv_seqnum] : rollbacks) {
                    filemgr_header_revnum_t revnum;
                    fs = _fdb_compact_replay_rollback(&new_handle,
                                                      kv_id,
                                                      kv_seqnum,
                                                      log_callback,
                                                      &revnum);
                    if (fs != FDB_RESULT_SUCCESS) {
                        return fs;
                    }
                    if (revnum &&
                        (rollback_revnum == 0 || revnum < rollback_revnum)) {
                        rollback_revnum = revnum;
                    }
                }
                if (rollback_revnum) {
                    // the index nodes live again must not be reused
                    new_handle.rollback_revnum = rollback_revnum;
                    fdb_rollback_stale_blocks(
                            &new_handle, new_file->get_header_revnum() + 1);
                    new_handle.rollback_revnum = 0;
                }

                if (new_handle.kvs) {
                    // multi KV instance mode .. append up-to-date KV header
                    new_handle.kv_info_offset = fdb_kvs_header_append(&new_handle);
                }

                // Note: calling fdb_gather_stale_blocks() MUST be called BEFORE
                // calling get_next_alloc_block(), because the system doc for
                // stale block info should be written BEFORE
                // 'new_handle.last_hdr_bid'.
                fdb_gather_stale_blocks(&new_handle,
                                        new_file->get_header_revnum() + 1,
                                        new_handle.last_hdr_bid,
                                        new_handle.kv_info_offset,
                                        new_file->get_seqnum(),
                                        std::nullopt,
                                        false);
                new_handle.last_hdr_bid = new_file->get_next_alloc_block();
                new_handle.last_wal_flush_hdr_bid = new_handle.last_hdr_bid;
                new_handle.cur_header_revnum = fdb_set_file_header(&new_handle, true);
                // If synchrouns commit is enabled, then disable it temporarily for each
                // commit header as synchronous commit is not required in the new file
                // during the compaction.
                fs = new_file->commit(false, log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Commit failure on a new file '{}' during the "
                            "compaction!",
                            new_file->filename.c_str());
                    return fs;
                }
                new_handle.bhandle->reset_subblock_info();
            }

        } else {
            bool first_doc_in_block = true;
            uint64_t offset_original = offset;
            ErrLogCallback* original_cb;
            ErrLogCallback dummy_cb;

            original_cb = handle->dhandle->get_log_callback();
            dummy_cb.callback = fdb_dummy_log_callback;
            dummy_cb.ctx_data = nullptr;

            do {
                uint64_t _offset;
                uint64_t doc_offset;
                memset(&doc[c], 0, sizeof(DocioObject));

                if (first_doc_in_block) {
                    // if we read this doc block first time (offset 0),
                    // checksum error should be tolerable.
                    handle->dhandle->set_log_callback(&dummy_cb);
                } else {
                    handle->dhandle->set_log_callback(original_cb);
                }

                auto read_res =
                        handle->dhandle->read_doc(offset, &doc[c], true);
                if (!read_res) {
                    // Read error

                    // NOTE: during the delta phase of compact_upto(),
                    // following case can happen:
                    // (this is also explained in _fdb_restore_wal())

                    // Writer handles W1 and W2
                    // W1: write docs consecutively in BID 101, 102, 4, 5
                    // W2: write docs consecutively in BID 103, 104, 6, 7

                    // Note that consecutive doc blocks are linked using doc block's
                    // meta section.

                    // In this case, after we scan blocks 101 and 102, then jump to
                    // BID 4 following the linked list. But we should not miss BID
                    // 103 and 104, so we remember the last offset (i.e.,
                    // offset_original), BID 102 in this case. After we read BID
                    // 4 and 5, the linked list ends. Then we return back to BID 102,
                    // and start to scan from BID 103.

                    // However, after scanning BID 103, 104, 6, and 7, then we try
                    // to read BID 105, but BID 105 is not a document block. So
                    // the cursor moves to the first block in the bitmap in a
                    // circular manner, BID 4 in this case. But BID 4 is an
                    // intermediate block of the series of consecutive doc blocks
                    // (101, 102, 4, 5), so reading a doc from offset 0 of BID 4
                    // will cause checksum error.

                    // Hence, we need to tolerate this kinds of doc read errors.

                    // Note that BID 4, 5, 6, 7 are already read, so just ignoring
                    // those doc blocks will not cause any problem.

                    if (ver_non_consecutive_doc(handle->file->version) &&
                        !first_doc_in_block) {
                        // Since MAGIC_002: should terminate the compaction.
                        for (size_t i = 0; i <= c; ++i) {
                            free(doc[i].key);
                            free(doc[i].meta);
                            free(doc[i].body);
                        }
                        return read_res.error();
                    }
                    // MAGIC_000, 001: due to garbage (allocated but not
                    // written) block, false alarm should be tolerable.
                    break;
                }
                _offset = *read_res;
                if (_offset == 0) { // Reach zero-filled sub-block and skip it
                    break;
                }

                if (_offset < offset) {
                    // due to circular reuse, cursor moves to the front of the file.
                    // remember the last offset before moving the cursor.
                    offset_original = offset;
                }

                first_doc_in_block = false;

                if (doc[c].key || (doc[c].length.flag & DOCIO_TXN_COMMITTED)) {
                    // check if the doc is transactional or not, and
                    // also check if the doc contains system info
                    if (!(doc[c].length.flag & DOCIO_TXN_DIRTY) &&
                        !(doc[c].length.flag & DOCIO_SYSTEM)) {
                        if (doc[c].length.flag & DOCIO_TXN_COMMITTED) {
                            // commit mark .. read doc offset
                            doc_offset = doc[c].doc_offset;
                            // read the previously skipped doc
                            auto committed_res = handle->dhandle->read_doc(
                                    doc_offset, &doc[c], true);
                            if (!committed_res ||
                                *committed_res == 0) { // doc read error
                                // Should terminate the compaction
                                for (size_t i = 0; i <= c; ++i) {
                                    free(doc[i].key);
                                    free(doc[i].meta);
                                    free(doc[i].body);
                                }
                                return !committed_res
                                               ? committed_res.error()
                                               : FDB_RESULT_KEY_NOT_FOUND;
                            }
                            _offset = *committed_res;
                        }

                        if (compact_upto) {
                            fdb_kvs_id_t kv_id = 0;
                            if (handle->kvs) {
                                buf2kvid(handle->config.chunksize,
                                         doc[c].key,
                                         &kv_id);
                            }
                            auto& moved = moved_seqnums[kv_id];
                            moved = std::max(moved, doc[c].seqnum);
                        }
                        old_offset_array[c] = offset;
                        sum_docsize += _fdb_get_docsize(doc[c].length);
                        c++;
                        n_moved_docs++;
                        offset = _offset;

                        if (sum_docsize >= FDB_COMP_MOVE_UNIT ||
                            c >= FDB_COMP_BATCHSIZE) {

                            uint64_t delay_us;
                            delay_us = _fdb_calculate_throttling_delay(
                                    n_moved_docs, start_time);

                            // append batched docs & flush WAL
                            // TODO: return error code from this function
                            _fdb_append_batched_delta(handle,
                                                      &new_handle,
                                                      doc.data(),
                                                      old_offset_array.data(),
                                                      c,
                                                      got_lock,
                                                      prob,
                                                      delay_us,
                                                      compact_upto);
                            c = sum_docsize = 0;
                            writer_curr_bid =
                                    handle->file->get_pos() / blocksize;
                            compactor_curr_bid = offset / blocksize;
                            _fdb_update_block_distance(
                                writer_curr_bid, compactor_curr_bid,
                                &writer_bid_prev, &compactor_bid_prev,
                                prob, handle->config.max_writer_lock_prob);
                            distance_updated = true;
                        }

                    } else {
                        // dirty transaction doc OR system doc
                        free(doc[c].key);
                        free(doc[c].meta);
                        free(doc[c].body);
                        offset = _offset;
                        // do not break.. read next doc
                    }
                } else {
                    // not a normal document
                    free(doc[c].key);
                    free(doc[c].meta);
                    free(doc[c].body);
                    offset = _offset;
                    break;
                }

                // If the rollback operation is issued, abort the compaction task.
                if (handle->file->is_rollback_on()) {
                    fs = FDB_RESULT_FAIL_BY_ROLLBACK;
                    break;
                }
                if (handle->file->is_compaction_cancellation_requested()) {
                    fs = FDB_RESULT_COMPACTION_CANCELLATION;
                    break;
                }

            } while (offset + sizeof(DocioLength) < doc_scan_limit);

            if (fs == FDB_RESULT_FAIL_BY_ROLLBACK ||
                fs == FDB_RESULT_COMPACTION_CANCELLATION) {
                // abort compaction
                for (size_t i = 0; i < c; ++i) {
                    free(doc[i].key);
                    free(doc[i].meta);
                    free(doc[i].body);
                }
                return fs;
            }

            // Due to non-consecutive doc blocks, offset value may decrease
            // and cause an infinite loop. To avoid this issue, we have to
            // restore the last offset value if offset value is decreased.
            if (offset < offset_original) {
                offset = offset_original;
            }
        }

move_delta_next_loop:
        offset = ((offset / blocksize) + 1) * blocksize;
        if (ver_superblock_support(handle->file->version) &&
            offset >= file_limit && cur_bmp_revnum < stop_bmp_revnum) {
            // circular scan
            offset = blocksize * handle->file->sb->config->num_sb;
            cur_bmp_revnum++;
        }
    } while (true);

    // final append & WAL flush
    if (c) {
        uint64_t delay_us;
        delay_us = _fdb_calculate_throttling_delay(n_moved_docs, start_time);

        _fdb_append_batched_delta(handle,
                                  &new_handle,
                                  doc.data(),
                                  old_offset_array.data(),
                                  c,
                                  got_lock,
                                  prob,
                                  delay_us,
                                  compact_upto);
        if (!distance_updated) {
            // Probability was not updated since the amount of delta was not big
            // enough. We need to update it at least once for each iteration.
            writer_curr_bid = handle->file->get_pos() / blocksize;
            compactor_curr_bid = offset / blocksize;
            _fdb_update_block_distance(writer_curr_bid, compactor_curr_bid,
                                       &writer_bid_prev, &compactor_bid_prev,
                                       prob, handle->config.max_writer_lock_prob);
        }
    }

    if (handle->config.compaction_cb &&
        handle->config.compaction_cb_mask & FDB_CS_END) {
        handle->release_busy();
        handle->config.compaction_cb(handle->fhandle,
                                     FDB_CS_END,
                                     nullptr,
                                     nullptr,
                                     old_offset,
                                     new_offset,
                                     handle->config.compaction_cb_ctx);
        handle->try_acquire_busy();
    }

    handle->dhandle->set_log_callback(log_callback);

    return fs;
}

fdb_status _fdb_compact_file_checks(fdb_kvs_handle *handle,
                                    const char *new_filename)
{
    // First of all, update the handle for the case
    // that compaction by other thread is already done
    // (REMOVED_PENDING status).
    fdb_check_file_reopen(handle);
    fdb_sync_db_header(handle);

    // if the file is already compacted by other thread
    if (handle->file->get_file_status() != file_status_t::FILE_NORMAL ||
        !handle->file->new_filename.empty()) {
        // update handle and return
        fdb_check_file_reopen(handle);
        fdb_sync_db_header(handle);

        return FDB_RESULT_COMPACTION_FAIL;
    }

    if (handle->kvs) {
        if (handle->kvs->type == KvsType::Sub) {
            // deny compaction on sub handle
            return FDB_RESULT_INVALID_HANDLE;
        }
    }

    // invalid filename
    if (!new_filename) {
        return FDB_RESULT_INVALID_ARGS;
    }
    if (strlen(new_filename) > FDB_MAX_FILENAME_LEN - 8) {
        return FDB_RESULT_TOO_LONG_FILENAME;
    }
    if (!strcmp(new_filename, handle->file->filename.c_str())) {
        fdb_log(&handle->log_callback,
                FDB_RESULT_INVALID_ARGS,
                "New compacted file name '{}' matches old file '{}'.",
                new_filename,
                handle->file->filename.c_str());
        return FDB_RESULT_INVALID_ARGS;
    }
    if (handle->file->is_rollback_on()) {
        return FDB_RESULT_FAIL_BY_ROLLBACK;
    }

    return FDB_RESULT_SUCCESS;
}

static void _fdb_cleanup_compact_err(fdb_kvs_handle* handle,
                                     FileMgr* new_file,
                                     bool cleanup_cache,
                                     bool got_lock,
                                     BTreeBlkHandle* new_bhandle,
                                     DocioHandle* new_dhandle,
                                     HBTrie* new_trie,
                                     HBTrie* new_seqtrie,
                                     BTree* new_seqtree,
                                     BTree* new_staletree) {
    // The new file links to the old one from the start of the compaction.
    // Drop the link, so it isn't taken as the result of a completed
    // compaction (by _fdb_recover_compaction()) while it is still open.
    new_file->clear_file_linkage();
    new_file->set_compaction_state(nullptr,
                                   file_status_t::FILE_REMOVED_PENDING);
    if (got_lock) {
        new_file->unlock_writer();
    }
    new_file->fhandle_remove(handle->fhandle);
    new_file->close(
            cleanup_cache, new_file->filename.c_str(), &handle->log_callback);
    // Free all the resources allocated in this function.
    delete new_bhandle;
    delete new_dhandle;
    delete new_trie;
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->kvs) {
            delete new_seqtrie;
        } else {
            free(new_seqtree);
        }
    }
    free(new_staletree);
}

static fdb_status _fdb_reset(fdb_kvs_handle *handle, fdb_kvs_handle *handle_in)
{
    FileMgrConfig fconfig;
    HBTrie* new_trie = nullptr;
    BTree *new_seqtree = nullptr, *old_seqtree;
    BTree *new_staletree = nullptr, *old_staletree;
    HBTrie* new_seqtrie = nullptr;
    KvsStat kvs_stat;
    size_t filename_len;
    // Copy the incoming handle into the handle that is being reset
    handle->shallow_copy_from(*handle_in);

    handle->handle_busy.store(false);

    filename_len = strlen(handle_in->filename)+1;
    handle->filename = (char *) malloc(filename_len);
    if (!handle->filename) { // LCOV_EXCL_START
        return FDB_RESULT_ALLOC_FAIL;
    } // LCOV_EXCL_STOP
    strcpy(handle->filename, handle_in->filename);

    // create new hb-trie and related handles
    auto new_bhandle = BTreeBlkHandle::create(
            handle->file, handle->file->blocksize, &handle->log_callback);
    auto created_dhandle =
            DocioHandle::create(handle->file,
                                handle->config.compress_document_body,
                                &handle->log_callback);
    if (!created_dhandle) { // LCOV_EXCL_START
        free(handle->filename);
        return created_dhandle.error();
    } // LCOV_EXCL_STOP
    auto new_dhandle = std::move(*created_dhandle);

    new_trie = new HBTrie();
    if (!new_trie) { // LCOV_EXCL_START
        free(handle->filename);
        return FDB_RESULT_ALLOC_FAIL;
    } // LCOV_EXCL_STOP
    new_trie->init(handle->trie->chunksize,
                   handle->trie->valuelen,
                   handle->file->blocksize,
                   BLK_NOT_FOUND,
                   new_bhandle.get(),
                   handle->btreeblkops,
                   (void*)new_dhandle.get(),
                   _fdb_readkey_wrap);

    new_trie->set_leaf_cmp(_fdb_custom_cmp_wrap);
    // set aux
    new_trie->flag = handle->trie->flag;
    new_trie->leaf_height_limit = handle->trie->leaf_height_limit;
    new_trie->map = handle->trie->map;

    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        // if we use sequence number tree
        if (handle->kvs) { // multi KV instance mode
            new_seqtrie = new HBTrie();
            if (!new_seqtrie) { // LCOV_EXCL_START
                free(handle->filename);
                delete new_trie;
                return FDB_RESULT_ALLOC_FAIL;
            } // LCOV_EXCL_STOP

            new_seqtrie->init(sizeof(fdb_kvs_id_t),
                              OFFSET_SIZE,
                              handle->file->blocksize,
                              BLK_NOT_FOUND,
                              new_bhandle.get(),
                              handle->btreeblkops,
                              (void*)new_dhandle.get(),
                              _fdb_readseq_wrap);
        } else {
            // single KV instance mode .. normal B+tree
            BTreeKVOps* seq_kv_ops = (BTreeKVOps*)malloc(sizeof(BTreeKVOps));
            seq_kv_ops = btree_kv_get_kb64_vb64(seq_kv_ops);
            seq_kv_ops->cmp = _cmp_uint64_t_endian_safe;
            if (!seq_kv_ops) { // LCOV_EXCL_START
                free(handle->filename);
                delete new_trie;
                return FDB_RESULT_ALLOC_FAIL;
            } // LCOV_EXCL_STOP

            new_seqtree = (BTree*)calloc(1, sizeof(BTree));
            if (!new_seqtree) { // LCOV_EXCL_START
                free(handle->filename);
                delete new_trie;
                free(seq_kv_ops);
                return FDB_RESULT_ALLOC_FAIL;
            } // LCOV_EXCL_STOP

            old_seqtree = handle->seqtree;

            new_seqtree->init(new_bhandle.get(),
                              old_seqtree->blk_ops,
                              seq_kv_ops,
                              old_seqtree->blksize,
                              old_seqtree->ksize,
                              old_seqtree->vsize,
                              0x0,
                              nullptr);
        }
    }

    if (ver_staletree_support(ver_get_latest_magic())) {
        BTreeKVOps* stale_kv_ops = (BTreeKVOps*)malloc(sizeof(BTreeKVOps));
        if (!stale_kv_ops) { // LCOV_EXCL_START
            free(handle->filename);
            delete new_trie;
            if (!handle->kvs && new_seqtree) {
                free(new_seqtree->kv_ops);
            }
            return FDB_RESULT_ALLOC_FAIL;
        } // LCOV_EXCL_STOP

        stale_kv_ops = btree_kv_get_kb64_vb64(stale_kv_ops);
        stale_kv_ops->cmp = _cmp_uint64_t_endian_safe;

        old_staletree = handle->staletree;
        new_staletree = (BTree*)calloc(1, sizeof(BTree));

        new_staletree->init(new_bhandle.get(),
                            old_staletree->blk_ops,
                            stale_kv_ops,
                            old_staletree->blksize,
                            old_staletree->ksize,
                            old_staletree->vsize,
                            0x0,
                            nullptr);
    }

    // Switch over to the empty index structs in handle
    handle->trie = new_trie;
    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->kvs) {
            handle->seqtrie = new_seqtrie;
        } else {
            handle->seqtree = new_seqtree;
        }
    }
    handle->staletree = new_staletree;

    // set filemgr configuration
    _fdb_init_file_config(&handle->config, &fconfig);
    fconfig.options |= FILEMGR_CREATE;

    // open same file again, so the root kv handle can be redirected to this
    auto reopened = FileMgr::open((char*)handle->filename,
                                  handle->fileops,
                                  &fconfig,
                                  &handle->log_callback);
    if (!reopened) { // LCOV_EXCL_START
        handle->file->unlock_writer();
        free(handle->filename);
        delete new_trie;
        delete handle->seqtrie;
        return reopened.error();
    } // LCOV_EXCL_STOP
    handle->bhandle = new_bhandle.release();
    handle->dhandle = new_dhandle.release();

    // Shutdown WAL
    handle->file->wal->shutdown(&handle->log_callback);

    // reset in-memory stats and values
    handle->seqnum = 0;
    memset(&kvs_stat, 0, sizeof(KvsStat));
    kvs_stat_set(handle->file, handle->kvs ? handle->kvs->id : 0, kvs_stat);

    return FDB_RESULT_SUCCESS;
}

fdb_status _fdb_compact_file(fdb_kvs_handle* handle,
                             FileMgr* new_file,
                             BTreeBlkHandle* new_bhandle,
                             DocioHandle* new_dhandle,
                             HBTrie* new_trie,
                             HBTrie* new_seqtrie,
                             BTree* new_seqtree,
                             BTree* new_staletree,
                             bid_t marker_bid);

fdb_status fdb_compact_file(fdb_file_handle* fhandle,
                            const char* new_filename,
                            bool in_place_compaction,
                            bid_t marker_bid) {
    FileMgr* new_file;
    FileMgrConfig fconfig;
    HBTrie* new_trie = nullptr;
    BTree *new_seqtree = nullptr, *old_seqtree;
    BTree* new_staletree = nullptr;
    HBTrie* new_seqtrie = nullptr;
    fdb_kvs_handle *handle = fhandle->root;
    fdb_status status;
    LATENCY_STAT_START();

    // prevent update to the target file
    handle->file->lock_writer();

    status = _fdb_compact_file_checks(handle, new_filename);
    if (status != FDB_RESULT_SUCCESS) {
        handle->file->unlock_writer();
        return status;
    }

    // sync handle
    fdb_sync_db_header(handle);

    // set filemgr configuration
    _fdb_init_file_config(&handle->config, &fconfig);
    fconfig.options |= FILEMGR_CREATE;

    // open new file
    auto opened = FileMgr::open((char*)new_filename,
                                handle->fileops,
                                &fconfig,
                                &handle->log_callback);
    if (!opened) {
        handle->file->unlock_writer();
        return opened.error();
    }

    new_file = *opened;

    new_file->fhandle_add(handle->fhandle);

    new_file->set_in_place_compaction(in_place_compaction);
    // prevent update to the new_file
    new_file->lock_writer();

    // create new hb-trie and related handles
    auto created_bhandle = BTreeBlkHandle::create(
            new_file, new_file->blocksize, &handle->log_callback);
    auto created_dhandle =
            DocioHandle::create(new_file,
                                handle->config.compress_document_body,
                                &handle->log_callback);
    if (!created_dhandle) {
        new_file->unlock_writer();
        return created_dhandle.error();
    }
    auto* new_bhandle = created_bhandle.release();
    auto* new_dhandle = created_dhandle->release();

    new_trie = new HBTrie();
    new_trie->init(handle->trie->chunksize,
                   handle->trie->valuelen,
                   new_file->blocksize,
                   BLK_NOT_FOUND,
                   new_bhandle,
                   handle->btreeblkops,
                   (void*)new_dhandle,
                   _fdb_readkey_wrap);

    new_trie->set_leaf_cmp(_fdb_custom_cmp_wrap);
    // set aux
    new_trie->flag = handle->trie->flag;
    new_trie->leaf_height_limit = handle->trie->leaf_height_limit;
    new_trie->map = handle->trie->map;

    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        // if we use sequence number tree
        if (handle->kvs) { // multi KV instance mode
            new_seqtrie = new HBTrie();

            new_seqtrie->init(sizeof(fdb_kvs_id_t),
                              OFFSET_SIZE,
                              new_file->blocksize,
                              BLK_NOT_FOUND,
                              new_bhandle,
                              handle->btreeblkops,
                              (void*)new_dhandle,
                              _fdb_readseq_wrap);
        } else {
            new_seqtree = (BTree*)calloc(1, sizeof(BTree));
            old_seqtree = handle->seqtree;

            new_seqtree->init(new_bhandle,
                              old_seqtree->blk_ops,
                              old_seqtree->kv_ops,
                              old_seqtree->blksize,
                              old_seqtree->ksize,
                              old_seqtree->vsize,
                              0x0,
                              nullptr);
        }
    }

    // stale-block tree
    if (ver_staletree_support(ver_get_latest_magic())) {
        BTreeKVOps* stale_kv_ops;
        if (handle->staletree) {
            stale_kv_ops = handle->staletree->kv_ops;
        } else {
            // this happens when the old file's version is older than MAGIC_002.
            stale_kv_ops = (BTreeKVOps*)calloc(1, sizeof(BTreeKVOps));
            stale_kv_ops = btree_kv_get_kb64_vb64(stale_kv_ops);
            stale_kv_ops->cmp = _cmp_uint64_t_endian_safe;
        }

        new_staletree = (BTree*)calloc(1, sizeof(BTree));
        new_staletree->init(new_bhandle,
                            handle->btreeblkops,
                            stale_kv_ops,
                            handle->config.blocksize,
                            sizeof(filemgr_header_revnum_t),
                            OFFSET_SIZE,
                            0x0,
                            nullptr);
    } else {
        new_staletree = nullptr;
    }

    status = _fdb_compact_file(handle,
                               new_file,
                               new_bhandle,
                               new_dhandle,
                               new_trie,
                               new_seqtrie,
                               new_seqtree,
                               new_staletree,
                               marker_bid);
    LATENCY_STAT_END(fhandle->root->file, FDB_LATENCY_COMPACTS);

    return status;
}

fdb_status _fdb_compact_file(fdb_kvs_handle* handle,
                             FileMgr* new_file,
                             BTreeBlkHandle* new_bhandle,
                             DocioHandle* new_dhandle,
                             HBTrie* new_trie,
                             HBTrie* new_seqtrie,
                             BTree* new_seqtree,
                             BTree* new_staletree,
                             bid_t marker_bid) {
    WalFlushItems flush_items;
    FileMgr* old_file;
    BTree* new_idtree = nullptr;
    bid_t dirty_idtree_root = BLK_NOT_FOUND;
    bid_t dirty_seqtree_root = BLK_NOT_FOUND;
    fdb_seqnum_t seqnum;
    uint64_t new_file_kv_info_offset = BLK_NOT_FOUND;
    FileMgrDirtyUpdateNode *prev_node = nullptr, *new_node = nullptr;

    // Copy the old file's seqnum to the new file.
    // (KV instances' seq numbers will be copied along with the KV header)
    // Note that the sequence numbers and KV header data in the new file will be
    // corrected in _fdb_compact_move_docs_upto_marker() for compact_upto case
    // (i.e., marker_bid != -1).
    seqnum = handle->file->get_seqnum();
    new_file->set_seqnum(seqnum);
    if (handle->kvs) {
        // multi KV instance mode .. copy KV header data to new file
        fdb_kvs_header_copy(handle, new_file, new_dhandle,
                            &new_file_kv_info_offset, true);
    }

    _fdb_dirty_update_ready(handle, &prev_node, &new_node,
                            &dirty_idtree_root, &dirty_seqtree_root, false);

    // flush WAL and set DB header
    handle->file->wal->commit(&handle->file->global_txn, &handle->log_callback);
    if (handle->file->wal->flush(handle,
                                 _fdb_wal_flush_func,
                                 _fdb_wal_get_old_offset,
                                 _fdb_wal_flush_seq_purge,
                                 _fdb_wal_flush_kvs_delta_stats,
                                 &flush_items) == FDB_RECOVERABLE_ERR) {
        _fdb_invalidate_dbheader(handle);
        return FDB_RECOVERABLE_ERR;
    }
    handle->file->wal->set_dirty_status(WalDirtyStatus::Clean);

    _fdb_dirty_update_finalize(handle, prev_node, new_node,
                               &dirty_idtree_root, &dirty_seqtree_root, true);

    // mark name of new file in old file
    handle->file->set_compaction_state(new_file,
                                       file_status_t::FILE_COMPACT_OLD);

    // Note: Appending KVS header must be done after flushing WAL
    //       because KVS stats info is updated during WAL flushing.
    if (handle->kvs) {
        // multi KV instance mode .. append up-to-date KV header
        handle->kv_info_offset = fdb_kvs_header_append(handle);
    }

    sb_return_reusable_blocks(handle);

    // last header should be appended at the end of the file
    handle->last_hdr_bid = handle->file->get_next_alloc_block();
    handle->last_wal_flush_hdr_bid = handle->last_hdr_bid;

    handle->cur_header_revnum = fdb_set_file_header(handle, true);
    handle->bhandle->end();

    // Commit the current file handle to record the compaction filename
    fdb_status fs = handle->file->commit(
            !(handle->config.durability_opt & FDB_DRB_ASYNC),
            &handle->log_callback);
    handle->file->wal->release_flushed_items(&flush_items);
    if (fs != FDB_RESULT_SUCCESS) {
        handle->file->set_compaction_state(nullptr, file_status_t::FILE_NORMAL);
        handle->file->unlock_writer();
        new_file->unlock_writer();
        _fdb_cleanup_compact_err(handle, new_file, true, true, new_bhandle,
                                 new_dhandle, new_trie, new_seqtrie,
                                 new_seqtree, new_staletree);
        return fs;
    }

    handle->bhandle->reset_subblock_info();

    if (handle->file->sb) {
        // sync superblock
        sb_update_header(handle);
        sb_sync_circular(handle);
    }

    // Acquire cur_hdr's block ID within this lock, ensuring the correct
    // last_hdr_bid is recorded. This addresses MB-20040, where continuous
    // commits caused _fdb_compact_move_docs (which invokes fdb_get_file_info)
    // to move the last_hdr_bid (with fdb_sync_db_header), causing compaction
    // to skip moving some of the delta items from the old_file to the new_file.
    bid_t cur_hdr = handle->last_hdr_bid;
    bid_t last_hdr = 0;

    // Mark new file as newly compacted
    new_file->update_file_status(file_status_t::FILE_COMPACT_NEW);
    handle->file->unlock_writer();
    new_file->unlock_writer();

    // now compactor & another writer can be interleaved
    // probability variable for blocking writer thread
    // value range: 0 (do not block writer) to 100 (always block writer)
    size_t prob = 0;

    BTree* target_seqtree = new_seqtree;
    if (handle->kvs) {
        target_seqtree = (BTree*)new_seqtrie;
    }

    if (marker_bid != BLK_NOT_FOUND) {
        fs = _fdb_compact_move_docs_upto_marker(handle,
                                                new_file,
                                                new_trie,
                                                new_idtree,
                                                target_seqtree,
                                                new_staletree,
                                                new_dhandle,
                                                new_bhandle,
                                                marker_bid,
                                                handle->last_hdr_bid,
                                                seqnum,
                                                &prob);
        cur_hdr = marker_bid; // Move delta documents from the compaction marker.
    } else {
        fs = _fdb_compact_move_docs(handle,
                                    new_file,
                                    new_trie,
                                    new_idtree,
                                    target_seqtree,
                                    new_staletree,
                                    new_dhandle,
                                    new_bhandle,
                                    &prob);
    }

    if (fs != FDB_RESULT_SUCCESS) {
        handle->file->set_compaction_state(nullptr, file_status_t::FILE_NORMAL);

        new_bhandle->reset_subblock_info();
        _fdb_cleanup_compact_err(handle, new_file, true, false, new_bhandle,
                                 new_dhandle, new_trie, new_seqtrie,
                                 new_seqtree, new_staletree);

        return fs;
    }

    // The first phase is done. Now move delta documents.
    bool escape = false;
    bool compact_upto = false;
    if (marker_bid != (bid_t) -1) {
        compact_upto = true;
    }

    if (!prob) {
        // If the current probability is zero after the first phase of compaction,
        // then start the second phase of compaction with 20% of probability to allow
        // compaciton to catch up with the writer in case their throughputs remains
        // the same approximately during the entire compaction period. Otherwise,
        // the compaction might not be able to catch up and run forever.
        prob = 20;
    }


    // It is guaranteed that new delta updates during the compaction are not written
    // in reused blocks, but are appended at the end of file. This minimizes code
    // changes in delta migration routine.
    do {
        last_hdr = cur_hdr;
        // get up-to-date header BID of the old file
        fdb_sync_db_header(handle);
        cur_hdr = handle->last_hdr_bid;

        bool got_lock = false;
        if (last_hdr == cur_hdr) {
            // All *committed* delta documents are synchronized.
            // However, there can be uncommitted documents written after the
            // latest commit. They also should be moved.
            // But at this time, we should grab the old file's lock to prevent
            // any additional updates on it.
            handle->file->lock_writer();
            got_lock = true;

            bid_t last_bid;
            last_bid = handle->file->get_next_alloc_block() - 1;
            if (cur_hdr < last_bid) {
                // move delta one more time
                cur_hdr = last_bid;
                escape = true;
            } else {
                break;
            }
        }

        fs = _fdb_compact_move_delta(handle,
                                     new_file,
                                     new_trie,
                                     new_idtree,
                                     target_seqtree,
                                     new_staletree,
                                     new_dhandle,
                                     new_bhandle,
                                     last_hdr,
                                     cur_hdr,
                                     compact_upto,
                                     got_lock,
                                     escape,
                                     &prob);
        if (fs != FDB_RESULT_SUCCESS) {
            handle->file->set_compaction_state(nullptr,
                                               file_status_t::FILE_NORMAL);

            if (got_lock) {
                handle->file->unlock_writer();
            }
            new_bhandle->reset_subblock_info();
            _fdb_cleanup_compact_err(handle, new_file, true, false,
                                     new_bhandle, new_dhandle, new_trie,
                                     new_seqtrie, new_seqtree, new_staletree);

            return fs;
        }

        if (escape) {
            break;
        }
    } while (last_hdr < cur_hdr);

    new_file->lock_writer();

    // As we moved uncommitted non-transactional WAL items,
    // commit & flush those items. Now WAL contains only uncommitted
    // transactional items (or empty), so it is ready to migrate ongoing
    // transactions.
    _fdb_dirty_update_ready(handle, &prev_node, &new_node,
                            &dirty_idtree_root, &dirty_seqtree_root, false);

    handle->file->wal->commit(&handle->file->global_txn, &handle->log_callback);
    if (handle->file->wal->flush(handle,
                                 _fdb_wal_flush_func,
                                 _fdb_wal_get_old_offset,
                                 _fdb_wal_flush_seq_purge,
                                 _fdb_wal_flush_kvs_delta_stats,
                                 &flush_items) == FDB_RECOVERABLE_ERR) {
        _fdb_invalidate_dbheader(handle);
        return FDB_RECOVERABLE_ERR;
    }
    handle->bhandle->end();

    _fdb_dirty_update_finalize(handle, prev_node, new_node,
                               &dirty_idtree_root, &dirty_seqtree_root, true);

    handle->file->wal->release_flushed_items(&flush_items);

    // copy old file's seqnum to new file (do this again due to delta)
    seqnum = handle->file->get_seqnum();
    new_file->set_seqnum(seqnum);
    if (handle->kvs) {
        // copy seqnums of non-default KV stores
        fdb_kvs_header_copy(handle, new_file, new_dhandle, nullptr, false);
    }

    // last commit of the old file
    // (we must do this due to potential dirty WAL flush
    //  during the last loop of delta move; new index root node
    //  should be stored in the DB header).
    handle->file->set_successfully_compacted();
    if (handle->kvs) {
        // Append an up-to-date KV header (after the WAL flush above, which
        // updates the KV stats). The one this handle appended when the
        // compaction started doesn't have the sequence numbers committed by
        // other handles since, and a snapshot of those commits can't be
        // opened from the old file if its last header refers to it.
        handle->kv_info_offset = fdb_kvs_header_append(handle);
    }
    handle->cur_header_revnum = fdb_set_file_header(handle, true);
    if (handle->file->sb) {
        // sync superblock
        sb_update_header(handle);
        sb_sync_circular(handle);
    }
    fs = handle->file->commit(false, &handle->log_callback);
    if (fs != FDB_RESULT_SUCCESS) {
        handle->file->set_compaction_state(nullptr, file_status_t::FILE_NORMAL);
        handle->file->unlock_writer();
        new_file->unlock_writer();
        new_bhandle->reset_subblock_info();
        _fdb_cleanup_compact_err(handle, new_file, true, false, new_bhandle,
                                 new_dhandle, new_trie, new_seqtrie,
                                 new_seqtree, new_staletree);
        return fs;
    }

    // reset last_wal_flush_hdr_bid
    handle->last_wal_flush_hdr_bid = BLK_NOT_FOUND;

    old_file = handle->file;
    handle->file = new_file;
    handle->kv_info_offset = new_file_kv_info_offset;

    delete handle->bhandle;
    handle->bhandle = new_bhandle;

    delete handle->dhandle;
    handle->dhandle = new_dhandle;

    delete handle->trie;
    handle->trie = new_trie;

    if (handle->config.seqtree_opt == FDB_SEQTREE_USE) {
        if (handle->kvs) {
            delete handle->seqtrie;
            handle->seqtrie = new_seqtrie;
        } else {
            free(handle->seqtree);
            handle->seqtree = new_seqtree;
        }
    }

    // we don't need to free 'staletree->kv_ops'
    // as it is re-used by'new_staletree'.
    free(handle->staletree);
    handle->staletree = new_staletree;

    // Update new_file's links
    new_file->update_file_linkage(old_file->filename.c_str(), nullptr);
    // Update new_file's status
    new_file->update_file_status(file_status_t::FILE_NORMAL);
    // Update old_file's links
    old_file->update_file_linkage(nullptr, new_file->filename.c_str());

    // Atomically perform
    // 1) commit new file
    // 2) set remove pending flag of the old file
    // 3) close the old file
    // Note that both old_file's lock and new_file's lock are still acquired.
    fs = _fdb_commit_and_remove_pending(handle, old_file, new_file);
    if (fs != FDB_RESULT_SUCCESS) {
        old_file->set_compaction_state(nullptr, file_status_t::FILE_NORMAL);
    }
    return fs;
}

static fdb_status _fdb_compact(fdb_file_handle* fhandle,
                               const char* new_filename,
                               fdb_snapshot_marker_t marker) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    fdb_kvs_handle *handle = fhandle->root;
    bool in_place_compaction = false;
    std::string nextfile;
    fdb_status fs;

    if (!handle->try_acquire_busy()) {
        return FDB_RESULT_HANDLE_BUSY;
    }

    if (handle->config.compaction_mode == FDB_COMPACTION_MANUAL) {
        // manual compaction
        if (!new_filename) { // In-place compaction.
            in_place_compaction = true;
            nextfile =
                    compactor_get_next_filename(handle->file->filename.c_str());
            new_filename = nextfile.c_str();
        }
        fs = fdb_compact_file(
                fhandle, new_filename, in_place_compaction, (bid_t)marker);
    } else { // auto compaction mode.
        bool ret;
        // set compaction flag
        ret = Compactor::instance().switch_compaction_flag(handle->file, true);
        if (!ret) {
            handle->release_busy();
            // the file is already being compacted by other thread
            return FDB_RESULT_FILE_IS_BUSY;
        }
        // get next filename
        nextfile = compactor_get_next_filename(handle->file->filename.c_str());
        fs = fdb_compact_file(
                fhandle, nextfile.c_str(), in_place_compaction, (bid_t)marker);
        // clear compaction flag
        ret = Compactor::instance().switch_compaction_flag(handle->file, false);
        (void)ret;
    }
    handle->release_busy();
    return fs;
}

static fdb_status fdb_compact_impl(fdb_file_handle* fhandle,
                                   const char* new_filename) {
    return _fdb_compact(fhandle, new_filename, BLK_NOT_FOUND);
}

LIBFDB_API
fdb_status fdb_compact(fdb_file_handle* fhandle, const char* new_filename) {
    return fdb_catch_exceptions(
            [&]() { return fdb_compact_impl(fhandle, new_filename); });
}

static fdb_status fdb_compact_with_cow_impl(fdb_file_handle* fhandle,
                                            const char* new_filename) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }
    // copy-on-write compaction is not supported
    return FDB_RESULT_COMPACTION_FAIL;
}

LIBFDB_API
fdb_status fdb_compact_with_cow(fdb_file_handle* fhandle,
                                const char* new_filename) {
    return fdb_catch_exceptions(
            [&]() { return fdb_compact_with_cow_impl(fhandle, new_filename); });
}

static fdb_status fdb_compact_upto_impl(fdb_file_handle* fhandle,
                                        const char* new_filename,
                                        fdb_snapshot_marker_t marker) {
    return _fdb_compact(fhandle, new_filename, marker);
}

LIBFDB_API
fdb_status fdb_compact_upto(fdb_file_handle* fhandle,
                            const char* new_filename,
                            fdb_snapshot_marker_t marker) {
    return fdb_catch_exceptions([&]() {
        return fdb_compact_upto_impl(fhandle, new_filename, marker);
    });
}

static fdb_status fdb_compact_upto_with_cow_impl(fdb_file_handle* fhandle,
                                                 const char* new_filename,
                                                 fdb_snapshot_marker_t marker) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }
    // copy-on-write compaction is not supported
    return FDB_RESULT_COMPACTION_FAIL;
}

LIBFDB_API
fdb_status fdb_compact_upto_with_cow(fdb_file_handle* fhandle,
                                     const char* new_filename,
                                     fdb_snapshot_marker_t marker) {
    return fdb_catch_exceptions([&]() {
        return fdb_compact_upto_with_cow_impl(fhandle, new_filename, marker);
    });
}

static fdb_status fdb_rekey_impl(fdb_file_handle* fhandle,
                                 fdb_encryption_key new_key) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }
    if (new_key.algorithm != FDB_ENCRYPTION_NONE) {
        // encryption is not supported
        return FDB_RESULT_CRYPTO_ERROR;
    }
    return _fdb_compact(fhandle, nullptr, BLK_NOT_FOUND);
}

LIBFDB_API
fdb_status fdb_rekey(fdb_file_handle* fhandle, fdb_encryption_key new_key) {
    return fdb_catch_exceptions(
            [&]() { return fdb_rekey_impl(fhandle, new_key); });
}

static fdb_status fdb_switch_compaction_mode_impl(fdb_file_handle* fhandle,
                                                  fdb_compaction_mode_t mode,
                                                  size_t new_threshold) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    fdb_status fs;
    fdb_kvs_handle *handle = fhandle->root;
    fdb_config config;

    if (new_threshold > 100) {
        return FDB_RESULT_INVALID_ARGS;
    }

    config = handle->config;
    if (handle->config.compaction_mode != mode) {
        if (handle->file->get_ref_count() > 1) {
            // all the other handles referring this file should be closed
            return FDB_RESULT_FILE_IS_BUSY;
        }
        /* TODO: In current code, we assume that all the other handles referring
         * the same database file should be closed before calling this API and
         * any open API calls should not be made until the completion of this API.
         */

        if (handle->config.compaction_mode == FDB_COMPACTION_AUTO) {
            // 1. deregister from compactor (by calling fdb_close)
            // 2. remove [filename].meta
            // 3. rename [filename].[n] as [filename]

            // set compaction flag to avoid auto compaction.
            // we will not clear this flag again becuase this file will be
            // deregistered by calling _fdb_close().
            if (Compactor::instance().switch_compaction_flag(handle->file,
                                                             true) == false) {
                return FDB_RESULT_FILE_IS_BUSY;
            }

            const std::string vfilename = handle->filename;
            const std::string filename = handle->file->filename;
            fs = _fdb_close(handle);
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }
            const std::string metafile = vfilename + ".meta";
            if (remove(metafile.c_str()) < 0) {
                return FDB_RESULT_FILE_REMOVE_FAIL;
            }
            if (rename(filename.c_str(), vfilename.c_str()) < 0) {
                return FDB_RESULT_FILE_RENAME_FAIL;
            }
            config.compaction_mode = FDB_COMPACTION_MANUAL;
            fs = _fdb_open(
                    handle, vfilename.c_str(), FilenameMode::Virtual, &config);
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }
        } else if (handle->config.compaction_mode == FDB_COMPACTION_MANUAL) {
            // 1. rename [filename] as [filename].rev_num
            const std::string vfilename = handle->file->filename;
            const std::string filename =
                    compactor_get_next_filename(handle->file->filename.c_str());
            fs = _fdb_close(handle);
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }
            if (rename(vfilename.c_str(), filename.c_str()) < 0) {
                return FDB_RESULT_FILE_RENAME_FAIL;
            }
            config.compaction_mode = FDB_COMPACTION_AUTO;
            config.compaction_threshold = new_threshold;
            fs = _fdb_open(
                    handle, vfilename.c_str(), FilenameMode::Virtual, &config);
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }

        } else {
            return FDB_RESULT_INVALID_ARGS;
        }
    } else {
        if (handle->config.compaction_mode == FDB_COMPACTION_AUTO) {
            // change compaction threshold of the existing file
            Compactor::instance().change_threshold(handle->file, new_threshold);
        }
    }
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_switch_compaction_mode(fdb_file_handle* fhandle,
                                      fdb_compaction_mode_t mode,
                                      size_t new_threshold) {
    return fdb_catch_exceptions([&]() {
        return fdb_switch_compaction_mode_impl(fhandle, mode, new_threshold);
    });
}

static fdb_status fdb_set_daemon_compaction_interval_impl(
        fdb_file_handle* fhandle, size_t interval) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    fdb_kvs_handle *handle = fhandle->root;

    if (handle->config.compaction_mode == FDB_COMPACTION_AUTO) {
        return Compactor::instance().set_compaction_interval(handle->file,
                                                             interval);
    }
    return FDB_RESULT_INVALID_CONFIG;
}

LIBFDB_API
fdb_status fdb_set_daemon_compaction_interval(fdb_file_handle* fhandle,
                                              size_t interval) {
    return fdb_catch_exceptions([&]() {
        return fdb_set_daemon_compaction_interval_impl(fhandle, interval);
    });
}

static fdb_status fdb_close_impl(fdb_file_handle* fhandle) {
    if (!fhandle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    fdb_status fs;
    if (fhandle->root->config.auto_commit &&
        fhandle->root->file->get_ref_count() == 1) {
        // auto commit mode & the last handle referring the file
        // commit file before close only if WAL has unflushed data..
        if (fhandle->root->file->wal->get_dirty_status() ==
            WalDirtyStatus::Dirty) {
            // Since auto-commit ensures WAL flushed commit, if WAL is dirty
            // then it means that there is uncommitted data present
            fs = fdb_commit(fhandle, FDB_COMMIT_MANUAL_WAL_FLUSH);
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }
        }
    }

    fhandle->root->file->fhandle_remove(fhandle);
    fs = _fdb_close_root(fhandle->root);
    if (fs == FDB_RESULT_SUCCESS) {
        fdb_file_handle_close_all(fhandle);
        fdb_file_handle_free(fhandle);
    } else {
        fhandle->root->file->fhandle_add(fhandle);
    }
    return fs;
}

LIBFDB_API
fdb_status fdb_close(fdb_file_handle* fhandle) {
    return fdb_catch_exceptions([&]() { return fdb_close_impl(fhandle); });
}

fdb_status _fdb_close_root(fdb_kvs_handle *handle)
{
    fdb_status fs;

    if (!handle) {
        return FDB_RESULT_SUCCESS;
    }
    if (handle->kvs) {
        if (handle->kvs->type == KvsType::Sub) {
            return fdb_kvs_close(handle);
        }
        if (handle->kvs->type == KvsType::Root) {
            // close all sub-handles
            fs = fdb_kvs_close_all(handle);
            if (fs != FDB_RESULT_SUCCESS) {
                return fs;
            }
        }
    }
    if (handle->file->sb &&
        !(handle->config.flags & FDB_OPEN_FLAG_RDONLY)) {
        // sync superblock before close (only for writable handles)
        fdb_sync_db_header(handle);
        bool updated = sb_update_header(handle);
        if (updated) {
            sb_sync_circular(handle);
        }
    }

    fs = _fdb_close(handle);
    if (fs == FDB_RESULT_SUCCESS) {
        fdb_kvs_info_free(handle);
        delete handle;
    }
    return fs;
}

fdb_status _fdb_close(fdb_kvs_handle *handle)
{
    fdb_status fs;
    if (!(handle->config.flags & FDB_OPEN_FLAG_RDONLY)) {
        if (handle->config.compaction_mode == FDB_COMPACTION_AUTO) {
            // read-only file is not registered in compactor
            Compactor::instance().deregister_file(handle->file);
        }
    }

    handle->bhandle->end();
    handle->bhandle->reset();

    if (handle->shandle) { // must close wal_snapshot before file
        handle->shandle->release();
        handle->file->dirty_update_close_node(
                handle->bhandle->get_dirty_update());
        handle->bhandle->clear_dirty_update();
    }

    fs = handle->file->close(handle->config.cleanup_cache_onclose,
                             handle->filename,
                             &handle->log_callback);
    if (fs != FDB_RESULT_SUCCESS) {
        return fs;
    }
    // also resets the pointers, as the handle may be opened again (e.g. by
    // fdb_check_file_reopen())
    _fdb_free_handle_members(handle);

    return fs;
}

static fdb_status fdb_destroy_impl(const char* filename,
                                   fdb_config* fdbconfig) {
    fdb_config config;
    FileMgrConfig fconfig;
    fdb_status status = FDB_RESULT_SUCCESS;

    if (filename == nullptr) {
        return FDB_RESULT_INVALID_ARGS;
    }
    // Same limit as fdb_open()
    if (strlen(filename) > (FDB_MAX_FILENAME_LEN - 8)) {
        return FDB_RESULT_TOO_LONG_FILENAME;
    }

    if (fdbconfig) {
        if (validate_fdb_config(fdbconfig)) {
            config = *fdbconfig;
        } else {
            return FDB_RESULT_INVALID_CONFIG;
        }
    } else {
        config = get_default_config();
    }

    if (!compactor_is_valid_mode(filename, &config)) {
        status = FDB_RESULT_INVALID_COMPACTION_MODE;
        return status;
    }

    _fdb_init_file_config(&config, &fconfig);

    std::scoped_lock init_guard(initial_lock);
    auto open_guard = FileMgr::lock_open(&fconfig);

    // Destroy file whose name is exactly matched.
    // In auto compaction mode, exact matching file name will not exist in
    // file system, so we allow failure returned by this function.
    status = FileMgr::destroy_file(filename, &fconfig, nullptr);
    if (status != FDB_RESULT_SUCCESS &&
        config.compaction_mode != FDB_COMPACTION_AUTO) {
        return status;
    }

    if (config.compaction_mode == FDB_COMPACTION_AUTO) {
        // Destroy all files whose prefix is matched.
        status = Compactor::instance().destroy_file(filename, &config);
        if (status != FDB_RESULT_SUCCESS) {
            return status;
        }
    }

    return status;
}

LIBFDB_API
fdb_status fdb_destroy(const char* filename, fdb_config* fdbconfig) {
    return fdb_catch_exceptions(
            [&]() { return fdb_destroy_impl(filename, fdbconfig); });
}

static fdb_status fdb_get_latency_stats_impl(fdb_file_handle* fhandle,
                                             fdb_latency_stat* stat,
                                             fdb_latency_stat_type type) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!stat || type >= FDB_LATENCY_NUM_STATS) {
        return FDB_RESULT_INVALID_ARGS;
    }

    if (!fhandle->root->file) {
        return FDB_RESULT_FILE_NOT_OPEN;
    }

    fhandle->root->file->get_latency_stat(type, stat);

    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_get_latency_stats(fdb_file_handle* fhandle,
                                 fdb_latency_stat* stat,
                                 fdb_latency_stat_type type) {
    return fdb_catch_exceptions(
            [&]() { return fdb_get_latency_stats_impl(fhandle, stat, type); });
}

static const char* fdb_latency_stat_name_impl(fdb_latency_stat_type type) {
    return filemgr_latency_stat_name(type);
}

LIBFDB_API
const char* fdb_latency_stat_name(fdb_latency_stat_type type) {
    return fdb_catch_exceptions_with_fallback(
            static_cast<const char*>(nullptr),
            [&]() { return fdb_latency_stat_name_impl(type); });
}

// roughly estimate the space occupied db handle HANDLE
static size_t fdb_estimate_space_used_impl(fdb_file_handle* fhandle) {
    size_t ret = 0;
    size_t datasize;
    size_t nlivenodes;
    fdb_kvs_handle* handle = nullptr;
    FileMgr* file;

    if (!fhandle) {
        return 0;
    }

    handle = fhandle->root;

    fdb_check_file_reopen(handle);
    fdb_sync_db_header(handle);

    file = handle->file;

    datasize = kvs_stat_get_sum(file, KvsStatAttr::DataSize);
    nlivenodes = kvs_stat_get_sum(file, KvsStatAttr::NumLiveNodes);

    ret = datasize;
    ret += nlivenodes * handle->config.blocksize;
    ret += handle->file->wal->get_datasize();

    return ret;
}

LIBFDB_API
size_t fdb_estimate_space_used(fdb_file_handle* fhandle) {
    return fdb_catch_exceptions_with_fallback(
            size_t{0}, [&]() { return fdb_estimate_space_used_impl(fhandle); });
}

static size_t fdb_estimate_space_used_from_impl(fdb_file_handle* fhandle,
                                                fdb_snapshot_marker_t marker) {
    size_t ret = 0;
    fdb_kvs_handle *handle;
    FileMgr* file;
    bid_t hdr_bid = BLK_NOT_FOUND;
    uint8_t header_buf[FDB_BLOCKSIZE];
    bid_t trie_root_bid = BLK_NOT_FOUND;
    bid_t seq_root_bid = BLK_NOT_FOUND;
    bid_t stale_root_bid = BLK_NOT_FOUND;
    uint64_t ndocs;
    uint64_t ndeletes;
    uint64_t nlivenodes;
    uint64_t datasize;
    uint64_t last_wal_flush_hdr_bid;
    uint64_t kv_info_offset;
    uint64_t header_flags;
    char* compacted_filename;
    fdb_status status;

    if (!fhandle || !marker) {
        return 0;
    }
    handle = fhandle->root;
    if (!handle->file) {
        fdb_log(&handle->log_callback, FDB_RESULT_FILE_NOT_OPEN,
                "File not open.");
        return 0;
    }

    fdb_check_file_reopen(handle);
    fdb_sync_db_header(handle);

    // Start loading from current header
    file = handle->file;

    // Reverse scan the file only summing up the delta.....
    while (marker <= hdr_bid) {
        std::optional<FileMgrHeaderInfo> header;
        if (hdr_bid == BLK_NOT_FOUND) {
            hdr_bid = handle->last_hdr_bid;
            auto fetched = file->fetch_header(
                    hdr_bid, header_buf, &handle->log_callback);
            if (!fetched) {
                fdb_log(&handle->log_callback,
                        fetched.error(),
                        "Failure to fetch DB header.");
                return 0;
            }
            header = *fetched;
        } else {
            header = file->fetch_prev_header(
                    hdr_bid, header_buf, &handle->log_callback);
            hdr_bid = header ? header->bid : BLK_NOT_FOUND;
        }
        if (!header || header->len == 0) {
            status = FDB_RESULT_KV_STORE_NOT_FOUND; // can't work without header
            fdb_log(&handle->log_callback, status, "Failure to find DB header.");
            return 0;
        }

        const uint64_t deltasize = header->deltasize;
        const uint64_t version = header->version;
        fdb_fetch_header(version,
                         header_buf,
                         &trie_root_bid,
                         &seq_root_bid,
                         &stale_root_bid,
                         &ndocs,
                         &ndeletes,
                         &nlivenodes,
                         &datasize,
                         &last_wal_flush_hdr_bid,
                         &kv_info_offset,
                         &header_flags,
                         &compacted_filename,
                         nullptr);
        if (marker == hdr_bid) { // for the oldest header, sum up full values
            ret += datasize;
            ret += nlivenodes * handle->config.blocksize;
            break;
        }
        // for headers upto oldest header, sum up only deltas..
        ret += deltasize; // root kv store or single kv instance mode
        if (kv_info_offset != BLK_NOT_FOUND) { // Multi kv instance mode..
            DocioObject doc;
            memset(&doc, 0, sizeof(DocioObject));
            auto doc_res =
                    handle->dhandle->read_doc(kv_info_offset, &doc, true);
            if (!doc_res || *doc_res == 0) {
                fdb_log(&handle->log_callback,
                        !doc_res ? doc_res.error() : FDB_RESULT_READ_FAIL,
                        "Read failure estimate_space_used.");
                return 0;
            }
            ret += _kvs_stat_get_sum_attr(
                    doc.body, version, KvsStatAttr::DeltaSize);

            free_docio_object(&doc, 1, 1, 1);
        }
    }

    return ret;
}

LIBFDB_API
size_t fdb_estimate_space_used_from(fdb_file_handle* fhandle,
                                    fdb_snapshot_marker_t marker) {
    return fdb_catch_exceptions_with_fallback(size_t{0}, [&]() {
        return fdb_estimate_space_used_from_impl(fhandle, marker);
    });
}

static fdb_status fdb_get_file_info_impl(fdb_file_handle* fhandle,
                                         fdb_file_info* info) {
    uint64_t ndocs, ndeletes;
    fdb_kvs_handle *handle;

    if (!fhandle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!info) {
        return FDB_RESULT_INVALID_ARGS;
    }
    handle = fhandle->root;

    fdb_check_file_reopen(handle);
    fdb_sync_db_header(handle);

    if (handle->config.compaction_mode == FDB_COMPACTION_AUTO) {
        // compaction daemon mode
        info->filename = handle->filename;
    } else {
        info->filename = handle->file->filename.c_str();
    }

    if (handle->shandle) {
        // handle for snapshot
    } else {
        info->new_filename = nullptr;
    }

    // Note that doc_count includes the number of WAL entries, which might
    // incur an incorrect estimation. However, after the WAL flush, the doc
    // counter becomes consistent. We plan to devise a new way of tracking
    // the number of docs in a database instance.
    size_t wal_docs = handle->file->wal->get_num_docs();
    size_t wal_deletes = handle->file->wal->get_num_deletes();
    size_t wal_n_inserts = wal_docs - wal_deletes;

    ndocs = kvs_stat_get_sum(handle->file, KvsStatAttr::NumDocs);

    if (ndocs + wal_n_inserts < wal_deletes) {
        info->doc_count = 0;
    } else {
        if (ndocs) {
            info->doc_count = ndocs + wal_n_inserts - wal_deletes;
        } else {
            info->doc_count = wal_n_inserts;
        }
    }

    ndeletes = kvs_stat_get_sum(handle->file, KvsStatAttr::NumDeletes);
    if (ndeletes) { // not accurate since some ndeletes may be wal_deletes
        info->deleted_count = ndeletes + wal_deletes;
    } else { // this is accurate since it reflects only wal_ndeletes
        info->deleted_count = wal_deletes;
    }

    info->space_used = fdb_estimate_space_used(fhandle);
    info->file_size = handle->file->get_pos();

    // Get the number of KV store instances in a given ForestDB file.
    KvsHeader* kv_header = handle->file->kv_header;
    size_t num = 1; // default KV store.
    if (kv_header) {
        std::scoped_lock kv_header_guard(kv_header->mutex);
        num += kv_header->num_kv_stores;
    }
    info->num_kv_stores = num;

    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_get_file_info(fdb_file_handle* fhandle, fdb_file_info* info) {
    return fdb_catch_exceptions(
            [&]() { return fdb_get_file_info_impl(fhandle, info); });
}

static fdb_status fdb_get_all_snap_markers_impl(
        fdb_file_handle* fhandle,
        fdb_snapshot_info_t** markers_out,
        uint64_t* num_markers) {
    fdb_kvs_handle *handle;
    bid_t hdr_bid;
    size_t header_len;
    uint8_t header_buf[FDB_BLOCKSIZE];
    bid_t trie_root_bid = BLK_NOT_FOUND;
    bid_t seq_root_bid = BLK_NOT_FOUND;
    bid_t stale_root_bid = BLK_NOT_FOUND;
    uint64_t ndocs;
    uint64_t ndeletes;
    uint64_t nlivenodes;
    uint64_t datasize;
    uint64_t last_wal_flush_hdr_bid;
    uint64_t kv_info_offset;
    uint64_t header_flags;
    uint64_t version;
    char *compacted_filename;
    fdb_seqnum_t seqnum;
    fdb_snapshot_info_t *markers;
    int i;
    uint64_t size, array_size;
    filemgr_header_revnum_t revnum;
    fdb_status status = FDB_RESULT_SUCCESS;

    if (!fhandle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    if (!markers_out || !num_markers) {
        return FDB_RESULT_INVALID_ARGS;
    }

    handle = fhandle->root;
    if (!handle->file) {
        return FDB_RESULT_FILE_NOT_OPEN;
    }

    fdb_check_file_reopen(handle);
    fdb_sync_db_header(handle);

    // There are as many DB headers in a file as the file's header revision num
    array_size = handle->cur_header_revnum - sb_get_min_live_revnum(handle->file);
    if (!array_size) {
        return FDB_RESULT_NO_DB_INSTANCE;
    }
    markers = (fdb_snapshot_info_t *)calloc(array_size, sizeof(fdb_snapshot_info_t));
    if (!markers) { // LCOV_EXCL_START
        return FDB_RESULT_ALLOC_FAIL;
    } // LCOV_EXCL_STOP

    // Start loading from current header
    seqnum = handle->seqnum;
    hdr_bid = handle->last_hdr_bid;
    header_len = handle->file->header.size;
    size = 0;

    uint64_t num_keeping_headers =
            handle->file->config->num_keeping_headers.load(
                    std::memory_order_relaxed);

    // Reverse scan the file to locate the DB header with seqnum marker
    for (i = 0; header_len; ++i, ++size) {
        if (handle->config.block_reusing_threshold > 0 &&
            handle->config.block_reusing_threshold < 100 &&
            size >= num_keeping_headers) {
            // if block reuse is enabled,
            // do not allow to scan beyond the config parameter
            break;
        }

        std::optional<FileMgrHeaderInfo> header;
        if (i == 0) {
            auto fetched = handle->file->fetch_header(
                    handle->last_hdr_bid, header_buf, &handle->log_callback);
            if (fetched) {
                header = *fetched;
            }
        } else {
            if ((uint64_t)i >= array_size) {
                break;
            }
            header = handle->file->fetch_prev_header(
                    hdr_bid, header_buf, &handle->log_callback);
            if (header) {
                hdr_bid = header->bid;
                seqnum = header->seqnum;
            }
        }
        if (!header || header->len == 0) {
            break; // header doesn't exist, terminate iteration
        }
        header_len = header->len;
        revnum = header->revnum;
        version = header->version;
        if (ver_superblock_support(version) &&
            revnum < sb_get_min_live_revnum(handle->file)) {
            break; // eariler than the last block reclaiming
        }

        fdb_fetch_header(version,
                         header_buf,
                         &trie_root_bid,
                         &seq_root_bid,
                         &stale_root_bid,
                         &ndocs,
                         &ndeletes,
                         &nlivenodes,
                         &datasize,
                         &last_wal_flush_hdr_bid,
                         &kv_info_offset,
                         &header_flags,
                         &compacted_filename,
                         nullptr);
        markers[i].marker = (fdb_snapshot_marker_t)hdr_bid;
        if (kv_info_offset == BLK_NOT_FOUND) { // Single kv instance mode
            markers[i].num_kvs_markers = 1;
            markers[i].kvs_markers = (fdb_kvs_commit_marker_t *)malloc(
                                            sizeof(fdb_kvs_commit_marker_t));
            if (!markers[i].kvs_markers) { // LCOV_EXCL_START
                fdb_free_snap_markers(markers, i);
                return FDB_RESULT_ALLOC_FAIL;
            } // LCOV_EXCL_STOP
            markers[i].kvs_markers->seqnum = seqnum;
            markers[i].kvs_markers->kv_store_name = nullptr;
        } else { // Multi kv instance mode
            DocioObject doc;
            memset(&doc, 0, sizeof(DocioObject));
            auto doc_res =
                    handle->dhandle->read_doc(kv_info_offset, &doc, true);
            if (!doc_res || *doc_res == 0) {
                fdb_free_snap_markers(markers, i);
                return !doc_res ? doc_res.error() : FDB_RESULT_READ_FAIL;
            }
            status = _fdb_kvs_get_snap_info(
                    {static_cast<const uint8_t*>(doc.body), doc.length.bodylen},
                    version,
                    &markers[i]);
            if (status != FDB_RESULT_SUCCESS) { // LCOV_EXCL_START
                fdb_free_snap_markers(markers, i);
                return status;
            } // LCOV_EXCL_STOP
            if (seqnum) {
                // default KVS has been used
                // add the default KVS info
                int idx = markers[i].num_kvs_markers - 1;
                markers[i].kvs_markers[idx].seqnum = seqnum;
                markers[i].kvs_markers[idx].kv_store_name = nullptr;
            } else {
                // do not count default KVS .. decrease it by one.
                markers[i].num_kvs_markers--;
            }
            free_docio_object(&doc, 1, 1, 1);
        }
    }

    *markers_out = markers;
    *num_markers = size;

    return status;
}

LIBFDB_API
fdb_status fdb_get_all_snap_markers(fdb_file_handle* fhandle,
                                    fdb_snapshot_info_t** markers_out,
                                    uint64_t* num_markers) {
    return fdb_catch_exceptions([&]() {
        return fdb_get_all_snap_markers_impl(fhandle, markers_out, num_markers);
    });
}

static fdb_status fdb_free_snap_markers_impl(fdb_snapshot_info_t* markers,
                                             uint64_t size) {
    uint64_t i;
    int64_t kvs_idx;
    if (!markers || !size) {
        return FDB_RESULT_INVALID_ARGS;
    }
    for (i = 0; i < size; ++i) {
        kvs_idx = markers[i].num_kvs_markers;
        if (kvs_idx) {
            for (kvs_idx = kvs_idx - 1; kvs_idx >=0; --kvs_idx) {
                free(markers[i].kvs_markers[kvs_idx].kv_store_name);
            }
            free(markers[i].kvs_markers);
        }
    }
    free(markers);
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_free_snap_markers(fdb_snapshot_info_t* markers, uint64_t size) {
    return fdb_catch_exceptions(
            [&]() { return fdb_free_snap_markers_impl(markers, size); });
}

static size_t fdb_get_buffer_cache_used_impl() {
    if (!fdb_initialized) {
        return 0;
    }

    return (size_t)FileMgr::get_bcache_used_space();
}

LIBFDB_API
size_t fdb_get_buffer_cache_used() {
    return fdb_catch_exceptions_with_fallback(
            size_t{0}, [&]() { return fdb_get_buffer_cache_used_impl(); });
}

static fdb_status fdb_cancel_compaction_impl(fdb_file_handle* fhandle) {
    if (!fhandle) {
        return FDB_RESULT_INVALID_HANDLE;
    }

    fdb_kvs_handle *super_handle = fhandle->root;

    super_handle->file->lock_writer();
    super_handle->file->set_cancel_compaction(true);

    // TODO: Find a better way of cacncelling the ongoing compaction task.
    unsigned int sleep_time = 10000; // 10 ms.
    file_status_t fstatus = super_handle->file->get_file_status();
    while (fstatus == file_status_t::FILE_COMPACT_OLD) {
        super_handle->file->unlock_writer();
        decaying_usleep(&sleep_time, 1000000);
        super_handle->file->lock_writer();
        fstatus = super_handle->file->get_file_status();
    }
    super_handle->file->set_cancel_compaction(false);
    super_handle->file->unlock_writer();
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_cancel_compaction(fdb_file_handle* fhandle) {
    return fdb_catch_exceptions(
            [&]() { return fdb_cancel_compaction_impl(fhandle); });
}

static fdb_status fdb_set_block_reusing_params_impl(
        fdb_file_handle* fhandle,
        size_t block_reusing_threshold,
        size_t num_keeping_headers) {
    if (!fhandle || !fhandle->root) {
        return FDB_RESULT_INVALID_HANDLE;
    }
    FileMgr* file = fhandle->root->file;
    file->config->block_reusing_threshold.store(block_reusing_threshold,
                                                std::memory_order_relaxed);
    file->config->num_keeping_headers.store(num_keeping_headers,
                                            std::memory_order_relaxed);
    return FDB_RESULT_SUCCESS;
}

LIBFDB_API
fdb_status fdb_set_block_reusing_params(fdb_file_handle* fhandle,
                                        size_t block_reusing_threshold,
                                        size_t num_keeping_headers) {
    return fdb_catch_exceptions([&]() {
        return fdb_set_block_reusing_params_impl(
                fhandle, block_reusing_threshold, num_keeping_headers);
    });
}

static fdb_status fdb_shutdown_impl() {
    fdb_status ret = FDB_RESULT_SUCCESS;
    {
        std::scoped_lock guard(initial_lock);
        if (!fdb_initialized) {
            // ForestDB is already shut down
            return ret;
        }
        Compactor::instance().shutdown();
        ret = FileMgr::shutdown();
        if (ret == FDB_RESULT_SUCCESS) {
            fdb_initialized = false;
        }
        // else: some file may be still open...
    }
    _dbg_destroy_altstack();
    return ret;
}

LIBFDB_API
fdb_status fdb_shutdown() {
    return fdb_catch_exceptions([&]() { return fdb_shutdown_impl(); });
}

static const char* fdb_get_lib_version_impl() {
    return FORESTDB_VERSION;
}

LIBFDB_API
const char* fdb_get_lib_version() {
    return fdb_catch_exceptions_with_fallback(
            static_cast<const char*>("unknown"),
            [&]() { return fdb_get_lib_version_impl(); });
}

static const char* fdb_get_file_version_impl(fdb_file_handle* fhandle) {
    if (!fhandle || !fhandle->root) {
        return "Error: file not opened yet!!!";
    }
    return ver_get_version_string(fhandle->root->file->version);
}

LIBFDB_API
const char* fdb_get_file_version(fdb_file_handle* fhandle) {
    return fdb_catch_exceptions_with_fallback(
            static_cast<const char*>("unknown"),
            [&]() { return fdb_get_file_version_impl(fhandle); });
}

#ifndef __APPLE__
#include <string>
#include <map>
#endif

static int fdb_validate_files_impl(const size_t num_filenames,
                                   const char** filenames) {
    fdb_status s;
    fdb_file_handle* fhandle;
    fdb_config config;

    if (!num_filenames || !filenames) {
        // Invalid arguments
        return -1;
    }

    // File name should be XXX.0, XXX.1, XXX.2, ...
    // Otherwise, it will result in undefined behavior.
    std::map<int, std::string> sorted_filenames;
    for (size_t i=0; i<num_filenames; ++i) {
        std::string str(filenames[i]);
        size_t last_dot_pos = str.rfind(".");
        if (last_dot_pos == std::string::npos) {
            // Invalid filename.
            return -1;
        }
        std::string suffix = str.substr(last_dot_pos+1);
        int compaction_no = atoi(suffix.c_str());
        if (compaction_no == 0 && suffix != "0") {
            // This means that suffix doesn't contain compaction number.
            return -1;
        }
        sorted_filenames.insert( std::make_pair(compaction_no, str) );
    }

    config = fdb_get_default_config();
    // Note: READ_ONLY flag prevents compaction recovery,
    //       so we open FDB file without it.

    int valid_file_number = 0;
    for (auto& entry: sorted_filenames) {
        s = fdb_open(&fhandle, entry.second.c_str(), &config);
        if (s != FDB_RESULT_SUCCESS) {
            // Broken file, previous file is the last valid one.
            valid_file_number--;
            break;
        }
        if (fhandle->root->file->is_successfully_compacted() ||
            strcmp(fhandle->root->file->filename.c_str(),
                   entry.second.c_str())) {
            // 1) 'successfully_compacted' flag support version:
            //    -> just check flag
            // 2) Otherwise: if opened file name is different
            //    to original -> this implies that compaction succeeded.
            valid_file_number++;
            s = fdb_close(fhandle);
        } else {
            s = fdb_close(fhandle);
            break;
        }
    }

    if (valid_file_number >= (int)num_filenames) {
        // All files are valid.
        // Return the last index number.
        valid_file_number = num_filenames - 1;
    }

    return valid_file_number;
}

LIBFDB_API
int fdb_validate_files(const size_t num_filenames, const char** filenames) {
    return fdb_catch_exceptions_with_fallback(-1, [&]() {
        return fdb_validate_files_impl(num_filenames, filenames);
    });
}
