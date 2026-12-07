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

#ifndef _JSAHN_BTREEBLOCK_H
#define _JSAHN_BTREEBLOCK_H

#include <memory>
#include <vector>

#include "avltree.h"
#include "btree.h"
#include "filemgr.h"
#include "libforestdb/fdb_errors.h"
#include "list.h"
#include "raii_utils.h"

struct btreeblk_block;

struct btreeblk_subblocks {
    bid_t bid = BLK_NOT_FOUND;
    uint32_t sb_size = 0;
    uint16_t nblocks = 0;
    std::vector<uint8_t> bitmap;
};

struct btreeblk_handle {
    btreeblk_handle() {
        list_init(&alc_list);
        list_init(&read_list);
    }
    ~btreeblk_handle();
    btreeblk_handle(const btreeblk_handle&) = delete;
    btreeblk_handle& operator=(const btreeblk_handle&) = delete;

    /**
     * Create and initialize a new btreeblk_handle.
     *
     * @param file File manager backing this handle.
     * @param nodesize B+tree node size in bytes.
     * @param log_callback Optional error logging callback.
     * @return Owning pointer to the initialized handle.
     */
    static std::unique_ptr<btreeblk_handle> create(
            struct filemgr* file,
            uint32_t nodesize,
            err_log_callback* log_callback = nullptr);

    /**
     * Initialize the handle.
     *
     * @param file_arg the file the B+tree nodes are stored in
     * @param nodesize_arg the B+tree node size in bytes
     */
    void init(struct filemgr* file_arg, uint32_t nodesize_arg);
    /** Release the resources set up by init(). */
    void reset();
    void reset_subblock_info();
    void discard_blocks();
    /** Write all dirty blocks to the file. */
    fdb_status end();
    fdb_status operation_end();

    void set_dirty_update(struct filemgr_dirty_update_node* node) {
        dirty_update = node;
    }
    void set_dirty_update_writer(struct filemgr_dirty_update_node* node) {
        dirty_update_writer = node;
    }
    void clear_dirty_update() {
        dirty_update = dirty_update_writer = nullptr;
    }
    struct filemgr_dirty_update_node* get_dirty_update() {
        return dirty_update;
    }

    // The block operations used by the B+trees (see btreeblk_get_ops())
    void* alloc(bid_t* bid);
    void* alloc_sub(bid_t* bid);
    void* enlarge_node(bid_t old_bid, size_t req_size, bid_t* new_bid);
    void* read(bid_t bid);
    void* move(bid_t bid, bid_t* new_bid);
    void remove(bid_t bid);
    int is_writable(bid_t bid);
    size_t get_size(bid_t bid);
    void set_dirty(bid_t bid);

    uint32_t nodesize = 0;
    uint16_t nnodeperblock = 0;
    int64_t nlivenodes = 0;
    int64_t ndeltanodes = 0;
    struct list alc_list{};
    struct list read_list{};
    struct filemgr* file = nullptr;
    err_log_callback* log_callback = nullptr;

    std::vector<AlignedBufferPtr> blockpool;

    uint32_t nsb = 0;
    std::vector<btreeblk_subblocks> sb;
    // dirty update entry for read
    struct filemgr_dirty_update_node* dirty_update = nullptr;
    // dirty update entry for the current WAL flushing
    struct filemgr_dirty_update_node* dirty_update_writer = nullptr;

private:
    void get_aligned_block(struct btreeblk_block* block);
    void free_aligned_block(struct btreeblk_block* block);
    void* alloc_impl(bid_t* bid, int sb_no);
    void encode(struct btreeblk_block* block);
    void decode(struct btreeblk_block* block);
    void* read_impl(bid_t bid, int sb_no);
    void add_stale_block(uint64_t pos, uint32_t len);
    void set_sb_no(bid_t bid, int sb_no);
    void free_dirty_block(struct btreeblk_block* block);
    fdb_status write_dirty_block(struct btreeblk_block* block);
};

BTreeBlkOps* btreeblk_get_ops();

#endif
