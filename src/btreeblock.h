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
};

struct btree_blk_ops *btreeblk_get_ops();
void btreeblk_init(struct btreeblk_handle *handle, struct filemgr *file,
                   uint32_t nodesize);

INLINE void btreeblk_set_dirty_update(struct btreeblk_handle *handle,
                                      struct filemgr_dirty_update_node *node)
{
    handle->dirty_update = node;
}

INLINE void btreeblk_set_dirty_update_writer(struct btreeblk_handle *handle,
                                             struct filemgr_dirty_update_node *node)
{
    handle->dirty_update_writer = node;
}

INLINE void btreeblk_clear_dirty_update(struct btreeblk_handle *handle)
{
    handle->dirty_update = handle->dirty_update_writer = NULL;
}

INLINE struct filemgr_dirty_update_node*
       btreeblk_get_dirty_update(struct btreeblk_handle *handle)
{
    return handle->dirty_update;
}

void btreeblk_reset_subblock_info(struct btreeblk_handle *handle);
void btreeblk_free(struct btreeblk_handle *handle);
void btreeblk_discard_blocks(struct btreeblk_handle *handle);
fdb_status btreeblk_end(struct btreeblk_handle *handle);

#endif
