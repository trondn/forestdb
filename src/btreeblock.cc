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

#include "common.h"
#include "btreeblock.h"
#include "fdb_internal.h"

#ifdef __DEBUG
#ifndef __DEBUG_BTREEBLOCK
    #undef DBG
    #undef DBGCMD
    #define DBG(...)
    #define DBGCMD(...)
#endif
#endif

struct btreeblk_block {
    bid_t bid;
    int sb_no;
    uint32_t pos;
    uint8_t dirty;
    uint8_t age;
    void* addr;
    struct list_elem le;
    struct avl_node avl;
};

void btreeblk_handle::get_aligned_block(struct btreeblk_block* block) {
    if (!blockpool.empty()) {
        block->addr = blockpool.back().release();
        blockpool.pop_back();
        return;
    }
    // no free addr .. create
    block->addr = make_aligned_buffer(file->blocksize).release();
}

void btreeblk_handle::free_aligned_block(struct btreeblk_block* block) {
    if (!block->addr) {
        return;
    }
    // return aligned buffer to pool
    blockpool.emplace_back(static_cast<uint8_t*>(block->addr));
    block->addr = nullptr;
}

// LCOV_EXCL_START
inline int is_subblock(bid_t subbid) {
    uint8_t flag;
    flag = (subbid >> (8 * (sizeof(bid_t)-2))) & 0x00ff;
    return flag;
}
// LCOV_EXCL_STOP

inline void bid2subbid(bid_t bid,
                       size_t subblock_no,
                       size_t idx,
                       bid_t* subbid) {
    bid_t flag;
    // to distinguish subblock_no==0 to non-subblock
    subblock_no++;
    flag = (subblock_no << 5) | idx;
    *subbid = bid | (flag << (8 * (sizeof(bid_t)-2)));
}
inline void subbid2bid(bid_t subbid,
                       size_t* subblock_no,
                       size_t* idx,
                       bid_t* bid) {
    uint8_t flag;
    flag = (subbid >> (8 * (sizeof(bid_t)-2))) & 0x00ff;
    *subblock_no = flag >> 5;
    // to distinguish subblock_no==0 to non-subblock
    *subblock_no -= 1;
    *idx = flag & (0x20 - 0x01);
    *bid = ((bid_t)(subbid << 16)) >> 16;
}

void* btreeblk_handle::alloc_impl(bid_t* bid, int sb_no) {
    struct list_elem* e = list_end(&alc_list);
    struct btreeblk_block *block;
    uint32_t curpos;

    if (e) {
        block = _get_entry(e, struct btreeblk_block, le);
        if (block->pos <= (file->blocksize) - (nodesize)) {
            if (file->is_writable(block->bid)) {
                curpos = block->pos;
                block->pos += (nodesize);
                *bid = block->bid * nnodeperblock + curpos / (nodesize);
                return ((uint8_t *)block->addr + curpos);
            }
        }
    }

    // allocate new block from file manager
    block = (struct btreeblk_block *)mempool_alloc(sizeof(struct btreeblk_block));
    get_aligned_block(block);
    if (sb_no != -1) {
        // If this block is used as a sub-block container,
        // fill it with zero bytes for easy identifying
        // which region is allocated and which region is not.
        memset(block->addr, 0x0, nodesize);
    }
    block->sb_no = sb_no;
    block->pos = nodesize;
    block->bid = file->alloc(log_callback);
    block->dirty = 1;
    block->age = 0;

    // If a block is allocated but not written back into file (due to
    // various reasons), the corresponding byte offset in the file is filled
    // with garbage data so that it causes various unexpected behaviors.
    // To avoid this issue, populate block cache for the given BID before use it.
    uint8_t marker = BLK_MARKER_BNODE;
    file->write_offset(block->bid,
                       file->blocksize - 1,
                       std::span<uint8_t>(&marker, 1),
                       false,
                       log_callback);

    memset((uint8_t*)block->addr + nodesize - BLK_MARKER_SIZE,
           BLK_MARKER_BNODE,
           BLK_MARKER_SIZE);

    // btree bid differs to filemgr bid
    *bid = block->bid * nnodeperblock;
    list_push_back(&alc_list, &block->le);

    nlivenodes++;
    ndeltanodes++;

    return block->addr;
}
void* btreeblk_handle::alloc(bid_t* bid) {
    return alloc_impl(bid, -1);
}

void btreeblk_handle::encode(struct btreeblk_block* block) {
    size_t i, nsb_arg, sb_size, offset;
    void *addr;
    BNode* node;

    for (offset = 0; offset < nnodeperblock; ++offset) {
        if (block->sb_no > -1) {
            nsb_arg = sb[block->sb_no].nblocks;
            sb_size = sb[block->sb_no].sb_size;
        } else {
            nsb_arg = 1;
            sb_size = 0;
        }

        for (i = 0; i < nsb_arg; ++i) {
            addr = (uint8_t*)block->addr + (nodesize)*offset + sb_size * i;
            node = btree_get_bnode(addr);
            node->kvsize = _endian_encode(node->kvsize);
            node->flag = _endian_encode(node->flag);
            node->level = _endian_encode(node->level);
            node->nentry = _endian_encode(node->nentry);
        }
    }
}
void btreeblk_handle::decode(struct btreeblk_block* block) {
    size_t i, nsb_arg, sb_size, offset;
    void *addr;
    BNode* node;

    for (offset = 0; offset < nnodeperblock; ++offset) {
        if (block->sb_no > -1) {
            nsb_arg = sb[block->sb_no].nblocks;
            sb_size = sb[block->sb_no].sb_size;
        } else {
            nsb_arg = 1;
            sb_size = 0;
        }

        for (i = 0; i < nsb_arg; ++i) {
            addr = (uint8_t*)block->addr + (nodesize)*offset + sb_size * i;
            node = btree_get_bnode(addr);
            node->kvsize = _endian_decode(node->kvsize);
            node->flag = _endian_decode(node->flag);
            node->level = _endian_decode(node->level);
            node->nentry = _endian_decode(node->nentry);
        }
    }
}

void* btreeblk_handle::read_impl(bid_t bid, int sb_no) {
    struct list_elem* elm = nullptr;
    struct btreeblk_block* block = nullptr;
    bid_t _bid, filebid;
    int subblock;
    int offset;
    size_t sb_arg, idx;

    sb_arg = idx = 0;
    subbid2bid(bid, &sb_arg, &idx, &_bid);
    subblock = is_subblock(bid);
    filebid = _bid / nnodeperblock;
    offset = _bid % nnodeperblock;

    // check whether the block is in current lists
    // read list (clean or dirty)
    // list
    for (elm = list_begin(&read_list); elm; elm = list_next(elm)) {
        block = _get_entry(elm, struct btreeblk_block, le);
        if (block->bid == filebid) {
            block->age = 0;
            if (subblock) {
                return (uint8_t*)block->addr + (nodesize)*offset +
                       sb[sb_arg].sb_size * idx;
            } else {
                return (uint8_t*)block->addr + (nodesize)*offset;
            }
        }
    }

    // allocation list (dirty)
    for (elm = list_begin(&alc_list); elm; elm = list_next(elm)) {
        block = _get_entry(elm, struct btreeblk_block, le);
        if (block->bid == filebid && block->pos >= (nodesize)*offset) {
            block->age = 0;
            if (subblock) {
                return (uint8_t*)block->addr + (nodesize)*offset +
                       sb[sb_arg].sb_size * idx;
            } else {
                return (uint8_t*)block->addr + (nodesize)*offset;
            }
        }
    }

    // there is no block in lists
    // if miss, read from file and add item into read list
    block = (struct btreeblk_block *)mempool_alloc(sizeof(struct btreeblk_block));
    block->sb_no = (subblock) ? (sb_arg) : (sb_no);
    block->pos = (file->blocksize);
    block->bid = filebid;
    block->dirty = 0;
    block->age = 0;

    get_aligned_block(block);

    fdb_status status;
    if (dirty_update || dirty_update_writer) {
        // read from the given dirty update entry
        status = file->read_dirty(block->bid,
                                  block->addr,
                                  dirty_update,
                                  dirty_update_writer,
                                  log_callback,
                                  true);
    } else {
        // normal read
        status = file->read(block->bid, block->addr, log_callback, true);
    }
    if (status != FDB_RESULT_SUCCESS) {
        fdb_log(log_callback,
                status,
                "Failed to read the B+-Tree block (block id: %" _F64
                ", block address: %p)",
                block->bid,
                block->addr);
        free_aligned_block(block);
        mempool_free(block);
        return nullptr;
    }

    decode(block);

    list_push_front(&read_list, &block->le);

    if (subblock) {
        return (uint8_t*)block->addr + (nodesize)*offset +
               sb[sb_arg].sb_size * idx;
    } else {
        return (uint8_t*)block->addr + (nodesize)*offset;
    }
}

void* btreeblk_handle::read(bid_t bid) {
    return read_impl(bid, -1);
}

void btreeblk_handle::add_stale_block(uint64_t pos, uint32_t len) {
    file->add_stale_block(pos, len);
}

void* btreeblk_handle::move(bid_t bid, bid_t* new_bid) {
    void *old_addr, *new_addr;
    bid_t _bid, _new_bid;
    int i, subblock;
    size_t sb_arg, idx, new_idx;

    old_addr = new_addr = nullptr;
    sb_arg = idx = 0;
    subbid2bid(bid, &sb_arg, &idx, &_bid);
    subblock = is_subblock(bid);

    if (!subblock) {
        // normal block
        old_addr = read(bid);
        new_addr = alloc(new_bid);
        nlivenodes--;

        // move
        memcpy(new_addr, old_addr, (nodesize));

        // the entire block becomes stale
        add_stale_block(bid * nodesize, nodesize);

        return new_addr;
    } else {
        // subblock

        // move the target subblock
        // into the current subblock set
        old_addr = read_impl(_bid, sb_arg);

        new_idx = sb[sb_arg].nblocks;
        for (i = 0; i < sb[sb_arg].nblocks; ++i) {
            if (sb[sb_arg].bitmap[i] == 0) {
                new_idx = i;
                break;
            }
        }
        if (sb[sb_arg].bid == BLK_NOT_FOUND || new_idx == sb[sb_arg].nblocks ||
            !file->is_writable(sb[sb_arg].bid)) {
            // There is no free slot in the parent block, OR
            // the parent block is not writable.

            // Mark all unused subblocks in the current parent block as stale
            if (sb[sb_arg].bid != BLK_NOT_FOUND) {
                for (i = 0; i < sb[sb_arg].nblocks; ++i) {
                    if (sb[sb_arg].bitmap[i] == 0) {
                        add_stale_block((sb[sb_arg].bid * nodesize) +
                                                (i * sb[sb_arg].sb_size),
                                        sb[sb_arg].sb_size);
                    }
                }
            }

            // Allocate new parent block.
            new_addr = alloc_impl(&_new_bid, sb_arg);
            nlivenodes--;
            sb[sb_arg].bid = _new_bid;
            std::fill(sb[sb_arg].bitmap.begin(), sb[sb_arg].bitmap.end(), 0);
            new_idx = 0;
        } else {
            // just append to the current block
            new_addr = read_impl(sb[sb_arg].bid, sb_arg);
        }

        sb[sb_arg].bitmap[new_idx] = 1;
        bid2subbid(sb[sb_arg].bid, sb_arg, new_idx, new_bid);
        set_dirty(sb[sb_arg].bid);

        // move
        memcpy((uint8_t*)new_addr + sb[sb_arg].sb_size * new_idx,
               (uint8_t*)old_addr + sb[sb_arg].sb_size * idx,
               sb[sb_arg].sb_size);

        // Also mark the target (old) subblock as stale
        add_stale_block((_bid * nodesize) + (idx * sb[sb_arg].sb_size),
                        sb[sb_arg].sb_size);

        return (uint8_t*)new_addr + sb[sb_arg].sb_size * new_idx;
    }
}

// LCOV_EXCL_START
void btreeblk_handle::remove(bid_t bid) {
    bid_t _bid;
    int i, subblock, nitems;
    size_t sb_arg, idx;

    sb_arg = idx = 0;
    subbid2bid(bid, &sb_arg, &idx, &_bid);
    subblock = is_subblock(bid);

    if (subblock) {
        // subblock
        if (sb[sb_arg].bid == _bid) {
            // erase bitmap
            sb[sb_arg].bitmap[idx] = 0;
            // if all slots are empty, invalidate the block
            nitems = 0;
            for (i = 0; i < sb[sb_arg].nblocks; ++i) {
                // Pre-existing: tested bitmap non-nullness rather than
                // bitmap[i]
                if (!sb[sb_arg].bitmap.empty()) {
                    nitems++;
                }
            }
            if (nitems == 0) {
                sb[sb_arg].bid = BLK_NOT_FOUND;
                nlivenodes--;
                add_stale_block(_bid * nodesize, nodesize);
            }
        }
    } else {
        // normal block
        nlivenodes--;
        add_stale_block(_bid * nodesize, nodesize);
    }
}
// LCOV_EXCL_STOP

int btreeblk_handle::is_writable(bid_t bid) {
    bid_t _bid;
    bid_t filebid;
    size_t sb_arg, idx;

    sb_arg = idx = 0;
    subbid2bid(bid, &sb_arg, &idx, &_bid);
    filebid = _bid / nnodeperblock;

    return file->is_writable(filebid);
}

void btreeblk_handle::set_dirty(bid_t bid) {
    struct list_elem *e;
    struct btreeblk_block *block;
    bid_t _bid;
    bid_t filebid;
    size_t sb_arg, idx;

    sb_arg = idx = 0;
    subbid2bid(bid, &sb_arg, &idx, &_bid);
    filebid = _bid / nnodeperblock;

    // list
    e = list_begin(&read_list);
    while(e){
        block = _get_entry(e, struct btreeblk_block, le);
        if (block->bid == filebid) {
            block->dirty = 1;
            break;
        }
        e = list_next(e);
    }
}

void btreeblk_handle::set_sb_no(bid_t bid, int sb_no) {
    struct list_elem *e;
    struct btreeblk_block *block;
    bid_t _bid;
    bid_t filebid;
    size_t sb_arg, idx;

    sb_arg = idx = 0;
    subbid2bid(bid, &sb_arg, &idx, &_bid);
    filebid = _bid / nnodeperblock;

    e = list_begin(&alc_list);
    while(e){
        block = _get_entry(e, struct btreeblk_block, le);
        if (block->bid == filebid) {
            block->sb_no = sb_no;
            return;
        }
        e = list_next(e);
    }

    // list
    e = list_begin(&read_list);
    while(e){
        block = _get_entry(e, struct btreeblk_block, le);
        if (block->bid == filebid) {
            block->sb_no = sb_no;
            return;
        }
        e = list_next(e);
    }
}

size_t btreeblk_handle::get_size(bid_t bid) {
    bid_t _bid;
    size_t sb_arg, idx;

    if (is_subblock(bid) && bid != BLK_NOT_FOUND) {
        subbid2bid(bid, &sb_arg, &idx, &_bid);
        return sb[sb_arg].sb_size;
    } else {
        return nodesize;
    }
}

void* btreeblk_handle::alloc_sub(bid_t* bid) {
    int i;
    void *addr;

    if (nsb == 0) {
        return alloc(bid);
    }

    // check current block is available
    if (sb[0].bid != BLK_NOT_FOUND) {
        if (file->is_writable(sb[0].bid)) {
            // check if there is an empty slot
            for (i = 0; i < sb[0].nblocks; ++i) {
                if (sb[0].bitmap[i] == 0) {
                    // return subblock
                    sb[0].bitmap[i] = 1;
                    bid2subbid(sb[0].bid, 0, i, bid);
                    addr = read_impl(sb[0].bid, 0);
                    set_dirty(sb[0].bid);
                    return (void*)((uint8_t*)addr + sb[0].sb_size * i);
                }
            }
        } else {
            // we have to mark all unused slots as stale
            size_t idx;
            for (idx = 0; idx < sb[0].nblocks; ++idx) {
                if (sb[0].bitmap[idx] == 0) {
                    add_stale_block(
                            (sb[0].bid * nodesize) + (idx * sb[0].sb_size),
                            sb[0].sb_size);
                }
            }
        }
    }

    // existing subblock cannot be used .. give it up & allocate new one
    addr = alloc_impl(&sb[0].bid, 0);
    std::fill(sb[0].bitmap.begin(), sb[0].bitmap.end(), 0);
    i = 0;
    sb[0].bitmap[i] = 1;
    bid2subbid(sb[0].bid, 0, i, bid);
    return (void*)((uint8_t*)addr + sb[0].sb_size * i);
}

void* btreeblk_handle::enlarge_node(bid_t old_bid,
                                    size_t req_size,
                                    bid_t* new_bid) {
    uint32_t i;
    bid_t bid;
    size_t src_sb, src_idx, src_nitems;
    size_t dst_sb, dst_idx, dst_nitems;
    void *src_addr, *dst_addr;

    if (!is_subblock(old_bid)) {
        return nullptr;
    }
    src_addr = dst_addr = nullptr;
    subbid2bid(old_bid, &src_sb, &src_idx, &bid);

    dst_sb = 0;
    // find sublock that can accommodate req_size
    for (i = src_sb + 1; i < nsb; ++i) {
        if (sb[i].sb_size > req_size) {
            dst_sb = i;
            break;
        }
    }

    src_nitems = 0;
    for (i = 0; i < sb[src_sb].nblocks; ++i) {
        if (sb[src_sb].bitmap[i]) {
            src_nitems++;
        }
    }

    dst_nitems = 0;
    if (dst_sb > 0) {
        dst_idx = sb[dst_sb].nblocks;
        for (i = 0; i < sb[dst_sb].nblocks; ++i) {
            if (sb[dst_sb].bitmap[i]) {
                dst_nitems++;
            } else if (dst_idx == sb[dst_sb].nblocks) {
                dst_idx = i;
            }
        }
    }

    if (dst_nitems == 0) {
        // destination block is empty
        dst_idx = 0;
        if (src_nitems == 1 && bid == sb[src_sb].bid &&
            file->is_writable(bid)) {
            //2 case 1
            // if there's only one subblock in the source block, and
            // the source block is still writable and allocable,
            // then switch source block to destination block
            src_addr = read_impl(bid, src_sb);
            dst_addr = src_addr;
            if (dst_sb > 0) {
                sb[dst_sb].bid = sb[src_sb].bid;
            } else {
                *new_bid = sb[src_sb].bid;
            }
            set_dirty(sb[src_sb].bid);
            // we MUST change block->sb_no value since subblock is switched.
            // dst_sb == 0: regular block, otherwise: sub-block
            set_sb_no(sb[src_sb].bid, ((dst_sb) ? (dst_sb) : (-1)));

            if (src_idx > 0 || dst_addr != src_addr) {
                // move node to the beginning of the block
                memmove(dst_addr,
                        (uint8_t*)src_addr + sb[src_sb].sb_size * src_idx,
                        sb[src_sb].sb_size);
            }
            if (dst_sb > 0) {
                sb[dst_sb].bitmap[dst_idx] = 1;
            }
            if (bid == sb[src_sb].bid) {
                // remove existing source block info
                sb[src_sb].bid = BLK_NOT_FOUND;
                std::fill(
                        sb[src_sb].bitmap.begin(), sb[src_sb].bitmap.end(), 0);
            }

        } else {
            //2 case 2
            // if there are more than one subblock in the source block,
            // or no more subblock is allocable from the current source block,
            // then allocate a new destination block and move the target subblock only.
            src_addr = read_impl(bid, src_sb);

            if (dst_sb > 0) {
                // case 2-1: enlarged block will be also a subblock
                dst_addr = alloc_impl(&sb[dst_sb].bid, dst_sb);
                memcpy((uint8_t*)dst_addr + sb[dst_sb].sb_size * dst_idx,
                       (uint8_t*)src_addr + sb[src_sb].sb_size * src_idx,
                       sb[src_sb].sb_size);
                sb[dst_sb].bitmap[dst_idx] = 1;
            } else {
                // case 2-2: enlarged block will be a regular block
                dst_addr = alloc(new_bid);
                memcpy((uint8_t*)dst_addr,
                       (uint8_t*)src_addr + sb[src_sb].sb_size * src_idx,
                       sb[src_sb].sb_size);
            }

            // Mark the source subblock as stale.
            if (bid == sb[src_sb].bid) {
                // The current source block may be still allocable.
                // Remove the corresponding bitmap from the source bitmap.
                // All unused subblocks will be marked as stale when this block
                // becomes immutable.
                sb[src_sb].bitmap[src_idx] = 0;

                // TODO: what if FDB handle is closed without fdb_commit() ?
            } else if (bid != BLK_NOT_FOUND) {
                // The current source block will not be used for allocation anymore.
                // Mark the corresponding subblock as stale.
                add_stale_block(
                        (bid * nodesize) + (src_idx * sb[src_sb].sb_size),
                        sb[src_sb].sb_size);
            }
        }
    } else {
        //2 case 3
        // destination block exists
        // (happens only when the destination block is
        //  a parent block of subblock set)
        src_addr = read_impl(bid, src_sb);
        if (file->is_writable(sb[dst_sb].bid) &&
            dst_idx != sb[dst_sb].nblocks) {
            // case 3-1
            dst_addr = read_impl(sb[dst_sb].bid, dst_sb);
            set_dirty(sb[dst_sb].bid);
        } else {
            // case 3-2: allocate new destination block
            dst_addr = alloc_impl(&sb[dst_sb].bid, dst_sb);
            std::fill(sb[dst_sb].bitmap.begin(), sb[dst_sb].bitmap.end(), 0);
            dst_idx = 0;
        }

        memcpy((uint8_t*)dst_addr + sb[dst_sb].sb_size * dst_idx,
               (uint8_t*)src_addr + sb[src_sb].sb_size * src_idx,
               sb[src_sb].sb_size);
        sb[dst_sb].bitmap[dst_idx] = 1;

        // Mark the source subblock as stale.
        if (bid == sb[src_sb].bid) {
            // The current source block may be still allocable.
            // Remove the corresponding bitmap from the source bitmap.
            // All unused subblocks will be marked as stale when this block
            // becomes immutable.
            sb[src_sb].bitmap[src_idx] = 0;
        } else if (sb[src_sb].bid != BLK_NOT_FOUND) {
            // The current source block will not be used for allocation anymore.
            // Mark the corresponding subblock as stale.
            add_stale_block((bid * nodesize) + (src_idx * sb[src_sb].sb_size),
                            sb[src_sb].sb_size);
        }
    }

    if (dst_sb > 0) {
        // sub block
        bid2subbid(sb[dst_sb].bid, dst_sb, dst_idx, new_bid);
        return (uint8_t*)dst_addr + sb[dst_sb].sb_size * dst_idx;
    } else {
        // whole block
        return dst_addr;
    }
}

void btreeblk_handle::free_dirty_block(struct btreeblk_block* block) {
    free_aligned_block(block);
    mempool_free(block);
}

fdb_status btreeblk_handle::write_dirty_block(struct btreeblk_block* block) {
    fdb_status status;
    //2 MUST BE modified to support multiple nodes in a block

    encode(block);
    if (dirty_update_writer) {
        // dirty update is in-progress
        status = file->write_dirty(
                block->bid, block->addr, dirty_update_writer, log_callback);
    } else {
        // normal write into file
        status = file->write(block->bid, block->addr, log_callback);
    }
    if (status != FDB_RESULT_SUCCESS) {
        fdb_log(log_callback,
                status,
                "Failed to write the B+-Tree block (block id: %" _F64
                ", block address: %p)",
                block->bid,
                block->addr);
    }
    decode(block);
    return status;
}

fdb_status btreeblk_handle::operation_end() {
    // flush and write all items in allocation list
    struct list_elem *e;
    struct btreeblk_block *block;
    int writable;
    fdb_status status = FDB_RESULT_SUCCESS;

    // write and free items in allocation list
    e = list_begin(&alc_list);
    while(e){
        block = _get_entry(e, struct btreeblk_block, le);
        writable = file->is_writable(block->bid);
        if (writable) {
            status = write_dirty_block(block);
            if (status != FDB_RESULT_SUCCESS) {
                return status;
            }
        } else {
            return FDB_RESULT_WRITE_FAIL;
        }

        if (block->pos + (nodesize) > (file->blocksize) || !writable) {
            // remove from alc_list and insert into read list
            e = list_remove(&alc_list, &block->le);
            block->dirty = 0;
            list_push_front(&read_list, &block->le);
        } else {
            // reserve the block when there is enough space and the block is writable
            e = list_next(e);
        }
    }

    // free items in read list
    // list
    e = list_begin(&read_list);
    while(e){
        block = _get_entry(e, struct btreeblk_block, le);

        if (block->dirty) {
            // write back only when the block is modified
            status = write_dirty_block(block);
            if (status != FDB_RESULT_SUCCESS) {
                return status;
            }
            block->dirty = 0;
        }

        if (block->age >= BTREEBLK_AGE_LIMIT) {
            e = list_remove(&read_list, &block->le);
            free_dirty_block(block);
        } else {
            block->age++;
            e = list_next(e);
        }
    }

    return status;
}

void btreeblk_handle::discard_blocks() {
    // discard all writable blocks in the read list
    struct list_elem *e;
    struct btreeblk_block *block;

    // free items in read list
    // list
    e = list_begin(&read_list);
    while(e){
        block = _get_entry(e, struct btreeblk_block, le);
        e = list_next(&block->le);

        list_remove(&read_list, &block->le);
        free_dirty_block(block);
    }
}

// The block operations used by the B+trees, forwarding to the handle
BTreeBlkOps btreeblk_ops = {
        [](btreeblk_handle* handle, bid_t* bid) -> voidref {
            return handle->alloc(bid);
        },
        [](btreeblk_handle* handle, bid_t* bid) -> voidref {
            return handle->alloc_sub(bid);
        },
        [](btreeblk_handle* handle,
           bid_t old_bid,
           size_t req_size,
           bid_t* new_bid) -> voidref {
            return handle->enlarge_node(old_bid, req_size, new_bid);
        },
        [](btreeblk_handle* handle, bid_t bid) -> voidref {
            return handle->read(bid);
        },
        [](btreeblk_handle* handle, bid_t bid, bid_t* new_bid) -> voidref {
            return handle->move(bid, new_bid);
        },
        [](btreeblk_handle* handle, bid_t bid) { handle->remove(bid); },
        [](btreeblk_handle* handle, bid_t bid) -> int {
            return handle->is_writable(bid);
        },
        [](btreeblk_handle* handle, bid_t bid) -> size_t {
            return handle->get_size(bid);
        },
        [](btreeblk_handle* handle, bid_t bid) { handle->set_dirty(bid); },
        nullptr};

BTreeBlkOps* btreeblk_get_ops() {
    return &btreeblk_ops;
}

btreeblk_handle::~btreeblk_handle() {
    reset();
}

std::unique_ptr<btreeblk_handle> btreeblk_handle::create(
        struct filemgr* file,
        uint32_t nodesize,
        err_log_callback* log_callback) {
    auto handle = std::make_unique<btreeblk_handle>();
    handle->log_callback = log_callback;
    handle->init(file, nodesize);
    return handle;
}

void btreeblk_handle::init(struct filemgr* file_arg, uint32_t nodesize_arg) {
    uint32_t i;
    uint32_t _nodesize;

    file = file_arg;
    nodesize = nodesize_arg;
    nnodeperblock = file->blocksize / nodesize;
    nlivenodes = 0;
    ndeltanodes = 0;
    dirty_update = nullptr;
    dirty_update_writer = nullptr;

    list_init(&alc_list);
    list_init(&read_list);

    blockpool.clear();

    // compute # subblock sets
    _nodesize = BTREEBLK_MIN_SUBBLOCK;
    for (i = 0; (_nodesize < nodesize_arg && i < 5); ++i) {
        _nodesize = _nodesize << 1;
    }
    nsb = i;
    sb.clear();
    if (i) {
        sb.resize(nsb);
        // initialize each subblock set
        _nodesize = BTREEBLK_MIN_SUBBLOCK;
        for (i = 0; i < nsb; ++i) {
            sb[i].bid = BLK_NOT_FOUND;
            sb[i].sb_size = _nodesize;
            sb[i].nblocks = nodesize_arg / _nodesize;
            sb[i].bitmap.assign(sb[i].nblocks, 0);
            _nodesize = _nodesize << 1;
        }
    }
}

void btreeblk_handle::reset_subblock_info() {
    uint32_t sb_no, idx;

    for (sb_no = 0; sb_no < nsb; ++sb_no) {
        if (sb[sb_no].bid != BLK_NOT_FOUND) {
            // first of all, make all unused subblocks as stale
            for (idx = 0; idx < sb[sb_no].nblocks; ++idx) {
                if (sb[sb_no].bitmap[idx] == 0) {
                    add_stale_block((sb[sb_no].bid * nodesize) +
                                            (idx * sb[sb_no].sb_size),
                                    sb[sb_no].sb_size);
                }
            }
            sb[sb_no].bid = BLK_NOT_FOUND;
        }
        // clear all info in each subblock set
        std::fill(sb[sb_no].bitmap.begin(), sb[sb_no].bitmap.end(), 0);
    }
}

// shutdown
void btreeblk_handle::reset() {
    struct list_elem *e;
    struct btreeblk_block *block;

    // free all blocks in alc list
    e = list_begin(&alc_list);
    while(e) {
        block = _get_entry(e, struct btreeblk_block, le);
        e = list_remove(&alc_list, &block->le);
        free_dirty_block(block);
    }

    // free all blocks in read list
    // linked list
    e = list_begin(&read_list);
    while(e) {
        block = _get_entry(e, struct btreeblk_block, le);
        e = list_remove(&read_list, &block->le);
        free_dirty_block(block);
    }

    // free all blocks in the block pool
    blockpool.clear();

    sb.clear();
    nsb = 0;
}

fdb_status btreeblk_handle::end() {
    struct list_elem *e;
    struct btreeblk_block *block;
    fdb_status status = FDB_RESULT_SUCCESS;

    // flush all dirty items
    status = operation_end();
    if (status != FDB_RESULT_SUCCESS) {
        return status;
    }

    // remove all items in lists
    e = list_begin(&alc_list);
    while(e) {
        block = _get_entry(e, struct btreeblk_block, le);
        e = list_remove(&alc_list, &block->le);

        block->dirty = 0;
        list_push_front(&read_list, &block->le);
    }
    return status;
}
