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

#include "blockcache.h"
#include "adaptive_mutex.h"
#include "common.h"
#include "fdb_internal.h"
#include "hash_functions.h"
#include "intrusive.h"
#include "libforestdb/fdb_errors.h"
#include "raii_utils.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <type_traits>
#include <vector>

// The block cache's locks are AdaptiveMutexes (like the spinlocks of the
// original code), as they are taken for every block read and write, with
// very short critical sections.

// global lock (protects fnamedic and the creation of a file's cache)
static AdaptiveMutex bcache_lock;

enum { BCACHE_DIRTY = (0x1), BCACHE_IMMUTABLE = (0x2), BCACHE_FREE = (0x4) };

struct BcacheItem {
    // BID
    bid_t bid;
    // contents address
    void* addr;
    // hash elem for lookup hash table
    IntrusiveHashHook<BcacheItem> hash_elem;
    // list elem for {free, clean, dirty} lists
    IntrusiveListHook<BcacheItem> list_elem;
    // flag
    std::atomic<uint8_t> flag;
    // score
    uint8_t score;
};

struct DirtyItem {
    BcacheItem* item;
    IntrusiveAvlHook<DirtyItem> avl;
};

using BcacheList = IntrusiveList<BcacheItem, &BcacheItem::list_elem>;
using DirtyTree = IntrusiveAvlTree<DirtyItem, &DirtyItem::avl>;
using BcacheHash = IntrusiveHash<BcacheItem, &BcacheItem::hash_elem>;

struct BcacheShard {
    // protects the shard's lists, trees and hash table
    AdaptiveMutex mutex;
    // list for clean blocks
    BcacheList cleanlist;
    // tree for normal dirty blocks
    DirtyTree tree;
    // tree for index nodes
    DirtyTree tree_idx;
    // hash table for block lookup
    BcacheHash hashtable;
};

struct FnameDicItem {
    char *filename;
    uint16_t filename_len;
    uint32_t hash;

    // current opened filemgr instance
    // (can be changed on-the-fly when file is closed and re-opened)
    FileMgr* curfile;

    // Shards of the block cache for a file.
    std::vector<BcacheShard> shards;

    // list elem for FILE_ZOMBIE
    IntrusiveListHook<FnameDicItem> le;
    // hash elem for FNAMEDIC
    IntrusiveHashHook<FnameDicItem> hash_elem;

    std::atomic<uint32_t> ref_count;
    std::atomic<uint64_t> nvictim;
    std::atomic<uint64_t> nitems;
    std::atomic<uint64_t> nimmutable;
    std::atomic<uint64_t> access_timestamp;
    size_t num_shards;
};

using FnameZombieList = IntrusiveList<FnameDicItem, &FnameDicItem::le>;
using FnameDictHash = IntrusiveHash<FnameDicItem, &FnameDicItem::hash_elem>;

// hash table for filename
static FnameDictHash fnamedic;

// free block list
static std::atomic<uint64_t> freelist_count(0);
static BcacheList freelist;
static AdaptiveMutex freelist_lock; // protects freelist

static const size_t MAX_VICTIM_SELECTIONS = 5;

// file structure list
static std::vector<FnameDicItem*> file_list;
static FnameZombieList file_zombies;
// Protects the file list. (Not a reader-writer lock: the readers only pick
// an eviction victim, and std::shared_mutex serializes them internally
// anyway with libc++.)
static AdaptiveMutex filelist_lock;

// static struct list cleanlist, dirtylist;
// static uint64_t nfree, nclean, ndirty;
static uint64_t bcache_nblock;

static int bcache_blocksize;
static size_t bcache_flush_unit;

/**
 * Get the current time used for the access timestamp of a file. Only the
 * relative order of the values matters (to find the least recently used
 * file), so use a monotonic clock in microseconds.
 */
static uint64_t _bcache_now() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
}

static void _bcache_touch(FnameDicItem* fname) {
    thread_local uint32_t access_tick = 0;
    if ((++access_tick & 63U) == 0) {
        fname->access_timestamp.store(_bcache_now(), std::memory_order_relaxed);
    }
}

static std::unique_ptr<uint8_t[]> buffercache_addr;

inline int _dirty_cmp(const DirtyItem& lhs, const DirtyItem& rhs) {
    return _CMP_U64(lhs.item->bid, rhs.item->bid);
}

inline size_t _fname_hash_item(const FnameDicItem& item) {
    return item.hash % static_cast<size_t>(BCACHE_NDICBUCKET);
}

inline int _fname_cmp(const FnameDicItem& lhs, const FnameDicItem& rhs) {
    if (lhs.filename_len == rhs.filename_len) {
        return memcmp(lhs.filename, rhs.filename, lhs.filename_len);
    }
    const size_t len = std::min(lhs.filename_len, rhs.filename_len);
    const int cmp = memcmp(lhs.filename, rhs.filename, len);
    if (cmp != 0) {
        return cmp;
    }
    return static_cast<int>(lhs.filename_len) -
           static_cast<int>(rhs.filename_len);
}

inline size_t _bcache_hash_item(const BcacheItem& item) {
    return item.bid % static_cast<size_t>(BCACHE_NBUCKET);
}

inline size_t _bcache_hash_bid(bid_t bid) {
    return bid % static_cast<size_t>(BCACHE_NBUCKET);
}

inline int _bcache_cmp(const BcacheItem& lhs, const BcacheItem& rhs) {
    return _CMP_U64(lhs.bid, rhs.bid);
}

inline int _bcache_cmp_bid(const BcacheItem& item, bid_t bid) {
    return _CMP_U64(item.bid, bid);
}

static void _acquire_all_shard_locks(FnameDicItem* fname) {
    size_t i = 0;
    for (; i < fname->num_shards; ++i) {
        fname->shards[i].mutex.lock();
    }
}

static void _release_all_shard_locks(FnameDicItem* fname) {
    size_t i = 0;
    for (; i < fname->num_shards; ++i) {
        fname->shards[i].mutex.unlock();
    }
}

static bool _file_empty(FnameDicItem* fname) {
    bool empty = true;
    size_t i = 0;
    _acquire_all_shard_locks(fname);
    for (; i < fname->num_shards; ++i) {
        if (!(fname->shards[i].cleanlist.empty() &&
              fname->shards[i].tree.empty() &&
              fname->shards[i].tree_idx.empty())) {
            empty = false;
            break;
        }
    }
    _release_all_shard_locks(fname);
    return empty;
}

inline bool _shard_empty(BcacheShard* bshard) {
    // Caller should grab the shard lock before calling this function.
    return bshard->cleanlist.empty() && bshard->tree.empty() &&
           bshard->tree_idx.empty();
}

FnameDicItem* _bcache_get_victim() {
    FnameDicItem* ret = nullptr;
    auto min_timestamp = (uint64_t)-1;
    uint64_t victim_timestamp;
    int victim_idx;
    size_t num_attempts;

    {
        std::scoped_lock guard(filelist_lock);
        // Pick the victim that has the smallest access timestamp
        // among files randomly selected.
        const size_t num_files = file_list.size();
        num_attempts = num_files / 10 + 1;
        if (num_attempts > MAX_VICTIM_SELECTIONS) {
            num_attempts = MAX_VICTIM_SELECTIONS;
        } else {
            if(num_attempts == 1 && num_files > 1) {
                ++num_attempts;
            }
        }
        for (size_t i = 0; i < num_attempts && !file_list.empty(); ++i) {
            victim_idx = rand() % num_files;
            victim_timestamp = file_list[victim_idx]->access_timestamp.load(
                    std::memory_order_relaxed);
            if (victim_timestamp < min_timestamp &&
                file_list[victim_idx]->nitems.load()) {
                min_timestamp = victim_timestamp;
                ret = file_list[victim_idx];
            }
        }

        if (ret) {
            ret->ref_count.fetch_add(1);
        }
    }

    return ret;
}

static BcacheItem* _bcache_alloc_freeblock() {
    std::scoped_lock guard(freelist_lock);
    BcacheItem* item = freelist.pop_front();
    if (item) {
        freelist_count--;
    }
    return item;
}

static void _bcache_release_freeblock(BcacheItem* item) {
    std::scoped_lock guard(freelist_lock);
    item->flag = BCACHE_FREE;
    item->score = 0;
    freelist.push_front(*item);
    freelist_count++;
}

static FnameDicItem* _next_dead_fname_zombie() {
    FnameDicItem* fname_item = nullptr;
    bool found = false;
    {
        std::scoped_lock guard(filelist_lock);
        fname_item = file_zombies.front();
        while (fname_item) {
            if (fname_item->ref_count.load() == 0) {
                file_zombies.remove(*fname_item);
                found = true;
                break;
            }
            fname_item = FnameZombieList::next(fname_item);
        }
    }
    return found ? fname_item : nullptr;
}

static void _fname_free(FnameDicItem* fname);

static void _garbage_collect_zombie_fnames() {
    FnameDicItem* fname_item = _next_dead_fname_zombie();
    while (fname_item) {
        _fname_free(fname_item);
        fname_item = _next_dead_fname_zombie();
    }
}

struct DirtyBid {
    bid_t bid;
    IntrusiveAvlHook<DirtyBid> avl;
};

inline int _dirty_bid_cmp(const DirtyBid& lhs, const DirtyBid& rhs) {
    return _CMP_U64(lhs.bid, rhs.bid);
}

static void _free_dirty_bids(DirtyBid** dirty_bids, size_t n) {
    size_t i = 0;
    for (; i < n; ++i) {
        if (dirty_bids[i]) {
            mempool_free(dirty_bids[i]);
        }
    }
}

// Flush some consecutive or all dirty blocks for a given file and
// move them to the clean list.
static fdb_status _flush_dirty_blocks(FnameDicItem* fname_item,
                                      bool sync,
                                      bool flush_all,
                                      bool immutables_only) {
    AlignedBufferPtr buf;
    BcacheItem* prevhead = nullptr;
    DirtyTree* cur_tree = nullptr;
    DirtyItem* dirty_node = nullptr;
    DirtyBid* dbid = nullptr;
    uint64_t count = 0;
    bid_t start_bid = 0, prev_bid = 0;
    void* ptr = nullptr;
    uint8_t marker = 0x0;
    fdb_status status = FDB_RESULT_SUCCESS;
    bool o_direct = false;
    bool data_block_completed = false;
    IntrusiveAvlTree<DirtyBid, &DirtyBid::avl>
            dirty_blocks; // Cross-shard dirty block list for sequential writes.

    if (fname_item->curfile->config->flag & _ARCH_O_DIRECT) {
        o_direct = true;
    }

    // scan and write back dirty blocks sequentially for O_DIRECT option.
    if (sync && o_direct) {
        buf = make_aligned_buffer(bcache_flush_unit);
        _acquire_all_shard_locks(fname_item);
    }

    prev_bid = start_bid = BLK_NOT_FOUND;
    count = 0;

    // Try to flush the dirty data blocks first and then index blocks.
    size_t i = 0;
    bool consecutive_blocks = true;
    std::vector<DirtyBid*> dirty_bids_storage(fname_item->num_shards);
    DirtyBid** dirty_bids = dirty_bids_storage.data();
    while (true) {
        if (!(dbid = dirty_blocks.first())) {
            for (i = 0; i < fname_item->num_shards; ++i) {
                // (all the shard locks are already held if sync && o_direct)
                std::unique_lock<AdaptiveMutex> scan_guard(
                        fname_item->shards[i].mutex, std::defer_lock);
                if (!(sync && o_direct)) {
                    scan_guard.lock();
                }
                if (!data_block_completed) {
                    dirty_node = fname_item->shards[i].tree.first();
                } else {
                    dirty_node = fname_item->shards[i].tree_idx.first();
                }
                if (dirty_node) {
                    if (!immutables_only || // don't load mutable items
                        dirty_node->item->flag & BCACHE_IMMUTABLE) {
                        if (!dirty_bids[i]) {
                            dirty_bids[i] =
                                    (DirtyBid*)mempool_alloc(sizeof(DirtyBid));
                        }
                        dirty_bids[i]->bid = dirty_node->item->bid;
                        dirty_blocks.insert(*dirty_bids[i], _dirty_bid_cmp);
                    }
                }
                if (!(sync && o_direct)) {
                    scan_guard.unlock();
                }
            }
            if (!(dbid = dirty_blocks.first())) {
                if (!data_block_completed) {
                    data_block_completed = true;
                    if (count > 0 && !flush_all) {
                        // Finished flushing some dirty data blocks.
                        // Not move over to the dirty index block list because
                        // flush_all is not requestd.
                        break;
                    }
                    continue;
                }
                break;
            }
        }

        size_t shard_num = dbid->bid % fname_item->num_shards;
        // (all the shard locks are already held if sync && o_direct)
        std::unique_lock<AdaptiveMutex> shard_guard(
                fname_item->shards[shard_num].mutex, std::defer_lock);
        if (!(sync && o_direct)) {
            shard_guard.lock();
        }
        if (!data_block_completed) {
            cur_tree = &fname_item->shards[shard_num].tree;
        } else {
            cur_tree = &fname_item->shards[shard_num].tree_idx;
        }

        DirtyItem* dirty_block = cur_tree->first();
        bool item_exist = dirty_block && dbid->bid == dirty_block->item->bid;
        // remove from the cross-shard dirty block list.
        dirty_blocks.remove(dbid);
        if (!item_exist) {
            // The original first item in the shard dirty block list was removed.
            // Grab the next one from the cross-shard dirty block list.
            if (!(sync && o_direct)) {
                shard_guard.unlock();
            }
            if (immutables_only && !fname_item->nimmutable.load()) {
                break;
            }
            continue;
        }

        consecutive_blocks = true;
        // if BID of next dirty block is not consecutive .. stop
        if (dirty_block->item->bid != prev_bid + 1 && prev_bid != BLK_NOT_FOUND &&
            sync) {
            if (flush_all) {
                consecutive_blocks = false;
            } else {
                if (!(sync && o_direct)) {
                    shard_guard.unlock();
                }
                break;
            }
        }
        // set START_BID if this is the start block for a single batch write.
        if (start_bid == BLK_NOT_FOUND) {
            start_bid = dirty_block->item->bid;
        }
        // set PREV_BID and go to next block
        prev_bid = dirty_block->item->bid;

        // set PTR and get block MARKER
        ptr = dirty_block->item->addr;
        marker = *((uint8_t*)(ptr) + bcache_blocksize-1);

        dirty_node = DirtyTree::next(dirty_block);
        // Get the next dirty block from the victim shard and insert it into
        // the cross-shard dirty block list.
        if (dirty_node) {
            if (!immutables_only || dirty_node->item->flag & BCACHE_IMMUTABLE) {
                dbid->bid = dirty_node->item->bid;
                dirty_blocks.insert(*dbid, _dirty_bid_cmp);
            }
        }

        // remove from the shard dirty block list.
        cur_tree->remove(dirty_block);
        if (dirty_block->item->flag & BCACHE_IMMUTABLE) {
            fname_item->nimmutable.fetch_sub(1);
            if (!(sync && o_direct)) {
                shard_guard.unlock();
            }
        }

        if (sync) {
            // copy to buffer
            if (marker == BLK_MARKER_BNODE) {
                // b-tree node .. calculate crc32 and put it into the block
                memset((uint8_t *)(ptr) + BTREE_CRC_OFFSET,
                       0xff, BTREE_CRC_FIELD_LEN);
                uint32_t crc = get_checksum(reinterpret_cast<const uint8_t*>(ptr),
                                            bcache_blocksize,
                                            fname_item->curfile->crc_mode);
                crc = _endian_encode(crc);
                memcpy((uint8_t *)(ptr) + BTREE_CRC_OFFSET, &crc, sizeof(crc));
            }
            if (o_direct) {
                if (count > 0 && !consecutive_blocks) {
                    // Note that this path can be only executed in flush_all case.
                    auto written = fname_item->curfile->write_blocks(
                            {buf.get(), count * bcache_blocksize},
                            count,
                            start_bid);
                    if (!written) {
                        count = 0;
                        status = written.error().status;
                        break;
                    }
                    // Start a new batch again.
                    count = 0;
                    start_bid = dirty_block->item->bid;
                }
                memcpy(buf.get() + (count * bcache_blocksize),
                       dirty_block->item->addr,
                       bcache_blocksize);
            } else {
                auto written = fname_item->curfile->write_blocks(
                        {static_cast<const uint8_t*>(dirty_block->item->addr),
                         static_cast<size_t>(bcache_blocksize)},
                        1,
                        dirty_block->item->bid);
                if (!written) {
                    if (!(dirty_block->item->flag & BCACHE_IMMUTABLE) &&
                        !(sync && o_direct)) {
                        shard_guard.unlock();
                    }
                    status = written.error().status;
                    break;
                }
            }
        }

        if (!(sync && o_direct)) {
            if (dirty_block->item->flag & BCACHE_IMMUTABLE) {
                shard_guard.lock();
            }
        }

        dirty_block->item->flag &= ~(BCACHE_DIRTY);
        dirty_block->item->flag &= ~(BCACHE_IMMUTABLE);
        // move to the shard clean block list.
        prevhead = fname_item->shards[shard_num].cleanlist.front();
        (void)prevhead;
        fname_item->shards[shard_num].cleanlist.push_front(*dirty_block->item);

        fdb_assert(!(dirty_block->item->flag & BCACHE_FREE),
                   dirty_block->item->flag, BCACHE_FREE);
        fdb_assert(dirty_block->item->list_elem.prev == nullptr &&
                           prevhead == dirty_block->item->list_elem.next,
                   prevhead,
                   dirty_block->item->list_elem.next);
        mempool_free(dirty_block);

        if (!(sync && o_direct)) {
            shard_guard.unlock();
        }

        count++;
        if (count*bcache_blocksize >= bcache_flush_unit && sync) {
            if (flush_all) {
                if (o_direct) {
                    auto written = fname_item->curfile->write_blocks(
                            {buf.get(), count * bcache_blocksize},
                            count,
                            start_bid);
                    if (!written) {
                        count = 0;
                        status = written.error().status;
                        break;
                    }
                    count = 0;
                    start_bid = BLK_NOT_FOUND;
                    prev_bid = BLK_NOT_FOUND;
                }
            } else {
                break;
            }
        }
    }

    // synchronize
    if (sync && o_direct) {
        if (count > 0) {
            auto written = fname_item->curfile->write_blocks(
                    {buf.get(), count * bcache_blocksize}, count, start_bid);
            if (!written) {
                status = written.error().status;
            }
        }
        _release_all_shard_locks(fname_item);
    }

    _free_dirty_bids(dirty_bids, fname_item->num_shards);
    return status;
}

// perform eviction
static BcacheItem* _bcache_evict(FnameDicItem* curfile) {
    size_t n_evict;
    BcacheItem* item = nullptr;
    FnameDicItem* victim = nullptr;

    // We don't need to grab the global buffer cache lock here because
    // the file's buffer cache instance (FnameDicItem) can be freed only if
    // there are no database handles opened for that file.

    while (victim == nullptr) {
        // select a victim file
        victim = _bcache_get_victim();
        while(victim) {
            // check whether this file has at least one block to be evictied
            if (victim->nitems.load()) {
                // select this file as victim
                break;
            }
            victim->ref_count.fetch_sub(1);
            victim = nullptr; // Try to select a victim again
        }
    }
    fdb_assert(victim, victim, nullptr);

    victim->nvictim.fetch_add(1, std::memory_order_relaxed);

    // select the clean blocks from the victim file
    n_evict = 0;
    while(n_evict < BCACHE_EVICT_UNIT) {
        size_t num_shards = victim->num_shards;
        size_t i = random(num_shards);
        bool found_victim_shard = false;
        BcacheShard* bshard = nullptr;
        // the lock of the victim shard is held after the loop below
        std::unique_lock<AdaptiveMutex> shard_guard;

        for (size_t to_visit = num_shards; to_visit; --to_visit) {
            i = (i + 1) % num_shards; // Round robin over empty shards..
            bshard = &victim->shards[i];
            shard_guard = std::unique_lock<AdaptiveMutex>(bshard->mutex);
            if (_shard_empty(bshard)) {
                shard_guard.unlock();
                continue;
            }
            item = bshard->cleanlist.pop_back();
            if (!item) {
                shard_guard.unlock();
                // When the victim shard has no clean block, evict some dirty blocks
                // from shards.
                if (_flush_dirty_blocks(victim, true, false, false)
                    != FDB_RESULT_SUCCESS) {
                    victim->ref_count.fetch_sub(1);
                    return nullptr;
                }
                continue; // Select a victim shard again.
            }

            // repeat until zero-score item is found
            if (item->score == 0) {
                found_victim_shard = true;
                break;
            }
            // give second chance to the item
            item->score--;
            bshard->cleanlist.push_front(*item);
            shard_guard.unlock();
        }
        if (!found_victim_shard) {
            // We couldn't find any non-empty shards even after 'num_shards'
            // attempts.
            // The file is *likely* empty. Note that it is OK to return NULL
            // even if the file is not empty because the caller will retry again.
            victim->ref_count.fetch_sub(1);
            return nullptr;
        }

        victim->nitems.fetch_sub(1);
        // remove from hash and insert into freelist
        bshard->hashtable.remove(*item, _bcache_hash_item);
        // add to freelist
        _bcache_release_freeblock(item);
        n_evict++;

        shard_guard.unlock();

        if (victim->nitems.load() == 0) {
            break;
        }
    }

    victim->ref_count.fetch_sub(1);
    return item;
}

static FnameDicItem* _fname_create(FileMgr* file) {
    // TODO: we MUST NOT directly read file sturcture

    FnameDicItem* fname_new;
    // Before we create a new filename entry, garbage collect zombies
    _garbage_collect_zombie_fnames();
    fname_new = new FnameDicItem{};

    fname_new->filename_len = strlen(file->filename.c_str());
    fname_new->filename = (char *)malloc(fname_new->filename_len + 1);
    memcpy(fname_new->filename,
           file->filename.c_str(),
           fname_new->filename_len);
    fname_new->filename[fname_new->filename_len] = 0;

    // calculate hash value
    fname_new->hash = get_checksum(reinterpret_cast<const uint8_t*>(fname_new->filename),
                                   fname_new->filename_len,
                                   file->crc_mode);
    fname_new->curfile = file;
    fname_new->nvictim.store(0);
    fname_new->nitems.store(0);
    fname_new->nimmutable.store(0);
    fname_new->ref_count.store(0);
    fname_new->access_timestamp.store(0);
    if (file->config->num_bcache_shards) {
        fname_new->num_shards = file->config->num_bcache_shards;
    } else {
        fname_new->num_shards = DEFAULT_NUM_BCACHE_PARTITIONS;
    }
    // For random eviction among shards
    randomize();

    fname_new->shards = std::vector<BcacheShard>(fname_new->num_shards);
    for (size_t idx = 0; idx < fname_new->num_shards; ++idx) {
        fname_new->shards[idx].hashtable.init(BCACHE_NBUCKET);
    }

    // insert into fname dictionary
    fnamedic.insert(*fname_new, _fname_hash_item, _fname_cmp);
    file->bcache.store(fname_new, std::memory_order_relaxed);

    {
        std::scoped_lock guard(filelist_lock);
        file_list.push_back(fname_new);
    }

    return fname_new;
}

static bool _fname_try_free(FnameDicItem* fname) {
    bool ret = true;

    {
        std::scoped_lock guard(filelist_lock);
        // Remove from the file list array
        auto it = std::ranges::find(file_list, fname);
        if (it == file_list.end()) {
            return false;
        }
        file_list.erase(it);
        if (fname->ref_count.load() != 0) {
            // This item is a victim by another thread's _bcache_evict()
            file_zombies.push_front(*fname);
            ret = false; // Delay deletion
        }
    }

    return ret;
}

static void _fname_free(FnameDicItem* fname) {
    // file must be empty
    if (!_file_empty(fname)) {
        return;
    }
    uint32_t ref_count = fname->ref_count.load();
    if (ref_count != 0) {
        return;
    }

    // free hash
    for (size_t idx = 0; idx < fname->num_shards; ++idx) {
        fname->shards[idx].hashtable.clear();
    }

    free(fname->filename);
    delete fname;
}

inline void _bcache_set_score(BcacheItem* item) {
    uint8_t marker;

    // set PTR and get block MARKER
    marker = *((uint8_t*)(item->addr) + bcache_blocksize-1);
    if (marker == BLK_MARKER_BNODE ) {
        // b-tree node .. set item's score to 1
        item->score = 1;
    } else {
        item->score = 0;
    }
}

int bcache_read(FileMgr* file, bid_t bid, std::span<uint8_t> buf) {
    BcacheItem* item;
    FnameDicItem* fname;

    // Note that we don't need to grab bcache_lock here as the block cache
    // is already created and binded when the file is created or opened for
    // the first time.
    fname = file->bcache.load(std::memory_order_relaxed);

    if (fname) {
        // Update the access timestamp.
        _bcache_touch(fname);

        size_t shard_num = bid % fname->num_shards;
        std::scoped_lock shard_guard(fname->shards[shard_num].mutex);

        // search shard hash table
        item = fname->shards[shard_num].hashtable.find(
                bid, _bcache_hash_bid, _bcache_cmp_bid);
        if (item) {
            // cache hit
            if (item->flag & BCACHE_FREE) {
                return 0;
            }

            // move the item to the head of list if the block is clean
            // (don't care if the block is dirty)
            if (!(item->flag & BCACHE_DIRTY)) {
                fname->shards[shard_num].cleanlist.remove(*item);
                fname->shards[shard_num].cleanlist.push_front(*item);
            }

            memcpy(buf.data(), item->addr, bcache_blocksize);
            _bcache_set_score(item);

            return bcache_blocksize;
        }
        // else: cache miss
    }

    // does not exist .. cache miss
    return 0;
}

bool bcache_invalidate_block(FileMgr* file, bid_t bid) {
    BcacheItem* item;
    FnameDicItem* fname;
    bool ret = false;

    // Note that we don't need to grab bcache_lock here as the block cache
    // is already created and binded when the file is created or opened for
    // the first time.
    fname = file->bcache;

    if (fname) {
        // Update the access timestamp.
        _bcache_touch(fname);

        size_t shard_num = bid % fname->num_shards;
        std::unique_lock<AdaptiveMutex> shard_guard(
                fname->shards[shard_num].mutex);

        // search BHASH
        item = fname->shards[shard_num].hashtable.find(
                bid, _bcache_hash_bid, _bcache_cmp_bid);
        if (item) {
            // cache hit
            if (item->flag & BCACHE_FREE) {
                shard_guard.unlock();
                return false;
            }

            if (!(item->flag & BCACHE_DIRTY)) {
                fname->nitems.fetch_sub(1);
                // only for clean blocks
                // remove from hash and insert into freelist
                fname->shards[shard_num].hashtable.remove(*item,
                                                          _bcache_hash_item);
                // remove from clean list
                fname->shards[shard_num].cleanlist.remove(*item);
                shard_guard.unlock();

                // add to freelist
                _bcache_release_freeblock(item);
                ret = true;
            } else {
                item->flag |= BCACHE_IMMUTABLE; // (stale index node block)
                fname->nimmutable.fetch_add(1);
                shard_guard.unlock();
            }
        } else {
            // cache miss
            shard_guard.unlock();
        }
    }
    return ret;
}

int bcache_write(FileMgr* file,
                 bid_t bid,
                 std::span<const uint8_t> buf,
                 bcache_dirty_t dirty,
                 bool final_write) {
    BcacheItem* item;
    FnameDicItem* fname_new;

    fname_new = file->bcache;
    if (fname_new == nullptr) {
        std::scoped_lock guard(bcache_lock);
        fname_new = file->bcache;
        if (fname_new == nullptr) {
            // filename doesn't exist in filename dictionary .. create
            fname_new = _fname_create(file);
        }
    }

    // Update the access timestamp.
    _bcache_touch(fname_new);

    size_t shard_num = bid % fname_new->num_shards;

    std::unique_lock<AdaptiveMutex> shard_guard(
            fname_new->shards[shard_num].mutex);

    // search hash table
    item = fname_new->shards[shard_num].hashtable.find(
            bid, _bcache_hash_bid, _bcache_cmp_bid);
    if (item == nullptr) {
        // cache miss
        // get a free block
        while ((item = _bcache_alloc_freeblock()) == nullptr) {
            // no free block .. perform eviction
            shard_guard.unlock();

            _bcache_evict(fname_new);

            shard_guard.lock();
        }

        // re-search hash table
        BcacheItem* existing = fname_new->shards[shard_num].hashtable.find(
                bid, _bcache_hash_bid, _bcache_cmp_bid);
        if (existing == nullptr) {
            // insert into hash table
            item->bid = bid;
            item->flag = BCACHE_FREE;
            fname_new->shards[shard_num].hashtable.insert(
                    *item, _bcache_hash_item, _bcache_cmp);
        } else {
            // insert into freelist again
            _bcache_release_freeblock(item);
            item = existing;
        }
    }

    fdb_assert(item, item, nullptr);

    if (item->flag & BCACHE_FREE) {
        fname_new->nitems.fetch_add(1);
    }

    // remove from the list if the block is in clean list
    if (!(item->flag & BCACHE_DIRTY) && !(item->flag & BCACHE_FREE)) {
        fname_new->shards[shard_num].cleanlist.remove(*item);
    }
    item->flag &= ~BCACHE_FREE;

    if (dirty == bcache_dirty_t::BCACHE_REQ_DIRTY) {
        // DIRTY request
        // to avoid re-insert already existing item into tree
        if (!(item->flag & BCACHE_DIRTY)) {
            // dirty block
            // insert into tree
            DirtyItem* ditem;
            uint8_t marker;

            ditem = (DirtyItem*)mempool_alloc(sizeof(DirtyItem));
            ditem->item = item;

            marker = buf[bcache_blocksize - 1];
            if (marker == BLK_MARKER_BNODE) {
                // b-tree node
                fname_new->shards[shard_num].tree_idx.insert(*ditem,
                                                             _dirty_cmp);
            } else {
                if (final_write) {
                    item->flag |= BCACHE_IMMUTABLE; // (fully written doc block)
                    fname_new->nimmutable.fetch_add(1);
                }
                fname_new->shards[shard_num].tree.insert(*ditem, _dirty_cmp);
            }
        }
        item->flag |= BCACHE_DIRTY;
    } else {
        // CLEAN request
        // insert into clean list only when it was originally clean
        if (!(item->flag & BCACHE_DIRTY)) {
            fname_new->shards[shard_num].cleanlist.push_front(*item);
            item->flag &= ~(BCACHE_DIRTY);
        }
    }

    memcpy(item->addr, buf.data(), bcache_blocksize);
    _bcache_set_score(item);

    shard_guard.unlock();

    return bcache_blocksize;
}

int bcache_write_partial(FileMgr* file,
                         bid_t bid,
                         std::span<const uint8_t> buf,
                         size_t offset,
                         bool final_write) {
    const size_t len = buf.size();
    BcacheItem* item;
    FnameDicItem* fname_new;

    fname_new = file->bcache;
    if (fname_new == nullptr) {
        std::scoped_lock guard(bcache_lock);
        fname_new = file->bcache;
        if (fname_new == nullptr) {
            // filename doesn't exist in filename dictionary .. create
            fname_new = _fname_create(file);
        }
    }

    // Update the access timestamp.
    _bcache_touch(fname_new);

    size_t shard_num = bid % fname_new->num_shards;

    std::scoped_lock shard_guard(fname_new->shards[shard_num].mutex);

    // search hash table
    item = fname_new->shards[shard_num].hashtable.find(
            bid, _bcache_hash_bid, _bcache_cmp_bid);
    if (item == nullptr) {
        // cache miss .. partial write fail .. return 0
        return 0;
    }

    if (item->flag & BCACHE_FREE) {
        return 0;
    }

    // check whether this is dirty block
    // to avoid re-insert already existing item into tree
    if (!(item->flag & BCACHE_DIRTY)) {
        // this block was clean block
        uint8_t marker;
        DirtyItem* ditem;

        // remove from clean list
        fname_new->shards[shard_num].cleanlist.remove(*item);

        ditem = (DirtyItem*)mempool_alloc(sizeof(DirtyItem));
        ditem->item = item;

        // insert into tree
        marker = *((uint8_t*)item->addr + bcache_blocksize-1);
        if (marker == BLK_MARKER_BNODE ) {
            // b-tree node
            fname_new->shards[shard_num].tree_idx.insert(*ditem, _dirty_cmp);
        } else {
            fname_new->shards[shard_num].tree.insert(*ditem, _dirty_cmp);
            if (final_write) {
                item->flag |= BCACHE_IMMUTABLE; // (fully written doc block)
                fname_new->nimmutable.fetch_add(1);
            }
        }
    } else if (!(item->flag & BCACHE_IMMUTABLE)) {
        if (final_write) {
            item->flag |= BCACHE_IMMUTABLE; // (fully written doc block)
            fname_new->nimmutable.fetch_add(1);
        }
    }

    // always set this block as dirty
    item->flag |= BCACHE_DIRTY;

    memcpy((uint8_t*)(item->addr) + offset, buf.data(), len);
    _bcache_set_score(item);

    return len;
}

// flush and synchronize a batch of contiguous dirty immutable blocks in file
// dirty blocks will be changed to clean blocks (not discarded)
// Note: This function can be invoked as part of background flushing
fdb_status bcache_flush_immutable(FileMgr* file) {
    FnameDicItem* fname_item;
    fdb_status status = FDB_RESULT_SUCCESS;
    fname_item = file->bcache;
    if (fname_item) {
        status = _flush_dirty_blocks(fname_item, true, true, true);
    }
    return status;
}

// remove all dirty blocks of the FILE
// (they are only discarded and not written back)
void bcache_remove_dirty_blocks(FileMgr* file) {
    FnameDicItem* fname_item;

    fname_item = file->bcache;

    if (fname_item) {
        // Note that this function is only invoked as part of database file close or
        // removal when there are no database handles for a given file. Therefore,
        // we don't need to grab all the shard locks at once.

        // remove all dirty blocks
        _flush_dirty_blocks(fname_item, false, true, false);
    }
}

// remove all clean blocks of the FILE
void bcache_remove_clean_blocks(FileMgr* file) {
    BcacheItem* item;
    FnameDicItem* fname_item;

    fname_item = file->bcache;

    if (fname_item) {
        // Note that this function is only invoked as part of database file close or
        // removal when there are no database handles for a given file. Therefore,
        // we don't need to grab all the shard locks at once.

        // remove all clean blocks from each shard in a file.
        size_t i = 0;
        for (; i < fname_item->num_shards; ++i) {
            std::scoped_lock shard_guard(fname_item->shards[i].mutex);
            item = fname_item->shards[i].cleanlist.front();
            while (item) {
                // remove from clean list
                BcacheItem* next_item =
                        fname_item->shards[i].cleanlist.remove(*item);
                // remove from hash table
                fname_item->shards[i].hashtable.remove(*item,
                                                       _bcache_hash_item);
                // insert into free list
                _bcache_release_freeblock(item);
                item = next_item;
            }
        }
    }
}

// remove file from filename dictionary
// MUST sure that there is no dirty block belongs to this FILE
// (or memory leak occurs)
bool bcache_remove_file(FileMgr* file) {
    bool rv = false;
    FnameDicItem* fname_item;

    // Before proceeding with deletion, garbage collect zombie files
    _garbage_collect_zombie_fnames();
    fname_item = file->bcache;

    if (fname_item) {
        // acquire lock
        std::unique_lock<AdaptiveMutex> guard(bcache_lock);
        // file must be empty
        if (!_file_empty(fname_item)) {
            guard.unlock();
            return rv;
        }

        // remove from fname dictionary hash table
        fnamedic.remove(*fname_item, _fname_hash_item);
        guard.unlock();

        // We don't need to grab the file buffer cache's partition locks
        // at once because this function is only invoked when there are
        // no database handles that access the file.
        if (_fname_try_free(fname_item)) {
            _fname_free(fname_item); // no other callers accessing this file
            rv = true;
        } // else FnameDicItem is in use by _bcache_evict. Deletion delayed
    }
    return rv;
}

// flush and synchronize all dirty blocks of the FILE
// dirty blocks will be changed to clean blocks (not discarded)
fdb_status bcache_flush(FileMgr* file) {
    FnameDicItem* fname_item;
    fdb_status status = FDB_RESULT_SUCCESS;

    fname_item = file->bcache;

    if (fname_item) {
        // Note that this function is invoked as part of a commit operation while
        // the filemgr's lock is already grabbed by a committer.
        // Therefore, we don't need to grab all the shard locks at once.
        status = _flush_dirty_blocks(fname_item, true, true, false);
    }
    return status;
}

void bcache_init(int nblock, int blocksize)
{
    int i;
    BcacheItem* item;
    uint8_t *block_ptr;
    const auto begin = std::chrono::steady_clock::now();

    freelist.clear();
    file_zombies.clear();

    fnamedic.init(BCACHE_NDICBUCKET);

    bcache_blocksize = blocksize;
    bcache_flush_unit = BCACHE_FLUSH_UNIT;
    bcache_nblock = nblock;

    freelist_count = 0;

    file_list.clear();
    // Allocate entire buffer cache memory
    buffercache_addr = std::make_unique_for_overwrite<uint8_t[]>(
            static_cast<size_t>(bcache_blocksize) * nblock);
    block_ptr = buffercache_addr.get();

    for (i=0;i<nblock;++i){
        item = (BcacheItem*)malloc(sizeof(BcacheItem));

        item->bid = BLK_NOT_FOUND;
        item->flag = 0x0 | BCACHE_FREE;
        item->score = 0;
        item->addr = block_ptr;
        block_ptr += bcache_blocksize;

        freelist.push_front(*item);
        freelist_count++;
    }

    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - begin);
    fdb_log(nullptr,
            FDB_RESULT_SUCCESS,
            "Forestdb blockcache size {} initialized in {} us\n",
            (uint64_t)bcache_blocksize * nblock,
            (uint64_t)elapsed.count());
}

uint64_t bcache_get_num_free_blocks()
{
    return freelist_count;
}

uint64_t bcache_get_num_blocks(FileMgr* file) {
    FnameDicItem* fname = file->bcache;
    if (fname) {
        return fname->nitems.load();
    }
    return 0;
}

uint64_t bcache_get_num_immutable(FileMgr* file) {
    FnameDicItem* fname = file->bcache;
    if (fname) {
        return fname->nimmutable.load();
    }
    return 0;
}

// LCOV_EXCL_START
inline void _bcache_free_bcache_item(BcacheItem* item) {
    free(item);
}
// LCOV_EXCL_STOP

// LCOV_EXCL_START
inline void _bcache_free_fnamedic(FnameDicItem* item) {
    for (size_t i = 0; i < item->num_shards; ++i) {
        item->shards[i].hashtable.clear_and_dispose(_bcache_free_bcache_item);
    }

    free(item->filename);
    delete item;
}
// LCOV_EXCL_STOP

void bcache_shutdown() {
    {
        std::scoped_lock guard(freelist_lock);
        while (BcacheItem* item = freelist.pop_front()) {
            freelist_count--;
            free(item);
        }
    }

    {
        std::scoped_lock guard(filelist_lock);
        // Force clean zombies if any
        while (FnameDicItem* fname = file_zombies.pop_front()) {
            _fname_free(fname);
        }
        // Clear the file list array
        file_list.clear();
        file_list.shrink_to_fit();
    }

    // Free entire buffercache memory
    buffercache_addr.reset();

    {
        std::scoped_lock guard(bcache_lock);
        fnamedic.clear_and_dispose(_bcache_free_fnamedic);
    }
}
