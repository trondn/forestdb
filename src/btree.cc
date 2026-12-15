/*
 * Generic B+Tree
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#include "btree.h"
#include "common.h"

#include <fmt/format.h>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <span>
#include <vector>

namespace {

/**
 * Small stack-allocated buffer for per-level B+tree arrays, falling back to
 * std::vector only when the tree height or split fanout exceeds InlineCap.
 */
template <typename T, size_t InlineCap = 16>
struct BTreeLevelBuffer {
    std::array<T, InlineCap> inline_buf{};
    std::vector<T> heap_buf;
    T* ptr;

    explicit BTreeLevelBuffer(size_t count) {
        if (count <= InlineCap) {
            ptr = inline_buf.data();
        } else {
            heap_buf.resize(count);
            ptr = heap_buf.data();
        }
    }

    T* data() {
        return ptr;
    }

    std::span<T> span(size_t count) {
        return {ptr, count};
    }
};

} // namespace

#define METASIZE_ALIGN_UNIT (16)
#ifdef METASIZE_ALIGN_UNIT
    #define _metasize_align(size) \
        (((( (size + sizeof(metasize_t)) + (METASIZE_ALIGN_UNIT-1)) \
            / METASIZE_ALIGN_UNIT) * METASIZE_ALIGN_UNIT) - sizeof(metasize_t))
#else
    #define _metasize_align(size) (size)
#endif

inline int is_subblock(bid_t subbid) {
    uint8_t flag;
    flag = (subbid >> (8 * (sizeof(bid_t)-2))) & 0x00ff;
    return flag;
}

static BNode* _fetch_bnode(void* addr, uint16_t level) {
    BNode* node = nullptr;

    node = (BNode*)addr;

    if (!(node->flag & BNODE_MASK_METADATA)) {
        // no metadata
        node->data = (uint8_t*)addr + sizeof(BNode);
    } else {
        // metadata
        metasize_t metasize;
        memcpy(&metasize, (uint8_t*)addr + sizeof(BNode), sizeof(metasize_t));
        metasize = _endian_decode(metasize);
        node->data = (uint8_t*)addr + sizeof(BNode) + sizeof(metasize_t) +
                     _metasize_align(metasize);
    }
    return node;
}

BNode* btree_get_bnode(void* addr) {
    return _fetch_bnode(addr, 0);
}

int BTree::bnode_size(BNode* node,
                      void* new_minkey,
                      void* key_arr,
                      void* value_arr,
                      size_t len) {
    int nodesize = 0;

    if (node->flag & BNODE_MASK_METADATA) {
        metasize_t size;
        memcpy(&size, (uint8_t*)node + sizeof(BNode), sizeof(metasize_t));
        size = _endian_decode(size);
        nodesize = sizeof(BNode) +
                   kv_ops->get_data_size(
                           node, new_minkey, key_arr, value_arr, len) +
                   _metasize_align(size) + sizeof(metasize_t);
    }else{
        nodesize = sizeof(BNode) +
                   kv_ops->get_data_size(
                           node, new_minkey, key_arr, value_arr, len);
    }

    return nodesize;
}

struct KVInsItem {
    std::unique_ptr<uint8_t[]> key_buf;
    std::unique_ptr<uint8_t[]> value_buf;

    void* key() const {
        return key_buf.get();
    }
    void* value() const {
        return value_buf.get();
    }
};

KVInsItem BTree::kv_ins_item_create(void* key, void* value) {
    KVInsItem item;
    item.key_buf = std::make_unique<uint8_t[]>(ksize);
    item.value_buf = std::make_unique<uint8_t[]>(vsize);

    if (kv_ops->init_kv_var) {
        kv_ops->init_kv_var(this, item.key(), item.value());
    }
    if (key) {
        kv_ops->set_key(this, item.key(), key);
    }
    if (value) {
        kv_ops->set_value(this, item.value(), value);
    }
    return item;
}

int BTree::bnode_size_check(bid_t bid,
                            BNode* node,
                            void* new_minkey,
                            const std::vector<KVInsItem>& kv_ins_list,
                            size_t* size_out) {
    size_t cursize;
    size_t nodesize;

    nodesize = blk_ops->blk_get_size(blk_handle, bid);
    nodesize -= BLK_MARKER_SIZE;

    const size_t nitem = kv_ins_list.size();
    if (nitem > 1) {
        std::vector<uint8_t> key_arr(ksize * nitem);
        std::vector<uint8_t> value_arr(vsize * nitem);

        for (size_t idx = 0; idx < nitem; ++idx) {
            memcpy(key_arr.data() + (ksize * idx),
                   kv_ins_list[idx].key(),
                   ksize);
            memcpy(value_arr.data() + (ksize * idx),
                   kv_ins_list[idx].value(),
                   ksize);
        }
        cursize = bnode_size(
                node, new_minkey, key_arr.data(), value_arr.data(), nitem);
    } else if (nitem == 1) {
        cursize = bnode_size(node,
                             new_minkey,
                             kv_ins_list[0].key(),
                             kv_ins_list[0].value(),
                             1);
    } else {
        /* nitem should never be negative due to size_t */
        fdb_assert(nitem == 0, nitem, this);
        cursize = bnode_size(node, new_minkey, nullptr, nullptr, 0);
    }

    *size_out = cursize;
    return (cursize <= nodesize);
}

BNode* BTree::init_node(bid_t bid,
                        void* addr,
                        bnode_flag_t flag,
                        uint16_t level,
                        std::span<const uint8_t> meta) {
    BNode* node;
    void *node_addr;
    metasize_t _size;

    node_addr = addr;

    node = (BNode*)node_addr;
    node->kvsize = ksize << 8 | vsize;
    node->nentry = 0;
    node->level = level;
    node->flag = flag;

    if ((flag & BNODE_MASK_METADATA) && !meta.empty()) {
        _size = _endian_encode(static_cast<metasize_t>(meta.size()));
        memcpy((uint8_t*)node_addr + sizeof(BNode), &_size, sizeof(metasize_t));
        memcpy((uint8_t*)node_addr + sizeof(BNode) + sizeof(metasize_t),
               meta.data(),
               meta.size());
        node->data = (uint8_t*)node_addr + sizeof(BNode) + sizeof(metasize_t) +
                     _metasize_align(meta.size());
    } else {
        node->data = (uint8_t*)node_addr + sizeof(BNode);
    }

    return node;
}

size_t BTree::get_nsplitnode(bid_t bid, BNode* node, size_t size) {
    size_t headersize, dataspace;
    size_t nodesize;
    size_t nnode = 0;

    nodesize = blk_ops->blk_get_size(blk_handle, bid);
    nodesize -= BLK_MARKER_SIZE;

    if (node->flag & BNODE_MASK_METADATA) {
        metasize_t metasize;
        memcpy(&metasize, (uint8_t*)node + sizeof(BNode), sizeof(metasize_t));
        metasize = _endian_decode(metasize);
        headersize =
                sizeof(BNode) + _metasize_align(metasize) + sizeof(metasize_t);
    }else{
        headersize = sizeof(BNode);
    }

    dataspace = nodesize - headersize;
    // round up
    nnode = ((size - headersize) + (dataspace-1)) / dataspace;

    return nnode;
}

metasize_t BTree::read_meta(std::span<uint8_t> buf) {
    void *addr;
    void *ptr;
    metasize_t size;
    BNode* node;

    addr = blk_ops->blk_read(blk_handle, root_bid);
    node = _fetch_bnode(addr, height);
    if (node->flag & BNODE_MASK_METADATA) {
        ptr = ((uint8_t*)node) + sizeof(BNode);
        memcpy(&size, (uint8_t *)ptr, sizeof(metasize_t));
        size = _endian_decode(size);
        fdb_assert(size <= buf.size(), size, buf.size());
        memcpy(buf.data(), (uint8_t*)ptr + sizeof(metasize_t), size);
    } else {
        size = 0;
    }

    return size;
}

void BTree::update_meta(std::span<const uint8_t> meta) {
    void *addr;
    void *ptr;
    metasize_t metasize, _metasize;
    auto old_metasize = (metasize_t)(-1);
    BNode* node;

    // read root node
    addr = blk_ops->blk_read(blk_handle, root_bid);
    node = _fetch_bnode(addr, height);

    ptr = ((uint8_t*)node) + sizeof(BNode);

    if (node->flag & BNODE_MASK_METADATA) {
        memcpy(&old_metasize, ptr, sizeof(metasize_t));
        old_metasize = _endian_decode(old_metasize);
    }

    if (!meta.empty()) {
        metasize = static_cast<metasize_t>(meta.size());

        // new meta size cannot be larger than old meta size
        fdb_assert(metasize <= old_metasize, metasize, old_metasize);
        (void)metasize;

        // overwrite
        _metasize = _endian_encode(metasize);
        memcpy(ptr, &_metasize, sizeof(metasize_t));
        memcpy((uint8_t*)ptr + sizeof(metasize_t), meta.data(), metasize);
        node->flag |= BNODE_MASK_METADATA;
        // move kv-pairs (only if meta size is changed)
        if (_metasize_align(metasize) < _metasize_align(old_metasize)){
            memmove((uint8_t*)ptr + sizeof(metasize_t) +
                            _metasize_align(metasize),
                    node->data,
                    kv_ops->get_data_size(node, nullptr, nullptr, nullptr, 0));
            node->data = (uint8_t *)node->data - (_metasize_align(old_metasize) -
                         _metasize_align(metasize));
        }

    } else {
        if (node->flag & BNODE_MASK_METADATA) {
            // existing metadata is removed
            memmove(ptr,
                    node->data,
                    kv_ops->get_data_size(node, nullptr, nullptr, nullptr, 0));
            node->data = (uint8_t *)node->data - (_metasize_align(old_metasize) +
                         sizeof(metasize_t));
            // clear the flag
            node->flag &= ~BNODE_MASK_METADATA;
        }
    }

    if (!blk_ops->blk_is_writable(blk_handle, root_bid)) {
        // already flushed block -> cannot overwrite, we have to move to new block
        blk_ops->blk_move(blk_handle, root_bid, &root_bid);
    } else {
        blk_ops->blk_set_dirty(blk_handle, root_bid);
    }
}

BTreeResult BTree::init_from_bid(BTreeBlkHandle* blk_handle_arg,
                                 BTreeBlkOps* blk_ops_arg,
                                 BTreeKVOps* kv_ops_arg,
                                 uint32_t nodesize,
                                 bid_t root_bid_arg) {
    void *addr;
    BNode* root;

    blk_ops = blk_ops_arg;
    blk_handle = blk_handle_arg;
    kv_ops = kv_ops_arg;
    blksize = nodesize;
    root_bid = root_bid_arg;

    addr = blk_ops->blk_read(blk_handle, root_bid);
    if (!addr)
        return BTreeResult::BTREE_RESULT_FAIL;
    root = _fetch_bnode(addr, 0);

    root_flag = root->flag;
    height = root->level;
    _get_kvsize(root->kvsize, ksize, vsize);

    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTree::init(BTreeBlkHandle* blk_handle_arg,
                        BTreeBlkOps* blk_ops_arg,
                        BTreeKVOps* kv_ops_arg,
                        uint32_t nodesize,
                        uint8_t ksize_arg,
                        uint8_t vsize_arg,
                        bnode_flag_t flag,
                        std::span<const uint8_t> meta) {
    void *addr;
    size_t min_nodesize = 0;

    root_flag = BNODE_MASK_ROOT | flag;
    blk_ops = blk_ops_arg;
    blk_handle = blk_handle_arg;
    kv_ops = kv_ops_arg;
    height = 1;
    blksize = nodesize;
    ksize = ksize_arg;
    vsize = vsize_arg;
    if (!meta.empty()) {
        root_flag |= BNODE_MASK_METADATA;
        min_nodesize = sizeof(BNode) + _metasize_align(meta.size()) +
                       sizeof(metasize_t) + BLK_MARKER_SIZE;
    } else {
        min_nodesize = sizeof(BNode) + BLK_MARKER_SIZE;
    }

    if (min_nodesize > blksize) {
        // too large metadata .. init fail
        return BTreeResult::BTREE_RESULT_FAIL;
    }

    // create the first root node
    if (blk_ops->blk_alloc_sub && blk_ops->blk_enlarge_node) {
        addr = blk_ops->blk_alloc_sub(blk_handle, &root_bid);
        if (!meta.empty()) {
            // check if the initial node size including metadata is
            // larger than the subblock size
            size_t subblock_size;
            subblock_size = blk_ops->blk_get_size(blk_handle, root_bid);
            if (subblock_size < min_nodesize) {
                addr = blk_ops->blk_enlarge_node(
                        blk_handle, root_bid, min_nodesize, &root_bid);
            }
        }
    } else {
        addr = blk_ops->blk_alloc(blk_handle, &root_bid);
    }
    init_node(root_bid, addr, root_flag, BNODE_MASK_ROOT, meta);

    return BTreeResult::BTREE_RESULT_SUCCESS;
}

/*
return index# of largest key equal or smaller than KEY
example)
node: [2 4 6 8]
key: 5
largest key equal or smaller than KEY: 4
return: 1 (index# of the key '4')
*/
idx_t BTree::find_entry(BNode* node, void* key) {
    idx_t start, end, middle, temp;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    int cmp;
        idx_t *_map1[3] = {&end, &start, &start};
        idx_t *_map2[3] = {&temp, &end, &temp};

        if (kv_ops->init_kv_var)
            kv_ops->init_kv_var(this, k, nullptr);

        start = middle = 0;
        end = node->nentry;

        if (end > 0) {
            // compare with smallest key
            kv_ops->get_kv(node, 0, k, nullptr);
            // smaller than smallest key
            if (kv_ops->cmp(key, k, aux) < 0) {
                if (kv_ops->free_kv_var)
                    kv_ops->free_kv_var(this, k, nullptr);
                return BTREE_IDX_NOT_FOUND;
            }

            // compare with largest key
            kv_ops->get_kv(node, end - 1, k, nullptr);
            // larger than largest key
            if (kv_ops->cmp(key, k, aux) >= 0) {
                if (kv_ops->free_kv_var)
                    kv_ops->free_kv_var(this, k, nullptr);
                return end - 1;
            }

            // binary search
            while (start + 1 < end) {
                middle = (start + end) >> 1;

                // get key at middle
                kv_ops->get_kv(node, middle, k, nullptr);
                cmp = kv_ops->cmp(key, k, aux);

                cmp = _MAP(cmp) + 1;
                *_map1[cmp] = middle;
                *_map2[cmp] = 0;
        }
        if (kv_ops->free_kv_var)
            kv_ops->free_kv_var(this, k, nullptr);
        return start;
    }

    if (kv_ops->free_kv_var)
        kv_ops->free_kv_var(this, k, nullptr);
    return BTREE_IDX_NOT_FOUND;
}

idx_t BTree::add_entry(BNode* node, void* key, void* value) {
    idx_t idx, idx_insert;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();

    if (kv_ops->init_kv_var)
        kv_ops->init_kv_var(this, k, nullptr);

    if (node->nentry > 0) {
        idx = find_entry(node, key);

        if (idx == BTREE_IDX_NOT_FOUND) idx_insert = 0;
        else {
            kv_ops->get_kv(node, idx, k, nullptr);
            if (!kv_ops->cmp(key, k, aux)) {
                // if same key already exists -> update its value
                kv_ops->set_kv(node, idx, key, value);
                if (kv_ops->free_kv_var)
                    kv_ops->free_kv_var(this, k, nullptr);
                return idx;
            }
            idx_insert = idx + 1;
        }

        if (idx_insert < node->nentry) {

            /*
            shift [idx+1, nentry) key-value pairs to right
            example)
            idx = 1 (i.e. idx_insert = 2)
            [2 4 6 8] -> [2 4 _ 6 8]
            return 2
            */
            kv_ops->ins_kv(node, idx_insert, key, value);
        }else{
            kv_ops->set_kv(node, idx_insert, key, value);
        }

    }else{
        idx_insert = 0;
        // add at idx_insert
        kv_ops->set_kv(node, idx_insert, key, value);
    }

    // add at idx_insert
    node->nentry++;

    if (kv_ops->free_kv_var)
        kv_ops->free_kv_var(this, k, nullptr);
    return idx_insert;
}

idx_t BTree::remove_entry(BNode* node, void* key) {
    idx_t idx;

    if (node->nentry > 0) {
        idx = find_entry(node, key);

        if (idx == BTREE_IDX_NOT_FOUND) return idx;

        /*
        shift [idx+1, nentry) key-value pairs to left
        example)
        idx = 2
        [2 4 6 8 10] -> [2 4 8 10]
        return 2
        */
        kv_ops->ins_kv(node, idx, nullptr, nullptr);

        node->nentry--;

        return idx;

    }
    return BTREE_IDX_NOT_FOUND;
}

void BTree::print_node_impl(int depth, bid_t bid, btree_print_func func) {
    int i;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    void *addr;
    bid_t _bid;
    BNode* node;

    if (kv_ops->init_kv_var)
        kv_ops->init_kv_var(this, k, v);

    addr = blk_ops->blk_read(blk_handle, bid);
    node = _fetch_bnode(addr, depth);

    fmt::print(stderr,
               "[d:{} n:{} f:{:x} b:{} ",
               node->level,
               node->nentry,
               node->flag,
               bid);

    for (i=0;i<node->nentry;++i){
        kv_ops->get_kv(node, i, k, v);
        _bid = kv_ops->value2bid(v);
        _bid = _endian_decode(_bid);
        func(this, k, (void*)&_bid);
    }
    fmt::print(stderr, "]\n");
    if (depth > 1) {
        for (i=0;i<node->nentry;++i){
            kv_ops->get_kv(node, i, k, v);
            _bid = kv_ops->value2bid(v);
            _bid = _endian_decode(_bid);
            print_node_impl(depth - 1, _bid, func);
        }
    }

    if (kv_ops->free_kv_var)
        kv_ops->free_kv_var(this, k, v);
}

void BTree::print_node(btree_print_func func) {
    fmt::print(stderr, "tree height: {}\n", height);
    print_node_impl(height, root_bid, func);
}

BTreeResult BTree::get_key_range(idx_t num,
                                 idx_t den,
                                 void* key_begin,
                                 void* key_end) {
    void *addr;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    idx_t idx_begin, idx_end, idx;
    bid_t bid;
    BNode *root, *node;
    uint64_t _num, _den, _nentry, resolution, mask, _idx_begin, _idx_end;

    if (num >= den) {
        // TODO: Need to log the corresponding error message
        return BTreeResult::BTREE_RESULT_FAIL;
    }
    resolution = 1<<4; mask = resolution-1;

    if (kv_ops->init_kv_var)
        kv_ops->init_kv_var(this, k, v);
    _num = (uint64_t)num * resolution;
    _den = (uint64_t)den * resolution;

    // get root node
    addr = blk_ops->blk_read(blk_handle, root_bid);
    root = _fetch_bnode(addr, height);
    _nentry = (uint64_t)root->nentry * resolution;

    if (height == 1) {
        kv_ops->get_kv(
                root, ((num + 0) * root->nentry / den) - 0, key_begin, nullptr);
        kv_ops->get_kv(
                root, ((num + 1) * root->nentry / den) - 1, key_end, nullptr);
    } else {
        _idx_begin = (_num * _nentry / _den);
        _idx_end = ((_num+resolution) * _nentry / _den)-1;

        idx_begin = _idx_begin / resolution;
        idx_end = (_idx_end / resolution);
        if (idx_end >= root->nentry) idx_end = root->nentry-1;

        // get first child node (for KEY_BEGIN)
        kv_ops->get_kv(root, idx_begin, k, v);
        bid = kv_ops->value2bid(v);
        bid = _endian_decode(bid);
        addr = blk_ops->blk_read(blk_handle, bid);
        node = _fetch_bnode(addr, height - 1);

        idx = ((_idx_begin & mask) * (node->nentry-1) / (resolution-1));
        kv_ops->get_kv(node, idx, key_begin, nullptr);

        // get second child node (for KEY_END)
        if (idx_end != idx_begin) {
            kv_ops->get_kv(root, idx_end, k, v);
            bid = kv_ops->value2bid(v);
            bid = _endian_decode(bid);
            addr = blk_ops->blk_read(blk_handle, bid);
            node = _fetch_bnode(addr, height - 1);
        }

        idx = ((_idx_end & mask) * (node->nentry-1) / (resolution-1));
        kv_ops->get_kv(node, idx, key_end, nullptr);
    }

    if (kv_ops->free_kv_var)
        kv_ops->free_kv_var(this, k, v);
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTree::find(void* key, void* value_buf) {
    void *addr;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    BTreeLevelBuffer<idx_t> idx_storage(height);
    idx_t* idx = idx_storage.data();
    BTreeLevelBuffer<bid_t> bid_storage(height);
    bid_t* bid = bid_storage.data();
    BTreeLevelBuffer<BNode*> node_storage(height);
    BNode** node = node_storage.data();
    int i;

    if (kv_ops->init_kv_var)
        kv_ops->init_kv_var(this, k, v);

    // set root
    bid[height - 1] = root_bid;

    for (i = height - 1; i >= 0; --i) {
        // read block using bid
        addr = blk_ops->blk_read(blk_handle, bid[i]);
        // fetch node structure from block
        node[i] = _fetch_bnode(addr, i + 1);

        // lookup key in current node
        idx[i] = find_entry(node[i], key);

        if (idx[i] == BTREE_IDX_NOT_FOUND) {
            // not found .. return NULL
            if (blk_ops->blk_operation_end)
                blk_ops->blk_operation_end(blk_handle);
            if (kv_ops->free_kv_var)
                kv_ops->free_kv_var(this, k, v);
            return BTreeResult::BTREE_RESULT_FAIL;
        }

        kv_ops->get_kv(node[i], idx[i], k, v);

        if (i>0) {
            // index (non-leaf) node
            // get bid of child node from value
            bid[i - 1] = kv_ops->value2bid(v);
            bid[i-1] = _endian_decode(bid[i-1]);
        }else{
            // leaf node
            // return (address of) value if KEY == k
            if (!kv_ops->cmp(key, k, aux)) {
                kv_ops->set_value(this, value_buf, v);
            } else {
                if (blk_ops->blk_operation_end)
                    blk_ops->blk_operation_end(blk_handle);
                if (kv_ops->free_kv_var) {
                    kv_ops->free_kv_var(this, k, v);
                }
                return BTreeResult::BTREE_RESULT_FAIL;
            }
        }
    }
    if (blk_ops->blk_operation_end) {
        blk_ops->blk_operation_end(blk_handle);
    }
    if (kv_ops->free_kv_var)
        kv_ops->free_kv_var(this, k, v);
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

int BTree::split_node(void* key,
                      BNode** node,
                      bid_t* bid,
                      idx_t* idx,
                      int i,
                      std::span<std::vector<KVInsItem>> kv_ins_list,
                      size_t nsplitnode,
                      void* k,
                      void* v,
                      int8_t* modified,
                      int8_t* minkey_replace,
                      int8_t* ins) {
    void *addr;
    size_t nnode = nsplitnode;
    size_t j;
    BTreeLevelBuffer<int> nentry_storage(nnode);
    int* nentry = nentry_storage.data();
    bid_t _bid;
    BTreeLevelBuffer<bid_t> new_bid_storage(nnode);
    bid_t* new_bid = new_bid_storage.data();
    BTreeLevelBuffer<idx_t> split_idx_storage(nnode + 1);
    idx_t* split_idx = split_idx_storage.data();
    BTreeLevelBuffer<idx_t> idx_ins_storage(height);
    idx_t* idx_ins = idx_ins_storage.data();
    BTreeLevelBuffer<BNode*> new_node_storage(nnode);
    BNode** new_node = new_node_storage.data();

    // allocate new block(s)
    new_node[0] = node[i];
    for (j=1; j<nnode;++j){
        addr = blk_ops->blk_alloc(blk_handle, &new_bid[j]);
        new_node[j] = init_node(new_bid[j], addr, 0x0, node[i]->level, {});
    }

    // calculate # entry
    for (j=0;j<nnode+1;++j){
        kv_ops->get_nth_idx(node[i], j, nnode, &split_idx[j]);
        if (j>0) {
            nentry[j-1] = split_idx[j] - split_idx[j-1];
        }
    }

    // copy kv-pairs to new node(s)
    for (j=1;j<nnode;++j){
        kv_ops->copy_kv(new_node[j], node[i], 0, split_idx[j], nentry[j]);
    }
    j = 0;
    kv_ops->copy_kv(new_node[j], node[i], 0, split_idx[j], nentry[j]);

    // header
    for (j=0;j<nnode;++j){
        new_node[j]->nentry = nentry[j];
    }
    modified[i] = 1;

    if (ins[i]) {
        // insert kv-pair(s) to appropriate node
        for (const auto& kv_item : kv_ins_list[i]) {
            idx_ins[i] = BTREE_IDX_NOT_FOUND;
            for (j = 1; j < nnode; ++j) {
                kv_ops->get_kv(new_node[j], 0, k, v);
                if (kv_ops->cmp(kv_item.key(), k, aux) < 0) {
                    idx_ins[i] = add_entry(
                            new_node[j - 1], kv_item.key(), kv_item.value());
                    break;
                }
            }
            if (idx_ins[i] == BTREE_IDX_NOT_FOUND) {
                // insert into the last split node
                idx_ins[i] = add_entry(
                        new_node[nnode - 1], kv_item.key(), kv_item.value());
            }
        }
    }
    if (minkey_replace[i]){
        // replace the minimum key in the (first split) node to KEY
        kv_ops->get_kv(new_node[0], idx[i], k, v);
        kv_ops->set_kv(new_node[0], idx[i], key, v);
    }

    if (i + 1 < height) {
        // non-root node
        // reserve kv-pair (i.e. splitters) to be inserted into parent node
        for (j=1; j<nnode; ++j){
            _bid = _endian_encode(new_bid[j]);
            auto kv_item = kv_ins_item_create(nullptr, (void*)&_bid);
            kv_ops->get_nth_splitter(
                    new_node[j - 1], new_node[j], kv_item.key());
            kv_ins_list[i + 1].push_back(std::move(kv_item));
        }
        ins[i+1] = 1;

    } else {
        //2 root node -> height grow up
        // allocate new block for new root node
        bid_t new_root_bid;
        BNode* new_root;
        std::vector<uint8_t> buf_storage(blksize);

        metasize_t meta_size = read_meta(buf_storage);
        // remove metadata section of existing node
        // (this node is not root anymore)
        update_meta({});

        height++;

        addr = blk_ops->blk_alloc(blk_handle, &new_root_bid);
        if (meta_size > 0) {
            new_root = init_node(new_root_bid,
                                 addr,
                                 root_flag,
                                 node[i]->level + 1,
                                 {buf_storage.data(), meta_size});
        } else {
            new_root = init_node(
                    new_root_bid, addr, root_flag, node[i]->level + 1, {});
        }

        // clear old root node flag
        node[i]->flag &= ~BNODE_MASK_ROOT;
        node[i]->flag &= ~BNODE_MASK_SEQTREE;
        // change root bid
        root_bid = new_root_bid;

        // move the former node if not dirty
        if (!blk_ops->blk_is_writable(blk_handle, bid[i])) {
            addr = blk_ops->blk_move(blk_handle, bid[i], &bid[i]);
            node[i] = _fetch_bnode(addr, i + 1);
        } else {
            blk_ops->blk_set_dirty(blk_handle, bid[i]);
        }

        // insert kv-pairs pointing to their child nodes
        // original (i.e. the first node)
        kv_ops->get_kv(node[i], 0, k, v);
        _bid = _endian_encode(bid[i]);
        add_entry(new_root, k, kv_ops->bid2value(&_bid));

        // the others
        for (j=1;j<nnode;++j){
            //btree->kv_ops->get_kv(new_node[j], 0, k, v);
            kv_ops->get_nth_splitter(new_node[j - 1], new_node[j], k);
            _bid = _endian_encode(new_bid[j]);
            add_entry(new_root, k, kv_ops->bid2value(&_bid));
        }

        return 1;
    } // height growup

    return 0;
}

int BTree::move_modified_node(void* key,
                              BNode** node,
                              bid_t* bid,
                              idx_t* idx,
                              int i,
                              void* k,
                              void* v,
                              int8_t* modified,
                              int8_t* minkey_replace,
                              int8_t* ins,
                              int8_t* moved) {
    void *addr;

    // get new bid[i]
    addr = blk_ops->blk_move(blk_handle, bid[i], &bid[i]);
    (void)addr;
    //node[i] = _fetch_bnode(btree, addr, i+1);
    moved[i] = 1;

    if (i + 1 == height)
        // if moved node is root node
        root_bid = bid[i];

    return 0;
}

BTreeResult BTree::insert(void* key, void* value) {
    void *addr;
    size_t nsplitnode = 1;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    // index# and block ID for each level
    BTreeLevelBuffer<idx_t> idx_storage(height);
    idx_t* idx = idx_storage.data();
    BTreeLevelBuffer<bid_t> bid_storage(height);
    bid_t* bid = bid_storage.data();
    bid_t _bid;
    // flags
    BTreeLevelBuffer<int8_t> modified_storage(height);
    int8_t* modified = modified_storage.data();
    BTreeLevelBuffer<int8_t> moved_storage(height);
    int8_t* moved = moved_storage.data();
    BTreeLevelBuffer<int8_t> ins_storage(height);
    int8_t* ins = ins_storage.data();
    BTreeLevelBuffer<int8_t> minkey_replace_storage(height);
    int8_t* minkey_replace = minkey_replace_storage.data();
    int8_t height_growup;

    // key, value to be inserted
    BTreeLevelBuffer<std::vector<KVInsItem>> kv_ins_list_storage(height);
    auto kv_ins_list = kv_ins_list_storage.span(height);

    // index# where kv is inserted
    BTreeLevelBuffer<idx_t> idx_ins_storage(height);
    idx_t* idx_ins = idx_ins_storage.data();
    BTreeLevelBuffer<BNode*> node_storage(height);
    BNode** node = node_storage.data();
    int i, _is_update = 0;

    // initialize flags
    for (i = 0; i < height; ++i) {
        moved[i] = modified[i] = ins[i] = minkey_replace[i] = 0;
    }
    height_growup = 0;

    // initialize temporary variables
    if (kv_ops->init_kv_var) {
        kv_ops->init_kv_var(this, k, v);
    }

    // copy key-value pair to be inserted into leaf node
    kv_ins_list[0].push_back(kv_ins_item_create(key, value));

    ins[0] = 1;

    // set root node
    bid[height - 1] = root_bid;

    // find path from root to leaf
    for (i = height - 1; i >= 0; --i) {
        // read block using bid
        addr = blk_ops->blk_read(blk_handle, bid[i]);
        // fetch node structure from block
        node[i] = _fetch_bnode(addr, i + 1);

        // lookup key in current node
        idx[i] = find_entry(node[i], key);

        if (i > 0) {
            // index (non-leaf) node
            if (idx[i] == BTREE_IDX_NOT_FOUND)
                // KEY is smaller than the smallest key in this node ..
                // just follow the smallest key
                idx[i] = 0;

            // get bid of child node from value
            kv_ops->get_kv(node[i], idx[i], k, v);
            bid[i - 1] = kv_ops->value2bid(v);
            bid[i-1] = _endian_decode(bid[i-1]);
        }else{
            // leaf node .. do nothing
        }
    }

    // cascaded insert from leaf to root
    for (i = 0; i < height; ++i) {
        if (idx[i] != BTREE_IDX_NOT_FOUND)
            kv_ops->get_kv(node[i], idx[i], k, nullptr);

        if (i > 0) {
            // in case of index node
            // when KEY is smaller than smallest key in index node
            if (idx[i] == 0 && kv_ops->cmp(key, k, aux) < 0) {
                // change node's smallest key
                minkey_replace[i] = 1;
            }

            // when child node is moved to new block
            if (moved[i-1]) {
                // replace the bid (value)
                _bid = _endian_encode(bid[i-1]);
                kv_ops->set_kv(node[i], idx[i], k, kv_ops->bid2value(&_bid));
                modified[i] = 1;
            }
        }

        if (ins[i] || minkey_replace[i]) {
            // there is a key-value pair to be inserted into this (level of)
            // node check whether btree node space is enough to add new
            // key-value pair or not, OR action is not insertion but update
            // (key_ins exists in current node)
            _is_update = 0;
            size_t nodesize;
            void* new_minkey = (minkey_replace[i]) ? (key) : (nullptr);

            if (i == 0) {
                _is_update = (idx[i] != BTREE_IDX_NOT_FOUND &&
                              !kv_ops->cmp(kv_ins_list[i][0].key(), k, aux));
            }

        check_node:;
            int _size_check = bnode_size_check(
                    bid[i], node[i], new_minkey, kv_ins_list[i], &nodesize);

            if (_size_check || _is_update ) {
                //2 enough space
                if (ins[i]) {
                    // insert key/value pair(s)
                    // insert all kv pairs on list
                    for (const auto& kv_item : kv_ins_list[i]) {
                        idx_ins[i] = add_entry(
                                node[i], kv_item.key(), kv_item.value());
                    }
                }
                if (minkey_replace[i]) {
                    // replace the minimum key in the node to KEY
                    kv_ops->get_kv(node[i], idx[i], k, v);
                    kv_ops->set_kv(node[i], idx[i], key, v);
                }
                modified[i] = 1;

            }else{
                //2 not enough
                // first check if the node can be enlarged
                if (blk_ops->blk_enlarge_node && is_subblock(bid[i])) {
                    bid_t new_bid;
                    addr = blk_ops->blk_enlarge_node(
                            blk_handle, bid[i], nodesize, &new_bid);
                    if (addr) {
                        // the node can be enlarged .. fetch the enlarged node
                        moved[i] = 1;
                        bid[i] = new_bid;
                        node[i] = _fetch_bnode(addr, i + 1);
                        if (i + 1 == height) {
                            // if moved node is root node
                            root_bid = bid[i];
                        }
                        // start over
                        goto check_node;
                    }
                }

                //otherwise, split the node
                nsplitnode = get_nsplitnode(BLK_NOT_FOUND, node[i], nodesize);
                // force the node split when the node size of new layout is
                // larger than the current node size
                if (nsplitnode == 1) nsplitnode = 2;

                height_growup = split_node(key,
                                           node,
                                           bid,
                                           idx,
                                           i,
                                           kv_ins_list,
                                           nsplitnode,
                                           k,
                                           v,
                                           modified,
                                           minkey_replace,
                                           ins);
            } // split
        } // insert

        if (height_growup) break;

        if (modified[i]) {
            //2 when the node is modified
            if (!blk_ops->blk_is_writable(blk_handle, bid[i])) {
                // not writable .. already flushed block -> cannot overwrite,
                // we have to move to new block
                height_growup = move_modified_node(key,
                                                   node,
                                                   bid,
                                                   idx,
                                                   i,
                                                   k,
                                                   v,
                                                   modified,
                                                   minkey_replace,
                                                   ins,
                                                   moved);

                if (height_growup) break;
            } else {
                // writable .. just set dirty to write back into storage
                blk_ops->blk_set_dirty(blk_handle, bid[i]);
            } // is writable
        } // is modified
    } // for loop

    // release temporary resources
    if (blk_ops->blk_operation_end) {
        blk_ops->blk_operation_end(blk_handle);
    }
    if (kv_ops->free_kv_var)
        kv_ops->free_kv_var(this, k, v);

    if (kv_ops->free_kv_var) {
        for (auto& level_items : kv_ins_list) {
            for (auto& kv_item : level_items) {
                kv_ops->free_kv_var(this, kv_item.key(), kv_item.value());
            }
        }
    }

    if (_is_update) {
        return BTreeResult::BTREE_RESULT_UPDATE;
    }
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTree::remove(void* key) {
    void *addr;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    BTreeKVBuffer kk_storage{};
    uint8_t* kk = kk_storage.data();
    BTreeKVBuffer vv_storage{};
    uint8_t* vv = vv_storage.data();
    // index# and block ID for each level
    BTreeLevelBuffer<idx_t> idx_storage(height);
    idx_t* idx = idx_storage.data();
    BTreeLevelBuffer<bid_t> bid_storage(height);
    bid_t* bid = bid_storage.data();
    bid_t _bid;
    // flags
    BTreeLevelBuffer<int8_t> modified_storage(height);
    int8_t* modified = modified_storage.data();
    BTreeLevelBuffer<int8_t> moved_storage(height);
    int8_t* moved = moved_storage.data();
    BTreeLevelBuffer<int8_t> rmv_storage(height);
    int8_t* rmv = rmv_storage.data();
    // index# of removed key
    BTreeLevelBuffer<idx_t> idx_rmv_storage(height);
    idx_t* idx_rmv = idx_rmv_storage.data();
    BTreeLevelBuffer<BNode*> node_storage(height);
    BNode** node = node_storage.data();
    int i;

    // initialize flags
    for (i = 0; i < height; ++i) {
        moved[i] = modified[i] = rmv[i] = 0;
    }
    if (kv_ops->init_kv_var) {
        kv_ops->init_kv_var(this, k, v);
        kv_ops->init_kv_var(this, kk, vv);
    }

    rmv[0] = 1;

    // set root
    bid[height - 1] = root_bid;

    // find path from root to leaf
    for (i = height - 1; i >= 0; --i) {
        // read block using bid
        addr = blk_ops->blk_read(blk_handle, bid[i]);
        // fetch node structure from block
        node[i] = _fetch_bnode(addr, i + 1);

        // lookup key in current node
        idx[i] = find_entry(node[i], key);

        if (idx[i] == BTREE_IDX_NOT_FOUND) {
            // not found
            if (blk_ops->blk_operation_end)
                blk_ops->blk_operation_end(blk_handle);
            if (kv_ops->free_kv_var) {
                kv_ops->free_kv_var(this, k, v);
                kv_ops->free_kv_var(this, kk, vv);
            }
            return BTreeResult::BTREE_RESULT_FAIL;
        }

        kv_ops->get_kv(node[i], idx[i], k, v);

        if (i>0) {
            // index (non-leaf) node
            // get bid of child node from value
            bid[i - 1] = kv_ops->value2bid(v);
            bid[i-1] = _endian_decode(bid[i-1]);
        }else{
            // leaf node
        }
    }

    // cascaded remove from leaf to root
    for (i = 0; i < height; ++i) {
        // in case of index node
        if (i > 0) {
            kv_ops->get_kv(node[i], idx[i], k, v);

            // when child node's smallest key is changed due to remove
              if (node[i-1]->nentry > 0) {
                  kv_ops->get_kv(node[i - 1], 0, kk, vv);
                  if (kv_ops->cmp(kk, k, aux)) {
                      // change current node's corresponding key
                      kv_ops->set_kv(node[i], idx[i], kk, v);
                      // memcpy(k, kk, btree->ksize);
                      kv_ops->set_key(this, k, kk);
                      modified[i] = 1;
                  }
            }

            // when child node is moved to new block
            if (moved[i-1]) {
                // replace the bid (value)
                _bid = _endian_encode(bid[i-1]);
                kv_ops->set_kv(node[i], idx[i], k, kv_ops->bid2value(&_bid));
                modified[i] = 1;
            }
        }

        if (rmv[i]) {
            // there is a key-value pair to be removed
            kv_ops->get_kv(node[i], idx[i], k, v);
            idx_rmv[i] = remove_entry(node[i], k);
            modified[i] = 1;

            /*
            remove the node when
            1. non-root node has no kv-pair or
            2. root node has less or equal than one kv-pair
            */
            if (((node[i]->nentry < 1 && i + 1 < height) ||
                 (node[i]->nentry <= 1 && i + 1 == height)) &&
                height > 1) {
                // remove the node
                blk_ops->blk_remove(blk_handle, bid[i]);
                if (i + 1 < height) {
                    // if non-root node
                    rmv[i+1] = 1;
                } else {
                    // if root node, shrink the height

                    // allocate new block for new root node
                    std::vector<uint8_t> buf_storage(blksize);
                    uint32_t nodesize = 0, new_rootsize = 0;
                    bid_t child_bid, new_root_bid;
                    BNode *new_root, *child;

                    // read the child node
                    kv_ops->get_kv(node[i], 0, k, v);
                    child_bid = kv_ops->value2bid(v);
                    child_bid = _endian_decode(child_bid);
                    addr = blk_ops->blk_read(blk_handle, child_bid);
                    child = _fetch_bnode(addr, height);

                    nodesize = blk_ops->blk_get_size(blk_handle, child_bid);
                    nodesize -= BLK_MARKER_SIZE;

                    // estimate the new root node size including metadata
                    metasize_t meta_size = read_meta(buf_storage);

                    if (meta_size) {
                        new_rootsize +=
                                _metasize_align(meta_size) + sizeof(metasize_t);
                    }
                    new_rootsize += kv_ops->get_data_size(
                            child, nullptr, nullptr, nullptr, 0);
                    new_rootsize += sizeof(BNode);

                    if (new_rootsize < nodesize) {
                        // new root node has enough space for metadata .. shrink height
                        height--;

                        // allocate a new node with the given meta
                        addr = blk_ops->blk_alloc(blk_handle, &new_root_bid);
                        init_node(new_root_bid,
                                  addr,
                                  root_flag,
                                  height,
                                  {buf_storage.data(), meta_size});
                        new_root = _fetch_bnode(addr, height);

                        // copy all entries
                        kv_ops->copy_kv(new_root, child, 0, 0, child->nentry);
                        new_root->nentry = child->nentry;
                        // invalidate chlid node
                        blk_ops->blk_remove(blk_handle, child_bid);

                        root_bid = new_root_bid;

                        // as the old node is invalidated,
                        // we don't need to move it.
                        modified[i] = 0;
                    }
                }
            }
        }

        if (modified[i]) {
            // when node is modified
            if (!blk_ops->blk_is_writable(blk_handle, bid[i])) {
                // already flushed block -> cannot overwrite, so
                // we have to move to new block
                // get new bid[i]
                addr = blk_ops->blk_move(blk_handle, bid[i], &bid[i]);
                node[i] = _fetch_bnode(addr, i + 1);
                moved[i] = 1;

                if (i + 1 == height)
                    // if moved node is root node
                    root_bid = bid[i];

            } else {
                blk_ops->blk_set_dirty(blk_handle, bid[i]);
            }
        }
    }

    if (blk_ops->blk_operation_end) {
        blk_ops->blk_operation_end(blk_handle);
    }
    if (kv_ops->free_kv_var) {
        kv_ops->free_kv_var(this, k, v);
        kv_ops->free_kv_var(this, kk, vv);
    }
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

// LCOV_EXCL_START
BTreeResult BTree::operation_end() {
    if (blk_ops->blk_operation_end) {
        blk_ops->blk_operation_end(blk_handle);
    }
    return BTreeResult::BTREE_RESULT_SUCCESS;
}
// LCOV_EXCL_STOP

BTreeResult BTreeIterator::init(BTree* btree_arg, void* initial_key) {
    int i;

    btree = *btree_arg;
    curkey = (btree_arg->ksize <= inline_key_bytes)
                     ? curkey_inline.data()
                     : mempool_alloc(btree_arg->ksize);
    if (btree_arg->kv_ops->init_kv_var) {
        btree_arg->kv_ops->init_kv_var(btree_arg, curkey, nullptr);
    }
    if (initial_key) {
        // set initial key if exists
        //memcpy(it->curkey, initial_key, btree->ksize);
        btree_arg->kv_ops->set_key(btree_arg, curkey, initial_key);
    }else{
        // NULL initial key .. set minimum key (start from leftmost key)
        // replaced by kv_ops->init_kv_var
        //memset(it->curkey, 0, btree->ksize);
    }
    if (btree_arg->height <= static_cast<int>(inline_levels)) {
        bid = bid_inline.data();
        idx = idx_inline.data();
        node = node_inline.data();
        addr = addr_inline.data();
    } else {
        bid = (bid_t*)mempool_alloc(sizeof(bid_t) * btree_arg->height);
        idx = (idx_t*)mempool_alloc(sizeof(idx_t) * btree_arg->height);
        node = (BNode**)mempool_alloc(sizeof(BNode*) * btree_arg->height);
        addr = (void**)mempool_alloc(sizeof(void*) * btree_arg->height);
    }

    for (i = 0; i < btree_arg->height; ++i) {
        bid[i] = BTREE_BLK_NOT_FOUND;
        idx[i] = BTREE_IDX_NOT_FOUND;
        node[i] = nullptr;
        addr[i] = nullptr;
    }
    bid[btree_arg->height - 1] = btree_arg->root_bid;
    flags = 0;

    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTreeIterator::reset() {
    int i;
    if (btree.kv_ops->free_kv_var) {
        btree.kv_ops->free_kv_var(&btree, curkey, nullptr);
    }
    if (curkey != curkey_inline.data()) {
        mempool_free(curkey);
    }
    for (i = 0; i < btree.height; ++i) {
        if (node[i]) {
            mempool_free(addr[i]);
        }
    }
    if (bid != bid_inline.data()) {
        mempool_free(bid);
        mempool_free(idx);
        mempool_free(node);
        mempool_free(addr);
    }
    curkey = nullptr;
    bid = nullptr;
    idx = nullptr;
    node = nullptr;
    addr = nullptr;
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTreeIterator::prev_impl(void* key_buf,
                                     void* value_buf,
                                     int depth) {
    BTree* btree_arg;
    btree_arg = &btree;
    int i;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    void* addr_arg;
    BNode* node_arg;
    BTreeResult r;

    if (btree.kv_ops->init_kv_var) {
        btree.kv_ops->init_kv_var(&btree, k, v);
    }

    if (node[depth] == nullptr) {
        size_t blksize;
        addr_arg =
                btree_arg->blk_ops->blk_read(btree_arg->blk_handle, bid[depth]);
        addr[depth] = mempool_alloc(btree_arg->blksize);
        blksize = btree_arg->blk_ops->blk_get_size(btree_arg->blk_handle,
                                                   bid[depth]);
        memcpy(addr[depth], addr_arg, blksize);
        node[depth] = _fetch_bnode(addr[depth], depth + 1);
    }
    node_arg = _fetch_bnode(addr[depth], depth + 1);
    //assert(node->level == depth+1);

    if (node_arg->nentry <= 0) {
        if (btree.kv_ops->free_kv_var) {
            btree.kv_ops->free_kv_var(&btree, k, v);
        }
        if (node[depth] != nullptr)
            mempool_free(addr[depth]);
        node[depth] = nullptr;
        addr[depth] = nullptr;
        return BTreeResult::BTREE_RESULT_FAIL;
    }

    if (idx[depth] == BTREE_IDX_NOT_FOUND) {
        // curkey: lastly returned key
        idx[depth] = btree_arg->find_entry(node_arg, curkey);
        if (idx[depth] == BTREE_IDX_NOT_FOUND) {
            idx[depth] = 0;
            // it->idx[depth] = node->nentry - 1;
        }
        btree_arg->kv_ops->get_kv(node_arg, idx[depth], key_buf, value_buf);
        if (btree_arg->kv_ops->cmp(curkey, key_buf, btree_arg->aux) < 0 &&
            depth == 0) {
            // in leaf node, prev key must be smaller than current key
            idx[depth] = idx[depth] ? idx[depth] - 1 : BTREE_IDX_NOT_FOUND;
        } // else return the value at idx[depth] at this turn
    }

    if (BTREE_ITR_IS_FWD(this) && depth == 0) {
        if (idx[depth] >= 2) {
            idx[depth] -= 2;
        } else {
            // out-of-bounds
            idx[depth] = node_arg->nentry; // ending condition
            // we have to reset flag because _btree_prev will recursively
            // visit the left leaf node.
            BTREE_ITR_SET_NONE(this);
        }
    }

    if (idx[depth] >= node_arg->nentry) { // reused nentry for ending iteration
        // out of bound .. go up to parent node
        idx[depth] = BTREE_IDX_NOT_FOUND; // reset for btree_next
        if (node[depth] != nullptr)
            mempool_free(addr[depth]);
        node[depth] = nullptr;
        addr[depth] = nullptr;

        if (btree.kv_ops->free_kv_var) {
            btree.kv_ops->free_kv_var(&btree, k, v);
        }
        return BTreeResult::BTREE_RESULT_FAIL;
    }

    if (depth > 0) {
        // index node
        if (node[depth - 1] == nullptr) {
            btree_arg->kv_ops->get_kv(node_arg, idx[depth], k, v);
            bid[depth - 1] = btree_arg->kv_ops->value2bid(v);
            bid[depth - 1] = _endian_decode(bid[depth - 1]);
        }
        r = prev_impl(key_buf, value_buf, depth - 1);

        if (r == BTreeResult::BTREE_RESULT_FAIL) {
            // move index to left
            idx[depth] = idx[depth] ? idx[depth] - 1
                                    : node_arg->nentry; // ending condition

            if (idx[depth] >= node_arg->nentry) {
                // out of bound .. go up to parent node
                idx[depth] = BTREE_IDX_NOT_FOUND;
                if (node[depth] != nullptr)
                    mempool_free(addr[depth]);
                node[depth] = nullptr;
                addr[depth] = nullptr;

                if (btree.kv_ops->free_kv_var) {
                    btree.kv_ops->free_kv_var(&btree, k, v);
                }
                return BTreeResult::BTREE_RESULT_FAIL;
            }
            btree_arg->kv_ops->get_kv(node_arg, idx[depth], k, v);
            bid[depth - 1] = btree_arg->kv_ops->value2bid(v);
            bid[depth - 1] = _endian_decode(bid[depth - 1]);
            // reset child index
            for (i = depth - 1; i >= 0; --i) {
                idx[i] = BTREE_IDX_NOT_FOUND;
                if (node[i] != nullptr)
                    mempool_free(addr[i]);
                node[i] = nullptr;
                addr[i] = nullptr;
            }
            // retry
            r = prev_impl(key_buf, value_buf, depth - 1);
        }
        if (btree.kv_ops->free_kv_var) {
            btree.kv_ops->free_kv_var(&btree, k, v);
        }
        return r;
    }
    // leaf node
    btree_arg->kv_ops->get_kv(node_arg, idx[depth], key_buf, value_buf);
    // memcpy(it->curkey, key_buf, btree->ksize);
    btree_arg->kv_ops->set_key(btree_arg, curkey, key_buf);
    idx[depth] = idx[depth] ? idx[depth] - 1
                            : node_arg->nentry; // condition for ending
    if (btree.kv_ops->free_kv_var) {
        btree.kv_ops->free_kv_var(&btree, k, v);
    }
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTreeIterator::prev(void* key_buf, void* value_buf) {
    BTreeResult br = prev_impl(key_buf, value_buf, btree.height - 1);
    if (br == BTreeResult::BTREE_RESULT_SUCCESS) {
        BTREE_ITR_SET_REV(this);
    } else {
        BTREE_ITR_SET_NONE(this);
    }
    return br;
}

BTreeResult BTreeIterator::next_impl(void* key_buf,
                                     void* value_buf,
                                     int depth) {
    BTree* btree_arg;
    btree_arg = &btree;
    int i;
    BTreeKVBuffer k_storage{};
    uint8_t* k = k_storage.data();
    BTreeKVBuffer v_storage{};
    uint8_t* v = v_storage.data();
    void* addr_arg;
    BNode* node_arg;
    BTreeResult r;

    if (btree.kv_ops->init_kv_var) {
        btree.kv_ops->init_kv_var(&btree, k, v);
    }

    if (node[depth] == nullptr) {
        size_t blksize;
        addr_arg =
                btree_arg->blk_ops->blk_read(btree_arg->blk_handle, bid[depth]);
        addr[depth] = mempool_alloc(btree_arg->blksize);
        blksize = btree_arg->blk_ops->blk_get_size(btree_arg->blk_handle,
                                                   bid[depth]);
        memcpy(addr[depth], addr_arg, blksize);
        node[depth] = _fetch_bnode(addr[depth], depth + 1);
    }
    node_arg = _fetch_bnode(addr[depth], depth + 1);
    //assert(node->level == depth+1);

    if (node_arg->nentry <= 0) {
        if (btree.kv_ops->free_kv_var)
            btree.kv_ops->free_kv_var(&btree, k, v);
        if (node[depth] != nullptr)
            mempool_free(addr[depth]);
        node[depth] = nullptr;
        addr[depth] = nullptr;
        return BTreeResult::BTREE_RESULT_FAIL;
    }

    if (idx[depth] == BTREE_IDX_NOT_FOUND) {
        // curkey: lastly returned key
        idx[depth] = btree_arg->find_entry(node_arg, curkey);
        if (idx[depth] == BTREE_IDX_NOT_FOUND) {
            idx[depth] = 0;
        }
        btree_arg->kv_ops->get_kv(node_arg, idx[depth], key_buf, value_buf);
        if (btree_arg->kv_ops->cmp(curkey, key_buf, btree_arg->aux) > 0 &&
            depth == 0) {
            // in leaf node, next key must be larger than previous key
            // (i.e. it->curkey)
            idx[depth]++;
        }
    }

    if (BTREE_ITR_IS_REV(this) && depth == 0) {
        if (idx[depth] >= node_arg->nentry) {
            // 'idx' becomes out-of-bounds by previous btree_prev() call.
            // this means that the last returned entry was the smallest entry.
            // set idx to the second smallest entry.
            idx[depth] = 1;
        } else {
            idx[depth] += 2;
        }
    }

    if (idx[depth] >= node_arg->nentry) {
        // out of bound .. go up to parent node
        idx[depth] = BTREE_IDX_NOT_FOUND; // reset for btree_prev
        if (node[depth] != nullptr)
            mempool_free(addr[depth]);
        node[depth] = nullptr;
        addr[depth] = nullptr;

        if (btree.kv_ops->free_kv_var) {
            btree.kv_ops->free_kv_var(&btree, k, v);
        }
        return BTreeResult::BTREE_RESULT_FAIL;
    }

    if (depth > 0) {
        // index node
        if (node[depth - 1] == nullptr) {
            btree_arg->kv_ops->get_kv(node_arg, idx[depth], k, v);
            bid[depth - 1] = btree_arg->kv_ops->value2bid(v);
            bid[depth - 1] = _endian_decode(bid[depth - 1]);
        }
        r = next_impl(key_buf, value_buf, depth - 1);

        if (r == BTreeResult::BTREE_RESULT_FAIL) {
            // move index to right
            idx[depth]++;

            if (idx[depth] >= node_arg->nentry) {
                // out of bound .. go up to parent node
                idx[depth] = BTREE_IDX_NOT_FOUND;
                if (node[depth] != nullptr)
                    mempool_free(addr[depth]);
                node[depth] = nullptr;
                addr[depth] = nullptr;

                if (btree.kv_ops->free_kv_var) {
                    btree.kv_ops->free_kv_var(&btree, k, v);
                }
                return BTreeResult::BTREE_RESULT_FAIL;
            }
            btree_arg->kv_ops->get_kv(node_arg, idx[depth], k, v);
            bid[depth - 1] = btree_arg->kv_ops->value2bid(v);
            bid[depth - 1] = _endian_decode(bid[depth - 1]);
            // reset child index
            for (i = depth - 1; i >= 0; --i) {
                idx[i] = 0;
                if (node[i] != nullptr)
                    mempool_free(addr[i]);
                node[i] = nullptr;
                addr[i] = nullptr;
            }
            // retry
            r = next_impl(key_buf, value_buf, depth - 1);
        }
        if (btree.kv_ops->free_kv_var) {
            btree.kv_ops->free_kv_var(&btree, k, v);
        }
        return r;
    }
    // leaf node
    btree_arg->kv_ops->get_kv(node_arg, idx[depth], key_buf, value_buf);
    // memcpy(it->curkey, key_buf, btree->ksize);
    btree_arg->kv_ops->set_key(btree_arg, curkey, key_buf);
    idx[depth]++;
    if (btree.kv_ops->free_kv_var) {
        btree.kv_ops->free_kv_var(&btree, k, v);
    }
    return BTreeResult::BTREE_RESULT_SUCCESS;
}

BTreeResult BTreeIterator::next(void* key_buf, void* value_buf) {
    BTreeResult br = next_impl(key_buf, value_buf, btree.height - 1);
    if (br == BTreeResult::BTREE_RESULT_SUCCESS) {
        BTREE_ITR_SET_FWD(this);
    } else {
        BTREE_ITR_SET_NONE(this);
    }
    return br;
}
