/*
 * Generic B+Tree
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#pragma once

#include "common.h"
#include "libforestdb/fdb_types.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#define _get_kvsize(kvsize, ksize, vsize) \
    (ksize) = ((kvsize) & 0xff00) >> 8;    \
    (vsize) = ((kvsize) & 0x00ff)
#define __ksize(kvsize) (((kvsize) & 0xff00) >> 8)
#define __vsize(kvsize) (((kvsize) & 0x00ff))

#define BTREE_BLK_NOT_FOUND BLK_NOT_FOUND

enum class BTreeResult : uint8_t {
    BTREE_RESULT_SUCCESS,
    BTREE_RESULT_UPDATE,
    BTREE_RESULT_FAIL
};

typedef uint16_t idx_t;
#define BTREE_IDX_NOT_FOUND 0xffff

typedef uint16_t bnode_flag_t;

struct BNode {
    uint16_t kvsize;
    bnode_flag_t flag;
    uint16_t level;
    idx_t nentry;
    // BTREE_CRC_OFFSET in option.h must be modified if this offset is changed.
    union {
        // array of key value pair ([k1][v1][k2][v2]...)
        void *data;
        // The size of this union should be 8 bytes
        // even though sizeof(void*) is 4 bytes
        // BTREE_CRC_FIELD_LEN in option.h must be modified if the size of this
        // union is changed.
        uint64_t dummy;
    };
};
#define BNODE_MASK_ROOT 0x1
#define BNODE_MASK_METADATA 0x2
#define BNODE_MASK_SEQTREE 0x4

typedef uint16_t metasize_t;

struct BTreeBlkHandle;
struct BTreeCmpArgs;
struct BTreeKVOps;

typedef void* voidref;
typedef BNode* bnoderef;

struct BTreeBlkOps {
    voidref (*blk_alloc)(BTreeBlkHandle* handle, bid_t* bid);
    voidref (*blk_alloc_sub)(BTreeBlkHandle* handle, bid_t* bid);
    voidref (*blk_enlarge_node)(BTreeBlkHandle* handle,
                                bid_t old_bid,
                                size_t req_size,
                                bid_t* new_bid);
    voidref (*blk_read)(BTreeBlkHandle* handle, bid_t bid);
    voidref (*blk_move)(BTreeBlkHandle* handle, bid_t bid, bid_t* new_bid);
    void (*blk_remove)(BTreeBlkHandle* handle, bid_t bid);
    int (*blk_is_writable)(BTreeBlkHandle* handle, bid_t bid);
    size_t (*blk_get_size)(BTreeBlkHandle* handle, bid_t bid);
    void (*blk_set_dirty)(BTreeBlkHandle* handle, bid_t bid);
    void (*blk_operation_end)(BTreeBlkHandle* handle); // optional
};

class BTree;

/**
 * Upper bound of the key and value size of a b-tree, and of the chunk and
 * value size of a trie (they are all stored in 8 bits), for the scratch
 * buffers of a key or a value on the stack.
 */
constexpr size_t BTREE_MAX_KV_SIZE = 256;

/** A scratch buffer for a b-tree key or value (or a trie chunk). */
using BTreeKVBuffer = std::array<uint8_t, BTREE_MAX_KV_SIZE>;
struct KVInsItem;
typedef void btree_print_func(BTree* btree, void* key, void* value);

class BTree {
public:
    BTreeResult init_from_bid(BTreeBlkHandle* blk_handle_arg,
                              BTreeBlkOps* blk_ops_arg,
                              BTreeKVOps* kv_ops_arg,
                              uint32_t nodesize,
                              bid_t root_bid_arg);
    /**
     * Re-initialize the tree from an existing root node, keeping the block
     * handle, block operations, KV operations and node size this tree was
     * initialized with.
     *
     * @param root_bid_arg The block ID of the root node to load.
     * @return The result of init_from_bid().
     */
    BTreeResult reinit_from_bid(bid_t root_bid_arg) {
        return init_from_bid(
                blk_handle, blk_ops, kv_ops, blksize, root_bid_arg);
    }
    BTreeResult init(BTreeBlkHandle* blk_handle_arg,
                     BTreeBlkOps* blk_ops_arg,
                     BTreeKVOps* kv_ops_arg,
                     uint32_t nodesize,
                     uint8_t ksize_arg,
                     uint8_t vsize_arg,
                     bnode_flag_t flag,
                     std::span<const uint8_t> meta = {});

    metasize_t read_meta(std::span<uint8_t> buf);
    void update_meta(std::span<const uint8_t> meta);
    void print_node(btree_print_func func);
    BTreeResult get_key_range(idx_t num,
                              idx_t den,
                              void* key_begin,
                              void* key_end);
    BTreeResult find(void* key, void* value_buf);
    BTreeResult insert(void* key, void* value);
    BTreeResult remove(void* key);
    BTreeResult operation_end();

    /** Return the key size (in bytes) of the entries in the tree. */
    uint8_t get_ksize() const {
        return ksize;
    }
    /** Set the key size (in bytes) of the entries in the tree. */
    void set_ksize(uint8_t size) {
        ksize = size;
    }
    /** Return the value size (in bytes) of the entries in the tree. */
    uint8_t get_vsize() const {
        return vsize;
    }
    /** Set the value size (in bytes) of the entries in the tree. */
    void set_vsize(uint8_t size) {
        vsize = size;
    }
    /** Return the height of the tree (1 for a tree with only a root). */
    uint16_t get_height() const {
        return height;
    }
    /** Return the size of a tree node (in bytes). */
    uint32_t get_blksize() const {
        return blksize;
    }
    /** Return the block ID of the root node. */
    bid_t get_root_bid() const {
        return root_bid;
    }
    /** Set the block ID of the root node. */
    void set_root_bid(bid_t bid) {
        root_bid = bid;
    }
    /** Return the block handle used to read and write the nodes. */
    BTreeBlkHandle* get_blk_handle() const {
        return blk_handle;
    }
    /** Return the block operations used to read and write the nodes. */
    BTreeBlkOps* get_blk_ops() const {
        return blk_ops;
    }
    /** Return the operations used to handle the keys and values. */
    BTreeKVOps* get_kv_ops() const {
        return kv_ops;
    }
    /** Set the operations used to handle the keys and values. */
    void set_kv_ops(BTreeKVOps* ops) {
        kv_ops = ops;
    }
    /** Return the argument passed to the key comparison function. */
    BTreeCmpArgs* get_aux() const {
        return aux;
    }
    /** Set the argument passed to the key comparison function. */
    void set_aux(BTreeCmpArgs* aux_arg) {
        aux = aux_arg;
    }

private:
    uint8_t ksize = 0;
    uint8_t vsize = 0;
    uint16_t height = 0;
    uint32_t blksize = 0;
    bid_t root_bid = BLK_NOT_FOUND;
    BTreeBlkHandle* blk_handle = nullptr;
    BTreeBlkOps* blk_ops = nullptr;
    BTreeKVOps* kv_ops = nullptr;
    bnode_flag_t root_flag = 0;
    BTreeCmpArgs* aux = nullptr;
    int bnode_size(BNode* node,
                   void* new_minkey,
                   void* key_arr,
                   void* value_arr,
                   size_t len);
    KVInsItem kv_ins_item_create(void* key, void* value);
    int bnode_size_check(bid_t bid,
                         BNode* node,
                         void* new_minkey,
                         const std::vector<KVInsItem>& kv_ins_list,
                         size_t* size_out);
    BNode* init_node(bid_t bid,
                     void* addr,
                     bnode_flag_t flag,
                     uint16_t level,
                     std::span<const uint8_t> meta);
    size_t get_nsplitnode(bid_t bid, BNode* node, size_t size);
    idx_t find_entry(BNode* node, void* key);
    idx_t add_entry(BNode* node, void* key, void* value);
    idx_t remove_entry(BNode* node, void* key);
    void print_node_impl(int depth, bid_t bid, btree_print_func func);
    int split_node(void* key,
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
                   int8_t* ins);
    int move_modified_node(void* key,
                           BNode** node,
                           bid_t* bid,
                           idx_t* idx,
                           int i,
                           void* k,
                           void* v,
                           int8_t* modified,
                           int8_t* minkey_replace,
                           int8_t* ins,
                           int8_t* moved);

    friend struct BTreeIterator;
};

typedef int btree_cmp_func(void* key1, void* key2, BTreeCmpArgs* aux);

/**
 * The argument (aux) passed to the key comparison functions of the
 * B+trees in the HB+trie.
 */
struct BTreeCmpArgs {
    /**
     * The custom compare function of the KV store being searched (only used
     * by _fdb_custom_cmp_wrap(); nullptr if the KV store has none).
     */
    fdb_custom_cmp_variable custom_cmp;
    /** The chunk size of the HB+trie. */
    uint8_t chunksize;
};

struct BTreeKVOps {
    void (*get_kv)(BNode* node, idx_t idx, void* key, void* value);
    void (*set_kv)(BNode* node, idx_t idx, void* key, void* value);
    void (*ins_kv)(BNode* node, idx_t idx, void* key, void* value);
    void (*copy_kv)(BNode* node_dst,
                    BNode* node_src,
                    idx_t dst_idx,
                    idx_t src_idx,
                    idx_t len);

    // return node size after inserting list of key/value pairs
    size_t (*get_data_size)(BNode* node,
                            void* new_minkey,
                            void* key_arr,
                            void* value_arr,
                            size_t len);
    // return (actual) key value size
    size_t (*get_kv_size)(BTree* tree, void* key, void* value);

    void (*init_kv_var)(BTree* tree, void* key, void* value);
    void (*free_kv_var)(BTree* tree, void* key, void* value);

    void (*set_key)(BTree* tree, void* dst, void* src);
    void (*set_value)(BTree* tree, void* dst, void* src);

    void (*get_nth_idx)(BNode* node, idx_t num, idx_t den, idx_t* idx);
    //void (*get_nth_splitter)(struct bnode *node, idx_t num, idx_t den, void *key);
    void (*get_nth_splitter)(BNode* prev_node, BNode* node, void* key);

    btree_cmp_func *cmp;
    bid_t (*value2bid)(void *value);
    voidref (*bid2value)(bid_t *bid);
};

struct BTreeIterator {
    /**
     * Initialize the iterator on a copy of the given tree.
     *
     * @param btree_arg the tree to iterate
     * @param initial_key the key to start at, or nullptr for the first key
     */
    BTreeResult init(BTree* btree_arg, void* initial_key);
    /** Release the resources of the iterator. */
    BTreeResult reset();
    BTreeResult next(void* key_buf, void* value_buf);
    BTreeResult prev(void* key_buf, void* value_buf);

    BTree btree;
    void *curkey;
    bid_t *bid;
    idx_t *idx;
    BNode** node;
    void **addr;
    uint8_t flags;
#define BTREE_ITERATOR_NONE 0x00
#define BTREE_ITERATOR_FWD  0x01
#define BTREE_ITERATOR_REV  0x02
#define BTREE_ITERATOR_NONE_MASK  0x03

private:
    static constexpr size_t inline_levels = 8;
    static constexpr size_t inline_key_bytes = 64;

    std::array<uint8_t, inline_key_bytes> curkey_inline{};
    std::array<bid_t, inline_levels> bid_inline{};
    std::array<idx_t, inline_levels> idx_inline{};
    std::array<BNode*, inline_levels> node_inline{};
    std::array<void*, inline_levels> addr_inline{};

    BTreeResult prev_impl(void* key_buf, void* value_buf, int depth);
    BTreeResult next_impl(void* key_buf, void* value_buf, int depth);
};

#define BTREE_ITR_SET_NONE(iterator) \
    ((iterator)->flags &= ~BTREE_ITERATOR_NONE_MASK)
#define BTREE_ITR_IS_REV(iterator) \
    ((iterator)->flags & BTREE_ITERATOR_REV)
#define BTREE_ITR_IS_FWD(iterator) \
    ((iterator)->flags & BTREE_ITERATOR_FWD)
#define BTREE_ITR_SET_REV(iterator) \
    do {\
        BTREE_ITR_SET_NONE(iterator);\
        (iterator)->flags |= BTREE_ITERATOR_REV;\
    }while (0)
#define BTREE_ITR_SET_FWD(iterator) \
    do {\
        BTREE_ITR_SET_NONE(iterator);\
        (iterator)->flags |= BTREE_ITERATOR_FWD;\
    }while (0)

BNode* btree_get_bnode(void* addr);
