/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Generic B+Tree
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#ifndef _JSAHN_BTREE_H
#define _JSAHN_BTREE_H

#include <vector>

#include "common.h"
#include "libforestdb/fdb_types.h"
#include <stdint.h>

#define _get_kvsize(kvsize, ksize, vsize) \
    (ksize) = ((kvsize) & 0xff00) >> 8;    \
    (vsize) = ((kvsize) & 0x00ff)
#define __ksize(kvsize) (((kvsize) & 0xff00) >> 8)
#define __vsize(kvsize) (((kvsize) & 0x00ff))

#define BTREE_BLK_NOT_FOUND BLK_NOT_FOUND

enum class btree_result : uint8_t {
    BTREE_RESULT_SUCCESS,
    BTREE_RESULT_UPDATE,
    BTREE_RESULT_FAIL
};

typedef uint16_t idx_t;
#define BTREE_IDX_NOT_FOUND 0xffff

typedef uint16_t bnode_flag_t;

struct bnode{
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
struct btree_meta{
    metasize_t size;
    void *data;
};

struct btreeblk_handle;

typedef void* voidref;
typedef struct bnode* bnoderef;

struct btree_blk_ops {
    voidref (*blk_alloc)(struct btreeblk_handle* handle, bid_t* bid);
    voidref (*blk_alloc_sub)(struct btreeblk_handle* handle, bid_t* bid);
    voidref (*blk_enlarge_node)(struct btreeblk_handle* handle,
                                bid_t old_bid,
                                size_t req_size,
                                bid_t* new_bid);
    voidref (*blk_read)(struct btreeblk_handle* handle, bid_t bid);
    voidref (*blk_move)(struct btreeblk_handle* handle,
                        bid_t bid,
                        bid_t* new_bid);
    void (*blk_remove)(struct btreeblk_handle* handle, bid_t bid);
    int (*blk_is_writable)(struct btreeblk_handle* handle, bid_t bid);
    size_t (*blk_get_size)(struct btreeblk_handle* handle, bid_t bid);
    void (*blk_set_dirty)(struct btreeblk_handle* handle, bid_t bid);
    void (*blk_operation_end)(struct btreeblk_handle* handle); // optional
};

struct btree;
struct kv_ins_item;
typedef void btree_print_func(struct btree* btree, void* key, void* value);

struct btree {
    btree_result init_from_bid(struct btreeblk_handle* blk_handle_arg,
                               struct btree_blk_ops* blk_ops_arg,
                               struct btree_kv_ops* kv_ops_arg,
                               uint32_t nodesize,
                               bid_t root_bid_arg);
    btree_result init(struct btreeblk_handle* blk_handle_arg,
                      struct btree_blk_ops* blk_ops_arg,
                      struct btree_kv_ops* kv_ops_arg,
                      uint32_t nodesize,
                      uint8_t ksize_arg,
                      uint8_t vsize_arg,
                      bnode_flag_t flag,
                      struct btree_meta* meta);

    metasize_t read_meta(void* buf);
    void update_meta(struct btree_meta* meta);
    void print_node(btree_print_func func);
    btree_result get_key_range(idx_t num,
                               idx_t den,
                               void* key_begin,
                               void* key_end);
    btree_result find(void* key, void* value_buf);
    btree_result insert(void* key, void* value);
    btree_result remove(void* key);
    btree_result operation_end();

    uint8_t ksize;
    uint8_t vsize;
    uint16_t height;
    uint32_t blksize;
    bid_t root_bid;
    struct btreeblk_handle* blk_handle;
    struct btree_blk_ops *blk_ops;
    struct btree_kv_ops *kv_ops;
    bnode_flag_t root_flag;
    void *aux;

private:
    int bnode_size(struct bnode* node,
                   void* new_minkey,
                   void* key_arr,
                   void* value_arr,
                   size_t len);
    kv_ins_item kv_ins_item_create(void* key, void* value);
    int bnode_size_check(bid_t bid,
                         struct bnode* node,
                         void* new_minkey,
                         const std::vector<kv_ins_item>& kv_ins_list,
                         size_t* size_out);
    struct bnode* init_node(bid_t bid,
                            void* addr,
                            bnode_flag_t flag,
                            uint16_t level,
                            struct btree_meta* meta);
    size_t get_nsplitnode(bid_t bid, struct bnode* node, size_t size);
    idx_t find_entry(struct bnode* node, void* key);
    idx_t add_entry(struct bnode* node, void* key, void* value);
    idx_t remove_entry(struct bnode* node, void* key);
    void print_node_impl(int depth, bid_t bid, btree_print_func func);
    int split_node(void* key,
                   struct bnode** node,
                   bid_t* bid,
                   idx_t* idx,
                   int i,
                   std::vector<std::vector<kv_ins_item>>& kv_ins_list,
                   size_t nsplitnode,
                   void* k,
                   void* v,
                   int8_t* modified,
                   int8_t* minkey_replace,
                   int8_t* ins);
    int move_modified_node(void* key,
                           struct bnode** node,
                           bid_t* bid,
                           idx_t* idx,
                           int i,
                           void* k,
                           void* v,
                           int8_t* modified,
                           int8_t* minkey_replace,
                           int8_t* ins,
                           int8_t* moved);

    friend struct btree_iterator;
};

typedef int btree_cmp_func(void *key1, void *key2, void *aux);

/**
 * The argument (aux) passed to the key comparison functions of the
 * B+trees in the HB+trie.
 */
typedef struct {
    /**
     * The custom compare function of the KV store being searched (only used
     * by _fdb_custom_cmp_wrap(); nullptr if the KV store has none).
     */
    fdb_custom_cmp_variable custom_cmp;
    /** The chunk size of the HB+trie. */
    uint8_t chunksize;
} btree_cmp_args;

struct btree_kv_ops {
    void (*get_kv)(struct bnode *node, idx_t idx, void *key, void *value);
    void (*set_kv)(struct bnode *node, idx_t idx, void *key, void *value);
    void (*ins_kv)(struct bnode *node, idx_t idx, void *key, void *value);
    void (*copy_kv)(struct bnode *node_dst, struct bnode *node_src, idx_t dst_idx, idx_t src_idx, idx_t len);

    // return node size after inserting list of key/value pairs
    size_t (*get_data_size)(struct bnode *node, void *new_minkey, void *key_arr, void *value_arr, size_t len);
    // return (actual) key value size
    size_t (*get_kv_size)(struct btree *tree, void *key, void *value);

    void (*init_kv_var)(struct btree *tree, void *key, void *value);
    void (*free_kv_var)(struct btree *tree, void *key, void *value);

    void (*set_key)(struct btree *tree, void *dst, void *src);
    void (*set_value)(struct btree *tree, void *dst, void *src);

    void (*get_nth_idx)(struct bnode *node, idx_t num, idx_t den, idx_t *idx);
    //void (*get_nth_splitter)(struct bnode *node, idx_t num, idx_t den, void *key);
    void (*get_nth_splitter)(struct bnode *prev_node, struct bnode *node, void *key);

    btree_cmp_func *cmp;
    bid_t (*value2bid)(void *value);
    voidref (*bid2value)(bid_t *bid);
};

struct btree_iterator {
    /**
     * Initialize the iterator on a copy of the given tree.
     *
     * @param btree_arg the tree to iterate
     * @param initial_key the key to start at, or nullptr for the first key
     */
    btree_result init(struct btree* btree_arg, void* initial_key);
    /** Release the resources of the iterator. */
    btree_result reset();
    btree_result next(void* key_buf, void* value_buf);
    btree_result prev(void* key_buf, void* value_buf);

    struct btree btree;
    void *curkey;
    bid_t *bid;
    idx_t *idx;
    struct bnode **node;
    void **addr;
    uint8_t flags;
#define BTREE_ITERATOR_NONE 0x00
#define BTREE_ITERATOR_FWD  0x01
#define BTREE_ITERATOR_REV  0x02
#define BTREE_ITERATOR_NONE_MASK  0x03

private:
    btree_result prev_impl(void* key_buf, void* value_buf, int depth);
    btree_result next_impl(void* key_buf, void* value_buf, int depth);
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

struct bnode * btree_get_bnode(void *addr);
#endif
