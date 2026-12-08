/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Hash Table
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#pragma once

#include <cstdint>

#include "avltree.h"

struct HashElem {
    struct AvlNode avl;
};

struct Hash;

typedef uint32_t hash_hash_func(struct Hash* hash, struct HashElem* e);
typedef int hash_cmp_func(struct HashElem* a, struct HashElem* b);
//typedef int hash_cmp_func(void *a, void *b);
typedef void hash_free_func(struct HashElem* e);
typedef void* hash_check_func(struct HashElem* e, void* ctx);

struct Hash {
    size_t nbuckets;
    struct AvlTree* buckets;

    hash_hash_func *hash_func;
    hash_cmp_func *cmp;
    avl_cmp_func *avl_cmp;
};

void hash_init(struct Hash* hash,
               int nbuckets,
               hash_hash_func* hash_func,
               hash_cmp_func* cmp_func);
void hash_insert(struct Hash* hash, struct HashElem* e);
struct HashElem* hash_find(struct Hash* hash, struct HashElem* e);
void* hash_scan(struct Hash* hash, hash_check_func* check_func, void* ctx);
struct HashElem* hash_remove(struct Hash* hash, struct HashElem* e);
void hash_free(struct Hash* hash);
void hash_free_active(struct Hash* hash, hash_free_func* free_func);
