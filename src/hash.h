/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Hash Table
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#pragma once

#include <cstdint>

#include "avltree.h"

struct HashElem {
    AvlNode avl;
};

struct Hash;

typedef uint32_t hash_hash_func(Hash* hash, HashElem* e);
typedef int hash_cmp_func(HashElem* a, HashElem* b);
//typedef int hash_cmp_func(void *a, void *b);
typedef void hash_free_func(HashElem* e);
typedef void* hash_check_func(HashElem* e, void* ctx);

struct Hash {
    size_t nbuckets;
    AvlTree* buckets;

    hash_hash_func *hash_func;
    hash_cmp_func *cmp;
    avl_cmp_func *avl_cmp;
};

void hash_init(Hash* hash,
               int nbuckets,
               hash_hash_func* hash_func,
               hash_cmp_func* cmp_func);
void hash_insert(Hash* hash, HashElem* e);
HashElem* hash_find(Hash* hash, HashElem* e);
void* hash_scan(Hash* hash, hash_check_func* check_func, void* ctx);
HashElem* hash_remove(Hash* hash, HashElem* e);
void hash_free(Hash* hash);
void hash_free_active(Hash* hash, hash_free_func* free_func);
