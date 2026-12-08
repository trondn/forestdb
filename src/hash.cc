/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Hash Table
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#include <stdio.h>
#include <stdlib.h>
#include "hash.h"

static int _hash_cmp_wrap(AvlNode* a, AvlNode* b, void* aux) {
    return ((Hash*)aux)
            ->cmp(_get_entry(a, HashElem, avl), _get_entry(b, HashElem, avl));
}

void hash_init(Hash* hash,
               int nbuckets,
               hash_hash_func* hash_func,
               hash_cmp_func* cmp_func) {
    size_t i;
    hash->nbuckets = nbuckets;
    hash->buckets = (AvlTree*)malloc(sizeof(AvlTree) * hash->nbuckets);

    for (i=0;i<hash->nbuckets;++i){
        avl_init(hash->buckets + i, (void *)hash);

    }

    hash->hash_func = hash_func;
    hash->cmp = cmp_func;
}

static void _hash_insert(Hash* hash, HashElem* e, int bucket) {
    avl_insert(hash->buckets + bucket, &e->avl, _hash_cmp_wrap);
}

void hash_insert(Hash* hash, HashElem* e) {
    _hash_insert(hash, e, hash->hash_func(hash, e));
}

static HashElem* _hash_find(Hash* ht, HashElem* e, int bucket) {
    HashElem* elem = nullptr;

    AvlNode* node;
    node = avl_search(ht->buckets + bucket, &e->avl, _hash_cmp_wrap);
    if (node) {
        elem = _get_entry(node, HashElem, avl);
        return elem;
    }

    return nullptr;
}

HashElem* hash_find(Hash* ht, HashElem* e) {
    return _hash_find(ht, e, ht->hash_func(ht, e));
}

void* hash_scan(Hash* hash, hash_check_func* check_func, void* ctx) {
    size_t i;
    void* ret = nullptr;

    AvlNode* node;

    HashElem* h;

    for (i=0;i<hash->nbuckets;++i){
        node = avl_first(hash->buckets + i);
        while(node){
            h = _get_entry(node, HashElem, avl);
            node = avl_next(node);
            ret = check_func(h, ctx);
            if (ret) {
                return ret;
            }
        }

    }
    return ret;
}

HashElem* hash_remove(Hash* hash, HashElem* e) {
    int bucket = hash->hash_func(hash, e);
    HashElem* h_elem;

    AvlNode* node;
    node = avl_search(hash->buckets + bucket, &e->avl, _hash_cmp_wrap);
    if (node) {
        avl_remove(hash->buckets + bucket, node);
        h_elem = _get_entry(node, HashElem, avl);
        return h_elem;
    }

    return nullptr;
}

void hash_free(Hash* hash) {
    free(hash->buckets);
}

void hash_free_active(Hash* hash, hash_free_func* free_func) {
    size_t i;

    AvlNode* node;

    HashElem* h;

    for (i=0;i<hash->nbuckets;++i){
        node = avl_first(hash->buckets + i);
        while(node){
            h = _get_entry(node, HashElem, avl);
            node = avl_next(node);
            avl_remove(hash->buckets + i, &h->avl);
            free_func(h);
        }

    }

    hash_free(hash);
}
