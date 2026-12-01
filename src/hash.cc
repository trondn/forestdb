/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Hash Table
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#include <stdio.h>
#include <stdlib.h>
#include "hash.h"
#include "memleak.h"

static int _hash_cmp_wrap(struct avl_node *a, struct avl_node *b, void *aux)
{
    return ((struct hash *)aux)->cmp(
        _get_entry(a, struct hash_elem, avl),
        _get_entry(b, struct hash_elem, avl));
}

void hash_init(struct hash *hash, int nbuckets, hash_hash_func *hash_func, hash_cmp_func *cmp_func)
{
    size_t i;
    hash->nbuckets = nbuckets;
    hash->buckets = (struct avl_tree *)malloc(sizeof(struct avl_tree) * hash->nbuckets);

    for (i=0;i<hash->nbuckets;++i){
        avl_init(hash->buckets + i, (void *)hash);

    }

    hash->hash_func = hash_func;
    hash->cmp = cmp_func;
}

static void _hash_insert(struct hash *hash, struct hash_elem *e,
                         int bucket) {

    avl_insert(hash->buckets + bucket, &e->avl, _hash_cmp_wrap);

}

void hash_insert(struct hash *hash, struct hash_elem *e)
{
    _hash_insert(hash, e, hash->hash_func(hash, e));
}

void hash_insert_by_hash_val(struct hash *hash, struct hash_elem *e,
                             uint32_t hash_val)
{
    int bucket = hash_val % ((uint64_t)hash->nbuckets);
    _hash_insert(hash, e, bucket);
}

static struct hash_elem * _hash_find(struct hash *ht, struct hash_elem *e,
                                     int bucket)
{
    struct hash_elem *elem = NULL;

    struct avl_node *node;
    node = avl_search(ht->buckets + bucket, &e->avl, _hash_cmp_wrap);
    if (node) {
        elem = _get_entry(node, struct hash_elem, avl);
        return elem;
    }

    return NULL;
}

struct hash_elem * hash_find(struct hash *ht, struct hash_elem *e)
{
    return _hash_find(ht, e, ht->hash_func(ht, e));
}

struct hash_elem * hash_find_by_hash_val(struct hash *ht, struct hash_elem *e,
                                         uint32_t hash_val)
{
    int bucket = hash_val % ((uint64_t)ht->nbuckets);
    return _hash_find(ht, e, bucket);
}

void *hash_scan(struct hash *hash, hash_check_func *check_func, void *ctx)
{
    size_t i;
    void *ret = NULL;

    struct avl_node *node;

    struct hash_elem *h;

    for (i=0;i<hash->nbuckets;++i){
        node = avl_first(hash->buckets + i);
        while(node){
            h = _get_entry(node, struct hash_elem, avl);
            node = avl_next(node);
            ret = check_func(h, ctx);
            if (ret) {
                return ret;
            }
        }

    }
    return ret;
}

struct hash_elem * hash_remove(struct hash *hash, struct hash_elem *e)
{
    int bucket = hash->hash_func(hash, e);
    struct hash_elem *h_elem;

    struct avl_node *node;
    node = avl_search(hash->buckets + bucket, &e->avl, _hash_cmp_wrap);
    if (node) {
        avl_remove(hash->buckets + bucket, node);
        h_elem = _get_entry(node, struct hash_elem, avl);
        return h_elem;
    }

    return NULL;
}

void hash_free(struct hash *hash)
{
    free(hash->buckets);
}

void hash_free_active(struct hash *hash, hash_free_func *free_func)
{
    size_t i;

    struct avl_node *node;

    struct hash_elem *h;

    for (i=0;i<hash->nbuckets;++i){
        node = avl_first(hash->buckets + i);
        while(node){
            h = _get_entry(node, struct hash_elem, avl);
            node = avl_next(node);
            avl_remove(hash->buckets + i, &h->avl);
            free_func(h);
        }

    }

    hash_free(hash);
}

