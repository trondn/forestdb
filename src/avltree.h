/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * AVL Tree
 * (C) 2014  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 * see https://github.com/greensky00/avltree
 */

#pragma once

#include "stddef.h"
#include "stdint.h"

struct AvlNode {
    struct AvlNode *parent, *left, *right;
};

struct AvlTree {
    struct AvlNode* root;
    void *aux;
};

#ifndef _get_entry
#define _get_entry(ELEM, STRUCT, MEMBER)                              \
        ((STRUCT *) ((uint8_t *) (ELEM) - offsetof (STRUCT, MEMBER)))
#endif

#define avl_parent(node) ((struct AvlNode*)((uint64_t)(node)->parent & ~0x3))

#define avl_bf(node) (((int)((uint64_t)(node)->parent & 0x3)) - 1)

// *a < *b : return neg
// *a == *b : return 0
// *a > *b : return pos
typedef int avl_cmp_func(struct AvlNode* a, struct AvlNode* b, void* aux);

void avl_init(struct AvlTree* tree, void* aux);
void avl_set_aux(struct AvlTree* tree, void* aux);
struct AvlNode* avl_insert(struct AvlTree* tree,
                           struct AvlNode* node,
                           avl_cmp_func* func);
struct AvlNode* avl_search(struct AvlTree* tree,
                           struct AvlNode* node,
                           avl_cmp_func* func);
struct AvlNode* avl_search_greater(struct AvlTree* tree,
                                   struct AvlNode* node,
                                   avl_cmp_func* func);
struct AvlNode* avl_search_smaller(struct AvlTree* tree,
                                   struct AvlNode* node,
                                   avl_cmp_func* func);
void avl_remove(struct AvlTree* tree, struct AvlNode* node);
struct AvlNode* avl_first(struct AvlTree* tree);
struct AvlNode* avl_last(struct AvlTree* tree);
struct AvlNode* avl_next(struct AvlNode* node);
struct AvlNode* avl_prev(struct AvlNode* node);
