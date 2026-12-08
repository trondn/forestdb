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
    AvlNode *parent, *left, *right;
};

struct AvlTree {
    AvlNode* root;
    void *aux;
};

#ifndef _get_entry
#define _get_entry(ELEM, STRUCT, MEMBER)                              \
        ((STRUCT *) ((uint8_t *) (ELEM) - offsetof (STRUCT, MEMBER)))
#endif

#define avl_parent(node) ((AvlNode*)((uint64_t)(node)->parent & ~0x3))

#define avl_bf(node) (((int)((uint64_t)(node)->parent & 0x3)) - 1)

// *a < *b : return neg
// *a == *b : return 0
// *a > *b : return pos
typedef int avl_cmp_func(AvlNode* a, AvlNode* b, void* aux);

void avl_init(AvlTree* tree, void* aux);
void avl_set_aux(AvlTree* tree, void* aux);
AvlNode* avl_insert(AvlTree* tree, AvlNode* node, avl_cmp_func* func);
AvlNode* avl_search(AvlTree* tree, AvlNode* node, avl_cmp_func* func);
AvlNode* avl_search_greater(AvlTree* tree, AvlNode* node, avl_cmp_func* func);
AvlNode* avl_search_smaller(AvlTree* tree, AvlNode* node, avl_cmp_func* func);
void avl_remove(AvlTree* tree, AvlNode* node);
AvlNode* avl_first(AvlTree* tree);
AvlNode* avl_last(AvlTree* tree);
AvlNode* avl_next(AvlNode* node);
AvlNode* avl_prev(AvlNode* node);
