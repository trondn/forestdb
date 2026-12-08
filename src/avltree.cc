/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * AVL Tree
 * (C) 2014  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 * see https://github.com/greensky00/avltree
 */

#include <algorithm>

#include "avltree.h"

inline int _abs(int n) {
    int mask = n >> ((sizeof(int)*8) -1);
    return (mask + n)^mask;
}

inline void avl_set_parent(AvlNode* node, AvlNode* parent) {
    node->parent =
            (AvlNode*)((uint64_t)parent | ((uint64_t)node->parent & 0x3));
}

#ifdef __AVL_DEBUG
#include <stdio.h>
#include <assert.h>
#include "avltree_debug.h"
#else
#define __AVL_DEBUG_BF_CHECK(bf)
#define __AVL_DEBUG_LL(p, c, pb, cb)
#define __AVL_DEBUG_RR(p, c, pb, cb)
#define __AVL_DEBUG_BAL_BEGIN(node, bf, height_diff)
#define __AVL_DEBUG_BAL_END(node)
#define __AVL_DEBUG_INSERT(node)
#define __AVL_DEBUG_REMOVE(node)
#define __AVL_DEBUG_DISPLAY(tree)
#endif

inline void avl_set_bf(AvlNode* node, int bf) {
    __AVL_DEBUG_BF_CHECK(bf);

    node->parent = (AvlNode*)((uint64_t)avl_parent(node) | (uint64_t)(bf + 1));
}

inline AvlNode* _rotate_LL(AvlNode* parent,
                           int parent_bf,
                           int* child_bf,
                           int* height_delta)
// MUST ensure that parent_bf <= 0
{
    int p_right, c_left, c_right;
    AvlNode* child = parent->left;

    __AVL_DEBUG_LL(parent, child, parent_bf, *child_bf);

    c_left = (child->left)?(1):(0);
    c_right = (child->right)?(1):(0);
    if (*child_bf < 0) {
        // child->left > child->right
        c_left = c_right - (*child_bf);
        p_right = c_left + 1 + parent_bf;
        if (height_delta)
            *height_delta = std::max(c_left, std::max(c_right, p_right) + 1) -
                            (c_left + 1);

    } else {
        // child->left <= child->right
        c_right = c_left + (*child_bf);
        p_right = c_right + 1 + parent_bf;
        if (height_delta)
            *height_delta = std::max(c_left, std::max(c_right, p_right) + 1) -
                            (c_right + 1);
    }
    *child_bf = (std::max(c_right, p_right) + 1) - c_left;
    avl_set_bf(parent, p_right - c_right);

    parent->left = child->right;
    if (child->right)
        avl_set_parent(child->right, parent);
    child->right = parent;
    avl_set_parent(child, avl_parent(parent));
    avl_set_parent(parent, child);

    return child;
}

inline AvlNode* _rotate_RR(AvlNode* parent,
                           int parent_bf,
                           int* child_bf,
                           int* height_delta)
// MUST ensure that parent_bf >= 0
{
    int p_left, c_left, c_right;
    AvlNode* child = parent->right;

    __AVL_DEBUG_RR(parent, child, parent_bf, *child_bf);

    c_left = (child->left)?(1):(0);
    c_right = (child->right)?(1):(0);
    if (*child_bf < 0) {
        // child->left > child->right
        c_left = c_right - (*child_bf);
        p_left = c_left + 1 - parent_bf;
        if (height_delta)
            *height_delta = std::max(c_right, std::max(c_left, p_left) + 1) -
                            (c_left + 1);

    } else {
        // child->left <= child->right
        c_right = c_left + (*child_bf);
        p_left = c_right + 1 - parent_bf;
        if (height_delta)
            *height_delta = std::max(c_right, std::max(c_left, p_left) + 1) -
                            (c_right + 1);
    }
    *child_bf = c_right - (std::max(c_left, p_left) + 1);
    avl_set_bf(parent, c_left - p_left);

    parent->right = child->left;
    if (child->left)
        avl_set_parent(child->left, parent);
    child->left = parent;
    avl_set_parent(child, avl_parent(parent));
    avl_set_parent(parent, child);

    return child;
}

inline AvlNode* _rotate_LR(AvlNode* parent, int parent_bf) {
    int child_bf, height_delta = 0;
    AvlNode* child = parent->left;
    AvlNode* ret;

    if (child->right) {
        child_bf = avl_bf(child->right);
        parent->left = _rotate_RR(child, avl_bf(child), &child_bf, &height_delta);
    } else {
        child_bf = avl_bf(child);
    }

    ret = _rotate_LL(parent, parent_bf - height_delta, &child_bf, nullptr);
    avl_set_bf(ret, child_bf);
    return ret;
}

inline AvlNode* _rotate_RL(AvlNode* parent, int parent_bf) {
    int child_bf, height_delta = 0;
    AvlNode* child = parent->right;
    AvlNode* ret;

    if (child->left) {
        child_bf = avl_bf(child->left);
        parent->right = _rotate_LL(child, avl_bf(child), &child_bf, &height_delta);
    } else {
        child_bf = avl_bf(child);
    }

    ret = _rotate_RR(parent, parent_bf + height_delta, &child_bf, nullptr);
    avl_set_bf(ret, child_bf);
    return ret;
}

#define _get_balance(node) ((node)?(avl_bf(node)):(0))

static AvlNode* _balance_tree(AvlNode* node, int bf) {
    int child_bf;
    int height_diff= _get_balance(node) + bf;

    if (node) {
        __AVL_DEBUG_BAL_BEGIN(node, bf, height_diff);

        if(height_diff < -1 && node->left) {
            // balance left sub tree
            if(_get_balance(node->left) <= 0) {
                child_bf = avl_bf(node->left);
                node = _rotate_LL(node, height_diff, &child_bf, nullptr);
                avl_set_bf(node, child_bf);
            } else {
                node = _rotate_LR(node, height_diff);
            }
        } else if(height_diff > 1 && node->right) {
            // balance right sub tree
            if(_get_balance(node->right) >= 0) {
                child_bf = avl_bf(node->right);
                node = _rotate_RR(node, height_diff, &child_bf, nullptr);
                avl_set_bf(node, child_bf);
            } else {
                node = _rotate_RL(node, height_diff);
            }
        } else {
            avl_set_bf(node, avl_bf(node) + bf);
        }

        __AVL_DEBUG_BAL_END(node);
    }

    return node;
}

AvlNode* avl_first(AvlTree* tree) {
    AvlNode* p = nullptr;
    AvlNode* node = tree->root;

    while(node) {
        p = node;
        node = node->left;
    }
    return p;
}

AvlNode* avl_last(AvlTree* tree) {
    AvlNode* p = nullptr;
    AvlNode* node = tree->root;

    while(node) {
        p = node;
        node = node->right;
    }
    return p;
}

AvlNode* avl_next(AvlNode* node) {
    if (node == nullptr)
        return nullptr;

    AvlNode* p;

    // smallest value of right subtree
    if (node->right) {
        p = node;
        node = node->right;
        while (node) {
            p = node;
            node = node->left;
        }
        return p;
    }

    // node does not have right child
    if (avl_parent(node)) {
        // find first parent that has right child
        p = node;
        node = avl_parent(node);
        while(node) {
            if (node->left == p) {
                return node;
            }
            p = node;
            node = avl_parent(node);
        }
    }
    return nullptr;
}

AvlNode* avl_prev(AvlNode* node) {
    if (node == nullptr)
        return nullptr;

    AvlNode* p;

    // largest value of left subtree
    if (node->left) {
        p = node;
        node = node->left;
        while (node) {
            p = node;
            node = node->right;
        }
        return p;
    }

    // node does not have left child
    if (avl_parent(node)) {
        // find first parent that has left child
        p = node;
        node = avl_parent(node);
        while(node) {
            if (node->right == p) {
                return node;
            }
            p = node;
            node = avl_parent(node);
        }
    }
    return nullptr;
}

AvlNode* avl_search(AvlTree* tree, AvlNode* node, avl_cmp_func* func)
// exact match
{
    AvlNode* p = tree->root;
    int cmp;

    while(p)
    {
        cmp = func(p, node, tree->aux);
        if (cmp > 0) {
            p = p->left;
        }else if (cmp < 0){
            p = p->right;
        }else {
            // search success
            return p;
        }
    }
    // search fail
    return nullptr;
}

AvlNode* avl_search_greater(AvlTree* tree, AvlNode* node, avl_cmp_func* func)
// if an exact match does not exist,
// return smallest node greater than NODE
{
    AvlNode* p = tree->root;
    AvlNode* pp = nullptr;
    int cmp;

    while(p)
    {
        cmp = func(p, node, tree->aux);
        pp = p;

        if (cmp > 0) {
            p = p->left;
        }else if (cmp < 0){
            p = p->right;
        }else {
            // search success
            return p;
        }
    }

    if (!pp) {
        return pp;
    }

    cmp = func(pp, node, tree->aux);
    if (cmp > 0) {
        return pp;
    }
    return avl_next(pp);
}

AvlNode* avl_search_smaller(AvlTree* tree, AvlNode* node, avl_cmp_func* func)
// if an exact match does not exist,
// return greatest node smaller than NODE
{
    AvlNode* p = tree->root;
    AvlNode* pp = nullptr;
    int cmp;

    while(p)
    {
        cmp = func(p, node, tree->aux);
        pp = p;

        if (cmp > 0) {
            p = p->left;
        }else if (cmp < 0){
            p = p->right;
        }else {
            // search success
            return p;
        }
    }

    if (!pp) {
        return pp;
    }

    cmp = func(pp, node, tree->aux);
    if (cmp < 0) {
        return pp;
    }
    return avl_prev(pp);
}

void avl_init(AvlTree* tree, void* aux) {
    tree->root = nullptr;
    tree->aux = aux;
}

void avl_set_aux(AvlTree* tree, void* aux) {
    tree->aux = aux;
}

AvlNode* avl_insert(AvlTree* tree, AvlNode* node, avl_cmp_func* func) {
    __AVL_DEBUG_INSERT(node);

    AvlNode *p = nullptr, *cur;
    int cmp, bf, bf_old;

    cur = tree->root;
    while(cur)
    {
        cmp = func(cur, node, tree->aux);
        p = cur;

        if(cmp > 0) {
            cur = cur->left;
        }else if (cmp < 0){
            cur = cur->right;
        }else {
            // duplicated key -> return
            return cur;
        }
    }

    avl_set_parent(node, p);
    avl_set_bf(node, 0);
    node->left = node->right = nullptr;

    // P is parent node of CUR
    if(p) {
        if(func(p, node, tree->aux) > 0) {
            p->left = node;

        }else {
            p->right = node;
        }

    } else {
        // no parent .. make NODE as root
        tree->root = node;
    }

    // recursive balancing process .. scan from leaf to root
    bf = 0;
    while(node) {
        p = avl_parent(node);

        if (p) {
            // if parent exists
            bf_old = avl_bf(node);

            if (p->right == node) {
                node = _balance_tree(node, bf);
                p->right = node;
            }else {
                node = _balance_tree(node, bf);
                p->left = node;
            }

            // calculate balance facter BF for parent
            if (node->left == nullptr && node->right == nullptr) {
                // leaf node
                if (p->left == node) bf = -1;
                else bf = 1;
            } else {
                // index ndoe
                bf = 0;
                if (_abs(bf_old) < _abs(avl_bf(node))) {
                    // if ABS of balance factor increases
                    // cascade to parent
                    if (p->left == node) bf = -1;
                    else bf = 1;
                }
            }

        } else if(node == tree->root){
            tree->root = _balance_tree(tree->root, bf);
            break;
        }
        if (bf == 0) break;

        node = p;
    }

    __AVL_DEBUG_DISPLAY(tree);

    return node;
}

void avl_remove(AvlTree* tree, AvlNode* node) {
    __AVL_DEBUG_REMOVE(node);

    // not found
    if (node == nullptr)
        return;

    AvlTree right_subtree;
    AvlNode *p = nullptr, *cur, *next = nullptr;
    int bf = 0, bf_old;


    // find smallest node in right sub-tree
    right_subtree.root = node->right;
    next = avl_first(&right_subtree);

    if (next) {
        // 1. NEXT exists
        if (avl_parent(next)) {
            if (avl_parent(next) != node) {
                // NODE is not NEXT's direct parent
                // MUST ensure NEXT should be *left child* of its parent
                // MUST ensure NEXT doesn't have right child
                avl_parent(next)->left = next->right;
                if (next->right)
                    avl_set_parent(next->right, avl_parent(next));
            }
        }
        if (avl_parent(node)) {
            // replace NODE by NEXT
            if (avl_parent(node)->left == node) {
                avl_parent(node)->left = next;
            } else {
                avl_parent(node)->right = next;
            }
        }

        // re-link pointers
        if (node->right != next) {
            next->right = node->right;
            if (node->right) avl_set_parent(node->right, next);
            cur = avl_parent(next);
            bf = 1;
        }else{
            cur = next;
            bf = -1;
        }

        next->left = node->left;
        if (node->left) avl_set_parent(node->left, next);
        avl_set_parent(next, avl_parent(node));

        // inherit NODE's balance factor
        avl_set_bf(next, avl_bf(node));

    } else {
        // 2. NEXT == NULL (only when there's no right sub-tree)
        p = avl_parent(node);
        if (p) {
            if (p->left == node) {
                p->left = node->left;
                bf = 1;
            } else {
                p->right = node->left;
                bf = -1;
            }
        }
        if (node->left)
            avl_set_parent(node->left, p);

        cur = avl_parent(node);
    }

    // reset root
    if (tree->root == node) {
        tree->root = next;
        if (next == nullptr) {
            if (node->left) tree->root = node->left;
        }
    }

    // recursive balancing process .. scan from CUR to root
    while(cur) {
        p = avl_parent(cur);
        if (p) {
            // if parent exists
            bf_old = avl_bf(cur);

            if (p->right == cur) {
                cur = _balance_tree(cur, bf);
                p->right = cur;
            }else {
                cur = _balance_tree(cur, bf);
                p->left = cur;
            }

            // calculate balance facter BF for parent
            if (cur->left == nullptr && cur->right == nullptr) {
                // leaf node
                if (p->left == cur) bf = 1;
                else bf = -1;
            } else {
                // index ndoe
                bf = 0;
                if (_abs(bf_old) > _abs(avl_bf(cur))) {
                    // if ABS of balance factor decreases
                    // cascade to parent
                    if (p->left == cur) bf = 1;
                    else bf = -1;
                }
            }

        } else if(cur == tree->root){
            tree->root = _balance_tree(tree->root, bf);
            break;
        }
        if (bf == 0) break;

        cur = p;
    }

    __AVL_DEBUG_DISPLAY(tree);
}
