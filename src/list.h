/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Doubly Linked List
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#pragma once

#include <cstddef>
#include <cstdint>

#include "arch.h"

struct ListElem {
    struct ListElem* prev;
    struct ListElem* next;
};

struct List {
    struct ListElem* head;
    struct ListElem* tail;
};

#ifndef _get_entry
#define _get_entry(ELEM, STRUCT, MEMBER) \
    ((STRUCT *) ((uint8_t *) (ELEM) - offsetof (STRUCT, MEMBER)))
#endif

inline void list_init(struct List* list) {
    list->head = nullptr;
    list->tail = nullptr;
}

void list_push_front(struct List* list, struct ListElem* e);
void list_push_back(struct List* list, struct ListElem* e);
void list_insert_before(struct List* list,
                        struct ListElem* before,
                        struct ListElem* e);

struct ListElem* list_remove(struct List* list, struct ListElem* e);
struct ListElem* list_remove_reverse(struct List* list, struct ListElem* e);

struct ListElem* list_pop_front(struct List* list);
struct ListElem* list_pop_back(struct List* list);

inline struct ListElem* list_begin(struct List* list) {
    return list->head;
}

inline struct ListElem* list_end(struct List* list) {
    return list->tail;
}

inline struct ListElem* list_next(struct ListElem* e) {
    return e->next;
}

inline struct ListElem* list_prev(struct ListElem* e) {
    return e->prev;
}
