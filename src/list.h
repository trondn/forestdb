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
    ListElem* prev;
    ListElem* next;
};

struct List {
    ListElem* head;
    ListElem* tail;
};

#ifndef _get_entry
#define _get_entry(ELEM, STRUCT, MEMBER) \
    ((STRUCT *) ((uint8_t *) (ELEM) - offsetof (STRUCT, MEMBER)))
#endif

inline void list_init(List* list) {
    list->head = nullptr;
    list->tail = nullptr;
}

void list_push_front(List* list, ListElem* e);
void list_push_back(List* list, ListElem* e);
void list_insert_before(List* list, ListElem* before, ListElem* e);

ListElem* list_remove(List* list, ListElem* e);
ListElem* list_remove_reverse(List* list, ListElem* e);

ListElem* list_pop_front(List* list);
ListElem* list_pop_back(List* list);

inline ListElem* list_begin(List* list) {
    return list->head;
}

inline ListElem* list_end(List* list) {
    return list->tail;
}

inline ListElem* list_next(ListElem* e) {
    return e->next;
}

inline ListElem* list_prev(ListElem* e) {
    return e->prev;
}
