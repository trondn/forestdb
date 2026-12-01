/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Doubly Linked List
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#ifndef _JSAHN_LIST_H
#define _JSAHN_LIST_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

#include "arch.h"

struct list_elem {
    struct list_elem *prev;
    struct list_elem *next;
};

struct list {
    struct list_elem *head;
    struct list_elem *tail;
};

#ifndef _get_entry
#define _get_entry(ELEM, STRUCT, MEMBER) \
    ((STRUCT *) ((uint8_t *) (ELEM) - offsetof (STRUCT, MEMBER)))
#endif

INLINE void list_init(struct list *list)
{
    list->head = NULL;
    list->tail = NULL;
}

void list_push_front(struct list *list, struct list_elem *e);
void list_push_back(struct list *list, struct list_elem *e);
void list_insert_before(struct list *list, struct list_elem *before, struct list_elem *e);
void list_insert_after(struct list *list, struct list_elem *after, struct list_elem *e);

struct list_elem *list_remove(struct list *list, struct list_elem *e);
struct list_elem *list_remove_reverse(struct list *list, struct list_elem *e);

struct list_elem *list_pop_front(struct list *list);
struct list_elem *list_pop_back(struct list *list);

INLINE struct list_elem *list_begin(struct list *list)
{
    return list->head;
}

INLINE struct list_elem *list_end(struct list *list)
{
    return list->tail;
}

INLINE struct list_elem *list_next(struct list_elem *e)
{
    return e->next;
}

INLINE struct list_elem *list_prev(struct list_elem *e)
{
    return e->prev;
}

#ifdef __cplusplus
}
#endif

#endif
