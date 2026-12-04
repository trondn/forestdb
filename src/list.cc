/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Doubly Linked List
 * (C) 2013  Jung-Sang Ahn <jungsang.ahn@gmail.com>
 */

#include <stdio.h>
#include "list.h"

void list_push_front(struct list *list, struct list_elem *e)
{
    if (list->head == nullptr) {
        list->head = e;
        list->tail = e;
        e->next = e->prev = nullptr;
    } else {
        list->head->prev = e;
        e->prev = nullptr;
        e->next = list->head;
        list->head = e;
    }
}

void list_push_back(struct list *list, struct list_elem *e)
{
    if (list->tail == nullptr) {
        list->head = e;
        list->tail = e;
        e->next = e->prev = nullptr;
    } else {
        list->tail->next = e;
        e->prev = list->tail;
        e->next = nullptr;
        list->tail = e;
    }
}

// insert E just before BEFORE
void list_insert_before(struct list *list, struct list_elem *before, struct list_elem *e)
{
    e->prev = before->prev;
    e->next = before;
    if (before->prev) before->prev->next = e;
    else list->head = e;
    before->prev = e;
}

struct list_elem *list_remove(struct list *list, struct list_elem *e)
{
    if (e) {
        // if not NULL
        if (e->next) e->next->prev = e->prev;
        if (e->prev) e->prev->next = e->next;

        if (list->head == e) list->head = e->next;
        if (list->tail == e) list->tail = e->prev;

        struct list_elem *next = e->next;

        return next;
    }
    // NULL .. do nothing
    return nullptr;
}

struct list_elem *list_remove_reverse(struct list *list, struct list_elem *e)
{
    if (e) {
        // if not NULL
        if (e->next) e->next->prev = e->prev;
        if (e->prev) e->prev->next = e->next;

        if (list->head == e) list->head = e->next;
        if (list->tail == e) list->tail = e->prev;

        return e->prev;
    }
    // NULL .. do nothing
    return nullptr;
}

struct list_elem *list_pop_front(struct list *list)
{
    struct list_elem *e = list->head;
    if (e) {
        // if not NULL
        if (e->next) e->next->prev = e->prev;
        if (e->prev) e->prev->next = e->next;

        if (list->head == e) list->head = e->next;
        if (list->tail == e) list->tail = e->prev;

        return e;
    }
    // NULL .. do nothing
    return nullptr;
}

struct list_elem *list_pop_back(struct list *list)
{
    struct list_elem *e = list->tail;
    if (e) {
        // if not NULL
        if (e->next) e->next->prev = e->prev;
        if (e->prev) e->prev->next = e->next;

        if (list->head == e) list->head = e->next;
        if (list->tail == e) list->tail = e->prev;

        return e;
    }
    // NULL .. do nothing
    return nullptr;
}

