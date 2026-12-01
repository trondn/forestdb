/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2026-Present Couchbase, Inc.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#pragma once

#include "internal_types.h"

struct avl_node;
struct filemgr;

/**
 * @file
 * Statistics of the KV stores in a database file. The statistics of the
 * default KV store (ID 0) are kept in the file's header, and the ones of
 * the other KV stores in the file's KV header.
 */

/**
 * Compare two KV store nodes (struct kvs_node) by their IDs, for the
 * idx_id tree of the KV header.
 *
 * @return Negative, zero or positive if the ID of a is less than, equal to
 *         or greater than the ID of b.
 */
int kvs_stat_id_cmp(struct avl_node* a, struct avl_node* b, void* aux);

/**
 * Set the statistics of a KV store.
 *
 * @param file The database file.
 * @param kv_id The ID of the KV store.
 * @param stat The statistics to set.
 */
void kvs_stat_set(struct filemgr* file,
                  fdb_kvs_id_t kv_id,
                  struct kvs_stat stat);

/**
 * Add a delta to one of the statistics of a KV store (nothing happens if
 * the KV store doesn't exist anymore).
 *
 * @param file The database file.
 * @param kv_id The ID of the KV store.
 * @param attr The statistic to update.
 * @param delta The value to add to the statistic.
 */
void kvs_stat_update_attr(struct filemgr* file,
                          fdb_kvs_id_t kv_id,
                          kvs_stat_attr_t attr,
                          int delta);

/**
 * Get the statistics of a (non-default) KV store from a KV header. The
 * caller must hold the KV header's lock.
 *
 * @param kv_header The KV header.
 * @param kv_id The ID of the KV store.
 * @param stat Where to store the statistics.
 * @return 0 on success, -1 if the KV store doesn't exist.
 */
int kvs_stat_get_kv_header(struct kvs_header* kv_header,
                           fdb_kvs_id_t kv_id,
                           struct kvs_stat* stat);

/**
 * Get the statistics of a KV store.
 *
 * @param file The database file.
 * @param kv_id The ID of the KV store.
 * @param stat Where to store the statistics.
 * @return 0 on success, -1 if the KV store doesn't exist.
 */
int kvs_stat_get(struct filemgr* file,
                 fdb_kvs_id_t kv_id,
                 struct kvs_stat* stat);

/**
 * Get the sum of one of the statistics over all KV stores in a file.
 *
 * @param file The database file.
 * @param attr The statistic to sum.
 * @return The sum.
 */
uint64_t kvs_stat_get_sum(struct filemgr* file, kvs_stat_attr_t attr);

/**
 * Get the operation statistics of a (non-default) KV store from a KV
 * header. The caller must hold the KV header's lock.
 *
 * @param kv_header The KV header.
 * @param kv_id The ID of the KV store.
 * @param stat Where to store the statistics.
 * @return 0 on success, -1 if the KV store doesn't exist.
 */
int kvs_ops_stat_get_kv_header(struct kvs_header* kv_header,
                               fdb_kvs_id_t kv_id,
                               struct kvs_ops_stat* stat);

/**
 * Get the operation statistics of a KV store.
 *
 * @param file The database file.
 * @param kv_id The ID of the KV store.
 * @param stat Where to store the statistics.
 * @return 0 on success, -1 if the KV store doesn't exist.
 */
int kvs_ops_stat_get(struct filemgr* file,
                     fdb_kvs_id_t kv_id,
                     struct kvs_ops_stat* stat);

/**
 * Initialize (zero) operation statistics.
 *
 * @param stat The statistics to initialize.
 */
void kvs_ops_stat_init(struct kvs_ops_stat* stat);
