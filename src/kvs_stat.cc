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

#include "kvs_stat.h"

#include "filemgr.h"
#include "internal_types.h"

#include <mutex>

int kvs_stat_id_cmp(struct avl_node* a, struct avl_node* b, void* aux) {
    struct kvs_node *aa, *bb;
    aa = _get_entry(a, struct kvs_node, avl_id);
    bb = _get_entry(b, struct kvs_node, avl_id);

    if (aa->id < bb->id) {
        return -1;
    } else if (aa->id > bb->id) {
        return 1;
    } else {
        return 0;
    }
}

void kvs_stat_set(struct filemgr* file,
                  fdb_kvs_id_t kv_id,
                  struct kvs_stat stat) {
    if (kv_id == 0) {
        std::lock_guard<std::mutex> file_guard(file->file_lock);
        file->header.stat = stat;
    } else {
        struct avl_node* a;
        struct kvs_node query, *node;
        struct kvs_header* kv_header = file->kv_header;

        std::lock_guard<std::mutex> kv_header_guard(kv_header->mutex);
        query.id = kv_id;
        a = avl_search(kv_header->idx_id, &query.avl_id, kvs_stat_id_cmp);
        if (a) {
            node = _get_entry(a, struct kvs_node, avl_id);
            node->stat = stat;
        }
    }
}

/**
 * Apply a delta to an attribute of the stats (the caller holds the lock
 * protecting them).
 */
static void kvs_stat_apply_delta(struct kvs_stat* stat,
                                 KvsStatAttr attr,
                                 int delta) {
    if (attr == KvsStatAttr::DataSize) {
        stat->datasize += delta;
    } else if (attr == KvsStatAttr::NumDocs) {
        stat->ndocs += delta;
    } else if (attr == KvsStatAttr::NumDeletes) {
        stat->ndeletes += delta;
    } else if (attr == KvsStatAttr::NumLiveNodes) {
        stat->nlivenodes += delta;
    } else if (attr == KvsStatAttr::WalNumDeletes) {
        stat->wal_ndeletes += delta;
    } else if (attr == KvsStatAttr::WalNumDocs) {
        stat->wal_ndocs += delta;
    } else if (attr == KvsStatAttr::DeltaSize) {
        stat->deltasize += delta;
    }
}

void kvs_stat_update_attr(struct filemgr* file,
                          fdb_kvs_id_t kv_id,
                          KvsStatAttr attr,
                          int delta) {
    if (kv_id == 0) {
        // the default KV store's stats are in the file header
        std::lock_guard<std::mutex> guard(file->file_lock);
        kvs_stat_apply_delta(&file->header.stat, attr, delta);
        return;
    }

    struct kvs_header* kv_header = file->kv_header;
    struct kvs_node query;
    std::lock_guard<std::mutex> kv_header_guard(kv_header->mutex);
    query.id = kv_id;
    struct avl_node* a =
            avl_search(kv_header->idx_id, &query.avl_id, kvs_stat_id_cmp);
    // the KV instance corresponding to the kv_id may already be removed
    if (a) {
        struct kvs_node* node = _get_entry(a, struct kvs_node, avl_id);
        kvs_stat_apply_delta(&node->stat, attr, delta);
    }
}

int kvs_stat_get_kv_header(struct kvs_header* kv_header,
                           fdb_kvs_id_t kv_id,
                           struct kvs_stat* stat) {
    int ret = 0;
    struct avl_node* a;
    struct kvs_node query, *node;

    query.id = kv_id;
    a = avl_search(kv_header->idx_id, &query.avl_id, kvs_stat_id_cmp);
    if (a) {
        node = _get_entry(a, struct kvs_node, avl_id);
        *stat = node->stat;
    } else {
        ret = -1;
    }
    return ret;
}

int kvs_stat_get(struct filemgr* file,
                 fdb_kvs_id_t kv_id,
                 struct kvs_stat* stat) {
    int ret = 0;

    if (kv_id == 0) {
        std::lock_guard<std::mutex> file_guard(file->file_lock);
        *stat = file->header.stat;
    } else {
        struct kvs_header* kv_header = file->kv_header;

        std::lock_guard<std::mutex> kv_header_guard(kv_header->mutex);
        ret = kvs_stat_get_kv_header(kv_header, kv_id, stat);
    }

    return ret;
}

uint64_t kvs_stat_get_sum(struct filemgr* file, KvsStatAttr attr) {
    struct avl_node* a;
    struct kvs_node* node;
    struct kvs_header* kv_header = file->kv_header;

    uint64_t ret = 0;
    {
        std::lock_guard<std::mutex> file_guard(file->file_lock);
        if (attr == KvsStatAttr::DataSize) {
            ret += file->header.stat.datasize;
        } else if (attr == KvsStatAttr::NumDocs) {
            ret += file->header.stat.ndocs;
        } else if (attr == KvsStatAttr::NumDeletes) {
            ret += file->header.stat.ndeletes;
        } else if (attr == KvsStatAttr::NumLiveNodes) {
            ret += file->header.stat.nlivenodes;
        } else if (attr == KvsStatAttr::WalNumDeletes) {
            ret += file->header.stat.wal_ndeletes;
        } else if (attr == KvsStatAttr::WalNumDocs) {
            ret += file->header.stat.wal_ndocs;
        } else if (attr == KvsStatAttr::DeltaSize) {
            ret += file->header.stat.deltasize;
        }
    }

    if (kv_header) {
        std::lock_guard<std::mutex> kv_header_guard(kv_header->mutex);
        a = avl_first(kv_header->idx_id);
        while (a) {
            node = _get_entry(a, struct kvs_node, avl_id);
            a = avl_next(&node->avl_id);

            if (attr == KvsStatAttr::DataSize) {
                ret += node->stat.datasize;
            } else if (attr == KvsStatAttr::NumDocs) {
                ret += node->stat.ndocs;
            } else if (attr == KvsStatAttr::NumDeletes) {
                ret += node->stat.ndeletes;
            } else if (attr == KvsStatAttr::NumLiveNodes) {
                ret += node->stat.nlivenodes;
            } else if (attr == KvsStatAttr::WalNumDeletes) {
                ret += node->stat.wal_ndeletes;
            } else if (attr == KvsStatAttr::WalNumDocs) {
                ret += node->stat.wal_ndocs;
            } else if (attr == KvsStatAttr::DeltaSize) {
                ret += node->stat.deltasize;
            }
        }
    }

    return ret;
}

int kvs_ops_stat_get_kv_header(struct kvs_header* kv_header,
                               fdb_kvs_id_t kv_id,
                               struct kvs_ops_stat* stat) {
    int ret = 0;
    struct avl_node* a;
    struct kvs_node query, *node;

    query.id = kv_id;
    a = avl_search(kv_header->idx_id, &query.avl_id, kvs_stat_id_cmp);
    if (a) {
        node = _get_entry(a, struct kvs_node, avl_id);
        *stat = node->op_stat;
    } else {
        ret = -1;
    }
    return ret;
}

int kvs_ops_stat_get(struct filemgr* file,
                     fdb_kvs_id_t kv_id,
                     struct kvs_ops_stat* stat) {
    int ret = 0;

    if (kv_id == 0) {
        std::lock_guard<std::mutex> file_guard(file->file_lock);
        *stat = file->header.op_stat;
    } else {
        struct kvs_header* kv_header = file->kv_header;

        std::lock_guard<std::mutex> kv_header_guard(kv_header->mutex);
        ret = kvs_ops_stat_get_kv_header(kv_header, kv_id, stat);
    }

    return ret;
}

void kvs_ops_stat_init(struct kvs_ops_stat* stat) {
    stat->num_sets.store(0);
    stat->num_dels.store(0);
    stat->num_commits.store(0);
    stat->num_compacts.store(0);
    stat->num_gets.store(0);
    stat->num_iterator_gets.store(0);
    stat->num_iterator_moves.store(0);
}
