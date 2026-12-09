/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2010 Couchbase, Inc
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

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>

#include "btree_var_kv_ops.h"
#include "common.h"
#include "exception_barrier.h"
#include "fdb_internal.h"
#include "hbtrie.h"
#include "internal_types.h"
#include "libforestdb/forestdb.h"

LIBFDB_API
fdb_status fdb_get_kv(fdb_kvs_handle *handle,
                      const void *key, size_t keylen,
                      void **value_out, size_t *valuelen_out)
{
    return fdb_catch_exceptions([&]() -> fdb_status {
        fdb_doc* doc = nullptr;
        fdb_status fs;

        if (key == nullptr || keylen == 0 || keylen > FDB_MAX_KEYLEN ||
            value_out == nullptr || valuelen_out == nullptr ||
            (handle->kvs_config.custom_cmp &&
             keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
            return FDB_RESULT_INVALID_ARGS;
        }

        fs = fdb_doc_create(&doc, key, keylen, nullptr, 0, nullptr, 0);
        if (fs != FDB_RESULT_SUCCESS) { // LCOV_EXCL_START
            if (doc) {
                fdb_doc_free(doc);
            }
            fdb_log(&handle->log_callback,
                    fs,
                    "Warning: Failed to allocate fdb_doc instance for key '{}' "
                    "in "
                    "fdb_get_kv API.",
                    (const char*)key);
            return fs;
        } // LCOV_EXCL_STOP

        fs = fdb_get(handle, doc);
        if (fs != FDB_RESULT_SUCCESS) {
            if (doc) {
                fdb_doc_free(doc);
            }
            return fs;
        }

        *value_out = doc->body;
        *valuelen_out = doc->bodylen;
        if (doc->key)
            free(doc->key);
        if (doc->meta)
            free(doc->meta);
        free(doc);

        return fs;
    });
}

LIBFDB_API
fdb_status fdb_set_kv(fdb_kvs_handle *handle,
                      const void *key, size_t keylen,
                      const void *value, size_t valuelen)
{
    return fdb_catch_exceptions([&]() -> fdb_status {
        fdb_doc* doc;
        fdb_status fs;

        if (key == nullptr || keylen == 0 || keylen > FDB_MAX_KEYLEN ||
            (handle->kvs_config.custom_cmp &&
             keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
            return FDB_RESULT_INVALID_ARGS;
        }

        fs = fdb_doc_create(&doc, key, keylen, nullptr, 0, value, valuelen);
        if (fs != FDB_RESULT_SUCCESS) { // LCOV_EXCL_START
            if (doc) {
                fdb_doc_free(doc);
            }
            fdb_log(&handle->log_callback,
                    fs,
                    "Warning: Failed to allocate fdb_doc instance for key '{}' "
                    "in "
                    "fdb_set_kv API.",
                    (const char*)key);
            return fs;
        } // LCOV_EXCL_STOP

        fs = fdb_set(handle, doc);
        if (fs != FDB_RESULT_SUCCESS) {
            if (doc) {
                fdb_doc_free(doc);
            }
            return fs;
        }
        fdb_doc_free(doc);

        return fs;
    });
}

LIBFDB_API
fdb_status fdb_del_kv(fdb_kvs_handle *handle,
                      const void *key, size_t keylen)
{
    return fdb_catch_exceptions([&]() -> fdb_status {
        fdb_doc* doc;
        fdb_status fs;

        if (key == nullptr || keylen == 0 || keylen > FDB_MAX_KEYLEN ||
            (handle->kvs_config.custom_cmp &&
             keylen > handle->config.blocksize - HBTRIE_HEADROOM)) {
            return FDB_RESULT_INVALID_ARGS;
        }

        fs = fdb_doc_create(&doc, key, keylen, nullptr, 0, nullptr, 0);
        if (fs != FDB_RESULT_SUCCESS) { // LCOV_EXCL_START
            if (doc) {
                fdb_doc_free(doc);
            }
            fdb_log(&handle->log_callback,
                    fs,
                    "Warning: Failed to allocate fdb_doc instance for key '{}' "
                    "in "
                    "fdb_del_kv API.",
                    (const char*)key);
            return fs;
        } // LCOV_EXCL_STOP

        fs = fdb_del(handle, doc);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_doc_free(doc);
            return fs;
        }
        fdb_doc_free(doc);

        return fs;
    });
}

LIBFDB_API
fdb_status fdb_free_block(void *ptr)
{
    return fdb_catch_exceptions([&]() -> fdb_status {
        free(ptr);
        return FDB_RESULT_SUCCESS;
    });
}

