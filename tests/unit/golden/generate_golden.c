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

/*
 * Standalone generator for ForestDB golden compatibility test files.
 * Built against upstream couchbase/master (commit f0a9519cf9).
 */

#include <libforestdb/forestdb.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK_FDB(expr)                               \
    do {                                              \
        fdb_status st_ = (expr);                      \
        if (st_ != FDB_RESULT_SUCCESS) {              \
            fprintf(stderr,                           \
                    "FAILED (%d: %s) at %s:%d: %s\n", \
                    st_,                              \
                    fdb_error_msg(st_),               \
                    __FILE__,                         \
                    __LINE__,                         \
                    #expr);                           \
            exit(1);                                  \
        }                                             \
    } while (0)

static void put_doc(fdb_kvs_handle* kvs,
                    const char* key,
                    const char* meta,
                    const char* body) {
    fdb_doc* doc = NULL;
    CHECK_FDB(fdb_doc_create(&doc,
                             key,
                             strlen(key),
                             meta,
                             meta ? strlen(meta) : 0,
                             body,
                             body ? strlen(body) : 0));
    CHECK_FDB(fdb_set(kvs, doc));
    CHECK_FDB(fdb_doc_free(doc));
}

static void del_doc(fdb_kvs_handle* kvs, const char* key, const char* meta) {
    fdb_doc* doc = NULL;
    CHECK_FDB(fdb_doc_create(
            &doc, key, strlen(key), meta, meta ? strlen(meta) : 0, NULL, 0));
    CHECK_FDB(fdb_del(kvs, doc));
    CHECK_FDB(fdb_doc_free(doc));
}

int main(int argc, char** argv) {
    const char* out_dir = (argc > 1) ? argv[1] : ".";
    char uncompacted_path[512];
    char compacted_path[512];
    snprintf(uncompacted_path,
             sizeof(uncompacted_path),
             "%s/golden_uncompacted.fdb",
             out_dir);
    snprintf(compacted_path,
             sizeof(compacted_path),
             "%s/golden_compacted.fdb",
             out_dir);

    remove(uncompacted_path);
    remove(compacted_path);

    fdb_config config = fdb_get_default_config();
    config.buffercache_size = 1024 * 1024;
    config.wal_threshold = 4;
    config.compaction_mode = FDB_COMPACTION_MANUAL;
    config.seqtree_opt = FDB_SEQTREE_USE;
    config.purging_interval = 3600;

    fdb_file_handle* fhandle = NULL;
    CHECK_FDB(fdb_open(&fhandle, uncompacted_path, &config));

    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fdb_kvs_handle* def_kvs = NULL;
    CHECK_FDB(fdb_kvs_open_default(fhandle, &def_kvs, &kvs_config));

    /* Snapshot 1 in default KVS: k1, k2, k3 */
    put_doc(def_kvs, "k1", "m1", "v1");
    put_doc(def_kvs, "k2", "m2", "v2");
    put_doc(def_kvs, "k3", "m3", "v3");
    CHECK_FDB(fdb_commit(fhandle, FDB_COMMIT_MANUAL_WAL_FLUSH));

    /* Snapshot 2 in default KVS: update k2, delete k3, add k4 */
    put_doc(def_kvs, "k2", "m2_updated", "v2_updated");
    del_doc(def_kvs, "k3", "m3_del");
    put_doc(def_kvs, "k4", "m4", "v4");
    CHECK_FDB(fdb_commit(fhandle, FDB_COMMIT_MANUAL_WAL_FLUSH));

    /* Named KVS kv_alpha */
    fdb_kvs_handle* alpha_kvs = NULL;
    CHECK_FDB(fdb_kvs_open(fhandle, &alpha_kvs, "kv_alpha", &kvs_config));
    put_doc(alpha_kvs, "alpha_1", "meta_a1", "val_a1");
    put_doc(alpha_kvs, "alpha_2", "meta_a2", "val_a2");
    CHECK_FDB(fdb_commit(fhandle, FDB_COMMIT_NORMAL));
    del_doc(alpha_kvs, "alpha_1", "meta_a1_del");
    CHECK_FDB(fdb_commit(fhandle, FDB_COMMIT_MANUAL_WAL_FLUSH));

    /* Named KVS kv_beta */
    fdb_kvs_handle* beta_kvs = NULL;
    CHECK_FDB(fdb_kvs_open(fhandle, &beta_kvs, "kv_beta", &kvs_config));
    put_doc(beta_kvs, "beta_1", "meta_b1", "val_b1");
    CHECK_FDB(fdb_commit(fhandle, FDB_COMMIT_MANUAL_WAL_FLUSH));

    /* Close the uncompacted file first so fdb_compact() does not unlink it. */
    CHECK_FDB(fdb_kvs_close(beta_kvs));
    CHECK_FDB(fdb_kvs_close(alpha_kvs));
    CHECK_FDB(fdb_kvs_close(def_kvs));
    CHECK_FDB(fdb_close(fhandle));
    CHECK_FDB(fdb_shutdown());

    /* Copy uncompacted -> precompact, open it, and compact to compacted_path.
     */
    char precompact_path[512];
    snprintf(precompact_path,
             sizeof(precompact_path),
             "%s/golden_precompact.fdb",
             out_dir);
    remove(precompact_path);

    FILE* src = fopen(uncompacted_path, "rb");
    FILE* dst = fopen(precompact_path, "wb");
    if (!src || !dst) {
        fprintf(stderr,
                "Failed to copy %s to %s\n",
                uncompacted_path,
                precompact_path);
        exit(1);
    }
    char copy_buf[4096];
    size_t nread = 0;
    while ((nread = fread(copy_buf, 1, sizeof(copy_buf), src)) > 0) {
        if (fwrite(copy_buf, 1, nread, dst) != nread) {
            fprintf(stderr, "Failed to write %s\n", precompact_path);
            exit(1);
        }
    }
    fclose(src);
    fclose(dst);

    CHECK_FDB(fdb_open(&fhandle, precompact_path, &config));
    CHECK_FDB(fdb_compact(fhandle, compacted_path));
    CHECK_FDB(fdb_close(fhandle));
    CHECK_FDB(fdb_shutdown());
    remove(precompact_path);

    printf("Generated %s and %s\n", uncompacted_path, compacted_path);
    return 0;
}
