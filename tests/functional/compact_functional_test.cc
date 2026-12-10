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

#include "filemgr.h"
#include "functional_util.h"
#include "internal_types.h"
#include "libforestdb/forestdb.h"
#include "test.h"
#include "wal.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#if !defined(WIN32) && !defined(_WIN32)
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#endif

struct cb_args {
    int n_moved_docs;
    int n_batch_move;
    bool begin;
    bool end;
    bool wal_flush;
    fdb_kvs_handle *handle;
};

static fdb_compact_decision compaction_cb(fdb_file_handle *fhandle,
                            fdb_compaction_status status, const char *kv_name,
                            fdb_doc *doc, uint64_t old_offset,
                            uint64_t new_offset,
                            void *ctx)
{
    TEST_INIT();
    fdb_doc *rdoc;
    fdb_status s;
    fdb_compact_decision ret = FDB_CS_KEEP_DOC;
    cb_args* args = (cb_args*)ctx;

    (void) doc;
    (void) new_offset;

    if (status == FDB_CS_BEGIN) {
        args->begin = true;
    } else if (status == FDB_CS_END) {
        args->end = true;
    } else if (status == FDB_CS_FLUSH_WAL) {
        args->wal_flush = true;
    } else if (status == FDB_CS_MOVE_DOC) {
        if (doc->deleted) {
            ret = FDB_CS_DROP_DOC;
        }

        args->n_moved_docs++;
        fdb_doc_create(&rdoc, nullptr, 0, nullptr, 0, nullptr, 0);
        rdoc->offset = old_offset;
        s = fdb_get_byoffset(args->handle, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(rdoc);

        if (fhandle->root->config.multi_kv_instances) {
            TEST_CMP(kv_name, "db", 2);
        } else {
            TEST_CMP(kv_name, "default", 7);
        }
    } else { // FDB_CS_BATCH_MOVE
        args->n_batch_move++;
        fdb_doc_create(&rdoc, nullptr, 0, nullptr, 0, nullptr, 0);
        rdoc->offset = old_offset;
        s = fdb_get_byoffset(args->handle, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(rdoc);
    }
    return ret;
}

void compaction_callback_test(bool multi_kv)
{
    TEST_INIT();

    int i;
    int n = 1000;
    char keybuf[256], bodybuf[256];
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status s;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    cb_args cb_args;

    memset(&cb_args, 0x0, sizeof(cb_args));
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_cb = compaction_cb;
    fconfig.compaction_cb_ctx = &cb_args;
    fconfig.compaction_cb_mask = FDB_CS_BEGIN |
                                 FDB_CS_MOVE_DOC |
                                 FDB_CS_FLUSH_WAL |
                                 FDB_CS_END;
    fconfig.multi_kv_instances = multi_kv;

    // remove all previous compact_test files
    remove_files_with_prefix("compact_test");

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    if (multi_kv) {
        fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    } else {
        fdb_kvs_open_default(dbfile, &db, &kvs_config);
    }
    cb_args.handle = db;

    // write docs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:04d}", i);
        test_format_buf(bodybuf, "body{:04d}", i);
        s = fdb_set_kv(db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_compact(dbfile, "./compact_test2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    TEST_CHK(cb_args.n_moved_docs == n);
    TEST_CHK(cb_args.begin);
    TEST_CHK(cb_args.end);
    TEST_CHK(cb_args.wal_flush);
    fdb_close(dbfile);

    // open db without move doc
    memset(&cb_args, 0x0, sizeof(cb_args));
    fconfig.compaction_cb_mask = FDB_CS_BEGIN |
                                 FDB_CS_FLUSH_WAL |
                                 FDB_CS_END;
    fdb_open(&dbfile, "./compact_test2", &fconfig);

    if (multi_kv) {
        fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    } else {
        fdb_kvs_open_default(dbfile, &db, &kvs_config);
    }
    cb_args.handle = db;
    s = fdb_compact(dbfile, "./compact_test3");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(cb_args.n_moved_docs == 0);
    TEST_CHK(cb_args.begin);
    TEST_CHK(cb_args.end);
    TEST_CHK(cb_args.wal_flush);
    fdb_close(dbfile);

    // open db without wal_flush
    memset(&cb_args, 0x0, sizeof(cb_args));
    fconfig.compaction_cb_mask = FDB_CS_BEGIN |
                                 FDB_CS_MOVE_DOC |
                                 FDB_CS_END;
    fdb_open(&dbfile, "./compact_test3", &fconfig);
    if (multi_kv) {
        fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    } else {
        fdb_kvs_open_default(dbfile, &db, &kvs_config);
    }
    cb_args.handle = db;
    s = fdb_compact(dbfile, "./compact_test4");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(cb_args.n_moved_docs == n);
    TEST_CHK(cb_args.begin);
    TEST_CHK(cb_args.end);
    TEST_CHK(!cb_args.wal_flush);
    fdb_close(dbfile);

    // open db without begin/end
    memset(&cb_args, 0x0, sizeof(cb_args));
    fconfig.compaction_cb_mask = FDB_CS_MOVE_DOC |
                                 FDB_CS_FLUSH_WAL;
    fdb_open(&dbfile, "./compact_test4", &fconfig);
    if (multi_kv) {
        fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    } else {
        fdb_kvs_open_default(dbfile, &db, &kvs_config);
    }
    cb_args.handle = db;
    s = fdb_compact(dbfile, "./compact_test5");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(cb_args.n_moved_docs == n);
    TEST_CHK(!cb_args.begin);
    TEST_CHK(!cb_args.end);
    TEST_CHK(cb_args.wal_flush);
    fdb_close(dbfile);

    // open db with batch move
    memset(&cb_args, 0x0, sizeof(cb_args));
    fconfig.compaction_cb_mask = FDB_CS_BATCH_MOVE;
    fdb_open(&dbfile, "./compact_test5", &fconfig);
    if (multi_kv) {
        fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    } else {
        fdb_kvs_open_default(dbfile, &db, &kvs_config);
    }
    cb_args.handle = db;
    s = fdb_compact(dbfile, "./compact_test6");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(cb_args.n_moved_docs == 0);
    TEST_CHK(cb_args.n_batch_move && cb_args.n_batch_move <= n);
    TEST_CHK(!cb_args.begin);
    TEST_CHK(!cb_args.end);
    TEST_CHK(!cb_args.wal_flush);
    fdb_close(dbfile);

    fdb_shutdown();

    if (multi_kv) {
        TEST_RESULT("compaction callback function multi kv mode test");
    } else {
        TEST_RESULT("compaction callback function single kv mode test");
    }
}


void compaction_delete_old_test()
{
    TEST_INIT();

    int i;
    int n = 3;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // create a directory
    TEST_CHK(make_directory("original_dir"));

    // create a backup directory
    TEST_CHK(make_directory("backup_dir"));

    // remove previous compact_test files
    remove_files_with_prefix("./original_dir/compact_test");

    // remove previous compact_test files
    remove_files_with_prefix("./backup_dir/compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./original_dir/compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_delete_old_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove doc
    fdb_doc_create(&rdoc,
                   doc[1]->key,
                   doc[1]->keylen,
                   doc[1]->meta,
                   doc[1]->metalen,
                   nullptr,
                   0);
    rdoc->deleted = true;
    fdb_set(db, rdoc);
    fdb_doc_free(rdoc);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // perform compaction
    fdb_compact(dbfile, (char *) "./original_dir/compact_test2");

    // close db file
    fdb_kvs_close(db);
    status = fdb_close(dbfile);

    // The original file is removed in the background after it is closed
    // (by name on Windows), so the rename below may fail or the renamed
    // file may get removed while the removal is pending. Shut down to
    // complete the pending removal.
    fdb_shutdown();

    // rename the compacted file back to original file
    TEST_CHK(move_path("./original_dir/compact_test2",
                       "./original_dir/compact_test1"));

    // backup the original file
    TEST_CHK(copy_path("./original_dir/compact_test1",
                       "./backup_dir/compact_test1"));

    fconfig.flags = 0;

    // Now open the backup file which has the original file as the previous file.
    fdb_open(&dbfile, "./backup_dir/compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_delete_old_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // Now open the original file.  This file should not have been removed as an old
    // compacted file when back up file was opened.
    status = fdb_open(&dbfile, "./original_dir/compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_delete_old_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // free all documents
    for (i = 0; i < n; ++i) {
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

    TEST_RESULT("compaction delete old file test");
}

void compact_to_new_directory()
{
    TEST_INIT();

    int i;
    int n = 3;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];
    size_t fpos;

    // create a directory
    TEST_CHK(make_directory("original_dir"));

    // create a backup directory
    TEST_CHK(make_directory("backup_dir"));

    // remove previous compact_test files
    remove_files_with_prefix("./original_dir/compact_test");

    // remove previous compact_test files
    remove_files_with_prefix("./backup_dir/compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./original_dir/compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_delete_old_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove doc
    fdb_doc_create(&rdoc,
                   doc[1]->key,
                   doc[1]->keylen,
                   doc[1]->meta,
                   doc[1]->metalen,
                   nullptr,
                   0);
    rdoc->deleted = true;
    fdb_set(db, rdoc);
    fdb_doc_free(rdoc);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fpos = db->file->get_pos();
    // perform compaction
    fdb_compact(dbfile, (char *) "./backup_dir/compact_test2");
    // close db file
    fdb_kvs_close(db);
    status = fdb_close(dbfile);

    // open new compacted db
    fdb_open(&dbfile, "./backup_dir/compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                 (void *) "compaction_delete_old_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(fpos > db->file->get_pos());

    // close db file
    fdb_kvs_close(db);
    status = fdb_close(dbfile);

    // free all documents
    for (i = 0; i < n; ++i) {
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("compaction delete old file test");
}

void compact_rename_to_original_test()
{
    TEST_INIT();

    int i;
    int n = 3;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // create a directory
    TEST_CHK(make_directory("original_dir"));

    // remove previous compact_test files
    remove_files_with_prefix("./original_dir/compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db using a directory in pwd
    fdb_open(&dbfile, "./original_dir/compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_rename_to_original_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove doc
    fdb_doc_create(&rdoc,
                   doc[1]->key,
                   doc[1]->keylen,
                   doc[1]->meta,
                   doc[1]->metalen,
                   nullptr,
                   0);
    rdoc->deleted = true;
    fdb_set(db, rdoc);
    fdb_doc_free(rdoc);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // perform compaction
    fdb_compact(dbfile, (char *) "./original_dir/compact_test.compact");

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // The original file is removed in the background after it is closed
    // (by name on Windows), so the rename below may fail or the renamed
    // file may get removed while the removal is pending. Shut down to
    // complete the pending removal.
    fdb_shutdown();

    // rename the compacted file back to original file
    TEST_CHK(move_path("./original_dir/compact_test.compact",
                       "./original_dir/compact_test1"));

    fconfig.flags = 0;

    // Now open the original file.
    status = fdb_open(&dbfile, "./original_dir/compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_rename_to_original_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // free all documents
    for (i = 0; i < n; ++i) {
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

    TEST_RESULT("compaction rename to old file test");
}

void compact_wo_reopen_test()
{
    TEST_INIT();

    int i;
    int n = 3;
    fdb_file_handle *dbfile, *dbfile_new;
    fdb_kvs_handle *db;
    fdb_kvs_handle *db_new;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_wo_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_open(&dbfile_new, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile_new, &db_new, &kvs_config);
    status = fdb_set_log_callback(db_new, logCallbackFunc,
                                  (void *) "compact_wo_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove doc
    fdb_doc_create(&rdoc,
                   doc[1]->key,
                   doc[1]->keylen,
                   doc[1]->meta,
                   doc[1]->metalen,
                   nullptr,
                   0);
    rdoc->deleted = true;
    fdb_set(db, rdoc);
    fdb_doc_free(rdoc);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // perform compaction using one handle
    fdb_compact(dbfile, (char *) "./compact_test2");

    // retrieve documents using the other handle without close/re-open
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db_new, rdoc);

        if (i != 1) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        }else{
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
    }
    // check the other handle's filename
    fdb_file_info info;
    fdb_get_file_info(dbfile_new, &info);
    TEST_CHK(!strcmp("./compact_test2", info.filename));

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // close db file
    fdb_kvs_close(db);
    fdb_kvs_close(db_new);
    fdb_close(dbfile);
    fdb_close(dbfile_new);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("compaction without reopen test");
}

void compact_with_reopen_test()
{
    TEST_INIT();

    int i;
    int n = 100;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256], temp[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_with_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove doc
    fdb_doc_create(&rdoc,
                   doc[1]->key,
                   doc[1]->keylen,
                   doc[1]->meta,
                   doc[1]->metalen,
                   nullptr,
                   0);
    rdoc->deleted = true;
    fdb_set(db, rdoc);
    fdb_doc_free(rdoc);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // perform compaction using one handle
    fdb_compact(dbfile, (char *) "./compact_test2");

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // The original 'compact_test1' is removed in the background after it
    // is closed, and on Windows it can't be replaced by the rename below
    // while the removal is pending (the file is still open). Shut down to
    // complete the pending removal.
    fdb_shutdown();

    TEST_CHK(move_path("compact_test2", "compact_test1"));
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_with_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve documents using the other handle without close/re-open
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 1) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        }else{
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
    }
    // check the other handle's filename
    fdb_file_info info;
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(!strcmp("./compact_test1", info.filename));

    // update documents
    for (i=0;i<n;++i){
        test_format_buf(metabuf, "newmeta{}", i);
        TEST_CHK(snprintf(bodybuf, sizeof(bodybuf), "newbody%d_%s", i, temp) <
                 int(sizeof(bodybuf)));
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // Open the database with another handle.
    fdb_file_handle *second_dbfile;
    fdb_kvs_handle *second_dbh;
    fdb_open(&second_dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(second_dbfile, &second_dbh, &kvs_config);
    status = fdb_set_log_callback(second_dbh, logCallbackFunc,
                                  (void *) "compact_with_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // In-place compactions with a handle still open on the first old file
    status = fdb_compact(dbfile, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_compact(dbfile, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // MB-12977: retest compaction again..
    status = fdb_compact(dbfile, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_kvs_close(db);
    fdb_close(dbfile);

    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(second_dbh, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        // free result document
        fdb_doc_free(rdoc);
    }

    // Open database with an original name.
    status = fdb_open(&dbfile, "./compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_with_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_get_file_info(dbfile, &info);
    // The actual file name should be a compacted one.
    TEST_CHK(!strcmp("./compact_test1.3", info.filename));

    fdb_kvs_close(second_dbh);
    fdb_close(second_dbfile);

    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        // free result document
        fdb_doc_free(rdoc);
    }

    fdb_compact(dbfile, nullptr);
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // Closing 'compact_test1.4' renames it back to 'compact_test1' only if
    // the background removal of the original 'compact_test1' has completed
    // (which is timing dependent, and on Windows the removal takes longer
    // as the compactor thread has to delete the file). Shut down to
    // complete any pending removal, and rename the file holding the data.
    fdb_shutdown();
    if (path_exists("compact_test1")) {
        TEST_CHK(move_path("compact_test1", "compact_test.fdb"));
    } else {
        TEST_CHK(move_path("compact_test1.4", "compact_test.fdb"));
    }
    fdb_open(&dbfile, "./compact_test.fdb", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_with_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // In-place compaction
    fdb_compact(dbfile, nullptr);
    fdb_kvs_close(db);
    fdb_close(dbfile);
    // Open database with an original name.
    status = fdb_open(&dbfile, "./compact_test.fdb", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_with_reopen_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(!strcmp("./compact_test.fdb", info.filename));
    TEST_CHK(info.doc_count == 100);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("compaction with reopen test");
}

/**
 * Verify that opening a database by its original name while the file it
 * was compacted from still exists on disk (waiting to be removed, which
 * is the case on Windows as an open file can't be removed) resolves to
 * the latest compacted file and keeps the original name. A subsequent
 * in-place compaction must then treat the original name as the name to
 * rename the compacted file back to, and not the name of the
 * intermediate compacted file.
 */
void compact_open_with_pending_removal_test() {
    TEST_INIT();

    const int num_docs = 10;
    fdb_file_handle *dbfile, *old_dbfile;
    fdb_kvs_handle *db, *old_db;
    fdb_doc *doc, *rdoc;
    fdb_file_info info;
    char keybuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");
    remove_path("stale_compact_test1");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    TEST_STATUS(fdb_open(&dbfile, "./compact_test1", &fconfig));
    TEST_STATUS(fdb_kvs_open_default(dbfile, &db, &kvs_config));
    for (int idx = 0; idx < num_docs; ++idx) {
        test_format_buf(keybuf, "key{}", idx);
        test_format_buf(bodybuf, "body{}", idx);
        TEST_STATUS(fdb_doc_create(&doc,
                                   keybuf,
                                   strlen(keybuf),
                                   nullptr,
                                   0,
                                   bodybuf,
                                   strlen(bodybuf)));
        TEST_STATUS(fdb_set(db, doc));
        fdb_doc_free(doc);
    }
    TEST_STATUS(fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));

    // Keep a handle open on the original file, so that its removal stays
    // pending after the compaction
    TEST_STATUS(fdb_open(&old_dbfile, "./compact_test1", &fconfig));
    TEST_STATUS(fdb_kvs_open_default(old_dbfile, &old_db, &kvs_config));

    // In-place compaction to 'compact_test1.1'. On POSIX the original file
    // is unlinked as part of the compaction, whereas on Windows it stays
    // on disk until it is removed. Put a copy of it back in place to get
    // the same state on all platforms.
    TEST_CHK(copy_path("compact_test1", "stale_compact_test1"));
    TEST_STATUS(fdb_compact(dbfile, nullptr));
    if (path_exists("compact_test1")) {
        remove_path("stale_compact_test1");
    } else {
        TEST_CHK(move_path("stale_compact_test1", "compact_test1"));
    }
    TEST_STATUS(fdb_kvs_close(db));
    TEST_STATUS(fdb_close(dbfile));

    // Open the database with its original name
    TEST_STATUS(fdb_open(&dbfile, "./compact_test1", &fconfig));
    TEST_STATUS(fdb_kvs_open_default(dbfile, &db, &kvs_config));
    TEST_STATUS(fdb_get_file_info(dbfile, &info));
    TEST_CHK(!strcmp("./compact_test1.1", info.filename));

    // In-place compaction to 'compact_test1.2'. As the original file is
    // still open by the other handle, closing 'compact_test1.2' must not
    // rename it. (It used to be renamed to 'compact_test1.1' when the
    // stale file was opened, as the original name was lost).
    TEST_STATUS(fdb_compact(dbfile, nullptr));
    for (int idx = 0; idx < num_docs; ++idx) {
        test_format_buf(keybuf, "key{}", idx);
        test_format_buf(bodybuf, "body{}", idx);
        TEST_STATUS(fdb_doc_create(
                &rdoc, keybuf, strlen(keybuf), nullptr, 0, nullptr, 0));
        TEST_STATUS(fdb_get(db, rdoc));
        TEST_CMP(rdoc->body, bodybuf, rdoc->bodylen);
        fdb_doc_free(rdoc);
    }
    TEST_STATUS(fdb_kvs_close(db));
    TEST_STATUS(fdb_close(dbfile));
    TEST_CHK(path_exists("compact_test1.2"));
    TEST_CHK(!path_exists("compact_test1.1"));

    TEST_STATUS(fdb_kvs_close(old_db));
    TEST_STATUS(fdb_close(old_dbfile));
    TEST_STATUS(fdb_shutdown());

    TEST_RESULT("compaction open with pending removal test");
}

void compact_reopen_named_kvs()
{
    TEST_INIT();

    int i;
    int n = 100;
    int nkvdocs;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_status status;
    fdb_kvs_info kvs_info;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db, "db",  &kvs_config);

    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_reopen_named_kvs");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // compact
    fdb_compact(dbfile, nullptr);

    // save ndocs
    fdb_get_kvs_info(db, &kvs_info);
    nkvdocs = kvs_info.doc_count;

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db, "db",  &kvs_config);

    // verify kvs stats
    fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK((uint64_t)nkvdocs == kvs_info.doc_count);

    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }
    fdb_shutdown();

    TEST_RESULT("compact reopen named kvs");
}

void compact_reopen_with_iterator()
{
    TEST_INIT();

    int i;
    int n = 9;
    int count = 0;
    int nkvdocs;
    fdb_file_handle *dbfile, *compact_file;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_kvs_info kvs_info;
    fdb_iterator *iterator;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db, "db",  &kvs_config);

    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compact_reopen_with_iterator");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // MB-13859: compact the file using a separate handle..
    fdb_open(&compact_file, "./compact_test1", &fconfig);
    // compact
    status = fdb_compact(compact_file, "./compact_test2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // close file after compaction to make the new_file's ref count 0
    fdb_close(compact_file);

    i = 0;
    status = fdb_iterator_init(
            db, &iterator, nullptr, 0, nullptr, 0, FDB_ITR_NONE);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        TEST_CMP(rdoc->key, doc[i]->key, rdoc->keylen);
        TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);

        fdb_doc_free(rdoc);
        rdoc = nullptr;
        i++;
        count++;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);

    TEST_CHK(count==n);


    status = fdb_iterator_close(iterator);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // save ndocs
    fdb_get_kvs_info(db, &kvs_info);
    nkvdocs = kvs_info.doc_count;

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen
    fdb_open(&dbfile, "./compact_test2", &fconfig);
    fdb_kvs_open(dbfile, &db, "db",  &kvs_config);

    // verify kvs stats
    fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK((uint64_t)nkvdocs == kvs_info.doc_count);

    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }
    fdb_shutdown();

    TEST_RESULT("compact reopen with iterator");
}

void estimate_space_upto_test(bool multi_kv)
{
    TEST_INIT();

    int i, j, r;
    int n = 300;
    int num_kvs = 4; // keep this the same as number of fdb_commit() calls
    fdb_file_handle *dbfile;
    std::vector<fdb_kvs_handle*> db_storage(num_kvs);
    fdb_kvs_handle** db = db_storage.data();
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_status status;
    fdb_snapshot_info_t *markers;
    uint64_t num_markers;
    size_t space_used;

    char keybuf[256], metabuf[256], bodybuf[256];
    char kv_name[16];

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 50;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = multi_kv;
    fconfig.block_reusing_threshold = 0;

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    if (multi_kv) {
        for (r = 0; r < num_kvs; ++r) {
            snprintf(kv_name, sizeof(kv_name), "kv%d", r);
            fdb_kvs_open(dbfile, &db[r], kv_name, &kvs_config);
        }
    } else {
        num_kvs = 1;
        fdb_kvs_open_default(dbfile, &db[0], &kvs_config);
    }

   // ------- Setup test ----------------------------------
   // insert first quarter of documents
    for (i=0; i<n/4; i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }

    // commit with a manual WAL flush (these docs go into HB-trie)
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // insert second quarter of documents
    for (; i < n/2; i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }
    // Update first quarter of documents again..
    for (j = 0; j < n/4; j++){
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[j]);
        }
    }
    // Update first quarter of documents again overwriting previous update..
    for (j = 0; j < n/4; j++){
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[j]);
        }
    }

    // commit again without a WAL flush (some of these docs remain in WAL)
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // insert third quarter of documents
    for (; i < (n/2 + n/4); i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }
    // manually flush WAL & commit (these docs go into HB-trie)
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // insert fourth quarter of documents
    for (; i < n; i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }
    // commit without a WAL flush (some of these docs remain in the WAL)
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    for (r = 0; r < num_kvs; ++r) {
        status = fdb_set_log_callback(db[r], logCallbackFunc,
                                      (void *) "estimate_space_upto_test");
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    status = fdb_get_all_snap_markers(dbfile, &markers, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    if (!multi_kv) {
        size_t space_used2;
        TEST_CHK(num_markers == 4);
        space_used = fdb_estimate_space_used_from(dbfile, markers[1].marker);
        space_used2 = fdb_estimate_space_used_from(dbfile, markers[2].marker);
        TEST_CHK(space_used2 > space_used); // greater than space used by just 1
    } else {
        size_t space_used2;
        TEST_CHK(num_markers == 8);
        space_used = fdb_estimate_space_used_from(dbfile, markers[1].marker);
        space_used2 = fdb_estimate_space_used_from(dbfile, markers[2].marker);
        TEST_CHK(space_used2 > space_used); // greater than space used by just 1
    }

    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close db file
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(bodybuf,
                    "estimate space upto marker in file test {}",
                    multi_kv ? "multiple kv mode:" : "single kv mode:");
    TEST_RESULT(bodybuf);
}

void compact_upto_test(bool multi_kv)
{
    TEST_INIT();

    int i, r;
    int n = 20;
    int num_kvs = 4; // keep this the same as number of fdb_commit() calls
    fdb_file_handle *dbfile;
    std::vector<fdb_kvs_handle*> db_storage(num_kvs);
    fdb_kvs_handle** db = db_storage.data();
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_status status;
    fdb_snapshot_info_t *markers;
    fdb_kvs_handle *snapshot;
    uint64_t num_markers;

    char keybuf[256], metabuf[256], bodybuf[256];
    char kv_name[16];
    char compact_filename[32];

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = multi_kv;
    // since this test requires static number of markers,
    // disable block reusing
    fconfig.block_reusing_threshold = 0;

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    if (multi_kv) {
        for (r = 0; r < num_kvs; ++r) {
            snprintf(kv_name, sizeof(kv_name), "kv%d", r);
            fdb_kvs_open(dbfile, &db[r], kv_name, &kvs_config);
        }
    } else {
        num_kvs = 1;
        fdb_kvs_open_default(dbfile, &db[0], &kvs_config);
    }

   // ------- Setup test ----------------------------------
   // insert documents of 0-4
    for (i=0; i<n/4; i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }

    // commit with a manual WAL flush (these docs go into HB-trie)
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // insert documents from 5 - 9
    for (; i < n/2; i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }

    // commit again without a WAL flush
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // insert documents from 10-14 into HB-trie
    for (; i < (n/2 + n/4); i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }
    // manually flush WAL & commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // insert documents from 15 - 19 on file into the WAL
    for (; i < n; i++){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        for (r = 0; r < num_kvs; ++r) {
            fdb_set(db[r], doc[i]);
        }
    }
    // commit without a WAL flush
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    for (r = 0; r < num_kvs; ++r) {
        status = fdb_set_log_callback(db[r], logCallbackFunc,
                                      (void *) "compact_upto_test");
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    status = fdb_get_all_snap_markers(dbfile, &markers, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    if (!multi_kv) {
        TEST_CHK(num_markers == 4);
        for (r = 0; (uint64_t)r < num_markers; ++r) {
            TEST_CHK(markers[r].num_kvs_markers == 1);
            TEST_CHK(markers[r].kvs_markers[0].seqnum ==
                     (fdb_seqnum_t)(n - (r * 5)));
        }
        r = 1; // Test compacting upto sequence number 15
        test_format_buf(compact_filename, "compact_test_compact{}", r);
        status = fdb_compact_upto(dbfile, compact_filename,
                                  markers[r].marker);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // create a snapshot
        status = fdb_snapshot_open(db[0], &snapshot,
                                   markers[r].kvs_markers[0].seqnum);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // close snapshot
        fdb_kvs_close(snapshot);
    } else {
        TEST_CHK(num_markers == 8);
        for (r = 0; r < num_kvs; ++r) {
            TEST_CHK(markers[r].num_kvs_markers == num_kvs);
            for (i = 0; i < num_kvs; ++i) {
                TEST_CHK(markers[r].kvs_markers[i].seqnum ==
                         (fdb_seqnum_t)(n - (r * 5)));
                snprintf(kv_name, sizeof(kv_name), "kv%d", i);
                TEST_CMP(markers[r].kvs_markers[i].kv_store_name, kv_name, 3);
            }
        }
        i = r = 1;
        test_format_buf(compact_filename, "compact_test_compact{}", i);
        status = fdb_compact_upto(dbfile, compact_filename,
                markers[i].marker);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // create a snapshot
        status = fdb_snapshot_open(db[r], &snapshot,
                markers[i].kvs_markers[r].seqnum);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // close snapshot
        fdb_kvs_close(snapshot);
    }

    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close db file
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(bodybuf,
                    "compact upto marker in file test {}",
                    multi_kv ? "multiple kv mode:" : "single kv mode:");
    TEST_RESULT(bodybuf);
}

void auto_recover_compact_ok_test()
{
    TEST_INIT();

    int i;
    int n = 3;
    fdb_file_handle *dbfile, *dbfile_new;
    fdb_kvs_handle *db;
    fdb_kvs_handle *db_new;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "auto_recover_compact_ok_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_open(&dbfile_new, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile_new, &db_new, &kvs_config);
    status = fdb_set_log_callback(db_new, logCallbackFunc,
                                  (void *) "auto_recover_compact_ok_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert first two documents
    for (i=0;i<2;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove second doc
    fdb_doc_create(&rdoc,
                   doc[1]->key,
                   doc[1]->keylen,
                   doc[1]->meta,
                   doc[1]->metalen,
                   nullptr,
                   0);
    rdoc->deleted = true;
    fdb_set(db, rdoc);
    fdb_doc_free(rdoc);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // perform compaction using one handle
    fdb_compact(dbfile, (char *) "./compact_test2");

    // save the old file after compaction is done ..
    TEST_CHK(copy_path("compact_test1", "compact_test11"));

    // now insert third doc: it should go to the newly compacted file.
    test_format_buf(keybuf, "key{}", i);
    test_format_buf(metabuf, "meta{}", i);
    test_format_buf(bodybuf, "body{}", i);
    fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
        (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
    fdb_set(db, doc[i]);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // close both the db files ...
    fdb_kvs_close(db);
    fdb_kvs_close(db_new);
    fdb_close(dbfile);
    fdb_close(dbfile_new);

    // The original file is removed in the background after it is closed
    // (by name on Windows), so the rename below may fail or the renamed
    // file may get removed while the removal is pending. Shut down to
    // complete the pending removal.
    fdb_shutdown();

    // restore the old file after close is done ..
    TEST_CHK(move_path("compact_test11", "compact_test1"));

    // now open the old saved compacted file, it should automatically recover
    // and use the new file since compaction was done successfully
    fdb_open(&dbfile_new, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile_new, &db_new, &kvs_config);
    status = fdb_set_log_callback(db_new, logCallbackFunc,
                                  (void *) "auto_recover_compact_ok_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve documents using the old handle and expect all 3 docs
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db_new, rdoc);

        if (i != 1) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        }else{
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
    }
    // check this handle's filename it should point to newly compacted file
    fdb_file_info info;
    fdb_get_file_info(dbfile_new, &info);
    TEST_CHK(!strcmp("./compact_test2", info.filename));

    // close the file
    fdb_kvs_close(db_new);
    fdb_close(dbfile_new);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("auto recovery after compaction test");
}

void unlink_after_compaction_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db, *snap;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status s;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    s = fdb_set_log_callback(db, logCallbackFunc,
                             (void *) "unlink_after_compaction_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // set docs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // create a snapshot
    s = fdb_snapshot_open(db, &snap, n);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // compaction
    s = fdb_compact(dbfile, "./compact_test2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // retrieve check on the new file
    for (i=0;i<n;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        s = fdb_get(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(rdoc);
    }

    // the old file should not be seen by user level application (Windows
    // can't remove a file while it is open, so it is still there)
#ifndef _WIN32
    TEST_CHK(!std::filesystem::exists("./compact_test1"));
#endif

    // retrieve check on the old file (snapshot)
    for (i=0;i<n;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        s = fdb_get(snap, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(rdoc);
    }

    fdb_close(dbfile);

    fdb_shutdown();
    for (i=0; i<n; ++i){
        fdb_doc_free(doc[i]);
    }

    TEST_RESULT("unlink after compaction test");
}

void db_compact_overwrite()
{
    TEST_INIT();

    int i;
    int n = 30;
    fdb_file_handle *dbfile, *dbfile2;
    fdb_kvs_handle *db, *db2;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    std::vector<fdb_doc*> doc2_storage(2 * n);
    fdb_doc** doc2 = doc2_storage.data();
    fdb_doc *rdoc;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_info kvs_info;
    fdb_kvs_config kvs_config;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // write to db1
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // Open the empty db with future compact name
    fdb_open(&dbfile2, "./compact_test1.1", &fconfig);
    fdb_kvs_open(dbfile2, &db2, nullptr, &kvs_config);
    status = fdb_set_log_callback(db2, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // write to db2
    for (i=0;i < 2*n;++i){
        test_format_buf(keybuf, "k2ey{}", i);
        test_format_buf(metabuf, "m2eta{}", i);
        test_format_buf(bodybuf, "b2ody{}", i);
        fdb_doc_create(&doc2[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db2, doc2[i]);
    }
    fdb_commit(dbfile2, FDB_COMMIT_NORMAL);


    // verify db2 seqnum and close
    fdb_get_kvs_info(db2, &kvs_info);
    TEST_CHK_EQ(2 * n, kvs_info.last_seqnum);
    fdb_kvs_close(db2);
    fdb_close(dbfile2);

    // compact db1
    status = fdb_compact(dbfile, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close db1
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen db1
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // read db1
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(!memcmp(rdoc->meta, doc[i]->meta, rdoc->metalen));
        TEST_CHK(!memcmp(rdoc->body, doc[i]->body, rdoc->bodylen));
        // free result document
        fdb_doc_free(rdoc);
    }

    // reopen db2
    fdb_open(&dbfile2, "./compact_test1.1", &fconfig);
    fdb_kvs_open(dbfile2, &db2, nullptr, &kvs_config);
    status = fdb_set_log_callback(db2, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_get_kvs_info(db2, &kvs_info);
    TEST_CHK_EQ(2 * n, kvs_info.last_seqnum);

    // read db2
    for (i=0;i<2*n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc2[i]->key, doc2[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db2, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(!memcmp(rdoc->meta, doc2[i]->meta, rdoc->metalen));
        TEST_CHK(!memcmp(rdoc->body, doc2[i]->body, rdoc->bodylen));
        // free result document
        fdb_doc_free(rdoc);
    }

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
        fdb_doc_free(doc2[i]);
    }
    for (i=n;i<2*n;++i){
        fdb_doc_free(doc2[i]);
    }

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_kvs_close(db2);
    fdb_close(dbfile2);


    fdb_shutdown();
    TEST_RESULT("compact overwrite");
}

void *db_compact_during_doc_delete(void *args)
{

    TEST_INIT();

    int i;
    int n = 100;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    fdb_kvs_info kvs_info;
    std::thread tid;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    char keybuf[256], metabuf[256], bodybuf[256];

    // init dbfile
    kvs_config = fdb_get_default_kvs_config();
    fconfig = fdb_get_default_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.compaction_threshold = 0;

    if (args == nullptr) { // parent

        remove_files_with_prefix("compact_test");

        status = fdb_open(&dbfile, "./compact_test1", &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // insert documents
        for (i=0;i<n;++i){
            test_format_buf(keybuf, "key{}", i);
            test_format_buf(metabuf, "meta{}", i);
            test_format_buf(bodybuf, "body{}", i);
            fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
                (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
            fdb_set(db, doc[i]);
        }

        fdb_commit(dbfile, FDB_COMMIT_NORMAL);
        // verify no docs remaining
        fdb_get_kvs_info(db, &kvs_info);
        TEST_CHK(kvs_info.doc_count == (uint64_t)n);

        // start deleting docs
        for (i=0;i<n;++i){
            fdb_del(db, doc[i]);
            if (i == n/2){
                // compact half-way
                tid = std::thread(db_compact_during_doc_delete, (void*)dbfile);
            }
        }

        // join compactor
        tid.join();

        fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

        // verify no docs remaining
        fdb_get_kvs_info(db, &kvs_info);
        TEST_CHK(kvs_info.doc_count == 0);

        // reopen
        fdb_kvs_close(db);
        fdb_close(dbfile);
        status = fdb_open(&dbfile, "./compact_test1", &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        fdb_get_kvs_info(db, &kvs_info);
        TEST_CHK(kvs_info.doc_count == 0);

        // cleanup
        for (i=0;i<n;++i){
            fdb_doc_free(doc[i]);
        }
        fdb_kvs_close(db);
        fdb_close(dbfile);
        fdb_shutdown();

        TEST_RESULT("multi thread client shutdown");
        return nullptr;
    }

    // compaction thread enters here //
    status = fdb_open(&dbfile, "./compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_compact(dbfile, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_close(dbfile);

    // shutdown
    return nullptr;
}

void compaction_daemon_test(size_t time_sec)
{
    TEST_INIT();

    int i;
    int n = 10000;
    int compaction_threshold = 30;
    int escape = 0;
    fdb_file_handle *dbfile, *dbfile_less, *dbfile_non, *dbfile_manual, *dbfile_new;
    fdb_kvs_handle *db, *db_less, *db_non, *db_manual;
    fdb_kvs_handle *snapshot;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_file_info info;
    fdb_status status;
    std::chrono::steady_clock::time_point ts_begin;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_mode = FDB_COMPACTION_AUTO;
    fconfig.compaction_threshold = compaction_threshold;
    fconfig.compactor_sleep_duration = 1; // for quick test

    fconfig.num_compactor_threads = 0;
    status = fdb_open(&dbfile, "compact_test", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_CONFIG, status);

    fconfig.num_compactor_threads = DEFAULT_NUM_COMPACTOR_THREADS;
    // open db
    fdb_open(&dbfile, "compact_test", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_daemon_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // insert documents
    printf("Initialize..\n");
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:04d}", i);
        test_format_buf(metabuf, "meta{:04d}", i);
        test_format_buf(bodybuf, "body{:04d}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf)+1,
            (void*)metabuf, strlen(metabuf)+1, (void*)bodybuf, strlen(bodybuf)+1);
        fdb_set(db, doc[i]);
    }
    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    // close db file
    fdb_close(dbfile);

    // ---- basic retrieve test ------------------------
    // reopen db file
    status = fdb_open(&dbfile, "compact_test", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_daemon_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // check db filename
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(!strcmp(info.filename, "compact_test"));

    // retrieve documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:04d}", i);
        fdb_doc_create(&rdoc,
                       (void*)keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       nullptr,
                       0);
        status = fdb_get(db, rdoc);
        //printf("%s %s\n", rdoc->key, rdoc->body);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
    }

    // create a snapshot
    status = fdb_snapshot_open(db, &snapshot, n);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // close snapshot
    fdb_kvs_close(snapshot);

    // close db file
    fdb_close(dbfile);

    // ---- handling when metafile is removed ------------
    // remove meta file
    remove_path("compact_test.meta");
    // reopen db file
    status = fdb_open(&dbfile, "compact_test", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_daemon_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // retrieve documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:04d}", i);
        fdb_doc_create(&rdoc,
                       (void*)keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       nullptr,
                       0);
        status = fdb_get(db, rdoc);
        //printf("%s %s\n", rdoc->key, rdoc->body);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
    }
    // close db file
    fdb_close(dbfile);

    // ---- handling when metafile points to non-exist file ------------
    // remove meta file
    TEST_CHK(move_path("compact_test.0", "compact_test.23"));
    // reopen db file
    status = fdb_open(&dbfile, "compact_test", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_daemon_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // retrieve documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:04d}", i);
        fdb_doc_create(&rdoc,
                       (void*)keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       nullptr,
                       0);
        status = fdb_get(db, rdoc);
        //printf("%s %s\n", rdoc->key, rdoc->body);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
    }
    // close db file
    fdb_close(dbfile);

    // ---- compaction daemon test -------------------
    // db: DB instance to be compacted
    // db_less: DB instance to be compacted but with much lower update throughput
    // db_non: DB instance not to be compacted (auto compaction with threshold = 0)
    // db_manual: DB instance not to be compacted (manual compaction)

    // open & create db_less, db_non and db_manual
    status = fdb_open(&dbfile_less, "compact_test_less", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile_less, &db_less, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fconfig.compaction_threshold = 0;
    status = fdb_open(&dbfile_non, "compact_test_non", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile_non, &db_non, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fconfig.compaction_mode = FDB_COMPACTION_MANUAL;
    status = fdb_open(&dbfile_manual, "compact_test_manual", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile_manual, &db_manual, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // reopen db file
    fconfig.compaction_threshold = 30;
    fconfig.compaction_mode = FDB_COMPACTION_AUTO;
    status = fdb_open(&dbfile, "compact_test", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "compaction_daemon_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // continuously update documents
    printf("wait for %d seconds..\n", (int)time_sec);
    ts_begin = std::chrono::steady_clock::now();
    while (!escape) {
        for (i=0;i<n;++i){
            // update db
            fdb_set(db, doc[i]);
            fdb_commit(dbfile, FDB_COMMIT_NORMAL);

            // update db_less (1/100 throughput)
            if (i%100 == 0){
                fdb_set(db_less, doc[i]);
                fdb_commit(dbfile_less, FDB_COMMIT_NORMAL);
            }

            // update db_non
            fdb_set(db_non, doc[i]);
            fdb_commit(dbfile_non, FDB_COMMIT_NORMAL);

            // update db_manual
            fdb_set(db_manual, doc[i]);
            fdb_commit(dbfile_manual, FDB_COMMIT_NORMAL);

            if (test_elapsed_seconds(ts_begin) >= time_sec) {
                escape = 1;
                break;
            }
        }
    }

    // Change the compaction interval to 60 secs.
    status = fdb_set_daemon_compaction_interval(dbfile, 60);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // Change the compaction interval back to 1 sec.
    status = fdb_set_daemon_compaction_interval(dbfile, 1);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // perform manual compaction of auto-compact file
    status = fdb_compact(dbfile_non, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // perform manual compaction of manual-compact file
    status = fdb_compact(dbfile_manual, "compact_test_manual_compacted");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // open compact_test_manual_compacted using new db handle
    fconfig.compaction_mode = FDB_COMPACTION_MANUAL;
    status = fdb_open(&dbfile_new, "compact_test_manual_compacted", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // try to switch compaction mode
    status = fdb_switch_compaction_mode(dbfile_manual, FDB_COMPACTION_AUTO, 30);
    TEST_CHK_EQ(FDB_RESULT_FILE_IS_BUSY, status);

    // close db_new
    status = fdb_close(dbfile_new);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // switch compaction mode of 'db_manual' from MANUAL to AUTO
    status = fdb_switch_compaction_mode(dbfile_manual, FDB_COMPACTION_AUTO, 10);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // change compaction value
    status = fdb_switch_compaction_mode(dbfile_manual, FDB_COMPACTION_AUTO, 30);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close and open with auto-compact option
    status = fdb_close(dbfile_manual);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fconfig.compaction_mode = FDB_COMPACTION_AUTO;
    status = fdb_open(&dbfile_manual, "compact_test_manual_compacted", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // switch compaction mode of 'db_non' from AUTO to MANUAL
    status = fdb_switch_compaction_mode(dbfile_non, FDB_COMPACTION_MANUAL, 0);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close and open with manual-compact option
    status = fdb_close(dbfile_non);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fconfig.compaction_mode = FDB_COMPACTION_MANUAL;
    status = fdb_open(&dbfile_non, "compact_test_non", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Now perform one manual compaction on compact_test_non
    fdb_compact(dbfile_non, "compact_test_non.manual");

    // close all db files except compact_test_non
    fdb_close(dbfile);
    fdb_close(dbfile_less);
    fdb_close(dbfile_manual);

    // open manual compact file (compact_test_non) using auto compact mode
    fconfig.compaction_mode = FDB_COMPACTION_AUTO;
    status = fdb_open(&dbfile, "compact_test_non.manual", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_COMPACTION_MODE, status);

    // Attempt to destroy manual compact file using auto compact mode
    status = fdb_destroy("compact_test_non.manual", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_COMPACTION_MODE, status);

    // open auto copmact file (compact_test_manual_compacted) using manual compact mode
    fconfig.compaction_mode = FDB_COMPACTION_MANUAL;
    status = fdb_open(&dbfile, "compact_test_manual_compacted", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_COMPACTION_MODE, status);

    // Attempt to destroy auto copmact file using manual compact mode
    status = fdb_destroy("compact_test_manual_compacted", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_COMPACTION_MODE, status);

    // DESTROY auto copmact file with correct mode
    fconfig.compaction_mode = FDB_COMPACTION_AUTO;
    status = fdb_destroy("compact_test_manual_compacted", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // DESTROY manual compacted file with past version open!
    fconfig.compaction_mode = FDB_COMPACTION_MANUAL;
    status = fdb_destroy("compact_test_non.manual", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_FILE_IS_BUSY, status);
    fdb_close(dbfile_non);

    // Simulate a database crash by doing a premature shutdown
    // Note that db_non was never closed properly
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_destroy("compact_test_non.manual", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Attempt to read-only auto compacted and destroyed file
    fconfig.flags = FDB_OPEN_FLAG_RDONLY;
    status = fdb_open(&dbfile, "./compact_test_manual_compacted", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);

    status = fdb_open(&dbfile, "./compact_test_manual_compacted.meta", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);

    // Attempt to read-only past version of manually compacted destroyed file
    status = fdb_open(&dbfile, "compact_test_non", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);

    // Attempt to read-only current version of manually compacted destroyed file
    status = fdb_open(&dbfile, "compact_test_non.manual", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("compaction daemon test");
}

// MB-13117
void auto_compaction_with_concurrent_insert_test(size_t t_limit)
{
    TEST_INIT();

    int i;
    fdb_file_handle *file;
    fdb_kvs_handle *kvs;
    fdb_status status;
    fdb_config config;
    fdb_kvs_config kvs_config;
    std::chrono::steady_clock::time_point ts_begin;

    remove_files_with_prefix("compact_test");

    // Open Database File
    config = fdb_get_default_config();
    config.compaction_mode=FDB_COMPACTION_AUTO;
    config.compactor_sleep_duration = 1;
    status = fdb_open(&file, "compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Open KV Store
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_kvs_open_default(file, &kvs, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    ts_begin = std::chrono::steady_clock::now();
    printf("wait for %d seconds..\n", (int)t_limit);

    // Several kv pairs
    for(i=0;i<100000;i++) {
        char str[15];
        test_format_buf(str, "{}", i);
        status = fdb_set_kv(kvs, str, strlen(str), (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // Commit
        status = fdb_commit(file, FDB_COMMIT_NORMAL);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        if (test_elapsed_seconds(ts_begin) >= t_limit) {
            break;
        }
    }

    status = fdb_close(file);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_RESULT("auto compaction with concurrent insert test");
}

// lexicographically compares two variable-length binary streams
static int _compact_test_keycmp(void *key1, size_t keylen1,
                                void *key2, size_t keylen2)
{
    if (keylen1 == keylen2) {
        return memcmp(key1, key2, keylen1);
    }else {
        size_t len = std::min(keylen1, keylen2);
        int cmp = memcmp(key1, key2, len);
        if (cmp != 0) return cmp;
        else {
            return ((int)keylen1 - (int)keylen2);
        }
    }
}

void auto_compaction_with_custom_cmp_function()
{
    TEST_INIT();

    int i, n = 10000;
    char keybuf[256], bodybuf[256];
    uint64_t max_filesize = 0;
    fdb_file_handle *file;
    fdb_kvs_handle *db1, *db2, *db3;
    fdb_status status;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_file_info file_info;
    char* kvs_names[] = {nullptr};
    fdb_custom_cmp_variable functions[] = {_compact_test_keycmp};

    remove_files_with_prefix("compact_test");

    // Open Database File
    config = fdb_get_default_config();
    config.wal_threshold = 4096; // reset WAL threshold for correct file size estimation
    config.compaction_mode=FDB_COMPACTION_AUTO;
    config.compactor_sleep_duration = 1;
    config.compaction_threshold = 10;
    status = fdb_open_custom_cmp(&file, "compact_test", &config,
                                 1, kvs_names, functions);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Open 2 KV Stores
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_kvs_open_default(file, &db1, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(file, &db2, "db", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // initial load
    for(i=0;i<n;i++) {
        test_format_buf(keybuf, "key{:06d}", i);
        test_format_buf(bodybuf, "body{:06d}", i);
        status = fdb_set_kv(db1, keybuf, strlen(keybuf),
                                 bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_set_kv(db2, keybuf, strlen(keybuf),
                                 bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // create one more KVS using custom cmp
    // it doesn't exist on the initial cmp_func list
    kvs_config.custom_cmp = _compact_test_keycmp;
    status = fdb_kvs_open(file, &db3, "db_custom", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    i = 0;
    test_format_buf(keybuf, "key{:06d}", i);
    test_format_buf(bodybuf, "body{:06d}", i);
    status = fdb_set_kv(db3, keybuf, strlen(keybuf),
                             bodybuf, strlen(bodybuf));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Commit
    status = fdb_commit(file, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // update to trigger compaction
    for(i=0;i<n;i++) {
        test_format_buf(keybuf, "key{:06d}", i);
        test_format_buf(bodybuf, "body{:06d}", i);
        status = fdb_set_kv(db1, keybuf, strlen(keybuf),
                                 bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        status = fdb_get_file_info(file, &file_info);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        max_filesize = std::max(file_info.file_size, max_filesize);
    }
    // Commit
    status = fdb_commit(file, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_get_file_info(file, &file_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    max_filesize = std::max(file_info.file_size, max_filesize);

    printf("wait for daemon compaction completion... (max file size: %" _F64 ")\n", max_filesize);
    while (true) {
        sleep(1);

        status = fdb_get_file_info(file, &file_info);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (file_info.file_size < max_filesize) {
            break;
        }
    }
    // should be compacted
    TEST_CHK(file_info.file_size < max_filesize);

    status = fdb_close(file);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_RESULT("auto compaction with custom comparison function");
}

/**
 * Verify that a failed daemon compaction doesn't leave the file marked as
 * being compacted: the compactor thread must retry (and complete) the
 * compaction once the cause of the failure is gone.
 */
void auto_compaction_retry_after_failure_test() {
    TEST_INIT();

    int i, n = 10000;
    char keybuf[256], bodybuf[256];
    uint64_t max_filesize = 0;
    fdb_file_handle* file;
    fdb_kvs_handle* db;
    fdb_status status;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_file_info file_info;

    remove_files_with_prefix("compact_test");

    config = fdb_get_default_config();
    config.wal_threshold = 4096;
    config.compaction_mode = FDB_COMPACTION_AUTO;
    config.compactor_sleep_duration = 1;
    config.compaction_threshold = 10;
    status = fdb_open(&file, "compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_kvs_open_default(file, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Make the daemon compaction fail by making the (per test run)
    // directory read-only, so the new file can't be created.
    namespace fs = std::filesystem;
    const auto writable_perms = fs::status(".").permissions();
    fs::permissions(".",
                    fs::perms::owner_write | fs::perms::group_write |
                            fs::perms::others_write,
                    fs::perm_options::remove);
    if (FILE* probe = fopen("compact_test_probe", "w")) {
        // Running with privileges which ignore the permissions (root)
        fclose(probe);
        fs::permissions(".", writable_perms);
        fs::remove("compact_test_probe");
        fdb_kvs_close(db);
        fdb_close(file);
        fdb_shutdown();
        printf("skipping: can't make the directory read-only\n");
        return;
    }

    // initial load, then update everything to make the file fragmented
    for (int round = 0; round < 2; ++round) {
        for (i = 0; i < n; i++) {
            test_format_buf(keybuf, "key{:06d}", i);
            test_format_buf(bodybuf, "body{:06d}", i);
            status = fdb_set_kv(
                    db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
        status = fdb_commit(file, FDB_COMMIT_NORMAL);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_get_file_info(file, &file_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    max_filesize = file_info.file_size;

    // The compactor thread checks the files every 15 seconds; give it time
    // to attempt (and fail) the compaction.
    printf("wait for the daemon compaction to fail...\n");
    sleep(20);
    status = fdb_get_file_info(file, &file_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK_EQ(max_filesize, file_info.file_size);

    // Remove the obstacle: the next attempt must succeed.
    fs::permissions(".", writable_perms);
    printf("wait for daemon compaction completion...\n");
    bool compacted = false;
    for (int attempt = 0; attempt < 40 && !compacted; ++attempt) {
        sleep(1);
        status = fdb_get_file_info(file, &file_info);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        compacted = file_info.file_size < max_filesize;
    }
    TEST_CHK(compacted);

    status = fdb_close(file);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_RESULT("auto compaction retry after failure");
}

struct cb_upt_args {
    fdb_file_handle *file;
    fdb_kvs_handle *handle;
    fdb_kvs_handle *handle2;
    int ndocs;
    int nupdates;
    int done;
    int nmoves;
};

static fdb_compact_decision cb_upt(fdb_file_handle *fhandle,
                                   fdb_compaction_status status,
                                   const char *kv_name,
                                   fdb_doc *doc, uint64_t old_offset,
                                   uint64_t new_offset,
                                   void *ctx)
{
    TEST_INIT();
    cb_upt_args* args = (cb_upt_args*)ctx;
    (void) fhandle;
    (void) doc;
    (void) old_offset;
    (void) new_offset;

    if (status == FDB_CS_MOVE_DOC) {
        int i, j;
        int n = 10;
        char keybuf[256], bodybuf[256];
        char keystr[] = "new{:04d}";
        char valuestr[] = "new_body{:04d}";
        fdb_status s;
        args->nmoves++;
        if (args->nmoves > n/2 && !args->done) {
            // verify if the key is stripped off its prefix
            fdb_doc tdoc;
            memset(&tdoc, 0, sizeof(fdb_doc));
            tdoc.key = doc->key;
            tdoc.keylen = doc->keylen;
            s = fdb_get(args->handle, &tdoc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            free(tdoc.meta);
            free(tdoc.body);
            // insert new docs
            for (i=0;i<n/2;++i){
                test_format_runtime_buf(keybuf, keystr, i);
                test_format_runtime_buf(bodybuf, valuestr, i);
                s = fdb_set_kv(args->handle, keybuf, strlen(keybuf)+1,
                                             bodybuf, strlen(bodybuf)+1);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                s = fdb_commit(args->file, FDB_COMMIT_NORMAL);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

                for (j=0; j<=i; ++j){
                    void *v_out;
                    size_t vlen_out;
                    test_format_runtime_buf(keybuf, keystr, i);
                    test_format_runtime_buf(bodybuf, valuestr, i);
                    s = fdb_get_kv(args->handle2, keybuf, strlen(keybuf)+1,
                        &v_out, &vlen_out);
                    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                    fdb_free_block(v_out);
                }
            }
            args->done = 1;
        }
        if (args->nmoves > n && args->done == 1) {
            // the first phase is done. insert new docs.
            for (i=0;i<2;++i){
                test_format_buf(keybuf, "xxx{}", i);
                test_format_buf(bodybuf, "xxxvalue{}", i);
                s = fdb_set_kv(args->handle, keybuf, strlen(keybuf)+1,
                                             bodybuf, strlen(bodybuf)+1);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                s = fdb_commit(args->file, FDB_COMMIT_NORMAL);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            }
            args->done = 2;
        }
        if (args->nmoves == (n*3/2 + 2) && args->done == 2) {
            // during the second-second phase,
            // insert new docs, and do not commit.
            for (i=0;i<2;++i){
                test_format_buf(keybuf, "zzz{}", i);
                test_format_buf(bodybuf, "zzzvalue{}", i);
                s = fdb_set_kv(args->handle, keybuf, strlen(keybuf)+1,
                                             bodybuf, strlen(bodybuf)+1);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            }
            args->done = 3;
        }
        TEST_CMP(kv_name, "db", 2);
    }

    return 0;
}

void compaction_with_concurrent_update_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    char keybuf[256], bodybuf[256];
    fdb_file_handle *dbfile, *dbfile2, *dbfile3;
    fdb_kvs_handle *db, *db2, *db3;
    fdb_status s;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fdb_kvs_info info;
    fdb_seqnum_t seqnum;
    cb_upt_args cb_args;
    void *value;
    size_t valuelen;

    memset(&cb_args, 0x0, sizeof(cb_upt_args));
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_cb = cb_upt;
    fconfig.compaction_cb_ctx = &cb_args;
    fconfig.compaction_cb_mask = FDB_CS_BEGIN |
                                 FDB_CS_END | FDB_CS_MOVE_DOC;

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db, "db", &kvs_config);

    fdb_open(&dbfile2, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile2, &db2, "db", &kvs_config);
    fdb_open(&dbfile3, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile3, &db3, "db", &kvs_config);

    cb_args.file = dbfile2;
    cb_args.handle = db2;
    cb_args.handle2 = db3;

    // write docs & commit
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:04d}", i);
        test_format_buf(bodybuf, "body{:04d}", i);
        s = fdb_set_kv(db, keybuf, strlen(keybuf)+1,
                           bodybuf, strlen(bodybuf)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    cb_args.ndocs = n;
    cb_args.nupdates = 2;
    cb_args.nmoves = 0;

    s = fdb_compact(dbfile, "./compact_test2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // insert new docs after compaction
    for (i=n/2;i<n;++i){
        test_format_buf(keybuf, "new{:04d}", i);
        test_format_buf(bodybuf, "new_body{:04d}", i);
        s = fdb_set_kv(db2, keybuf, strlen(keybuf)+1,
                            bodybuf, strlen(bodybuf)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    // all interleaved docs should be retrieved
    // 1. inserted during the first phase of the compaction
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "new{:04d}", i);
        test_format_buf(bodybuf, "new_body{:04d}", i);
        s = fdb_get_kv(db2, keybuf, strlen(keybuf)+1,
                            &value, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        TEST_CMP(value, bodybuf, valuelen);
        fdb_free_block(value);
    }
    // 2. inserted during the second phase of the compaction
    for (i=0; i<2; ++i) {
        test_format_buf(keybuf, "xxx{}", i);
        test_format_buf(bodybuf, "xxxvalue{}", i);
        s = fdb_get_kv(db2, keybuf, strlen(keybuf)+1,
                            &value, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        TEST_CMP(value, bodybuf, valuelen);
        fdb_free_block(value);

        test_format_buf(keybuf, "zzz{}", i);
        test_format_buf(bodybuf, "zzzvalue{}", i);
        s = fdb_get_kv(db2, keybuf, strlen(keybuf)+1,
                            &value, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        TEST_CMP(value, bodybuf, valuelen);
        fdb_free_block(value);
    }

    fdb_close(dbfile2);
    fdb_close(dbfile3);

    s = fdb_get_kvs_info(db, &info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    seqnum = info.last_seqnum;

    cb_args.nmoves = 0;
    s = fdb_compact(dbfile, "./compact_test3");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_get_kvs_info(db, &info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    // No docs are inserted during the compaction.
    // Seqnum should be same.
    TEST_CHK(info.last_seqnum == seqnum);

    // insert the last document
    test_format_buf(keybuf, "last");
    test_format_buf(bodybuf, "last_value");
    s = fdb_set_kv(db, keybuf, strlen(keybuf)+1, bodybuf, strlen(bodybuf)+1);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compaction with concurrent update test");
}

static int compaction_del_cb(fdb_file_handle *fhandle,
                             fdb_compaction_status status,
                             const char *kv_name,
                             fdb_doc *doc, uint64_t old_offset,
                             uint64_t new_offset,
                             void *ctx)
{
    TEST_INIT();
    fdb_status s;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db = *(fdb_kvs_handle **)ctx;
    int i;
    int n = 10; // if changing this change caller function too
    char keybuf[256];
    (void) doc;
    (void) new_offset;
    (void) old_offset;

    if (status == FDB_CS_BEGIN) {
        TEST_CHK(false);
    } else if (status == FDB_CS_END) {
        TEST_CHK(!kv_name);
        if (db) { // At end of first phase, mutate more docs...
            s = fdb_open(&dbfile, "./compact_test1", &fhandle->root->config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            fdb_kvs_open_default(dbfile, &db, &db->kvs_config);
            for (i = 0; i < n; ++i){
                test_format_buf(keybuf, "key{}", i);
                s = fdb_del_kv(db, keybuf, strlen(keybuf));
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            }
            // Now insert and delete a bunch of keys (all in WAL)
            for (i = 0; i < n; ++i){
                test_format_buf(keybuf, "KEY{}", i);
                s = fdb_set_kv(db, keybuf, strlen(keybuf), nullptr, 0);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                s = fdb_del_kv(db, keybuf, strlen(keybuf));
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            }
            test_format_buf(keybuf, "key{}", i);
            s = fdb_set_kv(db, keybuf, strlen(keybuf), nullptr, 0);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            fdb_close(dbfile);
            *(fdb_kvs_handle**)ctx = nullptr; // Don't run in 2nd, 3rd phases
        }
    } else if (status == FDB_CS_FLUSH_WAL) {
        TEST_CHK(false);
    } else if (status == FDB_CS_MOVE_DOC) {
        TEST_CHK(false);
    } else { // FDB_CS_BATCH_MOVE
        TEST_CHK(false);
    }
    return 0;
}

void compact_deleted_doc_test()
{
    TEST_INIT();
    int i;
    int n = 10; // if changing this change the callback too
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db, *cb_db;
    fdb_doc *rdoc;
    fdb_status s;
    char keybuf[256];
    void *value;
    size_t valuelen;

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.multi_kv_instances = false;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    fconfig.compaction_cb = compaction_del_cb;
    fconfig.compaction_cb_ctx = &cb_db;
    fconfig.compaction_cb_mask = FDB_CS_END;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    cb_db = db;

    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        s = fdb_set_kv(db, keybuf, strlen(keybuf),
                            (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // At end of phase 1, all documents get deleted
    s = fdb_compact(dbfile, "compact_test2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(dbfile->root->file->wal->get_num_flushable() == 0);

    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        fdb_doc_create(&rdoc, keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
        s = fdb_get_metaonly(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, s);
        fdb_doc_free(rdoc);
    }

    // documents inserted in the middle of phase 1 should be present
    test_format_buf(keybuf, "key{}", i);
    s = fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    fdb_free_block(value);

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact deleted doc test");
}

void compact_upto_twice_test()
{
    TEST_INIT();
    int i;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_snapshot_info_t *markers;
    fdb_status status;
    uint64_t num_markers;
    char keybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.block_reusing_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    for (i=0;i<10;++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf),
                            (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    }

    // compact upto twice with incrementing seqnums
    status = fdb_get_all_snap_markers(dbfile, &markers,
                                      &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_compact_upto(dbfile, nullptr, markers[num_markers - 1].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // compact upto
    status = fdb_get_all_snap_markers(dbfile, &markers,
                                      &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_compact_upto(dbfile, nullptr, markers[num_markers - 2].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact upto twice");
}

/**
 * Check the content of the KV store after compact_upto_deleted_docs_test()
 * compacted it: key0..key9 were deleted, key10..key29 exist.
 */
static void check_compact_upto_deleted_docs(fdb_kvs_handle* db,
                                            const char* when) {
    TEST_INIT();
    char keybuf[256];
    void* value;
    size_t valuelen;
    fdb_status status;

    for (int i = 0; i < 30; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);
        if (i < 10) {
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        } else {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            fdb_free_block(value);
        }
    }

    fdb_iterator* iterator;
    status = fdb_iterator_init(
            db, &iterator, nullptr, 0, nullptr, 0, FDB_ITR_NO_DELETES);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    int count = 0;
    do {
        fdb_doc* doc = nullptr;
        if (fdb_iterator_get(iterator, &doc) != FDB_RESULT_SUCCESS) {
            break;
        }
        ++count;
        fdb_doc_free(doc);
    } while (fdb_iterator_next(iterator) == FDB_RESULT_SUCCESS);
    fdb_iterator_close(iterator);
    TEST_CHK_EQ(20, count);

    fdb_kvs_info kvs_info;
    status = fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK_EQ(uint64_t(20), uint64_t(kvs_info.doc_count));

    TEST_RESULT(when);
}

/**
 * fdb_compact_upto() recreates the commit headers after the marker in the
 * new file, so a later fdb_compact_upto() may use one of those as its
 * marker, and then rebuilds the documents after it from the part of the
 * file written by the first compaction. Documents deleted there (with the
 * default purging interval of 0) must stay deleted.
 */
void compact_upto_deleted_docs_test() {
    TEST_INIT();
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    fdb_snapshot_info_t* markers;
    uint64_t num_markers;
    fdb_status status;
    char keybuf[256];

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;

    status = fdb_open(&dbfile, "./compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Commit 1 (seqnum 20): key0..key19
    for (int i = 0; i < 20; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf), (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // Commit 2: delete key0..key9
    for (int i = 0; i < 10; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_del_kv(db, keybuf, strlen(keybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // Commit 3: key20..key29
    for (int i = 20; i < 30; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf), (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Compact up to the marker of the given seqnum (the oldest one if
    // there are several)
    auto compact_upto_seqnum = [&](fdb_seqnum_t seqnum) {
        status = fdb_get_all_snap_markers(dbfile, &markers, &num_markers);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_snapshot_marker_t marker = 0;
        bool found = false;
        for (uint64_t i = 0; i < num_markers; ++i) {
            if (markers[i].num_kvs_markers > 0 &&
                markers[i].kvs_markers[0].seqnum == seqnum) {
                marker = markers[i].marker;
                found = true;
            }
        }
        TEST_CHK(found);
        status = fdb_compact_upto(dbfile, nullptr, marker);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_free_snap_markers(markers, num_markers);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    };

    // The first compaction moves the deletes of commit 2 (and recreates
    // the headers of commits 2 and 3) in the new file
    compact_upto_seqnum(20);
    check_compact_upto_deleted_docs(db, "compact upto deleted docs (first)");
    // The second compaction uses the header of commit 1 in the compacted
    // file as its marker
    compact_upto_seqnum(20);
    check_compact_upto_deleted_docs(db, "compact upto deleted docs (second)");

    // and the documents stay deleted after reopening the file
    fdb_kvs_close(db);
    fdb_close(dbfile);
    status = fdb_open(&dbfile, "./compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    check_compact_upto_deleted_docs(db, "compact upto deleted docs (reopen)");

    // Deleting the documents again (with the purging interval of 0 the
    // delete removes their tombstones from the index) doesn't change the
    // document count
    for (int i = 0; i < 10; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_del_kv(db, keybuf, strlen(keybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    check_compact_upto_deleted_docs(
            db, "compact upto deleted docs (deleted again)");

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact upto with deleted docs in the compacted part");
}

/**
 * Check that key0..key(num_keys - 1) of the KV store all exist.
 */
static void check_compact_upto_empty_marker(fdb_kvs_handle* db,
                                            int num_keys,
                                            const char* when) {
    TEST_INIT();
    char keybuf[256];
    void* value;
    size_t valuelen;

    for (int i = 0; i < num_keys; ++i) {
        test_format_buf(keybuf, "key{}", i);
        fdb_status status =
                fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (status == FDB_RESULT_SUCCESS) {
            fdb_free_block(value);
        }
    }

    fdb_kvs_info kvs_info;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_get_kvs_info(db, &kvs_info));
    TEST_CHK_EQ(uint64_t(num_keys), uint64_t(kvs_info.doc_count));

    TEST_RESULT(when);
}

/**
 * fdb_compact_upto() to a marker before the first document of the KV
 * store (the header written when the KV store was created) has no
 * documents to move up to the marker, and must still be able to move the
 * documents written after it, and the file must be writable afterwards.
 */
void compact_upto_empty_marker_test() {
    TEST_INIT();
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    fdb_snapshot_info_t* markers;
    uint64_t num_markers;
    fdb_status status;
    char keybuf[256];

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    status = fdb_open(&dbfile, "./compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // Creating the KV store writes a header where its seqnum is 0
    status = fdb_kvs_open(dbfile, &db, "kv1", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Two commits of 100 documents each
    for (int i = 0; i < 200; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf), (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (i % 100 == 99) {
            status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    // Compact up to the oldest marker, before the first document
    status = fdb_get_all_snap_markers(dbfile, &markers, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(num_markers >= 3);
    const auto& oldest = markers[num_markers - 1];
    bool empty = false;
    for (int64_t i = 0; i < oldest.num_kvs_markers; ++i) {
        if (oldest.kvs_markers[i].kv_store_name &&
            strcmp(oldest.kvs_markers[i].kv_store_name, "kv1") == 0) {
            empty = oldest.kvs_markers[i].seqnum == 0;
        }
    }
    TEST_CHK(empty);
    status = fdb_compact_upto(dbfile, nullptr, oldest.marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    check_compact_upto_empty_marker(db, 200, "compact upto empty marker");

    // The compacted file can be updated
    for (int i = 200; i < 300; ++i) {
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf), (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    check_compact_upto_empty_marker(
            db, 300, "compact upto empty marker (update)");

    // and contains all the documents after reopening it
    fdb_kvs_close(db);
    fdb_close(dbfile);
    status = fdb_open(&dbfile, "./compact_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, "kv1", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    check_compact_upto_empty_marker(
            db, 300, "compact upto empty marker (reopen)");

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact upto a marker before the first document");
}

/**
 * Set key0..key(num_keys - 1) of the KV store to the given value.
 */
static void set_compact_upto_rollback_docs(fdb_kvs_handle* db,
                                           int num_keys,
                                           const char* value) {
    TEST_INIT();
    char keybuf[256];
    for (int i = 0; i < num_keys; ++i) {
        test_format_buf(keybuf, "key{}", i);
        TEST_CHK_EQ(
                FDB_RESULT_SUCCESS,
                fdb_set_kv(db, keybuf, strlen(keybuf), value, strlen(value)));
    }
}

/**
 * Check that the KV store contains key0..key(num_keys - 1) with the given
 * value and nothing else.
 */
static void check_compact_upto_rollback_docs(fdb_kvs_handle* db,
                                             int num_keys,
                                             const char* expected,
                                             const char* when) {
    TEST_INIT();
    char keybuf[256];
    void* value;
    size_t valuelen;

    for (int i = 0; i < 20; ++i) {
        test_format_buf(keybuf, "key{}", i);
        fdb_status status =
                fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);
        if (i >= num_keys) {
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
            continue;
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (status == FDB_RESULT_SUCCESS) {
            TEST_CHK_EQ(std::string(expected),
                        std::string((char*)value, valuelen));
            fdb_free_block(value);
        }
    }

    fdb_kvs_info kvs_info;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_get_kvs_info(db, &kvs_info));
    TEST_CHK_EQ(uint64_t(num_keys), uint64_t(kvs_info.doc_count));

    TEST_RESULT(when);
}

/**
 * Compact up to the oldest snapshot marker where the KV store has the
 * given sequence number.
 */
static fdb_status compact_upto_rollback_seqnum(fdb_file_handle* dbfile,
                                               const char* kvs_name,
                                               fdb_seqnum_t seqnum) {
    TEST_INIT();
    fdb_snapshot_info_t* markers;
    uint64_t num_markers;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_get_all_snap_markers(dbfile, &markers, &num_markers));
    fdb_snapshot_marker_t marker = 0;
    bool found = false;
    for (uint64_t i = 0; i < num_markers; ++i) {
        for (int64_t k = 0; k < markers[i].num_kvs_markers; ++k) {
            const char* name = markers[i].kvs_markers[k].kv_store_name;
            bool same = kvs_name ? (name && strcmp(name, kvs_name) == 0)
                                 : name == nullptr;
            if (same && markers[i].kvs_markers[k].seqnum == seqnum) {
                marker = markers[i].marker;
                found = true;
            }
        }
    }
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_free_snap_markers(markers, num_markers));
    TEST_CHK(found);
    return fdb_compact_upto(dbfile, nullptr, marker);
}

/**
 * fdb_rollback() of a KV store doesn't remove the rolled back documents
 * from the file, so fdb_compact_upto() to a snapshot marker before the
 * rollback must not move them to the new file (they used to come back
 * after the compaction).
 *
 * @param kvs_name The KV store to use (nullptr for the default one).
 */
static void compact_upto_after_rollback_test(const char* kvs_name) {
    TEST_INIT();
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    fdb_status status;

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    const auto open = [&]() {
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_open(&dbfile, "./compact_test1", &fconfig));
        if (kvs_name) {
            status = fdb_kvs_open(dbfile, &db, kvs_name, &kvs_config);
        } else {
            status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    };
    const auto commit = [&]() {
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    };
    open();

    // Rollback to a snapshot: seqnum 10 (commit 1) is round1, seqnum 20
    // (commit 2) is round2, which is rolled back
    set_compact_upto_rollback_docs(db, 10, "round1");
    commit();
    set_compact_upto_rollback_docs(db, 10, "round2");
    commit();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_rollback(&db, 10));
    commit();
    check_compact_upto_rollback_docs(
            db, 10, "round1", "compact upto after rollback (before)");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                compact_upto_rollback_seqnum(dbfile, kvs_name, 10));
    check_compact_upto_rollback_docs(
            db, 10, "round1", "compact upto after rollback");

    // Rollback to zero, after which the KV store gets new documents:
    // compact up to the marker of commit 1 again (its copy in the new file)
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_rollback(&db, 0));
    commit();
    set_compact_upto_rollback_docs(db, 5, "round3");
    commit();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                compact_upto_rollback_seqnum(dbfile, kvs_name, 10));
    check_compact_upto_rollback_docs(
            db, 5, "round3", "compact upto after rollback to zero");

    // and the content is the same after reopening the file
    fdb_kvs_close(db);
    fdb_close(dbfile);
    open();
    check_compact_upto_rollback_docs(
            db, 5, "round3", "compact upto after rollback (reopen)");

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT(kvs_name ? "compact upto after rollback (KV store)"
                         : "compact upto after rollback (default KV store)");
}

/**
 * fdb_compact_upto() can't compact up to a snapshot marker if a KV store
 * was rolled back after the marker to a snapshot older than the marker:
 * the new file doesn't contain that snapshot. It must fail (instead of
 * keeping the rolled back documents), and the file must still be usable.
 */
static void compact_upto_rollback_before_marker_test() {
    TEST_INIT();
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "./compact_test1", &fconfig));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open(dbfile, &db, "kv1", &kvs_config));

    // seqnum 10 (commit 1), 20 (commit 2), 30 (commit 3)
    for (const char* round : {"round1", "round2", "round3"}) {
        set_compact_upto_rollback_docs(db, 10, round);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    }
    // roll back to commit 1, and compact up to commit 2
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_rollback(&db, 10));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    TEST_CHK_EQ(FDB_RESULT_COMPACTION_FAIL,
                compact_upto_rollback_seqnum(dbfile, "kv1", 20));
    check_compact_upto_rollback_docs(
            db, 10, "round1", "compact upto rollback before marker");

    // the file can still be updated and compacted
    set_compact_upto_rollback_docs(db, 15, "round4");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_compact(dbfile, "./compact_test2"));
    check_compact_upto_rollback_docs(
            db, 15, "round4", "compact upto rollback before marker (after)");

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact upto with a rollback to before the marker");
}

/**
 * Roll a KV store back through a file handle on a file which was compacted
 * through another file handle (as the secondary indexer does): the
 * rollback must be applied to the new file (it used to be committed to the
 * old file, and had no effect).
 *
 * @param kvs_name The KV store to use (nullptr for the default one).
 */
static void rollback_after_compaction_by_other_handle_test(
        const char* kvs_name) {
    TEST_INIT();
    fdb_file_handle* dbfile;
    fdb_file_handle* compact_file;
    fdb_kvs_handle* db;

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "./compact_test1", &fconfig));
    if (kvs_name) {
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_kvs_open(dbfile, &db, kvs_name, &kvs_config));
    } else {
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_kvs_open_default(dbfile, &db, &kvs_config));
    }
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&compact_file, "./compact_test1", &fconfig));

    // seqnum 10 (commit 1) is round1, seqnum 20 (commit 2) round2
    set_compact_upto_rollback_docs(db, 10, "round1");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    set_compact_upto_rollback_docs(db, 10, "round2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));

    // compact through the other file handle, and roll back through the
    // (not yet reopened) first one
    fdb_snapshot_info_t* markers;
    uint64_t num_markers;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_get_all_snap_markers(compact_file, &markers, &num_markers));
    TEST_CHK(num_markers > 1);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_compact_upto(compact_file,
                                 "./compact_test2",
                                 markers[num_markers - 1].marker));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_free_snap_markers(markers, num_markers));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_rollback(&db, 10));
    check_compact_upto_rollback_docs(
            db, 10, "round1", "rollback after compaction by other handle");

    fdb_file_info info;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_get_file_info(dbfile, &info));
    TEST_CHK_EQ(std::string("./compact_test2"), std::string(info.filename));

    // the rollback is persisted
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    fdb_kvs_close(db);
    fdb_close(compact_file);
    fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "./compact_test2", &fconfig));
    if (kvs_name) {
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_kvs_open(dbfile, &db, kvs_name, &kvs_config));
    } else {
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_kvs_open_default(dbfile, &db, &kvs_config));
    }
    check_compact_upto_rollback_docs(
            db,
            10,
            "round1",
            "rollback after compaction by other handle (reopen)");

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT(kvs_name ? "rollback after compaction by other handle (KV "
                           "store)"
                         : "rollback after compaction by other handle "
                           "(default KV store)");
}

/** Set by cancelled_compaction_cb() when the compaction moves documents. */
static std::atomic<bool> cancelled_compaction_moving{false};

/**
 * Compaction callback for rollback_after_cancelled_compaction_test(): holds
 * the compaction at its first moved document, so it can be cancelled.
 */
static fdb_compact_decision cancelled_compaction_cb(
        fdb_file_handle*,
        fdb_compaction_status status,
        const char*,
        fdb_doc*,
        uint64_t,
        uint64_t,
        void*) {
    if (status == FDB_CS_MOVE_DOC &&
        !cancelled_compaction_moving.exchange(true)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    return FDB_CS_KEEP_DOC;
}

/**
 * Roll back after a cancelled fdb_compact_upto() to the latest commit:
 * the newest header with its sequence number is the one the compaction
 * wrote to the old file to name the new file. The rollback must stay on
 * the old file (it used to take over the file of the cancelled compaction
 * as the result of an interrupted compaction, losing the documents which
 * hadn't been moved yet).
 */
static void rollback_after_cancelled_compaction_test() {
    TEST_INIT();
    fdb_file_handle* dbfile;
    fdb_file_handle* compact_file;
    fdb_kvs_handle* db;

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fdb_config compact_config = fconfig;
    compact_config.compaction_cb = cancelled_compaction_cb;
    compact_config.compaction_cb_mask = FDB_CS_MOVE_DOC;
    compact_config.compaction_cb_ctx = nullptr;

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "./compact_test1", &fconfig));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open(dbfile, &db, "kv1", &kvs_config));
    set_compact_upto_rollback_docs(db, 20, "round1");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));
    set_compact_upto_rollback_docs(db, 20, "round2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&compact_file, "./compact_test1", &compact_config));
    fdb_snapshot_info_t* markers;
    uint64_t num_markers;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_get_all_snap_markers(compact_file, &markers, &num_markers));
    TEST_CHK(num_markers > 1);
    fdb_snapshot_marker_t marker = markers[num_markers - 1].marker;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_free_snap_markers(markers, num_markers));

    cancelled_compaction_moving = false;
    std::thread canceller([&]() {
        while (!cancelled_compaction_moving) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_cancel_compaction(compact_file));
    });
    fdb_status status =
            fdb_compact_upto(compact_file, "./compact_test2", marker);
    canceller.join();
    TEST_CHK_EQ(FDB_RESULT_COMPACTION_CANCELLATION, status);

    // roll back to the latest commit
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_rollback(&db, 40));
    fdb_file_info info;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_get_file_info(dbfile, &info));
    TEST_CHK_EQ(std::string("./compact_test1"), std::string(info.filename));
    check_compact_upto_rollback_docs(
            db, 20, "round2", "rollback after cancelled compaction");

    fdb_kvs_close(db);
    fdb_close(compact_file);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("rollback after cancelled compaction");
}

/** State shared with cancel_in_delta_phase_cb(). */
struct CancelInDeltaPhaseCtx {
    /** Writer handle used to add delta documents during the compaction. */
    fdb_file_handle* writer_file = nullptr;
    fdb_kvs_handle* writer = nullptr;
    /** Number of FDB_CS_END callbacks seen. */
    int ends = 0;
    /** Number of FDB_CS_BEGIN callbacks seen. */
    int begins = 0;
    /** Set when the delta phase starts, to make the canceller cancel. */
    std::atomic<bool> in_delta_phase{false};
};

/**
 * Compaction callback for cancel_in_delta_phase_test(): writes more
 * documents when the first phase ends (so there's delta to move), and
 * holds the delta phase at its start until it has been cancelled.
 */
static fdb_compact_decision cancel_in_delta_phase_cb(
        fdb_file_handle*,
        fdb_compaction_status status,
        const char*,
        fdb_doc*,
        uint64_t,
        uint64_t,
        void* ctx) {
    auto& state = *static_cast<CancelInDeltaPhaseCtx*>(ctx);
    if (status == FDB_CS_END && state.ends++ == 0) {
        set_compact_upto_rollback_docs(state.writer, 20, "delta");
        fdb_commit(state.writer_file, FDB_COMMIT_MANUAL_WAL_FLUSH);
    } else if (status == FDB_CS_BEGIN && state.begins++ == 1) {
        // second begin: the delta phase. fdb_cancel_compaction() blocks
        // until the compaction stops, so it's called from another thread;
        // give it time to request the cancellation.
        state.in_delta_phase = true;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    return FDB_CS_KEEP_DOC;
}

/**
 * Cancel a compaction while it moves the delta documents. The compaction
 * temporarily replaces the log callback of the handle's DocioHandle with
 * a local one, and used to return without restoring it, leaving the
 * handle with a dangling log callback.
 */
static void cancel_in_delta_phase_test() {
    TEST_INIT();
    fdb_file_handle* compact_file;
    CancelInDeltaPhaseCtx state;

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fdb_config compact_config = fconfig;
    compact_config.compaction_cb = cancel_in_delta_phase_cb;
    compact_config.compaction_cb_mask = FDB_CS_BEGIN | FDB_CS_END;
    compact_config.compaction_cb_ctx = &state;

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&state.writer_file, "./compact_test1", &fconfig));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open_default(
                        state.writer_file, &state.writer, &kvs_config));
    set_compact_upto_rollback_docs(state.writer, 20, "initial");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(state.writer_file, FDB_COMMIT_MANUAL_WAL_FLUSH));

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&compact_file, "./compact_test1", &compact_config));
    fdb_kvs_handle* root = compact_file->root;
    ErrLogCallback* const original_cb = root->dhandle->get_log_callback();

    std::thread canceller([&]() {
        while (!state.in_delta_phase) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_cancel_compaction(compact_file));
    });
    fdb_status status = fdb_compact(compact_file, "./compact_test2");
    canceller.join();
    TEST_CHK_EQ(FDB_RESULT_COMPACTION_CANCELLATION, status);
    TEST_CHK(state.in_delta_phase);

    // The log callback must have been restored
    TEST_CHK(original_cb == root->dhandle->get_log_callback());

    check_compact_upto_rollback_docs(
            state.writer, 20, "delta", "cancel in delta phase");

    fdb_close(compact_file);
    fdb_close(state.writer_file);
    fdb_shutdown();
    TEST_RESULT("cancel compaction in delta phase");
}

/**
 * A handle on a compacted file is moved to the new file on its next
 * operation. If the new file can't be opened, the operation must fail
 * instead of carrying on with the closed handle.
 */
static void reopen_after_compaction_fails_test() {
    TEST_INIT();
    fdb_file_handle* compact_file;
    fdb_file_handle* stale_file;
    fdb_kvs_handle* compact_db;
    fdb_kvs_handle* stale_db;

    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&compact_file, "./compact_test1", &fconfig));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open_default(compact_file, &compact_db, &kvs_config));
    set_compact_upto_rollback_docs(compact_db, 10, "value");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_commit(compact_file, FDB_COMMIT_MANUAL_WAL_FLUSH));

    // A second handle which must not create the compacted file when it
    // follows the compaction
    fdb_config stale_config = fconfig;
    stale_config.flags = 0;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&stale_file, "./compact_test1", &stale_config));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open_default(stale_file, &stale_db, &kvs_config));

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_compact(compact_file, "./compact_test2"));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(compact_file));
    TEST_CHK(std::filesystem::remove("./compact_test2"));

    // The reopen fails, and so must the operations which trigger it
    void* value = nullptr;
    size_t valuelen = 0;
    TEST_CHK(fdb_get_kv(stale_db, "key0", 4, &value, &valuelen) !=
             FDB_RESULT_SUCCESS);
    TEST_CHK(value == nullptr);

    // The handle is closed, but can still be used (and fails) and closed
    TEST_CHK_EQ(FDB_RESULT_FILE_NOT_OPEN,
                fdb_get_kv(stale_db, "key0", 4, &value, &valuelen));
    TEST_CHK_EQ(FDB_RESULT_FILE_NOT_OPEN,
                fdb_set_kv(stale_db, "key0", 4, "new", 3));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_kvs_close(stale_db));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(stale_file));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_shutdown());
    TEST_RESULT("reopen after compaction fails");
}

void wal_delete_compact_upto_test()
{
    TEST_INIT();
    int i;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_snapshot_info_t *markers;
    fdb_status status;
    uint64_t num_markers;
    fdb_kvs_info kvs_info;
    char keybuf[256];
    void *value;
    size_t valuelen;

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 19;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    // open db
    fdb_open(&dbfile, "./compact_test5", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    // insert a few keys...
    for (i=0;i<10;++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf),
                            (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert keys such that last insert causes wal flush...
    for (; i<20;++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf),
                            (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    // Now delete half of the newly inserted keys
    for (i = 15; i < 20; ++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_del_kv(db, keybuf, strlen(keybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    // Now deleted items are in the unflushed wal..
    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Create another header for compact_upto()
    test_format_buf(keybuf, "key{}", i);
    status = fdb_set_kv(db, keybuf, strlen(keybuf),
            (void*)"value", 5);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Get all snap markers..
    status = fdb_get_all_snap_markers(dbfile, &markers,
                                      &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // compact upto the delete wal's marker...
    status = fdb_compact_upto(dbfile, nullptr, markers[1].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Deleted items should not be found..
    for (i = 15; i < 20; ++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    }

    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact upto with wal deletes test");
}

void compact_upto_post_snapshot_test()
{
    TEST_INIT();
    int i;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db, *snap_db;
    fdb_snapshot_info_t *markers;
    fdb_status status;
    fdb_iterator *iterator;
    fdb_doc* rdoc = nullptr;
    fdb_kvs_info kvs_info;
    uint64_t num_markers;
    char keybuf[256];

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    // prevent block reusing to keep snapshots
    fconfig.block_reusing_threshold = 0;

    // open db
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    for (i=0;i<10;++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf),
                            (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    }

    // check  db info
    status = fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(kvs_info.last_seqnum == 10);

    // open snapshot at seqnum 5
    status = fdb_snapshot_open(db, &snap_db, 5);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // check snap info
    status = fdb_get_kvs_info(snap_db, &kvs_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(kvs_info.last_seqnum == 5);


    // compact upto
    status = fdb_get_all_snap_markers(dbfile, &markers,
                                      &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_compact_upto(dbfile, nullptr, markers[5].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // check db and snap info
    status = fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(kvs_info.last_seqnum == 10);
    status = fdb_get_kvs_info(snap_db, &kvs_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(kvs_info.last_seqnum == 5);


    // iterate over snapshot
    status = fdb_iterator_init(
            snap_db, &iterator, nullptr, 0, nullptr, 0, FDB_ITR_NONE);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    i = 0;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        i++;

        // check db and snap info
        status = fdb_get_kvs_info(db, &kvs_info);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(kvs_info.last_seqnum == 10);
        status = fdb_get_kvs_info(snap_db, &kvs_info);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(kvs_info.last_seqnum == 5);
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);

    TEST_CHK(i == 5);

    fdb_iterator_close(iterator);
    fdb_kvs_close(snap_db);
    fdb_close(dbfile);
    fdb_shutdown();
    TEST_RESULT("compact upto post snapshot test");
}

void compact_upto_overwrite_test(int opt)
{
    TEST_INIT();

    int n = 10, value_len=32;
    int i, idx, c;
    char cmd[256];
    char key[256], *value;
    char keystr[] = "key{:06d}";
    char valuestr[] = "value{:08d}";
    char valuestr2[] = "updated_value{:08d}";
    fdb_file_handle *db_file;
    fdb_kvs_handle *db, *snap;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_status s;
    fdb_kvs_info kvs_info;
    fdb_iterator *fit;
    fdb_doc *doc;
    fdb_snapshot_info_t *markers;
    fdb_seqnum_t seqnum;
    fdb_commit_opt_t commit_opt;
    uint64_t n_markers;

    remove_files_with_prefix("compact_test");

    value = (char*)malloc(value_len);

    config = fdb_get_default_config();
    config.durability_opt = FDB_DRB_ASYNC;
    config.seqtree_opt = FDB_SEQTREE_USE;
    config.wal_flush_before_commit = true;
    config.multi_kv_instances = true;
    config.buffercache_size = 0;
    config.block_reusing_threshold = 0;

    commit_opt = (opt)?FDB_COMMIT_NORMAL:FDB_COMMIT_MANUAL_WAL_FLUSH;

    kvs_config = fdb_get_default_kvs_config();

    s = fdb_open(&db_file, "./compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_kvs_open(db_file, &db, "db", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // === write ===
    for (i=0;i<n;++i){
        idx = i % (n/2);
        test_format_runtime_buf(key, keystr, idx);
        memset(value, 'x', value_len);
        memcpy(value + value_len - 6, "<end>", 6);
        if (i < (n/2)) {
            test_format_runtime_ptr(value, valuestr, idx);
        } else {
            test_format_runtime_ptr(value, valuestr2, idx);
        }
        s = fdb_set_kv(db, key, strlen(key)+1, value, value_len);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

        if (opt == 2) {
            // HB+trie, WAL, HB+trie, WAL...
            commit_opt = (i%2)?FDB_COMMIT_NORMAL:FDB_COMMIT_MANUAL_WAL_FLUSH;
        } else if (opt == 3) {
            // WAL, HB+trie, WAL, HB+trie...
            commit_opt = (i%2)?FDB_COMMIT_MANUAL_WAL_FLUSH:FDB_COMMIT_NORMAL;
        }

        s = fdb_commit(db_file, commit_opt);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        s = fdb_get_kvs_info(db, &kvs_info);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    s = fdb_get_all_snap_markers(db_file, &markers, &n_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    int upto = n_markers/2;
    s = fdb_compact_upto(db_file, "./compact_test2", markers[upto].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // iterating using snapshots with various seqnums
    for (i=n_markers-1; i>=0; --i) {
        seqnum = markers[i].kvs_markers->seqnum;

        s = fdb_snapshot_open(db, &snap, seqnum);
        if (i<=upto) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        } else {
            // seqnum < (n/2) must fail
            TEST_CHK_NE(FDB_RESULT_SUCCESS, s);
            continue;
        }

        s = fdb_iterator_init(snap, &fit, nullptr, 0, nullptr, 0, 0);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        c = 0;
        do {
            doc = nullptr;
            s = fdb_iterator_get(fit, &doc);
            if (s != FDB_RESULT_SUCCESS) break;
            idx = c;
            test_format_runtime_buf(key, keystr, idx);
            memset(value, 'x', value_len);
            memcpy(value + value_len - 6, "<end>", 6);
            if ((fdb_seqnum_t)c >= seqnum-(n/2)) {
                test_format_runtime_ptr(value, valuestr, idx);
            } else {
                test_format_runtime_ptr(value, valuestr2, idx);
            }
            TEST_CMP(doc->key, key, doc->keylen);
            TEST_CMP(doc->body, value, doc->bodylen);
            c++;
            fdb_doc_free(doc);
        } while(fdb_iterator_next(fit) == FDB_RESULT_SUCCESS);
        s = fdb_iterator_close(fit);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        TEST_CHK(c == (n/2));

        s = fdb_kvs_close(snap);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    // iterating using the original handle
    s = fdb_iterator_init(db, &fit, nullptr, 0, nullptr, 0, 0);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    c = 0;
    do {
        doc = nullptr;
        s = fdb_iterator_get(fit, &doc);
        if (s != FDB_RESULT_SUCCESS) break;
        idx = c;
        test_format_runtime_buf(key, keystr, idx);
        memset(value, 'x', value_len);
        memcpy(value + value_len - 6, "<end>", 6);
        test_format_runtime_ptr(value, valuestr2, idx);
        TEST_CMP(doc->key, key, doc->keylen);
        TEST_CMP(doc->body, value, doc->bodylen);
        c++;
        fdb_doc_free(doc);
    } while(fdb_iterator_next(fit) == FDB_RESULT_SUCCESS);
    s = fdb_iterator_close(fit);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(c == (n/2));

    s = fdb_free_snap_markers(markers, n_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    free(value);
    s = fdb_close(db_file);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    test_format_buf(cmd, "compact upto overwrite test");
    if (opt == 0) {
        strcat(cmd, " (HB+trie)");
    } else if (opt == 1) {
        strcat(cmd, " (WAL)");
    } else if (opt == 2) {
        strcat(cmd, " (mixed, HB+trie/WAL)");
    } else if (opt == 3) {
        strcat(cmd, " (mixed, WAL/HB+trie)");
    }
    TEST_RESULT(cmd);
}
static int compaction_cb_get(fdb_file_handle *fhandle,
                         fdb_compaction_status status, const char *kv_name,
                         fdb_doc *doc, uint64_t old_offset,
                         uint64_t new_offset, void *ctx)
{
    TEST_INIT();
    fdb_status s;
    cb_args* args = (cb_args*)ctx;
    fdb_kvs_handle *snap_db;
    fdb_snapshot_info_t *markers;
    uint64_t num_markers;
    fdb_seqnum_t seqno;

    (void) doc;
    (void) old_offset;
    (void) new_offset;

    if (status == FDB_CS_MOVE_DOC) {
        TEST_CHK(kv_name);
    } else {
        TEST_CHK(!kv_name);
    }

    // use snap markers
    s = fdb_get_all_snap_markers(fhandle, &markers, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    seqno = markers[0].kvs_markers[0].seqnum;
    s = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // snapshot open
    s = fdb_snapshot_open(args->handle, &snap_db, seqno);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_kvs_close(snap_db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    return 0;
}

void compact_with_snapshot_open_test()
{
  TEST_INIT();

  int i;
  int n = 100000;
  char keybuf[256], bodybuf[256];
  fdb_file_handle *dbfile;
  fdb_kvs_handle *db, *db2, *snap_db;
  fdb_status s;
  fdb_config fconfig = fdb_get_default_config();
  fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
  cb_args cb_args;

  memset(&cb_args, 0x0, sizeof(cb_args));
  fconfig.wal_threshold = 1024;
  fconfig.flags = FDB_OPEN_FLAG_CREATE;
  fconfig.compaction_cb = compaction_cb_get;
  fconfig.compaction_cb_ctx = &cb_args;
  fconfig.compaction_cb_mask = FDB_CS_BEGIN |
                               FDB_CS_MOVE_DOC |
                               FDB_CS_FLUSH_WAL |
                               FDB_CS_END;
  // remove previous compact_test files
  remove_files_with_prefix("compact_test");

  // open two handles for kvs
  fdb_open(&dbfile, "./compact_test1", &fconfig);
  fdb_kvs_open(dbfile, &db, "db", &kvs_config);
  fdb_kvs_open(dbfile, &db2, "db", &kvs_config);
  for (i=0;i<n;++i){
      test_format_buf(keybuf, "key{:04d}", i);
      test_format_buf(bodybuf, "body{:04d}", i);
      s = fdb_set_kv(db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
      TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
  }


  // commit
  s = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
  TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

  // point compact callback handle to db2
  cb_args.handle = db2;

  // compact
  s = fdb_compact(dbfile, nullptr);
  TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

  // open compaction end
  s = fdb_snapshot_open(db2, &snap_db, n);
  TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

  fdb_kvs_close(snap_db);
  s = fdb_close(dbfile);
  TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
  s = fdb_shutdown();
  TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
  TEST_RESULT("compact with snapshot_open test");
}

static int compaction_cb_markers(fdb_file_handle *fhandle,
                         fdb_compaction_status status, const char *kv_name,
                         fdb_doc *doc, uint64_t old_offset,
                         uint64_t new_offset, void *ctx)
{
    TEST_INIT();
    uint64_t i, j;
    fdb_status s;
    fdb_kvs_handle *db, *snap_db;
    fdb_snapshot_info_t *markers;
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fdb_seqnum_t seqno;
    uint64_t num_markers;
    cb_args* args = (cb_args*)ctx;
    uint64_t n = (uint64_t) args->n_moved_docs;

    (void) status;
    (void) doc;
    (void) old_offset;
    (void) new_offset;

    // get snap markers
    s = fdb_get_all_snap_markers(fhandle, &markers, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(markers[0].num_kvs_markers == 5);
    seqno = markers[0].kvs_markers[0].seqnum;
    TEST_CHK(seqno == n);

    // snapshot open for each kvs for each marker
    for(j=0;j<num_markers;++j){
        for (i=0;i<(uint64_t)markers[j].num_kvs_markers;++i){
            // open kv for this marker
            fdb_kvs_open(fhandle, &db,
                         markers[j].kvs_markers[i].kv_store_name, &kvs_config);
            // snapshot the kv
            s = fdb_snapshot_open(db, &snap_db, seqno);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

            s = fdb_kvs_close(snap_db);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            s = fdb_kvs_close(db);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        }
    }
    s = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    return 0;
}

void compact_with_snapshot_open_multi_kvs_test()
{
    TEST_INIT();

    int i, j;
    int n = 1000;
    char keybuf[256], bodybuf[256];
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db1, *db2, *db3, *db4, *db5;
    fdb_status s;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    cb_args cb_args;

    memset(&cb_args, 0x0, sizeof(cb_args));

    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_cb = compaction_cb_markers;
    fconfig.compaction_cb_ctx = &cb_args;
    fconfig.compaction_cb_mask = FDB_CS_BEGIN |
                                 FDB_CS_MOVE_DOC |
                                 FDB_CS_FLUSH_WAL |
                                 FDB_CS_END;

    // remove previous compact_test files
    remove_files_with_prefix("compact_test");

    // open two handles for kvs
    fdb_open(&dbfile, "./compact_test1", &fconfig);
    fdb_kvs_open(dbfile, &db1, "db1", &kvs_config);
    fdb_kvs_open(dbfile, &db2, "db2", &kvs_config);
    fdb_kvs_open(dbfile, &db3, "db3", &kvs_config);
    fdb_kvs_open(dbfile, &db4, "db4", &kvs_config);
    fdb_kvs_open(dbfile, &db5, "db5", &kvs_config);
    for (j=0;j<5;++j){
        for (i=0;i<n;++i){
            test_format_buf(keybuf, "key{:04d}", i);
            test_format_buf(bodybuf, "body{:04d}", i);
            fdb_set_kv(db1, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
            fdb_set_kv(db2, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
            fdb_set_kv(db3, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
            fdb_set_kv(db4, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
            fdb_set_kv(db5, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
        }

        // commit
        s = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

        // compact
        cb_args.n_moved_docs = n*(j+1);
        s = fdb_compact(dbfile, nullptr);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_RESULT("compact with snapshot_open multi kvs test");
}

static std::atomic<uint8_t> cancel_test_signal_begin(0);
static std::atomic<uint8_t> cancel_test_signal_end(0);

static int cb_cancel_test(fdb_file_handle *fhandle,
                          fdb_compaction_status status, const char *kv_name,
                          fdb_doc *doc, uint64_t old_offset, uint64_t new_offset,
                          void *ctx)
{
    (void) fhandle;
    (void) kv_name;
    (void) doc;
    (void) old_offset;
    (void) new_offset;
    (void) ctx;

    if (status == FDB_CS_BEGIN) {
        cancel_test_signal_begin = 1;
    } else if (status == FDB_CS_END) {
        cancel_test_signal_end = 1;
    }

    return 0;
}

void *db_compact_during_compaction_cancellation(void *args)
{

    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_status status;
    fdb_config config;

    // Open Database File
    config = fdb_get_default_config();
    config.compaction_cb = cb_cancel_test;
    config.compaction_cb_ctx = nullptr;
    config.compaction_cb_mask = FDB_CS_BEGIN | FDB_CS_END;

    status = fdb_open(&dbfile, "compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // compaction thread enters here
    status = fdb_compact(dbfile, nullptr);
    TEST_CHK(status == FDB_RESULT_SUCCESS ||
             status == FDB_RESULT_COMPACTION_CANCELLATION ||
             status == FDB_RESULT_FAIL_BY_ROLLBACK);
    fdb_close(dbfile);

    // shutdown
    return nullptr;
}

typedef enum {
    COMPACTION_CANCEL_MODE = 0,
    COMPACTION_ROLLBACK_MODE = 1
} compaction_test_mode;

void compaction_cancellation_test(compaction_test_mode mode)
{
    TEST_INIT();

    int i, n = 100000;
    fdb_file_handle *file;
    fdb_kvs_handle *kvs;
    fdb_status status;
    fdb_config config;
    fdb_kvs_config kvs_config;

    remove_files_with_prefix("compact_test");

    // Open Database File
    config = fdb_get_default_config();
    status = fdb_open(&file, "compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Open KV Store
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_kvs_open_default(file, &kvs, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Load kv pairs
    for(i=0;i<n;i++) {
        char str[15];
        test_format_buf(str, "{}", i);
        status = fdb_set_kv(kvs, str, strlen(str), (void*)"value", 5);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // Commit every 100 SETs
        if (i % 100 == 0) {
            status = fdb_commit(file, FDB_COMMIT_NORMAL);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    std::thread tid;
    bool rollback_failed = false;

    tid = std::thread(db_compact_during_compaction_cancellation, nullptr);

    // wait until compaction begins
    while (!cancel_test_signal_begin) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    if (mode == COMPACTION_ROLLBACK_MODE) {
        // append more mutations
        for(i=0;i<n/10;i++) {
            char str[15];
            test_format_buf(str, "{}", i);
            status = fdb_set_kv(kvs, str, strlen(str), (void*)"value", 5);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            // Commit every 100 SETs
            if (i % 100 == 0) {
                status = fdb_commit(file, FDB_COMMIT_NORMAL);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            }
        }
    }

    if (mode == COMPACTION_CANCEL_MODE) {
        // Cancel the compaction task
        status = fdb_cancel_compaction(file);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    } else if (mode == COMPACTION_ROLLBACK_MODE) {
        // Rollback

        // wait until the 1st phase is done
        while (!cancel_test_signal_end) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        status = fdb_rollback(&kvs, (n / 2) + 1);
        if (status != FDB_RESULT_SUCCESS) {
            // if compactor thread is done before reaching this line,
            // rollback may fail.
            rollback_failed = true;
        }
    }
    // join compactor
    tid.join();

    // if rollback failed, we don't need to compact the file again.
    if (!rollback_failed) {
        // Compact the database
        status = fdb_compact(file, nullptr);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    char key[15];
    void *value;
    size_t val_size;

    for(i=0;i<n;i++) {
        test_format_buf(key, "{}", i);
        status = fdb_get_kv(kvs, key, strlen(key), &value, &val_size);
        if (mode == COMPACTION_CANCEL_MODE) {
            // compaction cancel mode: all docs should be retrieved
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            fdb_free_block(value);
        } else if (mode == COMPACTION_ROLLBACK_MODE) {
            // rollback mode: only the first half docs should be retrieved
            if (i<=n/2 || rollback_failed) {
                // if rollback failed, all doc should be retrieved
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
                fdb_free_block(value);
            } else {
                TEST_CHK_NE(FDB_RESULT_SUCCESS, status);
            }
        }
    }

    status = fdb_close(file);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    if (mode == COMPACTION_CANCEL_MODE) {
        TEST_RESULT("compaction cancellation test");
    } else if (mode == COMPACTION_ROLLBACK_MODE) {
        TEST_RESULT("rollback during the 2nd phase of compaction test");
    }
}

void compact_upto_with_circular_reuse_test()
{
    TEST_INIT();
    int batch=100, n_batch=64, n_dbs=3, i, j, r, k, idx;
    int n_repeat = 4;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db[3];
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_doc *doc;
    fdb_status s; (void)s;
    char keybuf[256], valuebuf[512];

    // remove previous dummy files
    remove_files_with_prefix("compact_test");

    config = fdb_get_default_config();
    config.buffercache_size = 0;
    config.num_keeping_headers = 10;
    kvs_config = fdb_get_default_kvs_config();

    // create a file
    s = fdb_open(&dbfile, "compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db[0], nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db[1], "db1", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db[2], "db2", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    memset(valuebuf, 'x', 256);
    valuebuf[256] = 0;
    for (k=0; k<n_repeat; ++k) {
        for (r=0; r<n_batch; ++r) {
            for (j=1; j<n_dbs; ++j) {
                for (i=0; i<batch; ++i) {
                    idx = r*batch + i;
                    test_format_buf(keybuf, "k{:06d}", idx);
                    test_format_buf(valuebuf, "v{}_{:04d}_{}", j, idx, k);
                    s = fdb_doc_create(
                            &doc, keybuf, 8, nullptr, 0, valuebuf, 257);
                    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                    s = fdb_set(db[j], doc);
                    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                    s = fdb_doc_free(doc);
                    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                }
            }
            s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        }
    }

    fdb_snapshot_info_t *markers_out;
    uint64_t num_markers;

    s = fdb_get_all_snap_markers(dbfile, &markers_out, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // num_markers should be equal to or smaller than num_keeping_headers
    TEST_CHK(num_markers <= config.num_keeping_headers);

    s = fdb_compact_upto(dbfile, "compact_test_compact", markers_out[5].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_free_snap_markers(markers_out, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // all docs should be retrieved correclty.
    k = n_repeat - 1;
    for (r=0; r<n_batch; ++r) {
        for (j=1; j<n_dbs; ++j) {
            for (i=0; i<batch; ++i) {
                idx = r*batch + i;
                test_format_buf(keybuf, "k{:06d}", idx);
                test_format_buf(valuebuf, "v{}_{:04d}_{}", j, idx, k);
                s = fdb_doc_create(&doc, keybuf, 8, nullptr, 0, nullptr, 0);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                s = fdb_get(db[j], doc);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                TEST_CMP(doc->body, valuebuf, doc->bodylen);
                s = fdb_doc_free(doc);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            }
        }
        s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    TEST_RESULT("compact upto with circular reuse test");
}

void compact_upto_last_wal_flush_bid_check()
{
    TEST_INIT();
    int i, j;
    int ndocs=1000;
    int ncommit=20;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_status s; (void)s;
    char keybuf[256], valuebuf[512];

    // remove previous dummy files
    remove_files_with_prefix("compact_test");

    config = fdb_get_default_config();
    config.num_keeping_headers = 20;
    kvs_config = fdb_get_default_kvs_config();

    // create a file
    s = fdb_open(&dbfile, "compact_test", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    memset(valuebuf, 'x', 200);
    for (i=0; i<ncommit; ++i) {
        for (j=0; j<ndocs; ++j) {
            test_format_buf(keybuf, "k{:06d}", j);
            test_format_buf(valuebuf, "v{}_{:04d}", i, j);
            s = fdb_set_kv(db, keybuf, strlen(keybuf)+1, valuebuf, 200);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        }
        s = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    fdb_snapshot_info_t *markers_out;
    uint64_t num_markers;

    s = fdb_get_all_snap_markers(dbfile, &markers_out, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // compact_upto() will copy DB headers to be kept
    s = fdb_compact_upto(dbfile, "compact_test2", markers_out[15].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_free_snap_markers(markers_out, num_markers);

    s = fdb_get_all_snap_markers(dbfile, &markers_out, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // call compact_upto() again
    // copying the previous DB headers should be done correctly.
    s = fdb_compact_upto(dbfile, "compact_test3", markers_out[15].marker);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_free_snap_markers(markers_out, num_markers);

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_shutdown();

    TEST_RESULT("compact upto last WAL flush bid check test");
}

/**
 * A snapshot of the last commit must be possible to open while another
 * handle compacts the file. The last header the compactor wrote to the old
 * file used to refer to the KV header appended when the compaction started,
 * so the sequence numbers committed during the compaction were missing,
 * and opening a snapshot of them failed with FDB_RESULT_NO_DB_INSTANCE.
 */
void snapshot_of_last_commit_during_compaction_test() {
    TEST_INIT();
    constexpr int rounds = 300;
    constexpr int docs_per_round = 50;

    remove_files_with_prefix("compact_snap_test");

    fdb_config fconfig = fdb_get_default_config();
    fconfig.wal_threshold = 1024;
    fconfig.compaction_threshold = 0;
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "./compact_snap_test", &fconfig));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open(dbfile, &db, "kv1", &kvs_config));

    std::atomic<bool> done{false};
    std::thread compactor([&fconfig, &done]() {
        fdb_file_handle* compact_file;
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_open(&compact_file, "./compact_snap_test", &fconfig));
        while (!done) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_compact(compact_file, nullptr));
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(compact_file));
    });

    char key[32], value[32];
    for (int round = 0; round < rounds; ++round) {
        for (int index = 0; index < docs_per_round; ++index) {
            snprintf(key, sizeof(key), "key%05d", index);
            snprintf(value, sizeof(value), "value%05d", round);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                        fdb_set_kv(db, key, strlen(key), value, strlen(value)));
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH));

        fdb_kvs_info info;
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_get_kvs_info(db, &info));
        fdb_kvs_handle* snapshot;
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_snapshot_open(db, &snapshot, info.last_seqnum));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_kvs_close(snapshot));
    }

    done = true;
    compactor.join();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(dbfile));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_shutdown());
    remove_files_with_prefix("compact_snap_test");

    TEST_RESULT("snapshot of last commit during compaction test");
}

int main(){
    enter_test_directory("compact_functional_test");
    int i;

    compact_deleted_doc_test();
    compact_upto_test(false); // single kv instance in file
    compact_upto_test(true); // multiple kv instance in file
    compact_upto_last_wal_flush_bid_check();
    wal_delete_compact_upto_test();
    compact_upto_with_circular_reuse_test();
    for (i=0;i<4;++i) {
        compact_upto_overwrite_test(i);
    }
    compact_with_snapshot_open_multi_kvs_test();
    compact_with_snapshot_open_test();
    compact_upto_post_snapshot_test();
    compact_upto_twice_test();
    compact_upto_deleted_docs_test();
    compact_upto_empty_marker_test();
    compact_upto_after_rollback_test("kv1");
    compact_upto_after_rollback_test(nullptr);
    compact_upto_rollback_before_marker_test();
    rollback_after_compaction_by_other_handle_test("kv1");
    rollback_after_compaction_by_other_handle_test(nullptr);
    rollback_after_cancelled_compaction_test();
    cancel_in_delta_phase_test();
    reopen_after_compaction_fails_test();
    compaction_callback_test(true); // multi kv instance mode
    compaction_callback_test(false); // single kv instance mode
    compact_wo_reopen_test();
    compact_with_reopen_test();
    compact_open_with_pending_removal_test();
#if !defined(THREAD_SANITIZER)
    compact_reopen_with_iterator();
#endif
    compact_reopen_named_kvs();
    estimate_space_upto_test(false); // single kv instance in file
    estimate_space_upto_test(true); // multiple kv instance in file
    // Since we call unlink() to the old file after compaction,
    // cloning old file after the compaction doesn't work anymore.
    // So we temporarily disable this test.
    //auto_recover_compact_ok_test();
    unlink_after_compaction_test();
    db_compact_overwrite();
    db_compact_during_doc_delete(nullptr);
    compaction_with_concurrent_update_test();
    snapshot_of_last_commit_during_compaction_test();
    auto_compaction_with_custom_cmp_function();
    auto_compaction_retry_after_failure_test();
    compaction_daemon_test(20);
    auto_compaction_with_concurrent_insert_test(20);
    compaction_cancellation_test(COMPACTION_CANCEL_MODE);

    // Disable it temporarily until it is resolved.
    //compaction_cancellation_test(COMPACTION_ROLLBACK_MODE);
    compaction_delete_old_test();
    compact_rename_to_original_test();
    compact_to_new_directory();

    return 0;
}

