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
#include <stdint.h>
#include <time.h>

#include <filesystem>
#include <mutex>
#include <thread>
#include <vector>
#if !defined(WIN32) && !defined(_WIN32)
#include <unistd.h>
#endif

#include "libforestdb/forestdb.h"
#include "test.h"
#include "internal_types.h"
#include "functional_util.h"

void basic_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile, *dbfile_rdonly;
    fdb_kvs_handle *db;
    fdb_kvs_handle *db_rdonly;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy test files
    remove_files_with_prefix("dummy");

    // Get the ForestDB version
    const char *version = fdb_get_lib_version();
    TEST_CHK(version != nullptr && strlen(version) > 0);

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.compaction_threshold = 0;
    fconfig.purging_interval = 1;

    // Read-Write mode test without a create flag.
    fconfig.flags = 0;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);
    TEST_CHK(!strcmp(fdb_error_msg(status), "no such file"));

    // Read-Only mode test: Must not create new file.
    fconfig.flags = FDB_OPEN_FLAG_RDONLY;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);

    // Read-Only and Create mode: Must not create a new file.
    fconfig.flags = FDB_OPEN_FLAG_RDONLY | FDB_OPEN_FLAG_CREATE;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_CONFIG, status);
    TEST_CHK(!strcmp(fdb_error_msg(status), "invalid configuration"));

    // open and close db with a create flag.
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(!strcmp(fdb_error_msg(status), "success"));
    const char *file_version = fdb_get_file_version(dbfile);
    TEST_CHK(file_version != nullptr && strlen(file_version) > 0);
    fdb_close(dbfile);

    // reopen db
    remove_files_with_prefix("dummy");
    fdb_open(&dbfile, "./dummy1",&fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "basic_test");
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

    // remove document #5
    fdb_doc_create(&rdoc,
                   doc[5]->key,
                   doc[5]->keylen,
                   doc[5]->meta,
                   doc[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // check the file info
    fdb_file_info info;
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(info.doc_count == 9);
    TEST_CHK(info.deleted_count == 1);
    TEST_CHK(info.space_used > 0);
    TEST_CHK(info.num_kv_stores == 1);

    fdb_doc_create(&rdoc, doc[5]->key, doc[5]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get_metaonly(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(rdoc->deleted == true);
    TEST_CMP(rdoc->meta, doc[5]->meta, rdoc->metalen);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "basic_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // update document #0 and #1
    for (i=0;i<2;++i){
        test_format_buf(metabuf, "meta2{}", i);
        test_format_buf(bodybuf, "body2{}", i);
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
            (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // retrieve documents
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
            TEST_CHK(!strcmp(fdb_error_msg(status), "key not found"));
        }

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    // retrieve documents after compaction
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // retrieve documents by sequence number
    for (i=0; i < n+3; ++i){
        // search by seq
        fdb_doc_create(&rdoc, nullptr, 0, nullptr, 0, nullptr, 0);
        rdoc->seqnum = i + 1;
        status = fdb_get_byseq(db, rdoc);
        if ( (i>=2 && i<=4) || (i>=6 && i<=9) || (i>=11 && i<=12)) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // update document #5 with an empty doc body.
    fdb_doc_create(&rdoc,
                   doc[5]->key,
                   doc[5]->keylen,
                   doc[5]->meta,
                   doc[5]->metalen,
                   nullptr,
                   0);
    status = fdb_set(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // Check document #5 with respect to metadata and doc body.
    fdb_doc_create(&rdoc, doc[5]->key, doc[5]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(memcmp(rdoc->meta, doc[5]->meta, rdoc->metalen) == 0);
    TEST_CHK(rdoc->body == nullptr);
    TEST_CHK(rdoc->bodylen == 0);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // Read-Only mode test: Open succeeds if file exists, but disallow writes
    fconfig.flags = FDB_OPEN_FLAG_RDONLY;
    status = fdb_open(&dbfile_rdonly, "./dummy2", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile_rdonly, &db_rdonly, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_doc_create(&rdoc, doc[0]->key, doc[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db_rdonly, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_set_log_callback(db_rdonly, logCallbackFunc,
                                  (void *) "basic_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_set(db_rdonly, doc[0]);
    TEST_CHK_EQ(FDB_RESULT_RONLY_VIOLATION, status);
    TEST_CHK(!strcmp(fdb_error_msg(status), "database is read-only"));

    status = fdb_commit(dbfile_rdonly, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_RONLY_VIOLATION, status);

    fdb_doc_free(rdoc);
    rdoc = nullptr;
    fdb_kvs_close(db_rdonly);
    fdb_close(dbfile_rdonly);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // do one more compaction
    fdb_compact(dbfile, (char *) "./dummy3");

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("basic test");
}

void init_test()
{
    TEST_INIT();

    fdb_status status;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    remove_files_with_prefix("dummy");

    status = fdb_init(&fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_RESULT("init test");
}

/**
 * fdb_init() and fdb_open() accept NULL for the configuration (meaning the
 * default configuration), also when they are the call which initializes
 * ForestDB.
 */
void init_with_default_config_test() {
    TEST_INIT();

    fdb_status status;
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    remove_files_with_prefix("dummy");

    status = fdb_init(nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // fdb_open() initializes ForestDB as it isn't initialized
    status = fdb_open(&dbfile, "./dummy1", nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_RESULT("init with default config test");
}

void set_get_max_keylen()
{
    TEST_INIT();

    static const int len = FDB_MAX_KEYLEN;
    char keybuf[len];
    void *rvalue;
    size_t rvalue_len;
    static const char *achar = "a";

    fdb_status status;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fdb_config fconfig = fdb_get_default_config();
    fconfig.chunksize = 16;

    remove_files_with_prefix("dummy");

    for (int i = 0; i < len; ++i) {
        keybuf[i] = *achar;
    }
    keybuf[len-1] = '\0';

    // open db
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // set kv
    status = fdb_set_kv(db, keybuf, strlen(keybuf), nullptr, 0);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // get NULL pointer
    status = fdb_get(db, nullptr);
    TEST_CHK_EQ(FDB_RESULT_INVALID_ARGS, status);

    // get kv
    status = fdb_get_kv(db, keybuf, strlen(keybuf), &rvalue, &rvalue_len);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_close(dbfile);
    fdb_shutdown();

    TEST_RESULT("set get max keylen");
}

void config_test()
{
    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    int nfiles = 4;
    int i;
    size_t bcache_space_used;
    char fname[256];

    // remove previous dummy test files
    remove_files_with_prefix("dummy");

    bcache_space_used = fdb_get_buffer_cache_used();
    TEST_CHK(bcache_space_used == 0);

    fconfig = fdb_get_default_config();
    fconfig.buffercache_size= (uint64_t) -1;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_TOO_BIG_BUFFER_CACHE, status);

    fconfig = fdb_get_default_config();
    fconfig.max_writer_lock_prob = 120;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_INVALID_CONFIG, status);

    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    for (i = nfiles; i; --i) {
        test_format_buf(fname, "dummy{}", i);
        status = fdb_open(&dbfile, fname, &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_kvs_open(dbfile, &db, "justonekv", &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        bcache_space_used = fdb_get_buffer_cache_used();

        fdb_file_info finfo;
        status = fdb_get_file_info(dbfile, &finfo);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // Since V3 magic number, 7 blocks are used:
        // 4 superblocks + KV name header + Stale-tree root node + DB header
        TEST_CHK(finfo.file_size == fconfig.blocksize * 7);
        // Buffercache must only have KV name header + stale-tree root
        TEST_CHK(bcache_space_used == fconfig.blocksize * 2);

        status = fdb_close(dbfile);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    status = fdb_open(&dbfile, fname, &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, "justonekv", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_kv(db, (void*)"key", 3, (void*)"body", 5);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    bcache_space_used = fdb_get_buffer_cache_used();

    // Since V3 magic number, 8 blocks are used:
    // 7 blocks created eariler + document block for KV pair
    TEST_CHK(bcache_space_used == fconfig.blocksize * 8);

    fdb_close(dbfile);

    fdb_shutdown();

    TEST_RESULT("forestdb config test");
}

void delete_reopen_test()
{
    TEST_INIT();

    fdb_file_handle *fh;
    fdb_kvs_handle *db;
    fdb_status status;
    fdb_config fconfig;

    remove_files_with_prefix("dummy");

    fconfig = fdb_get_default_config();
    fconfig.buffercache_size = 0;
    fconfig.num_compactor_threads = 1;
    status = fdb_open(&fh, "./dummy3", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_kvs_open_default(fh, &db, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_begin_transaction(fh, FDB_ISOLATION_READ_COMMITTED);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_set_kv(db, (void *) "foo", 3, (void *)"value", 5);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_end_transaction(fh, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    void *value;
    size_t valueSize;
    status = fdb_get_kv(db, (void*)"foo", 3, &value, &valueSize);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_CHK(valueSize == 5);
    TEST_CMP(value, "value", 5);
    fdb_free_block(value);

    status = fdb_begin_transaction(fh, FDB_ISOLATION_READ_COMMITTED);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_del_kv(db, "foo", 3);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_end_transaction(fh, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_get_kv(db, "foo", 3, &value, &valueSize);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);

    status = fdb_close(fh);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Reopen:
    status = fdb_open(&fh, "./dummy3", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_kvs_open_default(fh, &db, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_get_kv(db, "foo", 3, &value, &valueSize);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);

    status = fdb_close(fh);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_shutdown();

    TEST_RESULT("end trans delete & reopen passed");
}

void deleted_doc_get_api_test()
{
    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc _doc;
    fdb_doc *doc = &_doc;
    fdb_doc *rdoc;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    char keybuf[256], bodybuf[256];

    remove_files_with_prefix("dummy");

    memset(doc, 0, sizeof(fdb_doc));
    doc->key = &keybuf[0];
    doc->body = &bodybuf[0];
    doc->seqnum = SEQNUM_NOT_USED;

    // open dbfile
    fconfig = fdb_get_default_config();
    fconfig.purging_interval = 1;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    test_format_buf(keybuf, "key");
    test_format_buf(bodybuf, "body");
    doc->keylen = strlen(keybuf);
    doc->bodylen = strlen(bodybuf);
    status = fdb_set(db, doc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Commit the doc so it goes into main index
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Delete the doc
    status = fdb_del(db, doc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Commit the doc with wal flush so the delete is appended into the file
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_doc_create(&rdoc, keybuf, doc->keylen, nullptr, 0, nullptr, 0);

    // Deleted document should be accessible via fdb_get_metaonly()
    status = fdb_get_metaonly(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(rdoc->deleted);
    rdoc->deleted = false;

    // Deleted document should be accessible via fdb_get_metaonly_byseq()
    status = fdb_get_metaonly_byseq(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(rdoc->deleted);
    rdoc->deleted = false;

    // Deleted document should be accessible via fdb_get_byoffset()
    // But the return code must be FDB_RESULT_KEY_NOT_FOUND!
    status = fdb_get_byoffset(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    TEST_CHK(rdoc->deleted);
    rdoc->deleted = false;

    // Deleted document should NOT be accessible via fdb_get()
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    TEST_CHK(!rdoc->deleted);
    rdoc->deleted = false;

    status = fdb_get_byseq(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    TEST_CHK(!rdoc->deleted);

    fdb_doc_free(rdoc);
    // close without commit
    status = fdb_kvs_close(db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_shutdown();
    TEST_RESULT("deleted doc get api test");
}

void deleted_doc_stat_test()
{
    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc _doc;
    fdb_doc *doc = &_doc;
    fdb_doc *rdoc;
    fdb_status status;
    fdb_config fconfig;
    fdb_file_info info;
    fdb_kvs_config kvs_config;
    char keybuf[256], bodybuf[256];

    remove_files_with_prefix("dummy");

    memset(doc, 0, sizeof(fdb_doc));
    doc->key = &keybuf[0];
    doc->body = &bodybuf[0];
    doc->seqnum = SEQNUM_NOT_USED;

    // open dbfile
    fconfig = fdb_get_default_config();
    fconfig.purging_interval = 0;
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, "main", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    test_format_buf(keybuf,
                    "K"); // This is necessary to set keysize to 2 bytes so
    test_format_buf(bodybuf,
                    "body"); // it matches KV_header doc's keysize of 10
    doc->keylen = strlen(keybuf) + 1; // in multi-kv mode and hits MB-16491
    doc->bodylen = strlen(bodybuf) + 1;
    status = fdb_set(db, doc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Delete the doc
    status = fdb_del(db, doc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Fetch the doc back
    fdb_doc_create(&rdoc, doc->key, doc->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    fdb_doc_free(rdoc);

    // check the file info
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(info.doc_count == 0);

    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // check the file info again after commit..
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(info.doc_count == 0);

    status = fdb_kvs_close(db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_shutdown();
    TEST_RESULT("deleted doc stat test");
}

// MB-16312
void complete_delete_test()
{
    TEST_INIT();

    int i, n = 1000;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_iterator *fit;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_status s; (void)s;
    char path[256];
    char keybuf[256], valuebuf[256];

    test_format_buf(path, "./dummy1");

    remove_files_with_prefix("dummy");

    config = fdb_get_default_config();
    config.buffercache_size = 0;
    kvs_config = fdb_get_default_kvs_config();

    fdb_open(&dbfile, path, &config);
    s = fdb_kvs_open(dbfile, &db, "db1", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:05d}", i);
        test_format_buf(valuebuf, "value{:05d}", i);
        s = fdb_set_kv(db, keybuf, strlen(keybuf)+1, valuebuf, strlen(valuebuf)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:05d}", i);
        test_format_buf(valuebuf, "value{:05d}", i);
        s = fdb_del_kv(db, keybuf, strlen(keybuf)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    s = fdb_iterator_init(db, &fit, nullptr, 0, nullptr, 0, FDB_ITR_NO_DELETES);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_iterator_close(fit);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    fdb_close(dbfile);
    fdb_shutdown();

    TEST_RESULT("complete delete");
}

void large_batch_write_no_commit_test()
{
    TEST_INIT();

    int i;
    int n = 500000;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = (fdb_doc **) malloc(sizeof(fdb_doc *) * n);
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    char keybuf[256], metabuf[256], bodybuf[256];

    remove_files_with_prefix("dummy");

    // open dbfile
    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Write 500K docs to eject and flush some dirty pages into disk.
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{:128d}", i);
        test_format_buf(metabuf, "meta{:128d}", i);
        test_format_buf(bodybuf, "body{:128d}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
        fdb_doc_free(doc[i]);
    }

    // close without commit
    status = fdb_kvs_close(db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK(status == FDB_RESULT_NO_DB_HEADERS ||
             status == FDB_RESULT_SUCCESS); // No dirty pages are flushed into disk.
    if (status == FDB_RESULT_SUCCESS) {
        status = fdb_close(dbfile);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    free(doc);
    fdb_shutdown();
    TEST_RESULT("large batch write test with no commits");
}

void set_get_meta_test()
{
    TEST_INIT();

    char keybuf[256];
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc *rdoc;
    fdb_status status;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.purging_interval = 1;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open(dbfile, &db, "db1", &kvs_config);

    test_format_buf(keybuf, "key{}", 0);
    fdb_doc_create(&rdoc, keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
    fdb_set(db, rdoc);
    status = fdb_get(db, rdoc);
    assert(status == FDB_RESULT_SUCCESS);
    status = fdb_get_byoffset(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_get_metaonly(db, rdoc);
    assert(status == FDB_RESULT_SUCCESS);
    status = fdb_get_metaonly_byseq(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_del(db, rdoc);
    status = fdb_get(db, rdoc);
    assert(status == FDB_RESULT_KEY_NOT_FOUND);
    assert(rdoc->deleted == true);

    status = fdb_get_metaonly(db, rdoc);
    assert(status == FDB_RESULT_SUCCESS);
    assert(rdoc->deleted == true);

    status = fdb_get_metaonly_byseq(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    assert(rdoc->deleted == true);

    status = fdb_get_byoffset(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    assert(rdoc->deleted == true);


    fdb_doc_free(rdoc);
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

    TEST_RESULT("set get meta test");
}

void long_filename_test()
{
    TEST_INIT();

    int i, m = 1000;
    const int n = 15;
    char keyword[] = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    char filename[4096], dirname[4096], temp[4096];
#if defined(WIN32) || defined(_WIN32)
    const char separator[] = "\\";
    const size_t max_dirname_len = 250;
#else
    const char separator[] = "/";
    const size_t max_dirname_len = 1018;
#endif
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_status s;
    size_t rvalue_len;
    char key[256], value[256];
    void *rvalue;

    config = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    test_format_buf(temp, "{}{}", separator, keyword);

    // filename longer than 1024 bytes
    test_format_buf(filename, "{}", keyword);
    while (strlen(filename) < 1024) {
        strcat(filename, keyword);
    }
    s = fdb_open(&dbfile, filename, &config);
    TEST_CHK_EQ(FDB_RESULT_TOO_LONG_FILENAME, s);

    // make nested directories for long path
    // but shorter than 1024 bytes (windows: 256 bytes)
    remove_path(keyword);
    test_format_buf(dirname, "{}", keyword);
    for (i = 1; i < n; ++i) {
        if (strlen(dirname) + strlen(temp) > max_dirname_len) {
            break;
        }
        strcat(dirname, temp);
    }
    TEST_CHK(make_directory(dirname));

    // create DB file
    TEST_CHK(snprintf(filename,
                      sizeof(filename),
                      "%s%sdbfile",
                      dirname,
                      separator) < int(sizeof(filename)));
    s = fdb_open(&dbfile, filename, &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // === write ===
    for (i=0;i<m;++i){
        test_format_buf(key, "key{:08d}", i);
        test_format_buf(value, "value{:08d}", i);
        s = fdb_set_kv(db, key, strlen(key)+1, value, strlen(value)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }
    s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // === read ===
    for (i=0;i<m;++i){
        test_format_buf(key, "key{:08d}", i);
        s = fdb_get_kv(db, key, strlen(key)+1, &rvalue, &rvalue_len);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_free_block(rvalue);
    }

    s = fdb_kvs_close(db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    remove_path(keyword);

    TEST_RESULT("long filename test");
}

void error_to_str_test()
{
    TEST_INIT();
    int i;
    const char *err_msg;

    for (i = FDB_RESULT_SUCCESS; i >= FDB_RESULT_LAST; --i) {
        err_msg = fdb_error_msg((fdb_status)i);
        // Verify that all error codes have corresponding error messages
        TEST_CHK(strcmp(err_msg, "unknown error"));
    }

    err_msg = fdb_error_msg((fdb_status)i);
    // Verify that the last error code has been checked
    TEST_CHK(!strcmp(err_msg, "unknown error"));

    TEST_RESULT("error to string message test");
}

void seq_tree_exception_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_iterator *it;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.seqtree_opt = FDB_SEQTREE_NOT_USE;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "seq_tree_exception_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i],
                       (void *)keybuf,  strlen(keybuf),
                       (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    status = fdb_compact(dbfile, nullptr);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen with seq tree option
    fconfig.seqtree_opt = FDB_SEQTREE_USE;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    // must succeed
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "seq_tree_exception_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // search by seq
    fdb_doc_create(&rdoc, nullptr, 0, nullptr, 0, nullptr, 0);
    rdoc->seqnum = 1;
    status = fdb_get_byseq(db, rdoc);
    // must fail
    TEST_CHK_NE(FDB_RESULT_SUCCESS, status);

    // search meta by seq
    status = fdb_get_metaonly_byseq(db, rdoc);
    // must fail
    TEST_CHK_NE(FDB_RESULT_SUCCESS, status);

    // init iterator by seq
    status = fdb_iterator_sequence_init(db , &it, 0, 0, FDB_ITR_NONE);
    // must fail
    TEST_CHK_NE(FDB_RESULT_SUCCESS, status);

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    free(rdoc);
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    // open db
    fconfig.seqtree_opt = FDB_SEQTREE_USE;
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "seq_tree_exception_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i],
                       (void *)keybuf,  strlen(keybuf),
                       (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen with an option disabling seq tree
    fconfig.seqtree_opt = FDB_SEQTREE_NOT_USE;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    // must succeed
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("sequence tree exception test");
}

void wal_commit_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "wal_commit_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert half documents
    for (i=0;i<n/2;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void *)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // insert the other half documents
    for (i=n/2;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void *)keybuf, strlen(keybuf),
            (void *)metabuf, strlen(metabuf), (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "wal_commit_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve documents
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i < n/2) {
            // committed documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // not committed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("WAL commit test");
}

void db_close_and_remove()
{

    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc *, n);
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    char keybuf[256], metabuf[256], bodybuf[256];

    remove_files_with_prefix("dummy");

    // open dbfile
    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    fconfig.cleanup_cache_onclose = false;
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);

    // write to db
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
        fdb_doc_free(doc[i]);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // close
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // remove dbfile
    remove_files_with_prefix("dummy");

    // re-open read-only
    fconfig.flags = FDB_OPEN_FLAG_RDONLY;
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_NO_SUCH_FILE, status);

    fdb_shutdown();
    TEST_RESULT("db close and remove");
}

void db_drop_test()
{
    TEST_INIT();

    int i;
    int n = 3;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc *, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "db_drop_test");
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

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // Remove the database file manually.
    remove_path("dummy1");

    // Open the empty db with the same name.
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "db_drop_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // now insert a new doc.
    test_format_buf(keybuf, "key{}", 0);
    test_format_buf(metabuf, "meta{}", 0);
    test_format_buf(bodybuf, "body{}", 0);
    fdb_doc_free(doc[0]);
    fdb_doc_create(&doc[0], (void*)keybuf, strlen(keybuf),
        (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
    fdb_set(db, doc[0]);

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // search by key
    fdb_doc_create(&rdoc, doc[0]->key, doc[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // Make sure that a doc seqnum starts with one.
    TEST_CHK(rdoc->seqnum == 1);

    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    fdb_doc_free(rdoc);
    rdoc = nullptr;
    for (i=0;i<2;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("Database drop test");
}

void db_destroy_test()
{
    TEST_INIT();

    int i;
    int n = 30;
    fdb_file_handle *dbfile, *dbfile2;
    fdb_kvs_handle *db, *db2;
    fdb_doc **doc = alca(fdb_doc *, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert 30 documents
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

    // Open the empty db with the same name.
    fdb_open(&dbfile2, "./dummy2", &fconfig);
    fdb_kvs_open(dbfile2, &db2, nullptr, &kvs_config);
    status = fdb_set_log_callback(db2, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // insert 30 documents
    for (i=0;i<n;++i){
        fdb_set(db2, doc[i]);
    }

    // commit
    fdb_commit(dbfile2, FDB_COMMIT_NORMAL);

    // Only close db not db2 and try to destroy
    fdb_close(dbfile);

    status = fdb_destroy("./dummy2", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_FILE_IS_BUSY, status);

    //Now close the open db file
    fdb_close(dbfile2);

    status = fdb_destroy("./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Open the same db with the same names.
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "db_destroy_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // search by key
    fdb_doc_create(&rdoc, doc[0]->key, doc[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    fdb_close(dbfile);

    // free all documents
    fdb_doc_free(rdoc);
    rdoc = nullptr;
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("Database destroy test");
}

// Test for MB-16348
/**
 * fdb_destroy() must work when it is the call which initializes ForestDB
 * (i.e., before fdb_init() or after fdb_shutdown()), also for a file which
 * has no commit header yet. It used to fail with
 * FDB_RESULT_NO_DB_HEADERS, as the superblock operations were only
 * installed by fdb_init().
 */
void db_destroy_before_init_test() {
    TEST_INIT();

    fdb_status status;
    fdb_file_handle* dbfile;
    fdb_config fconfig = fdb_get_default_config();

    remove_files_with_prefix("dummy");

    // create a file without committing anything
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // ForestDB isn't initialized: fdb_destroy() initializes it
    status = fdb_destroy("./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(!std::filesystem::exists("./dummy1"));

    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    TEST_RESULT("db destroy before init test");
}

/**
 * Test fdb_destroy() with an absolute path to a file in a directory other
 * than the current working directory, in auto compaction mode (MB-16348:
 * the files found by scanning the directory were removed by their bare
 * names, i.e. relative to the working directory).
 */
void db_destroy_test_full_path()
{
    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_config config;
    fdb_status s;

    // Use a subdirectory of the test's own directory, so the files aren't
    // in the working directory (which would hide the bug) and can't
    // collide with any other test run
    const auto dir = std::filesystem::absolute("destroy_full_path");
    std::filesystem::remove_all(dir);
    TEST_CHK(std::filesystem::create_directory(dir));
    const auto path = (dir / "fdb_destroy_test").string();

    config = fdb_get_default_config();
    config.compaction_mode = FDB_COMPACTION_AUTO;

    s = fdb_open(&dbfile, path.c_str(), &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(!std::filesystem::is_empty(dir));

    s = fdb_destroy(path.c_str(), &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    TEST_CHK(std::filesystem::is_empty(dir));

    fdb_shutdown();
    std::filesystem::remove(dir);

    TEST_RESULT("Database destroy (full path) test");
}

void operational_stats_test(bool multi_kv)
{
    TEST_INIT();

    int i, r;
    int n = 10;
    int num_kv = 4;
    fdb_file_handle *dbfile;
    fdb_kvs_handle **db = alca(fdb_kvs_handle*, num_kv);
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc real_doc;
    fdb_doc *rdoc = &real_doc;
    fdb_status status;
    fdb_iterator *iterator;
    fdb_kvs_ops_info info, rinfo;

    char keybuf[256], bodybuf[256];
    memset(&info, 0, sizeof(fdb_kvs_ops_info));
    memset(&real_doc, 0, sizeof(fdb_doc));
    real_doc.key = &keybuf;
    real_doc.body = &bodybuf;

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    fconfig.buffercache_size = 0;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = multi_kv;
    r = 0;

    fdb_open(&dbfile, "./dummy1", &fconfig);
    if (multi_kv) {
        num_kv = 4;
        for (r = num_kv - 1; r >= 0; --r) {
            char tmp[16];
            test_format_buf(tmp, "kv{}", r);
            status = fdb_kvs_open(dbfile, &db[r], tmp, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_set_log_callback(db[r], logCallbackFunc,
                                          (void *) "operational_stats_test");
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    } else {
        num_kv = 1;
        status = fdb_kvs_open_default(dbfile, &db[r], &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_set_log_callback(db[r], logCallbackFunc,
                (void *) "operational_stats_test");
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    for (i = 0; i < n; ++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i],
                       (void*)keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       (void*)bodybuf,
                       strlen(bodybuf) + 1);
        for (r = num_kv - 1; r >= 0; --r) {
            status = fdb_set(db[r], doc[i]);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_get_kvs_ops_info(db[r], &rinfo);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            info.num_sets = i + 1;
            TEST_CMP(&rinfo, &info, sizeof(fdb_kvs_ops_info));
        }
    }

    for (r = num_kv - 1; r >= 0; --r) {
        // range scan (before flushing WAL)
        fdb_iterator_init(db[r], &iterator, nullptr, 0, nullptr, 0, 0x0);
        i = 0;
        do {
            status = fdb_iterator_get(iterator, &rdoc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->key, doc[i]->key, rdoc->keylen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
            status = fdb_get_kvs_ops_info(db[r], &rinfo);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            ++info.num_iterator_gets;
            ++info.num_iterator_moves;
            TEST_CMP(&rinfo, &info, sizeof(fdb_kvs_ops_info));
            ++i;
        } while(fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
        ++info.num_iterator_moves; // account for the last move that failed
        fdb_iterator_close(iterator);

        fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
        ++info.num_commits;

        status = fdb_get_kvs_ops_info(db[r], &rinfo);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(&rinfo, &info, sizeof(fdb_kvs_ops_info));

        if (r) {
            info.num_iterator_gets = 0;
            info.num_iterator_moves = 0;
        }
    }

    ++info.num_compacts;
    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    status = fdb_get_kvs_ops_info(db[0], &rinfo);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CMP(&rinfo, &info, sizeof(fdb_kvs_ops_info));

    for (i = 0; i < n; ++i){
        test_format_buf(keybuf, "key{}", i);
        for (r = num_kv - 1; r >= 0; --r) {
            if (i % 2 == 0) {
                if (i % 4 == 0) {
                    status = fdb_get_metaonly(db[r], rdoc);
                } else {
                    rdoc->seqnum = i + 1;
                    status = fdb_get_byseq(db[r], rdoc);
                }
            } else {
                status = fdb_get(db[r], rdoc);
            }
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_get_kvs_ops_info(db[r], &rinfo);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            info.num_gets = i + 1;
            TEST_CMP(&rinfo, &info, sizeof(fdb_kvs_ops_info));
        }
    }
    // also get latency stats..
    for (int i = 0; i < FDB_LATENCY_NUM_STATS; ++i) {
        fdb_latency_stat stat;
        memset(&stat, 0, sizeof(fdb_latency_stat));
        status = fdb_get_latency_stats(dbfile, &stat, i);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fprintf(stderr, "%d:\t%u\t%u\t%u\t%" _F64 "\n", i,
                stat.lat_max, stat.lat_avg, stat.lat_max, stat.lat_count);
    }

    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(bodybuf,
                    "Operational stats test {}",
                    multi_kv ? "multiple kv instances" : "single kv instance");
    TEST_RESULT(bodybuf);
}

struct work_thread_args{
    int tid;
    size_t nthreads;
    size_t ndocs;
    size_t writer;
    fdb_doc **doc;
    size_t time_sec;
    size_t nbatch;
    size_t compact_term;
    int *n_opened;
    int *filename_count;
    std::mutex* filename_count_lock;
    size_t nops;
    fdb_config *config;
    fdb_kvs_config *kvs_config;
};

//#define FILENAME "./hdd/dummy"
#define FILENAME "dummy"

#define KSIZE (100)
#define VSIZE (100)
#define IDX_DIGIT (7)
#define IDX_DIGIT_STR "7"

void *_worker_thread(void *voidargs)
{
    TEST_INIT();

    struct work_thread_args *args = (struct work_thread_args *)voidargs;
    int i, c, commit_count, filename_count;
    std::chrono::steady_clock::time_point ts_begin;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;
    fdb_doc* rdoc = nullptr;
    char temp[1024];

    // big enough for any int (the body only holds IDX_DIGIT digits of it)
    char cnt_str[16];
    int cnt_int;

    filename_count = *args->filename_count;
    test_format_buf(temp, FILENAME "{}", filename_count);
    fdb_open(&dbfile, temp, args->config);
    fdb_kvs_open_default(dbfile, &db, args->kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "worker_thread");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // wait until all other threads open the DB file.
    // (to avoid performing compaction before opening the file)
    {
        std::lock_guard<std::mutex> guard(*args->filename_count_lock);
        *args->n_opened += 1;
    }
    do {
        bool all_opened;
        {
            std::lock_guard<std::mutex> guard(*args->filename_count_lock);
            all_opened = (size_t)(*args->n_opened) == args->nthreads;
        }
        if (all_opened) {
            // all threads open the DB file
            break;
        }
        // sleep 1 sec
        sleep(1);
    } while (1);

    ts_begin = std::chrono::steady_clock::now();

    c = cnt_int = commit_count = 0;
    cnt_str[IDX_DIGIT] = 0;

    while (1){
        i = rand() % args->ndocs;
        fdb_doc_create(&rdoc,
                       args->doc[i]->key,
                       args->doc[i]->keylen,
                       nullptr,
                       0,
                       nullptr,
                       0);
        status = fdb_get(db, rdoc);

        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->body, args->doc[i]->body, (IDX_DIGIT+1));

        if (args->writer) {
            // if writer,
            // copy and parse the counter in body
            memcpy(cnt_str, (uint8_t *)rdoc->body + (IDX_DIGIT+1), IDX_DIGIT);
            cnt_str[IDX_DIGIT] = 0;
            cnt_int = atoi(cnt_str);

            // increase and rephrase
            snprintf(cnt_str,
                     sizeof(cnt_str),
                     "%0" IDX_DIGIT_STR "d",
                     ++cnt_int);
            memcpy((uint8_t *)rdoc->body + (IDX_DIGIT+1), cnt_str, IDX_DIGIT);

            // update and commit
            status = fdb_set(db, rdoc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

            if (args->nbatch > 0) {
                if (c % args->nbatch == 0) {
                    // commit for every NBATCH
                    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
                    commit_count++;
                    fdb_file_info info;
                    fdb_get_file_info(dbfile, &info);
                    if (args->compact_term == (size_t)commit_count &&
                        args->compact_term > 0 &&
                        info.new_filename == nullptr && args->tid == 0) {
                        // do compaction for every COMPACT_TERM batch
                        {
                            std::lock_guard<std::mutex> guard(
                                    *args->filename_count_lock);
                            *args->filename_count += 1;
                            filename_count = *args->filename_count;
                        }

                        test_format_buf(temp, FILENAME "{}", filename_count);

                        status = fdb_compact(dbfile, temp);
                        if (status != FDB_RESULT_SUCCESS) {
                            std::lock_guard<std::mutex> guard(
                                    *args->filename_count_lock);
                            *args->filename_count -= 1;
                        }

                        commit_count = 0;
                    }
                }
            }
        }
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        c++;

        if (test_elapsed_seconds(ts_begin) >= args->time_sec)
            break;
    }

    DBG("Thread #%d (%s) %d ops / %d seconds\n",
        args->tid, (args->writer)?("writer"):("reader"), c, (int)args->time_sec);
    args->nops = c;

    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fdb_kvs_close(db);
    fdb_close(dbfile);
    return nullptr;
}

void multi_thread_test(
    size_t ndocs, size_t wal_threshold, size_t time_sec,
    size_t nbatch, size_t compact_term, size_t nwriters, size_t nreaders)
{
    TEST_INIT();

    size_t nwrites, nreads;
    int i;
    int n = nwriters + nreaders;;
    std::vector<std::thread> tid(n);
    struct work_thread_args *args = alca(struct work_thread_args, n);
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, ndocs);
    fdb_status status;
    fdb_kvs_info kvs_info;

    int filename_count = 1;
    int n_opened = 0;
    std::mutex filename_count_lock;

    char keybuf[1024], metabuf[1024], bodybuf[1024], temp[1024];

    // remove previous dummy files
    remove_files_with_prefix(FILENAME);

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 16777216;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // initial population ===
    DBG("Initialize..\n");

    // open db
    test_format_buf(temp, FILENAME "{}", filename_count);
    fdb_open(&dbfile, temp, &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "multi_thread_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i = 0; (size_t)i < ndocs; ++i){
        _set_random_string_smallabt(temp, KSIZE - (IDX_DIGIT+1));
        TEST_CHK(snprintf(keybuf,
                          sizeof(keybuf),
                          "k%0" IDX_DIGIT_STR "d%s",
                          i,
                          temp) < int(sizeof(keybuf)));

        test_format_buf(metabuf, "m{:0" IDX_DIGIT_STR "d}", i);

        _set_random_string_smallabt(temp, VSIZE-(IDX_DIGIT*2+1));
        TEST_CHK(snprintf(bodybuf,
                          sizeof(bodybuf),
                          "b%0" IDX_DIGIT_STR "d%0" IDX_DIGIT_STR "d%s",
                          i,
                          0,
                          temp) < int(sizeof(bodybuf)));

        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fdb_kvs_close(db);
    fdb_close(dbfile);
    // end of population ===

    // drop OS's page cache
    //r = system("free && sync && echo 3 > /proc/sys/vm/drop_caches && free");

    // create workers
    for (i=0;i<n;++i){
        args[i].tid = i;
        args[i].nthreads = n;
        args[i].writer = (((size_t)i<nwriters)?(1):(0));
        args[i].ndocs = ndocs;
        args[i].doc = doc;
        args[i].time_sec = time_sec;
        args[i].nbatch = nbatch;
        args[i].compact_term = compact_term;
        args[i].n_opened = &n_opened;
        args[i].filename_count = &filename_count;
        args[i].filename_count_lock = &filename_count_lock;
        args[i].config = &fconfig;
        args[i].kvs_config = &kvs_config;
        tid[i] = std::thread(_worker_thread, &args[i]);
    }

    printf("wait for %d seconds..\n", (int)time_sec);

    // wait for thread termination
    for (i=0;i<n;++i){
        tid[i].join();
    }

    // free all documents
    for (i=0;(size_t)i<ndocs;++i){
        fdb_doc_free(doc[i]);
    }

    nwrites = nreads = 0;
    for (i=0;i<n;++i){
        if (args[i].writer) {
            nwrites += args[i].nops;
        } else {
            nreads += args[i].nops;
        }
    }
    printf("read: %.1f ops/sec\n", (double)nreads/time_sec);
    printf("write: %.1f ops/sec\n", (double)nwrites/time_sec);

    // check sequence number
    test_format_buf(temp, FILENAME "{}", filename_count);
    fdb_open(&dbfile, temp, &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    fdb_get_kvs_info(db, &kvs_info);
    TEST_CHK(kvs_info.last_seqnum == ndocs+nwrites);
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // shutdown
    fdb_shutdown();

    TEST_RESULT("multi thread test");
}

void *multi_thread_client_shutdown(void *args)
{

    TEST_INIT();

    int i;
    int nclients;
    fdb_file_handle *tdbfile;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    std::vector<std::thread> tid;

    if (args == nullptr) { // parent

        remove_files_with_prefix("dummy");
        nclients = 2;
        tid.resize(nclients);
        for (i=0;i<nclients;++i){
            tid[i] = std::thread(multi_thread_client_shutdown, (void*)&i);
        }
        for (i=0;i<nclients;++i){
            tid[i].join();
        }

        TEST_RESULT("multi thread client shutdown");
        return nullptr;
    }

    // threads enter here //

    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.compaction_threshold = 0;

    // open/close db
    status = fdb_open(&tdbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(tdbfile));

    // shutdown
    fdb_shutdown();
    return nullptr;
}

/**
 * Thread body for multi_thread_close_shutdown_test(): open and close the
 * shared file, then try to shut ForestDB down while the other threads are
 * still using it.
 */
static void close_shutdown_worker() {
    TEST_INIT();

    fdb_config fconfig = fdb_get_default_config();
    fconfig.wal_threshold = 1024;
    fconfig.compaction_threshold = 0;
    // a small cache keeps each init/shutdown cycle cheap
    fconfig.buffercache_size = 1024 * 1024;

    for (int iteration = 0; iteration < 2000; ++iteration) {
        fdb_file_handle* dbfile;
        TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                    fdb_open(&dbfile, "./close_shutdown", &fconfig));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(dbfile));
        // Fails with FILE_IS_BUSY while another thread has the file open
        const fdb_status status = fdb_shutdown();
        TEST_CHK(status == FDB_RESULT_SUCCESS ||
                 status == FDB_RESULT_FILE_IS_BUSY);
    }
}

/**
 * fdb_shutdown() must not free a file which another thread is still
 * closing (it used to free it as soon as the reference count reached
 * zero, before filemgr::close() was done with it).
 */
void multi_thread_close_shutdown_test() {
    TEST_INIT();

    remove_files_with_prefix("close_shutdown");
    std::vector<std::thread> threads;
    for (int thread = 0; thread < 8; ++thread) {
        threads.emplace_back(close_shutdown_worker);
    }
    for (auto& thread : threads) {
        thread.join();
    }
    // Every thread has closed the file, so the last shutdown must succeed
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_shutdown());
    remove_files_with_prefix("close_shutdown");

    TEST_RESULT("multi thread close shutdown test");
}

void *multi_thread_kvs_client(void *args)
{

    TEST_INIT();

    int i, j;
    int n = 50;
    int nclients = 20;
    int *tid_args = alca(int, nclients);
    char dbstr[256];
    char keybuf[256], metabuf[256], bodybuf[256];
    fdb_file_handle *dbfile;
    fdb_kvs_handle *tdb;
    fdb_kvs_handle **db = alca(fdb_kvs_handle*, nclients);
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    fdb_seqnum_t seqnum;
    std::vector<std::thread> tid;

    if (args == nullptr) { // parent

        remove_files_with_prefix("dummy");

        // init dbfile
        fconfig = fdb_get_default_config();
        fconfig.buffercache_size = 0;
        fconfig.wal_threshold = 1024;
        fconfig.compaction_threshold = 0;

        status = fdb_open(&dbfile, "./dummy1", &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        tid.resize(nclients);
        for (i=0;i<nclients;++i){
            test_format_buf(dbstr, "db{}", i);
            kvs_config = fdb_get_default_kvs_config();
            status = fdb_kvs_open(dbfile, &db[i], dbstr, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_kvs_close(db[i]);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
        for (i=0;i<nclients;++i){
            tid_args[i] = i;
            tid[i] = std::thread(multi_thread_kvs_client, (void*)&tid_args[i]);
        }
        for (i=0;i<nclients;++i){
            tid[i].join();
        }

        status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // check threads updated kvs
        for (i=0; i<nclients; i++){
            test_format_buf(dbstr, "db{}", i);
            kvs_config = fdb_get_default_kvs_config();
            status = fdb_kvs_open(dbfile, &db[i], dbstr, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

            // verify seqnum
            status = fdb_get_kvs_seqnum(db[i], &seqnum);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CHK(seqnum == (fdb_seqnum_t)n);

            for (j=0; j<n; j++){
                test_format_buf(keybuf, "key{}", j);
                test_format_buf(metabuf, "meta{}", j);
                test_format_buf(bodybuf, "body{}", j);
                fdb_doc_create(
                        &rdoc, keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
                status = fdb_get(db[i], rdoc);
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
                TEST_CHK(!memcmp(rdoc->key, keybuf, strlen(keybuf)));
                TEST_CHK(!memcmp(rdoc->meta, metabuf, rdoc->metalen));
                TEST_CHK(!memcmp(rdoc->body, bodybuf, rdoc->bodylen));
                fdb_doc_free(rdoc);
            }
            status = fdb_kvs_close(db[i]);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }

        status = fdb_close(dbfile);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_shutdown();
        TEST_RESULT("multi thread kvs client");
        return nullptr;
    }

    // threads enter here //

    // open fhandle
    fconfig = fdb_get_default_config();
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // get kvs ID from args
    memcpy(&i, args, sizeof(int));
    test_format_buf(dbstr, "db{}", i);
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_kvs_open(dbfile, &tdb, dbstr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
                                (void*)metabuf, strlen(metabuf),
                                (void*)bodybuf, strlen(bodybuf));
        status = fdb_set(tdb, doc[i]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_doc_free(doc[i]);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_close(dbfile);
    return nullptr;
}

void *multi_thread_fhandle_share(void *args)
{
    TEST_INIT();
    fdb_status status;
    int n = 2000;
    int i;
    char tmpbuf[32];
    typedef struct {
        fdb_file_handle *dbfile;
        fdb_kvs_handle *def;
        fdb_kvs_handle *main;
        fdb_kvs_handle *back;
        bool isWriter;
        std::atomic<bool> shutdown;
    } thread_data_t;

    if (args == nullptr) { // MAIN THREAD..
        int nthreads = 2; // Half of these are reader and half are writers
        int nwriters = nthreads / 2;
        std::vector<std::thread> tid(nthreads);
        thread_data_t *tdata = (thread_data_t *) malloc(nthreads
                                               * sizeof(thread_data_t));
        fdb_kvs_config kvs_config;
        fdb_config fconfig;

        remove_files_with_prefix("func_test");

        // Shared File Handle data...
        fconfig = fdb_get_default_config();
        fconfig.buffercache_size = 0;
        fconfig.compaction_threshold = 0;
        fconfig.num_compactor_threads = 1;
        kvs_config = fdb_get_default_kvs_config();
        for (i=0; i < nwriters; ++i) {
            // Let Readers share same file handle as writers..
            fdb_file_handle *dbfile;
            test_format_buf(tmpbuf, "./func_test_pt.{}", i);
            status = fdb_open(&dbfile, tmpbuf, &fconfig);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            tdata[i].dbfile = dbfile;
            int ridx = i+nwriters; // reader index
            tdata[ridx].dbfile = dbfile;
            tdata[i].isWriter = true;
            // Open separate KVS Handles for Readers..
            tdata[ridx].isWriter = false; // Set for readers
            status = fdb_kvs_open_default(dbfile, &tdata[ridx].def, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_kvs_open(dbfile, &tdata[ridx].main, "main", &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_kvs_open(dbfile, &tdata[ridx].back, "back", &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            // Open Separate KVS Handle for Writers..
            status = fdb_kvs_open_default(dbfile, &tdata[i].def, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_kvs_open(dbfile, &tdata[i].main, "main", &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_kvs_open(dbfile, &tdata[i].back, "back", &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
        printf("Creating %d writers+readers over %d docs..\n", nwriters, n);
        for (i=nthreads - 1;i>=0;--i){
            tdata[i].shutdown = false;
            tid[i] = std::thread(multi_thread_fhandle_share,
                                 reinterpret_cast<void*>(&tdata[i]));
        }
        for (i=0; i < nwriters; ++i) { // first wait for writers..
            tid[i].join();
            printf("Writer %d done\n", i);
            tdata[i+nwriters].shutdown = true; // tell reader to shutdown
        }
        for (;i<nthreads;++i){ // now wait for readers..
            tid[i].join();
        }

        for (i=0; i<nwriters;++i) {
            status = fdb_close(tdata[i].dbfile);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }

        free(tdata);
        fdb_shutdown();
        TEST_RESULT("multi thread file handle share test");
        return nullptr;
    }
    // threads enter here ----
    thread_data_t *tdata = reinterpret_cast<thread_data_t *>(args);
    if (tdata->isWriter) { // Writer Threads Run this...
        for (i=0; i < n; ++i) {
            test_format_buf(tmpbuf, "key{:03d}", i);
            status = fdb_set_kv(tdata->main, &tmpbuf, 7, nullptr, 0);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_set_kv(tdata->back, &tmpbuf, 7, nullptr, 0);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_set_kv(tdata->def, &tmpbuf, 7, nullptr, 0);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            if (n % 100 == 0) {
                status = fdb_commit(tdata->dbfile,
                                    FDB_COMMIT_MANUAL_WAL_FLUSH);
                TEST_CHK_NE(FDB_RESULT_HANDLE_BUSY, status);
            }
        }
        return nullptr;
    } // else  Reader Threads Run this ...
    while (!tdata->shutdown) {
        for (i=0; i < n; ++i) {
            void *value = nullptr;
            size_t valuelen;
            test_format_buf(tmpbuf, "key{:03d}", i);
            status = fdb_get_kv(tdata->main, &tmpbuf, 7, &value, &valuelen);
            TEST_CHK_NE(FDB_RESULT_HANDLE_BUSY, status);
            status = fdb_get_kv(tdata->back, &tmpbuf, 7, &value, &valuelen);
            TEST_CHK_NE(FDB_RESULT_HANDLE_BUSY, status);
            status = fdb_get_kv(tdata->def, &tmpbuf, 7, &value, &valuelen);
            TEST_CHK_NE(FDB_RESULT_HANDLE_BUSY, status);
        }
    }

    return nullptr;
}

void incomplete_block_test()
{
    TEST_INIT();

    int i;
    int n = 2;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "incomplete_block_test");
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

    // retrieve documents
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        // updated documents
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("incomplete block test");
}


static int _cmp_double(void *key1, size_t keylen1, void *key2, size_t keylen2)
{
    double aa, bb;

    if (!keylen1) {
        // key1 not set
        return -1;
    }
    if (!keylen2) {
        // key2 not set
        return 1;
    }

    aa = *(double *)key1;
    bb = *(double *)key2;

    if (aa<bb) {
        return -1;
    } else if (aa>bb) {
        return 1;
    } else {
        return 0;
    }
}

void custom_compare_primitive_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_iterator *iterator;

    char keybuf[256], bodybuf[256];
    double key_double, key_double_prev;

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = true;

    kvs_config.custom_cmp = _cmp_double;

    // open db with custom compare function for double key type
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "custom_compare_primitive_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    for (i=0;i<n;++i){
        key_double = 10000/(i*11.0);
        memcpy(keybuf, &key_double, sizeof(key_double));
        test_format_buf(bodybuf, "value: {}, {}", i, key_double);
        fdb_doc_create(&doc[i],
                       (void*)keybuf,
                       sizeof(key_double),
                       nullptr,
                       0,
                       (void*)bodybuf,
                       strlen(bodybuf) + 1);
        fdb_set(db, doc[i]);
    }

    // range scan (before flushing WAL)
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    key_double_prev = -1;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        memcpy(&key_double, rdoc->key, rdoc->keylen);
        TEST_CHK(key_double > key_double_prev);
        key_double_prev = key_double;
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    } while(fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    fdb_iterator_close(iterator);

    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // range scan (after flushing WAL)
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    key_double_prev = -1;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        memcpy(&key_double, rdoc->key, rdoc->keylen);
        TEST_CHK(key_double > key_double_prev);
        key_double_prev = key_double;
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    fdb_iterator_close(iterator);

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    // range scan (after compaction)
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    key_double_prev = -1;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        memcpy(&key_double, rdoc->key, rdoc->keylen);
        TEST_CHK(key_double > key_double_prev);
        key_double_prev = key_double;
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    } while(fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    fdb_iterator_close(iterator);

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("custom compare function for primitive key test");
}

static int _cmp_variable(void *key1, size_t keylen1, void *key2, size_t keylen2)
{
    if (keylen1 < 6 || keylen2 < 6) {
        return (keylen1 - keylen2);
    }
    // compare only 3rd~8th bytes (ignore the others)
    return memcmp((uint8_t*)key1+2, (uint8_t*)key2+2, 6);
}

void custom_compare_variable_test()
{
    TEST_INIT();

    int i, j;
    int n = 1000;
    int count;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db, *db2;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_iterator *iterator;

    size_t keylen = 16;
    size_t prev_keylen;
    char keybuf[256], bodybuf[256];
    char prev_key[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.seqtree_opt = FDB_SEQTREE_USE;
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = true;

    kvs_config.custom_cmp = _cmp_variable;

    // open db with custom compare function for variable length key type
    //fdb_open_cmp_variable(&dbfile, "./dummy1", &fconfig);
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "custom_compare_variable_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    for (i=0;i<n;++i){
        for (j=0;j<2;++j){
            keybuf[j] = 'a' + rand()%('z'-'a');
        }
        test_format_ptr(keybuf + 2, "{:06d}", i);
        for (j=8;(size_t)j<keylen-1;++j){
            keybuf[j] = 'a' + rand()%('z'-'a');
        }
        keybuf[keylen-1] = 0;
        test_format_buf(bodybuf, "value: {}", i);
        fdb_doc_create(&doc[i],
                       (void*)keybuf,
                       keylen,
                       nullptr,
                       0,
                       (void*)bodybuf,
                       strlen(bodybuf) + 1);
        fdb_set(db, doc[i]);
    }

    // point query
    for (i=0;i<n;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(rdoc->bodylen == doc[i]->bodylen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);

        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // range scan (before flushing WAL)
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    test_format_buf(prev_key, "{:016d}", 0);
    count = 0;
    prev_keylen = 16;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(_cmp_variable(prev_key, prev_keylen, rdoc->key, rdoc->keylen) <= 0);
        prev_keylen = rdoc->keylen;
        memcpy(prev_key, rdoc->key, rdoc->keylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        count++;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    TEST_CHK(count == n);
    fdb_iterator_close(iterator);

    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // range scan (after flushing WAL)
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    test_format_buf(prev_key, "{:016d}", 0);
    count = 0;
    prev_keylen = 16;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(_cmp_variable(prev_key, prev_keylen, rdoc->key, rdoc->keylen)
                 <= 0);
        prev_keylen = rdoc->keylen;
        memcpy(prev_key, rdoc->key, rdoc->keylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        count++;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    TEST_CHK(count == n);
    fdb_iterator_close(iterator);

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    // range scan (after compaction)
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    test_format_buf(prev_key, "{:016d}", 0);
    count = 0;
    prev_keylen = 16;
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(_cmp_variable(prev_key, prev_keylen, rdoc->key, rdoc->keylen) <= 0);
        prev_keylen = rdoc->keylen;
        memcpy(prev_key, rdoc->key, rdoc->keylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        count++;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    TEST_CHK(count == n);
    fdb_iterator_close(iterator);

    // range scan by sequence
    fdb_iterator_sequence_init(db, &iterator, 0, 0, 0x0);
    count = 0;
    do { // forward
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        count++;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
    TEST_CHK(count == n);

    // Reverse direction
    for (; fdb_iterator_prev(iterator) != FDB_RESULT_ITERATOR_FAIL; --count) {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    };
    TEST_CHK(count == 0);
    fdb_iterator_close(iterator);

    // open another handle
    kvs_config.custom_cmp = nullptr;
    fdb_kvs_open_default(dbfile, &db2, &kvs_config);

    // point query
    for (i=0;i<n;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db2, rdoc);

        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(rdoc->bodylen == doc[i]->bodylen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);

        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // close db file
    fdb_kvs_close(db);
    fdb_kvs_close(db2);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("custom compare function for variable length key test");
}

/*
 * custom compare test with commit and compact
 *    eqkeys:  boolean to toggle whether bytes in
 *             comparision range are equal
 */
void custom_compare_commit_compact(bool eqkeys)
{
    TEST_INIT();

    int i, j;
    int count;
    int n = 10;
    static const int len = 1024;
    char keybuf[len];
    static const char *achar = "a";
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_iterator *iterator;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = true;

    kvs_config.custom_cmp = _cmp_variable;

    remove_files_with_prefix("dummy");

    // open db
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    for (i=0;i<n;++i){
        if(eqkeys){
            test_format_buf(keybuf, "{}", i);
            for (j=1;j<len;++j) {
                keybuf[j] = *achar;
            }
        } else {
            test_format_buf(keybuf, "000{}", i);
            for (j=4;j<len;++j) {
                keybuf[j] = *achar;
            }
        }
        keybuf[len-1] = '\0';
        // set kv
        status = fdb_set_kv(db, keybuf, strlen(keybuf), nullptr, 0);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // compact pre & post commit
    fdb_compact(dbfile, nullptr);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    fdb_compact(dbfile, nullptr);

    // scan after flush
    count = 0;
    fdb_iterator_init(db, &iterator, nullptr, 0, nullptr, 0, 0x0);
    do {
        status = fdb_iterator_get(iterator, &rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
        count++;
    } while (fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);

    if (eqkeys) {
        // since the custom cmp function compares only 3rd~8th bytes,
        // all keys are identified as the same key.
        TEST_CHK(count == 1);
    } else {
        TEST_CHK(count == n);
    }

    fdb_iterator_close(iterator);

    fdb_close(dbfile);
    fdb_shutdown();

    TEST_RESULT("custom compare commit compact");

}

void custom_seqnum_test(bool multi_kv)
{
    TEST_INIT();

    int i, r;
    int n = 10;
    int num_kv = 4;
    fdb_file_handle *dbfile;
    fdb_kvs_handle **db = alca(fdb_kvs_handle*, num_kv);
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc real_doc;
    fdb_doc *rdoc = &real_doc;
    fdb_status status;
    fdb_iterator *iterator;

    char keybuf[256], bodybuf[256];
    memset(&real_doc, 0, sizeof(fdb_doc));
    real_doc.key = &keybuf;
    real_doc.body = &bodybuf;

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.compaction_threshold = 0;
    fconfig.multi_kv_instances = multi_kv;
    r = 0;

    fdb_open(&dbfile, "./dummy1", &fconfig);
    if (multi_kv) {
        num_kv = 4;
        for (r = num_kv - 1; r >= 0; --r) {
            char tmp[16];
            test_format_buf(tmp, "kv{}", r);
            status = fdb_kvs_open(dbfile, &db[r], tmp, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            status = fdb_set_log_callback(db[r], logCallbackFunc,
                                          (void *) "custom_seqnum_test");
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    } else {
        num_kv = 1;
        status = fdb_kvs_open_default(dbfile, &db[r], &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_set_log_callback(db[r], logCallbackFunc,
                (void *) "custom_seqnum_test");
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    for (i = 0; i < n/2; ++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i],
                       (void*)keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       (void*)bodybuf,
                       strlen(bodybuf) + 1);
        for (r = num_kv - 1; r >= 0; --r) {
            status = fdb_set(db[r], doc[i]);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    for (i = n/2; i < n; ++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i],
                       (void*)keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       (void*)bodybuf,
                       strlen(bodybuf) + 1);
        for (r = num_kv - 1; r >= 0; --r) {
            fdb_doc_set_seqnum(doc[i], (i+1)*2); // double seqnum instead of ++
            status = fdb_set(db[r], doc[i]);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    for (r = num_kv - 1; r >= 0; --r) {
        // range scan (before flushing WAL)
        fdb_iterator_init(db[r], &iterator, nullptr, 0, nullptr, 0, 0x0);
        i = 0;
        do {
            status = fdb_iterator_get(iterator, &rdoc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->key, doc[i]->key, rdoc->keylen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
            ++i;
            if (i <= n/2) {
                TEST_CHK(rdoc->seqnum == (fdb_seqnum_t)i);
            } else {
                TEST_CHK(rdoc->seqnum == (fdb_seqnum_t)i*2);
            }
        } while(fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
        fdb_iterator_close(iterator);

        fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    }

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    for (i = n/2; i < n; ++i){
        test_format_buf(keybuf, "key{}", i);
        for (r = num_kv - 1; r >= 0; --r) {
            rdoc->seqnum = (i + 1)*2;
            status = fdb_get_byseq(db[r], rdoc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(bodybuf,
                    "Custom sequence number test {}",
                    multi_kv ? "multiple kv instances" : "single kv instance");
    TEST_RESULT(bodybuf);
}

void doc_compression_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    int dummy_len = 32;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256], temp[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.compress_document_body = true;
    fconfig.compaction_threshold = 0;
    fconfig.purging_interval = 1;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "doc_compression_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // set dummy str
    memset(temp, 'a', dummy_len);
    temp[dummy_len]=0;

    // insert documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        TEST_CHK(snprintf(bodybuf, sizeof(bodybuf), "body%d_%s", i, temp) <
                 int(sizeof(bodybuf)));
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove document #5
    fdb_doc_create(&rdoc,
                   doc[5]->key,
                   doc[5]->keylen,
                   doc[5]->meta,
                   doc[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "doc_compression_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // update dummy str
    dummy_len = 64;
    memset(temp, 'b', dummy_len);
    temp[dummy_len]=0;

    // update document #0 and #1
    for (i=0;i<2;++i){
        test_format_buf(metabuf, "newmeta{}", i);
        TEST_CHK(snprintf(bodybuf, sizeof(bodybuf), "newbody%d_%s", i, temp) <
                 int(sizeof(bodybuf)));
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
            (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // retrieve documents
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    // retrieve documents after compaction
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }

        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("document compression test");
}

void read_doc_by_offset_test()
{
    TEST_INIT();

    int i;
    int n = 100;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc *rdoc, *rdoc1;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 3600;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "read_doc_by_offset_test");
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

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // update documents from #0 to #49
    for (i=0;i<n/2;++i){
        test_format_buf(metabuf, "meta2{}", i);
        test_format_buf(bodybuf, "body2{}", i);
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
            (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    // remove document #50
    fdb_doc_create(&rdoc,
                   doc[50]->key,
                   doc[50]->keylen,
                   doc[50]->meta,
                   doc[50]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    fdb_doc_create(&rdoc, doc[5]->key, doc[5]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get_metaonly(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(rdoc->deleted == false);
    TEST_CMP(rdoc->meta, doc[5]->meta, rdoc->metalen);
    // Fetch #5 doc using its offset.
    status = fdb_get_byoffset(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(rdoc->deleted == false);
    TEST_CMP(rdoc->meta, doc[5]->meta, rdoc->metalen);
    TEST_CMP(rdoc->body, doc[5]->body, rdoc->bodylen);

    // MB-13095
    fdb_doc_create(&rdoc1, nullptr, 0, nullptr, 0, nullptr, 0);
    rdoc1->offset = rdoc->offset;
    status = fdb_get_byoffset(db, rdoc1);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CMP(rdoc1->key, doc[5]->key, rdoc1->keylen);
    TEST_CMP(rdoc1->meta, doc[5]->meta, rdoc1->metalen);
    TEST_CMP(rdoc1->body, doc[5]->body, rdoc1->bodylen);

    fdb_doc_free(rdoc);
    rdoc = nullptr;
    fdb_doc_free(rdoc1);

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    fdb_doc_create(
            &rdoc, doc[50]->key, doc[50]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get_metaonly(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(rdoc->deleted == true);
    TEST_CMP(rdoc->meta, doc[50]->meta, rdoc->metalen);
    // Fetch #50 doc using its offset.
    status = fdb_get_byoffset(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
    TEST_CHK(rdoc->deleted == true);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("read_doc_by_offset test");
}

void purge_logically_deleted_doc_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");
    remove_path("fdb_test_config.json");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 2;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "purge_logically_deleted_doc_test");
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

    // remove document #5
    fdb_doc_create(&rdoc,
                   doc[5]->key,
                   doc[5]->keylen,
                   doc[5]->meta,
                   doc[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    // do compaction
    fdb_compact(dbfile, (char *) "./dummy2");

    // retrieve documents after compaction
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }
        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;

        // retrieve metadata
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get_metaonly(db, rdoc);
        if (i != 5) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            // If the above compaction takes longer than two secs (e.g., slow disk),
            // then, fdb_get_metaonly will return KEY_NOT_FOUND error.
            TEST_CHK(status == FDB_RESULT_SUCCESS ||
                     status == FDB_RESULT_KEY_NOT_FOUND);
        }
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    printf("wait for 3 seconds..\n");
    sleep(3);

    // do one more compaction
    fdb_compact(dbfile, (char *) "./dummy3");

    // retrieve documents after compaction
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
            TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }
        // free result document
        fdb_doc_free(rdoc);
        rdoc = nullptr;

        // retrieve metadata
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get_metaonly(db, rdoc);
        if (i != 5) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            // logically deletec document must be purged during the compaction
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("purge logically deleted doc test");
}

void api_wrapper_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    size_t valuelen;
    void *value;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;

    char keybuf[256], bodybuf[256], temp[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "api_wrapper_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // error check
    status = fdb_set_kv(db, nullptr, 0, nullptr, 0);
    TEST_CHK_EQ(FDB_RESULT_INVALID_ARGS, status);

    // insert key-value pairs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(bodybuf, "body{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // remove key5
    test_format_buf(keybuf, "key{}", 5);
    status = fdb_del_kv(db, keybuf, strlen(keybuf));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // error check
    status = fdb_del_kv(db, nullptr, 0);
    TEST_CHK_EQ(FDB_RESULT_INVALID_ARGS, status);

    // retrieve key-value pairs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);

        if (i != 5) {
            // updated documents
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            test_format_buf(temp, "body{}", i);
            TEST_CMP(value, temp, valuelen);
            fdb_free_block(value);
        } else {
            // removed document
            TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);
        }
    }

    // error check
    status = fdb_get_kv(db, nullptr, 0, &value, &valuelen);
    TEST_CHK_EQ(FDB_RESULT_INVALID_ARGS, status);

    status = fdb_get_kv(db, keybuf, strlen(keybuf), nullptr, nullptr);
    TEST_CHK_EQ(FDB_RESULT_INVALID_ARGS, status);

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("API wrapper test");
}


void flush_before_commit_test()
{
    TEST_INIT();

    int i;
    int n = 30;
    fdb_file_handle *dbfile, *dbfile_txn;
    fdb_kvs_handle *db, *db_txn;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 5;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;
    fconfig.wal_flush_before_commit = true;

    // open db
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_open(&dbfile_txn, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    fdb_kvs_open_default(dbfile_txn, &db_txn, &kvs_config);
    status = fdb_set_log_callback(db_txn, logCallbackFunc,
                                  (void *) "flush_before_commit_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // create docs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
                                (void*)metabuf, strlen(metabuf),
                                (void*)bodybuf, strlen(bodybuf));
    }

    // non-transactional commit first, transactional commit next
    fdb_begin_transaction(dbfile_txn, FDB_ISOLATION_READ_COMMITTED);
    for (i=0;i<2;++i){
        fdb_set(db, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    for (i=0;i<2;++i){
        fdb_set(db_txn, doc[i]);
    }
    fdb_end_transaction(dbfile_txn, FDB_COMMIT_NORMAL);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // transactional commit first, non-transactional commit next
    fdb_begin_transaction(dbfile_txn, FDB_ISOLATION_READ_COMMITTED);
    for (i=0;i<2;++i){
        fdb_set(db_txn, doc[i]);
    }
    fdb_end_transaction(dbfile_txn, FDB_COMMIT_NORMAL);
    for (i=0;i<2;++i){
        fdb_set(db, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // concurrent update (non-txn commit first, txn commit next)
    fdb_begin_transaction(dbfile_txn, FDB_ISOLATION_READ_COMMITTED);
    for (i=0;i<2;++i){
        fdb_set(db_txn, doc[i]);
    }
    for (i=0;i<2;++i){
        fdb_set(db, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    fdb_end_transaction(dbfile_txn, FDB_COMMIT_NORMAL);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // concurrent update (txn commit first, non-txn commit next)
    fdb_begin_transaction(dbfile_txn, FDB_ISOLATION_READ_COMMITTED);
    for (i=0;i<2;++i){
        fdb_set(db, doc[i]);
    }
    for (i=0;i<2;++i){
        fdb_set(db_txn, doc[i]);
    }
    fdb_end_transaction(dbfile_txn, FDB_COMMIT_NORMAL);
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // begin transaction
    fdb_begin_transaction(dbfile_txn, FDB_ISOLATION_READ_COMMITTED);

    // insert docs using transaction
    for (i=0;i<10;++i){
        fdb_set(db_txn, doc[i]);
    }

    // insert docs without transaction
    for (i=10;i<20;++i){
        fdb_set(db, doc[i]);
    }

    // do compaction
    fdb_compact(dbfile, "dummy2");

    for (i=20;i<25;++i){
        fdb_set(db_txn, doc[i]);
    }
    // end transaction
    fdb_end_transaction(dbfile_txn, FDB_COMMIT_NORMAL);

    for (i=25;i<30;++i){
        fdb_set(db, doc[i]);
    }

    // close db file
    fdb_close(dbfile);
    fdb_close(dbfile_txn);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("flush before commit test");
}

void flush_before_commit_multi_writers_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    fdb_file_handle *dbfile1, *dbfile2;
    fdb_kvs_handle *db1, *db2;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fconfig = fdb_get_default_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 8;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;
    fconfig.wal_flush_before_commit = true;

    kvs_config = fdb_get_default_kvs_config();

    // open db
    fdb_open(&dbfile1, "dummy1", &fconfig);
    fdb_kvs_open(dbfile1, &db1, nullptr, &kvs_config);

    // create & insert docs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
                                (void*)metabuf, strlen(metabuf),
                                (void*)bodybuf, strlen(bodybuf));
        fdb_set(db1, doc[i]);
    }
    fdb_commit(dbfile1, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // open second writer
    fdb_open(&dbfile2, "dummy1", &fconfig);
    fdb_kvs_open(dbfile2, &db2, nullptr, &kvs_config);

    for (i=0;i<n/2;++i){
        test_format_buf(metabuf, "meta2{}", i);
        test_format_buf(bodybuf, "body2{}(db2)", i);
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
            (void *)bodybuf, strlen(bodybuf));
        fdb_set(db2, doc[i]);
    }
    for (i=n/2;i<n;++i){
        test_format_buf(metabuf, "meta2{}", i);
        test_format_buf(bodybuf, "body2{}(db1)", i);
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
            (void *)bodybuf, strlen(bodybuf));
        fdb_set(db1, doc[i]);
    }

    // retrieve before commit
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta2{}", i);
        if (i < n/2) {
            test_format_buf(bodybuf, "body2{}(db2)", i);
        } else {
            test_format_buf(bodybuf, "body2{}(db1)", i);
        }
        // retrieve through db1
        fdb_doc_create(
                &rdoc, (void*)keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
        status = fdb_get(db1, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(metabuf, rdoc->meta, rdoc->metalen);
        TEST_CMP(bodybuf, rdoc->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;

        // retrieve through db2
        fdb_doc_create(
                &rdoc, (void*)keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
        status = fdb_get(db2, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(metabuf, rdoc->meta, rdoc->metalen);
        TEST_CMP(bodybuf, rdoc->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    fdb_commit(dbfile1, FDB_COMMIT_NORMAL);
    fdb_commit(dbfile2, FDB_COMMIT_NORMAL);

    // retrieve after commit
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta2{}", i);
        if (i < n/2) {
            test_format_buf(bodybuf, "body2{}(db2)", i);
        } else {
            test_format_buf(bodybuf, "body2{}(db1)", i);
        }
        // retrieve through db1
        fdb_doc_create(
                &rdoc, (void*)keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
        status = fdb_get(db1, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(metabuf, rdoc->meta, rdoc->metalen);
        TEST_CMP(bodybuf, rdoc->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;

        // retrieve through db2
        fdb_doc_create(
                &rdoc, (void*)keybuf, strlen(keybuf), nullptr, 0, nullptr, 0);
        status = fdb_get(db2, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(metabuf, rdoc->meta, rdoc->metalen);
        TEST_CMP(bodybuf, rdoc->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // close db file
    fdb_close(dbfile1);
    fdb_close(dbfile2);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("flush before commit with multi writers test");
}

void auto_commit_test()
{
    TEST_INIT();

    int i;
    int n = 5000;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;

    char key[256], value[256];
    void *value_out;
    size_t valuelen;

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.wal_threshold = 4096;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.durability_opt = FDB_DRB_ASYNC;
    fconfig.auto_commit = true;

    // open db
    status = fdb_open(&dbfile, "dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert docs
    for (i=0;i<n;++i){
        test_format_buf(key, "key{}", i);
        test_format_buf(value, "body{}", i);
        status = fdb_set_kv(db, key, strlen(key)+1, value, strlen(value)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // retrieve check before close
    for (i=0;i<n;++i){
        test_format_buf(key, "key{}", i);
        test_format_buf(value, "body{}", i);
        status = fdb_get_kv(db, key, strlen(key)+1, &value_out, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(value_out, value, valuelen);
        fdb_free_block(value_out);
    }

    status = fdb_kvs_close(db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // close & reopen
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_open(&dbfile, "dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve check again
    for (i=0;i<n;++i){
        test_format_buf(key, "key{}", i);
        test_format_buf(value, "body{}", i);
        status = fdb_get_kv(db, key, strlen(key)+1, &value_out, &valuelen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(value_out, value, valuelen);
        fdb_free_block(value_out);
    }

    // free all resources
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_shutdown();

    TEST_RESULT("auto commit test");
}

void auto_commit_space_used_test()
{
    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    int ntimes = 4;
    int i;
    char fname[32];

    // remove previous func_test test files
    remove_files_with_prefix("func_test");

    fconfig = fdb_get_default_config();
    fconfig.buffercache_size= 0;
    fconfig.auto_commit = true;

    fconfig = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();

    for (i = ntimes; i; --i) {
        test_format_buf(fname, "./func_test1");
        status = fdb_open(&dbfile, fname, &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_kvs_open(dbfile, &db, "justonekv", &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        fdb_file_info finfo;
        status = fdb_get_file_info(dbfile, &finfo);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        // Since V3 magic number, 7 blocks are used:
        // 4 superblocks + KV name header + Stale-tree root node + DB header
        TEST_CHK(finfo.file_size == fconfig.blocksize * 7);

        status = fdb_close(dbfile);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    fdb_shutdown();

    TEST_RESULT("auto_commit space used on close test");
}

void last_wal_flush_header_test()
{
    TEST_INIT();

    int i;
    int n = 30;
    fdb_file_handle *dbfile, *dbfile_txn1, *dbfile_txn2;
    fdb_kvs_handle *db, *db_txn1, *db_txn2;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    // open db
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_open(&dbfile_txn1, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    fdb_kvs_open_default(dbfile_txn1, &db_txn1, &kvs_config);

    // create docs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
                                (void*)metabuf, strlen(metabuf),
                                (void*)bodybuf, strlen(bodybuf));
    }

    // insert docs without transaction
    for (i=0;i<2;++i) {
        fdb_set(db, doc[i]);
    }
    // insert docs using transaction
    fdb_begin_transaction(dbfile_txn1, FDB_ISOLATION_READ_COMMITTED);
    for (i=2;i<4;++i){
        fdb_set(db_txn1, doc[i]);
    }
    // commit without transaction
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // close & reopen db
    fdb_close(dbfile);
    fdb_close(dbfile_txn1);
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_open(&dbfile_txn1, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    fdb_kvs_open_default(dbfile_txn1, &db_txn1, &kvs_config);

    // retrieve check
    for (i=0;i<4;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        if (i<2) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            TEST_CHK_NE(FDB_RESULT_SUCCESS, status);
        }
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // insert docs using transaction
    fdb_begin_transaction(dbfile_txn1, FDB_ISOLATION_READ_COMMITTED);
    for (i=2;i<4;++i){
        fdb_set(db_txn1, doc[i]);
    }
    // insert docs without transaction
    for (i=4;i<6;++i){
        fdb_set(db, doc[i]);
    }
    fdb_end_transaction(dbfile_txn1, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // close & reopen db
    fdb_close(dbfile);
    fdb_close(dbfile_txn1);
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_open(&dbfile_txn1, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    fdb_kvs_open_default(dbfile_txn1, &db_txn1, &kvs_config);

    // retrieve check
    for (i=0;i<6;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        if (i<4) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            // doesn't matter
        }
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // insert docs without transaction
    for (i=4;i<6;++i) {
        fdb_set(db, doc[i]);
    }
    fdb_begin_transaction(dbfile_txn1, FDB_ISOLATION_READ_COMMITTED);
    for (i=6;i<8;++i) {
        fdb_set(db_txn1, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // begin another transaction
    fdb_open(&dbfile_txn2, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile_txn2, &db_txn2, &kvs_config);
    fdb_begin_transaction(dbfile_txn2, FDB_ISOLATION_READ_COMMITTED);
    for (i=8;i<10;++i){
        fdb_set(db_txn2, doc[i]);
    }
    fdb_end_transaction(dbfile_txn2, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // close & reopen db
    fdb_close(dbfile);
    fdb_close(dbfile_txn1);
    fdb_close(dbfile_txn2);
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    // retrieve check
    for (i=0;i<10;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        if (i<6 || i>=8) {
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            TEST_CHK_NE(FDB_RESULT_SUCCESS, status);
        }
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    fdb_open(&dbfile_txn1, "dummy1", &fconfig);
    fdb_open(&dbfile_txn2, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile_txn1, &db_txn1, &kvs_config);
    fdb_kvs_open_default(dbfile_txn2, &db_txn2, &kvs_config);
    fdb_begin_transaction(dbfile_txn1, FDB_ISOLATION_READ_COMMITTED);

    fdb_set(db, doc[10]);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fdb_set(db, doc[11]);
    fdb_set(db_txn1, doc[12]);
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fdb_set(db_txn1, doc[13]);
    fdb_begin_transaction(dbfile_txn2, FDB_ISOLATION_READ_COMMITTED);
    fdb_set(db_txn2, doc[14]);
    fdb_end_transaction(dbfile_txn1, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fdb_set(db_txn2, doc[15]);
    fdb_set(db, doc[16]);
    fdb_end_transaction(dbfile_txn2, FDB_COMMIT_MANUAL_WAL_FLUSH);

    fdb_set(db, doc[17]);
    fdb_commit(dbfile, FDB_COMMIT_NORMAL);

    fdb_close(dbfile);
    fdb_close(dbfile_txn1);
    fdb_close(dbfile_txn2);
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    // retrieve check
    for (i=10;i<18;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    fdb_open(&dbfile_txn1, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile_txn1, &db_txn1, &kvs_config);
    fdb_begin_transaction(dbfile_txn1, FDB_ISOLATION_READ_COMMITTED);
    fdb_set(db_txn1, doc[20]);

    fdb_compact(dbfile, "dummy2");

    fdb_end_transaction(dbfile_txn1, FDB_COMMIT_MANUAL_WAL_FLUSH);
    fdb_close(dbfile);
    fdb_close(dbfile_txn1);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("last wal flush header test");
}

void long_key_test()
{
    TEST_INIT();

    int i, j, k, idx;
    int l=3, n=100, m=10;// l: # length groups, n: # prefixes, m: # postfixes
    int keylen_limit;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, l*n*m);
    fdb_doc* rdoc = nullptr;
    fdb_status status;
    fdb_file_info info;

    char *keybuf;
    char metabuf[256], bodybuf[256], temp[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;
    fconfig.durability_opt = FDB_DRB_ASYNC;

    keybuf = alca(char, FDB_MAX_KEYLEN);

    // open db
    fdb_open(&dbfile, "dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    // key structure:
    // <------------ <keylen_limit> bytes ------------->
    // <-- 8 bytes -->             <-- 8 bytes  -->< 1 >
    // [prefix number]____ ... ____[postfix number][ \0]
    // e.g.)
    // 00000001____ ... ____00000013[\0]

    // create docs
    for (k=0; k<l; ++k) {
        if (k == 0) {
            keylen_limit = 32768; // mid-length key
        } else if (k == 1) {
            keylen_limit = 8192; // short-length key
        } else {
            keylen_limit = FDB_MAX_KEYLEN; // max-length key
        }

        memset(keybuf, '_', keylen_limit-1);
        keybuf[keylen_limit-1] = 0;

        for (i=0;i<n;++i){
            // set prefix
            test_format_buf(temp, "{:08d}", i);
            memcpy(keybuf, temp, 8);
            for (j=0;j<m;++j){
                idx = k*n*m + i*m + j;
                // set postfix
                test_format_buf(temp, "{:08d}", j);
                memcpy(keybuf + (keylen_limit-1) - 8, temp, 8);
                test_format_buf(metabuf, "meta{}", idx);
                test_format_buf(bodybuf, "body{}", idx);
                fdb_doc_create(&doc[idx], (void*)keybuf, strlen(keybuf)+1,
                                          (void*)metabuf, strlen(metabuf)+1,
                                          (void*)bodybuf, strlen(bodybuf)+1);
            }
        }
    }

    // insert docs
    for (i=0;i<l*n*m;++i) {
        fdb_set(db, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // doc count check
    fdb_get_file_info(dbfile, &info);
    TEST_CHK(info.doc_count == (size_t)l*n*m);

    // retrieval check
    for (i=0;i<l*n*m;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CMP(rdoc->key, doc[i]->key, rdoc->keylen);
        TEST_CMP(rdoc->meta, doc[i]->meta, rdoc->metalen);
        TEST_CMP(rdoc->body, doc[i]->body, rdoc->bodylen);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    fdb_close(dbfile);

    // free all documents
    for (i=0;i<l*n*m;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    TEST_RESULT("long key test");
}

void open_multi_files_kvs_test()
{
    TEST_INIT();

    int i, j;
    int vb;
    int n = 10;
    int n_files = 8;
    int n_kvs = 128;
    char keybuf[256], bodybuf[256];
    char fname[256];

    fdb_file_handle **dbfiles = alca(fdb_file_handle*, n_files);
    fdb_kvs_handle **kvs = alca(fdb_kvs_handle*, n_files*n_kvs);
    fdb_kvs_handle **snap_kvs = alca(fdb_kvs_handle*, n_files*n_kvs);
    fdb_iterator *iterator;
    fdb_doc *rdoc;
    fdb_kvs_info kvs_info;
    fdb_status status;

    // remove previous dummy test files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.compaction_mode = FDB_COMPACTION_MANUAL;
    fconfig.durability_opt = FDB_DRB_ASYNC;

    // 1024 kvs via 128 per dbfile
    for(j=0;j<n_files;++j){
        test_format_buf(fname, "dummy{}", j);
        status = fdb_open(&dbfiles[j], fname, &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        for(i=0;i<n_kvs;++i){
            vb = j*n_kvs+i;
            test_format_buf(fname, "kvs{}", vb);
            status = fdb_kvs_open(dbfiles[j], &kvs[vb], fname, &kvs_config);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    // load across all kvs
    vb = n_files*n_kvs;
    for(i=0;i<vb;++i){
        for(j=0;j<n;++j){
            test_format_buf(keybuf, "key{:08d}", j);
            test_format_buf(bodybuf, "value{:08d}", j);
            status = fdb_set_kv(kvs[i], keybuf, strlen(keybuf)+1, bodybuf, strlen(bodybuf)+1);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    // commit
    for(j=0;j<n_files;++j){
        if((j%2)==0){
            status = fdb_commit(dbfiles[j], FDB_COMMIT_NORMAL);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        } else {
            status = fdb_commit(dbfiles[j], FDB_COMMIT_MANUAL_WAL_FLUSH);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    // snapshot 1 kvs per file
    for(i=0;i<vb;i+=n_kvs){
        fdb_get_kvs_info(kvs[i], &kvs_info);
        TEST_CHK(kvs_info.last_seqnum == (uint64_t)n);
        status = fdb_snapshot_open(kvs[i], &snap_kvs[i], kvs_info.last_seqnum);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // compact default
    for(j=0;j<n_files;++j){
        status = fdb_compact(dbfiles[j], nullptr);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // iterate over snapshots
    rdoc = nullptr;
    for(i=0;i<vb;i+=n_kvs){
        j=0;
        fdb_iterator_init(
                snap_kvs[i], &iterator, nullptr, 0, nullptr, 0, FDB_ITR_NONE);
        do {
            // verify keys
            status = fdb_iterator_get(iterator, &rdoc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
            test_format_buf(keybuf, "key{:08d}", j);
            TEST_CHK(!strcmp(keybuf, (char *)rdoc->key));
            j++;
        } while(fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
        fdb_iterator_close(iterator);
    }
    fdb_doc_free(rdoc);

    // delete all keys
    vb = n_files*n_kvs;
    for(i=0;i<vb;++i){
        for(j=0;j<n;++j){
            test_format_buf(keybuf, "key{:08d}", j);
            status = fdb_del_kv(kvs[i], keybuf, strlen(keybuf)+1);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }


    // custom compact
    for(j=0;j<n_files;++j){
        test_format_buf(fname, "dummy_compact{}", j);
        status = fdb_compact(dbfiles[j], fname);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // iterate again over actual kvs with no deletes
    rdoc = nullptr;
    for(i=0;i<vb;i+=n_kvs){
        status = fdb_iterator_init(
                kvs[i], &iterator, nullptr, 0, nullptr, 0, FDB_ITR_NO_DELETES);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        do {
            // verify keys
            status = fdb_iterator_get(iterator, &rdoc);
            TEST_CHK_NE(FDB_RESULT_SUCCESS, status);
        } while(fdb_iterator_next(iterator) != FDB_RESULT_ITERATOR_FAIL);
        fdb_iterator_close(iterator);
    }
    fdb_doc_free(rdoc);


    // cleanup
    for(j=0;j<n_files;++j){
        status = fdb_close(dbfiles[j]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    fdb_shutdown();

    TEST_RESULT("open multi files kvs test");
}

void get_byoffset_diff_kvs_test()
{
    TEST_INIT();
    uint64_t offset2;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db, *db2;
    fdb_doc *rdoc;
    fdb_status status;
    char keybuf[256], bodybuf[256];

    // remove previous dummy test files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, "db", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db2, "db2", &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    test_format_buf(keybuf, "key{}", 0);
    test_format_buf(bodybuf, "body{}", 0);
    fdb_doc_create(&rdoc,
                   keybuf,
                   strlen(keybuf),
                   nullptr,
                   0,
                   bodybuf,
                   strlen(bodybuf) + 1);

    // set kv
    status = fdb_set(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // set kv2
    test_format_ptr((char*)rdoc->body, "bOdy{}", 0);
    status = fdb_set(db2, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // save offsets
    status = fdb_get_metaonly(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_get_metaonly(db2, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    offset2=rdoc->offset;

    // attempt to get key by offset belonging to different kvs
    rdoc->offset = offset2;
    status = fdb_get_byoffset(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);

    fdb_close(dbfile);
    fdb_doc_free(rdoc);
    fdb_shutdown();
    TEST_RESULT("get byoffset diff kvs");
}

/**
 * Verify that encryption is rejected: opening a file with an encryption key
 * and changing the key with fdb_rekey() fail with FDB_RESULT_CRYPTO_ERROR,
 * while fdb_rekey() without encryption just compacts the file.
 */
void rekey_test()
{
    TEST_INIT();

    int i;
    int n = 10;
    size_t valuelen;
    void *value;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_status status;

    char keybuf[256], bodybuf[256], temp[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    // opening a file with an encryption key must fail
    fconfig.encryption_key.algorithm = FDB_ENCRYPTION_AES256;
    memset(fconfig.encryption_key.bytes, 0x42, sizeof(fconfig.encryption_key.bytes));
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_CRYPTO_ERROR, status);
    TEST_CHK(!path_exists("dummy1"));

    // open db without encryption
    fconfig.encryption_key.algorithm = FDB_ENCRYPTION_NONE;
    memset(fconfig.encryption_key.bytes,
           0,
           sizeof(fconfig.encryption_key.bytes));
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_STATUS(status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_STATUS(status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "api_wrapper_test");
    TEST_STATUS(status);

    // insert key-value pairs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        test_format_buf(bodybuf, "body{}", i);
        status = fdb_set_kv(db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
        TEST_STATUS(status);
    }

    // changing to an encryption key must fail
    fdb_encryption_key new_key;
    new_key.algorithm = FDB_ENCRYPTION_AES256;
    memset(new_key.bytes, 0xBD, sizeof(new_key.bytes));
    status = fdb_rekey(dbfile, new_key);
    TEST_CHK_EQ(FDB_RESULT_CRYPTO_ERROR, status);

    // "changing" to no encryption compacts the file
    new_key.algorithm = FDB_ENCRYPTION_NONE;
    memset(new_key.bytes, 0, sizeof(new_key.bytes));
    status = fdb_rekey(dbfile, new_key);
    TEST_STATUS(status);

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // reopen db
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_STATUS(status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_STATUS(status);
    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "api_wrapper_test");
    TEST_STATUS(status);

    // retrieve key-value pairs
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", i);
        status = fdb_get_kv(db, keybuf, strlen(keybuf), &value, &valuelen);

        // updated documents
        TEST_STATUS(status);
        test_format_buf(temp, "body{}", i);
        TEST_CMP(value, temp, valuelen);
        fdb_free_block(value);
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("encryption rekey test");
}

void functional_test_dummy_cb(int err_code, const char *err_msg, void *ctx_data)
{
    (void)err_code;
    (void)err_msg;
    (void)ctx_data;
    return;
}

void invalid_get_byoffset_test()
{
    TEST_INIT();

    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc *rdoc;
    fdb_status status;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    char keybuf[256], bodybuf[256];

    remove_files_with_prefix("dummy");

    // open dbfile
    fconfig = fdb_get_default_config();
    fconfig.purging_interval = 1;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    kvs_config = fdb_get_default_kvs_config();
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_set_log_callback(db, functional_test_dummy_cb, nullptr);

    test_format_buf(keybuf, "key");
    test_format_buf(bodybuf, "body");

    /* Scenario 1: Fetch offset from empty file */

    {
        // Create a doc
        fdb_doc_create(&rdoc,
                       keybuf,
                       strlen(keybuf),
                       nullptr,
                       0,
                       bodybuf,
                       strlen(bodybuf));
        status = fdb_set(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // close db file
        fdb_kvs_close(db);
        fdb_close(dbfile);

        // open new dbfile
        status = fdb_open(&dbfile, "./dummy1", &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        fdb_set_log_callback(db, functional_test_dummy_cb, nullptr);

        // attempt to get key by previous offset,
        // should fail as doc wasn't commited
        status = fdb_get_byoffset(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);

        fdb_doc_free(rdoc);
    }

    /* Scenario 2: Fetch invalid offset that points to a different data block
       from same file */

    {
        // Create a doc
        fdb_doc_create(&rdoc,
                       keybuf,
                       strlen(keybuf),
                       nullptr,
                       0,
                       bodybuf,
                       strlen(bodybuf));
        status = fdb_set(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // Write 10 additional documents
        fdb_doc **doc = alca(fdb_doc*, 10);
        int i;
        for (i = 0; i < 10; ++i) {
            test_format_buf(keybuf, "key{}", i + 1);
            test_format_buf(bodybuf, "val{}", i + 1);
            fdb_doc_create(&doc[i],
                           (void*)keybuf,
                           strlen(keybuf),
                           nullptr,
                           0,
                           (void*)bodybuf,
                           strlen(bodybuf));
            fdb_set(db, doc[i]);
        }
        uint64_t last_offset = doc[i-1]->offset;

        // Commit the doc so it goes into main index
        status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // Free all the additional documents
        for (i = 0; i < 10; ++i) {
            fdb_doc_free(doc[i]);
        }

        // Incorrectly set rdoc's offset to the last saved doc's offset
        rdoc->offset = last_offset;

        // attempt to get key by incorrect offset belonging to a different
        // data block
        status = fdb_get_byoffset(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, status);

        fdb_doc_free(rdoc);
    }

    /* Scenario 3: Fetch old offset from compacted file */

    {
        // Create doc
        fdb_doc_create(&rdoc,
                       keybuf,
                       strlen(keybuf),
                       nullptr,
                       0,
                       bodybuf,
                       strlen(bodybuf));
        status = fdb_set(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // Delete the doc
        status = fdb_del(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        fdb_doc_free(rdoc);
        test_format_buf(keybuf, "key0");
        test_format_buf(bodybuf, "body0");

        // Create doc again
        fdb_doc_create(&rdoc,
                       keybuf,
                       strlen(keybuf),
                       nullptr,
                       0,
                       bodybuf,
                       strlen(bodybuf));
        status = fdb_set(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // Commit the doc so it goes into main index
        status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        // Compact file
        fdb_compact(dbfile, "./dummy2");

        // close db file
        fdb_kvs_close(db);
        fdb_close(dbfile);

        // open new dbfile
        status = fdb_open(&dbfile, "./dummy2", &fconfig);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        status = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

        fdb_set_log_callback(db, functional_test_dummy_cb, nullptr);

        // attempt to get key by incorrect offset belonging to different file
        status = fdb_get_byoffset(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_READ_FAIL, status);
    }

    /* Scenario 4: Fetch invalid offset that points to an index block
       on same file */

    {
        uint8_t buf[4096];
        FILE* fp = fopen("./dummy2", "rb");
        TEST_CHK(fp != nullptr);
        int64_t offset = 0;
        while (fread(buf, 1, sizeof(buf), fp) == sizeof(buf)) {
            if (buf[4095] == BLK_MARKER_BNODE) {
                // This means this block was an index block
                // (last byte of the block is 0xff)
                break;
            }
            offset += sizeof(buf);
        }
        fclose(fp);

        // Set doc's offset to that of the index block
        rdoc->offset = offset;

        // attempt to get key by incorrect offset belonging to an index block
        // (offset points to start of an index block)
        status = fdb_get_byoffset(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_READ_FAIL, status);

        // Set doc's offset to a random spot within that index block
        rdoc->offset = offset + (rand() % 4096);

        // attempt to get key by incorrect offset belonging to an index block
        // (offset points to somewhere within the index block)
        status = fdb_get_byoffset(db, rdoc);
        TEST_CHK_EQ(FDB_RESULT_READ_FAIL, status);

        // Free the document
        fdb_doc_free(rdoc);
    }

    /* Scenario 5: Fetch invalid offset that points to a transaction commit marker
       on same file */
    {
        size_t i;

        // insert 100 docs using transaction
        fdb_begin_transaction(dbfile, FDB_ISOLATION_READ_COMMITTED);
        for (i=0;i<100;++i) {
            test_format_buf(keybuf, "k{:06d}", (int)i);
            test_format_buf(bodybuf, "v{:06d}", (int)i);
            fdb_set_kv(db, keybuf, 8, bodybuf, 8);
        }
        fdb_end_transaction(dbfile, FDB_COMMIT_NORMAL);

        // try to retrieve all possible offsets
        for (i=0;i<100000;++i) {
            test_format_buf(keybuf, "k{:06d}", (int)i);
            fdb_doc_create(&rdoc, nullptr, 0, nullptr, 0, nullptr, 0);
            rdoc->offset = i;
            fdb_get_byoffset(db, rdoc);
            fdb_doc_free(rdoc);
        }
    }

    // close db file
    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all resources
    fdb_shutdown();

    TEST_RESULT("invalid get by-offset test");
}

void dirty_index_consistency_test()
{
    TEST_INIT();
    int i, r;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db[2];
    fdb_iterator *fit;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_doc *doc, *rdoc;
    fdb_status s; (void)s;
    char keybuf[256], valuebuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    config = fdb_get_default_config();
    config.buffercache_size = 0;
    config.wal_threshold = 100;
    kvs_config = fdb_get_default_kvs_config();

    // create a file
    s = fdb_open(&dbfile, "dummy", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db[0], nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db[1], nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    memset(keybuf, 0x0, 256);
    memset(valuebuf, 0x0, 256);

    // insert docs & dirty WAL flushing
    for (i=0; i<1000; i++) {
        test_format_buf(keybuf, "k{:06d}", i);
        test_format_buf(valuebuf, "v{:06d}", i);
        fdb_doc_create(&doc, keybuf, 8, nullptr, 0, valuebuf, 9);
        s = fdb_set(db[1], doc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(doc);
    }

    // get docks
    for (i=0; i<1000; i++) {
        test_format_buf(keybuf, "k{:06d}", i);
        fdb_doc_create(&doc, keybuf, 8, nullptr, 0, valuebuf, 9);
        s = fdb_get(db[0], doc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(doc);
    }
    // now dirty blocks are cached in db[0]'s (default) bhandle

    // more dirty WAL flushing
    for (i=1000; i<3000; i++) {
        test_format_buf(keybuf, "k{:06d}", i);
        test_format_buf(valuebuf, "v{:06d}", i);
        fdb_doc_create(&doc, keybuf, 8, nullptr, 0, valuebuf, 9);
        s = fdb_set(db[1], doc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(doc);
    }

    // commit - WAL flushing is executed on the default handle
    s = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // count # docs
    s = fdb_iterator_init(db[1], &fit, nullptr, 0, nullptr, 0, FDB_ITR_NONE);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    r = 0;
    do {
        rdoc = nullptr;
        s = fdb_iterator_get(fit, &rdoc);
        if (s != FDB_RESULT_SUCCESS) break;
        r++;
        fdb_doc_free(rdoc);
    } while (fdb_iterator_next(fit) == FDB_RESULT_SUCCESS);
    fdb_iterator_close(fit);

    TEST_CHK(r == 3000);

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    fdb_shutdown();

    TEST_RESULT("dirty index consistency test");
}

void apis_with_invalid_handles_test() {
    TEST_INIT();
    fdb_file_handle* dbfile = nullptr;
    fdb_kvs_handle *db = nullptr, *db1 = nullptr;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_encryption_key new_key;
    new_key.algorithm = FDB_ENCRYPTION_NONE;
    memset(new_key.bytes, 0, sizeof(new_key.bytes));

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    config = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();

    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_open(&dbfile, "dummy", &config));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open(dbfile, &db, nullptr, &kvs_config));

    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_snapshot_open(db, nullptr, FDB_SNAPSHOT_INMEM));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_snapshot_open(nullptr, nullptr, FDB_SNAPSHOT_INMEM));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_rollback(&db1, 10));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_set_log_callback(nullptr, logCallbackFunc, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_get_byoffset(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_set(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_del(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_commit(nullptr, FDB_COMMIT_NORMAL));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_compact(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_compact_with_cow(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_compact_upto_with_cow(nullptr, nullptr, 0));
    // copy-on-write compaction is not supported
    TEST_CHK_EQ(FDB_RESULT_COMPACTION_FAIL,
                fdb_compact_with_cow(dbfile, "dummy_cow"));
    TEST_CHK_EQ(FDB_RESULT_COMPACTION_FAIL,
                fdb_compact_upto_with_cow(dbfile, "dummy_cow", 0));
    TEST_CHK(!path_exists("dummy_cow"));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_rekey(nullptr, new_key));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_iterator_seek(nullptr, "key", 3, 0));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_iterator_seek_to_min(nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_iterator_seek_to_max(nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_iterator_prev(nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_iterator_next(nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_iterator_get(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_iterator_get_metaonly(nullptr, nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_kvs_open(nullptr, nullptr, nullptr, &kvs_config));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_kvs_close(nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_begin_transaction(nullptr, FDB_ISOLATION_READ_COMMITTED));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE, fdb_abort_transaction(nullptr));
    TEST_CHK_EQ(FDB_RESULT_INVALID_HANDLE,
                fdb_end_transaction(nullptr, FDB_COMMIT_NORMAL));

    fdb_kvs_close(db);
    fdb_close(dbfile);

    fdb_shutdown();

    TEST_RESULT("apis with invalid handles test");
}

void kvs_deletion_without_commit()
{

    TEST_INIT();
    int n_dbs = 100, i;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db[100], *default_db;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_doc *doc;
    fdb_status s; (void)s;
    char keybuf[256], valuebuf[256];

    // remove previous dummy files
    remove_files_with_prefix("dummy");

    config = fdb_get_default_config();
    kvs_config = fdb_get_default_kvs_config();

    // create a file
    s = fdb_open(&dbfile, "dummy", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &default_db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    test_format_buf(keybuf, "k_default");
    test_format_buf(valuebuf, "v_default");
    s = fdb_doc_create(&doc,
                       keybuf,
                       strlen(keybuf) + 1,
                       nullptr,
                       0,
                       valuebuf,
                       strlen(valuebuf) + 1);
    s = fdb_set(default_db, doc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_doc_free(doc);

    for (i=0; i<n_dbs; ++i) {
        test_format_buf(keybuf, "partition{}\n", i);
        s = fdb_kvs_open(dbfile, &db[i], keybuf, &kvs_config);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        test_format_buf(keybuf, "k{:06d}", i);
        test_format_buf(valuebuf, "v{}", i);
        s = fdb_doc_create(&doc,
                           keybuf,
                           strlen(keybuf) + 1,
                           nullptr,
                           0,
                           valuebuf,
                           strlen(valuebuf) + 1);
        s = fdb_set(db[i], doc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        s = fdb_doc_free(doc);
    }

    s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_close(db[0]);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    test_format_buf(keybuf, "partition{}\n", 0);
    s = fdb_kvs_remove(dbfile, keybuf);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // close without commit
    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // reopen file
    s = fdb_open(&dbfile, "dummy", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    i = 0;
    test_format_buf(keybuf, "partition{}\n", i);
    s = fdb_kvs_open(dbfile, &db[i], keybuf, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    test_format_buf(keybuf, "k{:06d}", i);
    s = fdb_doc_create(
            &doc, keybuf, strlen(keybuf) + 1, nullptr, 0, nullptr, 0);
    s = fdb_get(db[i], doc);
    // should fail
    TEST_CHK_NE(FDB_RESULT_SUCCESS, s);
    fdb_doc_free(doc);

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_shutdown();

    TEST_RESULT("KVS deletion without commit test");
}

void corrupt_databuffer_test()
{
    TEST_INIT();

    int i, r;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc **doc2 = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy test files
    remove_files_with_prefix("dummy");

    // Get the ForestDB version
    const char *version = fdb_get_lib_version();
    TEST_CHK(version != nullptr && strlen(version) > 0);

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.compaction_threshold = 0;
    fconfig.purging_interval = 1;
    fconfig.num_keeping_headers = 3;

    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    // open db
    (void)r;
    fdb_open(&dbfile, "./dummy1",&fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_databuffer_test");
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);

    // insert documents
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

    // remove document #5
    fdb_doc_create(&rdoc,
                   doc[5]->key,
                   doc[5]->keylen,
                   doc[5]->meta,
                   doc[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // insert more documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", n + i);
        test_format_buf(metabuf, "meta{}", n + i);
        test_format_buf(bodybuf, "body{}", n + i);
        fdb_doc_create(&doc2[i], (void*)keybuf, strlen(keybuf),
                       (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc2[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // remove document #15
    fdb_doc_create(&rdoc,
                   doc2[5]->key,
                   doc2[5]->keylen,
                   doc2[5]->meta,
                   doc2[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // update document #0 and #1
    for (i=0;i<2;++i){
        test_format_buf(metabuf, "meta2{}", i);
        test_format_buf(bodybuf, "body2{}", i);
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    //commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // update document #10 and #11
    int x;
    for (i=0;i<2;++i){
        x = n+i;
        test_format_buf(metabuf, "meta2{}", x);
        test_format_buf(bodybuf, "body2{}", x);
        fdb_doc_update(&doc2[i], (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc2[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // retrieve documents
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc2[i]->key, doc2[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);
    // free all resources
    fdb_shutdown();

#if !defined(WIN32) && !defined(_WIN32)
    // corrupt data block 1
    FILE* fd = fopen("./dummy1", "r+");
    int64_t offset = 32*4096-1;
    char buf[1];

    memset(buf, 0xab, 1);
    if (pwrite(fileno(fd), &buf, 1, offset) != 1){
        fclose(fd);
        exit(1);
    }
    fclose(fd);
#endif

    // reopen
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_databuffer_test ");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve document for key10
    fdb_doc_create(
            &rdoc, doc2[0]->key, doc2[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RECOVERABLE_ERR, status);
    // free result document
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();
    fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_databuffer_test");
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);

    // retrieve document for key10
    fdb_doc_create(
            &rdoc, doc2[0]->key, doc2[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

#if !defined(WIN32) && !defined(_WIN32)
     // corrupt data block 2
    fd = fopen("./dummy1", "r+");
    offset = 27*4096-1;
    memset(buf, 0xab, 1);
    if (pwrite(fileno(fd), &buf, 1, offset) != 1){
        fclose(fd);
        exit(1);
    }
    fclose(fd);
#endif

    // reopen
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_databuffer_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve document for key0
    fdb_doc_create(&rdoc, doc[0]->key, doc[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RECOVERABLE_ERR, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    status = fdb_kvs_close(db);
    status = fdb_close(dbfile);
    status = fdb_shutdown();

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_databuffer_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retry retrieve document for key0
    status = fdb_doc_create(
            &rdoc, doc[0]->key, doc[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

#if !defined(WIN32) && !defined(_WIN32)
     // corrupt data block 3
    fd = fopen("./dummy1", "r+");
    offset = 22*4096-1;
    memset(buf, 0xab, 1);
    if (pwrite(fileno(fd), &buf, 1, offset) != 1){
        fclose(fd);
        exit(1);
    }
    fclose(fd);
#endif

    // reopen
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_databuffer_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve document for key15
    fdb_doc_create(
            &rdoc, doc2[5]->key, doc2[5]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RECOVERABLE_ERR, status);
    // free result document
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    status = fdb_kvs_close(db);
    status = fdb_close(dbfile);
    status = fdb_shutdown();

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_NONRECOVERABLE_ERR, status);

    // free all documents
    for (i = 0; i < n; ++i) {
        fdb_doc_free(doc[i]);
        fdb_doc_free(doc2[i]);
    }

    TEST_RESULT("corrupt_databuffer_test");
}

void corrupt_index_test()
{
    TEST_INIT();

    int i, r;
    int n = 10;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_doc **doc = alca(fdb_doc*, n);
    fdb_doc **doc2 = alca(fdb_doc*, n);
    fdb_doc* rdoc = nullptr;
    fdb_status status;

    char keybuf[256], metabuf[256], bodybuf[256];

    // remove previous dummy test files
    remove_files_with_prefix("dummy");

    // Get the ForestDB version
    const char *version = fdb_get_lib_version();
    TEST_CHK(version != nullptr && strlen(version) > 0);

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.wal_threshold = 1024;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.compaction_threshold = 0;
    fconfig.purging_interval = 1;
    fconfig.num_keeping_headers = 3;

    fconfig.flags = FDB_OPEN_FLAG_CREATE;

    // open db
    (void)r;
    fdb_open(&dbfile, "./dummy1",&fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_index_test");
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);

    // insert documents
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

    // remove document #5
    fdb_doc_create(&rdoc,
                   doc[5]->key,
                   doc[5]->keylen,
                   doc[5]->meta,
                   doc[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // insert more documents
    for (i=0;i<n;++i){
        test_format_buf(keybuf, "key{}", n + i);
        test_format_buf(metabuf, "meta{}", n + i);
        test_format_buf(bodybuf, "body{}", n + i);
        fdb_doc_create(&doc2[i], (void*)keybuf, strlen(keybuf),
                       (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        fdb_set(db, doc2[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // remove document #15
    fdb_doc_create(&rdoc,
                   doc2[5]->key,
                   doc2[5]->keylen,
                   doc2[5]->meta,
                   doc2[5]->metalen,
                   nullptr,
                   0);
    status = fdb_del(db, rdoc);
    TEST_CHK(status == FDB_RESULT_SUCCESS || status == FDB_RECOVERABLE_ERR);
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // update document #0 and #1
    for (i=0;i<2;++i){
        test_format_buf(metabuf, "meta2{}", i);
        test_format_buf(bodybuf, "body2{}", i);
        fdb_doc_update(&doc[i], (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc[i]);
    }

    //commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // update document #10 and #11
    int x;
    for (i=0;i<2;++i){
        x = n+i;
        test_format_buf(metabuf, "meta2{}", x);
        test_format_buf(bodybuf, "body2{}", x);
        fdb_doc_update(&doc2[i], (void *)metabuf, strlen(metabuf),
                       (void *)bodybuf, strlen(bodybuf));
        fdb_set(db, doc2[i]);
    }

    // commit
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // retrieve documents
    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    for (i=0;i<n;++i){
        // search by key
        fdb_doc_create(
                &rdoc, doc2[i]->key, doc2[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        fdb_doc_free(rdoc);
        rdoc = nullptr;
    }

    // close the db
    fdb_kvs_close(db);
    fdb_close(dbfile);
    // free all resources
    fdb_shutdown();

#if !defined(WIN32) && !defined(_WIN32)
    // corrupt index block 1
    FILE* fd = fopen("./dummy1", "r+");
    int64_t offset = 33*4096+8;
    char buf[4];

    memset(buf, 0xab, 1);
    if (pwrite(fileno(fd), &buf, 4, offset) != 4){
        fclose(fd);
        exit(1);
    }
    fclose(fd);
#endif

    // reopen
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RECOVERABLE_ERR, status);

    // close the db and reopen
    status = fdb_close(dbfile);
    status = fdb_shutdown();
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_index_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retrieve document for key10
    fdb_doc_create(
            &rdoc, doc2[0]->key, doc2[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // free result document
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

#if !defined(WIN32) && !defined(_WIN32)
     // corrupt index block 2
    fd = fopen("./dummy1", "r+");
    offset = 28*4096+8;
    memset(buf, 0xab, 1);
    if (pwrite(fileno(fd), &buf, 1, offset) != 1){
        fclose(fd);
        exit(1);
    }
    fclose(fd);
#endif

    // reopen
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RECOVERABLE_ERR, status);

    // close the db and reopen
    status = fdb_close(dbfile);
    status = fdb_shutdown();

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    status = fdb_set_log_callback(db, logCallbackFunc, (void *) "corrupt_index_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // retry retrieve document for key0
    status = fdb_doc_create(
            &rdoc, doc[0]->key, doc[0]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // free result document
    fdb_doc_free(rdoc);
    rdoc = nullptr;

    // close the db and reopen
    fdb_kvs_close(db);
    fdb_close(dbfile);
    fdb_shutdown();

#if !defined(WIN32) && !defined(_WIN32)
     // corrupt index block 3
    fd = fopen("./dummy1", "r+");
    offset = 23*4096+8;
    memset(buf, 0xab, 1);
    if (pwrite(fileno(fd), &buf, 1, offset) != 1){
        fclose(fd);
        exit(1);
    }
    fclose(fd);
#endif

    // reopen
    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_RECOVERABLE_ERR, status);

    // close the db and reopen
    status = fdb_close(dbfile);
    status = fdb_shutdown();

    status = fdb_open(&dbfile, "./dummy1", &fconfig);
    TEST_CHK_EQ(FDB_NONRECOVERABLE_ERR, status);

    // free all documents
    for (i = 0; i < n; ++i) {
        fdb_doc_free(doc[i]);
        fdb_doc_free(doc2[i]);
    }

    TEST_RESULT("corrupt index test");
}

int main(){
    enter_test_directory("fdb_functional_test");
    basic_test();
    init_test();
    init_with_default_config_test();
    set_get_max_keylen();
    config_test();
    delete_reopen_test();
    deleted_doc_get_api_test();
    deleted_doc_stat_test();
    complete_delete_test();
    set_get_meta_test();
    get_byoffset_diff_kvs_test();
#if !defined(WIN32) && !defined(_WIN32)
#ifndef _MSC_VER
    long_filename_test(); // temporarily disable until windows is fixed
#endif
#endif
    error_to_str_test();
    seq_tree_exception_test();
    wal_commit_test();
    incomplete_block_test();
    custom_compare_primitive_test();
    custom_compare_variable_test();
    custom_compare_commit_compact(false);
    custom_compare_commit_compact(true);
    custom_seqnum_test(true); // multi-kv
    custom_seqnum_test(false); // single kv mode
    db_close_and_remove();
    db_drop_test();
    db_destroy_test();
    db_destroy_before_init_test();
    db_destroy_test_full_path();
    doc_compression_test();
    read_doc_by_offset_test();
    api_wrapper_test();
    flush_before_commit_test();
    flush_before_commit_multi_writers_test();
    auto_commit_test();
    auto_commit_space_used_test();
    last_wal_flush_header_test();
    long_key_test();
    multi_thread_client_shutdown(nullptr);
    multi_thread_close_shutdown_test();
    multi_thread_kvs_client(nullptr);
    multi_thread_fhandle_share(nullptr);
    operational_stats_test(false);
    operational_stats_test(true);
    open_multi_files_kvs_test();
    rekey_test();
    invalid_get_byoffset_test();
    dirty_index_consistency_test();
    kvs_deletion_without_commit();
    purge_logically_deleted_doc_test();
    large_batch_write_no_commit_test();
    multi_thread_test(40*1024, 1024, 20, 1, 100, 2, 6);
    apis_with_invalid_handles_test();
#if !defined(WIN32) && !defined(_WIN32)
#ifndef _MSC_VER
    corrupt_databuffer_test();  // temporary till windows change is done.
    corrupt_index_test();
#endif
#endif

    return 0;
}
