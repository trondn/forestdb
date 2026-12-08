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

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <algorithm>
#include <string>
#include <vector>
#if !defined(WIN32) && !defined(_WIN32)
#include <unistd.h>
#include <errno.h>
#endif

#include "libforestdb/forestdb.h"
#include "test.h"
#include "filemgr_anomalous_ops.h"
#include "filemgr.h"
#include "internal_types.h"

void logCallbackFunc(int err_code,
                     const char *err_msg,
                     void *pCtxData) {
    fprintf(stderr, "%s - error code: %d, error message: %s\n",
            (char *) pCtxData, err_code, err_msg);
}

/**
 * Counts the calls to an operation, and makes all calls fail after the
 * first start_failing_after calls.
 */
struct fail_ctx_t {
    int num_fails = 0;
    int num_ops = 0;
    int start_failing_after = 0;

    /**
     * Count a call.
     *
     * @return true if the call should fail.
     */
    bool should_fail() {
        num_ops++;
        if (num_ops > start_failing_after) {
            num_fails++;
            return true;
        }
        return false;
    }

    /**
     * The error to fail the calls with. It has no specific fdb_status, so
     * ForestDB reports the generic status of the operation (e.g.
     * FDB_RESULT_WRITE_FAIL).
     */
    static std::unexpected<std::error_code> error() {
        return std::unexpected(
                std::make_error_code(std::errc::device_or_resource_busy));
    }
};

/** File operations where pwrite() fails after a number of calls. */
class PwriteFailureOps : public ForwardingFileOps {
public:
    std::expected<size_t, std::error_code> pwrite(int fd,
                                                  const void* buf,
                                                  size_t count,
                                                  cs_off_t offset) override {
        if (fail_ctx.should_fail()) {
            return fail_ctx_t::error();
        }
        return next.pwrite(fd, buf, count, offset);
    }

    fail_ctx_t fail_ctx;
};

void write_failure_test()
{
    TEST_INIT();

    int i, j, idx;
    int n=300, m=20; // n: # prefixes, m: # postfixes
    int keylen_limit;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n * m);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;
    int anomaly_hit = 0;

    char *keybuf;
    std::vector<char> keybuf_storage;
    char metabuf[256], bodybuf[256], temp[256];
    // Make pwrite() fail, all other operations work as normal
    PwriteFailureOps write_fail_ops;
    ScopedFileOps scoped_ops(write_fail_ops);
    fail_ctx_t& fail_ctx = write_fail_ops.fail_ctx;

    // remove previous anomaly_test files
    remove_files_with_prefix("anomaly_test");

    // The number indicates the count after which all writes begin to fail
    // This number is unique to this test suite and can cause a segmentation
    // fault if the underlying fixed issue resurfaces
    fail_ctx.start_failing_after = 10112;

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    keylen_limit = fconfig.blocksize - 256;
    keybuf_storage.resize(keylen_limit);
    keybuf = keybuf_storage.data();

    // open db
    fdb_open(&dbfile, "anomaly_test1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);

    // key structure:
    // <------------ <keylen_limit> bytes ------------->
    // <-- 8 bytes -->             <-- 8 bytes  -->< 1 >
    // [prefix number]____ ... ____[postfix number][ \0]
    // e.g.)
    // 00000001____ ... ____00000013[\0]

    // create docs
    for (i=0;i<keylen_limit-1;++i){
        keybuf[i] = '_';
    }
    keybuf[keylen_limit-1] = 0;

    for (i=0;i<n;++i){
        // set prefix
        test_format_buf(temp, "{:08d}", i);
        memcpy(keybuf, temp, 8);
        for (j=0;j<m;++j){
            idx = i*m + j;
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

    // insert docs
    for (i=0;i<n*m;++i) {
        fdb_set(db, doc[i]);
    }
    fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);

    // retrieval check
    for (i=0;i<n*m;++i){
        fdb_doc_create(
                &rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
        status = fdb_get(db, rdoc);
        if (status != FDB_RESULT_SUCCESS) {
            fdb_doc_free(rdoc);
            anomaly_hit = 1;
            break;
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        TEST_CHK(!memcmp(rdoc->key, doc[i]->key, rdoc->keylen));
        TEST_CHK(!memcmp(rdoc->meta, doc[i]->meta, rdoc->metalen));
        TEST_CHK(!memcmp(rdoc->body, doc[i]->body, rdoc->bodylen));
        fdb_doc_free(rdoc);
    }
    TEST_CHK(anomaly_hit);

    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n*m;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(temp,
                    "write failure test: {} failures out of {} writes",
                    fail_ctx.num_fails,
                    fail_ctx.num_ops);

    TEST_RESULT(temp);
}

/** File operations where pread() fails after a number of calls. */
class PreadFailureOps : public ForwardingFileOps {
public:
    std::expected<size_t, std::error_code> pread(int fd,
                                                 void* buf,
                                                 size_t count,
                                                 cs_off_t offset) override {
        if (fail_ctx.should_fail()) {
            return fail_ctx_t::error();
        }
        return next.pread(fd, buf, count, offset);
    }

    fail_ctx_t fail_ctx;
};

void read_failure_test()
{
    TEST_INIT();

    int i;
    int n=300;
    int keylen_limit;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_doc *rdoc;
    fdb_status status;

    char *keybuf;
    std::vector<char> keybuf_storage;
    char metabuf[256], bodybuf[256], temp[256];
    // Make pread() fail, all other operations work as normal
    PreadFailureOps read_fail_ops;
    ScopedFileOps scoped_ops(read_fail_ops);
    fail_ctx_t& fail_ctx = read_fail_ops.fail_ctx;

    // remove previous anomaly_test files
    remove_files_with_prefix("anomaly_test");

    fail_ctx.start_failing_after = 1000; // some large value

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    keylen_limit = fconfig.blocksize - 256;
    keybuf_storage.resize(keylen_limit);
    keybuf = keybuf_storage.data();

    // open db
    status = fdb_open(&dbfile, "./anomaly_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "read_failure_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // insert documents
    for (i=0;i<n;++i){
        test_format_ptr(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf),
            (void*)metabuf, strlen(metabuf), (void*)bodybuf, strlen(bodybuf));
        status = fdb_set(db, doc[i]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // commit
    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_kvs_close(db);
    fdb_close(dbfile);

    fail_ctx.start_failing_after = fail_ctx.num_ops; // immediately fail

    status = fdb_open(&dbfile, "./anomaly_test1", &fconfig);
    TEST_CHK(status == FDB_RESULT_READ_FAIL || status == FDB_RESULT_SB_READ_FAIL);

    fail_ctx.start_failing_after = fail_ctx.num_ops+1000; //normal operation

    status = fdb_open(&dbfile, "./anomaly_test1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_set_log_callback(db, logCallbackFunc,
                                  (void *) "read_failure_test");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fail_ctx.start_failing_after = fail_ctx.num_ops; // immediately fail
    i = 0;
    fdb_doc_create(&rdoc, doc[i]->key, doc[i]->keylen, nullptr, 0, nullptr, 0);
    status = fdb_get(db, rdoc);

    TEST_CHK_EQ(FDB_RESULT_READ_FAIL, status);
    // free result document
    fdb_doc_free(rdoc);

    fail_ctx.start_failing_after = fail_ctx.num_ops+1000; //normal operation
    // retrieve documents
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

    fdb_kvs_close(db);
    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(temp,
                    "read failure test: {} failures out of {} reads",
                    fail_ctx.num_fails,
                    fail_ctx.num_ops);

    TEST_RESULT(temp);
}

struct shared_data {
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_iterator *iterator;
    bool test_handle_busy;
};

void *bad_thread(void *voidargs) {
    shared_data* data = (shared_data*)voidargs;
    fdb_kvs_handle *db = data->db;
    fdb_iterator *itr = data->iterator;
    fdb_status s;
    fdb_doc doc;
    TEST_INIT();

    memset(&doc, 0, sizeof(fdb_doc));
    doc.key = &doc; // some non-null value
    doc.keylen = 2; // some non-zero value
    doc.body = &doc; // some non-null value
    doc.bodylen = 2; // some non-zero value

    if (!itr) {
        // since the parent thread is hung in the fdb_set callback
        // all the forestdb apis calls on the same handle must return failure
        s = fdb_set(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_del(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_get(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_get_metaonly(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_get_byseq(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_get_metaonly_byseq(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        doc.offset = 5000; // some random non-zero value
        s = fdb_get_byoffset(db, &doc);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
    } else {
        s = fdb_iterator_next(itr);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_iterator_prev(itr);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_iterator_seek_to_min(itr);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_iterator_seek_to_max(itr);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
        s = fdb_iterator_seek(itr, doc.key, doc.keylen, 0);
        TEST_CHK_EQ(FDB_RESULT_HANDLE_BUSY, s);
    }

    return nullptr;
}

/**
 * File operations which call the ForestDB API from pwrite(), which
 * simulates concurrent access from multiple threads.
 */
class PwriteHangOps : public ForwardingFileOps {
public:
    explicit PwriteHangOps(shared_data& data) : data(data) {
    }

    std::expected<size_t, std::error_code> pwrite(int fd,
                                                  const void* buf,
                                                  size_t count,
                                                  cs_off_t offset) override {
        if (data.test_handle_busy) {
            bad_thread(&data);
        }
        return next.pwrite(fd, buf, count, offset);
    }

private:
    shared_data& data;
};

void handle_busy_test()
{
    TEST_INIT();

    int n = 32;
    int i = 0;

    char keybuf[16], metabuf[16], bodybuf[16];
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    shared_data data;
    fdb_kvs_handle *db;
    fdb_iterator *itr;
    fdb_status status;

    // remove previous anomaly_test files
    remove_files_with_prefix("anomaly_test");

    memset(&data, 0, sizeof(shared_data));

    // Make pwrite() call the API, all other operations work as normal
    PwriteHangOps write_hang_ops(data);
    ScopedFileOps scoped_ops(write_hang_ops);

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.buffercache_size = 0;
    fconfig.seqtree_opt = FDB_SEQTREE_USE; // enable seqtree since get_byseq
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    // open db
    status = fdb_open(&data.dbfile, "anomaly_test5", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(data.dbfile, &data.db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    db = data.db;

    // insert documents
    for (i=0;i<n;++i){
        test_format_ptr(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf) + 1,
            (void*)metabuf, strlen(metabuf) + 1, (void*)bodybuf,
            strlen(bodybuf) + 1);
        status = fdb_set(db, doc[i]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }

    // commit
    status = fdb_commit(data.dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_iterator_init(db, &itr, nullptr, 0, nullptr, 0, FDB_ITR_NONE);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Set callback context to call bad_thread() and do a set invoking callback
    data.test_handle_busy = 1;
    status = fdb_set(db, doc[0]);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Test iterator callbacks by attemping a set call on the iterator handle..
    data.iterator = itr;
    // TODO: remove if concurrent access on iterator handle can never happen
    // status = fdb_set(itr->handle, doc[0]);
    // TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_iterator_close(itr);
    data.test_handle_busy = 0;
    fdb_close(data.dbfile);

    for (i = n - 1; i >=0; --i) {
        fdb_doc_free(doc[i]);
    }
    // free all resources
    fdb_shutdown();

    TEST_RESULT("Handle Busy Test");
}

void read_old_file()
{
    TEST_INIT();
    int n = 200, i;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_doc *doc;
    fdb_status s; (void)s;
    char keybuf[256], valuebuf[256];
    FileOps& ops = get_platform_file_ops();

    // remove previous dummy files
    remove_files_with_prefix("anomaly_test");

    config = fdb_get_default_config();
    config.buffercache_size = 0;
    kvs_config = fdb_get_default_kvs_config();

    // create a file
    s = fdb_open(&dbfile, "anomaly_test1", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    for (i=0; i<n; ++i) {
        test_format_buf(keybuf, "k{:06d}", i);
        test_format_buf(valuebuf, "v{:06d}", i);
        fdb_doc_create(&doc, keybuf, 8, nullptr, 0, valuebuf, 8);
        s = fdb_set(db, doc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_doc_free(doc);
    }

    s = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // hack the last 9 bytes (magic number + block marker) in the file
    const int fd = ops.open("anomaly_test1", O_RDWR, 0644).value();
    const uint64_t offset = ops.file_size("anomaly_test1").value();
    uint8_t magic[10] = {0xde, 0xad, 0xca, 0xfe, 0xbe, 0xef, 0xbe, 0xef, 0xee};
    TEST_CHK(ops.pwrite(fd, magic, 9, offset - 9).value() == 9);
    TEST_CHK(ops.close(fd));

    // reopen
    s = fdb_open(&dbfile, "anomaly_test1", &config);
    // successfully read
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    fdb_shutdown();

    TEST_RESULT("read an old file test");
}

void corrupted_header_correct_superblock_test()
{
    TEST_INIT();
    int n = 200, n_commits = 4, i, j;
    fdb_file_handle *dbfile;
    fdb_kvs_handle *db;
    fdb_config config;
    fdb_kvs_config kvs_config;
    fdb_doc *doc;
    fdb_status s; (void)s;
    char keybuf[256], valuebuf[256];
    FileOps& ops = get_platform_file_ops();

    // remove previous dummy files
    remove_files_with_prefix("anomaly_test");

    config = fdb_get_default_config();
    config.buffercache_size = 0;
    kvs_config = fdb_get_default_kvs_config();

    // create a file
    s = fdb_open(&dbfile, "anomaly_test1", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    for (j=0; j<n_commits; ++j) {
        for (i=0; i<n; ++i) {
            test_format_buf(keybuf, "k{:06d}", i);
            test_format_buf(valuebuf, "v{}_{:04d}", j, i);
            fdb_doc_create(&doc, keybuf, 8, nullptr, 0, valuebuf, 8);
            s = fdb_set(db, doc);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
            fdb_doc_free(doc);
        }
        s = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // copy the data in the file except for the last (header) block
    const int fd = ops.open("anomaly_test1", O_RDWR, 0644).value();
    const int fd_dst =
            ops.open("anomaly_test2", O_CREAT | O_RDWR, 0644).value();
    const uint64_t offset = ops.file_size("anomaly_test1").value();
    uint8_t *filedata = (uint8_t*)malloc(offset);
    TEST_CHK(ops.pread(fd, filedata, offset, 0).value() == offset);
    TEST_CHK(ops.pwrite(fd_dst, filedata, offset - 4096, 0).value() ==
             offset - 4096);
    TEST_CHK(ops.close(fd));
    TEST_CHK(ops.close(fd_dst));
    free(filedata);

    // open the corrupted file
    s = fdb_open(&dbfile, "anomaly_test2", &config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_kvs_open(dbfile, &db, nullptr, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    // data at the 3rd commit should be read
    j = 2;
    for (i=0; i<n; ++i) {
        test_format_buf(keybuf, "k{:06d}", i);
        test_format_buf(valuebuf, "v{}_{:04d}", j, i);
        fdb_doc_create(&doc, keybuf, 8, nullptr, 0, nullptr, 0);
        s = fdb_get(db, doc);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        TEST_CMP(doc->body, valuebuf, doc->bodylen);
        fdb_doc_free(doc);
    }

    s = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    fdb_shutdown();

    TEST_RESULT("corrupted DB header from correct superblock test");
}

/**
 * A superblock whose bitmap size field is garbage (but whose block marker
 * and version are intact) must be rejected, and the file opened from the
 * previous superblock, instead of the bitmap size being trusted before the
 * superblock's CRC has been checked.
 */
void corrupted_superblock_bitmap_size_test() {
    TEST_INIT();
    constexpr int num_docs = 100;
    constexpr int num_superblocks = 4;
    constexpr uint64_t blocksize = 4096;
    // magic, revnum, bmp revnum, cur_alloc_bid, last hdr bid, last hdr
    // revnum, min live hdr revnum, min live hdr bid, # initial free blocks
    // and # free blocks precede the bitmap size
    constexpr uint64_t bmp_size_offset = 10 * sizeof(uint64_t);
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    fdb_doc* doc;
    char keybuf[256], valuebuf[256];
    FileOps& ops = get_platform_file_ops();

    remove_files_with_prefix("anomaly_test");

    fdb_config config = fdb_get_default_config();
    config.buffercache_size = 0;
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();

    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "anomaly_test_sb", &config));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open(dbfile, &db, nullptr, &kvs_config));
    for (int commit = 0; commit < 3; ++commit) {
        for (int index = 0; index < num_docs; ++index) {
            test_format_buf(keybuf, "k{:06d}", index);
            test_format_buf(valuebuf, "v{}_{:04d}", commit, index);
            fdb_doc_create(&doc, keybuf, 8, nullptr, 0, valuebuf, 8);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_set(db, doc));
            fdb_doc_free(doc);
        }
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_commit(dbfile, FDB_COMMIT_NORMAL));
    }
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(dbfile));

    // find the latest superblock (the one with the highest revnum) and
    // overwrite its bitmap size with garbage
    const int fd = ops.open("anomaly_test_sb", O_RDWR, 0644).value();
    uint64_t latest_revnum = 0;
    int latest_sb = 0;
    for (int sb_no = 0; sb_no < num_superblocks; ++sb_no) {
        uint64_t revnum;
        TEST_CHK(ops.pread(fd,
                           &revnum,
                           sizeof(revnum),
                           sb_no * blocksize + sizeof(uint64_t))
                         .value() == sizeof(revnum));
        revnum = _endian_decode(revnum);
        if (revnum > latest_revnum) {
            latest_revnum = revnum;
            latest_sb = sb_no;
        }
    }
    // big enough that the bitmap doc offsets can't fit in the block
    const uint64_t garbage = _endian_encode(uint64_t{1} << 62);
    TEST_CHK(ops.pwrite(fd,
                        &garbage,
                        sizeof(garbage),
                        latest_sb * blocksize + bmp_size_offset)
                     .value() == sizeof(garbage));
    TEST_CHK(ops.close(fd));

    // the file is opened from the previous superblock, so the data of the
    // previous commit is read
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_open(&dbfile, "anomaly_test_sb", &config));
    TEST_CHK_EQ(FDB_RESULT_SUCCESS,
                fdb_kvs_open(dbfile, &db, nullptr, &kvs_config));
    for (int index = 0; index < num_docs; ++index) {
        test_format_buf(keybuf, "k{:06d}", index);
        test_format_buf(valuebuf, "v{}_{:04d}", 1, index);
        fdb_doc_create(&doc, keybuf, 8, nullptr, 0, nullptr, 0);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_get(db, doc));
        TEST_CMP(doc->body, valuebuf, doc->bodylen);
        fdb_doc_free(doc);
    }
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, fdb_close(dbfile));
    fdb_shutdown();
    remove_files_with_prefix("anomaly_test");

    TEST_RESULT("corrupted superblock bitmap size test");
}

/** File operations where fsync() fails after a number of calls. */
class FsyncFailureOps : public ForwardingFileOps {
public:
    std::expected<void, std::error_code> fsync(int fd) override {
        if (fail_ctx.should_fail()) {
            return fail_ctx_t::error();
        }
        return next.fsync(fd);
    }

    fail_ctx_t fail_ctx;
};

void compaction_failure_hangs_rollback_test()
{
    TEST_INIT();

    int i;
    int n=300; // n: # prefixes, m: # postfixes
    fdb_file_handle *dbfile, *dbfile_comp;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_status status;

    char keybuf[32], metabuf[32], bodybuf[128];
    // Make fsync() fail, all other operations work as normal
    FsyncFailureOps commit_fail_ops;
    ScopedFileOps scoped_ops(commit_fail_ops);
    fail_ctx_t& fail_ctx = commit_fail_ops.fail_ctx;

    // remove previous anomaly_test files
    remove_files_with_prefix("anomaly_test");

    // The number indicates the count after which all commits begin to fail
    // This number is unique to this test suite and can cause a hang
    // if the underlying fixed issue resurfaces
    fail_ctx.start_failing_after = 3;

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;

    // open db
    fdb_open(&dbfile, "anomaly_test2", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    for (i=0;i<n;++i){
        test_format_ptr(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf)+1,
                       (void*)metabuf, strlen(metabuf)+1,
                       (void*)bodybuf, strlen(bodybuf)+1);
        status = fdb_set(db, doc[i]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (i == n / 2) {
            status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_open(&dbfile_comp, "anomaly_test2", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Due to anomalous ops this compaction should fail after new file
    // is created and a final commit is attempted..
    status = fdb_compact(dbfile_comp, "anomaly_test3");
    TEST_CHK_EQ(FDB_RESULT_FSYNC_FAIL, status);
    fail_ctx.start_failing_after = 99999; // reset this so rollback can proceed

    status = fdb_close(dbfile_comp);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // The above compaction failure should not result in rollback hanging..
    // MB-21953: Rollback hangs infinitely in decaying_usleep due to compaction
    // failure above which does not reset the file status to NORMAL
    status = fdb_rollback(&db, n/2 + 1);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    fdb_close(dbfile);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    fdb_shutdown();

    test_format_buf(bodybuf,
                    "compaction failure hangs rollback test :{} failures out "
                    "of {} commits",
                    fail_ctx.num_fails,
                    fail_ctx.num_ops);

    TEST_RESULT(bodybuf);
}

void compaction_failure_recompact_remove_test()
{
    TEST_INIT();

    int i;
    int n=300; // n: # prefixes, m: # postfixes
    fdb_file_handle *dbfile, *dbfile_comp;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_status status;

    char keybuf[32], metabuf[32], bodybuf[128];
    // Make fsync() fail, all other operations work as normal
    FsyncFailureOps commit_fail_ops;
    ScopedFileOps scoped_ops(commit_fail_ops);
    fail_ctx_t& fail_ctx = commit_fail_ops.fail_ctx;

    // remove previous anomaly_test files
    remove_files_with_prefix("anomaly_test");

    // The number indicates the count after which all commits begin to fail
    // This number is unique to this test suite and can cause a hang
    // if the underlying fixed issue resurfaces
    fail_ctx.start_failing_after = 3;

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;

    // open db
    fdb_open(&dbfile, "anomaly_test_compact_rm_1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    for (i=0;i<n;++i){
        test_format_ptr(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf)+1,
                       (void*)metabuf, strlen(metabuf)+1,
                       (void*)bodybuf, strlen(bodybuf)+1);
        status = fdb_set(db, doc[i]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (i == n / 2) {
            status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_open(&dbfile_comp, "anomaly_test_compact_rm_1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Due to anomalous ops this compaction should fail after new file
    // is created and a final commit is attempted..
    status = fdb_compact(dbfile_comp, "anomaly_test_compact_rm_2");
    TEST_CHK_EQ(FDB_RESULT_FSYNC_FAIL, status);
    fail_ctx.start_failing_after = 99999; // reset this so rollback can proceed
    status = fdb_commit(dbfile_comp, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile_comp);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // remove the failed compacted file
    remove_path("anomaly_test_compact_rm_2");

    // shutdown
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fconfig.flags = 0;
    fconfig.purging_interval = 0;
    //reopen and recompact the original file
    status = fdb_open(&dbfile_comp, "anomaly_test_compact_rm_1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_compact(dbfile_comp, "anomaly_test_compact_rm_2");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile_comp);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    // free all resources
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    test_format_buf(bodybuf,
                    "failed compaction recompaction failure test :{} failures "
                    "out of {} commits",
                    fail_ctx.num_fails,
                    fail_ctx.num_ops);

    TEST_RESULT(bodybuf);
}

void compaction_failure_recompact_test()
{
    TEST_INIT();

    int i;
    int n=300; // n: # prefixes, m: # postfixes
    fdb_file_handle *dbfile, *dbfile_comp;
    fdb_kvs_handle *db;
    std::vector<fdb_doc*> doc_storage(n);
    fdb_doc** doc = doc_storage.data();
    fdb_status status;

    char keybuf[32], metabuf[32], bodybuf[128];
    // Make fsync() fail, all other operations work as normal
    FsyncFailureOps commit_fail_ops;
    ScopedFileOps scoped_ops(commit_fail_ops);
    fail_ctx_t& fail_ctx = commit_fail_ops.fail_ctx;

    // remove previous anomaly_test files
    remove_files_with_prefix("anomaly_test");

    // The number indicates the count after which all commits begin to fail
    // This number is unique to this test suite and can cause a hang
    // if the underlying fixed issue resurfaces
    fail_ctx.start_failing_after = 3;

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;

    // open db
    fdb_open(&dbfile, "anomaly_test_compact_1", &fconfig);
    fdb_kvs_open_default(dbfile, &db, &kvs_config);
    for (i=0;i<n;++i){
        test_format_ptr(keybuf, "key{}", i);
        test_format_buf(metabuf, "meta{}", i);
        test_format_buf(bodybuf, "body{}", i);
        fdb_doc_create(&doc[i], (void*)keybuf, strlen(keybuf)+1,
                       (void*)metabuf, strlen(metabuf)+1,
                       (void*)bodybuf, strlen(bodybuf)+1);
        status = fdb_set(db, doc[i]);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        if (i == n / 2) {
            status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
            TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
        }
    }

    status = fdb_commit(dbfile, FDB_COMMIT_NORMAL);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_open(&dbfile_comp, "anomaly_test_compact_1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // Due to anomalous ops this compaction should fail after new file
    // is created and a final commit is attempted..
    status = fdb_compact(dbfile_comp, "anomaly_test_compact_2");
    TEST_CHK_EQ(FDB_RESULT_FSYNC_FAIL, status);
    fail_ctx.start_failing_after = 99999; // reset this so rollback can proceed

    status = fdb_close(dbfile_comp);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // shutdown
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fconfig.flags = 0;
    fconfig.purging_interval = 0;
    //reopen the orignal file, triggering a recovery of the comapcted file
    status = fdb_open(&dbfile_comp, "anomaly_test_compact_1", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    // try to compact the orignal file giving the same new name as before,
    // it should fail with invalid arguments
    // as the compacted file is already recovered to that new file name.
    status = fdb_compact(dbfile_comp, "anomaly_test_compact_2");
    TEST_CHK_EQ(FDB_RESULT_INVALID_ARGS, status);
    // try to compact again with a new name, this should succeed.
    status = fdb_compact(dbfile_comp, "anomaly_test_compact_3");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // free all documents
    for (i=0;i<n;++i){
        fdb_doc_free(doc[i]);
    }

    status = fdb_close(dbfile_comp);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // free all resources
    status = fdb_shutdown();
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    test_format_buf(bodybuf,
                    "failed compaction recompaction failure test :{} failures "
                    "out of {} commits",
                    fail_ctx.num_fails,
                    fail_ctx.num_ops);

    TEST_RESULT(bodybuf);
}

/**
 * File operations which corrupt one byte of a given pattern in the data read
 * from the file at or after a given offset, leaving the file itself intact.
 */
class CorruptReadOps : public ForwardingFileOps {
public:
    std::expected<size_t, std::error_code> pread(int fd,
                                                 void* buf,
                                                 size_t count,
                                                 cs_off_t offset) override {
        auto result = next.pread(fd, buf, count, offset);
        if (result && active && offset >= min_offset) {
            auto* begin = static_cast<char*>(buf);
            auto* end = begin + *result;
            auto* found =
                    std::search(begin, end, pattern.begin(), pattern.end());
            if (found != end) {
                *found ^= 0x1;
                ++num_corruptions;
            }
        }
        return result;
    }

    /** Only corrupt data read while this is set. */
    bool active = false;
    /** Only corrupt data read at or after this file offset. */
    cs_off_t min_offset = 0;
    /** The bytes to corrupt the first byte of. */
    std::string pattern;
    /** Number of reads which got corrupted. */
    int num_corruptions = 0;
};

/**
 * Verify that fdb_compact_upto() reports the actual error if a document
 * written after the marker can't be read while moving the delta.
 *
 * The document read error used to be returned as the document's file offset
 * instead of the error code, which isn't a valid fdb_status (and would have
 * been FDB_RESULT_SUCCESS for a document at offset 0).
 */
void compact_upto_delta_read_failure_test() {
    TEST_INIT();

    constexpr int num_docs = 10;
    fdb_file_handle* dbfile;
    fdb_kvs_handle* db;
    fdb_file_info file_info;
    fdb_snapshot_info_t* markers;
    uint64_t num_markers;
    fdb_status status;
    char keybuf[32];
    char bodybuf[32];

    CorruptReadOps corrupt_ops;
    ScopedFileOps scoped_ops(corrupt_ops);

    remove_files_with_prefix("anomaly_test");

    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    // Make every read go to the file (through pread()) instead of the cache
    fconfig.buffercache_size = 0;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.compaction_threshold = 0;

    status = fdb_open(&dbfile, "./anomaly_test_upto", &fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_kvs_open_default(dbfile, &db, &kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    // The documents up to the marker
    for (int idx = 0; idx < num_docs; ++idx) {
        test_format_buf(keybuf, "base{:04d}", idx);
        test_format_buf(bodybuf, "body{:04d}", idx);
        status = fdb_set_kv(
                db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    const auto marker_seqnum = static_cast<fdb_seqnum_t>(num_docs);

    // Everything written from here on is the delta after the marker
    status = fdb_get_file_info(dbfile, &file_info);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    corrupt_ops.min_offset = static_cast<cs_off_t>(file_info.file_size);

    for (int idx = 0; idx < num_docs; ++idx) {
        test_format_buf(keybuf, "delta{:04d}", idx);
        test_format_buf(bodybuf, "body{:04d}", idx);
        status = fdb_set_kv(
                db, keybuf, strlen(keybuf), bodybuf, strlen(bodybuf));
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    }
    status = fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);

    status = fdb_get_all_snap_markers(dbfile, &markers, &num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_snapshot_marker_t marker = BLK_NOT_FOUND;
    for (uint64_t idx = 0; idx < num_markers; ++idx) {
        if (markers[idx].num_kvs_markers > 0 &&
            markers[idx].kvs_markers[0].seqnum == marker_seqnum) {
            marker = markers[idx].marker;
        }
    }
    status = fdb_free_snap_markers(markers, num_markers);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    TEST_CHK(marker != BLK_NOT_FOUND);

    // Corrupt the second delta document, so that its read fails when it
    // isn't the first document read from its block (where read errors are
    // tolerated)
    corrupt_ops.pattern = "delta0001";
    corrupt_ops.active = true;
    status = fdb_compact_upto(dbfile, "./anomaly_test_upto_new", marker);
    corrupt_ops.active = false;

    TEST_CHK(corrupt_ops.num_corruptions > 0);
    TEST_CHK_EQ(FDB_RESULT_CHECKSUM_ERROR, status);

    status = fdb_kvs_close(db);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    status = fdb_close(dbfile);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, status);
    fdb_shutdown();

    TEST_RESULT("compact upto delta read failure test");
}

int main(){
    enter_test_directory("fdb_anomaly_test");

    write_failure_test();
    read_failure_test();
    handle_busy_test();
    read_old_file();
    corrupted_header_correct_superblock_test();
    corrupted_superblock_bitmap_size_test();
    compaction_failure_hangs_rollback_test();
    compaction_failure_recompact_test();
    compaction_failure_recompact_remove_test();
    compact_upto_delta_read_failure_test();
    return 0;
}
