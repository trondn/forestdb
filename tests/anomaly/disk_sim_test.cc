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
#include <thread>
#include <vector>

#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <mutex>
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

#define TEST_FILENAME "disksim_testfile"
#define PWRITE_SLEEP_MASK 0x01
#define PWRITE_MAX_SLEEP  10

#define PREAD_SLEEP_MASK  0x02
#define PREAD_MAX_SLEEP   10

#define CLOSE_SLEEP_MASK  0x03
#define CLOSE_MAX_SLEEP   10

#define FSYNC_SLEEP_MASK  0x04
#define FSYNC_MAX_SLEEP   100

int MAX_NUM_SNAPSHOTS;
int NUM_DOCS;
int COMMIT_FREQ;
int SNAPSHOT_FREQ;
int NUM_ITERATORS;
int NUM_WRITERS;
int NUM_WRITER_ITERATIONS;
int ITERATOR_BATCH_SIZE;

typedef struct snapshot_t {
    fdb_kvs_handle *snap;
    int8_t *_key_map;
} snapshot_t;

typedef struct storage_t {
    fdb_file_handle *fhandle;
    fdb_config fconfig;
    fdb_kvs_config kvs_config;
    fdb_kvs_handle *main;
    fdb_kvs_handle *back;
    fdb_kvs_handle *def;
    int8_t *keymap;
    int8_t fflag;
    snapshot_t *snaps;
    int latest_snap_idx;
    bool shutdown;
    // protects the fields above
    std::mutex mutex;
} storage_t;

/**
 * File operations which simulate a slow disk by sleeping a random time in
 * pwrite(), pread(), close() and fsync(), as selected by storage_t::fflag.
 */
class DiskSimFileOps : public ForwardingFileOps {
public:
    explicit DiskSimFileOps(storage_t& db) : db(db) {
    }

    std::expected<size_t, std::error_code> pwrite(int fd,
                                                  const void* buf,
                                                  size_t count,
                                                  cs_off_t offset) override {
        if (db.fflag & PWRITE_SLEEP_MASK) {
            std::this_thread::sleep_for(
                    std::chrono::microseconds(rand() % PWRITE_MAX_SLEEP));
        }
        return next.pwrite(fd, buf, count, offset);
    }

    std::expected<size_t, std::error_code> pread(int fd,
                                                 void* buf,
                                                 size_t count,
                                                 cs_off_t offset) override {
        if (db.fflag & PREAD_SLEEP_MASK) {
            std::this_thread::sleep_for(
                    std::chrono::microseconds(rand() % PREAD_MAX_SLEEP));
        }
        return next.pread(fd, buf, count, offset);
    }

    std::expected<void, std::error_code> close(int fd) override {
        if (db.fflag & CLOSE_SLEEP_MASK) {
            std::this_thread::sleep_for(
                    std::chrono::microseconds(rand() % CLOSE_MAX_SLEEP));
        }
        return next.close(fd);
    }

    std::expected<void, std::error_code> fsync(int fd) override {
        if (db.fflag & FSYNC_SLEEP_MASK) {
            std::this_thread::sleep_for(
                    std::chrono::microseconds(rand() % FSYNC_MAX_SLEEP));
        }
        return next.fsync(fd);
    }

private:
    storage_t& db;
};

inline void make_key(char* buf, int i, int8_t key_ver) {
    test_format_ptr(buf, "{:08d} {}", i, key_ver);
}

fdb_status indexer_set(storage_t *st, int docid, int mutno, bool isdel)
{
    TEST_INIT();
    char mainkey[16], backkey[16];
    fdb_status s;
    int8_t key_ver;
    fdb_doc *rdoc;
    test_format_buf(backkey, "{:08d}", docid);
    fdb_doc_create(
            &rdoc, (void*)backkey, strlen(backkey) + 1, nullptr, 0, nullptr, 0);
    s = fdb_get(st->back, rdoc);
    key_ver = st->keymap[docid];
    bool was_deleted = key_ver < 0 ? true : false;

    if (s == FDB_RESULT_SUCCESS) { // key was already inserted
        TEST_CHK(!was_deleted); // must be positive for non-deleted keys
        make_key(mainkey, docid, key_ver);
        TEST_CMP(rdoc->body, mainkey, rdoc->bodylen);
        // Use body from back index to delete key from main index
        s = fdb_del_kv(st->main, rdoc->body, rdoc->bodylen);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    } else { // key does not exist or deleted
        TEST_CHK_EQ(FDB_RESULT_KEY_NOT_FOUND, s);
        TEST_CHK(key_ver <=0 ); // negative for deleted keys, 0 if new key
    }

    if (was_deleted) {
        key_ver = -key_ver; // flip the sign
    }
    if (key_ver == CHAR_MAX) {
        key_ver = 1;
    } else {
        key_ver++;
    }

    if (isdel) { // delete indexed key from database
        s = fdb_del_kv(st->back, (void*)backkey, strlen(backkey)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        key_ver = -key_ver;
    } else { // update existing key in database, back index first, then main
        make_key(mainkey, docid, key_ver);
        s = fdb_set_kv(st->back, (void*)backkey, strlen(backkey)+1,
                mainkey, strlen(mainkey)+1);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        s = fdb_set_kv(
                st->main, (void*)mainkey, strlen(mainkey) + 1, nullptr, 0);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    if (mutno && (mutno % COMMIT_FREQ) == 0) {
        s = fdb_commit(st->fhandle, FDB_COMMIT_NORMAL);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    if (mutno && (mutno % SNAPSHOT_FREQ) == 0) {
        // Take a snapshot of main kv store as well as the key_map for reference
        std::scoped_lock guard(st->mutex);
        st->latest_snap_idx = (st->latest_snap_idx + 1) % MAX_NUM_SNAPSHOTS;
        st->keymap[docid] = key_ver;
        if (st->snaps[st->latest_snap_idx].snap) {
            fdb_kvs_close(st->snaps[st->latest_snap_idx].snap);
        }

        s = fdb_snapshot_open(st->main, &st->snaps[st->latest_snap_idx].snap,
                              FDB_SNAPSHOT_INMEM);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        memcpy(st->snaps[st->latest_snap_idx]._key_map, st->keymap, NUM_DOCS);
    } else { // just update the reference map
        std::scoped_lock guard(st->mutex);
        st->keymap[docid] = key_ver;
    }

    fdb_doc_free(rdoc);

    return FDB_RESULT_SUCCESS;
}

static void *_writer_thread(void *voidargs)
{
    TEST_INIT();
    storage_t *db = (storage_t *)voidargs;
    fdb_status s;

    // open the file and the 3 kv stores - main, back and default
    s = fdb_kvs_open_default(db->fhandle, &db->def, &db->kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_kvs_open(db->fhandle, &db->main, "main", &db->kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_kvs_open(db->fhandle, &db->back, "back", &db->kvs_config);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    s = fdb_set_log_callback(db->main, logCallbackFunc,
                                  (void *) "indexer_patter_main");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_set_log_callback(db->back, logCallbackFunc,
                                  (void *) "indexer_patter_back");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    s = fdb_set_log_callback(db->def, logCallbackFunc,
                                  (void *) "indexer_patter_default");
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    for (int i = 0; i < NUM_DOCS; ++i) {
        indexer_set(db, i, i, false);
    }
    printf("--------LOADING COMPLETE------\n");
    for (int j = 0; j < NUM_WRITER_ITERATIONS * NUM_DOCS; ++j) {
        int i = rand() % NUM_DOCS;
        if (rand() % 100 > 80) {
            indexer_set(db, i, j, true); // delete key
        } else {
            indexer_set(db, i, j, false); // update key
        }
    }

    return nullptr;
}

static void *_iterator_thread(void *voidargs)
{
    TEST_INIT();
    fdb_file_handle *fhandle;
    fdb_kvs_handle *snapdb;
    fdb_iterator *it;
    int start_key;
    char buf[32];
    int num_keys;
    int end_key;
    fdb_doc* rdoc = nullptr;
    int j = 0;
    int total_docs_scanned = 0;
    int snap_idx;
    fdb_status s;

    storage_t *st = (storage_t *)voidargs;
    std::vector<int8_t> key_snap_storage(NUM_DOCS);
    int8_t* key_snap = key_snap_storage.data();

    s = fdb_open(&fhandle, TEST_FILENAME, &st->fconfig);
    if (s != FDB_RESULT_SUCCESS) {
        printf("Iterator failed to open file %s %d\n", TEST_FILENAME, s);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
    }

    while (++j) {
        std::unique_lock<std::mutex> guard(st->mutex);
        if (st->shutdown) {
            guard.unlock();
            printf("Iterator thread shutting down after %d scans..\n", j);
            break;
        }
        if (!st->snaps[st->latest_snap_idx].snap) {
            guard.unlock();
            std::this_thread::sleep_for(std::chrono::microseconds(10));
            --j;
            continue;
        }
        // CLONE the latest snapshot from the writer's context...
        snap_idx = st->latest_snap_idx;
        memcpy(key_snap, st->snaps[snap_idx]._key_map, NUM_DOCS);
        s = fdb_snapshot_open(st->snaps[snap_idx].snap, &snapdb,
                              FDB_SNAPSHOT_INMEM);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        guard.unlock();

        start_key = rand() % NUM_DOCS;
        num_keys = ITERATOR_BATCH_SIZE;
        end_key = start_key + num_keys;
        end_key = end_key >= NUM_DOCS ? NUM_DOCS - 1 : end_key;

        make_key(buf, start_key, 0);
        s = fdb_iterator_init(snapdb,
                              &it,
                              buf,
                              strlen(buf) + 1,
                              nullptr,
                              0,
                              FDB_ITR_NO_DELETES);
        for (int i = start_key; i < end_key; ++i) {
            if (key_snap[i] > 0) { // if the key was non-deleted in snapshot
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s); // next should be SUCCESS
                s = fdb_iterator_get(it, &rdoc);
                if (s == FDB_RESULT_ITERATOR_FAIL) {
                    break; // break!
                }
                TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
                make_key(buf, i, key_snap[i]);
                TEST_CMP(rdoc->key, buf, rdoc->keylen); // validate it
                fdb_doc_free(rdoc);
                rdoc = nullptr;
                s = fdb_iterator_next(it);
                total_docs_scanned++;
            } else { // this key is not expected to be returned..
                continue;
            }
        }
        s = fdb_iterator_close(it);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fdb_kvs_close(snapdb);
    }
    fdb_close(fhandle);
    printf("Total docs scanned = %d\n", total_docs_scanned);

    return nullptr;
}

void indexer_pattern_test()
{
    TEST_INIT();

    int r;
    fdb_status s;
    fdb_config fconfig = fdb_get_default_config();
    fdb_kvs_config kvs_config = fdb_get_default_kvs_config();
    char temp[32];

    // SETUP Configurations...
    NUM_DOCS = 10000;
    NUM_WRITER_ITERATIONS = 5;
    COMMIT_FREQ = NUM_DOCS/10;
    SNAPSHOT_FREQ = 5;
    ITERATOR_BATCH_SIZE = 10;
    NUM_ITERATORS = 7;
    MAX_NUM_SNAPSHOTS = 5;
    NUM_WRITERS = 1; // Do not bump this up not safe

    fconfig.buffercache_size = 8*1024*1024;
    fconfig.flags = FDB_OPEN_FLAG_CREATE;
    fconfig.purging_interval = 0;
    fconfig.wal_threshold = 4096;
    fconfig.num_compactor_threads = 1;
    //fconfig.block_reusing_threshold = 0;
    //fconfig.num_wal_partitions = 3;

    std::vector<std::thread> wtid(NUM_WRITERS);
    std::vector<std::thread> tid(NUM_ITERATORS);

    storage_t db{};
    db.keymap = (int8_t *)calloc(NUM_DOCS, sizeof(int8_t));
    db.snaps = (snapshot_t *)calloc(MAX_NUM_SNAPSHOTS, sizeof(snapshot_t));
    for (int i = 0; i < MAX_NUM_SNAPSHOTS; ++i) {
        db.snaps[i]._key_map = (int8_t *)calloc(NUM_DOCS, sizeof(int8_t));
    }

    // Simulate a slow disk, all other operations work as normal
    DiskSimFileOps disk_sim_ops(db);
    ScopedFileOps scoped_ops(disk_sim_ops);

    // remove previous anomaly_test files
    remove_path(TEST_FILENAME);

    db.fconfig = fconfig;
    db.kvs_config = kvs_config;

    s = fdb_open(&db.fhandle, TEST_FILENAME, &db.fconfig);
    TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);

    printf("Num docs %d Num iterations %d Commit freq %d Snapshot freq %d "
           "Iterator batch %d\n",
           NUM_DOCS, NUM_WRITER_ITERATIONS, COMMIT_FREQ, SNAPSHOT_FREQ,
           ITERATOR_BATCH_SIZE);
    printf("Wal size %" _F64 " Buffercache size %" _F64 "MB\n",
           fconfig.wal_threshold, fconfig.buffercache_size/1024/1024);
    for (r = 0; r < NUM_WRITERS; ++r) {
        wtid[r] = std::thread(_writer_thread, &db);
    }

    std::this_thread::sleep_for(std::chrono::microseconds(1));

    for (int i = 0; i < NUM_ITERATORS; ++i) {
        tid[i] = std::thread(_iterator_thread, &db);
    }

    for (int i = 0; i < NUM_WRITERS; ++i) {
        wtid[i].join();
    }

    {
        std::scoped_lock guard(db.mutex);
        db.shutdown = true;
    }

    for (int i = 0; i < NUM_ITERATORS; ++i) {
        tid[i].join();
    }

    printf("Done with iterations.. Stats..\n");
    // also get latency stats..
    for (int i = 0; i < FDB_LATENCY_NUM_STATS; ++i) {
        fdb_latency_stat stat;
        memset(&stat, 0, sizeof(fdb_latency_stat));
        s = fdb_get_latency_stats(db.fhandle, &stat, i);
        TEST_CHK_EQ(FDB_RESULT_SUCCESS, s);
        fprintf(stderr, "%s:\t%u\t%u\t%u\t%" _F64 "\n",
                fdb_latency_stat_name(i),
                stat.lat_min, stat.lat_avg, stat.lat_max, stat.lat_count);
    }

    // free all resources
    fdb_close(db.fhandle);
    free(db.keymap);
    for (int i = 0; i < MAX_NUM_SNAPSHOTS; ++i) {
        free(db.snaps[i]._key_map);
    }
    free(db.snaps);
    fdb_shutdown();

    test_format_buf(temp, "indexer pattern test:");

    TEST_RESULT(temp);
}

int main(){
    enter_test_directory("disk_sim_test");
    indexer_pattern_test();

    return 0;
}
