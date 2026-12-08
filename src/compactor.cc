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

#include <fmt/format.h>
#include <array>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>
#if !defined(WIN32) && !defined(_WIN32)
#include <dirent.h>
#include <unistd.h>
#endif

#include "avltree.h"
#include "common.h"
#include "compactor.h"
#include "configuration.h"
#include "fdb_internal.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "internal_types.h"
#include "kvs_stat.h"
#include "libforestdb/forestdb.h"
#include "wal.h"

#ifdef __DEBUG
#ifndef __DEBUG_CPT
    #undef DBG
    #undef DBGCMD
    #define DBG(...)
    #define DBGCMD(...)
#endif
#endif

#define COMPACTOR_META_VERSION (1)
#define MAX_FNAMELEN (FDB_MAX_FILENAME_LEN)

// variables for initialization
static std::atomic<uint8_t> compactor_initialized(0);
/**
 * The compactor threads and the locks they use. It is never destroyed: an
 * application may exit without (successfully) shutting ForestDB down, and
 * then the compactor threads still run (and use these) while static objects
 * are destroyed. Destroying a running std::thread terminates the process,
 * and destroying a condition variable which threads wait on may hang.
 */
struct CompactorThreads {
    /** Protects the tree of open files (and the elements in it). */
    std::mutex cpt_lock;
    /** The compactor threads (empty unless the compactor is running). */
    std::vector<std::thread> threads;
    /** Wakes the threads up (to terminate, or to remove a file). */
    std::mutex sync_mutex;
    std::condition_variable sync_cond;
};
static CompactorThreads& compactor = *new CompactorThreads;
static std::mutex& cpt_lock = compactor.cpt_lock;
static std::mutex& sync_mutex = compactor.sync_mutex;
static std::condition_variable& sync_cond = compactor.sync_cond;

static size_t sleep_duration = FDB_COMPACTOR_SLEEP_DURATION;

static std::atomic<uint8_t> compactor_terminate_signal(0);

static struct avl_tree openfiles;

struct openfiles_elem {
    char filename[MAX_FNAMELEN]{};
    struct filemgr* file = nullptr;
    std::unique_ptr<struct filemgr> owned_file;
    fdb_config config{};
    uint32_t register_count = 0;
    bool compaction_flag = false; // set when the file is being compacted
    bool daemon_compact_in_progress = false;
    bool removal_activated = false;
    err_log_callback* log_callback = nullptr;
    struct avl_node avl{};
    std::chrono::steady_clock::time_point last_compaction_timestamp{};
    size_t interval = 0;
};
static_assert(std::is_standard_layout_v<openfiles_elem>,
              "openfiles_elem must remain standard layout for _get_entry");

namespace {
class ScopedFileHandle {
public:
    ScopedFileHandle(FileOps* file_ops, int handle)
        : ops(file_ops), fd(handle) {
    }
    ~ScopedFileHandle() {
        if (open) {
            (void)ops->close(fd);
        }
    }
    ScopedFileHandle(const ScopedFileHandle&) = delete;
    ScopedFileHandle& operator=(const ScopedFileHandle&) = delete;

    int get() const {
        return fd;
    }

    auto close() {
        open = false;
        return ops->close(fd);
    }

private:
    FileOps* ops;
    int fd;
    bool open = true;
};
} // namespace

struct compactor_args_t {
    // void *aux; (reserved for future use)
    size_t strcmp_len; // Used to search for prefix match
};
static struct compactor_args_t compactor_args;

struct compactor_meta{
    uint32_t version;
    char filename[MAX_FNAMELEN];
    uint32_t crc;
};

#if !defined(WIN32) && !defined(_WIN32)
static bool does_file_exist(const char *filename) {
    struct stat st;
    int result = stat(filename, &st);
    return result == 0;
}
#else
static bool does_file_exist(const char *filename) {
    return GetFileAttributes(filename) != INVALID_FILE_ATTRIBUTES;
}
#endif

// compares file names
int _compactor_cmp(struct avl_node *a, struct avl_node *b, void *aux)
{
    struct openfiles_elem *aa, *bb;
    struct compactor_args_t *args = (struct compactor_args_t *)aux;
    aa = _get_entry(a, struct openfiles_elem, avl);
    bb = _get_entry(b, struct openfiles_elem, avl);
    return strncmp(aa->filename, bb->filename, args->strcmp_len);
}

inline uint64_t _compactor_estimate_space(struct openfiles_elem* elem) {
    uint64_t ret = 0;
    uint64_t datasize;
    uint64_t nlivenodes;

    datasize = kvs_stat_get_sum(elem->file, KvsStatAttr::DataSize);
    nlivenodes = kvs_stat_get_sum(elem->file, KvsStatAttr::NumLiveNodes);

    ret = datasize;
    ret += nlivenodes * elem->config.blocksize;
    ret += elem->file->wal->get_datasize();

    return ret;
}

// check if the compaction threshold is satisfied
inline bool _compactor_is_threshold_satisfied(struct openfiles_elem* elem) {
    uint64_t filesize;
    uint64_t active_data;
    int threshold;

    if (elem->compaction_flag || elem->file->is_rollback_on()) {
        // do not perform compaction if the file is already being compacted or
        // in rollback.
        return false;
    }

    if (std::chrono::steady_clock::now() - elem->last_compaction_timestamp <
        std::chrono::seconds(elem->interval)) {
        return false;
    }

    threshold = elem->config.compaction_threshold;
    if (elem->config.compaction_mode == FDB_COMPACTION_AUTO &&
        threshold > 0)
        {
        filesize = elem->file->get_pos();
        active_data = _compactor_estimate_space(elem);
        if (active_data == 0 || active_data >= filesize ||
            filesize < elem->config.compaction_minimum_filesize) {
            return false;
        }

        return ((filesize / 100.0 * threshold) < (filesize - active_data));
    } else {
        return false;
    }
}

// check if the file is waiting for being removed
inline bool _compactor_check_file_removal(struct openfiles_elem* elem) {
    if (elem->file->fflags & FILEMGR_REMOVAL_IN_PROG &&
        !elem->removal_activated) {
        return true;
    }
    return false;
}

// check if background file deletion is done
bool compactor_is_file_removed(const char *filename)
{
    struct avl_node *a;
    struct openfiles_elem query;

    strcpy(query.filename, filename);
    {
        std::lock_guard<std::mutex> cpt_guard(cpt_lock);
        a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    }
    if (a) {
        // exist .. old file is not removed yet
        return false;
    }
    return true;
}

// return the location of '.'
inline int _compactor_prefix_len(const char* filename) {
    int i;
    int file_len = strlen(filename);
    int prefix_len = 0;
    // find the first '.'
    for (i=file_len-1; i>=0; --i){
        if (filename[i] == '.') {
            prefix_len = i+1;
            break;
        }
    }
    return prefix_len;
}

// return the the location of '/' or '\'
inline int _compactor_dir_len(const char* filename) {
    int i;
    int file_len = strlen(filename);
    int dir_len = 0;
    // find the first '/' or '\'
    for (i=file_len-1; i>=0; --i){
        if (filename[i] == '/' || filename[i] == '\\') {
            dir_len = i+1;
            break;
        }
    }
    return dir_len;
}

// copy from 'foo/bar.baz' to 'bar.baz'
static void _strcpy_fname(char* dst, const char* src) {
    int dir_len = _compactor_dir_len(src);
    strcpy(dst, src + dir_len);
}

// copy from 'foo/bar.baz' to 'foo/' (including '/')
static void _strcpy_dirname(char* dst, const char* src) {
    int dir_len = _compactor_dir_len(src);
    if (dir_len) {
        strncpy(dst, src, dir_len);
    }
    // set NULL char
    dst[dir_len] = 0;
}

// <example>
// fname: 'foo.bar'
// path: 'tmp/dir/other.file'
// returned dst: 'tmp/dir/foo.bar'
static void _reconstruct_path(char* dst, const char* path, const char* fname) {
    _strcpy_dirname(dst, path);
    strcat(dst + strlen(dst), fname);
}

static void _compactor_get_vfilename(char *filename, char *vfilename)
{
    int prefix_len = _compactor_prefix_len(filename);

    if (prefix_len > 0) {
        strncpy(vfilename, filename, prefix_len-1);
        vfilename[prefix_len-1] = 0;
    }
}

static void _compactor_convert_dbfile_to_metafile(const char* dbfile,
                                                  char* metafile) {
    int prefix_len = _compactor_prefix_len(dbfile);

    if (prefix_len > 0) {
        strncpy(metafile, dbfile, prefix_len);
        metafile[prefix_len] = 0;
        strcat(metafile, "meta");
    }
}

static bool _allDigit(const char* str) {
    int numchar = strlen(str);
    for(int i = 0; i < numchar; ++i) {
        if (str[i] < '0' || str[i] > '9') {
            return false;
        }
    }
    return true;
}

std::string compactor_get_next_filename(const char* file) {
    int compaction_no = 0;
    const int prefix_len = _compactor_prefix_len(file);
    std::string nextfile;

    if (prefix_len > 0 && _allDigit(file + prefix_len)) {
        // "[name].[n]": bump the compaction number
        sscanf(file + prefix_len, "%d", &compaction_no);
        const std::string prefix(file, prefix_len);
        do {
            nextfile = prefix + std::to_string(++compaction_no);
        } while (does_file_exist(nextfile.c_str()));
    } else {
        do {
            nextfile =
                    std::string(file) + "." + std::to_string(++compaction_no);
        } while (does_file_exist(nextfile.c_str()));
    }
    return nextfile;
}

bool compactor_switch_compaction_flag(struct filemgr *file, bool flag)
{
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;

    strcpy(query.filename, file->filename.c_str());
    std::unique_lock<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a) {
        // found
        elem = _get_entry(a, struct openfiles_elem, avl);
        if (elem->compaction_flag == flag) {
            // already switched by other thread .. return false
            cpt_guard.unlock();
            return false;
        }
        // switch
        elem->compaction_flag = flag;
        cpt_guard.unlock();
        return true;
    }
    // file doesn't exist .. already compacted or deregistered
    cpt_guard.unlock();
    return false;
}

/**
 * The body of a compactor thread: compact the open files whose compaction
 * threshold is reached, and remove the files pending removal, until the
 * compactor is shut down.
 */
static void compactor_thread() {
    char vfilename[MAX_FNAMELEN];
    fdb_file_handle *fhandle;
    fdb_status fs;
    struct avl_node *a;
    struct openfiles_elem *elem;
    struct openfiles_elem query;

    // Sleep for a configured period by default to allow applications to warm up their data.
    // TODO: Need to implement more flexible way of scheduling the compaction
    // daemon (e.g., public APIs to start / stop the compaction daemon).
    std::unique_lock<std::mutex> sync_guard(sync_mutex);
    if (compactor_terminate_signal) {
        return;
    }
    sync_cond.wait_for(sync_guard, std::chrono::seconds(sleep_duration));
    sync_guard.unlock();

    while (1) {
        std::unique_lock<std::mutex> cpt_guard(cpt_lock);
        a = avl_first(&openfiles);
        while(a) {
            elem = _get_entry(a, struct openfiles_elem, avl);
            if (!elem->file) {
                a = avl_next(a);
                avl_remove(&openfiles, &elem->avl);
                delete elem;
                continue;
            }

            if (_compactor_is_threshold_satisfied(elem)) {

                elem->daemon_compact_in_progress = true;
                // set compaction flag
                elem->compaction_flag = true;
                cpt_guard.unlock();
                // Once 'daemon_compact_in_progress' is set to true, then it is safe to
                // read the variables of 'elem' until the compaction is completed.
                _compactor_get_vfilename(elem->filename, vfilename);

                // Get the list of custom compare functions.
                auto cmp_func_list = fdb_cmp_func_list_from_filemgr(elem->file);
                auto opened = fdb_open_for_compactor(
                        vfilename, &elem->config, &cmp_func_list);

                if (opened) {
                    fhandle = *opened;
                    const std::string new_filename =
                            compactor_get_next_filename(elem->filename);
                    fdb_compact_file(
                            fhandle, new_filename.c_str(), false, (bid_t)-1);
                    fdb_close(fhandle);

                    strcpy(query.filename, new_filename.c_str());
                    cpt_guard.lock();
                    // Search the next file for compaction.
                    a = avl_search_greater(&openfiles, &query.avl, _compactor_cmp);
                } else {
                    fs = opened.error();
                    // As a workaround for MB-17009, call fprintf instead of fdb_log
                    // until c->cgo->go callback trace issue is resolved.
                    fprintf(stderr,
                            "Error status code: %d, Failed to open the file "
                            "'%s' for auto daemon compaction.\n",
                            fs, vfilename);
                    // fail to open file
                    cpt_guard.lock();
                    a = avl_next(&elem->avl);
                    elem->daemon_compact_in_progress = false;
                    // clear compaction flag
                    elem->compaction_flag = false;
                }

            } else if (_compactor_check_file_removal(elem)) {

                // remove file
                std::error_code error;

                // set activation flag to prevent other compactor threads attempt
                // to remove the same file and double free the 'elem' structure,
                // during 'cpt_lock' is released.
                elem->removal_activated = true;

                cpt_guard.unlock();
                // As the file is already unlinked, just close it.
                auto closed = elem->file->ops->close(elem->file->fd);
                if (!closed) {
                    error = closed.error();
                }
#if defined(WIN32) || defined(_WIN32)
                // For Windows, we need to manually remove the file.
                error.clear();
                if (remove(elem->file->filename.c_str()) != 0) {
                    error = std::error_code(errno, std::generic_category());
                }
#endif
                elem->file->remove_all_buffer_blocks();
                cpt_guard.lock();

                if (elem->log_callback && error) {
                    // As a workaround for MB-17009, call fprintf instead of fdb_log
                    // until c->cgo->go callback trace issue is resolved.
                    fprintf(stderr,
                            "Error status code: %d, Error in REMOVE on a "
                            "database file '%s', errno = %d: '%s'\n",
                            to_fdb_status(error, FDB_RESULT_FILE_REMOVE_FAIL),
                            elem->file->filename.c_str(),
                            error.value(),
                            error.message().c_str());
                }

                // remove & free elem (also deletes elem->owned_file)
                a = avl_next(a);
                avl_remove(&openfiles, &elem->avl);
                delete elem;

            } else {

                // next
                a = avl_next(a);

            }
            if (compactor_terminate_signal) {
                return;
            }
        }
        cpt_guard.unlock();

        sync_guard.lock();
        if (compactor_terminate_signal) {
            break;
        }
        // As each database file can be opened at different times, we need to
        // wake up each compaction thread with a shorter interval to check if
        // the time since the last compaction of a given file is already passed
        // by a configured compaction interval and consequently the file should
        // be compacted or not.
        sync_cond.wait_for(sync_guard, std::chrono::seconds(15));
        if (compactor_terminate_signal) {
            break;
        }
        sync_guard.unlock();
    }
}

void compactor_init(struct compactor_config *config)
{
    if (!compactor_initialized) {
        // Note that this function is synchronized by the initial lock in
        // fdb_init().
        std::lock_guard<std::mutex> cpt_guard(cpt_lock);
        if (!compactor_initialized) {
            // initialize
            compactor_args.strcmp_len = MAX_FNAMELEN;
            avl_init(&openfiles, &compactor_args);

            if (config) {
                if (config->sleep_duration > 0) {
                    sleep_duration = config->sleep_duration;
                }
            }

            compactor_terminate_signal = 0;

            // create worker threads
            for (size_t i = 0; i < config->num_threads; ++i) {
                compactor.threads.emplace_back(compactor_thread);
            }

            compactor_initialized = 1;
        }
    }
}

void compactor_shutdown()
{
    struct avl_node* a = nullptr;
    struct openfiles_elem *elem;

    if (!compactor_initialized) {
        return;
    }

    // set terminate signal
    {
        std::lock_guard<std::mutex> sync_guard(sync_mutex);
        compactor_terminate_signal = 1;
        sync_cond.notify_all();
    }

    for (auto& thread : compactor.threads) {
        thread.join();
    }
    compactor.threads.clear();

    std::lock_guard<std::mutex> cpt_guard(cpt_lock);
    // free all elems in the tree
    a = avl_first(&openfiles);
    while (a) {
        elem = _get_entry(a, struct openfiles_elem, avl);
        a = avl_next(a);

        if (_compactor_check_file_removal(elem)) {
            // remove file if removal is pended. The file must be closed
            // first, as deleting the filemgr doesn't close it (and Windows
            // can't remove a file which is open).
            elem->file->ops->close(elem->file->fd);
            remove(elem->file->filename.c_str());
        }

        avl_remove(&openfiles, &elem->avl);
        delete elem;
    }

    sleep_duration = FDB_COMPACTOR_SLEEP_DURATION;
    compactor_initialized = 0;
}

static fdb_status _compactor_store_metafile(char *metafile,
                                            struct compactor_meta *metadata,
                                            err_log_callback *log_callback);

fdb_status compactor_register_file(struct filemgr *file,
                                   fdb_config *config,
                                   err_log_callback *log_callback)
{
    file_status_t fstatus;
    fdb_status fs = FDB_RESULT_SUCCESS;
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;

    // Ignore files whose status is COMPACT_OLD or REMOVED_PENDING.
    // Those files do not need to be compacted again.
    fstatus = file->get_file_status();
    if (fstatus == file_status_t::FILE_COMPACT_OLD ||
        fstatus == file_status_t::FILE_REMOVED_PENDING) {
        return fs;
    }

    strcpy(query.filename, file->filename.c_str());
    // first search the existing file
    std::unique_lock<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a == nullptr) {
        // doesn't exist
        // create elem and insert into tree
        char path[MAX_FNAMELEN];
        struct compactor_meta meta;

        elem = new openfiles_elem{};
        strcpy(elem->filename, file->filename.c_str());
        elem->file = file;
        elem->config = *config;
        elem->config.cleanup_cache_onclose = false; // prevent MB-16422
        elem->register_count = 1;
        elem->compaction_flag = false;
        elem->daemon_compact_in_progress = false;
        elem->removal_activated = false;
        elem->log_callback = log_callback;
        elem->last_compaction_timestamp = std::chrono::steady_clock::now();
        // Init the compaction interval using the global param
        elem->interval = sleep_duration;
        avl_insert(&openfiles, &elem->avl, _compactor_cmp);
        cpt_guard.unlock(); // Releasing the lock here should be OK as
                            // subsequent registration attempts for the same
                            // file will be simply processed by incrementing its
                            // counter below.

        // store in metafile
        _compactor_convert_dbfile_to_metafile(file->filename.c_str(), path);
        _strcpy_fname(meta.filename, file->filename.c_str());
        fs = _compactor_store_metafile(path, &meta, log_callback);
    } else {
        // already exists
        elem = _get_entry(a, struct openfiles_elem, avl);
        if (!elem->file) {
            elem->file = file;
        }
        elem->register_count++;
        cpt_guard.unlock();
    }
    return fs;
}

void compactor_deregister_file(struct filemgr *file)
{
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;

    strcpy(query.filename, file->filename.c_str());
    std::lock_guard<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a) {
        elem = _get_entry(a, struct openfiles_elem, avl);
        if ((--elem->register_count) == 0) {
            // if no handle refers this file
            if (elem->daemon_compact_in_progress) {
                // This file is waiting for compaction by compactor (but not opened
                // yet). Do not remove 'elem' for now. The 'elem' will be automatically
                // replaced after the compaction is done by calling
                // 'compactor_switch_file()'. However, elem->file should be set to NULL
                // in order to be removed from the AVL tree in case of the compaction
                // failure.
                elem->file = nullptr;
            } else {
                // remove from the tree
                avl_remove(&openfiles, &elem->avl);
                delete elem;
            }
        }
    }
}

fdb_status compactor_register_file_removing(
        std::unique_ptr<struct filemgr> file, err_log_callback* log_callback) {
    fdb_status fs = FDB_RESULT_SUCCESS;
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;

    strcpy(query.filename, file->filename.c_str());
    // first search the existing file
    std::unique_lock<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a == nullptr) {
        // doesn't exist
        // create a fake & temporary element for the file to be removed.
        elem = new openfiles_elem{};
        strcpy(elem->filename, file->filename.c_str());

        // set flag
        file->fflags |= FILEMGR_REMOVAL_IN_PROG;

        elem->file = file.get();
        elem->owned_file = std::move(file);
        elem->register_count = 1;
        // to prevent this element to be compacted, set all flags
        elem->compaction_flag = true;
        elem->daemon_compact_in_progress = true;
        elem->removal_activated = false;
        elem->log_callback = log_callback;
        elem->last_compaction_timestamp = std::chrono::steady_clock::now();
        // Init the compaction interval using the global param
        elem->interval = sleep_duration;
        avl_insert(&openfiles, &elem->avl, _compactor_cmp);
        cpt_guard.unlock(); // Releasing the lock here should be OK as
                            // subsequent registration attempts for the same
                            // file will be simply processed by incrementing its
                            // counter below.

        // wake up any sleeping thread
        std::lock_guard<std::mutex> sync_guard(sync_mutex);
        sync_cond.notify_one();

    } else {
        // already exists .. the file will be removed through the existing
        // element.
        elem = _get_entry(a, struct openfiles_elem, avl);
        const bool other_instance = elem->file != file.get();
        if (!other_instance && !elem->owned_file) {
            elem->owned_file = std::move(file);
        }
        cpt_guard.unlock();

        if (other_instance) {
            // This is another instance of the same file (on Windows the
            // old file still exists after compaction and may be opened
            // again, for example by _fdb_open() to mark it as removal
            // pending). It is no longer in the filemgr open_files map, so
            // close and free it; otherwise it is leaked and its open fd
            // prevents the removal of the file on Windows.
            file->ops->close(file->fd);
            file->remove_all_buffer_blocks();
        }
    }
    return fs;
}

void compactor_change_threshold(struct filemgr *file, size_t new_threshold)
{
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;

    strcpy(query.filename, file->filename.c_str());
    std::lock_guard<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a) {
        elem = _get_entry(a, struct openfiles_elem, avl);
        elem->config.compaction_threshold = new_threshold;
    }
}

fdb_status compactor_set_compaction_interval(struct filemgr *file,
                                             size_t interval)
{
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;
    fdb_status result = FDB_RESULT_SUCCESS;

    strcpy(query.filename, file->filename.c_str());
    std::lock_guard<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a) {
        elem = _get_entry(a, struct openfiles_elem, avl);
        elem->interval = interval;
    } else {
        result = FDB_RESULT_INVALID_ARGS;
    }
    return result;
}

struct compactor_meta* _compactor_read_metafile(const char* metafile,
                                                 struct compactor_meta *metadata,
                                                 err_log_callback *log_callback)
{
    std::array<uint8_t, sizeof(struct compactor_meta)> buf{};
    uint32_t crc;
    char fullpath[MAX_FNAMELEN];
    FileOps* ops;
    struct compactor_meta meta;

    ops = get_filemgr_ops();
    auto fd_meta = ops->open(metafile, O_RDONLY, 0644);

    if (fd_meta) {
        ScopedFileHandle meta_guard(ops, *fd_meta);
        // metafile exists .. read metadata
        auto nread = ops->pread(meta_guard.get(), buf.data(), buf.size(), 0);
        if (!nread || *nread < sizeof(struct compactor_meta)) {
            // As a workaround for MB-17009, call fprintf instead of fdb_log
            // until c->cgo->go callback trace issue is resolved.
            fprintf(stderr,
                    "Error status code: %d, Failed to read the meta file '%s', "
                    "errno_message: %s\n",
                    nread ? FDB_RESULT_READ_FAIL
                          : to_fdb_status(nread.error(), FDB_RESULT_READ_FAIL),
                    metafile,
                    nread ? "short read" : nread.error().message().c_str());
            auto closed = meta_guard.close();
            if (!closed) {
                fprintf(stderr,
                        "Error status code: %d, Failed to close the meta "
                        "file '%s', errno_message: %s\n",
                        to_fdb_status(closed.error(), FDB_RESULT_CLOSE_FAIL),
                        metafile,
                        closed.error().message().c_str());
            }
            return nullptr;
        }
        memcpy(&meta, buf.data(), sizeof(struct compactor_meta));
        meta.version = _endian_decode(meta.version);
        meta.crc = _endian_decode(meta.crc);
        (void)meta_guard.close();

        // CRC check, mode UNKNOWN means all modes are checked.
        if (!perform_integrity_check(
                    buf.data(),
                    sizeof(struct compactor_meta) - sizeof(crc),
                    meta.crc,
                    crc_mode_e::CRC_UNKNOWN)) {
            fprintf(stderr,
                    "Error status code: %d, Checksum mismatch in the meta file '%s'\n",
                    FDB_RESULT_CHECKSUM_ERROR, metafile);
            return nullptr;
        }
        // check if the file exists
        _reconstruct_path(fullpath, metafile, meta.filename);
        auto fd_db = ops->open(fullpath, O_RDONLY, 0644);
        if (!fd_db) {
            // file doesn't exist
            return nullptr;
        }
        ScopedFileHandle db_guard(ops, *fd_db);
    } else {
        // file doesn't exist
        return nullptr;
    }

    *metadata = meta;
    return metadata;
}

static fdb_status _compactor_store_metafile(char *metafile,
                                            struct compactor_meta *metadata,
                                            err_log_callback *log_callback)
{
    uint32_t crc;
    FileOps* ops;
    struct compactor_meta meta;

    ops = get_filemgr_ops();
    auto fd_meta = ops->open(metafile, O_RDWR | O_CREAT, 0644);

    if (fd_meta) {
        ScopedFileHandle meta_guard(ops, *fd_meta);
        meta.version = _endian_encode(COMPACTOR_META_VERSION);
        strcpy(meta.filename, metadata->filename);
        crc = get_checksum(reinterpret_cast<const uint8_t*>(&meta),
                           sizeof(struct compactor_meta) - sizeof(crc));
        meta.crc = _endian_encode(crc);

        auto written = ops->pwrite(
                meta_guard.get(), &meta, sizeof(struct compactor_meta), 0);
        if (!written || *written < sizeof(struct compactor_meta)) {
            const fdb_status status =
                    written ? FDB_RESULT_WRITE_FAIL
                            : to_fdb_status(written.error(),
                                            FDB_RESULT_WRITE_FAIL);
            // As a workaround for MB-17009, call fprintf instead of fdb_log
            // until c->cgo->go callback trace issue is resolved.
            fprintf(stderr,
                    "Error status code: %d, Failed to perform a write in the "
                    "meta "
                    "file '%s', errno_message: %s\n",
                    status,
                    metafile,
                    written ? "short write"
                            : written.error().message().c_str());
            return status;
        }
        auto synced = ops->fsync(meta_guard.get());
        if (!synced) {
            const fdb_status status =
                    to_fdb_status(synced.error(), FDB_RESULT_FSYNC_FAIL);
            fprintf(stderr,
                    "Error status code: %d, Failed to perform a sync in the "
                    "meta "
                    "file '%s', errno_message: %s\n",
                    status,
                    metafile,
                    synced.error().message().c_str());
            return status;
        }
    } else {
        return FDB_RESULT_OPEN_FAIL;
    }

    return FDB_RESULT_SUCCESS;
}

void compactor_switch_file(struct filemgr *old_file, struct filemgr *new_file,
                           err_log_callback *log_callback)
{
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;
    struct compactor_meta meta;

    strcpy(query.filename, old_file->filename.c_str());
    std::unique_lock<std::mutex> cpt_guard(cpt_lock);
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a) {
        char metafile[MAX_FNAMELEN];
        fdb_compaction_mode_t comp_mode;

        elem = _get_entry(a, struct openfiles_elem, avl);
        avl_remove(&openfiles, a);
        strcpy(elem->filename, new_file->filename.c_str());
        elem->file = new_file;
        elem->register_count = 1;
        elem->daemon_compact_in_progress = false;
        // clear compaction flag
        elem->compaction_flag = false;
        // As this function is invoked at the end of compaction, set the compaction
        // timestamp to the current time.
        elem->last_compaction_timestamp = std::chrono::steady_clock::now();
        avl_insert(&openfiles, &elem->avl, _compactor_cmp);
        comp_mode = elem->config.compaction_mode;
        cpt_guard.unlock(); // Releasing the lock here should be OK as we don't
                            // expect more than one compaction task completion
                            // for the same file.

        if (comp_mode == FDB_COMPACTION_AUTO) {
            _compactor_convert_dbfile_to_metafile(new_file->filename.c_str(),
                                                  metafile);
            _strcpy_fname(meta.filename, new_file->filename.c_str());
            _compactor_store_metafile(metafile, &meta, log_callback);
        }
    } else {
        cpt_guard.unlock();
    }
}

void compactor_get_virtual_filename(const char *filename,
                                    char *virtual_filename)
{
    int prefix_len = _compactor_prefix_len((char*)filename) - 1;
    if (prefix_len > 0) {
        strncpy(virtual_filename, filename, prefix_len);
        virtual_filename[prefix_len] = 0;
    } else {
        strcpy(virtual_filename, filename);
    }
}

fdb_status compactor_get_actual_filename(const char *filename,
                                         char *actual_filename,
                                         fdb_compaction_mode_t comp_mode,
                                         err_log_callback *log_callback)
{
    int i;
    int filename_len;
    int dirname_len;
    int compaction_no, max_compaction_no = -1;
    char dirname[MAX_FNAMELEN], prefix[MAX_FNAMELEN];
    char ret_name[MAX_FNAMELEN];
    fdb_status fs = FDB_RESULT_SUCCESS;
    struct compactor_meta meta, *meta_ptr;

    // get actual filename from metafile
    const auto path = fmt::format("{}.meta", filename);
    meta_ptr = _compactor_read_metafile(path.c_str(), &meta, log_callback);

    if (meta_ptr == nullptr) {
        // A file which has been compacted may still exist on disk until it
        // is removed: on Windows the file can't be removed while it is
        // open, and the removal may be done in the background by the
        // compactor thread. Ignore such a file, and look for the latest
        // compacted file instead, so that we resolve to the same file (and
        // keep the original file name for in-place compaction) on all
        // platforms.
        if (comp_mode == FDB_COMPACTION_MANUAL && does_file_exist(filename) &&
            !filemgr::is_removal_pending(filename) &&
            compactor_is_file_removed(filename)) {
            strcpy(actual_filename, filename);
            return FDB_RESULT_SUCCESS;
        }

        // error handling .. scan directory
        // backward search until find the first '/' or '\' (Windows)
        filename_len = strlen(filename);
        dirname_len = 0;

#if !defined(WIN32) && !defined(_WIN32)
        DIR *dir_info;
        struct dirent *dir_entry;

        for (i=filename_len-1; i>=0; --i){
            if (filename[i] == '/') {
                dirname_len = i+1;
                break;
            }
        }

        if (dirname_len > 0) {
            strncpy(dirname, filename, dirname_len);
            dirname[dirname_len] = 0;
        } else {
            strcpy(dirname, ".");
        }
        strcpy(prefix, filename + dirname_len);
        strcat(prefix, ".");

        dir_info = opendir(dirname);
        if (dir_info != nullptr) {
            while ((dir_entry = readdir(dir_info))) {
                if (!strncmp(dir_entry->d_name, prefix, strlen(prefix))) {
                    compaction_no = -1;
                    sscanf(dir_entry->d_name + strlen(prefix), "%d", &compaction_no);
                    if (compaction_no >= 0) {
                        if (compaction_no > max_compaction_no) {
                            max_compaction_no = compaction_no;
                        }
                    }
                }
            }
            closedir(dir_info);
        }
#else
        // Windows
        for (i=filename_len-1; i>=0; --i){
            if (filename[i] == '/' || filename[i] == '\\') {
                dirname_len = i+1;
                break;
            }
        }

        if (dirname_len > 0) {
            strncpy(dirname, filename, dirname_len);
            dirname[dirname_len] = 0;
        } else {
            strcpy(dirname, ".");
        }
        strcpy(prefix, filename + dirname_len);
        strcat(prefix, ".");

        WIN32_FIND_DATA filedata;
        HANDLE hfind;

        // find all files start with 'prefix'
        const auto query_str = fmt::format("{}*", filename);
        hfind = FindFirstFile(query_str.c_str(), &filedata);
        while (hfind != INVALID_HANDLE_VALUE) {
            if (!strncmp(filedata.cFileName, prefix, strlen(prefix))) {
                compaction_no = -1;
                sscanf(filedata.cFileName + strlen(prefix), "%d", &compaction_no);
                if (compaction_no >= 0) {
                    if (compaction_no > max_compaction_no) {
                        max_compaction_no = compaction_no;
                    }
                }
            }

            if (!FindNextFile(hfind, &filedata)) {
                FindClose(hfind);
                hfind = INVALID_HANDLE_VALUE;
            }
        }

#endif

        if (max_compaction_no < 0) {
            if (comp_mode == FDB_COMPACTION_AUTO) {
                // DB files with a revision number are not found.
                // initialize filename to '[filename].0'
                const auto resolved = fmt::format("{}.0", filename);
                strcpy(actual_filename, resolved.c_str());
                return fs;
            } else { // Manual compaction mode.
                // Simply use the file name passed to this function.
                strcpy(actual_filename, filename);
                return FDB_RESULT_SUCCESS;
            }
        } else {
            // return the file that has the largest compaction number
            const auto resolved =
                    fmt::format("{}.{}", filename, max_compaction_no);
            strcpy(actual_filename, resolved.c_str());
            return FDB_RESULT_SUCCESS;
        }

    } else {
        // metadata is successfully read from the metafile .. just return the filename
        _reconstruct_path(ret_name, (char*)filename, meta.filename);
        strcpy(actual_filename, ret_name);
        return FDB_RESULT_SUCCESS;
    }
}

bool compactor_is_valid_mode(const char *filename, fdb_config *config)
{
    FileOps* ops;

    ops = get_filemgr_ops();

    if (config->compaction_mode == FDB_COMPACTION_AUTO) {
        // auto compaction mode: invalid when
        // the file '[filename]' exists
        auto fd = ops->open(filename, O_RDONLY, 0644);
        if (fd) {
            (void)ops->close(*fd);
            return false;
        }
        if (to_fdb_status(fd.error(), FDB_RESULT_OPEN_FAIL) !=
            FDB_RESULT_NO_SUCH_FILE) {
            return false;
        }

    } else if (config->compaction_mode == FDB_COMPACTION_MANUAL) {
        // manual compaction mode: invalid when
        // the file '[filename].meta' exists
        const auto path = fmt::format("{}.meta", filename);
        auto fd = ops->open(path.c_str(), O_RDONLY, 0644);
        if (fd) {
            (void)ops->close(*fd);
            return false;
        }
        if (to_fdb_status(fd.error(), FDB_RESULT_OPEN_FAIL) !=
            FDB_RESULT_NO_SUCH_FILE) {
            return false;
        }

    } else {
        // unknown mode
        return false;
    }

    return true;
}

static fdb_status _compactor_search_n_destroy(const char *filename)
{
    int i;
    int filename_len;
    int dirname_len;
    char dirname[MAX_FNAMELEN], prefix[MAX_FNAMELEN];
    char full_fname[MAX_FNAMELEN];
    fdb_status fs = FDB_RESULT_SUCCESS;

    // error handling .. scan directory
    // backward search until find the first '/' or '\' (Windows)
    filename_len = strlen(filename);
    dirname_len = 0;

#if !defined(WIN32) && !defined(_WIN32)
    DIR *dir_info;
    struct dirent *dir_entry;

    for (i=filename_len-1; i>=0; --i){
        if (filename[i] == '/') {
            dirname_len = i+1;
            break;
        }
    }

    if (dirname_len > 0) {
        strncpy(dirname, filename, dirname_len);
        dirname[dirname_len] = 0;
    } else {
        strcpy(dirname, ".");
    }
    strcpy(prefix, filename + dirname_len);
    strcat(prefix, ".");

    dir_info = opendir(dirname);
    if (dir_info != nullptr) {
        while ((dir_entry = readdir(dir_info))) {
            if (!strncmp(dir_entry->d_name, prefix, strlen(prefix))) {
                // Need to check filemgr for possible open entry?
                // Reconstruct full path
                _reconstruct_path(full_fname, dirname, dir_entry->d_name);
                if (remove(full_fname)) {
                    fs = FDB_RESULT_FILE_REMOVE_FAIL;
                    closedir(dir_info);
                    return fs;
                }
            }
        }
        closedir(dir_info);
    }
#else
    // Windows
    for (i=filename_len-1; i>=0; --i){
        if (filename[i] == '/' || filename[i] == '\\') {
            dirname_len = i+1;
            break;
        }
    }

    if (dirname_len > 0) {
        strncpy(dirname, filename, dirname_len);
        dirname[dirname_len] = 0;
    } else {
        strcpy(dirname, ".");
    }
    strcpy(prefix, filename + dirname_len);
    strcat(prefix, ".");

    WIN32_FIND_DATA filedata;
    HANDLE hfind;

    // find all files start with 'prefix'
    const auto query_str = fmt::format("{}*", prefix);
    hfind = FindFirstFile(query_str.c_str(), &filedata);
    while (hfind != INVALID_HANDLE_VALUE) {
        if (!strncmp(filedata.cFileName, prefix, strlen(prefix))) {
            // Need to check filemgr for possible open entry?
            // Reconstruct full path
            _reconstruct_path(full_fname, dirname, filedata.cFileName);
            if (remove(full_fname)) {
                fs = FDB_RESULT_FILE_REMOVE_FAIL;
                FindClose(hfind);
                hfind = INVALID_HANDLE_VALUE;
                return fs;
            }
        }

        if (!FindNextFile(hfind, &filedata)) {
            FindClose(hfind);
            hfind = INVALID_HANDLE_VALUE;
        }
    }

#endif
    return fs;
}

fdb_status compactor_destroy_file(char *filename,
                                  fdb_config *config)
{
    struct avl_node* a = nullptr;
    struct openfiles_elem query, *elem;
    size_t strcmp_len;
    fdb_status status = FDB_RESULT_SUCCESS;
    compactor_config c_config;

    strcmp_len = strlen(filename);
    filename[strcmp_len] = '.'; // add a . suffix in place
    strcmp_len++;
    filename[strcmp_len] = '\0';
    strcpy(query.filename, filename);

    c_config.sleep_duration = config->compactor_sleep_duration;
    c_config.num_threads = config->num_compactor_threads;
    compactor_init(&c_config);

    std::unique_lock<std::mutex> cpt_guard(cpt_lock);
    compactor_args.strcmp_len = strcmp_len; // Do prefix match for all vers
    a = avl_search(&openfiles, &query.avl, _compactor_cmp);
    if (a) {
        elem = _get_entry(a, struct openfiles_elem, avl);
        // if no handle refers this file
        if (elem->daemon_compact_in_progress) {
            // This file is waiting for compaction by compactor
            // Return a temporary failure, user must retry after sometime
            status = FDB_RESULT_IN_USE_BY_COMPACTOR;
        } else { // File handle not closed, fail operation
            status = FDB_RESULT_FILE_IS_BUSY;
        }
    }

    compactor_args.strcmp_len = MAX_FNAMELEN; // restore for normal compare
    cpt_guard.unlock(); // Releasing the lock here should be OK as file
                        // deletions doesn't require strict synchronization.
    filename[strcmp_len - 1] = '\0'; // restore the filename
    if (status == FDB_RESULT_SUCCESS) {
        status = _compactor_search_n_destroy(filename);
    }

    return status;
}
