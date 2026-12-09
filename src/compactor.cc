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

#include "compactor.h"
#include "common.h"
#include "exception_barrier.h"
#include "fdb_internal.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "internal_types.h"
#include "kvs_stat.h"
#include "libforestdb/forestdb.h"
#include "state_guards.h"
#include "wal.h"

#include <fcntl.h>
#include <fmt/format.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#define COMPACTOR_META_VERSION (1)
#define MAX_FNAMELEN (FDB_MAX_FILENAME_LEN)

/**
 * A file known to the compactor. While the compactor thread works on a file
 * it drops the lock, and the element is then kept alive by its flags:
 * daemon_compact_in_progress (set while the file is compacted, the element
 * is renamed by switch_file() when the compaction completes) and
 * removal_activated (set while the file is removed).
 */
struct Compactor::OpenFile {
    /** Estimate the size of the live data in the file. */
    uint64_t estimate_space() const;
    /** Check if the file should be compacted now. */
    bool is_threshold_satisfied() const;
    /** Check if the file is waiting to be removed. */
    bool is_pending_removal() const;

    FileMgr* file = nullptr;
    std::unique_ptr<FileMgr> owned_file;
    fdb_config config{};
    uint32_t register_count = 0;
    bool compaction_flag = false; // set when the file is being compacted
    bool daemon_compact_in_progress = false;
    bool removal_activated = false;
    ErrLogCallback* log_callback = nullptr;
    std::chrono::steady_clock::time_point last_compaction_timestamp{};
    size_t interval = 0;
};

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

struct CompactorMeta {
    uint32_t version;
    char filename[MAX_FNAMELEN];
    uint32_t crc;
};

static bool does_file_exist(const char* filename) {
    // Use the error_code overload, as exceptions must not propagate out
    // through the C API (an error means the file doesn't exist).
    std::error_code ec;
    return std::filesystem::exists(filename, ec);
}

uint64_t Compactor::OpenFile::estimate_space() const {
    uint64_t ret = 0;
    uint64_t datasize;
    uint64_t nlivenodes;

    datasize = kvs_stat_get_sum(file, KvsStatAttr::DataSize);
    nlivenodes = kvs_stat_get_sum(file, KvsStatAttr::NumLiveNodes);

    ret = datasize;
    ret += nlivenodes * config.blocksize;
    ret += file->wal->get_datasize();

    return ret;
}

bool Compactor::OpenFile::is_threshold_satisfied() const {
    uint64_t filesize;
    uint64_t active_data;
    int threshold;

    if (compaction_flag || file->is_rollback_on()) {
        // do not perform compaction if the file is already being compacted or
        // in rollback.
        return false;
    }

    if (std::chrono::steady_clock::now() - last_compaction_timestamp <
        std::chrono::seconds(interval)) {
        return false;
    }

    threshold = config.compaction_threshold;
    if (config.compaction_mode == FDB_COMPACTION_AUTO && threshold > 0) {
        filesize = file->get_pos();
        active_data = estimate_space();
        if (active_data == 0 || active_data >= filesize ||
            filesize < config.compaction_minimum_filesize) {
            return false;
        }

        return ((filesize / 100.0 * threshold) < (filesize - active_data));
    }
    return false;
}

bool Compactor::OpenFile::is_pending_removal() const {
    return (file->fflags & FILEMGR_REMOVAL_IN_PROG) && !removal_activated;
}

Compactor& Compactor::instance() {
    // Intentionally leaked (see the class comment)
    static Compactor* const compactor = new Compactor;
    return *compactor;
}

Compactor::Compactor() : sleep_duration(FDB_COMPACTOR_SLEEP_DURATION) {
}

Compactor::~Compactor() = default;

bool Compactor::is_file_removed(std::string_view filename) {
    std::scoped_lock guard(mutex);
    // if it still exists the old file is not removed yet
    return !openfiles.contains(filename);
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

static void _compactor_get_vfilename(const char* filename, char* vfilename) {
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

bool Compactor::switch_compaction_flag(FileMgr* file, bool flag) {
    std::scoped_lock guard(mutex);
    auto it = openfiles.find(file->filename);
    if (it == openfiles.end()) {
        // file doesn't exist .. already compacted or deregistered
        return false;
    }
    auto& elem = *it->second;
    if (elem.compaction_flag == flag) {
        // already switched by other thread .. return false
        return false;
    }
    // switch
    elem.compaction_flag = flag;
    return true;
}

void Compactor::run() {
    char vfilename[MAX_FNAMELEN];
    fdb_file_handle *fhandle;
    fdb_status fs;

    // Sleep for a configured period by default to allow applications to warm up their data.
    // TODO: Need to implement more flexible way of scheduling the compaction
    // daemon (e.g., public APIs to start / stop the compaction daemon).
    std::unique_lock<std::mutex> sync_guard(sync_mutex);
    if (terminate) {
        return;
    }
    sync_cond.wait_for(sync_guard, std::chrono::seconds(sleep_duration));
    sync_guard.unlock();

    while (true) {
        std::unique_lock<std::mutex> guard(mutex);
        auto it = openfiles.begin();
        while (it != openfiles.end()) {
            OpenFile* elem = it->second.get();
            if (!elem->file) {
                it = openfiles.erase(it);
                continue;
            }

            if (elem->is_threshold_satisfied()) {
                elem->daemon_compact_in_progress = true;
                // set compaction flag
                elem->compaction_flag = true;
                const std::string filename = it->first;
                guard.unlock();
                // If an exception escapes the compaction below (which ends
                // this thread), close the handle opened for it and clear the
                // flags set above, so the file isn't left marked as being
                // compacted forever.
                fdb_file_handle* compact_fhandle = nullptr;
                ScopeExit cleanup_on_exception([&]() {
                    if (compact_fhandle) {
                        fdb_close(compact_fhandle);
                    }
                    if (!guard.owns_lock()) {
                        guard.lock();
                    }
                    elem->daemon_compact_in_progress = false;
                    elem->compaction_flag = false;
                });
                // Once 'daemon_compact_in_progress' is set to true, then it is
                // safe to read the variables of 'elem' until the compaction is
                // completed. (The element isn't removed, but switch_file()
                // renames it when the compaction completes.)
                _compactor_get_vfilename(filename.c_str(), vfilename);

                // Get the list of custom compare functions.
                auto cmp_func_list = fdb_cmp_func_list_from_filemgr(elem->file);
                auto opened = fdb_open_for_compactor(
                        vfilename, &elem->config, &cmp_func_list);

                if (opened) {
                    fhandle = *opened;
                    compact_fhandle = fhandle;
                    const std::string new_filename =
                            compactor_get_next_filename(filename.c_str());
                    fs = fdb_compact_file(
                            fhandle, new_filename.c_str(), false, (bid_t)-1);
                    compact_fhandle = nullptr;
                    fdb_close(fhandle);
                    if (fs != FDB_RESULT_SUCCESS) {
                        // As a workaround for MB-17009, log to stderr instead
                        // of calling the log callback until c->cgo->go
                        // callback trace issue is resolved.
                        fdb_log(nullptr,
                                fs,
                                "Error status code: {}, Failed to compact the "
                                "file '{}' by auto daemon compaction.",
                                fs,
                                vfilename);
                    }

                    guard.lock();
                    if (fs != FDB_RESULT_SUCCESS) {
                        // A successful compaction clears the flags in
                        // switch_file(). After a failure they must be cleared
                        // here, or the file would never be compacted (nor
                        // deregistered) again. Wait for another compaction
                        // interval before retrying.
                        elem->daemon_compact_in_progress = false;
                        elem->compaction_flag = false;
                        elem->last_compaction_timestamp =
                                std::chrono::steady_clock::now();
                    }
                    // Search the next file for compaction. After a successful
                    // compaction the element was renamed to new_filename
                    // (which invalidates 'it'), so continue from there.
                    it = openfiles.lower_bound(new_filename);
                } else {
                    fs = opened.error();
                    // As a workaround for MB-17009, log to stderr instead of
                    // calling the log callback until c->cgo->go callback trace
                    // issue is resolved.
                    fdb_log(nullptr,
                            fs,
                            "Error status code: {}, Failed to open the file "
                            "'{}' for auto daemon compaction.",
                            fs,
                            vfilename);
                    // fail to open file
                    guard.lock();
                    ++it;
                    elem->daemon_compact_in_progress = false;
                    // clear compaction flag
                    elem->compaction_flag = false;
                }
                cleanup_on_exception.dismiss();

            } else if (elem->is_pending_removal()) {
                // remove file
                std::error_code error;

                // set activation flag to prevent other compactor threads
                // attempt to remove the same file and double free the 'elem'
                // structure, during the lock is released.
                elem->removal_activated = true;

                guard.unlock();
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
                guard.lock();

                if (elem->log_callback && error) {
                    // As a workaround for MB-17009, log to stderr instead of
                    // calling the log callback until c->cgo->go callback trace
                    // issue is resolved.
                    const auto status =
                            to_fdb_status(error, FDB_RESULT_FILE_REMOVE_FAIL);
                    fdb_log(nullptr,
                            status,
                            "Error status code: {}, Error in REMOVE on a "
                            "database file '{}', errno = {}: '{}'",
                            status,
                            elem->file->filename,
                            error.value(),
                            error.message());
                }

                // remove & free elem (also deletes elem->owned_file)
                it = openfiles.erase(it);

            } else {
                // next
                ++it;
            }
            if (terminate) {
                return;
            }
        }
        guard.unlock();

        sync_guard.lock();
        if (terminate) {
            break;
        }
        // As each database file can be opened at different times, we need to
        // wake up each compaction thread with a shorter interval to check if
        // the time since the last compaction of a given file is already passed
        // by a configured compaction interval and consequently the file should
        // be compacted or not.
        sync_cond.wait_for(sync_guard, std::chrono::seconds(15));
        if (terminate) {
            break;
        }
        sync_guard.unlock();
    }
}

void Compactor::init(const CompactorConfig& config) {
    if (!initialized) {
        // Note that this function is synchronized by the initial lock in
        // fdb_init().
        std::scoped_lock guard(mutex);
        if (!initialized) {
            // initialize
            if (config.sleep_duration > 0) {
                sleep_duration = config.sleep_duration;
            }

            terminate = false;

            // create worker threads
            for (size_t i = 0; i < config.num_threads; ++i) {
                threads.emplace_back([this]() {
                    fdb_catch_thread_exceptions("compactor",
                                                [this]() { run(); });
                });
            }

            initialized = true;
        }
    }
}

void Compactor::shutdown() {
    if (!initialized) {
        return;
    }

    // set terminate signal
    {
        std::scoped_lock sync_guard(sync_mutex);
        terminate = true;
        sync_cond.notify_all();
    }

    for (auto& thread : threads) {
        thread.join();
    }
    threads.clear();

    std::scoped_lock guard(mutex);
    for (auto& [filename, elem] : openfiles) {
        if (elem->file && elem->is_pending_removal()) {
            // remove file if removal is pended. The file must be closed
            // first, as deleting the filemgr doesn't close it (and Windows
            // can't remove a file which is open).
            elem->file->ops->close(elem->file->fd);
            remove(elem->file->filename.c_str());
        }
    }
    // free all elems
    openfiles.clear();

    sleep_duration = FDB_COMPACTOR_SLEEP_DURATION;
    initialized = false;
}

static fdb_status _compactor_store_metafile(char* metafile,
                                            CompactorMeta* metadata,
                                            ErrLogCallback* log_callback);

fdb_status Compactor::register_file(FileMgr* file,
                                    fdb_config* config,
                                    ErrLogCallback* log_callback) {
    file_status_t fstatus;
    fdb_status fs = FDB_RESULT_SUCCESS;

    // Ignore files whose status is COMPACT_OLD or REMOVED_PENDING.
    // Those files do not need to be compacted again.
    fstatus = file->get_file_status();
    if (fstatus == file_status_t::FILE_COMPACT_OLD ||
        fstatus == file_status_t::FILE_REMOVED_PENDING) {
        return fs;
    }

    // first search the existing file
    std::unique_lock<std::mutex> guard(mutex);
    auto it = openfiles.find(file->filename);
    if (it == openfiles.end()) {
        // doesn't exist
        // create elem and insert into the map
        char path[MAX_FNAMELEN];
        CompactorMeta meta;

        auto* elem =
                openfiles.emplace(file->filename, std::make_unique<OpenFile>())
                        .first->second.get();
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
        guard.unlock(); // Releasing the lock here should be OK as
                        // subsequent registration attempts for the same
                        // file will be simply processed by incrementing its
                        // counter below.

        // store in metafile
        _compactor_convert_dbfile_to_metafile(file->filename.c_str(), path);
        _strcpy_fname(meta.filename, file->filename.c_str());
        fs = _compactor_store_metafile(path, &meta, log_callback);
    } else {
        // already exists
        auto* elem = it->second.get();
        if (!elem->file) {
            elem->file = file;
        }
        elem->register_count++;
        guard.unlock();
    }
    return fs;
}

void Compactor::deregister_file(FileMgr* file) {
    std::scoped_lock guard(mutex);
    auto it = openfiles.find(file->filename);
    if (it != openfiles.end()) {
        auto* elem = it->second.get();
        if ((--elem->register_count) == 0) {
            // if no handle refers this file
            if (elem->daemon_compact_in_progress) {
                // This file is waiting for compaction by compactor (but not
                // opened yet). Do not remove 'elem' for now. The 'elem' will be
                // automatically replaced after the compaction is done by
                // calling 'switch_file()'. However, elem->file should be set
                // to NULL in order to be removed from the map in case of the
                // compaction failure.
                elem->file = nullptr;
            } else {
                // remove from the map
                openfiles.erase(it);
            }
        }
    }
}

fdb_status Compactor::register_file_removing(std::unique_ptr<FileMgr> file,
                                             ErrLogCallback* log_callback) {
    fdb_status fs = FDB_RESULT_SUCCESS;

    // first search the existing file
    std::unique_lock<std::mutex> guard(mutex);
    auto it = openfiles.find(file->filename);
    if (it == openfiles.end()) {
        // doesn't exist
        // create a fake & temporary element for the file to be removed.
        auto* elem =
                openfiles.emplace(file->filename, std::make_unique<OpenFile>())
                        .first->second.get();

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
        guard.unlock(); // Releasing the lock here should be OK as
                        // subsequent registration attempts for the same
                        // file will be simply processed by incrementing its
                        // counter below.

        // wake up any sleeping thread
        std::scoped_lock sync_guard(sync_mutex);
        sync_cond.notify_one();

    } else {
        // already exists .. the file will be removed through the existing
        // element.
        auto* elem = it->second.get();
        const bool other_instance = elem->file != file.get();
        if (!other_instance && !elem->owned_file) {
            elem->owned_file = std::move(file);
        }
        guard.unlock();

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

void Compactor::change_threshold(FileMgr* file, size_t new_threshold) {
    std::scoped_lock guard(mutex);
    auto it = openfiles.find(file->filename);
    if (it != openfiles.end()) {
        it->second->config.compaction_threshold = new_threshold;
    }
}

fdb_status Compactor::set_compaction_interval(FileMgr* file, size_t interval) {
    std::scoped_lock guard(mutex);
    auto it = openfiles.find(file->filename);
    if (it == openfiles.end()) {
        return FDB_RESULT_INVALID_ARGS;
    }
    it->second->interval = interval;
    return FDB_RESULT_SUCCESS;
}

CompactorMeta* _compactor_read_metafile(const char* metafile,
                                        CompactorMeta* metadata,
                                        ErrLogCallback* log_callback) {
    std::array<uint8_t, sizeof(CompactorMeta)> buf{};
    uint32_t crc;
    char fullpath[MAX_FNAMELEN];
    FileOps* ops;
    CompactorMeta meta;

    ops = get_filemgr_ops();
    auto fd_meta = ops->open(metafile, O_RDONLY, 0644);

    if (fd_meta) {
        ScopedFileHandle meta_guard(ops, *fd_meta);
        // metafile exists .. read metadata
        auto nread = ops->pread(meta_guard.get(), buf.data(), buf.size(), 0);
        if (!nread || *nread < sizeof(CompactorMeta)) {
            // As a workaround for MB-17009, log to stderr instead of calling
            // the log callback until c->cgo->go callback trace issue is
            // resolved.
            const auto status =
                    nread ? FDB_RESULT_READ_FAIL
                          : to_fdb_status(nread.error(), FDB_RESULT_READ_FAIL);
            fdb_log(nullptr,
                    status,
                    "Error status code: {}, Failed to read the meta file '{}', "
                    "errno_message: {}",
                    status,
                    metafile,
                    nread ? "short read" : nread.error().message());
            auto closed = meta_guard.close();
            if (!closed) {
                const auto close_status =
                        to_fdb_status(closed.error(), FDB_RESULT_CLOSE_FAIL);
                fdb_log(nullptr,
                        close_status,
                        "Error status code: {}, Failed to close the meta "
                        "file '{}', errno_message: {}",
                        close_status,
                        metafile,
                        closed.error().message());
            }
            return nullptr;
        }
        memcpy(&meta, buf.data(), sizeof(CompactorMeta));
        meta.version = _endian_decode(meta.version);
        meta.crc = _endian_decode(meta.crc);
        (void)meta_guard.close();

        // CRC check, mode UNKNOWN means all modes are checked.
        if (!perform_integrity_check(buf.data(),
                                     sizeof(CompactorMeta) - sizeof(crc),
                                     meta.crc,
                                     crc_mode_e::CRC_UNKNOWN)) {
            fdb_log(nullptr,
                    FDB_RESULT_CHECKSUM_ERROR,
                    "Error status code: {}, Checksum mismatch in the meta "
                    "file '{}'",
                    FDB_RESULT_CHECKSUM_ERROR,
                    metafile);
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

static fdb_status _compactor_store_metafile(char* metafile,
                                            CompactorMeta* metadata,
                                            ErrLogCallback* log_callback) {
    uint32_t crc;
    FileOps* ops;
    CompactorMeta meta;

    ops = get_filemgr_ops();
    auto fd_meta = ops->open(metafile, O_RDWR | O_CREAT, 0644);

    if (fd_meta) {
        ScopedFileHandle meta_guard(ops, *fd_meta);
        meta.version = _endian_encode(COMPACTOR_META_VERSION);
        strcpy(meta.filename, metadata->filename);
        crc = get_checksum(reinterpret_cast<const uint8_t*>(&meta),
                           sizeof(CompactorMeta) - sizeof(crc));
        meta.crc = _endian_encode(crc);

        auto written =
                ops->pwrite(meta_guard.get(), &meta, sizeof(CompactorMeta), 0);
        if (!written || *written < sizeof(CompactorMeta)) {
            const fdb_status status =
                    written ? FDB_RESULT_WRITE_FAIL
                            : to_fdb_status(written.error(),
                                            FDB_RESULT_WRITE_FAIL);
            // As a workaround for MB-17009, log to stderr instead of calling
            // the log callback until c->cgo->go callback trace issue is
            // resolved.
            fdb_log(nullptr,
                    status,
                    "Error status code: {}, Failed to perform a write in the "
                    "meta file '{}', errno_message: {}",
                    status,
                    metafile,
                    written ? "short write" : written.error().message());
            return status;
        }
        auto synced = ops->fsync(meta_guard.get());
        if (!synced) {
            const fdb_status status =
                    to_fdb_status(synced.error(), FDB_RESULT_FSYNC_FAIL);
            fdb_log(nullptr,
                    status,
                    "Error status code: {}, Failed to perform a sync in the "
                    "meta file '{}', errno_message: {}",
                    status,
                    metafile,
                    synced.error().message());
            return status;
        }
    } else {
        return FDB_RESULT_OPEN_FAIL;
    }

    return FDB_RESULT_SUCCESS;
}

void Compactor::switch_file(FileMgr* old_file,
                            FileMgr* new_file,
                            ErrLogCallback* log_callback) {
    CompactorMeta meta;

    std::unique_lock<std::mutex> guard(mutex);
    auto it = openfiles.find(old_file->filename);
    if (it != openfiles.end()) {
        char metafile[MAX_FNAMELEN];
        fdb_compaction_mode_t comp_mode;

        // Rename the element (the compactor thread may refer to it, so it
        // must be moved rather than recreated)
        auto node = openfiles.extract(it);
        node.key() = new_file->filename;
        auto* elem = node.mapped().get();
        elem->file = new_file;
        elem->register_count = 1;
        elem->daemon_compact_in_progress = false;
        // clear compaction flag
        elem->compaction_flag = false;
        // As this function is invoked at the end of compaction, set the compaction
        // timestamp to the current time.
        elem->last_compaction_timestamp = std::chrono::steady_clock::now();
        auto inserted = openfiles.insert(std::move(node));
        if (!inserted.inserted) {
            // The new file is already registered (not expected). Like the
            // AVL tree used before, keep the existing entry, but don't free
            // the element as the compactor thread may still refer to it.
            (void)inserted.node.mapped().release();
        }
        comp_mode = elem->config.compaction_mode;
        guard.unlock(); // Releasing the lock here should be OK as we don't
                        // expect more than one compaction task completion
                        // for the same file.

        if (comp_mode == FDB_COMPACTION_AUTO) {
            _compactor_convert_dbfile_to_metafile(new_file->filename.c_str(),
                                                  metafile);
            _strcpy_fname(meta.filename, new_file->filename.c_str());
            _compactor_store_metafile(metafile, &meta, log_callback);
        }
    } else {
        guard.unlock();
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

/**
 * Call a function for each file in the directory of the given file whose
 * name starts with "<name of the file>." (i.e. all versions of the file in
 * auto compaction mode, and its metafile).
 *
 * @param filename The (virtual) name of the file, possibly with a path
 * @param callback Called with the path and the part of the name after the
 *                 prefix of each matching file. Returning false stops the
 *                 iteration.
 */
template <typename Callback>
static void _compactor_for_each_version(const char* filename,
                                        Callback&& callback) {
    const std::filesystem::path path(filename);
    std::filesystem::path dir = path.parent_path();
    if (dir.empty()) {
        dir = ".";
    }
    const std::string prefix = path.filename().string() + ".";

    // Use the std::error_code overloads, as exceptions must not propagate
    // out through the C API (a directory which can't be read is treated as
    // an empty directory).
    std::error_code ec;
    for (std::filesystem::directory_iterator it(dir, ec), end; !ec && it != end;
         it.increment(ec)) {
        const std::string name = it->path().filename().string();
        if (name.starts_with(prefix)) {
            if (!callback(it->path(),
                          std::string_view(name).substr(prefix.size()))) {
                return;
            }
        }
    }
}

/**
 * Find the highest compaction number of the files named "<filename>.<n>".
 *
 * @param filename The (virtual) name of the file, possibly with a path
 * @return The highest compaction number, or -1 if there is no such file
 */
static int _compactor_find_max_compaction_no(const char* filename) {
    int max_compaction_no = -1;
    _compactor_for_each_version(
            filename,
            [&max_compaction_no](const std::filesystem::path&,
                                 std::string_view suffix) {
                int compaction_no = -1;
                sscanf(std::string(suffix).c_str(), "%d", &compaction_no);
                max_compaction_no = std::max(max_compaction_no, compaction_no);
                return true;
            });
    return max_compaction_no;
}

fdb_status compactor_get_actual_filename(const char* filename,
                                         char* actual_filename,
                                         fdb_compaction_mode_t comp_mode,
                                         ErrLogCallback* log_callback) {
    char ret_name[MAX_FNAMELEN];
    fdb_status fs = FDB_RESULT_SUCCESS;
    CompactorMeta meta, *meta_ptr;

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
            !FileMgr::is_removal_pending(filename) &&
            Compactor::instance().is_file_removed(filename)) {
            strcpy(actual_filename, filename);
            return FDB_RESULT_SUCCESS;
        }

        // error handling .. scan the directory for "<filename>.<n>"
        const int max_compaction_no =
                _compactor_find_max_compaction_no(filename);

        if (max_compaction_no < 0) {
            if (comp_mode == FDB_COMPACTION_AUTO) {
                // DB files with a revision number are not found.
                // initialize filename to '[filename].0'
                const auto resolved = fmt::format("{}.0", filename);
                strcpy(actual_filename, resolved.c_str());
                return fs;
            }
            // Manual compaction mode.
            // Simply use the file name passed to this function.
            strcpy(actual_filename, filename);
            return FDB_RESULT_SUCCESS;
        }
        // return the file that has the largest compaction number
        const auto resolved = fmt::format("{}.{}", filename, max_compaction_no);
        strcpy(actual_filename, resolved.c_str());
        return FDB_RESULT_SUCCESS;
    }
    // metadata is successfully read from the metafile .. just return the
    // filename
    _reconstruct_path(ret_name, (char*)filename, meta.filename);
    strcpy(actual_filename, ret_name);
    return FDB_RESULT_SUCCESS;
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

/**
 * Remove all versions of a file in auto compaction mode ("<filename>.<n>")
 * and its metafile.
 *
 * @param filename The (virtual) name of the file, possibly with a path
 * @return FDB_RESULT_SUCCESS, or FDB_RESULT_FILE_REMOVE_FAIL if a file
 *         couldn't be removed (the remaining files are then left as is)
 */
static fdb_status _compactor_search_n_destroy(const char* filename) {
    fdb_status fs = FDB_RESULT_SUCCESS;
    _compactor_for_each_version(
            filename,
            [&fs](const std::filesystem::path& path, std::string_view) {
                std::error_code ec;
                if (!std::filesystem::remove(path, ec)) {
                    fs = FDB_RESULT_FILE_REMOVE_FAIL;
                    return false;
                }
                return true;
            });
    return fs;
}

fdb_status Compactor::destroy_file(const char* filename, fdb_config* config) {
    fdb_status status = FDB_RESULT_SUCCESS;
    CompactorConfig c_config;

    // All versions of the file are named "<filename>.<revnum>"
    const std::string prefix = std::string(filename) + ".";

    c_config.sleep_duration = config->compactor_sleep_duration;
    c_config.num_threads = config->num_compactor_threads;
    init(c_config);

    std::unique_lock<std::mutex> guard(mutex);
    // Look for any version of the file
    auto it = openfiles.lower_bound(prefix);
    if (it != openfiles.end() && it->first.starts_with(prefix)) {
        // if no handle refers this file
        if (it->second->daemon_compact_in_progress) {
            // This file is waiting for compaction by compactor
            // Return a temporary failure, user must retry after sometime
            status = FDB_RESULT_IN_USE_BY_COMPACTOR;
        } else { // File handle not closed, fail operation
            status = FDB_RESULT_FILE_IS_BUSY;
        }
    }

    guard.unlock(); // Releasing the lock here should be OK as file
                    // deletions doesn't require strict synchronization.
    if (status == FDB_RESULT_SUCCESS) {
        status = _compactor_search_n_destroy(filename);
    }

    return status;
}
