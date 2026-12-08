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

#pragma once

#include "internal_types.h"

#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

struct CompactorConfig {
    size_t sleep_duration;
    size_t num_threads;
};

/**
 * The compaction daemon. It keeps track of the files opened by ForestDB and
 * of the old files waiting to be removed, and runs the threads which
 * compact the files in auto compaction mode when their compaction
 * threshold is reached, and remove the old files.
 *
 * There is a single instance, which is never destroyed: an application may
 * exit without (successfully) shutting ForestDB down, and then the compactor
 * threads still run (and use the instance) while static objects are
 * destroyed. Destroying a running std::thread terminates the process, and
 * destroying a condition variable which threads wait on may hang.
 */
class Compactor {
public:
    /** Get the compactor (created on first use and never destroyed). */
    static Compactor& instance();

    /**
     * Start the compactor threads, unless the compactor is already running.
     *
     * @param config The sleep duration and the number of threads
     */
    void init(const CompactorConfig& config);

    /**
     * Stop the compactor threads and forget all files, removing the files
     * which are pending removal.
     */
    void shutdown();

    /**
     * Register a file opened by ForestDB (or count another registration of
     * an already registered file).
     *
     * @param file The file
     * @param config The configuration the file is opened with
     * @param log_callback The error log callback of the file
     * @return FDB_RESULT_SUCCESS, or the error storing the metafile
     */
    fdb_status register_file(FileMgr* file,
                             fdb_config* config,
                             ErrLogCallback* log_callback);

    /**
     * Release a registration of a file, forgetting the file when it was the
     * last one.
     */
    void deregister_file(FileMgr* file);

    /**
     * Register an old file which should be removed by the compactor threads
     * (once nothing uses it).
     *
     * @param file The file (which the compactor takes ownership of)
     * @param log_callback The error log callback of the file
     * @return FDB_RESULT_SUCCESS
     */
    fdb_status register_file_removing(std::unique_ptr<FileMgr> file,
                                      ErrLogCallback* log_callback);

    /**
     * Check if the background removal of a file is done.
     *
     * @param filename The name of the file
     * @return true if the compactor doesn't know about the file (anymore)
     */
    bool is_file_removed(std::string_view filename);

    /**
     * Replace a file which has been compacted by the file it was compacted
     * to.
     */
    void switch_file(FileMgr* old_file,
                     FileMgr* new_file,
                     ErrLogCallback* log_callback);

    /**
     * Set the compaction flag of a file (which prevents other compactions
     * of the file).
     *
     * @param file The file
     * @param flag The value to set
     * @return true if the flag was changed, false if it already had the
     *         given value or the file isn't registered
     */
    bool switch_compaction_flag(FileMgr* file, bool flag);

    /** Set the compaction threshold of a file. */
    void change_threshold(FileMgr* file, size_t new_threshold);

    /**
     * Set the daemon compaction interval for a given file.
     *
     * @param file Pointer to the file manager instance
     * @param interval Daemon compaction interval to be set
     * @return FDB_RESULT_SUCCESS upon successful interval change, or
     *         FDB_RESULT_INVALID_ARGS if the file isn't registered
     */
    fdb_status set_compaction_interval(FileMgr* file, size_t interval);

    /**
     * Remove all versions of a file in auto compaction mode
     * ("<filename>.<n>").
     *
     * @param filename The (virtual) name of the file
     * @param config The configuration (used to start the compactor)
     * @return FDB_RESULT_SUCCESS, or the reason the files can't be removed
     */
    fdb_status destroy_file(const char* filename, fdb_config* config);

private:
    struct OpenFile;
    /**
     * The files known to the compactor, keyed (and sorted) by filename.
     * std::less<> allows lookups with a std::string_view.
     */
    using OpenFilesMap =
            std::map<std::string, std::unique_ptr<OpenFile>, std::less<>>;

    Compactor();
    /** Never called (see the class comment). */
    ~Compactor();

    /** The body of a compactor thread. */
    void run();

    /** Protects openfiles (and the elements in it). */
    std::mutex mutex;
    OpenFilesMap openfiles;
    /** The compactor threads (empty unless the compactor is running). */
    std::vector<std::thread> threads;
    /** Wakes the threads up (to terminate, or to remove a file). */
    std::mutex sync_mutex;
    std::condition_variable sync_cond;
    std::atomic<bool> initialized{false};
    std::atomic<bool> terminate{false};
    /**
     * The time the threads sleep before the first compaction, and the
     * default compaction interval of the files.
     */
    size_t sleep_duration;
};

void compactor_get_virtual_filename(const char *filename,
                                    char *virtual_filename);
fdb_status compactor_get_actual_filename(const char* filename,
                                         char* actual_filename,
                                         fdb_compaction_mode_t comp_mode,
                                         ErrLogCallback* log_callback);
/**
 * Get the name of the file the given file is compacted to: the name with
 * the next free compaction number ("[name].[n]").
 *
 * @param file the name of the file to compact
 * @return the name of the compacted file
 */
std::string compactor_get_next_filename(const char* file);
bool compactor_is_valid_mode(const char *filename, fdb_config *config);
