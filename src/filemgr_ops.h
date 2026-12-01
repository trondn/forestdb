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

#pragma once

#include "arch.h"
#include "libforestdb/fdb_errors.h"
#include "libforestdb/fdb_types.h"

#include <expected>
#include <system_error>

/**
 * The file operations used by the file manager.
 *
 * Every operation returns its result, or the error reported by the
 * operating system (errno or GetLastError()) as a std::error_code, which
 * also provides the error message. to_fdb_status() maps the error to the
 * fdb_status reported by the ForestDB API.
 *
 * get_platform_file_ops() provides the implementation for the current
 * platform. Tests can install their own implementation with
 * set_filemgr_ops() (see ForwardingFileOps in
 * tests/anomaly/filemgr_anomalous_ops.h, which forwards all operations and
 * lets a test override the ones it wants to fail).
 */
class FileOps {
public:
    virtual ~FileOps() = default;

    /**
     * Open a file.
     *
     * @param pathname The name of the file to open.
     * @param flags The open flags (O_CREAT, O_RDWR, ...).
     * @param mode The permissions to use when the file is created.
     * @return The file descriptor.
     */
    virtual std::expected<int, std::error_code> open(const char* pathname,
                                                     int flags,
                                                     mode_t mode) = 0;

    /**
     * Write to a file at the given offset.
     *
     * @return The number of bytes written.
     */
    virtual std::expected<size_t, std::error_code> pwrite(int fd,
                                                          const void* buf,
                                                          size_t count,
                                                          cs_off_t offset) = 0;

    /**
     * Read from a file at the given offset.
     *
     * @return The number of bytes read.
     */
    virtual std::expected<size_t, std::error_code> pread(int fd,
                                                         void* buf,
                                                         size_t count,
                                                         cs_off_t offset) = 0;

    /**
     * Close a file. Closing -1 does nothing.
     */
    virtual std::expected<void, std::error_code> close(int fd) = 0;

    /**
     * Move the file position to the end of the file.
     *
     * @return The size of the file.
     */
    virtual std::expected<cs_off_t, std::error_code> goto_eof(int fd) = 0;

    /**
     * Get the size of a file.
     *
     * @return The size of the file.
     */
    virtual std::expected<cs_off_t, std::error_code> file_size(
            const char* filename) = 0;

    /**
     * Flush the data of a file to disk.
     */
    virtual std::expected<void, std::error_code> fdatasync(int fd) = 0;

    /**
     * Flush the data and the metadata of a file to disk.
     */
    virtual std::expected<void, std::error_code> fsync(int fd) = 0;
};

/**
 * Map an error from the file operations to the fdb_status reported by the
 * ForestDB API.
 *
 * @param error The error reported by the operation.
 * @param default_status The status to use if there is no specific status
 *                       for the error (e.g. FDB_RESULT_READ_FAIL).
 */
fdb_status to_fdb_status(const std::error_code& error,
                         fdb_status default_status);

/**
 * Get the file operations for the current platform.
 */
FileOps& get_platform_file_ops();

/**
 * Get the file operations to use: the ones installed with set_filemgr_ops(),
 * or the ones for the current platform.
 */
FileOps* get_filemgr_ops();

/**
 * Install the file operations to be returned by get_filemgr_ops(), for
 * testing. Files keep using the operations they were opened with.
 *
 * @param ops The file operations to use, or nullptr to use the ones for the
 *            current platform. The object must outlive its use.
 */
void set_filemgr_ops(FileOps* ops);
