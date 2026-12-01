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

#include "filemgr_ops.h"

/**
 * File operations which forward every call to another implementation
 * (the platform's file operations by default).
 *
 * Tests inject failures and delays by subclassing it and overriding the
 * operations they want to change, and install it with ScopedFileOps.
 */
class ForwardingFileOps : public FileOps {
public:
    explicit ForwardingFileOps(FileOps& next = get_platform_file_ops())
        : next(next) {
    }

    std::expected<int, std::error_code> open(const char* pathname,
                                             int flags,
                                             mode_t mode) override {
        return next.open(pathname, flags, mode);
    }
    std::expected<size_t, std::error_code> pwrite(int fd,
                                                  const void* buf,
                                                  size_t count,
                                                  cs_off_t offset) override {
        return next.pwrite(fd, buf, count, offset);
    }
    std::expected<size_t, std::error_code> pread(int fd,
                                                 void* buf,
                                                 size_t count,
                                                 cs_off_t offset) override {
        return next.pread(fd, buf, count, offset);
    }
    std::expected<void, std::error_code> close(int fd) override {
        return next.close(fd);
    }
    std::expected<cs_off_t, std::error_code> goto_eof(int fd) override {
        return next.goto_eof(fd);
    }
    std::expected<cs_off_t, std::error_code> file_size(
            const char* filename) override {
        return next.file_size(filename);
    }
    std::expected<void, std::error_code> fdatasync(int fd) override {
        return next.fdatasync(fd);
    }
    std::expected<void, std::error_code> fsync(int fd) override {
        return next.fsync(fd);
    }

protected:
    /** The implementation the calls are forwarded to. */
    FileOps& next;
};

/**
 * Install file operations (with set_filemgr_ops()) for the lifetime of the
 * object, and restore the platform's file operations when it goes out of
 * scope. Files must be closed (fdb_shutdown()) before that.
 */
class ScopedFileOps {
public:
    explicit ScopedFileOps(FileOps& ops) {
        set_filemgr_ops(&ops);
    }
    ~ScopedFileOps() {
        set_filemgr_ops(nullptr);
    }
    ScopedFileOps(const ScopedFileOps&) = delete;
    ScopedFileOps& operator=(const ScopedFileOps&) = delete;
};
