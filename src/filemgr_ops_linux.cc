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

#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>
#include <stdint.h>
#include <fcntl.h>
#include <stdio.h>
#include <errno.h>
#include <string.h>

#include "filemgr.h"
#include "filemgr_ops.h"

#if !defined(WIN32) && !defined(_WIN32)

namespace {

/** Get the error of the last failed system call (errno). */
std::error_code last_error() {
    return {errno, std::system_category()};
}

/**
 * The file operations for Linux and macOS. The system calls are called with
 * :: as the member functions have the same names.
 */
class PosixFileOps final : public FileOps {
public:
    std::expected<int, std::error_code> open(const char* pathname,
                                             int flags,
                                             mode_t mode) override {
        int fd;
        do {
            fd = ::open(pathname, flags | O_LARGEFILE, mode);
        } while (fd == -1 && errno == EINTR);
        if (fd == -1) {
            return std::unexpected(last_error());
        }
        return fd;
    }

    std::expected<size_t, std::error_code> pwrite(int fd,
                                                  const void* buf,
                                                  size_t count,
                                                  cs_off_t offset) override {
        ssize_t rv;
        do {
            rv = ::pwrite(fd, buf, count, offset);
        } while (rv == -1 && errno == EINTR);
        if (rv == -1) {
            return std::unexpected(last_error());
        }
        return static_cast<size_t>(rv);
    }

    std::expected<size_t, std::error_code> pread(int fd,
                                                 void* buf,
                                                 size_t count,
                                                 cs_off_t offset) override {
        ssize_t rv;
        do {
            rv = ::pread(fd, buf, count, offset);
        } while (rv == -1 && errno == EINTR);
        if (rv == -1) {
            return std::unexpected(last_error());
        }
        return static_cast<size_t>(rv);
    }

    std::expected<void, std::error_code> close(int fd) override {
        if (fd == -1) {
            return {};
        }
        int rv;
        do {
            rv = ::close(fd);
        } while (rv == -1 && errno == EINTR);
        if (rv == -1) {
            return std::unexpected(last_error());
        }
        return {};
    }

    std::expected<cs_off_t, std::error_code> goto_eof(int fd) override {
        const cs_off_t rv = ::lseek(fd, 0, SEEK_END);
        if (rv == -1) {
            return std::unexpected(last_error());
        }
        return rv;
    }

    std::expected<cs_off_t, std::error_code> file_size(
            const char* filename) override {
        struct stat st;
        if (::stat(filename, &st) == -1) {
            return std::unexpected(last_error());
        }
        return st.st_size;
    }

    std::expected<void, std::error_code> fdatasync(int fd) override {
#ifdef __linux__
        int rv;
        do {
            rv = ::fdatasync(fd);
        } while (rv == -1 && errno == EINTR);
        if (rv == -1) {
            return std::unexpected(last_error());
        }
        return {};
#else
        return fsync(fd);
#endif
    }

    std::expected<void, std::error_code> fsync(int fd) override {
        int rv;
        do {
            rv = ::fsync(fd);
        } while (rv == -1 && errno == EINTR);
        if (rv == -1) {
            return std::unexpected(last_error());
        }
        return {};
    }
};

} // namespace

FileOps& get_platform_file_ops() {
    static PosixFileOps ops;
    return ops;
}

#endif
