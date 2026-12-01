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
#include <stdint.h>
#include <fcntl.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>

#include "filemgr.h"
#include "filemgr_ops.h"

#if defined(WIN32) || defined(_WIN32)
#include <windows.h>
#include <io.h>

namespace {

HANDLE handle_to_win(int fd) {
    return (HANDLE)_get_osfhandle(fd);
}

/** Get the error of the last failed C runtime call (errno). */
std::error_code last_crt_error() {
    return {errno, std::generic_category()};
}

/** Get the error of the last failed Win32 call (GetLastError()). */
std::error_code last_win32_error() {
    return {static_cast<int>(GetLastError()), std::system_category()};
}

/** Get an OVERLAPPED which specifies the given file offset. */
OVERLAPPED make_overlapped(cs_off_t offset) {
    OVERLAPPED overlapped;
    memset(&overlapped, 0, sizeof(overlapped));
    overlapped.Offset = offset & 0xFFFFFFFF;
    overlapped.OffsetHigh = ((uint64_t)offset >> 32) & 0x7FFFFFFF;
    return overlapped;
}

/** The file operations for Windows. */
class WindowsFileOps final : public FileOps {
public:
    std::expected<int, std::error_code> open(const char* pathname,
                                             int flags,
                                             mode_t mode) override {
        const int fd = ::_open(pathname, flags, static_cast<int>(mode));
        if (fd == -1) {
            return std::unexpected(last_crt_error());
        }
        return fd;
    }

    std::expected<size_t, std::error_code> pwrite(int fd,
                                                  const void* buf,
                                                  size_t count,
                                                  cs_off_t offset) override {
        OVERLAPPED overlapped = make_overlapped(offset);
        DWORD byteswritten;
        if (!WriteFile(handle_to_win(fd),
                       buf,
                       static_cast<DWORD>(count),
                       &byteswritten,
                       &overlapped)) {
            return std::unexpected(last_win32_error());
        }
        return static_cast<size_t>(byteswritten);
    }

    std::expected<size_t, std::error_code> pread(int fd,
                                                 void* buf,
                                                 size_t count,
                                                 cs_off_t offset) override {
        OVERLAPPED overlapped = make_overlapped(offset);
        DWORD bytesread;
        if (!ReadFile(handle_to_win(fd),
                      buf,
                      static_cast<DWORD>(count),
                      &bytesread,
                      &overlapped)) {
            return std::unexpected(last_win32_error());
        }
        return static_cast<size_t>(bytesread);
    }

    std::expected<void, std::error_code> close(int fd) override {
        if (fd == -1) {
            return {};
        }
        if (::_close(fd) == -1) {
            return std::unexpected(last_crt_error());
        }
        return {};
    }

    std::expected<cs_off_t, std::error_code> goto_eof(int fd) override {
        const cs_off_t rv = ::_lseeki64(fd, 0, SEEK_END);
        if (rv == -1) {
            return std::unexpected(last_crt_error());
        }
        return rv;
    }

    std::expected<cs_off_t, std::error_code> file_size(
            const char* filename) override {
        struct _stat64 st;
        if (::_stat64(filename, &st) == -1) {
            return std::unexpected(last_crt_error());
        }
        return st.st_size;
    }

    std::expected<void, std::error_code> fdatasync(int fd) override {
        return fsync(fd);
    }

    std::expected<void, std::error_code> fsync(int fd) override {
        if (!FlushFileBuffers(handle_to_win(fd))) {
            return std::unexpected(last_win32_error());
        }
        return {};
    }
};

} // namespace

FileOps& get_platform_file_ops() {
    static WindowsFileOps ops;
    return ops;
}

#endif
