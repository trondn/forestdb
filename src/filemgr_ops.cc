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

#include "filemgr_ops.h"

#include <atomic>
#include <cerrno>

/**
 * Convert an errno value to the corresponding fdb_status value.
 *
 * @param errno_value The errno value.
 * @param default_status The status to return if there is no corresponding
 *        fdb_status value for the errno value.
 * @return The fdb_status value corresponding to the errno value.
 */
static fdb_status convert_errno_to_fdb_status(int errno_value,
                                              fdb_status default_status) {
    switch (errno_value) {
    case EACCES:
        return FDB_RESULT_EACCESS;
    case EEXIST:
        return FDB_RESULT_EEXIST;
    case EFAULT:
        return FDB_RESULT_EFAULT;
    case EFBIG:
        return FDB_RESULT_EFBIG;
    case EINVAL:
        return FDB_RESULT_EINVAL;
    case EISDIR:
        return FDB_RESULT_EISDIR;
    case ELOOP:
        return FDB_RESULT_ELOOP;
    case EMFILE:
        return FDB_RESULT_EMFILE;
    case ENAMETOOLONG:
        return FDB_RESULT_ENAMETOOLONG;
    case ENFILE:
        return FDB_RESULT_ENFILE;
    case ENODEV:
        return FDB_RESULT_ENODEV;
    case ENOENT:
        return FDB_RESULT_NO_SUCH_FILE;
    case ENOMEM:
        return FDB_RESULT_ENOMEM;
    case ENOSPC:
        return FDB_RESULT_ENOSPC;
    case ENOTDIR:
        return FDB_RESULT_ENOTDIR;
    case ENXIO:
        return FDB_RESULT_ENXIO;
    case EOPNOTSUPP:
        return FDB_RESULT_EOPNOTSUPP;
    case EOVERFLOW:
        return FDB_RESULT_EOVERFLOW;
    case EPERM:
        return FDB_RESULT_EPERM;
    case EROFS:
        return FDB_RESULT_EROFS;
    case EBADF:
        return FDB_RESULT_EBADF;
    case EIO:
        return FDB_RESULT_EIO;
    case ENOBUFS:
        return FDB_RESULT_ENOBUFS;
    case EAGAIN:
        return FDB_RESULT_EAGAIN;

    default:
        return default_status;
    }
}

fdb_status to_fdb_status(const std::error_code& error,
                         fdb_status default_status) {
    // Map the error to the portable errno value (e.g. ERROR_DISK_FULL on
    // Windows maps to ENOSPC)
    const auto condition = error.default_error_condition();
    if (condition.category() == std::generic_category()) {
        return convert_errno_to_fdb_status(condition.value(), default_status);
    }
    return default_status;
}

/** File operations installed with set_filemgr_ops(), if any. */
static std::atomic<FileOps*> installed_file_ops{nullptr};

FileOps* get_filemgr_ops() {
    FileOps* ops = installed_file_ops.load();
    if (ops) {
        return ops;
    }
    return &get_platform_file_ops();
}

void set_filemgr_ops(FileOps* ops) {
    installed_file_ops.store(ops);
}
