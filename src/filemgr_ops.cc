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
#include "filemgr.h"

#include <atomic>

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
