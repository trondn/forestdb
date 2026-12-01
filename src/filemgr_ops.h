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

#ifndef _JSAHN_FILEMGR_OPS
#define _JSAHN_FILEMGR_OPS

#include "libforestdb/fdb_types.h"
#include "arch.h"

/**
 * The file operations used by the file manager.
 *
 * The anomaly tests (tests/anomaly/filemgr_anomalous_ops.{h,cc}) wrap
 * every operation to inject failures. When an operation is added, a
 * matching callback must be added to struct anomalous_callbacks (and to
 * default_callbacks) and a wrapper to anomalous_ops. They are initialized
 * by position, so a missing entry leaves a null function pointer.
 */
struct filemgr_ops {
    int (*open)(const char *pathname, int flags, mode_t mode);
    ssize_t (*pwrite)(int fd, void *buf, size_t count, cs_off_t offset);
    ssize_t (*pread)(int fd, void *buf, size_t count, cs_off_t offset);
    int (*close)(int fd);
    cs_off_t (*goto_eof)(int fd);
    cs_off_t (*file_size)(const char *filename);
    int (*fdatasync)(int fd);
    int (*fsync)(int fd);
    void (*get_errno_str)(char *buf, size_t size);
};

struct filemgr_ops * get_filemgr_ops();

#endif
