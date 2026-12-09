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

#include "btree.h"
#include "btree_var_kv_ops.h"
#include "btreeblock.h"
#include "common.h"
#include "compactor.h"
#include "configuration.h"
#include "docio.h"
#include "fdb_internal.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "hbtrie.h"
#include "internal_types.h"
#include "libforestdb/forestdb.h"
#include "wal.h"

#include <fcntl.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>

#if !defined(WIN32) && !defined(_WIN32)
#include <unistd.h>
#endif

inline int is_subblock(bid_t subbid) {
    uint8_t flag;
    flag = (subbid >> (8 * (sizeof(bid_t)-2))) & 0x00ff;
    return flag;
}

inline void subbid2bid(bid_t subbid,
                       size_t* subblock_no,
                       size_t* idx,
                       bid_t* bid) {
    uint8_t flag;
    flag = (subbid >> (8 * (sizeof(bid_t)-2))) & 0x00ff;
    *subblock_no = flag >> 5;
    // to distinguish subblock_no==0 to non-subblock
    *subblock_no -= 1;
    *idx = flag & (0x20 - 0x01);
    *bid = ((bid_t)(subbid << 16)) >> 16;
}

int _kvs_cmp_name_fdb_dump(const KvsNode& aa, const KvsNode& bb);
void print_header(fdb_kvs_handle *db);
