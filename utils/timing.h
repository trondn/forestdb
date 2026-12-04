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

#include "libforestdb/fdb_types.h"

#include <stdlib.h>

using ts_nsec = int64_t;
static constexpr ts_nsec ERR_NS = 0xFFFFFFFF;
ts_nsec get_monotonic_ts();
ts_nsec ts_diff(ts_nsec start, ts_nsec end);
ts_nsec timed_fdb_iterator_init(fdb_kvs_handle *kv, fdb_iterator **it);
ts_nsec timed_fdb_iterator_get(fdb_iterator *it, fdb_doc **doc);
ts_nsec timed_fdb_iterator_next(fdb_iterator *it);
ts_nsec timed_fdb_iterator_close(fdb_iterator *it);
