/*
 *     Copyright 2026-Present Couchbase, Inc.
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

#include <libforestdb/fdb_errors.h>
#include <libforestdb/fdb_types.h>
#include <libforestdb/forestdb.h>

#include <stddef.h>

int main(void) {
    fdb_config config = fdb_get_default_config();
    const char* version = fdb_get_lib_version();
    const char* msg = fdb_error_msg(FDB_RESULT_SUCCESS);

    if (config.chunksize == 0 || version == NULL || msg == NULL) {
        return 1;
    }

    return 0;
}
