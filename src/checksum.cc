/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2015 Couchbase, Inc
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

/*
 * Checksum abstraction functions.
 *
 * ForestDB writes and verifies all checksums with the bundled software
 * crc_mode_e::CRC32 (utils/crc32.cc). This module provides an API for checking
 * and creating checksums based upon the callers crc_mode.
 */

#include "checksum.h"
#include "crc32.h"

#include <cassert>

/*
 * Get a checksum of buf for buf_len bytes.
 *
 * mode = UNKNOWN is an invalid input (triggers assert).
 */
uint32_t get_checksum(const uint8_t* buf,
                      size_t buf_len,
                      uint32_t pre,
                      crc_mode_e mode) {
    assert(mode == crc_mode_e::CRC32);
    return crc32_8((void*)buf, buf_len, pre);
}

/*
 * Get a checksum of buf for buf_len bytes.
 *
 * The pre value is set to 0.
 *
 * mode = UNKNOWN is an invalid input (triggers assert).
 */
uint32_t get_checksum(const uint8_t* buf,
                      size_t buf_len,
                      crc_mode_e mode) {
    return get_checksum(buf, buf_len, 0, mode);
}

/*
 * Perform an integrity check of buf for buf_len bytes.
 *
 * A checksum of buf is created and compared against checksum argument.
 *
 * mode = UNKNOWN is an acceptable input. All modes are tried before failing.
 *
 * Returns true success (checksums match), false for failure.
 */
bool perform_integrity_check(const uint8_t* buf,
                             size_t buf_len,
                             uint32_t checksum,
                             crc_mode_e) {
    return checksum == crc32_8((void*)buf, buf_len, 0);
}

/*
 * Detect the CRC mode by performing an integrity check against the
 * CRC function ForestDB files are written with.
 *
 * Returns true if a match is found and sets mode to the correct mode.
 * Returns false if no match and sets mode to crc_mode_e::CRC_UNKNOWN.
 */
bool detect_and_check_crc(const uint8_t* buf,
                          size_t buf_len,
                          uint32_t checksum,
                          crc_mode_e* mode) {
    *mode = crc_mode_e::CRC_UNKNOWN;
    if (perform_integrity_check(buf, buf_len, checksum, crc_mode_e::CRC32)) {
        *mode = crc_mode_e::CRC32;
        return true;
    }

    return false;
}
