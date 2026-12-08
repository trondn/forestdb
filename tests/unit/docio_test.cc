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

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <array>

#include "docio.h"
#include "filemgr.h"
#include "filemgr_ops.h"
#include "test.h"

uint32_t _set_doc(DocioObject* doc, char* key, char* meta, char* body) {
    strcpy((char*)doc->key, key);
    doc->length.keylen = strlen((char*)doc->key) + 1;
    strcpy((char*)doc->meta, meta);
    doc->length.metalen = strlen((char*)doc->meta) + 1;
    strcpy((char*)doc->body, body);
    doc->length.bodylen = strlen((char*)doc->body) + 1;

    return sizeof(DocioLength) + doc->length.keylen + doc->length.metalen +
           doc->length.bodylen;
}

void basic_test()
{
    TEST_INIT();

    uint64_t offset;
    uint32_t docsize;
    int blocksize = 128;
    struct filemgr *file;
    char keybuf[1024];
    char metabuf[1024];
    char bodybuf[4096];
    DocioObject doc;
    struct FileMgrConfig config;
    char *fname = (char *) "./docio_testfile";

    doc.key = (void*)keybuf;
    doc.meta = (void*)metabuf;
    doc.body = (void*)bodybuf;

    config = FileMgrConfig{};
    config.blocksize = blocksize;
    config.ncacheblock = 1024;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;
    remove_path("docio_testfile");
    file = filemgr::open(fname, get_filemgr_ops(), &config, nullptr).value();
    auto handle_owner = DocioHandle::create(file, false).value();
    auto& handle = *handle_owner;

    docsize = _set_doc(&doc, (char *) "this_is_key", (char *) "this_is_metadata",
                       (char *) "this_is_body_lawiefjaawleif");
    (void)docsize;
    offset = handle.append_doc(&doc, 0);
    (void)offset;
    DBG("docsize %d written at %" _F64 "\n", docsize, offset);

    docsize = _set_doc(&doc, (char *) "this_is_key2", (char *) "this_is_metadata2",
                       (char *) "hello_world");
    (void)docsize;
    offset = handle.append_doc(&doc, 0);
    (void)offset;
    DBG("docsize %d written at %" _F64 "\n", docsize, offset);

    docsize = _set_doc(&doc, (char *) "key3", (char *) "a", (char *) "b");
    (void)docsize;
    offset = handle.append_doc(&doc, 0);
    (void)offset;
    DBG("docsize %d written at %" _F64 "\n", docsize, offset);

    docsize = _set_doc(&doc, (char *) "key4", (char *) "a", (char *) "b");
    (void)docsize;
    offset = handle.append_doc(&doc, 0);
    (void)offset;
    DBG("docsize %d written at %" _F64 "\n", docsize, offset);

    docsize = _set_doc(&doc, (char *) "key5", (char *) "a", (char *) "b");
    (void)docsize;
    offset = handle.append_doc(&doc, 0);
    (void)offset;
    DBG("docsize %d written at %" _F64 "\n", docsize, offset);

    doc.length.keylen = 1;
    doc.length.metalen = 1;
    doc.length.bodylen = 190;
    docsize = 12 + 182;
    (void)docsize;
    offset = handle.append_doc(&doc, 0);
    (void)offset;
    DBG("docsize %d written at %" _F64 "\n", docsize, offset);

    keylen_t keylen;
    handle.read_doc_key(81, &keylen, (void*)keybuf);
    DBG("keylen %d %s\n", keylen, keybuf);

    file->commit(true, nullptr);
    file->close(true, nullptr, nullptr);

    TEST_RESULT("basic test");
}

/**
 * Verify that filemgr::actual_stale_regions() splits a document which
 * spans multiple (non-consecutive capable) blocks into one region per
 * block, and returns no regions for an empty range.
 */
void actual_stale_regions_test() {
    TEST_INIT();

    const size_t blocksize = 128;
    std::array<char, 1024> keybuf{};
    std::array<char, 1024> metabuf{};
    std::array<char, 4096> bodybuf{};
    DocioObject doc;
    doc.key = keybuf.data();
    doc.meta = metabuf.data();
    doc.body = bodybuf.data();

    FileMgrConfig config{};
    config.blocksize = blocksize;
    config.ncacheblock = 1024;
    config.options = FILEMGR_CREATE;
    config.num_wal_shards = 8;
    remove_path("docio_stale_regions_testfile");
    auto* file = filemgr::open((char*)"./docio_stale_regions_testfile",
                               get_filemgr_ops(),
                               &config,
                               nullptr)
                         .value();
    auto handle_owner = DocioHandle::create(file, false).value();
    auto& handle = *handle_owner;

    // A document much larger than a block, so that it spans many blocks.
    _set_doc(&doc, (char*)"key", (char*)"meta", (char*)"body");
    std::fill_n(bodybuf.begin(), 1000, 'x');
    bodybuf[1000] = '\0';
    doc.length.bodylen = 1001;
    const uint64_t offset = handle.append_doc(&doc, 0);
    TEST_CHK(offset != BLK_NOT_FOUND);

    // Only the regions covering 'length' bytes from 'offset' are returned,
    // so any length up to the size of the document can be used.
    const size_t length = sizeof(DocioLength) + doc.length.keylen +
                          doc.length.metalen + doc.length.bodylen;
    const auto regions = file->actual_stale_regions(offset, length);

    TEST_CHK(regions.size() > 1);
    TEST_CHK(regions.front().pos == offset);

    size_t data_size = 0;
    for (size_t idx = 0; idx < regions.size(); ++idx) {
        const auto& region = regions[idx];
        const uint64_t block_offset = region.pos % blocksize;
        TEST_CHK(region.len > 0);
        // Each region lies within a single block
        TEST_CHK(region.pos / blocksize ==
                 (region.pos + region.len - 1) / blocksize);
        if (idx > 0) {
            // ... and all but the first start at the beginning of a block
            TEST_CHK(block_offset == 0);
        }
        if (idx + 1 < regions.size()) {
            // All but the last extend to the end of the block (including
            // the block metadata)
            TEST_CHK(block_offset + region.len == blocksize);
        }
        data_size += std::min<size_t>(
                region.len, blocksize - DOCBLK_META_SIZE - block_offset);
    }
    // The regions cover exactly 'length' bytes of document data
    TEST_CHK(data_size == length);

    // An empty range has no stale regions
    TEST_CHK(file->actual_stale_regions(offset, 0).empty());

    file->commit(true, nullptr);
    file->close(true, nullptr, nullptr);

    TEST_RESULT("actual stale regions test");
}

int main()
{
    enter_test_directory("docio_test");

    basic_test();
    actual_stale_regions_test();

    return 0;
}
