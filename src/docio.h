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

#pragma once

#include <expected>
#include <memory>

#include "common.h"
#include "filemgr.h"
#include "raii_utils.h"

using keylen_t = uint16_t;
using timestamp_t = uint32_t;

/** Flags stored in docio_length::flag (part of the on-disk format). */
constexpr uint8_t DOCIO_NORMAL = 0x00;
constexpr uint8_t DOCIO_COMPACT = 0x01;
constexpr uint8_t DOCIO_COMPRESSED = 0x02;
constexpr uint8_t DOCIO_DELETED = 0x04;
constexpr uint8_t DOCIO_TXN_DIRTY = 0x08;
constexpr uint8_t DOCIO_TXN_COMMITTED = 0x10;
/** A system document. */
constexpr uint8_t DOCIO_SYSTEM = 0x20;

/** The length header stored in front of every document in the file. */
struct docio_length {
    keylen_t keylen;
    uint16_t metalen;
    uint32_t bodylen;
    uint32_t bodylen_ondisk;
    uint8_t flag;
    uint8_t checksum;
};
static_assert(sizeof(docio_length) == 16,
              "docio_length is part of the on-disk format");

struct docio_object {
    docio_length length;
    timestamp_t timestamp;
    void* key;
    union {
        fdb_seqnum_t seqnum;
        uint64_t doc_offset;
    };
    void* meta;
    void* body;
};

struct docio_handle {
    docio_handle() = default;
    ~docio_handle() = default;
    docio_handle(const docio_handle&) = delete;
    docio_handle& operator=(const docio_handle&) = delete;

    /**
     * Create and initialize a new docio_handle.
     *
     * @param file File manager instance backing this handle.
     * @param compress_document_body Whether to compress document bodies.
     * @param log_callback Optional error logging callback.
     * @return Owning pointer to the initialized handle, or
     *         FDB_RESULT_ALLOC_FAIL.
     */
    static std::expected<std::unique_ptr<docio_handle>, fdb_status> create(
            filemgr* file,
            bool compress_document_body,
            err_log_callback* log_callback = nullptr);

    /**
     * Append a document to the file.
     *
     * @param doc the document to append
     * @param deleted non-zero if the document is a deletion
     * @return the file offset of the document, or BLK_NOT_FOUND on error
     */
    bid_t append_doc(docio_object* doc, uint8_t deleted);

    /**
     * Append a system document to the file.
     *
     * @param doc the document to append
     * @return the file offset of the document, or BLK_NOT_FOUND on error
     */
    bid_t append_doc_system(docio_object* doc);

    /**
     * Retrieve the length info of a KV item at a given file offset.
     *
     * @param length the docio_length instance to be populated
     * @param offset file offset to a KV item
     * @return FDB_RESULT_SUCCESS on success
     */
    fdb_status read_doc_length(docio_length* length, uint64_t offset);

    /**
     * Read a key and its length at a given file offset.
     *
     * @param offset file offset to a KV item
     * @param keylen the key length variable to populate
     * @param keybuf the key buffer to populate
     * @return FDB_RESULT_SUCCESS on success
     */
    fdb_status read_doc_key(uint64_t offset, keylen_t* keylen, void* keybuf);

    /**
     * Read a key and its metadata at a given file offset.
     *
     * @param offset file offset to a KV item
     * @param doc the docio_object instance to populate
     * @param read_on_cache_miss whether a disk read should be performed on
     *                           cache miss
     * @return the offset right after the key and its metadata on success,
     *         otherwise the corresponding error code
     */
    int64_t read_doc_key_meta(uint64_t offset,
                              docio_object* doc,
                              bool read_on_cache_miss);

    /**
     * Read a KV item at a given file offset.
     *
     * @param offset file offset to a KV item
     * @param doc the docio_object instance to populate
     * @param read_on_cache_miss whether a disk read should be performed on
     *                           cache miss
     * @return the offset right after the key and its value on success,
     *         otherwise the corresponding error code
     */
    int64_t read_doc(uint64_t offset,
                     docio_object* doc,
                     bool read_on_cache_miss);

    /**
     * Read a batch of documents.
     *
     * @param offset_array file offsets of the documents to read
     * @param doc_array the docio_object instances to populate
     * @param array_size number of entries in the arrays
     * @param data_size_threshold stop when this much data has been read
     * @param batch_size_threshold stop after this many documents
     * @param keymeta_only read only the keys and metadata
     * @return the number of documents read
     */
    size_t batch_read_docs(uint64_t* offset_array,
                           docio_object* doc_array,
                           size_t array_size,
                           size_t data_size_threshold,
                           size_t batch_size_threshold,
                           bool keymeta_only);

    /**
     * Check if the given block is a valid document block.
     *
     * The bitmap revision number of the document block should match the
     * passed revision number.
     *
     * @param bid ID of the block
     * @param sb_bmp_revnum revision number of the bitmap in the superblock,
     *                      or -1 to not check the revision number
     * @return true if valid
     */
    bool check_buffer(bid_t bid, uint64_t sb_bmp_revnum);

    filemgr* file = nullptr;
    bid_t curblock = BLK_NOT_FOUND;
    uint32_t curpos = 0;
    uint16_t cur_bmp_revnum_hash = 0;
    // for buffer purpose
    bid_t lastbid = BLK_NOT_FOUND;
    uint64_t lastBmpRevnum = 0;
    AlignedBufferPtr readbuffer;
    err_log_callback* log_callback = nullptr;
    bool compress_document_body = false;

private:
    fdb_status fill_zero(bid_t bid, size_t pos);
    bid_t append_doc_raw(uint64_t size, void* buf);
    bid_t append_doc_impl(docio_object* doc);
    uint8_t length_checksum(docio_length length) const;
    fdb_status read_through_buffer(bid_t bid, bool read_on_cache_miss);
    bool is_valid_read_buffer(uint64_t bmp_revnum);
    int64_t read_length(uint64_t offset,
                        docio_length* length,
                        bool read_on_cache_miss);
    int64_t read_doc_component(uint64_t offset, uint32_t len, void* buf_out);
    int64_t read_doc_component_comp(uint64_t offset,
                                    uint32_t len,
                                    uint32_t comp_len,
                                    void* buf_out,
                                    void* comp_data_out);
};

void free_docio_object(docio_object* doc,
                       uint8_t key_alloc,
                       uint8_t meta_alloc,
                       uint8_t body_alloc);
