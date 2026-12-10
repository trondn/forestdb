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

#include "common.h"
#include "filemgr.h"
#include "raii_utils.h"

#include <cstdlib>
#include <expected>
#include <memory>
#include <span>

using keylen_t = uint16_t;
using timestamp_t = uint32_t;

/** Flags stored in DocioLength::flag (part of the on-disk format). */
constexpr uint8_t DOCIO_NORMAL = 0x00;
constexpr uint8_t DOCIO_COMPACT = 0x01;
constexpr uint8_t DOCIO_COMPRESSED = 0x02;
constexpr uint8_t DOCIO_DELETED = 0x04;
constexpr uint8_t DOCIO_TXN_DIRTY = 0x08;
constexpr uint8_t DOCIO_TXN_COMMITTED = 0x10;
/** A system document. */
constexpr uint8_t DOCIO_SYSTEM = 0x20;

/** The length header stored in front of every document in the file. */
struct DocioLength {
    keylen_t keylen;
    uint16_t metalen;
    uint32_t bodylen;
    uint32_t bodylen_ondisk;
    uint8_t flag;
    uint8_t checksum;
};
static_assert(sizeof(DocioLength) == 16,
              "DocioLength is part of the on-disk format");

struct DocioObject {
    DocioLength length;
    timestamp_t timestamp;
    void* key;
    union {
        fdb_seqnum_t seqnum;
        uint64_t doc_offset;
    };
    void* meta;
    void* body;
};

class DocioHandle {
public:
    DocioHandle() = default;
    ~DocioHandle() = default;
    DocioHandle(const DocioHandle&) = delete;
    DocioHandle& operator=(const DocioHandle&) = delete;

    /**
     * Create and initialize a new DocioHandle.
     *
     * @param file File manager instance backing this handle.
     * @param compress_document_body Whether to compress document bodies.
     * @param log_callback Optional error logging callback.
     * @return Owning pointer to the initialized handle, or
     *         FDB_RESULT_ALLOC_FAIL.
     */
    static std::expected<std::unique_ptr<DocioHandle>, fdb_status> create(
            FileMgr* file,
            bool compress_document_body,
            ErrLogCallback* log_callback = nullptr);

    /**
     * Append a document to the file.
     *
     * @param doc the document to append
     * @param deleted non-zero if the document is a deletion
     * @return the file offset of the document, or an error status
     */
    std::expected<bid_t, fdb_status> append_doc(DocioObject* doc,
                                                uint8_t deleted);

    /**
     * Append a system document to the file.
     *
     * @param doc the document to append
     * @return the file offset of the document, or an error status
     */
    std::expected<bid_t, fdb_status> append_doc_system(DocioObject* doc);

    /**
     * Retrieve the length info of a KV item at a given file offset.
     *
     * @param offset file offset to a KV item
     * @return the decoded DocioLength on success, or an error status
     */
    std::expected<DocioLength, fdb_status> read_doc_length(uint64_t offset);

    /**
     * Read a key and its length at a given file offset.
     *
     * @param offset file offset to a KV item
     * @param keybuf destination buffer for the key
     * @return the key length on success (0 if zero-filled block), or an error
     *         status
     */
    std::expected<keylen_t, fdb_status> read_doc_key(uint64_t offset,
                                                     std::span<uint8_t> keybuf);

    /**
     * Read a key and its metadata at a given file offset.
     *
     * @param offset file offset to a KV item
     * @param doc the DocioObject instance to populate
     * @param read_on_cache_miss whether a disk read should be performed on
     *                           cache miss
     * @return the offset right after the key and its metadata (0 if zero-filled
     *         block), or an error status
     */
    std::expected<uint64_t, fdb_status> read_doc_key_meta(
            uint64_t offset, DocioObject* doc, bool read_on_cache_miss);

    /**
     * Read a KV item at a given file offset.
     *
     * @param offset file offset to a KV item
     * @param doc the DocioObject instance to populate
     * @param read_on_cache_miss whether a disk read should be performed on
     *                           cache miss
     * @return the offset right after the key and its value (0 if zero-filled
     *         block), or an error status
     */
    std::expected<uint64_t, fdb_status> read_doc(uint64_t offset,
                                                 DocioObject* doc,
                                                 bool read_on_cache_miss);

    /**
     * Read a batch of documents.
     *
     * @param offsets file offsets of the documents to read
     * @param docs the DocioObject instances to populate
     * @param data_size_threshold stop when this much data has been read
     * @param batch_size_threshold stop after this many documents
     * @param keymeta_only read only the keys and metadata
     * @return the number of documents read
     */
    size_t batch_read_docs(std::span<const uint64_t> offsets,
                           std::span<DocioObject> docs,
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

    /** Return the backing FileMgr. */
    FileMgr* get_file() const {
        return file;
    }

    /** Return the error log callback (may be nullptr). */
    ErrLogCallback* get_log_callback() const {
        return log_callback;
    }

    /** Set the error log callback. */
    void set_log_callback(ErrLogCallback* callback) {
        log_callback = callback;
    }

    /** Return a read-only view of the internal block read buffer. */
    std::span<const uint8_t> get_read_buffer() const;

    /** Return the current block ID being appended to. */
    bid_t get_curblock() const {
        return curblock;
    }

    /** Return the byte offset within curblock. */
    uint32_t get_curpos() const {
        return curpos;
    }

    /** Return the last block ID loaded into the read buffer. */
    bid_t get_lastbid() const {
        return lastbid;
    }

private:
    fdb_status fill_zero(bid_t bid, size_t pos);
    std::expected<bid_t, fdb_status> append_doc_raw(std::span<uint8_t> buf);
    std::expected<bid_t, fdb_status> append_doc_impl(DocioObject* doc);
    uint8_t length_checksum(DocioLength length) const;
    fdb_status read_through_buffer(bid_t bid, bool read_on_cache_miss);
    bool is_valid_read_buffer(uint64_t bmp_revnum);
    std::expected<uint64_t, fdb_status> read_length(uint64_t offset,
                                                    DocioLength* length,
                                                    bool read_on_cache_miss);
    std::expected<uint64_t, fdb_status> read_doc_component(
            uint64_t offset, std::span<uint8_t> buf_out);
    std::expected<uint64_t, fdb_status> read_doc_component_comp(
            uint64_t offset,
            std::span<uint8_t> buf_out,
            std::span<uint8_t> comp_data_out);

    FileMgr* file = nullptr;
    bid_t curblock = BLK_NOT_FOUND;
    uint32_t curpos = 0;
    uint16_t cur_bmp_revnum_hash = 0;
    // for buffer purpose
    bid_t lastbid = BLK_NOT_FOUND;
    uint64_t lastBmpRevnum = 0;
    AlignedBufferPtr readbuffer;
    ErrLogCallback* log_callback = nullptr;
    bool compress_document_body = false;
};

void free_docio_object(DocioObject* doc,
                       uint8_t key_alloc,
                       uint8_t meta_alloc,
                       uint8_t body_alloc);

/**
 * RAII guard that frees the malloc-allocated key/meta/body buffers of an
 * internal scratch DocioObject on scope exit.
 */
struct DocioScratchGuard {
    DocioObject doc{};
    bool owns_key = true;

    explicit DocioScratchGuard(bool own_key = true) : owns_key(own_key) {
    }
    ~DocioScratchGuard() {
        reset();
    }
    DocioScratchGuard(const DocioScratchGuard&) = delete;
    DocioScratchGuard& operator=(const DocioScratchGuard&) = delete;

    /**
     * Hand the current doc.key over to a new owner (e.g. a WAL snapshot,
     * see SnapHandle::insert) without freeing it.
     *
     * Only the current buffer is released; a key read into the guard
     * later is still freed by reset() if the guard owns its keys.
     */
    void release_key() {
        doc.key = nullptr;
    }

    /** Free owned key/meta/body buffers and reset them to nullptr. */
    void reset() {
        if (owns_key) {
            free(doc.key);
            doc.key = nullptr;
        }
        free(doc.meta);
        doc.meta = nullptr;
        free(doc.body);
        doc.body = nullptr;
    }
};

/**
 * RAII guard that frees any remaining malloc-allocated buffers across a
 * batch of DocioObject instances on scope exit.
 */
struct DocioBatchGuard {
    std::span<DocioObject> docs;

    explicit DocioBatchGuard(std::span<DocioObject> batch) : docs(batch) {
    }
    ~DocioBatchGuard() {
        for (auto& item : docs) {
            free_docio_object(&item, 1, 1, 1);
        }
    }
    DocioBatchGuard(const DocioBatchGuard&) = delete;
    DocioBatchGuard& operator=(const DocioBatchGuard&) = delete;
};
