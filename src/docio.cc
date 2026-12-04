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

#include "docio.h"
#include "wal.h"
#include "fdb_internal.h"
#include "version.h"
#ifdef _DOC_COMP
#include "snappy-c.h"
#endif

std::expected<std::unique_ptr<docio_handle>, fdb_status> docio_handle::create(
        struct filemgr* file,
        bool compress_document_body,
        err_log_callback* log_callback) {
    auto handle = std::make_unique<docio_handle>();
    handle->log_callback = log_callback;
    const fdb_status status =
            docio_init(handle.get(), file, compress_document_body);
    if (status != FDB_RESULT_SUCCESS) {
        return std::unexpected(status);
    }
    return handle;
}

fdb_status docio_init(struct docio_handle *handle,
                      struct filemgr *file,
                      bool compress_document_body)
{
    handle->file = file;
    handle->curblock = BLK_NOT_FOUND;
    handle->curpos = 0;
    handle->cur_bmp_revnum_hash = 0;
    handle->lastbid = BLK_NOT_FOUND;
    handle->lastBmpRevnum = 0;
    handle->compress_document_body = compress_document_body;
    handle->readbuffer = make_aligned_buffer(file->blocksize);
    if (!handle->readbuffer) {
        fdb_log(nullptr,
                FDB_RESULT_ALLOC_FAIL,
                "(docio_init) make_aligned_buffer failed: "
                "database file '%s'\n",
                handle->file->filename.c_str());
        return FDB_RESULT_ALLOC_FAIL;
    }
    return FDB_RESULT_SUCCESS;
}

#define _add_blk_marker(file, bid, blocksize, marker, log_callback)     \
    (file)->write_offset((bid),                                         \
                         (blocksize),                                   \
                         std::span<uint8_t>((marker), BLK_MARKER_SIZE), \
                         (false),                                       \
                         (log_callback))

inline fdb_status _docio_fill_zero(struct docio_handle* handle,
                                   bid_t bid,
                                   size_t pos) {
    // Fill next few bytes (sizeof(struct docio_length)) with zero
    // to avoid false positive docio_length checksum during file scanning.
    // (Note that the checksum value of zero-filled docio_length is 0x6F.)

    size_t blocksize = handle->file->blocksize;
    size_t len_size = sizeof(struct docio_length);
    uint8_t *zerobuf = alca(uint8_t, len_size);

    if (ver_non_consecutive_doc(handle->file->version)) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }

    if (pos + len_size <= blocksize) {
        // enough space in the block
        memset(zerobuf, 0x0, len_size);
        return handle->file->write_offset(bid,
                                          pos,
                                          std::span<uint8_t>(zerobuf, len_size),
                                          false,
                                          handle->log_callback);
    } else {
        // lack of space .. we don't need to fill zero bytes.
        return FDB_RESULT_SUCCESS;
    }
}

bid_t docio_append_doc_raw(struct docio_handle *handle, uint64_t size, void *buf)
{
    uint32_t offset;
    uint8_t marker[BLK_MARKER_SIZE];
    size_t blocksize = handle->file->blocksize;
    size_t real_blocksize = blocksize;
    size_t remaining_space;
    err_log_callback *log_callback = handle->log_callback;
    bool non_consecutive = ver_non_consecutive_doc(handle->file->version);
    struct docblk_meta blk_meta;

    memset(&blk_meta, 0x0, sizeof(blk_meta));
    blk_meta.marker = BLK_MARKER_DOC;
    (void)blk_meta;

    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }
    memset(marker, BLK_MARKER_DOC, BLK_MARKER_SIZE);

    if (handle->curblock == BLK_NOT_FOUND) {
        // allocate new block
        handle->cur_bmp_revnum_hash =
                handle->file->get_sb_bmp_revnum() & BMP_REVNUM_MASK;
        handle->curblock = handle->file->alloc(log_callback);
        handle->curpos = 0;
    }
    if (!handle->file->is_writable(handle->curblock)) {
        // mark remaining space in old block as stale
        if (handle->curpos < real_blocksize) {
            // this function will calculate block marker size automatically.
            handle->file->mark_stale(
                    real_blocksize * handle->curblock + handle->curpos,
                    blocksize - handle->curpos);
        }
        // allocate new block
        handle->cur_bmp_revnum_hash =
                handle->file->get_sb_bmp_revnum() & BMP_REVNUM_MASK;
        handle->curblock = handle->file->alloc(log_callback);
        handle->curpos = 0;
    }
    blk_meta.sb_bmp_revnum_hash = _endian_encode(handle->cur_bmp_revnum_hash);

    remaining_space = blocksize - handle->curpos;
    if (size <= remaining_space) {
        fdb_status fs = FDB_RESULT_SUCCESS;
        // simply append to current block
        offset = handle->curpos;

        if (non_consecutive) {
            // set next BID
            blk_meta.next_bid = BLK_NOT_FOUND;
            // write meta
            fs = handle->file->write_offset(
                    handle->curblock,
                    blocksize,
                    std::span<uint8_t>(reinterpret_cast<uint8_t*>(&blk_meta),
                                       sizeof(blk_meta)),
                    false,
                    log_callback);
        } else {
            fs = _add_blk_marker(handle->file, handle->curblock, blocksize, marker,
                                 log_callback);
        }


        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in appending a doc block marker for a block id "
                    "%" _F64 " into a database file '%s'",
                    handle->curblock,
                    handle->file->filename.c_str());
            return BLK_NOT_FOUND;
        }
        fs = handle->file->write_offset(
                handle->curblock,
                offset,
                std::span<uint8_t>(static_cast<uint8_t*>(buf), size),
                (size == remaining_space),
                log_callback);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in writing a doc block with id %" _F64
                    ", offset %d, size %" _F64 " to a database file '%s'",
                    handle->curblock,
                    offset,
                    size,
                    handle->file->filename.c_str());
            return BLK_NOT_FOUND;
        }
        handle->curpos += size;

        if (_docio_fill_zero(handle, handle->curblock, handle->curpos) !=
            FDB_RESULT_SUCCESS) {
            return BLK_NOT_FOUND;
        }

        return handle->curblock * real_blocksize + offset;

    } else { // insufficient space to fit entire document into current block
        bid_t begin, end, i, startpos;
        bid_t *block_list, block_list_size = 0;
        uint16_t *bmp_revnum_list;
        uint32_t nblock = size / blocksize;
        uint32_t remain = size % blocksize;
        uint64_t remainsize = size;
        fdb_status fs = FDB_RESULT_SUCCESS;

        // as blocks may not be consecutive, we need to maintain
        // the list of BIDs.
        block_list = (bid_t *)alca(bid_t, nblock+1);
        bmp_revnum_list = (uint16_t *)alca(uint16_t, nblock+1);

        // Simple append mode
        // The given doc is appended at the byte offset right next the last doc.
        // Note that block allocation can be non-consecutive.
        offset = blocksize - handle->curpos;

        if (non_consecutive) {
            // new version: support non-consecutive allocation

            bool new_block = false;
            bool start_from_new_block = false;

            if (remain > offset) {
                // if the current block cannot accommodate the remaining length
                // of the document, allocate an additional block.
                new_block = true;
            }

            block_list_size = nblock + ((new_block)?1:0);
            for (i=0; i<block_list_size; ++i) {
                bmp_revnum_list[i] =
                        handle->file->get_sb_bmp_revnum() & BMP_REVNUM_MASK;
                block_list[i] = handle->file->alloc(log_callback);

                if (i == 0 && handle->curblock != BLK_NOT_FOUND &&
                    block_list[i] > handle->curblock+1) {
                    // if the first new allocated block is not consecutive
                    // from the current block, start writing document from
                    // the new block.
                    start_from_new_block = true;
                    // since we won't write into the current block,
                    // allocate one more block if necessary.
                    if (remain && !new_block) {
                        new_block = true;
                        block_list_size++;
                    }
                }
            }

            if (offset > 0 && !start_from_new_block) {
                // start from the current block

                // set next BID
                blk_meta.next_bid = _endian_encode(block_list[0]);
                // write meta
                fs = handle->file->write_offset(
                        handle->curblock,
                        blocksize,
                        std::span<uint8_t>(
                                reinterpret_cast<uint8_t*>(&blk_meta),
                                sizeof(blk_meta)),
                        false,
                        log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Error in appending a doc block metadata for a "
                            "block id %" _F64 " into a database file '%s'",
                            handle->curblock,
                            handle->file->filename.c_str());
                    return BLK_NOT_FOUND;
                }

                // write the front part of the doc
                if (offset > 0) {
                    fs = handle->file->write_offset(
                            handle->curblock,
                            handle->curpos,
                            std::span<uint8_t>(static_cast<uint8_t*>(buf),
                                               offset),
                            true, // mark block as immutable
                            log_callback);
                    if (fs != FDB_RESULT_SUCCESS) {
                        fdb_log(log_callback,
                                fs,
                                "Error in writing a doc block with id %" _F64
                                ", offset %d, "
                                "size %" _F64 " to a database file '%s'",
                                handle->curblock,
                                offset,
                                size,
                                handle->file->filename.c_str());
                        return BLK_NOT_FOUND;
                    }
                }
                remainsize -= offset;

                startpos = handle->curblock * real_blocksize + handle->curpos;
            } else {
                // mark remaining space in the current block as stale
                if (handle->curblock != BLK_NOT_FOUND &&
                    handle->curpos < real_blocksize) {
                    handle->file->mark_stale(
                            real_blocksize * handle->curblock + handle->curpos,
                            blocksize - handle->curpos);
                }
                offset = 0;
                startpos = block_list[0] * real_blocksize;
            }

        } else {
            // old version: consecutive allocation only

            if (handle->file->alloc_multiple_cond(
                        handle->curblock + 1,
                        nblock + ((remain > offset) ? 1 : 0),
                        &begin,
                        &end,
                        log_callback) == handle->curblock + 1) {
                // start from current block
                if (begin != (handle->curblock + 1)) {
                    fdb_log(log_callback,
                            fs,
                            "Error in allocating blocks starting from block id "
                            "%" _F64 " in a database file '%s'",
                            handle->curblock + 1,
                            handle->file->filename.c_str());
                    return BLK_NOT_FOUND;
                }

                fs = _add_blk_marker(handle->file, handle->curblock, blocksize,
                                     marker, log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Error in appending a doc block marker for a block "
                            "id %" _F64 " into a database file '%s'",
                            handle->curblock,
                            handle->file->filename.c_str());
                    return BLK_NOT_FOUND;
                }
                if (offset > 0) {
                    fs = handle->file->write_offset(
                            handle->curblock,
                            handle->curpos,
                            std::span<uint8_t>(static_cast<uint8_t*>(buf),
                                               offset),
                            true, // mark block as immutable
                            log_callback);
                    if (fs != FDB_RESULT_SUCCESS) {
                        fdb_log(log_callback,
                                fs,
                                "Error in writing a doc block with id %" _F64
                                ", offset %d, "
                                "size %" _F64 " to a database file '%s'",
                                handle->curblock,
                                offset,
                                size,
                                handle->file->filename.c_str());
                        return BLK_NOT_FOUND;
                    }
                }
                remainsize -= offset;

                startpos = handle->curblock * real_blocksize + handle->curpos;
            } else {
                // next block to be allocated is not continuous
                // mark remaining space in the old block as stale
                if (handle->curblock != BLK_NOT_FOUND &&
                    handle->curpos < real_blocksize) {
                    handle->file->mark_stale(
                            real_blocksize * handle->curblock + handle->curpos,
                            blocksize - handle->curpos);
                }
                // allocate new multiple blocks
                handle->file->alloc_multiple(nblock + ((remain > 0) ? 1 : 0),
                                             &begin,
                                             &end,
                                             log_callback);
                offset = 0;

                startpos = begin * real_blocksize;
            }

            block_list_size = end - begin + 1;
            for (i=0; i<block_list_size; ++i) {
                block_list[i] = begin+i;
            }

        } // if (non_consecutive)

        for (i=0; i<block_list_size; ++i) {
            handle->curblock = block_list[i];
            handle->cur_bmp_revnum_hash = bmp_revnum_list[i];
            blk_meta.sb_bmp_revnum_hash = _endian_encode(handle->cur_bmp_revnum_hash);

            if (non_consecutive) {
                if (i < block_list_size - 1) {
                    blk_meta.next_bid = _endian_encode(block_list[i+1]);
                } else {
                    // the last block .. set next BID '0xffff...'
                    memset(&blk_meta.next_bid, 0xff, sizeof(blk_meta.next_bid));
                }
            }

            // write meta (new) or block marker (old)
            if (non_consecutive) {
                fs = handle->file->write_offset(
                        handle->curblock,
                        blocksize,
                        std::span<uint8_t>(
                                reinterpret_cast<uint8_t*>(&blk_meta),
                                sizeof(blk_meta)),
                        false,
                        log_callback);
            } else {
                fs = _add_blk_marker(handle->file, block_list[i], blocksize, marker,
                                     log_callback);
            }
            if (fs != FDB_RESULT_SUCCESS) {
                fdb_log(log_callback,
                        fs,
                        "Error in appending a doc block marker for a block "
                        "id %" _F64 " into a database file '%s'",
                        block_list[i],
                        handle->file->filename.c_str());
                return BLK_NOT_FOUND;
            }

            if (remainsize >= blocksize) {
                // write entire block

                fs = handle->file->write_offset(
                        block_list[i],
                        0,
                        std::span<uint8_t>(static_cast<uint8_t*>(buf) + offset,
                                           blocksize),
                        true, // mark block as immutable
                        log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Error in writing an entire doc block with id "
                            "%" _F64 ", size %" _F64 " to a database file '%s'",
                            block_list[i],
                            blocksize,
                            handle->file->filename.c_str());
                    return BLK_NOT_FOUND;
                }
                offset += blocksize;
                remainsize -= blocksize;
                handle->curpos = blocksize;

            } else {
                // write rest of document
                fdb_assert(i==block_list_size-1, i, block_list_size-1);

                fs = handle->file->write_offset(
                        block_list[i],
                        0,
                        std::span<uint8_t>(static_cast<uint8_t*>(buf) + offset,
                                           remainsize),
                        (remainsize == blocksize),
                        log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Error in writing a doc block with id %" _F64
                            ", "
                            "size %" _F64 " to a database file '%s'",
                            block_list[i],
                            remainsize,
                            handle->file->filename.c_str());
                    return BLK_NOT_FOUND;
                }
                offset += remainsize;
                handle->curpos = remainsize;

                if (_docio_fill_zero(handle, block_list[i], handle->curpos) !=
                    FDB_RESULT_SUCCESS) {
                    return BLK_NOT_FOUND;
                }
            }
        }

        return startpos;
    }

    return 0;
}

inline struct docio_length _docio_length_encode(struct docio_length length) {
    struct docio_length ret;
    ret = length;
    ret.keylen = _endian_encode(length.keylen);
    ret.metalen = _endian_encode(length.metalen);
    ret.bodylen = _endian_encode(length.bodylen);
    ret.bodylen_ondisk = _endian_encode(length.bodylen_ondisk);
    return ret;
}
inline struct docio_length _docio_length_decode(struct docio_length length) {
    struct docio_length ret;
    ret = length;
    ret.keylen = _endian_decode(length.keylen);
    ret.metalen = _endian_decode(length.metalen);
    ret.bodylen = _endian_decode(length.bodylen);
    ret.bodylen_ondisk = _endian_decode(length.bodylen_ondisk);
    return ret;
}

inline uint8_t _docio_length_checksum(struct docio_length length,
                                      struct docio_handle* handle) {
    return uint8_t(get_checksum(reinterpret_cast<const uint8_t*>(&length),
                                sizeof(keylen_t) + sizeof(uint16_t) + sizeof(uint32_t)*2,
                                handle->file->crc_mode) & 0xff);
}

inline bid_t _docio_append_doc(struct docio_handle* handle,
                               struct docio_object* doc) {
    size_t _len;
    uint32_t offset = 0;
    uint32_t crc;
    uint64_t docsize;
    void* buf = nullptr;
    bid_t ret_offset;
    fdb_seqnum_t _seqnum;
    timestamp_t _timestamp;
    struct docio_length length, _length;
    err_log_callback *log_callback = handle->log_callback;

    length = doc->length;
    length.bodylen_ondisk = length.bodylen;

#ifdef _DOC_COMP
    int ret;
    void* compbuf = nullptr;
    uint32_t compbuf_len = 0;
    if (doc->length.bodylen > 0 && handle->compress_document_body) {
        compbuf_len = snappy_max_compressed_length(length.bodylen);
        compbuf = (void *)malloc(compbuf_len);

        _len = compbuf_len;
        ret = snappy_compress((char*)doc->body, length.bodylen, (char*)compbuf, &_len);
        if (ret < 0) { // LCOV_EXCL_START
            fdb_log(log_callback,
                    FDB_RESULT_COMPRESSION_FAIL,
                    "Error in compressing the doc body of key '%s' from "
                    "a database file '%s'",
                    (char*)doc->key,
                    handle->file->filename.c_str());
            free(compbuf);
            // we use BLK_NOT_FOUND for error code of appending instead of 0
            // because document can be written at the byte offset 0
            return BLK_NOT_FOUND;
        } // LCOV_EXCL_STOP

        length.bodylen_ondisk = compbuf_len = _len;
        length.flag |= DOCIO_COMPRESSED;

        docsize = sizeof(struct docio_length) + length.keylen + length.metalen;
        docsize += compbuf_len;
    } else {
        docsize = sizeof(struct docio_length) + length.keylen + length.metalen + length.bodylen;
        compbuf_len = length.bodylen;
    }
#else
    docsize = sizeof(struct docio_length) + length.keylen + length.metalen + length.bodylen;
#endif
    docsize += sizeof(timestamp_t);

    docsize += sizeof(fdb_seqnum_t);

    docsize += sizeof(crc);

    doc->length = length;
    buf = (void *)malloc(docsize);

    _length = _docio_length_encode(length);

    // calculate checksum of LENGTH using crc
    _length.checksum = _docio_length_checksum(_length, handle);

    memcpy((uint8_t *)buf + offset, &_length, sizeof(struct docio_length));
    offset += sizeof(struct docio_length);

    // copy key
    memcpy((uint8_t *)buf + offset, doc->key, length.keylen);
    offset += length.keylen;

    // copy timestamp
    _timestamp = _endian_encode(doc->timestamp);
    memcpy((uint8_t*)buf + offset, &_timestamp, sizeof(_timestamp));
    offset += sizeof(_timestamp);

    // copy seqeunce number (optional)
    _seqnum = _endian_encode(doc->seqnum);
    memcpy((uint8_t *)buf + offset, &_seqnum, sizeof(fdb_seqnum_t));
    offset += sizeof(fdb_seqnum_t);

    // copy metadata (optional)
    if (length.metalen > 0) {
        memcpy((uint8_t *)buf + offset, doc->meta, length.metalen);
        offset += length.metalen;
    }

    // copy body (optional)
    if (length.bodylen > 0) {
#ifdef _DOC_COMP
        if (length.flag & DOCIO_COMPRESSED) {
            // compressed body
            if (compbuf) {
                memcpy((uint8_t*)buf + offset, compbuf, compbuf_len);
                offset += compbuf_len;
                free(compbuf);
            }
        } else {
            memcpy((uint8_t *)buf + offset, doc->body, length.bodylen);
            offset += length.bodylen;
        }
#else
        memcpy((uint8_t *)buf + offset, doc->body, length.bodylen);
        offset += length.bodylen;
#endif
    }

    crc = get_checksum(reinterpret_cast<const uint8_t*>(buf),
                       docsize - sizeof(crc),
                       handle->file->crc_mode);
    memcpy((uint8_t *)buf + offset, &crc, sizeof(crc));

    ret_offset = docio_append_doc_raw(handle, docsize, buf);
    free(buf);

    return ret_offset;
}

bid_t docio_append_commit_mark(struct docio_handle *handle, uint64_t doc_offset)
{
    // Note: should adapt DOCIO_COMMIT_MARK_SIZE if this function is modified.
    uint32_t offset = 0;
    uint64_t docsize;
    uint64_t _doc_offset;
    void *buf;
    bid_t ret_offset;
    struct docio_length length, _length;

    memset(&length, 0, sizeof(struct docio_length));
    length.flag = DOCIO_TXN_COMMITTED;

    docsize = sizeof(struct docio_length) + sizeof(doc_offset);
    buf = (void *)malloc(docsize);

    _length = _docio_length_encode(length);

    // calculate checksum of LENGTH using crc
    _length.checksum = _docio_length_checksum(_length, handle);

    memcpy((uint8_t *)buf + offset, &_length, sizeof(struct docio_length));
    offset += sizeof(struct docio_length);

    // copy doc_offset
    _doc_offset = _endian_encode(doc_offset);
    memcpy((uint8_t *)buf + offset, &_doc_offset, sizeof(_doc_offset));

    ret_offset = docio_append_doc_raw(handle, docsize, buf);
    free(buf);

    return ret_offset;
}

bid_t docio_append_doc(struct docio_handle *handle, struct docio_object *doc,
                       uint8_t deleted, uint8_t txn_enabled)
{
    doc->length.flag = DOCIO_NORMAL;
    if (deleted) {
        doc->length.flag |= DOCIO_DELETED;
    }
    if (txn_enabled) {
        doc->length.flag |= DOCIO_TXN_DIRTY;
    }
    return _docio_append_doc(handle, doc);
}

bid_t docio_append_doc_system(struct docio_handle *handle, struct docio_object *doc)
{
    doc->length.flag = DOCIO_NORMAL | DOCIO_SYSTEM;
    return _docio_append_doc(handle, doc);
}

inline fdb_status _docio_read_through_buffer(struct docio_handle* handle,
                                             bid_t bid,
                                             err_log_callback* log_callback,
                                             bool read_on_cache_miss) {
    fdb_status status = FDB_RESULT_SUCCESS;

    // if superblock's BMP revnum has been changed,
    // then 'lastbid' should be reset as it might be reused.
    if (handle->lastbid != BLK_NOT_FOUND &&
        handle->file->get_sb_bmp_revnum() != handle->lastBmpRevnum) {
        handle->lastbid = BLK_NOT_FOUND;
    }

    // to reduce the overhead from memcpy the same block
    if (handle->lastbid != bid) {
        status = handle->file->read(bid,
                                    handle->readbuffer.get(),
                                    log_callback,
                                    read_on_cache_miss);
        if (status != FDB_RESULT_SUCCESS) {
            if (read_on_cache_miss) {
                fdb_log(log_callback,
                        status,
                        "Error in reading a doc block with id %" _F64
                        " from "
                        "a database file '%s'",
                        bid,
                        handle->file->filename.c_str());
            }
            // we must reset 'lastbid' here because now 'readbuffer'
            // may contain other data unrelated to 'lastbid'.
            handle->lastbid = BLK_NOT_FOUND;
            return status;
        }

        if (handle->file->is_writable(bid)) {
            // this block can be modified later .. must be re-read
            handle->lastbid = BLK_NOT_FOUND;
        } else {
            handle->lastbid = bid;
            handle->lastBmpRevnum = handle->file->get_sb_bmp_revnum();
        }
    }

    return status;
}

inline bool _docio_check_buffer(struct docio_handle* handle,
                                uint64_t bmp_revnum) {
    size_t blocksize = handle->file->blocksize;
    bool non_consecutive = ver_non_consecutive_doc(handle->file->version);
    struct docblk_meta blk_meta;

    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
        memcpy(&blk_meta,
               handle->readbuffer.get() + blocksize,
               sizeof(blk_meta));
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
        memcpy(&blk_meta.marker,
               handle->readbuffer.get() + blocksize,
               sizeof(blk_meta.marker));
    }

    if (blk_meta.marker != BLK_MARKER_DOC) {
        return false;
    }

    if (non_consecutive && bmp_revnum != (uint64_t)-1) {
        uint16_t revnum_hash = _endian_decode(blk_meta.sb_bmp_revnum_hash);
        if (revnum_hash == (bmp_revnum & BMP_REVNUM_MASK)) {
            return true;
        } else {
            return false;
        }
    }
    return true;
}

static int64_t _docio_read_length(struct docio_handle *handle,
                                  uint64_t offset,
                                  struct docio_length *length,
                                  err_log_callback *log_callback,
                                  bool read_on_cache_miss)
{
    if (handle == nullptr || handle->file == nullptr) {
        fdb_log(log_callback, FDB_RESULT_INVALID_ARGS, "Error in reading a doc length");
        return FDB_RESULT_INVALID_ARGS;
    }
    size_t blocksize = handle->file->blocksize;
    size_t real_blocksize = blocksize;
    bool non_consecutive = ver_non_consecutive_doc(handle->file->version);
    struct docblk_meta blk_meta;
    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }

    bid_t bid = offset / real_blocksize;
    uint32_t pos = offset % real_blocksize;
    void* buf = handle->readbuffer.get();
    uint32_t restsize = 0;

    if (blocksize > pos) {
        restsize = blocksize - pos;
    }

    // read length structure
    fdb_status fs = _docio_read_through_buffer(handle, bid, log_callback,
                                               read_on_cache_miss);
    if (fs != FDB_RESULT_SUCCESS) {
        if (read_on_cache_miss) {
            fdb_log(log_callback,
                    fs,
                    "Error in reading a doc length from offset %" _F64
                    " in block id %" _F64 " from a database file '%s'",
                    offset,
                    bid,
                    handle->file->filename.c_str());
        }
        return (int64_t) fs;
    }
    if (!_docio_check_buffer(handle, (uint64_t)-1)) {
        return (int64_t) FDB_RESULT_READ_FAIL; // Need to define a better error code
    }

    if (restsize >= sizeof(struct docio_length)) {
        memcpy(length, (uint8_t *)buf + pos, sizeof(struct docio_length));
        pos += sizeof(struct docio_length);

    } else {
        if (restsize > 0) {
            memcpy(length, (uint8_t *)buf + pos, restsize);
        }
        // read additional block
        if (non_consecutive) {
            memcpy(&blk_meta, (uint8_t*)buf + blocksize, sizeof(blk_meta));
            bid = _endian_decode(blk_meta.next_bid);
            if (bid == BLK_NOT_FOUND) {
                // Reached the last block. Simply return the offset that is passed to
                // this function.
                memset(length, 0x0, sizeof(struct docio_length));
                return offset;
            }
        } else {
            bid++;
        }

        fs = _docio_read_through_buffer(handle, bid, log_callback, true);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in reading a doc length from an additional block "
                    "offset %" _F64 " in block id %" _F64
                    " from a database file '%s'",
                    offset,
                    bid,
                    handle->file->filename.c_str());
            return (int64_t) fs;
        }
        if (!_docio_check_buffer(handle, (uint64_t)-1)) {
            return (int64_t) FDB_RESULT_READ_FAIL; // Need to define a better error code
        }
        // memcpy rest of data
        memcpy((uint8_t *)length + restsize, buf,
               sizeof(struct docio_length) - restsize);
        pos = sizeof(struct docio_length) - restsize;
    }

    return bid * real_blocksize + pos;
}

static int64_t _docio_read_doc_component(struct docio_handle *handle,
                                         uint64_t offset,
                                         uint32_t len,
                                         void *buf_out,
                                         err_log_callback *log_callback)
{
    uint32_t rest_len;
    size_t blocksize = handle->file->blocksize;
    size_t real_blocksize = blocksize;
    bool non_consecutive = ver_non_consecutive_doc(handle->file->version);
    struct docblk_meta blk_meta;
    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }

    bid_t bid = offset / real_blocksize;
    uint32_t pos = offset % real_blocksize;
    //uint8_t buf[handle->file->blocksize];
    void* buf = handle->readbuffer.get();
    uint32_t restsize;
    fdb_status fs = FDB_RESULT_SUCCESS;

    rest_len = len;

    while(rest_len > 0) {
        fs = _docio_read_through_buffer(handle, bid, log_callback, true);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in reading a doc block with block id %" _F64
                    " from "
                    "a database file '%s'",
                    bid,
                    handle->file->filename.c_str());
            return (int64_t)fs;
        }
        restsize = blocksize - pos;

        if (restsize >= rest_len) {
            memcpy((uint8_t *)buf_out + (len - rest_len), (uint8_t *)buf + pos, rest_len);
            pos += rest_len;
            rest_len = 0;
        }else{
            memcpy((uint8_t *)buf_out + (len - rest_len), (uint8_t *)buf + pos, restsize);

            if (non_consecutive) {
                memcpy(&blk_meta, (uint8_t*)buf + blocksize, sizeof(blk_meta));
                bid = _endian_decode(blk_meta.next_bid);
            } else {
                bid++;
            }

            pos = 0;
            rest_len -= restsize;

            if (rest_len > 0 &&
                bid >= handle->file->get_pos() / handle->file->blocksize) {
                // no more data in the file .. the file is corrupted
                fdb_log(log_callback,
                        FDB_RESULT_FILE_CORRUPTION,
                        "Fatal error!!! Database file '%s' is corrupted.",
                        handle->file->filename.c_str());
                return (int64_t)FDB_RESULT_FILE_CORRUPTION;
            }
        }
    }

    return bid * real_blocksize + pos;
}

#ifdef _DOC_COMP

static int64_t _docio_read_doc_component_comp(struct docio_handle *handle,
                                              uint64_t offset,
                                              uint32_t len,
                                              uint32_t comp_len,
                                              void *buf_out,
                                              void *comp_data_out,
                                              err_log_callback *log_callback)
{
    int ret;
    size_t uncomp_size;
    int64_t _offset;

    _offset = _docio_read_doc_component(handle, offset,
                                        comp_len, comp_data_out, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading the file with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                len,
                handle->file->filename.c_str());
        return _offset;
    }

    uncomp_size = len;
    ret = snappy_uncompress((char*)comp_data_out, comp_len,
                            (char*)buf_out, &uncomp_size);
    if (ret < 0) {
        fdb_log(log_callback,
                FDB_RESULT_COMPRESSION_FAIL,
                "Error in decompressing the data that was read with the file "
                "offset %" _F64 ", length %d from a database file '%s'",
                offset,
                len,
                handle->file->filename.c_str());
        return (int64_t) FDB_RESULT_COMPRESSION_FAIL;
    }
    if (uncomp_size != len) {
        fdb_log(log_callback,
                FDB_RESULT_COMPRESSION_FAIL,
                "Error in decompressing the data with the file offset "
                "%" _F64
                " in a database file '%s', because the uncompressed length %d "
                "is not same as the expected length %d",
                offset,
                handle->file->filename.c_str(),
                uncomp_size,
                len);
        return (int64_t) FDB_RESULT_COMPRESSION_FAIL;
    }
    return _offset;
}

#endif

fdb_status docio_read_doc_length(struct docio_handle *handle,
                                 struct docio_length *length,
                                 uint64_t offset)
{
    uint8_t checksum;
    int64_t _offset;
    struct docio_length _length, zero_length;
    err_log_callback *log_callback = handle->log_callback;

    _offset = _docio_read_length(handle, offset, &_length, log_callback, true);
    if (_offset < 0) {
        return (fdb_status) _offset;
    }

    memset(&zero_length, 0x0, sizeof(struct docio_length));
    if (memcmp(&_length, &zero_length, sizeof(struct docio_length)) == 0) {
        // If all the fields in docio_length are zero, then it means that the rest of
        // the current block, which starts at offset, is zero-filled and can be skipped.
        *length = zero_length;
        return FDB_RESULT_SUCCESS;
    }

    // checksum check
    checksum = _docio_length_checksum(_length, handle);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length checksum mismatch error in a database file '%s'"
                " crc %x != %x (crc in doc) keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return FDB_RESULT_CHECKSUM_ERROR;
    }

    *length = _docio_length_decode(_length);
    if (length->keylen == 0 || length->keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc length metadata in file %s"
                " crc %x keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return FDB_RESULT_FILE_CORRUPTION;
    }

    return FDB_RESULT_SUCCESS;
}

fdb_status docio_read_doc_key(struct docio_handle *handle, uint64_t offset,
                              keylen_t *keylen, void *keybuf)
{
    uint8_t checksum;
    int64_t _offset;
    struct docio_length length, _length, zero_length;
    err_log_callback *log_callback = handle->log_callback;

    _offset = _docio_read_length(handle, offset, &_length, log_callback, true);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading the doc length metadata with offset %" _F64
                " from "
                "a database file '%s'",
                offset,
                handle->file->filename.c_str());
        return (fdb_status) _offset;
    }

    memset(&zero_length, 0x0, sizeof(struct docio_length));
    if (memcmp(&_length, &zero_length, sizeof(struct docio_length)) == 0) {
        // If all the fields in docio_length are zero, then it means that the rest of
        // the current block, which starts at offset, is zero-filled and can be skipped.
        *keylen = 0;
        return FDB_RESULT_SUCCESS;
    }

    // checksum check
    checksum = _docio_length_checksum(_length, handle);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length key checksum mismatch error in a database file '%s'"
                " crc %x != %x (crc in doc) keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return FDB_RESULT_CHECKSUM_ERROR;
    }

    length = _docio_length_decode(_length);
    if (length.keylen == 0 || length.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc key length metadata in file %s"
                " crc %x keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return FDB_RESULT_FILE_CORRUPTION;
    }

    _offset = _docio_read_doc_component(handle, _offset, length.keylen,
                                        keybuf, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a key with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                _offset,
                length.keylen,
                handle->file->filename.c_str());
        return (fdb_status) _offset;
    }

    *keylen = length.keylen;
    return FDB_RESULT_SUCCESS;
}

void free_docio_object(struct docio_object *doc, uint8_t key_alloc,
                       uint8_t meta_alloc, uint8_t body_alloc) {
    if (!doc) {
        return;
    }

    if (key_alloc) {
        free(doc->key);
        doc->key = nullptr;
    }
    if (meta_alloc) {
        free(doc->meta);
        doc->meta = nullptr;
    }
    if (body_alloc) {
        free(doc->body);
        doc->body = nullptr;
    }
}

int64_t docio_read_doc_key_meta(struct docio_handle *handle, uint64_t offset,
                                struct docio_object *doc,
                                bool read_on_cache_miss)
{
    uint8_t checksum;
    int64_t _offset;
    int key_alloc = 0;
    int meta_alloc = 0;
    fdb_seqnum_t _seqnum;
    timestamp_t _timestamp;
    struct docio_length _length, zero_length;
    err_log_callback *log_callback = handle->log_callback;

    _offset = _docio_read_length(handle, offset, &_length, log_callback,
                                 read_on_cache_miss);
    if (_offset < 0) {
        if (read_on_cache_miss) {
            fdb_log(log_callback,
                    (fdb_status)_offset,
                    "Error in reading the doc length metadata with offset "
                    "%" _F64
                    " from "
                    "a database file '%s'",
                    offset,
                    handle->file->filename.c_str());
        }
        return _offset;
    }

    memset(&zero_length, 0x0, sizeof(struct docio_length));
    if (memcmp(&_length, &zero_length, sizeof(struct docio_length)) == 0) {
        // If all the fields in docio_length are zero, then it means that the rest of
        // the current block, which starts at offset, is zero-filled and can be skipped.
        doc->length = zero_length;
        return (int64_t) FDB_RESULT_SUCCESS;
    }

    // checksum check
    checksum = _docio_length_checksum(_length, handle);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length meta checksum mismatch error in a database file "
                "'%s'"
                " crc %x != %x (crc in doc) keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return (int64_t) FDB_RESULT_CHECKSUM_ERROR;
    }

    doc->length = _docio_length_decode(_length);
    if (doc->length.keylen == 0 || doc->length.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc length metadata (key length: %d) "
                "from "
                "a database file '%s'",
                doc->length.keylen,
                handle->file->filename.c_str());
        return (int64_t) FDB_RESULT_FILE_CORRUPTION;
    }

    if (doc->key == nullptr) {
        doc->key = (void *)malloc(doc->length.keylen);
        key_alloc = 1;
    }
    if (doc->meta == nullptr && doc->length.metalen) {
        doc->meta = (void *)malloc(doc->length.metalen);
        meta_alloc = 1;
    }

    _offset = _docio_read_doc_component(handle, _offset, doc->length.keylen,
                                        doc->key, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a key with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                doc->length.keylen,
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return _offset;
    }

    // read timestamp
    _offset = _docio_read_doc_component(handle, _offset,
                                        sizeof(timestamp_t),
                                        &_timestamp, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a timestamp with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                sizeof(timestamp_t),
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return _offset;
    }
    doc->timestamp = _endian_decode(_timestamp);

    // copy sequence number (optional)
    _offset = _docio_read_doc_component(handle, _offset, sizeof(fdb_seqnum_t),
                                        (void *)&_seqnum, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a sequence number with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                sizeof(fdb_seqnum_t),
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return _offset;
    }
    doc->seqnum = _endian_decode(_seqnum);

    _offset = _docio_read_doc_component(handle, _offset, doc->length.metalen,
                                        doc->meta, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading the doc metadata with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                doc->length.metalen,
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return _offset;
    }

    uint8_t free_meta = meta_alloc && !doc->length.metalen;
    free_docio_object(doc, 0, free_meta, 0);

    return _offset;
}

int64_t docio_read_doc(struct docio_handle *handle, uint64_t offset,
                       struct docio_object *doc,
                       bool read_on_cache_miss)
{
    uint8_t checksum;
    int64_t _offset;
    int key_alloc = 0;
    int meta_alloc = 0;
    int body_alloc = 0;
    fdb_seqnum_t _seqnum;
    timestamp_t _timestamp;
    void* comp_body = nullptr;
    struct docio_length _length, zero_length;
    err_log_callback *log_callback = handle->log_callback;

    _offset = _docio_read_length(handle, offset, &_length, log_callback,
                                 read_on_cache_miss);
    if (_offset < 0) {
        if (read_on_cache_miss) {
            fdb_log(log_callback,
                    (fdb_status)_offset,
                    "Error in reading the doc length metadata with offset "
                    "%" _F64
                    " from "
                    "a database file '%s'",
                    offset,
                    handle->file->filename.c_str());
        }
        return _offset;
    }

    memset(&zero_length, 0x0, sizeof(struct docio_length));
    if (memcmp(&_length, &zero_length, sizeof(struct docio_length)) == 0) {
        // If all the fields in docio_length are zero, then it means that the rest of
        // the current block, which starts at offset, is zero-filled and can be skipped.
        doc->length = zero_length;
        return (int64_t) FDB_RESULT_SUCCESS;
    }

    // checksum check
    checksum = _docio_length_checksum(_length, handle);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length body checksum mismatch error in a database file "
                "'%s'"
                " crc %x != %x (crc in doc) keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return (int64_t) FDB_RESULT_CHECKSUM_ERROR;
    }

    doc->length = _docio_length_decode(_length);
    if (doc->length.flag & DOCIO_TXN_COMMITTED) {
        // transaction commit mark
        // read the corresponding doc offset

        // If TXN_COMMITTED flag is set, this doc is not an actual doc, but a
        // transaction commit marker. Thus, all lengths should be zero.
        if (doc->length.keylen || doc->length.metalen ||
            doc->length.bodylen || doc->length.bodylen_ondisk) {
            fdb_log(log_callback,
                    FDB_RESULT_FILE_CORRUPTION,
                    "File corruption: Doc length fields in a transaction "
                    "commit marker "
                    "was not zero in a database file '%s' offset %" _F64,
                    handle->file->filename.c_str(),
                    offset);
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return (int64_t) FDB_RESULT_FILE_CORRUPTION;
        }

        uint64_t doc_offset;
        _offset = _docio_read_doc_component(handle, _offset,
                                            sizeof(doc_offset), &doc_offset,
                                            log_callback);
        if (_offset < 0) {
            fdb_log(log_callback,
                    (fdb_status)_offset,
                    "Error in reading an offset of a committed doc from an "
                    "offset %" _F64 " in a database file '%s'",
                    offset,
                    handle->file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return _offset;
        }
        doc->doc_offset = _endian_decode(doc_offset);
        // The offset of the actual document that pointed by this commit marker
        // should not be greater than the file size.
        if (doc->doc_offset > handle->file->get_pos()) {
            fdb_log(log_callback,
                    FDB_RESULT_FILE_CORRUPTION,
                    "File corruption: Offset %" _F64
                    " of the actual doc pointed by the "
                    "commit marker is greater than the size %" _F64
                    " of a database file '%s'",
                    doc->doc_offset,
                    handle->file->get_pos(),
                    handle->file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return (int64_t) FDB_RESULT_FILE_CORRUPTION;
        }
        return _offset;
    }

    if (doc->length.keylen == 0 || doc->length.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc length metadata (key length: %d) "
                "from "
                "a database file '%s' offset %" _F64,
                doc->length.keylen,
                handle->file->filename.c_str(),
                offset);
        return (int64_t) FDB_RESULT_FILE_CORRUPTION;
    }

    if (doc->key == nullptr) {
        doc->key = (void *)malloc(doc->length.keylen);
        key_alloc = 1;
    }
    if (doc->meta == nullptr && doc->length.metalen) {
        doc->meta = (void *)malloc(doc->length.metalen);
        meta_alloc = 1;
    }
    if (doc->body == nullptr && doc->length.bodylen) {
        doc->body = (void *)malloc(doc->length.bodylen);
        body_alloc = 1;
    }

    _offset = _docio_read_doc_component(handle, _offset,
                                        doc->length.keylen,
                                        doc->key,
                                        log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a key with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                doc->length.keylen,
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return _offset;
    }

    // read timestamp
    _offset = _docio_read_doc_component(handle, _offset,
                                        sizeof(timestamp_t),
                                        &_timestamp,
                                        log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a timestamp with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                sizeof(timestamp_t),
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return _offset;
    }
    doc->timestamp = _endian_decode(_timestamp);

    // copy seqeunce number (optional)
    _offset = _docio_read_doc_component(handle, _offset,
                                        sizeof(fdb_seqnum_t),
                                        (void *)&_seqnum,
                                        log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a sequence number with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                sizeof(fdb_seqnum_t),
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return _offset;
    }
    doc->seqnum = _endian_decode(_seqnum);

    _offset = _docio_read_doc_component(handle, _offset, doc->length.metalen,
                                        doc->meta, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading the doc metadata with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                doc->length.metalen,
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return _offset;
    }

#ifdef _DOC_COMP
    if (doc->length.flag & DOCIO_COMPRESSED) {
        comp_body = (void*)malloc(doc->length.bodylen_ondisk);
        _offset = _docio_read_doc_component_comp(handle, _offset, doc->length.bodylen,
                                                 doc->length.bodylen_ondisk, doc->body,
                                                 comp_body, log_callback);
        if (_offset < 0) {
            fdb_log(log_callback,
                    (fdb_status)_offset,
                    "Error in reading a compressed doc with offset %" _F64
                    ", length %d "
                    "from a database file '%s'",
                    offset,
                    doc->length.bodylen,
                    handle->file->filename.c_str());
            if (comp_body) {
                free(comp_body);
            }
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return _offset;
        }
    } else {
        _offset = _docio_read_doc_component(handle, _offset, doc->length.bodylen,
                                            doc->body, log_callback);
        if (_offset < 0) {
            fdb_log(log_callback,
                    (fdb_status)_offset,
                    "Error in reading a doc with offset %" _F64
                    ", length %d "
                    "from a database file '%s'",
                    offset,
                    doc->length.bodylen,
                    handle->file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return _offset;
        }
    }
#else
    _offset = _docio_read_doc_component(handle, _offset, doc->length.bodylen,
                                        doc->body, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a doc with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                doc->length.bodylen,
                handle->file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return _offset;
    }
#endif

    uint32_t crc_file, crc;
    _offset = _docio_read_doc_component(handle, _offset, sizeof(crc_file),
                                        (void *)&crc_file, log_callback);
    if (_offset < 0) {
        fdb_log(log_callback,
                (fdb_status)_offset,
                "Error in reading a doc's CRC value with offset %" _F64
                ", length %d "
                "from a database file '%s'",
                offset,
                sizeof(crc_file),
                handle->file->filename.c_str());
        if (comp_body) {
            free(comp_body);
        }
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return _offset;
    }

    crc = get_checksum(reinterpret_cast<const uint8_t*>(&_length),
                       sizeof(_length),
                       handle->file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(doc->key),
                       doc->length.keylen,
                       crc,
                       handle->file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(&_timestamp),
                       sizeof(timestamp_t),
                       crc,
                       handle->file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(&_seqnum),
                       sizeof(fdb_seqnum_t),
                       crc,
                       handle->file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(doc->meta),
                       doc->length.metalen,
                       crc,
                       handle->file->crc_mode);

    if (doc->length.flag & DOCIO_COMPRESSED) {
        crc = get_checksum(reinterpret_cast<const uint8_t*>(comp_body),
                           doc->length.bodylen_ondisk,
                           crc,
                           handle->file->crc_mode);
        if (comp_body) {
            free(comp_body);
        }
    } else {
        crc = get_checksum(reinterpret_cast<const uint8_t*>(doc->body),
                           doc->length.bodylen,
                           crc,
                           handle->file->crc_mode);
    }
    if (crc != crc_file) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_body checksum mismatch error in a database file '%s'"
                " crc %x != %x (crc in doc) keylen %d metalen %d bodylen %d "
                "bodylen_ondisk %d offset %" _F64,
                handle->file->filename.c_str(),
                crc,
                crc_file,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return (int64_t) FDB_RESULT_CHECKSUM_ERROR;
    }

    uint8_t free_meta = meta_alloc && !doc->length.metalen;
    uint8_t free_body = body_alloc && !doc->length.bodylen;
    free_docio_object(doc, 0, free_meta, free_body);

    return _offset;
}

size_t docio_batch_read_docs(struct docio_handle *handle,
                             uint64_t *offset_array,
                             struct docio_object *doc_array,
                             size_t array_size,
                             size_t data_size_threshold,
                             size_t batch_size_threshold,
                             bool keymeta_only)
{
    size_t i = 0;
    size_t sum_doc_size = 0;
    size_t doc_idx = 0;
    uint64_t _offset = 0;

    for (i = 0; i < array_size && i < batch_size_threshold &&
           sum_doc_size < data_size_threshold; ++i) {
        memset(&doc_array[doc_idx], 0x0, sizeof(struct docio_object));
        if (keymeta_only) {
            _offset = docio_read_doc_key_meta(
                    handle, offset_array[i], &doc_array[doc_idx], true);
        } else {
            _offset = docio_read_doc(
                    handle, offset_array[i], &doc_array[doc_idx], true);
        }
        if (_offset <= 0) {
            ++doc_idx; // Error in reading a doc.
        } else {
            sum_doc_size += _fdb_get_docsize(doc_array[doc_idx].length);
            if (keymeta_only) {
                sum_doc_size -= doc_array[doc_idx].length.bodylen_ondisk;
            }
            ++doc_idx;
        }
    }

    return doc_idx;
}

bool docio_check_buffer(struct docio_handle *handle,
                        bid_t bid,
                        uint64_t sb_bmp_revnum)
{
    err_log_callback *log_callback = handle->log_callback;
    _docio_read_through_buffer(handle, bid, log_callback, true);
    return _docio_check_buffer(handle, sb_bmp_revnum);
}

