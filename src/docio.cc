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

#include <array>
#include <vector>

#include "docio.h"
#include "wal.h"
#include "fdb_internal.h"
#include "version.h"
#include "snappy-c.h"

std::expected<std::unique_ptr<DocioHandle>, fdb_status> DocioHandle::create(
        FileMgr* file,
        bool compress_document_body,
        ErrLogCallback* log_callback) {
    auto handle = std::make_unique<DocioHandle>();
    handle->file = file;
    handle->log_callback = log_callback;
    handle->compress_document_body = compress_document_body;
    handle->readbuffer = make_aligned_buffer(file->blocksize);
    if (!handle->readbuffer) {
        fdb_log(nullptr,
                FDB_RESULT_ALLOC_FAIL,
                "(DocioHandle::create) make_aligned_buffer failed: database "
                "file '{}'\n",
                file->filename.c_str());
        return std::unexpected(FDB_RESULT_ALLOC_FAIL);
    }
    return handle;
}

#define _add_blk_marker(file, bid, blocksize, marker, log_callback)     \
    (file)->write_offset((bid),                                         \
                         (blocksize),                                   \
                         std::span<uint8_t>((marker), BLK_MARKER_SIZE), \
                         (false),                                       \
                         (log_callback))

fdb_status DocioHandle::fill_zero(bid_t bid, size_t pos) {
    // Fill next few bytes (sizeof(DocioLength)) with zero
    // to avoid false positive DocioLength checksum during file scanning.
    // (Note that the checksum value of zero-filled DocioLength is 0x6F.)

    size_t blocksize = file->blocksize;
    std::array<uint8_t, sizeof(DocioLength)> zerobuf{};

    if (ver_non_consecutive_doc(file->version)) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }

    if (pos + zerobuf.size() <= blocksize) {
        // enough space in the block
        return file->write_offset(bid, pos, zerobuf, false, log_callback);
    }
    // lack of space .. we don't need to fill zero bytes.
    return FDB_RESULT_SUCCESS;
}

std::expected<bid_t, fdb_status> DocioHandle::append_doc_raw(
        std::span<uint8_t> buf) {
    const uint64_t size = buf.size();
    uint32_t offset;
    uint8_t marker[BLK_MARKER_SIZE];
    size_t blocksize = file->blocksize;
    size_t real_blocksize = blocksize;
    size_t remaining_space;
    bool non_consecutive = ver_non_consecutive_doc(file->version);
    DocBlkMeta blk_meta;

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

    if (curblock == BLK_NOT_FOUND) {
        // allocate new block
        cur_bmp_revnum_hash = file->get_sb_bmp_revnum() & BMP_REVNUM_MASK;
        curblock = file->alloc(log_callback);
        curpos = 0;
    }
    if (!file->is_writable(curblock)) {
        // mark remaining space in old block as stale
        if (curpos < real_blocksize) {
            // this function will calculate block marker size automatically.
            file->mark_stale(real_blocksize * curblock + curpos,
                             blocksize - curpos);
        }
        // allocate new block
        cur_bmp_revnum_hash = file->get_sb_bmp_revnum() & BMP_REVNUM_MASK;
        curblock = file->alloc(log_callback);
        curpos = 0;
    }
    blk_meta.sb_bmp_revnum_hash = _endian_encode(cur_bmp_revnum_hash);

    remaining_space = blocksize - curpos;
    if (size <= remaining_space) {
        fdb_status fs = FDB_RESULT_SUCCESS;
        // simply append to current block
        offset = curpos;

        if (non_consecutive) {
            // set next BID
            blk_meta.next_bid = BLK_NOT_FOUND;
            // write meta
            fs = file->write_offset(
                    curblock,
                    blocksize,
                    std::span<uint8_t>(reinterpret_cast<uint8_t*>(&blk_meta),
                                       sizeof(blk_meta)),
                    false,
                    log_callback);
        } else {
            fs = _add_blk_marker(
                    file, curblock, blocksize, marker, log_callback);
        }


        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in appending a doc block marker for a block id {} "
                    "into a database file '{}'",
                    curblock,
                    file->filename.c_str());
            return std::unexpected(fs);
        }
        fs = file->write_offset(
                curblock, offset, buf, (size == remaining_space), log_callback);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in writing a doc block with id {}, offset {}, size "
                    "{} to a database file '{}'",
                    curblock,
                    offset,
                    size,
                    file->filename.c_str());
            return std::unexpected(fs);
        }
        curpos += size;

        fs = fill_zero(curblock, curpos);
        if (fs != FDB_RESULT_SUCCESS) {
            return std::unexpected(fs);
        }

        return curblock * real_blocksize + offset;
    }
    // insufficient space to fit entire document into current block
    bid_t begin, end, i, startpos;
    bid_t block_list_size = 0;
    uint32_t nblock = size / blocksize;
    uint32_t remain = size % blocksize;
    uint64_t remainsize = size;
    fdb_status fs = FDB_RESULT_SUCCESS;

    // as blocks may not be consecutive, we need to maintain
    // the list of BIDs. The number of blocks depends on the size of the
    // document, so these must not be allocated on the stack.
    std::vector<bid_t> block_list(nblock + 1);
    std::vector<uint16_t> bmp_revnum_list(nblock + 1);

    // Simple append mode
    // The given doc is appended at the byte offset right next the last doc.
    // Note that block allocation can be non-consecutive.
    offset = blocksize - curpos;

    if (non_consecutive) {
        // new version: support non-consecutive allocation

        bool new_block = false;
        bool start_from_new_block = false;

        if (remain > offset) {
            // if the current block cannot accommodate the remaining length
            // of the document, allocate an additional block.
            new_block = true;
        }

        block_list_size = nblock + ((new_block) ? 1 : 0);
        for (i = 0; i < block_list_size; ++i) {
            bmp_revnum_list[i] = file->get_sb_bmp_revnum() & BMP_REVNUM_MASK;
            block_list[i] = file->alloc(log_callback);

            if (i == 0 && curblock != BLK_NOT_FOUND &&
                block_list[i] > curblock + 1) {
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
            fs = file->write_offset(
                    curblock,
                    blocksize,
                    std::span<uint8_t>(reinterpret_cast<uint8_t*>(&blk_meta),
                                       sizeof(blk_meta)),
                    false,
                    log_callback);
            if (fs != FDB_RESULT_SUCCESS) {
                fdb_log(log_callback,
                        fs,
                        "Error in appending a doc block metadata for a block "
                        "id {} into a database file '{}'",
                        curblock,
                        file->filename.c_str());
                return std::unexpected(fs);
            }

            // write the front part of the doc
            if (offset > 0) {
                fs = file->write_offset(curblock,
                                        curpos,
                                        buf.subspan(0, offset),
                                        true, // mark block as immutable
                                        log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Error in writing a doc block with id {}, offset "
                            "{}, size {} to a database file '{}'",
                            curblock,
                            offset,
                            size,
                            file->filename.c_str());
                    return std::unexpected(fs);
                }
            }
            remainsize -= offset;

            startpos = curblock * real_blocksize + curpos;
        } else {
            // mark remaining space in the current block as stale
            if (curblock != BLK_NOT_FOUND && curpos < real_blocksize) {
                file->mark_stale(real_blocksize * curblock + curpos,
                                 blocksize - curpos);
            }
            offset = 0;
            startpos = block_list[0] * real_blocksize;
        }

    } else {
        // old version: consecutive allocation only

        if (file->alloc_multiple_cond(curblock + 1,
                                      nblock + ((remain > offset) ? 1 : 0),
                                      &begin,
                                      &end,
                                      log_callback) == curblock + 1) {
            // start from current block
            if (begin != (curblock + 1)) {
                fdb_log(log_callback,
                        fs,
                        "Error in allocating blocks starting from block id {} "
                        "in a database file '{}'",
                        curblock + 1,
                        file->filename.c_str());
                return std::unexpected(FDB_RESULT_ALLOC_FAIL);
            }

            fs = _add_blk_marker(
                    file, curblock, blocksize, marker, log_callback);
            if (fs != FDB_RESULT_SUCCESS) {
                fdb_log(log_callback,
                        fs,
                        "Error in appending a doc block marker for a block id "
                        "{} into a database file '{}'",
                        curblock,
                        file->filename.c_str());
                return std::unexpected(fs);
            }
            if (offset > 0) {
                fs = file->write_offset(curblock,
                                        curpos,
                                        buf.subspan(0, offset),
                                        true, // mark block as immutable
                                        log_callback);
                if (fs != FDB_RESULT_SUCCESS) {
                    fdb_log(log_callback,
                            fs,
                            "Error in writing a doc block with id {}, offset "
                            "{}, size {} to a database file '{}'",
                            curblock,
                            offset,
                            size,
                            file->filename.c_str());
                    return std::unexpected(fs);
                }
            }
            remainsize -= offset;

            startpos = curblock * real_blocksize + curpos;
        } else {
            // next block to be allocated is not continuous
            // mark remaining space in the old block as stale
            if (curblock != BLK_NOT_FOUND && curpos < real_blocksize) {
                file->mark_stale(real_blocksize * curblock + curpos,
                                 blocksize - curpos);
            }
            // allocate new multiple blocks
            file->alloc_multiple(nblock + ((remain > 0) ? 1 : 0),
                                 &begin,
                                 &end,
                                 log_callback);
            offset = 0;

            startpos = begin * real_blocksize;
        }

        block_list_size = end - begin + 1;
        for (i = 0; i < block_list_size; ++i) {
            block_list[i] = begin + i;
        }

    } // if (non_consecutive)

    for (i = 0; i < block_list_size; ++i) {
        curblock = block_list[i];
        cur_bmp_revnum_hash = bmp_revnum_list[i];
        blk_meta.sb_bmp_revnum_hash = _endian_encode(cur_bmp_revnum_hash);

        if (non_consecutive) {
            if (i < block_list_size - 1) {
                blk_meta.next_bid = _endian_encode(block_list[i + 1]);
            } else {
                // the last block .. set next BID '0xffff...'
                memset(&blk_meta.next_bid, 0xff, sizeof(blk_meta.next_bid));
            }
        }

        // write meta (new) or block marker (old)
        if (non_consecutive) {
            fs = file->write_offset(
                    curblock,
                    blocksize,
                    std::span<uint8_t>(reinterpret_cast<uint8_t*>(&blk_meta),
                                       sizeof(blk_meta)),
                    false,
                    log_callback);
        } else {
            fs = _add_blk_marker(
                    file, block_list[i], blocksize, marker, log_callback);
        }
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in appending a doc block marker for a block id {} "
                    "into a database file '{}'",
                    block_list[i],
                    file->filename.c_str());
            return std::unexpected(fs);
        }

        if (remainsize >= blocksize) {
            // write entire block

            fs = file->write_offset(block_list[i],
                                    0,
                                    buf.subspan(offset, blocksize),
                                    true, // mark block as immutable
                                    log_callback);
            if (fs != FDB_RESULT_SUCCESS) {
                fdb_log(log_callback,
                        fs,
                        "Error in writing an entire doc block with id {}, size "
                        "{} to a database file '{}'",
                        block_list[i],
                        blocksize,
                        file->filename.c_str());
                return std::unexpected(fs);
            }
            offset += blocksize;
            remainsize -= blocksize;
            curpos = blocksize;

        } else {
            // write rest of document
            fdb_assert(i == block_list_size - 1, i, block_list_size - 1);

            fs = file->write_offset(block_list[i],
                                    0,
                                    buf.subspan(offset, remainsize),
                                    (remainsize == blocksize),
                                    log_callback);
            if (fs != FDB_RESULT_SUCCESS) {
                fdb_log(log_callback,
                        fs,
                        "Error in writing a doc block with id {}, size {} to a "
                        "database file '{}'",
                        block_list[i],
                        remainsize,
                        file->filename.c_str());
                return std::unexpected(fs);
            }
            offset += remainsize;
            curpos = remainsize;

            fs = fill_zero(block_list[i], curpos);
            if (fs != FDB_RESULT_SUCCESS) {
                return std::unexpected(fs);
            }
        }
    }

    return startpos;
}

inline DocioLength _docio_length_encode(DocioLength length) {
    DocioLength ret;
    ret = length;
    ret.keylen = _endian_encode(length.keylen);
    ret.metalen = _endian_encode(length.metalen);
    ret.bodylen = _endian_encode(length.bodylen);
    ret.bodylen_ondisk = _endian_encode(length.bodylen_ondisk);
    return ret;
}
inline DocioLength _docio_length_decode(DocioLength length) {
    DocioLength ret;
    ret = length;
    ret.keylen = _endian_decode(length.keylen);
    ret.metalen = _endian_decode(length.metalen);
    ret.bodylen = _endian_decode(length.bodylen);
    ret.bodylen_ondisk = _endian_decode(length.bodylen_ondisk);
    return ret;
}

uint8_t DocioHandle::length_checksum(DocioLength length) const {
    return uint8_t(get_checksum(reinterpret_cast<const uint8_t*>(&length),
                                sizeof(keylen_t) + sizeof(uint16_t) +
                                        sizeof(uint32_t) * 2,
                                file->crc_mode) &
                   0xff);
}

std::expected<bid_t, fdb_status> DocioHandle::append_doc_impl(
        DocioObject* doc) {
    size_t _len;
    uint32_t offset = 0;
    uint32_t crc;
    uint64_t docsize;
    fdb_seqnum_t _seqnum;
    timestamp_t _timestamp;
    DocioLength length, _length;

    length = doc->length;
    length.bodylen_ondisk = length.bodylen;

    int ret;
    std::vector<uint8_t> compbuf;
    uint32_t compbuf_len = 0;
    if (doc->length.bodylen > 0 && compress_document_body) {
        compbuf_len = snappy_max_compressed_length(length.bodylen);
        compbuf.resize(compbuf_len);

        _len = compbuf_len;
        ret = snappy_compress(reinterpret_cast<const char*>(doc->body),
                              length.bodylen,
                              reinterpret_cast<char*>(compbuf.data()),
                              &_len);
        if (ret < 0) { // LCOV_EXCL_START
            fdb_log(log_callback,
                    FDB_RESULT_COMPRESSION_FAIL,
                    "Error in compressing the doc body of key '{}' from a "
                    "database file '{}'",
                    (char*)doc->key,
                    file->filename.c_str());
            return std::unexpected(FDB_RESULT_COMPRESSION_FAIL);
        } // LCOV_EXCL_STOP

        length.bodylen_ondisk = compbuf_len = _len;
        length.flag |= DOCIO_COMPRESSED;

        docsize = sizeof(DocioLength) + length.keylen + length.metalen;
        docsize += compbuf_len;
    } else {
        docsize = sizeof(DocioLength) + length.keylen + length.metalen +
                  length.bodylen;
        compbuf_len = length.bodylen;
    }
    docsize += sizeof(timestamp_t);

    docsize += sizeof(fdb_seqnum_t);

    docsize += sizeof(crc);

    doc->length = length;
    std::vector<uint8_t> buf(docsize);

    _length = _docio_length_encode(length);

    // calculate checksum of LENGTH using crc
    _length.checksum = length_checksum(_length);

    memcpy(buf.data() + offset, &_length, sizeof(DocioLength));
    offset += sizeof(DocioLength);

    // copy key
    memcpy(buf.data() + offset, doc->key, length.keylen);
    offset += length.keylen;

    // copy timestamp
    _timestamp = _endian_encode(doc->timestamp);
    memcpy(buf.data() + offset, &_timestamp, sizeof(_timestamp));
    offset += sizeof(_timestamp);

    // copy seqeunce number (optional)
    _seqnum = _endian_encode(doc->seqnum);
    memcpy(buf.data() + offset, &_seqnum, sizeof(fdb_seqnum_t));
    offset += sizeof(fdb_seqnum_t);

    // copy metadata (optional)
    if (length.metalen > 0) {
        memcpy(buf.data() + offset, doc->meta, length.metalen);
        offset += length.metalen;
    }

    // copy body (optional)
    if (length.bodylen > 0) {
        if (length.flag & DOCIO_COMPRESSED) {
            // compressed body
            if (!compbuf.empty()) {
                memcpy(buf.data() + offset, compbuf.data(), compbuf_len);
                offset += compbuf_len;
            }
        } else {
            memcpy(buf.data() + offset, doc->body, length.bodylen);
            offset += length.bodylen;
        }
    }

    crc = get_checksum(buf.data(), docsize - sizeof(crc), file->crc_mode);
    memcpy(buf.data() + offset, &crc, sizeof(crc));

    return append_doc_raw(buf);
}

std::expected<bid_t, fdb_status> DocioHandle::append_doc(DocioObject* doc,
                                                         uint8_t deleted) {
    doc->length.flag = DOCIO_NORMAL;
    if (deleted) {
        doc->length.flag |= DOCIO_DELETED;
    }
    return append_doc_impl(doc);
}

std::expected<bid_t, fdb_status> DocioHandle::append_doc_system(
        DocioObject* doc) {
    doc->length.flag = DOCIO_NORMAL | DOCIO_SYSTEM;
    return append_doc_impl(doc);
}

fdb_status DocioHandle::read_through_buffer(bid_t bid,
                                            bool read_on_cache_miss) {
    fdb_status status = FDB_RESULT_SUCCESS;

    // if superblock's BMP revnum has been changed,
    // then 'lastbid' should be reset as it might be reused.
    if (lastbid != BLK_NOT_FOUND &&
        file->get_sb_bmp_revnum() != lastBmpRevnum) {
        lastbid = BLK_NOT_FOUND;
    }

    // to reduce the overhead from memcpy the same block
    if (lastbid != bid) {
        status = file->read(
                bid, readbuffer.get(), log_callback, read_on_cache_miss);
        if (status != FDB_RESULT_SUCCESS) {
            if (read_on_cache_miss) {
                fdb_log(log_callback,
                        status,
                        "Error in reading a doc block with id {} from a "
                        "database file '{}'",
                        bid,
                        file->filename.c_str());
            }
            // we must reset 'lastbid' here because now 'readbuffer'
            // may contain other data unrelated to 'lastbid'.
            lastbid = BLK_NOT_FOUND;
            return status;
        }

        if (file->is_writable(bid)) {
            // this block can be modified later .. must be re-read
            lastbid = BLK_NOT_FOUND;
        } else {
            lastbid = bid;
            lastBmpRevnum = file->get_sb_bmp_revnum();
        }
    }

    return status;
}

bool DocioHandle::is_valid_read_buffer(uint64_t bmp_revnum) {
    size_t blocksize = file->blocksize;
    bool non_consecutive = ver_non_consecutive_doc(file->version);
    DocBlkMeta blk_meta;

    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
        memcpy(&blk_meta, readbuffer.get() + blocksize, sizeof(blk_meta));
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
        memcpy(&blk_meta.marker,
               readbuffer.get() + blocksize,
               sizeof(blk_meta.marker));
    }

    if (blk_meta.marker != BLK_MARKER_DOC) {
        return false;
    }

    if (non_consecutive && bmp_revnum != (uint64_t)-1) {
        uint16_t revnum_hash = _endian_decode(blk_meta.sb_bmp_revnum_hash);
        if (revnum_hash == (bmp_revnum & BMP_REVNUM_MASK)) {
            return true;
        }
        return false;
    }
    return true;
}

std::expected<uint64_t, fdb_status> DocioHandle::read_length(
        uint64_t offset, DocioLength* length, bool read_on_cache_miss) {
    if (file == nullptr) {
        fdb_log(log_callback, FDB_RESULT_INVALID_ARGS, "Error in reading a doc length");
        return std::unexpected(FDB_RESULT_INVALID_ARGS);
    }
    size_t blocksize = file->blocksize;
    size_t real_blocksize = blocksize;
    bool non_consecutive = ver_non_consecutive_doc(file->version);
    DocBlkMeta blk_meta;
    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }

    bid_t bid = offset / real_blocksize;
    uint32_t pos = offset % real_blocksize;
    void* buf = readbuffer.get();
    uint32_t restsize = 0;

    if (blocksize > pos) {
        restsize = blocksize - pos;
    }

    // read length structure
    fdb_status fs = read_through_buffer(bid, read_on_cache_miss);
    if (fs != FDB_RESULT_SUCCESS) {
        if (read_on_cache_miss) {
            fdb_log(log_callback,
                    fs,
                    "Error in reading a doc length from offset {} in block id "
                    "{} from a database file '{}'",
                    offset,
                    bid,
                    file->filename.c_str());
        }
        return std::unexpected(fs);
    }
    if (!is_valid_read_buffer((uint64_t)-1)) {
        return std::unexpected(FDB_RESULT_READ_FAIL);
    }

    if (restsize >= sizeof(DocioLength)) {
        memcpy(length, (uint8_t*)buf + pos, sizeof(DocioLength));
        pos += sizeof(DocioLength);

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
                memset(length, 0x0, sizeof(DocioLength));
                return offset;
            }
        } else {
            bid++;
        }

        fs = read_through_buffer(bid, true);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in reading a doc length from an additional block "
                    "offset {} in block id {} from a database file '{}'",
                    offset,
                    bid,
                    file->filename.c_str());
            return std::unexpected(fs);
        }
        if (!is_valid_read_buffer((uint64_t)-1)) {
            return std::unexpected(FDB_RESULT_READ_FAIL);
        }
        // memcpy rest of data
        memcpy((uint8_t*)length + restsize,
               buf,
               sizeof(DocioLength) - restsize);
        pos = sizeof(DocioLength) - restsize;
    }

    return bid * real_blocksize + pos;
}

std::expected<uint64_t, fdb_status> DocioHandle::read_doc_component(
        uint64_t offset, std::span<uint8_t> buf_out) {
    const uint32_t len = static_cast<uint32_t>(buf_out.size());
    uint32_t rest_len;
    size_t blocksize = file->blocksize;
    size_t real_blocksize = blocksize;
    bool non_consecutive = ver_non_consecutive_doc(file->version);
    DocBlkMeta blk_meta;
    if (non_consecutive) {
        // new version: support non-consecutive document block
        blocksize -= DOCBLK_META_SIZE;
    } else {
        // old version: block marker only
        blocksize -= BLK_MARKER_SIZE;
    }

    bid_t bid = offset / real_blocksize;
    uint32_t pos = offset % real_blocksize;
    void* buf = readbuffer.get();
    uint32_t restsize;
    fdb_status fs = FDB_RESULT_SUCCESS;

    rest_len = len;

    while(rest_len > 0) {
        fs = read_through_buffer(bid, true);
        if (fs != FDB_RESULT_SUCCESS) {
            fdb_log(log_callback,
                    fs,
                    "Error in reading a doc block with block id {} from a "
                    "database file '{}'",
                    bid,
                    file->filename.c_str());
            return std::unexpected(fs);
        }
        restsize = blocksize - pos;

        if (restsize >= rest_len) {
            memcpy(buf_out.data() + (len - rest_len),
                   static_cast<uint8_t*>(buf) + pos,
                   rest_len);
            pos += rest_len;
            rest_len = 0;
        }else{
            memcpy(buf_out.data() + (len - rest_len),
                   static_cast<uint8_t*>(buf) + pos,
                   restsize);

            if (non_consecutive) {
                memcpy(&blk_meta, (uint8_t*)buf + blocksize, sizeof(blk_meta));
                bid = _endian_decode(blk_meta.next_bid);
            } else {
                bid++;
            }

            pos = 0;
            rest_len -= restsize;

            if (rest_len > 0 && bid >= file->get_pos() / file->blocksize) {
                // no more data in the file .. the file is corrupted
                fdb_log(log_callback,
                        FDB_RESULT_FILE_CORRUPTION,
                        "Fatal error!!! Database file '{}' is corrupted.",
                        file->filename.c_str());
                return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
            }
        }
    }

    return bid * real_blocksize + pos;
}

std::expected<uint64_t, fdb_status> DocioHandle::read_doc_component_comp(
        uint64_t offset,
        std::span<uint8_t> buf_out,
        std::span<uint8_t> comp_data_out) {
    int ret;
    const uint32_t len = static_cast<uint32_t>(buf_out.size());
    size_t uncomp_size;

    auto next_offset = read_doc_component(offset, comp_data_out);
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading the file with offset {}, length {} from a "
                "database file '{}'",
                offset,
                len,
                file->filename.c_str());
        return next_offset;
    }

    uncomp_size = len;
    ret = snappy_uncompress(reinterpret_cast<const char*>(comp_data_out.data()),
                            comp_data_out.size(),
                            reinterpret_cast<char*>(buf_out.data()),
                            &uncomp_size);
    if (ret < 0) {
        fdb_log(log_callback,
                FDB_RESULT_COMPRESSION_FAIL,
                "Error in decompressing the data that was read with the file "
                "offset {}, length {} from a database file '{}'",
                offset,
                len,
                file->filename.c_str());
        return std::unexpected(FDB_RESULT_COMPRESSION_FAIL);
    }
    if (uncomp_size != len) {
        fdb_log(log_callback,
                FDB_RESULT_COMPRESSION_FAIL,
                "Error in decompressing the data with the file offset {} in a "
                "database file '{}', because the uncompressed length {} is not "
                "same as the expected length {}",
                offset,
                file->filename.c_str(),
                uncomp_size,
                len);
        return std::unexpected(FDB_RESULT_COMPRESSION_FAIL);
    }
    return *next_offset;
}

std::expected<DocioLength, fdb_status> DocioHandle::read_doc_length(
        uint64_t offset) {
    uint8_t checksum;
    DocioLength _length, zero_length;

    auto next_offset = read_length(offset, &_length, true);
    if (!next_offset) {
        return std::unexpected(next_offset.error());
    }

    memset(&zero_length, 0x0, sizeof(DocioLength));
    if (memcmp(&_length, &zero_length, sizeof(DocioLength)) == 0) {
        // If all the fields in DocioLength are zero, then it means that the
        // rest of the current block, which starts at offset, is zero-filled and
        // can be skipped.
        return zero_length;
    }

    // checksum check
    checksum = length_checksum(_length);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length checksum mismatch error in a database file '{}' "
                "crc {:x} != {:x} (crc in doc) keylen {} metalen {} bodylen {} "
                "bodylen_ondisk {} offset {}",
                file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return std::unexpected(FDB_RESULT_CHECKSUM_ERROR);
    }

    DocioLength decoded = _docio_length_decode(_length);
    if (decoded.keylen == 0 || decoded.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc length metadata in file {} crc {:x} "
                "keylen {} metalen {} bodylen {} bodylen_ondisk {} offset {}",
                file->filename.c_str(),
                checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
    }

    return decoded;
}

std::expected<keylen_t, fdb_status> DocioHandle::read_doc_key(
        uint64_t offset, std::span<uint8_t> keybuf) {
    uint8_t checksum;
    DocioLength length, _length, zero_length;

    auto next_offset = read_length(offset, &_length, true);
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading the doc length metadata with offset {} from "
                "a database file '{}'",
                offset,
                file->filename.c_str());
        return std::unexpected(next_offset.error());
    }

    memset(&zero_length, 0x0, sizeof(DocioLength));
    if (memcmp(&_length, &zero_length, sizeof(DocioLength)) == 0) {
        // If all the fields in DocioLength are zero, then it means that the
        // rest of the current block, which starts at offset, is zero-filled and
        // can be skipped.
        return keylen_t{0};
    }

    // checksum check
    checksum = length_checksum(_length);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length key checksum mismatch error in a database file "
                "'{}' crc {:x} != {:x} (crc in doc) keylen {} metalen {} "
                "bodylen {} bodylen_ondisk {} offset {}",
                file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return std::unexpected(FDB_RESULT_CHECKSUM_ERROR);
    }

    length = _docio_length_decode(_length);
    if (length.keylen == 0 || length.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc key length metadata in file {} crc "
                "{:x} keylen {} metalen {} bodylen {} bodylen_ondisk {} offset "
                "{}",
                file->filename.c_str(),
                checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
    }

    if (length.keylen > keybuf.size()) {
        return std::unexpected(FDB_RESULT_INVALID_ARGS);
    }

    next_offset = read_doc_component(*next_offset, keybuf.first(length.keylen));
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a key with offset {}, length {} from a "
                "database file '{}'",
                offset,
                length.keylen,
                file->filename.c_str());
        return std::unexpected(next_offset.error());
    }

    return length.keylen;
}

void free_docio_object(DocioObject* doc,
                       uint8_t key_alloc,
                       uint8_t meta_alloc,
                       uint8_t body_alloc) {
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

std::expected<uint64_t, fdb_status> DocioHandle::read_doc_key_meta(
        uint64_t offset, DocioObject* doc, bool read_on_cache_miss) {
    uint8_t checksum;
    int key_alloc = 0;
    int meta_alloc = 0;
    fdb_seqnum_t _seqnum;
    timestamp_t _timestamp;
    DocioLength _length, zero_length;

    auto next_offset = read_length(offset, &_length, read_on_cache_miss);
    if (!next_offset) {
        if (read_on_cache_miss) {
            fdb_log(log_callback,
                    next_offset.error(),
                    "Error in reading the doc length metadata with offset {} "
                    "from a database file '{}'",
                    offset,
                    file->filename.c_str());
        }
        return next_offset;
    }

    memset(&zero_length, 0x0, sizeof(DocioLength));
    if (memcmp(&_length, &zero_length, sizeof(DocioLength)) == 0) {
        // If all the fields in DocioLength are zero, then it means that the
        // rest of the current block, which starts at offset, is zero-filled and
        // can be skipped.
        doc->length = zero_length;
        return uint64_t{0};
    }

    // checksum check
    checksum = length_checksum(_length);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length meta checksum mismatch error in a database file "
                "'{}' crc {:x} != {:x} (crc in doc) keylen {} metalen {} "
                "bodylen {} bodylen_ondisk {} offset {}",
                file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return std::unexpected(FDB_RESULT_CHECKSUM_ERROR);
    }

    doc->length = _docio_length_decode(_length);
    if (doc->length.keylen == 0 || doc->length.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc length metadata (key length: {}) "
                "from a database file '{}'",
                doc->length.keylen,
                file->filename.c_str());
        return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
    }

    if (doc->key == nullptr) {
        doc->key = (void *)malloc(doc->length.keylen);
        key_alloc = 1;
    }
    if (doc->meta == nullptr && doc->length.metalen) {
        doc->meta = (void *)malloc(doc->length.metalen);
        meta_alloc = 1;
    }

    next_offset = read_doc_component(
            *next_offset,
            {static_cast<uint8_t*>(doc->key), doc->length.keylen});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a key with offset {}, length {} from a "
                "database file '{}'",
                offset,
                doc->length.keylen,
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return next_offset;
    }

    // read timestamp
    next_offset = read_doc_component(
            *next_offset,
            {reinterpret_cast<uint8_t*>(&_timestamp), sizeof(timestamp_t)});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a timestamp with offset {}, length {} from a "
                "database file '{}'",
                offset,
                sizeof(timestamp_t),
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return next_offset;
    }
    doc->timestamp = _endian_decode(_timestamp);

    // copy sequence number (optional)
    next_offset = read_doc_component(
            *next_offset,
            {reinterpret_cast<uint8_t*>(&_seqnum), sizeof(fdb_seqnum_t)});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a sequence number with offset {}, length {} "
                "from a database file '{}'",
                offset,
                sizeof(fdb_seqnum_t),
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return next_offset;
    }
    doc->seqnum = _endian_decode(_seqnum);

    next_offset = read_doc_component(
            *next_offset,
            {static_cast<uint8_t*>(doc->meta), doc->length.metalen});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading the doc metadata with offset {}, length {} "
                "from a database file '{}'",
                offset,
                doc->length.metalen,
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, 0);
        return next_offset;
    }

    uint8_t free_meta = meta_alloc && !doc->length.metalen;
    free_docio_object(doc, 0, free_meta, 0);

    return *next_offset;
}

std::expected<uint64_t, fdb_status> DocioHandle::read_doc(
        uint64_t offset, DocioObject* doc, bool read_on_cache_miss) {
    uint8_t checksum;
    int key_alloc = 0;
    int meta_alloc = 0;
    int body_alloc = 0;
    fdb_seqnum_t _seqnum;
    timestamp_t _timestamp;
    std::vector<uint8_t> comp_body;
    DocioLength _length, zero_length;

    auto next_offset = read_length(offset, &_length, read_on_cache_miss);
    if (!next_offset) {
        if (read_on_cache_miss) {
            fdb_log(log_callback,
                    next_offset.error(),
                    "Error in reading the doc length metadata with offset {} "
                    "from a database file '{}'",
                    offset,
                    file->filename.c_str());
        }
        return next_offset;
    }

    memset(&zero_length, 0x0, sizeof(DocioLength));
    if (memcmp(&_length, &zero_length, sizeof(DocioLength)) == 0) {
        // If all the fields in DocioLength are zero, then it means that the
        // rest of the current block, which starts at offset, is zero-filled and
        // can be skipped.
        doc->length = zero_length;
        return uint64_t{0};
    }

    // checksum check
    checksum = length_checksum(_length);
    if (checksum != _length.checksum) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_length body checksum mismatch error in a database file "
                "'{}' crc {:x} != {:x} (crc in doc) keylen {} metalen {} "
                "bodylen {} bodylen_ondisk {} offset {}",
                file->filename.c_str(),
                checksum,
                _length.checksum,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        return std::unexpected(FDB_RESULT_CHECKSUM_ERROR);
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
                    "commit marker was not zero in a database file '{}' offset "
                    "{}",
                    file->filename.c_str(),
                    offset);
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
        }

        uint64_t doc_offset;
        next_offset = read_doc_component(
                *next_offset,
                {reinterpret_cast<uint8_t*>(&doc_offset), sizeof(doc_offset)});
        if (!next_offset) {
            fdb_log(log_callback,
                    next_offset.error(),
                    "Error in reading an offset of a committed doc from an "
                    "offset {} in a database file '{}'",
                    offset,
                    file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return next_offset;
        }
        doc->doc_offset = _endian_decode(doc_offset);
        // The offset of the actual document that pointed by this commit marker
        // should not be greater than the file size.
        if (doc->doc_offset > file->get_pos()) {
            fdb_log(log_callback,
                    FDB_RESULT_FILE_CORRUPTION,
                    "File corruption: Offset {} of the actual doc pointed by "
                    "the commit marker is greater than the size {} of a "
                    "database file '{}'",
                    doc->doc_offset,
                    file->get_pos(),
                    file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
        }
        return *next_offset;
    }

    if (doc->length.keylen == 0 || doc->length.keylen > FDB_MAX_KEYLEN_INTERNAL) {
        fdb_log(log_callback,
                FDB_RESULT_FILE_CORRUPTION,
                "Error in decoding the doc length metadata (key length: {}) "
                "from a database file '{}' offset {}",
                doc->length.keylen,
                file->filename.c_str(),
                offset);
        return std::unexpected(FDB_RESULT_FILE_CORRUPTION);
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

    next_offset = read_doc_component(
            *next_offset,
            {static_cast<uint8_t*>(doc->key), doc->length.keylen});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a key with offset {}, length {} from a "
                "database file '{}'",
                offset,
                doc->length.keylen,
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return next_offset;
    }

    // read timestamp
    next_offset = read_doc_component(
            *next_offset,
            {reinterpret_cast<uint8_t*>(&_timestamp), sizeof(timestamp_t)});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a timestamp with offset {}, length {} from a "
                "database file '{}'",
                offset,
                sizeof(timestamp_t),
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return next_offset;
    }
    doc->timestamp = _endian_decode(_timestamp);

    // copy seqeunce number (optional)
    next_offset = read_doc_component(
            *next_offset,
            {reinterpret_cast<uint8_t*>(&_seqnum), sizeof(fdb_seqnum_t)});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a sequence number with offset {}, length {} "
                "from a database file '{}'",
                offset,
                sizeof(fdb_seqnum_t),
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return next_offset;
    }
    doc->seqnum = _endian_decode(_seqnum);

    next_offset = read_doc_component(
            *next_offset,
            {static_cast<uint8_t*>(doc->meta), doc->length.metalen});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading the doc metadata with offset {}, length {} "
                "from a database file '{}'",
                offset,
                doc->length.metalen,
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return next_offset;
    }

    if (doc->length.flag & DOCIO_COMPRESSED) {
        comp_body.resize(doc->length.bodylen_ondisk);
        next_offset = read_doc_component_comp(
                *next_offset,
                {static_cast<uint8_t*>(doc->body), doc->length.bodylen},
                comp_body);
        if (!next_offset) {
            fdb_log(log_callback,
                    next_offset.error(),
                    "Error in reading a compressed doc with offset {}, length "
                    "{} from a database file '{}'",
                    offset,
                    doc->length.bodylen,
                    file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return next_offset;
        }
    } else {
        next_offset = read_doc_component(
                *next_offset,
                {static_cast<uint8_t*>(doc->body), doc->length.bodylen});
        if (!next_offset) {
            fdb_log(log_callback,
                    next_offset.error(),
                    "Error in reading a doc with offset {}, length {} from a "
                    "database file '{}'",
                    offset,
                    doc->length.bodylen,
                    file->filename.c_str());
            free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
            return next_offset;
        }
    }

    uint32_t crc_file, crc;
    next_offset = read_doc_component(
            *next_offset,
            {reinterpret_cast<uint8_t*>(&crc_file), sizeof(crc_file)});
    if (!next_offset) {
        fdb_log(log_callback,
                next_offset.error(),
                "Error in reading a doc's CRC value with offset {}, length {} "
                "from a database file '{}'",
                offset,
                sizeof(crc_file),
                file->filename.c_str());
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return next_offset;
    }

    crc = get_checksum(reinterpret_cast<const uint8_t*>(&_length),
                       sizeof(_length),
                       file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(doc->key),
                       doc->length.keylen,
                       crc,
                       file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(&_timestamp),
                       sizeof(timestamp_t),
                       crc,
                       file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(&_seqnum),
                       sizeof(fdb_seqnum_t),
                       crc,
                       file->crc_mode);
    crc = get_checksum(reinterpret_cast<const uint8_t*>(doc->meta),
                       doc->length.metalen,
                       crc,
                       file->crc_mode);

    if (doc->length.flag & DOCIO_COMPRESSED) {
        crc = get_checksum(comp_body.data(),
                           doc->length.bodylen_ondisk,
                           crc,
                           file->crc_mode);
    } else {
        crc = get_checksum(reinterpret_cast<const uint8_t*>(doc->body),
                           doc->length.bodylen,
                           crc,
                           file->crc_mode);
    }
    if (crc != crc_file) {
        fdb_log(log_callback,
                FDB_RESULT_CHECKSUM_ERROR,
                "doc_body checksum mismatch error in a database file '{}' crc "
                "{:x} != {:x} (crc in doc) keylen {} metalen {} bodylen {} "
                "bodylen_ondisk {} offset {}",
                file->filename.c_str(),
                crc,
                crc_file,
                _length.keylen,
                _length.metalen,
                _length.bodylen,
                _length.bodylen_ondisk,
                offset);
        free_docio_object(doc, key_alloc, meta_alloc, body_alloc);
        return std::unexpected(FDB_RESULT_CHECKSUM_ERROR);
    }

    uint8_t free_meta = meta_alloc && !doc->length.metalen;
    uint8_t free_body = body_alloc && !doc->length.bodylen;
    free_docio_object(doc, 0, free_meta, free_body);

    return *next_offset;
}

size_t DocioHandle::batch_read_docs(std::span<const uint64_t> offsets,
                                    std::span<DocioObject> docs,
                                    size_t data_size_threshold,
                                    size_t batch_size_threshold,
                                    bool keymeta_only) {
    const size_t array_size = std::min(offsets.size(), docs.size());
    size_t sum_doc_size = 0;
    size_t doc_idx = 0;

    for (size_t idx = 0; idx < array_size && idx < batch_size_threshold &&
                         sum_doc_size < data_size_threshold;
         ++idx) {
        memset(&docs[doc_idx], 0x0, sizeof(DocioObject));
        auto next_offset =
                keymeta_only
                        ? read_doc_key_meta(offsets[idx], &docs[doc_idx], true)
                        : read_doc(offsets[idx], &docs[doc_idx], true);
        if (!next_offset || *next_offset == 0) {
            ++doc_idx; // Error in reading a doc.
        } else {
            sum_doc_size += _fdb_get_docsize(docs[doc_idx].length);
            if (keymeta_only) {
                sum_doc_size -= docs[doc_idx].length.bodylen_ondisk;
            }
            ++doc_idx;
        }
    }

    return doc_idx;
}

bool DocioHandle::check_buffer(bid_t bid, uint64_t sb_bmp_revnum) {
    read_through_buffer(bid, true);
    return is_valid_read_buffer(sb_bmp_revnum);
}

std::span<const uint8_t> DocioHandle::get_read_buffer() const {
    return {readbuffer.get(), file->blocksize};
}
