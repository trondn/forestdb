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

/**
 * Scoped guards for the state the engine sets and clears by hand around its
 * operations: the busy flag of a KV store handle, the writer lock of a file,
 * the rollback flag of a file and the reference to the file's latest dirty
 * B+tree roots.
 *
 * Each guard releases what it holds when it goes out of scope, so the state
 * is also released when an exception unwinds through the function (and is
 * then translated into an error code by the exception barrier at the C API
 * boundary). The explicit release()/unlock()/clear() methods let the code
 * keep releasing the state at exactly the points it did before.
 */

#pragma once

#include "btreeblock.h"
#include "fdb_internal.h"
#include "filemgr.h"
#include "internal_types.h"

#include <utility>

/**
 * Owns the busy flag of a KV store handle (see
 * fdb_kvs_handle::try_acquire_busy()).
 */
class HandleBusyGuard {
public:
    /**
     * Take ownership of the busy flag the caller just acquired with
     * fdb_kvs_handle::try_acquire_busy().
     *
     * @param handle_arg The handle whose busy flag is held.
     */
    explicit HandleBusyGuard(fdb_kvs_handle& handle_arg) noexcept
        : handle(&handle_arg) {
    }

    HandleBusyGuard(const HandleBusyGuard&) = delete;
    HandleBusyGuard& operator=(const HandleBusyGuard&) = delete;

    ~HandleBusyGuard() {
        release();
    }

    /** Release the busy flag (does nothing if it isn't held). */
    void release() noexcept {
        if (held) {
            held = false;
            handle->release_busy();
        }
    }

    /**
     * Stop tracking the busy flag without releasing it; used when the
     * handle itself is freed while it is still marked busy.
     */
    void dismiss() noexcept {
        held = false;
    }

    /**
     * Try to acquire the busy flag again after release().
     *
     * @return true if the guard holds the busy flag.
     */
    bool reacquire() noexcept {
        if (!held) {
            held = handle->try_acquire_busy();
        }
        return held;
    }

private:
    fdb_kvs_handle* handle;
    bool held = true;
};

/**
 * Temporarily releases the busy flag of a KV store handle, for instance
 * while calling a user callback which may use the handle, and tries to
 * re-acquire it when leaving the scope.
 */
class HandleBusyReleaser {
public:
    /**
     * Release the busy flag of a handle.
     *
     * @param handle_arg The handle whose busy flag is released.
     */
    explicit HandleBusyReleaser(fdb_kvs_handle& handle_arg) noexcept
        : handle(&handle_arg) {
        handle->release_busy();
    }

    HandleBusyReleaser(const HandleBusyReleaser&) = delete;
    HandleBusyReleaser& operator=(const HandleBusyReleaser&) = delete;

    ~HandleBusyReleaser() {
        handle->try_acquire_busy();
    }

private:
    fdb_kvs_handle* handle;
};

/**
 * Owns the writer lock of a file (see FileMgr::lock_writer()).
 */
class WriterLockGuard {
public:
    /** Create a guard which doesn't hold any lock yet. */
    WriterLockGuard() = default;

    /**
     * Acquire the writer lock of a file.
     *
     * @param file_arg The file to lock.
     */
    explicit WriterLockGuard(FileMgr& file_arg) {
        lock(file_arg);
    }

    WriterLockGuard(const WriterLockGuard&) = delete;
    WriterLockGuard& operator=(const WriterLockGuard&) = delete;

    ~WriterLockGuard() {
        unlock();
    }

    /**
     * Acquire the writer lock of a file. The guard must not hold a lock.
     *
     * @param file_arg The file to lock.
     */
    void lock(FileMgr& file_arg) {
        fdb_assert(file == nullptr, file, &file_arg);
        file_arg.lock_writer();
        file = &file_arg;
    }

    /** Release the writer lock (does nothing if no lock is held). */
    void unlock() noexcept {
        if (file != nullptr) {
            FileMgr* locked = std::exchange(file, nullptr);
            locked->unlock_writer();
        }
    }

    /** Return the file whose writer lock is held, or nullptr. */
    FileMgr* get() const noexcept {
        return file;
    }

private:
    FileMgr* file = nullptr;
};

/**
 * Owns the rollback flag of a file, which disallows write operations while
 * a rollback is in progress (see FileMgr::set_rollback()).
 */
class RollbackFlagGuard {
public:
    /**
     * Set the rollback flag of a file.
     *
     * @param file_arg The file being rolled back.
     */
    explicit RollbackFlagGuard(FileMgr& file_arg) : file(&file_arg) {
        file->set_rollback(1);
    }

    RollbackFlagGuard(const RollbackFlagGuard&) = delete;
    RollbackFlagGuard& operator=(const RollbackFlagGuard&) = delete;

    ~RollbackFlagGuard() {
        clear();
    }

    /** Clear the rollback flag (does nothing if already cleared). */
    void clear() noexcept {
        if (file != nullptr) {
            FileMgr* flagged = std::exchange(file, nullptr);
            flagged->set_rollback(0);
        }
    }

private:
    FileMgr* file;
};

/**
 * Makes a KV store handle see the latest dirty (flushed from the WAL but not
 * yet committed) B+tree roots of its file while it searches the indexes, and
 * owns the reference to the dirty update node this takes. The reference must
 * be dropped, as the file only frees dirty update nodes nobody refers to.
 * Snapshot handles don't use dirty roots, so the guard does nothing for them.
 */
class DirtyRootGuard {
public:
    /**
     * Take a reference to the latest dirty update node of the handle's file,
     * attach it to the handle's block handle and import its roots into the
     * handle's ID and sequence indexes.
     *
     * @param handle_arg The (non-snapshot) handle about to search its indexes.
     */
    explicit DirtyRootGuard(fdb_kvs_handle& handle_arg) : handle(&handle_arg) {
        if (handle->shandle) {
            return;
        }
        FileMgrDirtyUpdateNode* dirty_update =
                handle->file->dirty_update_get_latest();
        handle->bhandle->set_dirty_update(dirty_update);
        held = true;
        if (dirty_update) {
            try {
                bid_t dirty_idtree_root = BLK_NOT_FOUND;
                bid_t dirty_seqtree_root = BLK_NOT_FOUND;
                handle->file->dirty_update_get_root(
                        dirty_update, &dirty_idtree_root, &dirty_seqtree_root);
                _fdb_import_dirty_root(
                        handle, dirty_idtree_root, dirty_seqtree_root);
                handle->bhandle->discard_blocks();
            } catch (...) {
                // The destructor doesn't run if the constructor throws.
                release();
                throw;
            }
        }
    }

    DirtyRootGuard(const DirtyRootGuard&) = delete;
    DirtyRootGuard& operator=(const DirtyRootGuard&) = delete;

    ~DirtyRootGuard() {
        release();
    }

    /**
     * Drop the reference to the dirty update node and detach it from the
     * handle's block handle (does nothing if already released).
     */
    void release() noexcept {
        if (!held) {
            return;
        }
        held = false;
        FileMgrDirtyUpdateNode* dirty_update =
                handle->bhandle->get_dirty_update();
        if (dirty_update) {
            handle->file->dirty_update_close_node(dirty_update);
            handle->bhandle->clear_dirty_update();
        }
    }

private:
    fdb_kvs_handle* handle;
    bool held = false;
};

/**
 * Run a callable when the guard goes out of scope, unless dismissed.
 *
 * @tparam Callable A callable taking no arguments; it must not throw.
 */
template <typename Callable>
class ScopeExit {
public:
    /**
     * Create the guard.
     *
     * @param callable_arg The callable to run when leaving the scope.
     */
    explicit ScopeExit(Callable callable_arg) noexcept
        : callable(std::move(callable_arg)) {
    }

    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;

    ~ScopeExit() {
        if (active) {
            callable();
        }
    }

    /** Don't run the callable when leaving the scope. */
    void dismiss() noexcept {
        active = false;
    }

private:
    Callable callable;
    bool active = true;
};
