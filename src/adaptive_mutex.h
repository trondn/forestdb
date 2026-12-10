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

#pragma once

#include <atomic>
#include <cstdint>

#if defined(__APPLE__)
#include <os/lock.h>
#elif defined(__linux__)
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#elif defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
#include <immintrin.h>
#elif defined(_MSC_VER) && defined(_M_ARM64)
#include <intrin.h>
#endif

/**
 * A mutex for short critical sections which are taken very frequently by
 * many threads, such as the shard locks of the block cache.
 *
 * It replaces the spinlocks of the original code (os_unfair_lock on macOS,
 * pthread_spinlock_t on Linux), which a std::mutex doesn't do well: a
 * contended std::mutex hands over through the kernel at every unlock, so
 * a critical section of a hash lookup and a block copy becomes two system
 * calls and a thread wakeup. Unlike a pure spinlock it doesn't burn CPU
 * when the holder is preempted or there are more threads than cores.
 *
 * - On macOS it is an os_unfair_lock, as in the original code.
 * - On Linux it spins for a short while and then waits on a futex.
 * - Elsewhere it spins for a short while and then waits with
 *   std::atomic::wait(). (It doesn't use std::atomic::wait() on macOS and
 *   Linux, as libc++ polls the clock in a loop for a while before it
 *   waits, which costs more CPU than the critical sections.)
 *
 * It is not fair: a running thread may take the lock ahead of a waiting
 * one, which avoids lock convoys on short critical sections. It must be
 * unlocked by the thread which locked it.
 *
 * It meets the Lockable requirements, so it can be used with
 * std::scoped_lock and std::unique_lock (but not std::condition_variable).
 */
class AdaptiveMutex {
public:
    AdaptiveMutex() = default;
    AdaptiveMutex(const AdaptiveMutex&) = delete;
    AdaptiveMutex& operator=(const AdaptiveMutex&) = delete;

#if defined(__APPLE__)
    /** Acquire the mutex, waiting for it if necessary. */
    void lock() {
        os_unfair_lock_lock(&mutex);
    }

    /**
     * Try to acquire the mutex without waiting.
     *
     * @return true if the mutex was acquired
     */
    bool try_lock() {
        return os_unfair_lock_trylock(&mutex);
    }

    /** Release the mutex. */
    void unlock() {
        os_unfair_lock_unlock(&mutex);
    }

private:
    os_unfair_lock mutex = OS_UNFAIR_LOCK_INIT;

#else
    /** Acquire the mutex, spinning briefly and then waiting for it. */
    void lock() {
        if (!try_lock()) {
            lock_contended();
        }
    }

    /**
     * Try to acquire the mutex without waiting.
     *
     * @return true if the mutex was acquired
     */
    bool try_lock() {
        auto expected = Unlocked;
        return state.compare_exchange_strong(expected,
                                             Locked,
                                             std::memory_order_acquire,
                                             std::memory_order_relaxed);
    }

    /** Release the mutex, waking up a waiting thread if there may be one. */
    void unlock() {
        if (state.exchange(Unlocked, std::memory_order_release) ==
            LockedWithWaiters) {
            wake_one();
        }
    }

private:
    static constexpr uint32_t Unlocked = 0;
    static constexpr uint32_t Locked = 1;
    /** Locked, and threads may be waiting (so unlock must wake one). */
    static constexpr uint32_t LockedWithWaiters = 2;

    /**
     * How often to try to take the mutex before waiting for it: enough for
     * a critical section of a lookup and a block copy, but not much more,
     * as some critical sections do I/O.
     */
    static constexpr int SpinCount = 40;

    void lock_contended() {
        for (int spin = 0; spin < SpinCount; ++spin) {
            if (state.load(std::memory_order_relaxed) == Unlocked &&
                try_lock()) {
                return;
            }
            pause();
        }
        // Announce that a thread waits, and wait until the mutex is
        // released. Whoever takes it this way leaves it marked as having
        // waiters, so its unlock wakes up the next one.
        while (state.exchange(LockedWithWaiters, std::memory_order_acquire) !=
               Unlocked) {
            wait_while_locked_with_waiters();
        }
    }

#if defined(__linux__)
    static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t) &&
                          std::atomic<uint32_t>::is_always_lock_free,
                  "the futex word must be a plain 32-bit integer");

    /** The futex word (the address of the atomic's value). */
    uint32_t* futex_word() {
        return reinterpret_cast<uint32_t*>(&state);
    }

    void wait_while_locked_with_waiters() {
        // Returns at once if the value changed (EAGAIN), and may return
        // spuriously: the caller checks the state again
        syscall(SYS_futex,
                futex_word(),
                FUTEX_WAIT_PRIVATE,
                LockedWithWaiters,
                nullptr,
                nullptr,
                0);
    }

    void wake_one() {
        syscall(SYS_futex,
                futex_word(),
                FUTEX_WAKE_PRIVATE,
                1,
                nullptr,
                nullptr,
                0);
    }
#else
    void wait_while_locked_with_waiters() {
        state.wait(LockedWithWaiters, std::memory_order_relaxed);
    }

    void wake_one() {
        state.notify_one();
    }
#endif

    /** Tell the CPU that this is a spin loop. */
    static void pause() {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
        _mm_pause();
#elif defined(_MSC_VER) && defined(_M_ARM64)
        __yield();
#elif defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
        asm volatile("yield" ::: "memory");
#endif
    }

    std::atomic<uint32_t> state{Unlocked};
#endif
};
