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

#ifndef _JSAHN_ARCH_H
#define _JSAHN_ARCH_H

#ifndef __STDC_FORMAT_MACROS
#define __STDC_FORMAT_MACROS
#endif

#include <stdio.h>
#include <fcntl.h>

#include "forestdb_endian.h"

// O_LARGEFILE is Linux specific (and has no effect on 64 bit platforms)
#ifndef O_LARGEFILE
#define O_LARGEFILE 0
#endif

#ifdef HAVE_JEMALLOC
#ifdef _WIN32
/* jemalloc.h tries to include strings.h, but on win32
   that is our own "hacked" version that provides stuff
   we use elsewhere in the system. By including that
   file you might end up having to link with the
   platform lib which supplies a lot of the functions
   forestdb also provides an implementation of (but
   with a different linkage)
*/
#define STRINGS_H
#endif

#include <jemalloc/jemalloc.h>

#ifdef _WIN32
#undef STRINGS_H
#endif

#undef malloc
#undef calloc
#undef realloc
#undef free
#undef posix_memalign
#undef memalign
#undef aligned_malloc
#undef aligned_free

#define malloc(size) je_malloc(size)
#define calloc(nmemb, size) je_calloc(nmemb, size)
#define realloc(ptr, size) je_realloc(ptr, size)
#define free(addr) je_free(addr)
#define posix_memalign(memptr, alignment, size) \
        je_posix_memalign(memptr, alignment, size)
#define memalign(alignment, size) je_memalign(alignment, size)
#define aligned_malloc(size, align) je_aligned_malloc(size, align)
#define aligned_free(addr) je_aligned_free(addr)
#endif //HAVE_JEMALLOC

#include <inttypes.h>
#include <stdint.h>
#include <stdlib.h>

#if !defined(_WIN32) && !defined(__APPLE__) && !defined(__linux__)
#error "ForestDB only supports Linux, macOS and Windows"
#endif
#if defined(_WIN32) && !defined(_MSC_VER)
#error "ForestDB only supports MSVC on Windows"
#endif
static_assert(sizeof(void*) == 8, "ForestDB only supports 64 bit platforms");

#define INLINE inline

#define _X64 PRIx64
#define _F64 PRIu64

#ifdef _WIN32
#include <Winsock2.h>

#include "gettimeofday_vs.h"

#ifndef _CRT_SECURE_NO_WARNINGS
#define _CRT_SECURE_NO_WARNINGS
#endif
#define gettimeofday gettimeofday_vs
#define sleep(sec) Sleep((sec) * 1000)
typedef unsigned long mode_t;
#include <BaseTsd.h>
typedef SSIZE_T ssize_t;

#define _FSEC "ld"
#define _FUSEC "ld"

#define _ARCH_O_DIRECT (0x0)

#define malloc_align(addr, align, size) \
    (addr = (void*)_aligned_malloc((size), (align)))
#define free_align(addr) _aligned_free(addr)
#else // Linux and macOS
#include <alloca.h>
#include <pthread.h>

#define _FSEC "ld"
#ifdef __APPLE__
// suseconds_t is a 32 bit integer on Darwin
#define _FUSEC "d"
#else
#define _FUSEC "ld"
#endif

#ifdef __linux__
#define _ARCH_O_DIRECT (O_DIRECT)
#else
// macOS uses fcntl(F_NOCACHE) instead of an open flag
#define _ARCH_O_DIRECT (0x0)
#endif

#define malloc_align(addr, align, size)                      \
    {                                                        \
        if (0 != posix_memalign(&(addr), (align), (size))) { \
            (addr) = NULL;                                   \
        }                                                    \
    }
#define free_align(addr) free(addr)
#endif

// spinlock
#ifndef spin_t
#if defined(_WIN32)
#define spin_t CRITICAL_SECTION
#define spin_init(arg) InitializeCriticalSection(arg)
#define spin_lock(arg) EnterCriticalSection(arg)
#define spin_trylock(arg) TryEnterCriticalSection(arg)
#define spin_unlock(arg) LeaveCriticalSection(arg)
#define spin_destroy(arg) DeleteCriticalSection(arg)
#elif defined(__APPLE__)
#include <os/lock.h>
#define spin_t os_unfair_lock
#define spin_lock(arg) os_unfair_lock_lock(arg)
#define spin_trylock(arg) os_unfair_lock_trylock(arg)
#define spin_unlock(arg) os_unfair_lock_unlock(arg)
#define SPIN_INITIALIZER OS_UNFAIR_LOCK_INIT
#define spin_init(arg) *(arg) = OS_UNFAIR_LOCK_INIT
#define spin_destroy(arg)
#else // Linux
#define spin_t pthread_spinlock_t
#define spin_init(arg) pthread_spin_init(arg, PTHREAD_PROCESS_SHARED)
#define spin_lock(arg) pthread_spin_lock(arg)
#define spin_trylock(arg) (pthread_spin_trylock(arg) == 0)
#define spin_unlock(arg) pthread_spin_unlock(arg)
#define spin_destroy(arg) pthread_spin_destroy(arg)
#if defined(__x86_64__)
#define SPIN_INITIALIZER (spin_t)(1)
#elif defined(__aarch64__)
#define SPIN_INITIALIZER (spin_t)(0)
#else
#error Unsupported architecture for SPIN_INITIALIZER
#endif
#endif
#endif

#ifdef _WIN32
#ifndef mutex_t
// mutex
#define mutex_t CRITICAL_SECTION
#define mutex_init(arg) InitializeCriticalSection(arg)
#define mutex_lock(arg) EnterCriticalSection(arg)
#define mutex_trylock(arg) TryEnterCriticalSection(arg)
#define mutex_unlock(arg) LeaveCriticalSection(arg)
#define mutex_destroy(arg) DeleteCriticalSection(arg)
#endif
#ifndef thread_t
// thread
#define thread_t HANDLE
#define thread_cond_t CONDITION_VARIABLE
#define thread_create(tid, func, args)                                        \
    {                                                                         \
        DWORD __dt__;                                                         \
        *(tid) = CreateThread(                                                \
                NULL, 0, (LPTHREAD_START_ROUTINE)(func), (args), 0, &__dt__); \
    }
#define thread_join(tid, ret) WaitForSingleObject(tid, INFINITE)
#define thread_cancel(tid) TerminateThread(tid, 0);
#define thread_exit(code) ExitThread(code)
#define thread_cond_init(cond) InitializeConditionVariable(cond)
#define thread_cond_destroy(cond) (void)cond
#define thread_cond_wait(cond, mutex) \
    SleepConditionVariableCS(cond, mutex, INFINITE)
#define thread_cond_timedwait(cond, mutex, msec) \
    SleepConditionVariableCS(cond, mutex, msec)
#define thread_cond_signal(cond) WakeConditionVariable(cond)
#define thread_cond_broadcast(cond) WakeAllConditionVariable(cond)
#endif
#else
#ifndef mutex_t
// mutex
#define mutex_t pthread_mutex_t
#define mutex_init(arg) pthread_mutex_init(arg, NULL)
#define mutex_lock(arg) pthread_mutex_lock(arg)
#define mutex_trylock(arg) (pthread_mutex_trylock(arg) == 0)
#define mutex_unlock(arg) pthread_mutex_unlock(arg)
#define MUTEX_INITIALIZER PTHREAD_MUTEX_INITIALIZER
#define mutex_destroy(arg) pthread_mutex_destroy(arg)
#endif
#ifndef thread_t
// thread
#define thread_t pthread_t
#define thread_cond_t pthread_cond_t
#define thread_create(tid, func, args) \
    pthread_create((tid), NULL, (func), (args))
#define thread_join(tid, ret) pthread_join(tid, ret)
#define thread_cancel(tid) pthread_cancel(tid)
#define thread_exit(code) pthread_exit(code)
#define thread_cond_init(cond) pthread_cond_init(cond, NULL)
#define thread_cond_destroy(cond) pthread_cond_destroy(cond)
#define thread_cond_wait(cond, mutex) pthread_cond_wait(cond, mutex)
#define thread_cond_timedwait(cond, mutex, ms)               \
    {                                                        \
        struct timespec ts = convert_reltime_to_abstime(ms); \
        pthread_cond_timedwait(cond, mutex, &ts);            \
    }
#define thread_cond_signal(cond) pthread_cond_signal(cond)
#define thread_cond_broadcast(cond) pthread_cond_broadcast(cond)
#endif
#endif

#endif
