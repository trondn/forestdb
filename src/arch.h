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

/**
 * <chrono> (used by the tests through test.h) includes <locale> on some
 * platforms, which calls std::realloc. That breaks if it is included after
 * the jemalloc macros below, so include it before them.
 */
#include <chrono>

#include "forestdb_endian.h"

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

#endif
