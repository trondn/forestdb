#include "debug.h"
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>

#include <fmt/format.h>
#include <chrono>
#include <string_view>
#include <thread>

#include "breakpad.h"
#include "fdb_internal.h"

fdb_fatal_error_callback fatal_error_callback = nullptr;

// minidump_dir used by breakpad
static const char* minidump_dir = nullptr;

// LCOV_EXCL_START
// Only if HANG_ON_CRASH is set in environment variable, hang process
static void _dbg_hang_process(void)
{
    char *hang_process = getenv("HANG_ON_CRASH");
    if (hang_process) {
        fmt::print(stderr, "Hanging process...\n");
        while (1) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
}
// Installing signal handler causes gsignal issues, so skip installing the handler

fdb_status _dbg_init_altstack() { return FDB_RESULT_SUCCESS; }
fdb_status _dbg_destroy_altstack() { return FDB_RESULT_SUCCESS; }
fdb_status _dbg_install_handler() { return FDB_RESULT_SUCCESS; }

fdb_status _dbg_handle_crashes(const char *pathname)
{
    minidump_dir = pathname;
    _dbg_init_altstack(); // one time stack install
    return _dbg_install_handler();
}

void fdb_assert_die(const char* expression, const char* file, int line,
                    uint64_t val, uint64_t expected) {
    fmt::print(stderr,
               "assertion failed [{}] at {}:{} ({:#x} != {:#x})\n",
               expression,
               file,
               line,
               val,
               expected);

    // Invoke the fatal error callback if registered.
    if (fatal_error_callback != nullptr) {
        fatal_error_callback();
    }

    _dbg_hang_process(); // Only if HANG_ON_CRASH is set in env

    // Initialize breakpad to create minidump for the
    // following abort
    initialize_breakpad(minidump_dir);

    fflush(stderr);

    abort();
}

void dbg_print_buf(void *buf, uint64_t buflen, bool hex, int align)
{
    if (buf) {
        if (!hex) {
            // plaintext
            fmt::print(stderr,
                       "{}\n",
                       std::string_view(static_cast<const char*>(buf), buflen));
        } else {
            // hex dump
            size_t i, j;
            fmt::print(stderr,
                       "(hex) {}, {} ({:#x}) bytes\n",
                       fmt::ptr(buf),
                       buflen,
                       buflen);
            for (i=0;i<buflen;i+=align) {
                fmt::print(stderr, "   {:04x}   ", i);
                for (j=i; j<i+align; ++j){
                    if (j<buflen) {
                        fmt::print(stderr,
                                   "{:02x} ",
                                   static_cast<const uint8_t*>(buf)[j]);
                    } else {
                        fmt::print(stderr, "   ");
                    }
                    if ((j+1)%8 == 0) {
                        fmt::print(stderr, " ");
                    }
                }
                fmt::print(stderr, " ");
                for (j=i; j<i+align && j<buflen; ++j){
                    // print only readable ascii character
                    const char c = static_cast<const char*>(buf)[j];
                    fmt::print(
                            stderr, "{}", (0x20 <= c && c <= 0x7d) ? c : '.');
                }
                fmt::print(stderr, "\n");
            }
        }
    } else {
        fmt::print(stderr, "(null)\n");
    }
}

// LCOV_EXCL_STOP
