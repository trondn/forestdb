#include "debug.h"
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include "time_utils.h"

#include "breakpad.h"
#include "fdb_internal.h"

#define N_DBG_SWITCH (256)

static uint8_t _global_dbg_switch[N_DBG_SWITCH];
static void* _global_dbg_addr[N_DBG_SWITCH];
static uint64_t _global_dbg_uint64_t[N_DBG_SWITCH];

fdb_fatal_error_callback fatal_error_callback = nullptr;

// minidump_dir used by breakpad
static const char* minidump_dir = nullptr;

// LCOV_EXCL_START
void _dbg_sw_set(int n)
{
    _global_dbg_switch[n] = 1;
}

void _dbg_sw_clear(int n)
{
    _global_dbg_switch[n] = 0;
}

void _dbg_set_addr(int n, void *addr)
{
    _global_dbg_addr[n] = addr;
}

void * _dbg_get_addr(int n)
{
    return _global_dbg_addr[n];
}

void _dbg_set_uint64_t(int n, uint64_t val)
{
    _global_dbg_uint64_t[n] = val;
}

uint64_t _dbg_get_uint64_t(int n)
{
    return _global_dbg_uint64_t[n];
}

int _dbg_is_sw_set(int n)
{
    return _global_dbg_switch[n];
}

// Only if HANG_ON_CRASH is set in environment variable, hang process
static void _dbg_hang_process(void)
{
    char *hang_process = getenv("HANG_ON_CRASH");
    if (hang_process) {
        fprintf(stderr, "Hanging process...");
        fprintf(stderr, "\n");
        while (1) {
            usleep(1000);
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
    fprintf(stderr, "assertion failed [%s] at %s:%u (%p != %p)\n",
            expression, file, line, (void*)val, (void*)expected);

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
            fprintf(stderr, "%.*s\n", (int)buflen, (char*)buf);
        } else {
            // hex dump
            size_t i, j;
            fprintf(stderr, "(hex) 0x%" _X64 ", %" _F64 " (0x%" _X64 ") bytes\n",
                    (uint64_t)buf, buflen, buflen);
            for (i=0;i<buflen;i+=align) {
                fprintf(stderr, "   %04x   ", (int)i);
                for (j=i; j<i+align; ++j){
                    if (j<buflen) {
                        fprintf(stderr, "%02x ", ((uint8_t*)buf)[j]);
                    } else {
                        fprintf(stderr, "   ");
                    }
                    if ((j+1)%8 == 0) {
                        fprintf(stderr, " ");
                    }
                }
                fprintf(stderr, " ");
                for (j=i; j<i+align && j<buflen; ++j){
                    // print only readable ascii character
                    fprintf(stderr, "%c",
                     (0x20 <= ((char*)buf)[j] && ((char*)buf)[j] <= 0x7d)?
                               ((char*)buf)[j] : '.'  );
                }
                fprintf(stderr, "\n");
            }
        }
    } else {
        fprintf(stderr, "(null)\n");
    }
}

// LCOV_EXCL_STOP
