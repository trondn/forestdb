#ifndef _JSAHN_DEBUG_H
#define _JSAHN_DEBUG_H

#include <libforestdb/fdb_errors.h>
#include <stdint.h>

#ifdef __DEBUG
    #include <stdio.h>

    #define DBG(...) printf(__VA_ARGS__)
    #define DBGCMD(...) __VA_ARGS__
#else
    #define DBG(...)
    #define DBGCMD(...)
#endif

fdb_status _dbg_install_handler(void);
fdb_status _dbg_destroy_altstack(void);
fdb_status _dbg_handle_crashes(const char *pathname);

void dbg_print_buf(void *buf, uint64_t buflen, bool hex, int align);

#endif
