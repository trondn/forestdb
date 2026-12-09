/*
 * Author:  David Robert Nadeau
 * Site:    http://NadeauSoftware.com/
 * License: Creative Commons Attribution 3.0 Unported License
 *          http://creativecommons.org/licenses/by/3.0/deed.en_US
 */

#include "system_resource_stats.h"

#include <fstream>

#if defined(_WIN32)
#include <Windows.h>
#else
#include <unistd.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif
#endif

/**
 * Returns the size of physical memory (RAM) in bytes.
 */
int64_t get_memory_size() {
#if defined(_WIN32)
    MEMORYSTATUSEX status;
    status.dwLength = sizeof(status);
    GlobalMemoryStatusEx( &status );
    return (int64_t)status.ullTotalPhys;
#elif defined(__APPLE__)
    int mib[2] = {CTL_HW, HW_MEMSIZE};
    int64_t size = 0;
    size_t len = sizeof(size);
    if (sysctl(mib, 2, &size, &len, nullptr, 0) == 0) {
        return size;
    }
    return 0; /* Failed? */
#else
    auto ram_size = static_cast<int64_t>(sysconf(_SC_PHYS_PAGES)) *
                    static_cast<int64_t>(sysconf(_SC_PAGESIZE));
#if defined(__linux__)
    /* handle the control group case if needed */
    std::ifstream mem_limit_file("/sys/fs/cgroup/memory/memory.limit_in_bytes");
    uint64_t mem_limit_size = 0;
    if (mem_limit_file >> mem_limit_size && ram_size > 0 &&
        mem_limit_size < static_cast<uint64_t>(ram_size)) {
        ram_size = static_cast<int64_t>(mem_limit_size);
    }
#endif /* __linux__ */
    return ram_size;
#endif
}

size_t get_num_cores() {
    size_t num_cores;
#if defined(_WIN32)
    SYSTEM_INFO sysinfo;
    GetSystemInfo(&sysinfo);
    num_cores = (size_t)sysinfo.dwNumberOfProcessors;
#else
    num_cores = (size_t)sysconf(_SC_NPROCESSORS_ONLN);
#endif

    return num_cores;
}
