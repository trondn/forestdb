/*
 * Author:  David Robert Nadeau
 * Site:    http://NadeauSoftware.com/
 * License: Creative Commons Attribution 3.0 Unported License
 *          http://creativecommons.org/licenses/by/3.0/deed.en_US
 */

#include "system_resource_stats.h"

#include <charconv>
#include <fstream>
#include <istream>
#include <string>
#include <string_view>

#if defined(_WIN32)
#include <Windows.h>
#else
#include <unistd.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif
#endif

std::optional<uint64_t> parse_cgroup_memory_limit(std::istream& stream) {
    std::string token;
    if (!(stream >> token) || token == "max") {
        return std::nullopt;
    }
    uint64_t value = 0;
    const char* begin = token.data();
    const char* end = begin + token.size();
    auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end) {
        return std::nullopt;
    }
    return value;
}

namespace {

/**
 * Read the limit stored in the file `name` in `dir` and every ancestor of
 * `dir` up to and including `base`, returning the smallest one found.
 * Missing files, "max" and unparseable values are ignored.
 */
std::optional<uint64_t> smallest_limit_up_to(const std::filesystem::path& base,
                                             const std::filesystem::path& dir,
                                             std::string_view name) {
    std::optional<uint64_t> result;
    auto current = dir;
    while (true) {
        std::ifstream file(current / name);
        if (file.is_open()) {
            const auto limit = parse_cgroup_memory_limit(file);
            if (limit && *limit > 0 && (!result || *limit < *result)) {
                result = limit;
            }
        }
        if (current == base || !current.has_relative_path()) {
            break;
        }
        auto parent = current.parent_path();
        if (parent == current) {
            break;
        }
        current = std::move(parent);
    }
    return result;
}

/**
 * Map a cgroup path from /proc/self/cgroup (such as "/system.slice/x")
 * onto the hierarchy mounted at `base`. Paths that escape the cgroup
 * namespace ("/../..") can't be resolved inside the mount, so fall back
 * to the mount point itself.
 */
std::filesystem::path resolve_cgroup_dir(const std::filesystem::path& base,
                                         std::string_view cgroup_path) {
    const auto relative = std::filesystem::path(cgroup_path)
                                  .relative_path()
                                  .lexically_normal();
    for (const auto& component : relative) {
        if (component == "..") {
            return base;
        }
    }
    if (relative.empty() || relative == ".") {
        return base;
    }
    return base / relative;
}

} // namespace

std::optional<uint64_t> get_cgroup_memory_limit(
        const std::filesystem::path& cgroup_root,
        std::istream& proc_self_cgroup) {
    // Without a matching line in /proc/self/cgroup, check the root of
    // the hierarchies (the old behaviour).
    std::string v1_path = "/";
    std::string v2_path = "/";

    // Each line is "hierarchy-ID:controller-list:cgroup-path"
    std::string line;
    while (std::getline(proc_self_cgroup, line)) {
        const auto first = line.find(':');
        if (first == std::string::npos) {
            continue;
        }
        const auto second = line.find(':', first + 1);
        if (second == std::string::npos) {
            continue;
        }
        const std::string_view id(line.data(), first);
        const std::string_view controllers(line.data() + first + 1,
                                           second - first - 1);
        const std::string path = line.substr(second + 1);
        if (id == "0" && controllers.empty()) {
            v2_path = path;
            continue;
        }
        std::string_view remaining = controllers;
        while (!remaining.empty()) {
            const auto comma = remaining.find(',');
            if (remaining.substr(0, comma) == "memory") {
                v1_path = path;
                break;
            }
            if (comma == std::string_view::npos) {
                break;
            }
            remaining.remove_prefix(comma + 1);
        }
    }

    const auto v1_base = cgroup_root / "memory";
    auto result = smallest_limit_up_to(v1_base,
                                       resolve_cgroup_dir(v1_base, v1_path),
                                       "memory.limit_in_bytes");
    const auto v2 =
            smallest_limit_up_to(cgroup_root,
                                 resolve_cgroup_dir(cgroup_root, v2_path),
                                 "memory.max");
    if (v2 && (!result || *v2 < *result)) {
        result = v2;
    }
    return result;
}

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
    // Honour cgroup v1 (memory.limit_in_bytes) and v2 (memory.max) limits
    // for the cgroup this process belongs to and all of its ancestors.
    std::ifstream proc_self_cgroup("/proc/self/cgroup");
    if (const auto limit =
                get_cgroup_memory_limit("/sys/fs/cgroup", proc_self_cgroup);
        limit && ram_size > 0 && *limit < static_cast<uint64_t>(ram_size)) {
        ram_size = static_cast<int64_t>(*limit);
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
