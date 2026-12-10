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

#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iosfwd>
#include <optional>

int64_t get_memory_size();

size_t get_num_cores();

/**
 * Parse a cgroup memory limit from a stream (such as cgroup v1
 * memory.limit_in_bytes or cgroup v2 memory.max).
 *
 * @param stream Input stream containing the cgroup limit value.
 * @return Parsed limit in bytes, or std::nullopt for "max" or parse failure.
 */
std::optional<uint64_t> parse_cgroup_memory_limit(std::istream& stream);

/**
 * Find the memory limit for the cgroup the calling process belongs to.
 *
 * The process' cgroup is looked up in `proc_self_cgroup` (the contents of
 * /proc/self/cgroup): the "0::<path>" line for cgroup v2 and the line
 * listing the "memory" controller for cgroup v1. The limit file
 * (memory.max for v2, memory/memory.limit_in_bytes for v1) is read for
 * that cgroup and every ancestor up to `cgroup_root`, as a limit on any
 * ancestor also applies to the process.
 *
 * @param cgroup_root Mount point of the cgroup filesystem (normally
 *                    /sys/fs/cgroup)
 * @param proc_self_cgroup Stream with the contents of /proc/self/cgroup
 * @return The smallest limit found in bytes, or std::nullopt if no limit
 *         is set (missing files, "max", zero and unparseable values are
 *         ignored)
 */
std::optional<uint64_t> get_cgroup_memory_limit(
        const std::filesystem::path& cgroup_root,
        std::istream& proc_self_cgroup);
