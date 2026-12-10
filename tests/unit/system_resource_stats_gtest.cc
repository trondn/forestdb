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

#include "system_resource_stats.h"

#include <gtest/gtest.h>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>

TEST(SystemResourceStatsTest, ParseNumericLimit) {
    std::istringstream plain("536870912");
    EXPECT_EQ(536870912ULL, parse_cgroup_memory_limit(plain));

    std::istringstream with_newline("  1073741824\n");
    EXPECT_EQ(1073741824ULL, parse_cgroup_memory_limit(with_newline));

    std::istringstream zero("0\n");
    EXPECT_EQ(0ULL, parse_cgroup_memory_limit(zero));
}

TEST(SystemResourceStatsTest, ParseMaxAsUnlimited) {
    std::istringstream max_only("max");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(max_only));

    std::istringstream max_newline("max\n");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(max_newline));
}

TEST(SystemResourceStatsTest, ParseInvalidInputs) {
    std::istringstream empty("");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(empty));

    std::istringstream negative("-1");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(negative));

    std::istringstream non_numeric("unlimited");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(non_numeric));

    std::istringstream trailing_garbage("1024bytes");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(trailing_garbage));

    std::istringstream overflow("99999999999999999999999999");
    EXPECT_EQ(std::nullopt, parse_cgroup_memory_limit(overflow));
}

/**
 * Test fixture which builds a fake cgroup filesystem in a temporary
 * directory.
 */
class CgroupMemoryLimitTest : public ::testing::Test {
protected:
    void SetUp() override {
        const auto* info =
                ::testing::UnitTest::GetInstance()->current_test_info();
        root = std::filesystem::temp_directory_path() /
               (std::string("fdb_cgroup_") + info->name());
        std::filesystem::remove_all(root);
        std::filesystem::create_directories(root);
    }

    void TearDown() override {
        std::filesystem::remove_all(root);
    }

    /**
     * Create `relative` (and its parents) below the fake root and write
     * `content` to it.
     */
    void write(const std::filesystem::path& relative,
               const std::string& content) {
        const auto path = root / relative;
        std::filesystem::create_directories(path.parent_path());
        std::ofstream file(path);
        file << content;
    }

    std::optional<uint64_t> limit(const std::string& proc_self_cgroup) {
        std::istringstream stream(proc_self_cgroup);
        return get_cgroup_memory_limit(root, stream);
    }

    std::filesystem::path root;
};

TEST_F(CgroupMemoryLimitTest, NoLimitFiles) {
    EXPECT_EQ(std::nullopt, limit("0::/system.slice/couchbase.service\n"));
    EXPECT_EQ(std::nullopt, limit(""));
}

TEST_F(CgroupMemoryLimitTest, V2RootOnly) {
    write("memory.max", "1048576\n");
    EXPECT_EQ(1048576ULL, limit("0::/\n"));
    // No /proc/self/cgroup information falls back to the root
    EXPECT_EQ(1048576ULL, limit(""));
}

TEST_F(CgroupMemoryLimitTest, V2NestedCgroup) {
    // A systemd service with MemoryMax= set; the root has no limit file
    write("system.slice/memory.max", "max\n");
    write("system.slice/couchbase.service/memory.max", "2097152\n");
    EXPECT_EQ(2097152ULL, limit("0::/system.slice/couchbase.service\n"));
}

TEST_F(CgroupMemoryLimitTest, V2AncestorLimitApplies) {
    write("parent/memory.max", "1048576\n");
    write("parent/child/memory.max", "4194304\n");
    EXPECT_EQ(1048576ULL, limit("0::/parent/child\n"));
}

TEST_F(CgroupMemoryLimitTest, V2SiblingLimitIgnored) {
    write("other/memory.max", "1024\n");
    write("mine/memory.max", "max\n");
    EXPECT_EQ(std::nullopt, limit("0::/mine\n"));
}

TEST_F(CgroupMemoryLimitTest, V2PathOutsideNamespace) {
    // Paths outside the cgroup namespace can't be resolved; use the root
    write("memory.max", "8192\n");
    EXPECT_EQ(8192ULL, limit("0::/../../foo\n"));
}

TEST_F(CgroupMemoryLimitTest, V1NestedCgroup) {
    write("memory/docker/abc/memory.limit_in_bytes", "3145728\n");
    EXPECT_EQ(3145728ULL,
              limit("12:pids:/docker/abc\n"
                    "4:memory:/docker/abc\n"
                    "1:name=systemd:/docker/abc\n"));
}

TEST_F(CgroupMemoryLimitTest, V1CombinedControllers) {
    write("memory/foo/memory.limit_in_bytes", "4096\n");
    EXPECT_EQ(4096ULL, limit("5:cpu,memory:/foo\n"));
}

TEST_F(CgroupMemoryLimitTest, V1MountedContainerCgroup) {
    // Inside a container the hierarchy may be the container's own cgroup
    // mounted at the root, while /proc/self/cgroup shows the host path
    write("memory/memory.limit_in_bytes", "5242880\n");
    EXPECT_EQ(5242880ULL, limit("4:memory:/docker/abc\n"));
}

TEST_F(CgroupMemoryLimitTest, HybridUsesSmallest) {
    write("memory/svc/memory.limit_in_bytes", "6291456\n");
    write("svc/memory.max", "2097152\n");
    EXPECT_EQ(2097152ULL, limit("4:memory:/svc\n0::/svc\n"));
}

TEST_F(CgroupMemoryLimitTest, ZeroLimitIgnored) {
    write("memory.max", "0\n");
    EXPECT_EQ(std::nullopt, limit("0::/\n"));
}

TEST(SystemResourceStatsTest, HostStatsPositive) {
    EXPECT_GT(get_memory_size(), 0);
    EXPECT_GT(get_num_cores(), 0U);
}
