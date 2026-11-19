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

#include "test_fs.h"

#include <platform/dirutils.h>

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <system_error>
#include <vector>

/** The directory created by enter_test_directory() */
static std::filesystem::path test_directory;

/**
 * Report a failed file system operation on stderr.
 *
 * @param operation the operation which failed
 * @param path the path the operation failed on
 * @param ec the error returned by the operation
 */
static void report_fs_error(const char* operation,
                            const std::filesystem::path& path,
                            const std::error_code& ec) {
    fprintf(stderr,
            "%s '%s' failed: %s\n",
            operation,
            path.string().c_str(),
            ec.message().c_str());
}

/**
 * Leave and remove the directory created by enter_test_directory().
 * Registered with atexit(), so it only runs when the program exits
 * normally.
 */
static void remove_test_directory() {
    std::error_code ec;
    std::filesystem::current_path(test_directory.parent_path(), ec);
    if (ec) {
        report_fs_error("chdir", test_directory.parent_path(), ec);
        return;
    }
    remove_path(test_directory.string().c_str());
}

void enter_test_directory(const char* prefix) {
    test_directory = std::filesystem::absolute(
            cb::io::mkdtemp(std::string(prefix) + "."));
    std::filesystem::current_path(test_directory);
    atexit(remove_test_directory);
}

void remove_path(const char* path) {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    if (ec) {
        report_fs_error("remove", path, ec);
    }
}

void remove_files_with_prefix(const char* prefix) {
    const std::filesystem::path pattern(prefix);
    auto directory = pattern.parent_path();
    if (directory.empty()) {
        directory = ".";
    }
    const auto name = pattern.filename().string();

    // Collect the matches first, as it is unspecified whether a
    // directory_iterator observes entries removed while iterating
    std::vector<std::filesystem::path> matches;
    std::error_code ec;
    for (std::filesystem::directory_iterator iter(directory, ec), end;
         !ec && iter != end;
         iter.increment(ec)) {
        if (iter->path().filename().string().starts_with(name)) {
            matches.push_back(iter->path());
        }
    }
    if (ec && ec != std::errc::no_such_file_or_directory) {
        report_fs_error("list", directory, ec);
    }

    for (const auto& path : matches) {
        ec.clear();
        std::filesystem::remove_all(path, ec);
        if (ec) {
            report_fs_error("remove", path, ec);
        }
    }
}

bool copy_path(const char* from, const char* to) {
    std::error_code ec;
    std::filesystem::copy_file(
            from, to, std::filesystem::copy_options::overwrite_existing, ec);
    if (ec) {
        report_fs_error("copy", from, ec);
        return false;
    }
    return true;
}

bool move_path(const char* from, const char* to) {
    std::error_code ec;
    std::filesystem::rename(from, to, ec);
    if (ec) {
        report_fs_error("rename", from, ec);
        return false;
    }
    return true;
}

bool make_directory(const char* path) {
    std::error_code ec;
    std::filesystem::create_directories(path, ec);
    if (ec) {
        report_fs_error("mkdir", path, ec);
        return false;
    }
    return true;
}

bool path_exists(const char* path) {
    std::error_code ec;
    return std::filesystem::exists(path, ec);
}
