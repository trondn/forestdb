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

/**
 * Portable file system helpers for the tests, replacing the shell commands
 * (rm, del, cp, mv, mkdir) the tests used to run through system().
 *
 * Failures are reported on stderr. The remove functions are used to start
 * from a clean slate, so a failure there is only reported. The others
 * return false on failure so the caller can fail the test.
 *
 * The implementation lives in test_fs.cc rather than in this header, as
 * the tests include it after arch.h, which may define malloc() and
 * realloc() as macros that break the standard library headers.
 */

#pragma once

/**
 * Create a uniquely named directory (the given prefix followed by a
 * unique suffix) in the current working directory, and make it the
 * working directory of the test program. This keeps the files of test
 * programs running in parallel apart.
 *
 * The directory and its content are removed when the program exits
 * normally. If the test aborts, the directory is left behind so the
 * files can be inspected.
 *
 * @param prefix the prefix of the directory name (typically the name of
 *               the test program)
 * @throws std::system_error if the directory can't be created or entered
 */
void enter_test_directory(const char* prefix);

/**
 * Remove a file or a directory tree (like "rm -rf path"). It is not an
 * error if the path doesn't exist.
 *
 * @param path the file or directory to remove
 */
void remove_path(const char* path);

/**
 * Remove all files and directories whose name starts with the given
 * prefix (like "rm -rf prefix*"). The prefix may contain a directory
 * part (for instance "./original_dir/compact_test"), in which case the
 * entries of that directory are matched.
 *
 * @param prefix the path prefix of the entries to remove
 */
void remove_files_with_prefix(const char* prefix);

/**
 * Copy a file, overwriting the destination if it exists (like "cp").
 *
 * @param from the file to copy
 * @param to the destination
 * @return true on success, false otherwise
 */
bool copy_path(const char* from, const char* to);

/**
 * Rename a file, replacing the destination if it exists (like "mv").
 *
 * @param from the file to rename
 * @param to the new name
 * @return true on success, false otherwise
 */
bool move_path(const char* from, const char* to);

/**
 * Create a directory and any missing parent directories (like
 * "mkdir -p"). It is not an error if the directory already exists.
 *
 * @param path the directory to create
 * @return true on success, false otherwise
 */
bool make_directory(const char* path);

/**
 * Check if a file or directory exists.
 *
 * @param path the path to check
 * @return true if the path exists, false otherwise
 */
bool path_exists(const char* path);
