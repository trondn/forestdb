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

#pragma once

#include "common.h"
#include <cstdint>
#include <span>

void btree_fast_str_kv_set_key(void* key, std::span<const uint8_t> str);
void btree_fast_str_kv_set_inf_key(void *key);
int btree_fast_str_kv_is_inf_key(void *key);
/**
 * Get the key stored in a B-tree key slot (without copying it).
 *
 * @param key The key slot (holding a pointer to the key)
 * @return The key, which is empty if no key is set. The returned span
 *         is only valid as long as the key isn't changed or freed.
 */
std::span<uint8_t> btree_fast_str_kv_get_key(void* key);
void btree_fast_str_kv_free_key(void *key);

struct BTreeKVOps;
BTreeKVOps* btree_fast_str_kv_get_kb64_vb64(BTreeKVOps* kv_ops);
