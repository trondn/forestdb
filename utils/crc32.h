#pragma once

#include <cstddef>
#include <cstdint>

uint32_t crc32_8(const void* data, size_t len, uint32_t prev_value);
