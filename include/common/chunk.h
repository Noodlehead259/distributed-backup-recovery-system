#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <istream>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "common/status.h"

namespace dbrs {

struct ChunkData {
    uint64_t index = 0;
    uint64_t offset = 0;
    std::string hash;
    std::vector<uint8_t> bytes;
};

struct ChunkMeta {
    uint64_t index = 0;
    uint64_t offset = 0;
    uint64_t size = 0;
    std::string hash;
};

// Streams an input stream in fixed-size chunks without buffering the whole input.
// For an empty stream, invokes callback 0 times, sets out_total_size = 0, returns OK.
Status ChunkStream(std::istream& in,
                   size_t chunk_size,
                   const std::function<Status(const ChunkData&)>& callback,
                   uint64_t* out_total_size = nullptr);

// Opens file_path in binary mode and streams it into chunks of size at most chunk_size.
Status ForEachFileChunk(const std::filesystem::path& file_path,
                        size_t chunk_size,
                        const std::function<Status(const ChunkData&)>& callback,
                        uint64_t* out_file_size = nullptr);

// Validates logical file name metadata (non-empty, relative, no '\', '..', or NUL).
bool IsValidLogicalFileName(std::string_view name);

}  // namespace dbrs
