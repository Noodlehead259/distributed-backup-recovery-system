#include "common/chunk.h"

#include <fstream>
#include <system_error>

#include "common/hash.h"

namespace dbrs {

Status ChunkStream(std::istream& in,
                   size_t chunk_size,
                   const std::function<Status(const ChunkData&)>& callback,
                   uint64_t* out_total_size) {
    if (chunk_size == 0) {
        return Status::InvalidArgument("Chunk size must be greater than zero");
    }
    if (!callback) {
        return Status::InvalidArgument("Chunk callback cannot be empty");
    }

    std::vector<uint8_t> buffer(chunk_size);
    uint64_t index = 0;
    uint64_t offset = 0;

    while (true) {
        in.read(reinterpret_cast<char*>(buffer.data()),
                static_cast<std::streamsize>(chunk_size));
        const std::streamsize bytes_read = in.gcount();

        if (in.bad()) {
            return Status::Internal("Stream read failure while chunking");
        }
        if (bytes_read <= 0) {
            break;
        }

        const size_t actual_size = static_cast<size_t>(bytes_read);
        ChunkData chunk;
        chunk.index = index;
        chunk.offset = offset;
        chunk.bytes.assign(buffer.begin(), buffer.begin() + static_cast<std::ptrdiff_t>(actual_size));

        Status hash_status = ComputeSha256Hex(chunk.bytes, chunk.hash);
        if (!hash_status.ok()) {
            return hash_status;
        }

        Status cb_status = callback(chunk);
        if (!cb_status.ok()) {
            return cb_status;
        }

        offset += actual_size;
        ++index;

        if (in.eof()) {
            break;
        }
    }

    if (out_total_size != nullptr) {
        *out_total_size = offset;
    }
    return Status::Ok();
}

Status ForEachFileChunk(const std::filesystem::path& file_path,
                        size_t chunk_size,
                        const std::function<Status(const ChunkData&)>& callback,
                        uint64_t* out_file_size) {
    std::error_code ec;
    if (!std::filesystem::exists(file_path, ec)) {
        if (ec) {
            return Status::Internal("Failed to stat file: " + ec.message());
        }
        return Status::NotFound("Source file does not exist: " + file_path.string());
    }
    if (!std::filesystem::is_regular_file(file_path, ec)) {
        return Status::InvalidArgument("Source path is not a regular file: " + file_path.string());
    }

    std::ifstream file(file_path, std::ios::binary);
    if (!file.is_open()) {
        return Status::Internal("Failed to open file for reading: " + file_path.string());
    }

    return ChunkStream(file, chunk_size, callback, out_file_size);
}

bool IsValidLogicalFileName(std::string_view name) {
    if (name.empty() || name.size() > 1024) {
        return false;
    }
    if (name.front() == '/' || name.back() == '/') {
        return false;
    }
    for (char c : name) {
        if (c == '\0' || c == '\\') {
            return false;
        }
    }

    // Reject '.' or '..' path segments or empty '//' segments.
    size_t start = 0;
    while (start < name.size()) {
        const size_t slash = name.find('/', start);
        const std::string_view segment =
            (slash == std::string_view::npos) ? name.substr(start) : name.substr(start, slash - start);
        if (segment.empty() || segment == "." || segment == "..") {
            return false;
        }
        if (slash == std::string_view::npos) {
            break;
        }
        start = slash + 1;
    }
    return true;
}

}  // namespace dbrs
