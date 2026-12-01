#include "storage/chunk_store.h"

#include <atomic>
#include <fstream>
#include <functional>
#include <system_error>

#include "common/hash.h"

namespace dbrs {

namespace {

std::atomic<uint64_t> g_temp_file_seq{0};

}  // namespace

ChunkStore::ChunkStore(std::filesystem::path data_dir)
    : data_dir_(std::move(data_dir)), chunks_dir_(data_dir_ / "chunks") {}

Status ChunkStore::Initialize() {
    std::error_code ec;
    std::filesystem::create_directories(chunks_dir_, ec);
    if (ec) {
        return Status::Internal("Failed to create chunks directory '" + chunks_dir_.string() +
                                "': " + ec.message());
    }
    return Status::Ok();
}

std::mutex& ChunkStore::StripeMutexFor(std::string_view chunk_hash) const {
    const size_t h = std::hash<std::string_view>{}(chunk_hash);
    return lock_stripes_[h % kNumLockStripes];
}

std::filesystem::path ChunkStore::ChunkPathForHash(std::string_view chunk_hash) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return {};
    }
    const std::string prefix(chunk_hash.substr(0, 2));
    return chunks_dir_ / prefix / std::string(chunk_hash);
}

Status ChunkStore::ValidateAndResolvePath(std::string_view chunk_hash,
                                          std::filesystem::path& out_path) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument(
            "Invalid chunk hash (expected 64 lowercase hex characters)");
    }
    out_path = ChunkPathForHash(chunk_hash);
    return Status::Ok();
}

Status ChunkStore::ReadAndVerify(const std::filesystem::path& path,
                                 std::string_view expected_hash,
                                 std::vector<uint8_t>& out_data) const {
    std::error_code ec;
    const auto file_size = std::filesystem::file_size(path, ec);
    if (ec) {
        return Status::Internal("Failed to stat chunk file '" + path.string() +
                                "': " + ec.message());
    }

    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
        return Status::Internal("Failed to open chunk file '" + path.string() + "'");
    }

    out_data.resize(static_cast<size_t>(file_size));
    if (file_size > 0) {
        in.read(reinterpret_cast<char*>(out_data.data()),
                static_cast<std::streamsize>(file_size));
        if (!in || static_cast<uintmax_t>(in.gcount()) != file_size) {
            out_data.clear();
            return Status::Internal("Failed to read complete chunk file '" + path.string() + "'");
        }
    }

    std::string actual_hash;
    Status hash_status = ComputeSha256Hex(out_data, actual_hash);
    if (!hash_status.ok()) {
        out_data.clear();
        return hash_status;
    }
    if (actual_hash != expected_hash) {
        out_data.clear();
        return Status::DataLoss("Chunk corruption detected for " + std::string(expected_hash) +
                                " (stored hash mismatch: " + actual_hash + ")");
    }
    return Status::Ok();
}

Status ChunkStore::WriteAtomically(const std::filesystem::path& target_path,
                                   const uint8_t* data,
                                   size_t size) const {
    std::error_code ec;
    std::filesystem::create_directories(target_path.parent_path(), ec);
    if (ec) {
        return Status::Internal("Failed to create chunk parent directory: " + ec.message());
    }

    const uint64_t seq = g_temp_file_seq.fetch_add(1, std::memory_order_relaxed);
    const std::filesystem::path temp_path =
        target_path.string() + ".tmp." + std::to_string(seq);

    {
        std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open()) {
            return Status::Internal("Failed to create temp chunk file '" + temp_path.string() + "'");
        }
        if (size > 0) {
            out.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(size));
        }
        out.flush();
        if (!out) {
            out.close();
            std::filesystem::remove(temp_path, ec);
            return Status::Internal("Failed writing temp chunk file '" + temp_path.string() + "'");
        }
    }

    std::filesystem::rename(temp_path, target_path, ec);
    if (ec) {
        std::error_code rm_ec;
        std::filesystem::remove(temp_path, rm_ec);
        return Status::Internal("Failed atomic rename to '" + target_path.string() +
                                "': " + ec.message());
    }
    return Status::Ok();
}

Status ChunkStore::PutChunk(std::string_view chunk_hash, const std::vector<uint8_t>& data) {
    std::filesystem::path target_path;
    Status s = ValidateAndResolvePath(chunk_hash, target_path);
    if (!s.ok()) {
        return s;
    }

    std::string actual_hash;
    s = ComputeSha256Hex(data, actual_hash);
    if (!s.ok()) {
        return s;
    }
    if (actual_hash != chunk_hash) {
        return Status::InvalidArgument("Chunk hash mismatch: expected " + std::string(chunk_hash) +
                                       ", computed " + actual_hash);
    }

    std::lock_guard<std::mutex> lock(StripeMutexFor(chunk_hash));
    std::error_code ec;
    if (std::filesystem::exists(target_path, ec)) {
        std::vector<uint8_t> existing;
        Status verify_status = ReadAndVerify(target_path, chunk_hash, existing);
        if (verify_status.ok()) {
            return Status::Ok();  // Idempotent: valid chunk already present.
        }
        // Existing chunk is corrupt; heal it by atomically replacing with verified incoming bytes.
    }

    return WriteAtomically(target_path, data.data(), data.size());
}

Status ChunkStore::PutChunk(std::string_view chunk_hash, std::string_view data) {
    std::vector<uint8_t> bytes(data.begin(), data.end());
    return PutChunk(chunk_hash, bytes);
}

StatusOr<std::vector<uint8_t>> ChunkStore::GetChunk(std::string_view chunk_hash) const {
    std::filesystem::path target_path;
    Status s = ValidateAndResolvePath(chunk_hash, target_path);
    if (!s.ok()) {
        return s;
    }

    std::lock_guard<std::mutex> lock(StripeMutexFor(chunk_hash));
    std::error_code ec;
    if (!std::filesystem::exists(target_path, ec)) {
        if (ec) {
            return Status::Internal("Failed to check chunk existence: " + ec.message());
        }
        return Status::NotFound("Chunk not found: " + std::string(chunk_hash));
    }

    std::vector<uint8_t> bytes;
    s = ReadAndVerify(target_path, chunk_hash, bytes);
    if (!s.ok()) {
        return s;
    }
    return bytes;
}

StatusOr<bool> ChunkStore::HasChunk(std::string_view chunk_hash) const {
    std::filesystem::path target_path;
    Status s = ValidateAndResolvePath(chunk_hash, target_path);
    if (!s.ok()) {
        return s;
    }

    std::lock_guard<std::mutex> lock(StripeMutexFor(chunk_hash));
    std::error_code ec;
    if (!std::filesystem::exists(target_path, ec)) {
        if (ec) {
            return Status::Internal("Failed to check chunk existence: " + ec.message());
        }
        return false;
    }

    std::vector<uint8_t> bytes;
    s = ReadAndVerify(target_path, chunk_hash, bytes);
    if (!s.ok()) {
        return s;
    }
    return true;
}

Status ChunkStore::DeleteChunk(std::string_view chunk_hash) {
    std::filesystem::path target_path;
    Status s = ValidateAndResolvePath(chunk_hash, target_path);
    if (!s.ok()) {
        return s;
    }

    std::lock_guard<std::mutex> lock(StripeMutexFor(chunk_hash));
    std::error_code ec;
    std::filesystem::remove(target_path, ec);
    if (ec) {
        return Status::Internal("Failed to delete chunk '" + std::string(chunk_hash) +
                                "': " + ec.message());
    }
    return Status::Ok();
}

}  // namespace dbrs
