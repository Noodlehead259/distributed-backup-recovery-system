#pragma once

#include <array>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace dbrs {

// Local content-addressed chunk storage under <data_dir>/chunks/<prefix>/<sha256>.
// Thread-safe for concurrent access across the same or different chunk hashes.
class ChunkStore {
public:
    explicit ChunkStore(std::filesystem::path data_dir);

    // Creates root chunk directory if it does not yet exist.
    Status Initialize();

    // Verifies data matches chunk_hash and stores atomically via temp file + rename.
    // Succeeds idempotently if a valid copy already exists; heals if existing copy is corrupt.
    Status PutChunk(std::string_view chunk_hash, const std::vector<uint8_t>& data);
    Status PutChunk(std::string_view chunk_hash, std::string_view data);

    // Reads and SHA-256 verifies a stored chunk. Returns NotFound or DataLoss on error.
    StatusOr<std::vector<uint8_t>> GetChunk(std::string_view chunk_hash) const;

    // Checks whether a valid chunk exists on disk. Returns DataLoss if file exists but is corrupt.
    StatusOr<bool> HasChunk(std::string_view chunk_hash) const;

    // Idempotently removes a chunk file if present.
    Status DeleteChunk(std::string_view chunk_hash);

    // Returns the filesystem path for a validated chunk hash (empty if invalid).
    std::filesystem::path ChunkPathForHash(std::string_view chunk_hash) const;

    const std::filesystem::path& data_dir() const { return data_dir_; }

private:
    static constexpr size_t kNumLockStripes = 64;

    std::mutex& StripeMutexFor(std::string_view chunk_hash) const;
    Status ValidateAndResolvePath(std::string_view chunk_hash,
                                  std::filesystem::path& out_path) const;
    Status ReadAndVerify(const std::filesystem::path& path,
                         std::string_view expected_hash,
                         std::vector<uint8_t>& out_data) const;
    Status WriteAtomically(const std::filesystem::path& target_path,
                           const uint8_t* data,
                           size_t size) const;

    std::filesystem::path data_dir_;
    std::filesystem::path chunks_dir_;
    mutable std::array<std::mutex, kNumLockStripes> lock_stripes_;
};

}  // namespace dbrs
