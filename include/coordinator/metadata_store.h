#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace rocksdb {
class DB;
}

namespace dbrs {

enum class ReplicaState {
    kActive = 1,
    kUnavailable = 2,
    kRepairing = 3,
};

struct ManifestChunk {
    std::string chunk_hash;
    uint64_t chunk_size = 0;
    uint64_t offset = 0;
};

struct FileManifest {
    std::string logical_name;
    uint64_t original_size = 0;
    int64_t created_at_epoch_ms = 0;
    std::vector<ManifestChunk> chunks;
};

struct ReplicaInfo {
    std::string node_id;
    ReplicaState state = ReplicaState::kActive;
    int64_t updated_at_epoch_ms = 0;
};

struct ChunkRecord {
    std::string chunk_hash;
    uint64_t chunk_size = 0;
    std::vector<ReplicaInfo> replicas;
};

// Persistent RocksDB-backed metadata store for file manifests and chunk replica records.
// Keys:
//   file:<logical_name> -> serialized FileManifestProto
//   chunk:<sha256>      -> serialized ChunkRecordProto
class MetadataStore {
public:
    explicit MetadataStore(std::filesystem::path db_path);
    ~MetadataStore();

    MetadataStore(const MetadataStore&) = delete;
    MetadataStore& operator=(const MetadataStore&) = delete;

    Status Open();
    void Close();
    bool is_open() const;

    Status PutFileManifest(const FileManifest& manifest);
    StatusOr<FileManifest> GetFileManifest(std::string_view logical_name) const;
    StatusOr<std::vector<FileManifest>> ListFileManifests() const;
    Status DeleteFileManifest(std::string_view logical_name);

    Status PutChunkRecord(const ChunkRecord& record);
    StatusOr<ChunkRecord> GetChunkRecord(std::string_view chunk_hash) const;
    StatusOr<std::vector<ChunkRecord>> ListChunkRecords() const;

    // Atomically writes a FileManifest and a set of ChunkRecords in one RocksDB WriteBatch.
    Status CommitManifestAndChunks(const FileManifest& manifest,
                                   const std::vector<ChunkRecord>& chunk_records);

    // Atomically updates/adds a replica entry for chunk_hash without duplicating node_id.
    Status UpsertChunkReplica(std::string_view chunk_hash,
                              uint64_t chunk_size,
                              const std::string& node_id,
                              ReplicaState state);

    // Replaces the replica list for an existing chunk record (deduplicating node_id).
    Status ReplaceChunkReplicas(std::string_view chunk_hash,
                                uint64_t chunk_size,
                                const std::vector<ReplicaInfo>& replicas);

private:
    static std::string FileKey(std::string_view logical_name);
    static std::string ChunkKey(std::string_view chunk_hash);
    static Status SerializeManifest(const FileManifest& manifest, std::string& out_bytes);
    static Status DeserializeManifest(const std::string& bytes, FileManifest& out_manifest);
    static Status SerializeChunkRecord(const ChunkRecord& record, std::string& out_bytes);
    static Status DeserializeChunkRecord(const std::string& bytes, ChunkRecord& out_record);
    static int64_t NowEpochMs();

    std::filesystem::path db_path_;
    mutable std::mutex mutex_;
    std::unique_ptr<rocksdb::DB> db_;
};

}  // namespace dbrs
