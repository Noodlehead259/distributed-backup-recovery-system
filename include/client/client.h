#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "coordinator.grpc.pb.h"
#include "coordinator/coordinator_service.h"

namespace dbrs {

struct BackupSummary {
    std::string logical_name;
    uint64_t original_size = 0;
    uint64_t total_chunks = 0;
    uint64_t uploaded_chunks = 0;
    uint64_t deduplicated_chunks = 0;
};

struct RestoreSummary {
    std::string logical_name;
    uint64_t restored_size = 0;
    uint64_t total_chunks = 0;
};

struct FileSummaryInfo {
    std::string logical_name;
    uint64_t original_size = 0;
    uint64_t chunk_count = 0;
    int64_t created_at_epoch_ms = 0;
};

struct ManifestChunkView {
    std::string chunk_hash;
    uint64_t chunk_size = 0;
    uint64_t offset = 0;
    std::vector<std::string> active_replica_nodes;
    std::vector<std::string> unavailable_replica_nodes;
};

struct FileManifestView {
    std::string logical_name;
    uint64_t original_size = 0;
    int64_t created_at_epoch_ms = 0;
    std::vector<ManifestChunkView> chunks;
};

struct NodeStatusView {
    std::string node_id;
    std::string address;
    bool healthy = false;
    uint32_t consecutive_failures = 0;
    std::string last_error;
};

struct ClusterStatusView {
    uint32_t replication_factor = 0;
    uint64_t total_files = 0;
    uint64_t total_unique_chunks = 0;
    uint64_t under_replicated_chunks = 0;
    uint64_t unavailable_chunks = 0;
    std::vector<NodeStatusView> nodes;
};

class BackupClient {
public:
    explicit BackupClient(ClientConfig config);

    StatusOr<BackupSummary> BackupFile(const std::filesystem::path& source_path,
                                       const std::string& logical_name) const;

    StatusOr<RestoreSummary> RestoreFile(const std::string& logical_name,
                                         const std::filesystem::path& destination_path) const;

    StatusOr<std::vector<FileSummaryInfo>> ListFiles() const;
    StatusOr<FileManifestView> GetFileInfo(const std::string& logical_name) const;
    StatusOr<ClusterStatusView> GetClusterStatus() const;
    StatusOr<RepairStats> TriggerRepair() const;

private:
    StatusOr<bool> UploadOrDeduplicateChunk(const std::string& chunk_hash,
                                            std::vector<uint8_t> bytes) const;
    StatusOr<std::vector<uint8_t>> FetchAndVerifyChunk(const std::string& chunk_hash,
                                                       uint64_t expected_size) const;

    ClientConfig config_;
    std::unique_ptr<dbrs::coordinator::v1::CoordinatorService::Stub> stub_;
};

}  // namespace dbrs
