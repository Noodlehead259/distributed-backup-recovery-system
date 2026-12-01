#pragma once

#include <grpcpp/grpcpp.h>

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "common/config.h"
#include "coordinator.grpc.pb.h"
#include "coordinator/chunk_lock_map.h"
#include "coordinator/metadata_store.h"
#include "coordinator/node_manager.h"

namespace dbrs {

struct RepairStats {
    uint64_t scanned_chunks = 0;
    uint64_t repaired_chunks = 0;
    uint64_t still_under_replicated = 0;
    uint64_t unrecoverable_chunks = 0;
};

class CoordinatorServiceImpl final : public dbrs::coordinator::v1::CoordinatorService::Service {
public:
    using RepairTriggerFn = std::function<StatusOr<RepairStats>()>;

    CoordinatorServiceImpl(CoordinatorConfig config,
                           MetadataStore& metadata_store,
                           NodeManager& node_manager,
                           ChunkLockMap& lock_map,
                           RepairTriggerFn repair_trigger = nullptr);

    void SetRepairTrigger(RepairTriggerFn repair_trigger);

    grpc::Status CheckChunkExists(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::CheckChunkExistsRequest* request,
        dbrs::coordinator::v1::CheckChunkExistsResponse* response) override;

    grpc::Status BackupChunk(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::BackupChunkRequest* request,
        dbrs::coordinator::v1::BackupChunkResponse* response) override;

    grpc::Status CommitFileManifest(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::CommitFileManifestRequest* request,
        dbrs::coordinator::v1::CommitFileManifestResponse* response) override;

    grpc::Status GetFileManifest(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::GetFileManifestRequest* request,
        dbrs::coordinator::v1::GetFileManifestResponse* response) override;

    grpc::Status RestoreChunk(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::RestoreChunkRequest* request,
        dbrs::coordinator::v1::RestoreChunkResponse* response) override;

    grpc::Status ListFiles(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::ListFilesRequest* request,
        dbrs::coordinator::v1::ListFilesResponse* response) override;

    grpc::Status GetFileInfo(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::GetFileInfoRequest* request,
        dbrs::coordinator::v1::GetFileInfoResponse* response) override;

    grpc::Status GetClusterStatus(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::GetClusterStatusRequest* request,
        dbrs::coordinator::v1::GetClusterStatusResponse* response) override;

    grpc::Status TriggerRepair(
        grpc::ServerContext* context,
        const dbrs::coordinator::v1::TriggerRepairRequest* request,
        dbrs::coordinator::v1::TriggerRepairResponse* response) override;

private:
    std::vector<std::string> VerifyHealthyReplicas(const ChunkRecord& record) const;
    void PopulateManifestResponse(const FileManifest& manifest,
                                  dbrs::coordinator::v1::FileManifestResponse* out) const;

    CoordinatorConfig config_;
    MetadataStore& metadata_store_;
    NodeManager& node_manager_;
    ChunkLockMap& lock_map_;
    RepairTriggerFn repair_trigger_;
};

}  // namespace dbrs
