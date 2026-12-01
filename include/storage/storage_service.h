#pragma once

#include <grpcpp/grpcpp.h>

#include <string>

#include "storage.grpc.pb.h"
#include "storage/chunk_store.h"

namespace dbrs {

class StorageServiceImpl final : public dbrs::storage::v1::StorageService::Service {
public:
    StorageServiceImpl(std::string node_id, ChunkStore& store);

    grpc::Status HealthCheck(grpc::ServerContext* context,
                             const dbrs::storage::v1::HealthCheckRequest* request,
                             dbrs::storage::v1::HealthCheckResponse* response) override;

    grpc::Status PutChunk(grpc::ServerContext* context,
                          const dbrs::storage::v1::PutChunkRequest* request,
                          dbrs::storage::v1::PutChunkResponse* response) override;

    grpc::Status GetChunk(grpc::ServerContext* context,
                          const dbrs::storage::v1::GetChunkRequest* request,
                          dbrs::storage::v1::GetChunkResponse* response) override;

    grpc::Status HasChunk(grpc::ServerContext* context,
                          const dbrs::storage::v1::HasChunkRequest* request,
                          dbrs::storage::v1::HasChunkResponse* response) override;

    grpc::Status DeleteChunk(grpc::ServerContext* context,
                             const dbrs::storage::v1::DeleteChunkRequest* request,
                             dbrs::storage::v1::DeleteChunkResponse* response) override;

private:
    std::string node_id_;
    ChunkStore& store_;
};

}  // namespace dbrs
