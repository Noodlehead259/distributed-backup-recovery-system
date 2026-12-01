#include "storage/storage_service.h"

#include <filesystem>
#include <system_error>

#include "common/grpc_utils.h"

namespace dbrs {

StorageServiceImpl::StorageServiceImpl(std::string node_id, ChunkStore& store)
    : node_id_(std::move(node_id)), store_(store) {}

grpc::Status StorageServiceImpl::HealthCheck(
    grpc::ServerContext* /*context*/,
    const dbrs::storage::v1::HealthCheckRequest* /*request*/,
    dbrs::storage::v1::HealthCheckResponse* response) {
    std::error_code ec;
    const bool dir_ok = std::filesystem::exists(store_.data_dir(), ec) &&
                        std::filesystem::is_directory(store_.data_dir(), ec);
    response->set_node_id(node_id_);
    response->set_healthy(dir_ok);
    response->set_version("0.1.0");
    response->set_message(dir_ok ? "healthy" : "storage data directory unavailable");
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::PutChunk(
    grpc::ServerContext* /*context*/,
    const dbrs::storage::v1::PutChunkRequest* request,
    dbrs::storage::v1::PutChunkResponse* response) {
    Status s = store_.PutChunk(request->chunk_hash(), request->data());
    if (!s.ok()) {
        response->set_success(false);
        response->set_message(s.message());
        return ToGrpcStatus(s);
    }
    response->set_success(true);
    response->set_message("stored");
    response->set_verified_hash(request->chunk_hash());
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::GetChunk(
    grpc::ServerContext* /*context*/,
    const dbrs::storage::v1::GetChunkRequest* request,
    dbrs::storage::v1::GetChunkResponse* response) {
    auto res = store_.GetChunk(request->chunk_hash());
    if (!res.ok()) {
        response->set_success(false);
        response->set_message(res.status().message());
        return ToGrpcStatus(res.status());
    }
    const auto& bytes = res.value();
    response->set_success(true);
    response->set_data(bytes.data(), bytes.size());
    response->set_message("ok");
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::HasChunk(
    grpc::ServerContext* /*context*/,
    const dbrs::storage::v1::HasChunkRequest* request,
    dbrs::storage::v1::HasChunkResponse* response) {
    auto res = store_.HasChunk(request->chunk_hash());
    if (!res.ok()) {
        response->set_exists(false);
        response->set_message(res.status().message());
        return ToGrpcStatus(res.status());
    }
    response->set_exists(res.value());
    response->set_message(res.value() ? "present" : "absent");
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::DeleteChunk(
    grpc::ServerContext* /*context*/,
    const dbrs::storage::v1::DeleteChunkRequest* request,
    dbrs::storage::v1::DeleteChunkResponse* response) {
    Status s = store_.DeleteChunk(request->chunk_hash());
    if (!s.ok()) {
        response->set_success(false);
        response->set_message(s.message());
        return ToGrpcStatus(s);
    }
    response->set_success(true);
    response->set_message("deleted");
    return grpc::Status::OK;
}

}  // namespace dbrs
