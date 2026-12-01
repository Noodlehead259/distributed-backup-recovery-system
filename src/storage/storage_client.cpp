#include "storage/storage_client.h"

#include "common/grpc_utils.h"
#include "common/hash.h"

namespace dbrs {

StorageNodeClient::StorageNodeClient(const std::string& address)
    : StorageNodeClient(CreateGrpcChannel(address)) {}

StorageNodeClient::StorageNodeClient(std::shared_ptr<grpc::Channel> channel)
    : stub_(dbrs::storage::v1::StorageService::NewStub(std::move(channel))) {}

StatusOr<StorageHealthInfo> StorageNodeClient::HealthCheck(uint32_t timeout_ms) const {
    dbrs::storage::v1::HealthCheckRequest req;
    dbrs::storage::v1::HealthCheckResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, timeout_ms);

    const grpc::Status rpc_status = stub_->HealthCheck(&ctx, req, &resp);
    if (!rpc_status.ok()) {
        return FromGrpcStatus(rpc_status);
    }

    StorageHealthInfo info;
    info.node_id = resp.node_id();
    info.healthy = resp.healthy();
    info.version = resp.version();
    info.message = resp.message();
    return info;
}

Status StorageNodeClient::PutChunk(std::string_view chunk_hash,
                                   const std::vector<uint8_t>& data,
                                   uint32_t timeout_ms) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash");
    }

    dbrs::storage::v1::PutChunkRequest req;
    req.set_chunk_hash(chunk_hash.data(), chunk_hash.size());
    if (!data.empty()) {
        req.set_data(data.data(), data.size());
    }

    dbrs::storage::v1::PutChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, timeout_ms);

    const grpc::Status rpc_status = stub_->PutChunk(&ctx, req, &resp);
    if (!rpc_status.ok()) {
        return FromGrpcStatus(rpc_status);
    }
    if (!resp.success() || resp.verified_hash() != chunk_hash) {
        return Status::Internal("Storage node did not confirm verified hash: " + resp.message());
    }
    return Status::Ok();
}

StatusOr<std::vector<uint8_t>> StorageNodeClient::GetChunk(std::string_view chunk_hash,
                                                           uint32_t timeout_ms) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash");
    }

    dbrs::storage::v1::GetChunkRequest req;
    req.set_chunk_hash(chunk_hash.data(), chunk_hash.size());

    dbrs::storage::v1::GetChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, timeout_ms);

    const grpc::Status rpc_status = stub_->GetChunk(&ctx, req, &resp);
    if (!rpc_status.ok()) {
        return FromGrpcStatus(rpc_status);
    }
    if (!resp.success()) {
        return Status::Internal("Storage node returned unsuccessful GetChunk: " + resp.message());
    }

    const std::string& raw = resp.data();
    std::vector<uint8_t> bytes(raw.begin(), raw.end());
    std::string actual_hash;
    Status hash_status = ComputeSha256Hex(bytes, actual_hash);
    if (!hash_status.ok()) {
        return hash_status;
    }
    if (actual_hash != chunk_hash) {
        return Status::DataLoss("Client-side SHA-256 verification failed for chunk " +
                                std::string(chunk_hash));
    }
    return bytes;
}

StatusOr<bool> StorageNodeClient::HasChunk(std::string_view chunk_hash,
                                           uint32_t timeout_ms) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash");
    }

    dbrs::storage::v1::HasChunkRequest req;
    req.set_chunk_hash(chunk_hash.data(), chunk_hash.size());

    dbrs::storage::v1::HasChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, timeout_ms);

    const grpc::Status rpc_status = stub_->HasChunk(&ctx, req, &resp);
    if (!rpc_status.ok()) {
        return FromGrpcStatus(rpc_status);
    }
    return resp.exists();
}

Status StorageNodeClient::DeleteChunk(std::string_view chunk_hash, uint32_t timeout_ms) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash");
    }

    dbrs::storage::v1::DeleteChunkRequest req;
    req.set_chunk_hash(chunk_hash.data(), chunk_hash.size());

    dbrs::storage::v1::DeleteChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, timeout_ms);

    const grpc::Status rpc_status = stub_->DeleteChunk(&ctx, req, &resp);
    if (!rpc_status.ok()) {
        return FromGrpcStatus(rpc_status);
    }
    if (!resp.success()) {
        return Status::Internal("Storage node DeleteChunk failed: " + resp.message());
    }
    return Status::Ok();
}

}  // namespace dbrs
