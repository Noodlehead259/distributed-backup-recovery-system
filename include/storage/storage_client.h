#pragma once

#include <grpcpp/grpcpp.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage.grpc.pb.h"

namespace dbrs {

struct StorageHealthInfo {
    std::string node_id;
    bool healthy = false;
    std::string version;
    std::string message;
};

class StorageNodeClient {
public:
    explicit StorageNodeClient(const std::string& address);
    explicit StorageNodeClient(std::shared_ptr<grpc::Channel> channel);

    StatusOr<StorageHealthInfo> HealthCheck(uint32_t timeout_ms) const;
    Status PutChunk(std::string_view chunk_hash,
                    const std::vector<uint8_t>& data,
                    uint32_t timeout_ms) const;
    StatusOr<std::vector<uint8_t>> GetChunk(std::string_view chunk_hash,
                                            uint32_t timeout_ms) const;
    StatusOr<bool> HasChunk(std::string_view chunk_hash, uint32_t timeout_ms) const;
    Status DeleteChunk(std::string_view chunk_hash, uint32_t timeout_ms) const;

private:
    std::unique_ptr<dbrs::storage::v1::StorageService::Stub> stub_;
};

}  // namespace dbrs
