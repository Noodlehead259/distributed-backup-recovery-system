#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "common/status.h"

namespace dbrs {

inline constexpr size_t kDefaultChunkSize = 4ULL * 1024ULL * 1024ULL;  // 4 MiB
inline constexpr uint32_t kDefaultReplicationFactor = 2;
inline constexpr int kMaxGrpcMessageBytes = 16 * 1024 * 1024;  // 16 MiB (> 4 MiB chunk + framing)

struct StorageNodeEndpoint {
    std::string node_id;
    std::string address;

    bool operator==(const StorageNodeEndpoint& other) const {
        return node_id == other.node_id && address == other.address;
    }
};

struct CoordinatorConfig {
    std::string listen_address = "0.0.0.0:50050";
    std::string metadata_dir = "./data/metadata";
    uint32_t replication_factor = kDefaultReplicationFactor;
    size_t chunk_size = kDefaultChunkSize;
    uint32_t health_check_interval_ms = 2000;
    uint32_t health_failure_threshold = 3;
    uint32_t repair_interval_ms = 5000;
    uint32_t rpc_timeout_ms = 10000;
    size_t worker_threads = 4;
    size_t max_queue_size = 64;
    std::vector<StorageNodeEndpoint> storage_nodes = {
        {"storage1", "localhost:50051"},
        {"storage2", "localhost:50052"},
        {"storage3", "localhost:50053"},
    };
};

struct StorageNodeConfig {
    std::string node_id = "storage1";
    std::string listen_address = "0.0.0.0:50051";
    std::string data_dir = "./data/storage1";
};

struct ClientConfig {
    std::string coordinator_address = "localhost:50050";
    size_t chunk_size = kDefaultChunkSize;
    size_t concurrency = 4;
    uint32_t rpc_timeout_ms = 30000;
};

// Parse comma-separated "node_id=host:port,..." entries.
StatusOr<std::vector<StorageNodeEndpoint>> ParseStorageNodesSpec(const std::string& spec);

// Load configs from environment variables with safe defaults.
StatusOr<CoordinatorConfig> LoadCoordinatorConfigFromEnv();
StatusOr<StorageNodeConfig> LoadStorageNodeConfigFromEnv();
StatusOr<ClientConfig> LoadClientConfigFromEnv();

}  // namespace dbrs
