#include "common/config.h"

#include <cstdlib>
#include <limits>
#include <sstream>
#include <unordered_set>

namespace dbrs {

namespace {

std::string Trim(const std::string& input) {
    const size_t first = input.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return "";
    }
    const size_t last = input.find_last_not_of(" \t\r\n");
    return input.substr(first, last - first + 1);
}

const char* GetEnvNonEmpty(const char* name) {
    const char* value = std::getenv(name);
    if (value == nullptr || value[0] == '\0') {
        return nullptr;
    }
    return value;
}

Status ParseUint32Env(const char* name, uint32_t min_val, uint32_t& out) {
    const char* raw = GetEnvNonEmpty(name);
    if (raw == nullptr) {
        return Status::Ok();
    }
    try {
        size_t pos = 0;
        const unsigned long parsed = std::stoul(raw, &pos, 10);
        if (raw[pos] != '\0' || parsed > std::numeric_limits<uint32_t>::max() ||
            parsed < min_val) {
            return Status::InvalidArgument(
                std::string("Invalid value for ") + name + ": " + raw);
        }
        out = static_cast<uint32_t>(parsed);
        return Status::Ok();
    } catch (const std::exception&) {
        return Status::InvalidArgument(
            std::string("Invalid integer for ") + name + ": " + raw);
    }
}

Status ParseSizeEnv(const char* name, size_t min_val, size_t& out) {
    const char* raw = GetEnvNonEmpty(name);
    if (raw == nullptr) {
        return Status::Ok();
    }
    try {
        size_t pos = 0;
        const unsigned long long parsed = std::stoull(raw, &pos, 10);
        if (raw[pos] != '\0' || parsed < min_val) {
            return Status::InvalidArgument(
                std::string("Invalid value for ") + name + ": " + raw);
        }
        out = static_cast<size_t>(parsed);
        return Status::Ok();
    } catch (const std::exception&) {
        return Status::InvalidArgument(
            std::string("Invalid integer for ") + name + ": " + raw);
    }
}

}  // namespace

StatusOr<std::vector<StorageNodeEndpoint>> ParseStorageNodesSpec(const std::string& spec) {
    std::vector<StorageNodeEndpoint> nodes;
    std::unordered_set<std::string> seen_ids;
    std::stringstream ss(spec);
    std::string item;

    while (std::getline(ss, item, ',')) {
        item = Trim(item);
        if (item.empty()) {
            continue;
        }
        const size_t eq = item.find('=');
        if (eq == std::string::npos || eq == 0 || eq + 1 >= item.size()) {
            return Status::InvalidArgument(
                "Invalid storage node entry (expected node_id=host:port): " + item);
        }
        StorageNodeEndpoint endpoint;
        endpoint.node_id = Trim(item.substr(0, eq));
        endpoint.address = Trim(item.substr(eq + 1));
        if (endpoint.node_id.empty() || endpoint.address.empty()) {
            return Status::InvalidArgument("Empty node_id or address in: " + item);
        }
        if (!seen_ids.insert(endpoint.node_id).second) {
            return Status::InvalidArgument("Duplicate storage node_id: " + endpoint.node_id);
        }
        nodes.push_back(std::move(endpoint));
    }

    if (nodes.empty()) {
        return Status::InvalidArgument("Storage nodes specification cannot be empty");
    }
    return nodes;
}

StatusOr<CoordinatorConfig> LoadCoordinatorConfigFromEnv() {
    CoordinatorConfig cfg;

    if (const char* v = GetEnvNonEmpty("COORDINATOR_LISTEN_ADDR")) {
        cfg.listen_address = v;
    }
    if (const char* v = GetEnvNonEmpty("METADATA_DIR")) {
        cfg.metadata_dir = v;
    }
    if (const char* v = GetEnvNonEmpty("STORAGE_NODES")) {
        auto parsed = ParseStorageNodesSpec(v);
        if (!parsed.ok()) {
            return parsed.status();
        }
        cfg.storage_nodes = std::move(parsed.value());
    }

    Status s = ParseUint32Env("REPLICATION_FACTOR", 1, cfg.replication_factor);
    if (!s.ok()) return s;

    s = ParseSizeEnv("CHUNK_SIZE", 1, cfg.chunk_size);
    if (!s.ok()) return s;

    s = ParseUint32Env("HEALTH_INTERVAL_MS", 50, cfg.health_check_interval_ms);
    if (!s.ok()) return s;

    s = ParseUint32Env("HEALTH_FAILURE_THRESHOLD", 1, cfg.health_failure_threshold);
    if (!s.ok()) return s;

    s = ParseUint32Env("REPAIR_INTERVAL_MS", 100, cfg.repair_interval_ms);
    if (!s.ok()) return s;

    s = ParseUint32Env("RPC_TIMEOUT_MS", 50, cfg.rpc_timeout_ms);
    if (!s.ok()) return s;

    s = ParseSizeEnv("WORKER_THREADS", 1, cfg.worker_threads);
    if (!s.ok()) return s;

    s = ParseSizeEnv("MAX_QUEUE_SIZE", 1, cfg.max_queue_size);
    if (!s.ok()) return s;

    return cfg;
}

StatusOr<StorageNodeConfig> LoadStorageNodeConfigFromEnv() {
    StorageNodeConfig cfg;
    if (const char* v = GetEnvNonEmpty("NODE_ID")) {
        cfg.node_id = v;
    }
    if (const char* v = GetEnvNonEmpty("STORAGE_LISTEN_ADDR")) {
        cfg.listen_address = v;
    }
    if (const char* v = GetEnvNonEmpty("DATA_DIR")) {
        cfg.data_dir = v;
    }
    if (cfg.node_id.empty()) {
        return Status::InvalidArgument("NODE_ID cannot be empty");
    }
    return cfg;
}

StatusOr<ClientConfig> LoadClientConfigFromEnv() {
    ClientConfig cfg;
    if (const char* v = GetEnvNonEmpty("COORDINATOR_ADDR")) {
        cfg.coordinator_address = v;
    }
    Status s = ParseSizeEnv("CHUNK_SIZE", 1, cfg.chunk_size);
    if (!s.ok()) return s;

    s = ParseSizeEnv("CLIENT_CONCURRENCY", 1, cfg.concurrency);
    if (!s.ok()) return s;

    s = ParseUint32Env("RPC_TIMEOUT_MS", 50, cfg.rpc_timeout_ms);
    if (!s.ok()) return s;

    return cfg;
}

}  // namespace dbrs
