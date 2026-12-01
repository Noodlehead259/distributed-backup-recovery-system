#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/config.h"
#include "coordinator/placement.h"
#include "storage/storage_client.h"

namespace dbrs {

struct ManagedNodeState {
    std::string node_id;
    std::string address;
    bool healthy = true;
    uint32_t consecutive_failures = 0;
    std::string last_error;
};

// Manages configured storage node clients and tracks node health state thread-safely.
class NodeManager {
public:
    NodeManager(const std::vector<StorageNodeEndpoint>& endpoints,
                uint32_t failure_threshold);

    std::vector<PlacementCandidate> GetPlacementCandidates() const;
    std::vector<ManagedNodeState> GetAllNodeStates() const;
    std::shared_ptr<StorageNodeClient> GetClient(const std::string& node_id) const;
    bool IsNodeHealthy(const std::string& node_id) const;

    // Updates health tracking from an RPC or periodic health check outcome.
    void RecordHealthProbeSuccess(const std::string& node_id);
    void RecordHealthProbeFailure(const std::string& node_id, const std::string& error_message);

    // Immediately marks a node unhealthy if an operational RPC encounters transport failure,
    // or increments consecutive failures according to failure_threshold_.
    void RecordRpcFailure(const std::string& node_id, const std::string& error_message);

    // Probes all configured nodes once synchronously.
    void ProbeAllNodes(uint32_t timeout_ms);

private:
    struct Entry {
        ManagedNodeState state;
        std::shared_ptr<StorageNodeClient> client;
    };

    uint32_t failure_threshold_;
    mutable std::mutex mutex_;
    std::vector<std::string> node_order_;
    std::unordered_map<std::string, Entry> nodes_;
};

}  // namespace dbrs
