#include "coordinator/node_manager.h"

#include <algorithm>

namespace dbrs {

NodeManager::NodeManager(const std::vector<StorageNodeEndpoint>& endpoints,
                         uint32_t failure_threshold)
    : failure_threshold_(std::max<uint32_t>(1, failure_threshold)) {
    for (const auto& ep : endpoints) {
        if (ep.node_id.empty() || ep.address.empty() || nodes_.count(ep.node_id) > 0) {
            continue;
        }
        Entry entry;
        entry.state.node_id = ep.node_id;
        entry.state.address = ep.address;
        entry.state.healthy = true;
        entry.state.consecutive_failures = 0;
        entry.client = std::make_shared<StorageNodeClient>(ep.address);
        node_order_.push_back(ep.node_id);
        nodes_.emplace(ep.node_id, std::move(entry));
    }
}

std::vector<PlacementCandidate> NodeManager::GetPlacementCandidates() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PlacementCandidate> out;
    out.reserve(node_order_.size());
    for (const auto& id : node_order_) {
        const auto& s = nodes_.at(id).state;
        out.push_back(PlacementCandidate{s.node_id, s.address, s.healthy});
    }
    return out;
}

std::vector<ManagedNodeState> NodeManager::GetAllNodeStates() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<ManagedNodeState> out;
    out.reserve(node_order_.size());
    for (const auto& id : node_order_) {
        out.push_back(nodes_.at(id).state);
    }
    return out;
}

std::shared_ptr<StorageNodeClient> NodeManager::GetClient(const std::string& node_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    if (it == nodes_.end()) {
        return nullptr;
    }
    return it->second.client;
}

bool NodeManager::IsNodeHealthy(const std::string& node_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    return it != nodes_.end() && it->second.state.healthy;
}

void NodeManager::RecordHealthProbeSuccess(const std::string& node_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    if (it == nodes_.end()) {
        return;
    }
    it->second.state.healthy = true;
    it->second.state.consecutive_failures = 0;
    it->second.state.last_error.clear();
}

void NodeManager::RecordHealthProbeFailure(const std::string& node_id,
                                           const std::string& error_message) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    if (it == nodes_.end()) {
        return;
    }
    auto& st = it->second.state;
    st.consecutive_failures += 1;
    st.last_error = error_message;
    if (st.consecutive_failures >= failure_threshold_) {
        st.healthy = false;
    }
}

void NodeManager::RecordRpcFailure(const std::string& node_id, const std::string& error_message) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    if (it == nodes_.end()) {
        return;
    }
    ++it->second.failure_epoch;
    auto& st = it->second.state;
    st.consecutive_failures += 1;
    st.last_error = error_message;
    if (st.consecutive_failures >= failure_threshold_) {
        st.healthy = false;
    }
}

void NodeManager::ProbeAllNodes(uint32_t timeout_ms) {
    struct Target {
        std::string node_id;
        std::shared_ptr<StorageNodeClient> client;
        uint64_t epoch_before = 0;
    };
    std::vector<Target> targets;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        targets.reserve(node_order_.size());
        for (const auto& id : node_order_) {
            const auto& entry = nodes_.at(id);
            targets.push_back(Target{id, entry.client, entry.failure_epoch});
        }
    }

    for (const auto& t : targets) {
        auto res = t.client->HealthCheck(timeout_ms);
        if (res.ok() && res.value().healthy) {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = nodes_.find(t.node_id);
            if (it != nodes_.end() && it->second.failure_epoch == t.epoch_before) {
                it->second.state.healthy = true;
                it->second.state.consecutive_failures = 0;
                it->second.state.last_error.clear();
            }
        } else if (res.ok()) {
            RecordHealthProbeFailure(t.node_id,
                                     "Node reported unhealthy: " + res.value().message);
        } else {
            RecordHealthProbeFailure(t.node_id, res.status().ToString());
        }
    }
}

}  // namespace dbrs
