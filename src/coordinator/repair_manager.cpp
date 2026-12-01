#include "coordinator/repair_manager.h"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <unordered_set>
#include <vector>

#include "coordinator/placement.h"

namespace dbrs {

namespace {

int64_t NowEpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

RepairManager::RepairManager(CoordinatorConfig config,
                             MetadataStore& metadata_store,
                             NodeManager& node_manager,
                             ChunkLockMap& lock_map)
    : config_(std::move(config)),
      metadata_store_(metadata_store),
      node_manager_(node_manager),
      lock_map_(lock_map) {}

RepairManager::~RepairManager() {
    Stop();
}

void RepairManager::Start() {
    std::lock_guard<std::mutex> lock(loop_mutex_);
    if (running_) {
        return;
    }
    stopping_ = false;
    running_ = true;
    worker_ = std::thread(&RepairManager::RunLoop, this);
}

void RepairManager::Stop() {
    {
        std::lock_guard<std::mutex> lock(loop_mutex_);
        if (!running_) {
            return;
        }
        stopping_ = true;
    }
    cv_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }
    std::lock_guard<std::mutex> lock(loop_mutex_);
    running_ = false;
}

void RepairManager::RunLoop() {
    while (true) {
        {
            std::unique_lock<std::mutex> lock(loop_mutex_);
            if (cv_.wait_for(lock, std::chrono::milliseconds(config_.repair_interval_ms),
                             [this]() { return stopping_; })) {
                return;
            }
        }

        auto res = RunRepairScan();
        if (!res.ok()) {
            std::cerr << "[RepairManager] scan error: " << res.status().ToString() << std::endl;
        } else if (res.value().repaired_chunks > 0 || res.value().unrecoverable_chunks > 0) {
            std::cout << "[RepairManager] scanned=" << res.value().scanned_chunks
                      << " repaired=" << res.value().repaired_chunks
                      << " still_under_replicated=" << res.value().still_under_replicated
                      << " unrecoverable=" << res.value().unrecoverable_chunks << std::endl;
        }
    }
}

StatusOr<RepairStats> RepairManager::RunRepairScan() {
    std::lock_guard<std::mutex> scan_lock(scan_mutex_);

    auto records_or = metadata_store_.ListChunkRecords();
    if (!records_or.ok()) {
        return records_or.status();
    }

    RepairStats stats;
    for (const auto& rec : records_or.value()) {
        ++stats.scanned_chunks;
        RepairSingleChunk(rec.chunk_hash, stats);
    }
    return stats;
}

void RepairManager::RepairSingleChunk(const std::string& chunk_hash, RepairStats& stats) {
    auto lock_guard = lock_map_.Acquire(chunk_hash);
    auto rec_or = metadata_store_.GetChunkRecord(chunk_hash);
    if (!rec_or.ok()) {
        return;
    }
    const ChunkRecord& rec = rec_or.value();

    std::vector<std::string> valid_nodes;
    std::vector<std::string> unavailable_nodes;
    std::unordered_set<std::string> seen;

    // Probe recorded replicas on currently healthy nodes; never assume a recovered node
    // still holds valid bytes without verifying HasChunk.
    for (const auto& r : rec.replicas) {
        if (!seen.insert(r.node_id).second) {
            continue;
        }
        if (!node_manager_.IsNodeHealthy(r.node_id)) {
            unavailable_nodes.push_back(r.node_id);
            continue;
        }
        auto client = node_manager_.GetClient(r.node_id);
        if (!client) {
            unavailable_nodes.push_back(r.node_id);
            continue;
        }
        auto has_res = client->HasChunk(chunk_hash, config_.rpc_timeout_ms);
        if (has_res.ok() && has_res.value()) {
            valid_nodes.push_back(r.node_id);
        } else {
            if (!has_res.ok() && has_res.status().code() == StatusCode::kUnavailable) {
                node_manager_.RecordRpcFailure(r.node_id, has_res.status().ToString());
            }
            unavailable_nodes.push_back(r.node_id);
        }
    }

    // Converge excess replicas (e.g., if a previously-down node came back with its old copy
    // after another node was repaired) back down to replication_factor.
    if (valid_nodes.size() > config_.replication_factor) {
        while (valid_nodes.size() > config_.replication_factor) {
            const std::string extra_node = valid_nodes.back();
            valid_nodes.pop_back();
            auto client = node_manager_.GetClient(extra_node);
            if (client) {
                (void)client->DeleteChunk(chunk_hash, config_.rpc_timeout_ms);
            }
        }
        std::vector<ReplicaInfo> converged;
        const int64_t now = NowEpochMs();
        for (const auto& id : valid_nodes) {
            converged.push_back(ReplicaInfo{id, ReplicaState::kActive, now});
        }
        (void)metadata_store_.ReplaceChunkReplicas(chunk_hash, rec.chunk_size, converged);
        return;
    }

    if (valid_nodes.size() >= config_.replication_factor) {
        // Normalize stale metadata if any unavailable entry is still recorded.
        if (!unavailable_nodes.empty() || rec.replicas.size() != valid_nodes.size()) {
            std::vector<ReplicaInfo> normalized;
            const int64_t now = NowEpochMs();
            for (const auto& id : valid_nodes) {
                normalized.push_back(ReplicaInfo{id, ReplicaState::kActive, now});
            }
            (void)metadata_store_.ReplaceChunkReplicas(chunk_hash, rec.chunk_size, normalized);
        }
        return;
    }

    if (valid_nodes.empty()) {
        ++stats.unrecoverable_chunks;
        std::vector<ReplicaInfo> updated;
        const int64_t now = NowEpochMs();
        for (const auto& id : unavailable_nodes) {
            updated.push_back(ReplicaInfo{id, ReplicaState::kUnavailable, now});
        }
        (void)metadata_store_.ReplaceChunkReplicas(chunk_hash, rec.chunk_size, updated);
        return;
    }

    // Fetch verified bytes from one of the surviving valid replicas.
    std::vector<uint8_t> chunk_bytes;
    bool fetched = false;
    for (const auto& source_id : valid_nodes) {
        auto client = node_manager_.GetClient(source_id);
        if (!client) {
            continue;
        }
        auto get_res = client->GetChunk(chunk_hash, config_.rpc_timeout_ms);
        if (get_res.ok()) {
            chunk_bytes = std::move(get_res.value());
            fetched = true;
            break;
        }
        if (get_res.status().code() == StatusCode::kUnavailable) {
            node_manager_.RecordRpcFailure(source_id, get_res.status().ToString());
        }
    }

    if (!fetched) {
        ++stats.unrecoverable_chunks;
        return;
    }

    std::unordered_set<std::string> attempted_or_valid(valid_nodes.begin(), valid_nodes.end());
    const size_t initial_valid_count = valid_nodes.size();

    while (valid_nodes.size() < config_.replication_factor) {
        const uint32_t needed =
            config_.replication_factor - static_cast<uint32_t>(valid_nodes.size());
        const auto targets = SelectReplicaNodes(
            chunk_hash, node_manager_.GetPlacementCandidates(), needed, attempted_or_valid);
        if (targets.empty()) {
            break;
        }

        for (const auto& target : targets) {
            attempted_or_valid.insert(target.node_id);
            auto client = node_manager_.GetClient(target.node_id);
            if (!client) {
                continue;
            }
            Status put_status = client->PutChunk(chunk_hash, chunk_bytes, config_.rpc_timeout_ms);
            if (put_status.ok()) {
                valid_nodes.push_back(target.node_id);
                if (valid_nodes.size() >= config_.replication_factor) {
                    break;
                }
            } else if (put_status.code() == StatusCode::kUnavailable) {
                node_manager_.RecordRpcFailure(target.node_id, put_status.ToString());
            }
        }
    }

    std::vector<ReplicaInfo> new_replicas;
    const int64_t now = NowEpochMs();
    std::unordered_set<std::string> valid_set(valid_nodes.begin(), valid_nodes.end());
    for (const auto& id : valid_nodes) {
        new_replicas.push_back(ReplicaInfo{id, ReplicaState::kActive, now});
    }
    if (valid_nodes.size() < config_.replication_factor) {
        for (const auto& id : unavailable_nodes) {
            if (valid_set.count(id) == 0) {
                new_replicas.push_back(ReplicaInfo{id, ReplicaState::kUnavailable, now});
            }
        }
        ++stats.still_under_replicated;
    } else if (valid_nodes.size() > initial_valid_count) {
        ++stats.repaired_chunks;
    }

    (void)metadata_store_.ReplaceChunkReplicas(chunk_hash, rec.chunk_size, new_replicas);
}

}  // namespace dbrs
