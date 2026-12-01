#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace dbrs {

struct PlacementCandidate {
    std::string node_id;
    std::string address;
    bool healthy = true;
};

// Deterministic rendezvous hashing (Highest Random Weight) over (chunk_hash, node_id).
// Filters out unhealthy nodes and any node_ids in exclude_node_ids, then returns up to
// desired_count distinct nodes ranked in deterministic descending score order.
std::vector<PlacementCandidate> SelectReplicaNodes(
    std::string_view chunk_hash,
    const std::vector<PlacementCandidate>& candidates,
    uint32_t desired_count,
    const std::unordered_set<std::string>& exclude_node_ids = {});

}  // namespace dbrs
