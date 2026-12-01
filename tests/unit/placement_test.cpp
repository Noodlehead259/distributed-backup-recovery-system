#include <gtest/gtest.h>

#include <string>
#include <unordered_set>
#include <vector>

#include "common/hash.h"
#include "coordinator/chunk_lock_map.h"
#include "coordinator/placement.h"

namespace dbrs {
namespace {

TEST(PlacementTest, SelectsDistinctHealthyNodesDeterministically) {
    const std::string chunk_hash = Sha256Hex(std::string_view("placement-chunk")).value();
    const std::vector<PlacementCandidate> nodes = {
        {"storage1", "storage1:50051", true},
        {"storage2", "storage2:50052", true},
        {"storage3", "storage3:50053", true},
    };

    const auto first = SelectReplicaNodes(chunk_hash, nodes, 2);
    const auto second = SelectReplicaNodes(chunk_hash, nodes, 2);

    ASSERT_EQ(first.size(), 2u);
    ASSERT_EQ(second.size(), 2u);
    EXPECT_NE(first[0].node_id, first[1].node_id);
    EXPECT_EQ(first[0].node_id, second[0].node_id);
    EXPECT_EQ(first[1].node_id, second[1].node_id);
}

TEST(PlacementTest, ExcludesUnhealthyAndExcludedNodes) {
    const std::string chunk_hash = Sha256Hex(std::string_view("exclude-test")).value();
    const std::vector<PlacementCandidate> nodes = {
        {"storage1", "storage1:50051", false},
        {"storage2", "storage2:50052", true},
        {"storage3", "storage3:50053", true},
    };

    const auto selected = SelectReplicaNodes(chunk_hash, nodes, 2);
    ASSERT_EQ(selected.size(), 2u);
    for (const auto& s : selected) {
        EXPECT_NE(s.node_id, "storage1");
    }

    const std::unordered_set<std::string> exclude = {"storage2"};
    const auto after_exclude = SelectReplicaNodes(chunk_hash, nodes, 2, exclude);
    ASSERT_EQ(after_exclude.size(), 1u);
    EXPECT_EQ(after_exclude[0].node_id, "storage3");
}

TEST(PlacementTest, ReturnsFewerThanRequestedWhenInsufficientHealthyNodes) {
    const std::string chunk_hash = Sha256Hex(std::string_view("insufficient-test")).value();
    const std::vector<PlacementCandidate> nodes = {
        {"storage1", "storage1:50051", false},
        {"storage2", "storage2:50052", true},
        {"storage3", "storage3:50053", false},
    };

    const auto selected = SelectReplicaNodes(chunk_hash, nodes, 2);
    ASSERT_EQ(selected.size(), 1u);
    EXPECT_EQ(selected[0].node_id, "storage2");
}

TEST(ChunkLockMapTest, CleansUpExpiredLocksAfterGuardRelease) {
    ChunkLockMap lock_map;
    EXPECT_EQ(lock_map.ActiveLockCount(), 0u);
    {
        auto g = lock_map.Acquire("hash-a");
        EXPECT_EQ(lock_map.ActiveLockCount(), 1u);
    }
    EXPECT_EQ(lock_map.ActiveLockCount(), 0u);
}

}  // namespace
}  // namespace dbrs
