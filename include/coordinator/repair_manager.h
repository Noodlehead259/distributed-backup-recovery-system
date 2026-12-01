#pragma once

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>

#include "common/config.h"
#include "common/status.h"
#include "coordinator/chunk_lock_map.h"
#include "coordinator/coordinator_service.h"
#include "coordinator/metadata_store.h"
#include "coordinator/node_manager.h"

namespace dbrs {

// Scans for under-replicated chunks and re-replicates them onto distinct healthy storage nodes.
// Supports both periodic background scans and explicit synchronous TriggerRepair() scans.
class RepairManager {
public:
    RepairManager(CoordinatorConfig config,
                  MetadataStore& metadata_store,
                  NodeManager& node_manager,
                  ChunkLockMap& lock_map);
    ~RepairManager();

    RepairManager(const RepairManager&) = delete;
    RepairManager& operator=(const RepairManager&) = delete;

    void Start();
    void Stop();

    // Runs one complete repair pass synchronously. Safe against concurrent callers.
    StatusOr<RepairStats> RunRepairScan();

private:
    void RunLoop();
    void RepairSingleChunk(const std::string& chunk_hash, RepairStats& stats);

    CoordinatorConfig config_;
    MetadataStore& metadata_store_;
    NodeManager& node_manager_;
    ChunkLockMap& lock_map_;

    std::mutex scan_mutex_;
    std::mutex loop_mutex_;
    std::condition_variable cv_;
    bool running_ = false;
    bool stopping_ = false;
    std::thread worker_;
};

}  // namespace dbrs
