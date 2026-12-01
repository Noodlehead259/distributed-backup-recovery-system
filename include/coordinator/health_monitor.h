#pragma once

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>

#include "coordinator/node_manager.h"

namespace dbrs {

// Periodically probes all configured storage nodes with HealthCheck RPCs.
// Stops cleanly via condition_variable + thread join (no detached threads).
class HealthMonitor {
public:
    HealthMonitor(NodeManager& node_manager,
                  uint32_t interval_ms,
                  uint32_t rpc_timeout_ms);
    ~HealthMonitor();

    HealthMonitor(const HealthMonitor&) = delete;
    HealthMonitor& operator=(const HealthMonitor&) = delete;

    void Start();
    void Stop();

private:
    void RunLoop();

    NodeManager& node_manager_;
    uint32_t interval_ms_;
    uint32_t rpc_timeout_ms_;

    std::mutex mutex_;
    std::condition_variable cv_;
    bool running_ = false;
    bool stopping_ = false;
    std::thread worker_;
};

}  // namespace dbrs
