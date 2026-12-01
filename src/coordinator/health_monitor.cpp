#include "coordinator/health_monitor.h"

#include <algorithm>
#include <chrono>

namespace dbrs {

HealthMonitor::HealthMonitor(NodeManager& node_manager,
                             uint32_t interval_ms,
                             uint32_t rpc_timeout_ms)
    : node_manager_(node_manager),
      interval_ms_(std::max<uint32_t>(50, interval_ms)),
      rpc_timeout_ms_(rpc_timeout_ms) {}

HealthMonitor::~HealthMonitor() {
    Stop();
}

void HealthMonitor::Start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_) {
        return;
    }
    stopping_ = false;
    running_ = true;
    worker_ = std::thread(&HealthMonitor::RunLoop, this);
}

void HealthMonitor::Stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_) {
            return;
        }
        stopping_ = true;
    }
    cv_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }
    std::lock_guard<std::mutex> lock(mutex_);
    running_ = false;
}

void HealthMonitor::RunLoop() {
    while (true) {
        node_manager_.ProbeAllNodes(rpc_timeout_ms_);

        std::unique_lock<std::mutex> lock(mutex_);
        if (cv_.wait_for(lock, std::chrono::milliseconds(interval_ms_),
                         [this]() { return stopping_; })) {
            return;
        }
    }
}

}  // namespace dbrs
