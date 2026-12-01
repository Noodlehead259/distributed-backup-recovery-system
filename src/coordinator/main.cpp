#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <thread>

#include "common/config.h"
#include "coordinator/chunk_lock_map.h"
#include "coordinator/coordinator_service.h"
#include "coordinator/health_monitor.h"
#include "coordinator/metadata_store.h"
#include "coordinator/node_manager.h"
#include "coordinator/repair_manager.h"

namespace {

std::atomic<bool> g_shutdown_requested{false};

void HandleSignal(int /*sig*/) {
    g_shutdown_requested.store(true, std::memory_order_relaxed);
}

}  // namespace

int main() {
    auto cfg_or = dbrs::LoadCoordinatorConfigFromEnv();
    if (!cfg_or.ok()) {
        std::cerr << "Coordinator configuration error: " << cfg_or.status().ToString() << "\n";
        return 1;
    }
    const dbrs::CoordinatorConfig cfg = cfg_or.value();

    dbrs::MetadataStore metadata_store(cfg.metadata_dir);
    dbrs::Status open_status = metadata_store.Open();
    if (!open_status.ok()) {
        std::cerr << "Failed to open metadata store: " << open_status.ToString() << "\n";
        return 1;
    }

    dbrs::NodeManager node_manager(cfg.storage_nodes, cfg.health_failure_threshold);
    dbrs::ChunkLockMap lock_map;

    dbrs::HealthMonitor health_monitor(node_manager, cfg.health_check_interval_ms,
                                       cfg.rpc_timeout_ms);
    dbrs::RepairManager repair_manager(cfg, metadata_store, node_manager, lock_map);

    dbrs::CoordinatorServiceImpl service(
        cfg, metadata_store, node_manager, lock_map,
        [&repair_manager]() { return repair_manager.RunRepairScan(); });

    grpc::ServerBuilder builder;
    builder.SetMaxReceiveMessageSize(dbrs::kMaxGrpcMessageBytes);
    builder.SetMaxSendMessageSize(dbrs::kMaxGrpcMessageBytes);
    builder.AddListeningPort(cfg.listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);

    std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
    if (!server) {
        std::cerr << "Failed to start coordinator gRPC server on " << cfg.listen_address << "\n";
        return 1;
    }

    health_monitor.Start();
    repair_manager.Start();

    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);

    std::cout << "Coordinator listening on " << cfg.listen_address
              << " (metadata_dir=" << cfg.metadata_dir
              << ", replication_factor=" << cfg.replication_factor
              << ", nodes=" << cfg.storage_nodes.size()
              << ", health_interval_ms=" << cfg.health_check_interval_ms
              << ", repair_interval_ms=" << cfg.repair_interval_ms << ")" << std::endl;

    while (!g_shutdown_requested.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    std::cout << "Shutting down coordinator..." << std::endl;
    repair_manager.Stop();
    health_monitor.Stop();
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    server->Wait();
    metadata_store.Close();
    return 0;
}
