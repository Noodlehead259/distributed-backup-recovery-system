#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

#include "common/config.h"
#include "storage/chunk_store.h"
#include "storage/storage_service.h"

namespace {

std::atomic<bool> g_shutdown_requested{false};

void HandleSignal(int /*sig*/) {
    g_shutdown_requested.store(true, std::memory_order_relaxed);
}

}  // namespace

int main(int argc, char** argv) {
    auto cfg_or = dbrs::LoadStorageNodeConfigFromEnv();
    if (!cfg_or.ok()) {
        std::cerr << "Configuration error: " << cfg_or.status().ToString() << "\n";
        return 1;
    }
    dbrs::StorageNodeConfig cfg = cfg_or.value();

    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string arg = argv[i];
        if (arg == "--node-id") {
            cfg.node_id = argv[i + 1];
        } else if (arg == "--listen") {
            cfg.listen_address = argv[i + 1];
        } else if (arg == "--data-dir") {
            cfg.data_dir = argv[i + 1];
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            return 1;
        }
    }

    dbrs::ChunkStore store(cfg.data_dir);
    dbrs::Status init_status = store.Initialize();
    if (!init_status.ok()) {
        std::cerr << "Storage initialization failed: " << init_status.ToString() << "\n";
        return 1;
    }

    dbrs::StorageServiceImpl service(cfg.node_id, store);

    grpc::ServerBuilder builder;
    builder.SetMaxReceiveMessageSize(dbrs::kMaxGrpcMessageBytes);
    builder.SetMaxSendMessageSize(dbrs::kMaxGrpcMessageBytes);
    builder.AddListeningPort(cfg.listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);

    std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
    if (!server) {
        std::cerr << "Failed to start storage gRPC server on " << cfg.listen_address << "\n";
        return 1;
    }

    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);

    std::cout << "Storage node '" << cfg.node_id << "' listening on " << cfg.listen_address
              << " (data_dir=" << cfg.data_dir << ")" << std::endl;

    while (!g_shutdown_requested.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    std::cout << "Shutting down storage node '" << cfg.node_id << "'..." << std::endl;
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    server->Wait();
    return 0;
}
