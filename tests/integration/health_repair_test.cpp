#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "client/client.h"
#include "common/config.h"
#include "common/hash.h"
#include "coordinator/chunk_lock_map.h"
#include "coordinator/coordinator_service.h"
#include "coordinator/health_monitor.h"
#include "coordinator/metadata_store.h"
#include "coordinator/node_manager.h"
#include "coordinator/repair_manager.h"
#include "storage/chunk_store.h"
#include "storage/storage_service.h"

namespace dbrs {
namespace {

class TempDir {
public:
    TempDir() {
        static std::atomic<uint64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                ("dbrs_repair_test_" + std::to_string(++counter));
        std::filesystem::create_directories(path_);
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
};

struct StorageRunner {
    std::string node_id;
    std::unique_ptr<ChunkStore> store;
    std::unique_ptr<StorageServiceImpl> service;
    std::unique_ptr<grpc::Server> server;
    std::string address;

    void Start(const std::filesystem::path& dir, const std::string& id, int fixed_port = 0) {
        node_id = id;
        store = std::make_unique<ChunkStore>(dir / id);
        ASSERT_TRUE(store->Initialize().ok());
        service = std::make_unique<StorageServiceImpl>(id, *store);

        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
        builder.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
        int selected_port = 0;
        builder.AddListeningPort("127.0.0.1:" + std::to_string(fixed_port),
                                 grpc::InsecureServerCredentials(), &selected_port);
        builder.RegisterService(service.get());
        server = builder.BuildAndStart();
        ASSERT_NE(server, nullptr);
        port = selected_port;
        address = "127.0.0.1:" + std::to_string(selected_port);
    }

    void Stop() {
        if (server) {
            server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(100));
            server->Wait();
            server.reset();
        }
    }

    int port = 0;
};

std::filesystem::path WriteBytes(const std::filesystem::path& p, const std::vector<uint8_t>& b) {
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    if (!b.empty()) {
        out.write(reinterpret_cast<const char*>(b.data()), static_cast<std::streamsize>(b.size()));
    }
    out.close();
    return p;
}

TEST(HealthRepairIntegrationTest, DetectsNodeFailureRestoresAndRepairsToReplicationFactorTwo) {
    TempDir dir;
    std::vector<StorageRunner> nodes(3);
    for (int i = 0; i < 3; ++i) {
        nodes[static_cast<size_t>(i)].Start(dir.path(), "storage" + std::to_string(i + 1));
    }

    CoordinatorConfig cfg;
    cfg.metadata_dir = (dir.path() / "metadata").string();
    cfg.replication_factor = 2;
    cfg.health_check_interval_ms = 100;
    cfg.health_failure_threshold = 2;
    cfg.repair_interval_ms = 60000;  // Drive explicit TriggerRepair in this test
    cfg.rpc_timeout_ms = 1500;
    cfg.storage_nodes = {
        {"storage1", nodes[0].address},
        {"storage2", nodes[1].address},
        {"storage3", nodes[2].address},
    };

    MetadataStore meta(cfg.metadata_dir);
    ASSERT_TRUE(meta.Open().ok());
    NodeManager node_mgr(cfg.storage_nodes, cfg.health_failure_threshold);
    ChunkLockMap lock_map;
    HealthMonitor health_mon(node_mgr, cfg.health_check_interval_ms, cfg.rpc_timeout_ms);
    RepairManager repair_mgr(cfg, meta, node_mgr, lock_map);

    CoordinatorServiceImpl coord_service(
        cfg, meta, node_mgr, lock_map, [&repair_mgr]() { return repair_mgr.RunRepairScan(); });

    grpc::ServerBuilder builder;
    builder.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
    builder.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
    int coord_port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &coord_port);
    builder.RegisterService(&coord_service);
    auto coord_server = builder.BuildAndStart();
    ASSERT_NE(coord_server, nullptr);

    health_mon.Start();

    ClientConfig ccfg;
    ccfg.coordinator_address = "127.0.0.1:" + std::to_string(coord_port);
    BackupClient client(ccfg);

    // Back up 2 distinct chunks so at least one replica lands on storage1 or we explicitly
    // stop whichever node holds chunk 0!
    std::vector<uint8_t> payload(64 * 1024);
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<uint8_t>((i * 29u + 5u) & 0xffu);
    }
    const auto src = WriteBytes(dir.path() / "payload.bin", payload);
    ASSERT_TRUE(client.BackupFile(src, "payload.bin").ok());

    auto info = client.GetFileInfo("payload.bin");
    ASSERT_TRUE(info.ok());
    ASSERT_EQ(info.value().chunks.size(), 1u);
    const auto& initial_nodes = info.value().chunks[0].active_replica_nodes;
    ASSERT_EQ(initial_nodes.size(), 2u);

    // Stop the first node holding a replica of this chunk.
    const std::string stopped_id = initial_nodes[0];
    size_t stopped_idx = 0;
    for (size_t i = 0; i < nodes.size(); ++i) {
        if (nodes[i].node_id == stopped_id) {
            stopped_idx = i;
            break;
        }
    }
    const int saved_port = nodes[stopped_idx].port;
    nodes[stopped_idx].Stop();

    // Wait for HealthMonitor to mark the stopped node unhealthy after consecutive failures.
    bool marked_unhealthy = false;
    for (int attempt = 0; attempt < 30; ++attempt) {
        auto st = client.GetClusterStatus();
        ASSERT_TRUE(st.ok());
        for (const auto& n : st.value().nodes) {
            if (n.node_id == stopped_id && !n.healthy) {
                marked_unhealthy = true;
                break;
            }
        }
        if (marked_unhealthy) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(marked_unhealthy);

    // Restore succeeds while that node is down using surviving replica.
    const auto dst = dir.path() / "restored.bin";
    ASSERT_TRUE(client.RestoreFile("payload.bin", dst).ok());

    // Repair moves missing replica onto the 3rd healthy node, restoring replication factor 2!
    auto rep = client.TriggerRepair();
    ASSERT_TRUE(rep.ok()) << rep.status().ToString();
    EXPECT_EQ(rep.value().repaired_chunks, 1u);
    EXPECT_EQ(rep.value().still_under_replicated, 0u);
    EXPECT_EQ(rep.value().unrecoverable_chunks, 0u);

    auto info_after_repair = client.GetFileInfo("payload.bin");
    ASSERT_TRUE(info_after_repair.ok());
    const auto& repaired_nodes = info_after_repair.value().chunks[0].active_replica_nodes;
    ASSERT_EQ(repaired_nodes.size(), 2u);
    for (const auto& id : repaired_nodes) {
        EXPECT_NE(id, stopped_id);
    }

    // Restart the stopped node on the same port and wait for health recovery.
    nodes[stopped_idx].Start(dir.path(), stopped_id, saved_port);
    bool recovered = false;
    for (int attempt = 0; attempt < 30; ++attempt) {
        auto st = client.GetClusterStatus();
        ASSERT_TRUE(st.ok());
        for (const auto& n : st.value().nodes) {
            if (n.node_id == stopped_id && n.healthy) {
                recovered = true;
                break;
            }
        }
        if (recovered) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(recovered);

    // Running repair again converges cleanly to exactly 2 replicas (does not create 3 copies).
    auto rep2 = client.TriggerRepair();
    ASSERT_TRUE(rep2.ok());
    EXPECT_EQ(rep2.value().repaired_chunks, 0u);

    auto info_final = client.GetFileInfo("payload.bin");
    ASSERT_TRUE(info_final.ok());
    EXPECT_EQ(info_final.value().chunks[0].active_replica_nodes.size(), 2u);

    health_mon.Stop();
    coord_server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(100));
    coord_server->Wait();
    for (auto& n : nodes) {
        n.Stop();
    }
    meta.Close();
}

}  // namespace
}  // namespace dbrs
