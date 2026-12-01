#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/grpc_utils.h"
#include "common/hash.h"
#include "coordinator/chunk_lock_map.h"
#include "coordinator/coordinator_service.h"
#include "coordinator/metadata_store.h"
#include "coordinator/node_manager.h"
#include "storage/chunk_store.h"
#include "storage/storage_service.h"

namespace dbrs {
namespace {

class TempDir {
public:
    TempDir() {
        static std::atomic<uint64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                ("dbrs_coord_p6_" + std::to_string(++counter));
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

struct LocalStorageNode {
    std::string node_id;
    std::unique_ptr<ChunkStore> store;
    std::unique_ptr<StorageServiceImpl> service;
    std::unique_ptr<grpc::Server> server;
    std::string address;

    void Start(const std::filesystem::path& dir, const std::string& id) {
        node_id = id;
        store = std::make_unique<ChunkStore>(dir / id);
        ASSERT_TRUE(store->Initialize().ok());
        service = std::make_unique<StorageServiceImpl>(id, *store);

        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
        builder.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(service.get());
        server = builder.BuildAndStart();
        ASSERT_NE(server, nullptr);
        address = "127.0.0.1:" + std::to_string(port);
    }

    void Stop() {
        if (server) {
            server->Shutdown();
            server->Wait();
            server.reset();
        }
    }
};

class CoordinatorPlacementFixture : public ::testing::Test {
protected:
    void SetUp() override {
        nodes_.resize(3);
        for (int i = 0; i < 3; ++i) {
            nodes_[static_cast<size_t>(i)].Start(dir_.path(), "storage" + std::to_string(i + 1));
        }

        cfg_.metadata_dir = (dir_.path() / "metadata").string();
        cfg_.replication_factor = 2;
        cfg_.health_failure_threshold = 1;
        cfg_.rpc_timeout_ms = 2000;
        cfg_.storage_nodes = {
            {"storage1", nodes_[0].address},
            {"storage2", nodes_[1].address},
            {"storage3", nodes_[2].address},
        };

        meta_ = std::make_unique<MetadataStore>(cfg_.metadata_dir);
        ASSERT_TRUE(meta_->Open().ok());
        node_mgr_ = std::make_unique<NodeManager>(cfg_.storage_nodes, cfg_.health_failure_threshold);
        coord_service_ =
            std::make_unique<CoordinatorServiceImpl>(cfg_, *meta_, *node_mgr_, lock_map_);

        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
        builder.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(coord_service_.get());
        coord_server_ = builder.BuildAndStart();
        ASSERT_NE(coord_server_, nullptr);
        coord_stub_ = dbrs::coordinator::v1::CoordinatorService::NewStub(
            CreateGrpcChannel("127.0.0.1:" + std::to_string(port)));
    }

    void TearDown() override {
        if (coord_server_) {
            coord_server_->Shutdown();
            coord_server_->Wait();
        }
        for (auto& n : nodes_) {
            n.Stop();
        }
        if (meta_) {
            meta_->Close();
        }
    }

    TempDir dir_;
    std::vector<LocalStorageNode> nodes_;
    CoordinatorConfig cfg_;
    std::unique_ptr<MetadataStore> meta_;
    std::unique_ptr<NodeManager> node_mgr_;
    ChunkLockMap lock_map_;
    std::unique_ptr<CoordinatorServiceImpl> coord_service_;
    std::unique_ptr<grpc::Server> coord_server_;
    std::unique_ptr<dbrs::coordinator::v1::CoordinatorService::Stub> coord_stub_;
};

TEST_F(CoordinatorPlacementFixture, ReplicatesChunkToTwoDistinctNodesAndDeduplicates) {
    const std::string payload = "replicated-chunk-content";
    const std::string hash = Sha256Hex(std::string_view(payload)).value();

    dbrs::coordinator::v1::BackupChunkRequest req;
    req.set_chunk_hash(hash);
    req.set_data(payload);
    dbrs::coordinator::v1::BackupChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, 3000);

    const grpc::Status s = coord_stub_->BackupChunk(&ctx, req, &resp);
    ASSERT_TRUE(s.ok()) << s.error_message();
    EXPECT_FALSE(resp.deduplicated());
    EXPECT_EQ(resp.replica_count(), 2u);
    ASSERT_EQ(resp.node_ids_size(), 2);
    EXPECT_NE(resp.node_ids(0), resp.node_ids(1));

    // Verify RocksDB ChunkRecord matches confirmed replicas.
    auto rec_or = meta_->GetChunkRecord(hash);
    ASSERT_TRUE(rec_or.ok());
    ASSERT_EQ(rec_or.value().replicas.size(), 2u);

    // Count actual physical copies across the 3 storage nodes.
    int physical_copies = 0;
    for (const auto& n : nodes_) {
        auto has = n.store->HasChunk(hash);
        if (has.ok() && has.value()) {
            ++physical_copies;
        }
    }
    EXPECT_EQ(physical_copies, 2);

    // Second upload of same chunk deduplicates cleanly.
    dbrs::coordinator::v1::BackupChunkResponse resp2;
    grpc::ClientContext ctx2;
    ApplyDeadline(ctx2, 3000);
    ASSERT_TRUE(coord_stub_->BackupChunk(&ctx2, req, &resp2).ok());
    EXPECT_TRUE(resp2.deduplicated());
    EXPECT_EQ(resp2.replica_count(), 2u);
}

TEST_F(CoordinatorPlacementFixture, FailsOverToThirdNodeWhenOneNodeIsDown) {
    nodes_[0].Stop();

    const std::string payload = "failover-chunk-content";
    const std::string hash = Sha256Hex(std::string_view(payload)).value();

    dbrs::coordinator::v1::BackupChunkRequest req;
    req.set_chunk_hash(hash);
    req.set_data(payload);
    dbrs::coordinator::v1::BackupChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, 3000);

    const grpc::Status s = coord_stub_->BackupChunk(&ctx, req, &resp);
    ASSERT_TRUE(s.ok()) << s.error_message();
    EXPECT_EQ(resp.replica_count(), 2u);
    for (int i = 0; i < resp.node_ids_size(); ++i) {
        EXPECT_NE(resp.node_ids(i), "storage1");
    }
}

TEST_F(CoordinatorPlacementFixture, ReturnsUnavailableWhenFewerThanTwoNodesHealthy) {
    nodes_[0].Stop();
    nodes_[1].Stop();

    const std::string payload = "insufficient-nodes-chunk";
    const std::string hash = Sha256Hex(std::string_view(payload)).value();

    dbrs::coordinator::v1::BackupChunkRequest req;
    req.set_chunk_hash(hash);
    req.set_data(payload);
    dbrs::coordinator::v1::BackupChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, 3000);

    const grpc::Status s = coord_stub_->BackupChunk(&ctx, req, &resp);
    EXPECT_EQ(s.error_code(), grpc::StatusCode::UNAVAILABLE);
}

}  // namespace
}  // namespace dbrs
