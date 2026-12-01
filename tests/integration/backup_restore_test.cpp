#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <string>
#include <vector>

#include "client/client.h"
#include "common/config.h"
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
                ("dbrs_backup_restore_test_" + std::to_string(++counter));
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

std::vector<uint8_t> MakePattern(size_t size, uint8_t seed) {
    std::vector<uint8_t> data(size);
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<uint8_t>(
            (i * 73u + (i >> 8) * 19u + (i >> 16) * 7u + seed) & 0xffu);
    }
    return data;
}

std::filesystem::path WriteFile(const std::filesystem::path& path,
                                const std::vector<uint8_t>& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!bytes.empty()) {
        out.write(reinterpret_cast<const char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()));
    }
    out.close();
    return path;
}

std::vector<uint8_t> ReadFile(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    const auto sz = std::filesystem::file_size(path);
    std::vector<uint8_t> out(sz);
    if (sz > 0) {
        in.read(reinterpret_cast<char*>(out.data()), static_cast<std::streamsize>(sz));
    }
    return out;
}

struct NodeRunner {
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

class ClusterTestFixture : public ::testing::Test {
protected:
    void SetUp() override {
        nodes_.resize(3);
        for (int i = 0; i < 3; ++i) {
            nodes_[static_cast<size_t>(i)].Start(dir_.path(), "storage" + std::to_string(i + 1));
        }
        StartCoordinator();
    }

    void StartCoordinator() {
        cfg_.metadata_dir = (dir_.path() / "metadata").string();
        cfg_.replication_factor = 2;
        cfg_.health_failure_threshold = 1;
        cfg_.rpc_timeout_ms = 5000;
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

        ClientConfig ccfg;
        ccfg.coordinator_address = "127.0.0.1:" + std::to_string(port);
        ccfg.chunk_size = kDefaultChunkSize;
        ccfg.concurrency = 4;
        ccfg.rpc_timeout_ms = 10000;
        client_ = std::make_unique<BackupClient>(ccfg);
    }

    void StopCoordinator() {
        client_.reset();
        if (coord_server_) {
            coord_server_->Shutdown();
            coord_server_->Wait();
            coord_server_.reset();
        }
        coord_service_.reset();
        node_mgr_.reset();
        if (meta_) {
            meta_->Close();
            meta_.reset();
        }
    }

    void TearDown() override {
        StopCoordinator();
        for (auto& n : nodes_) {
            n.Stop();
        }
    }

    TempDir dir_;
    std::vector<NodeRunner> nodes_;
    CoordinatorConfig cfg_;
    std::unique_ptr<MetadataStore> meta_;
    std::unique_ptr<NodeManager> node_mgr_;
    ChunkLockMap lock_map_;
    std::unique_ptr<CoordinatorServiceImpl> coord_service_;
    std::unique_ptr<grpc::Server> coord_server_;
    std::unique_ptr<BackupClient> client_;
};

TEST_F(ClusterTestFixture, BackupAndRestoreSmallEmptyAndMultiChunkFiles) {
    // 1. Empty file
    const auto empty_src = WriteFile(dir_.path() / "empty.bin", {});
    auto b_empty = client_->BackupFile(empty_src, "empty.bin");
    ASSERT_TRUE(b_empty.ok()) << b_empty.status().ToString();
    EXPECT_EQ(b_empty.value().original_size, 0u);
    EXPECT_EQ(b_empty.value().total_chunks, 0u);

    const auto empty_dst = dir_.path() / "restored" / "empty.bin";
    auto r_empty = client_->RestoreFile("empty.bin", empty_dst);
    ASSERT_TRUE(r_empty.ok()) << r_empty.status().ToString();
    EXPECT_EQ(std::filesystem::file_size(empty_dst), 0u);

    // 2. Small file
    const auto small_data = MakePattern(128 * 1024, 3);
    const auto small_src = WriteFile(dir_.path() / "small.bin", small_data);
    auto b_small = client_->BackupFile(small_src, "small.bin");
    ASSERT_TRUE(b_small.ok()) << b_small.status().ToString();
    EXPECT_EQ(b_small.value().total_chunks, 1u);

    const auto small_dst = dir_.path() / "restored" / "small.bin";
    auto r_small = client_->RestoreFile("small.bin", small_dst);
    ASSERT_TRUE(r_small.ok()) << r_small.status().ToString();
    EXPECT_EQ(ReadFile(small_dst), small_data);

    // 3. Multi-chunk file (> 8 MiB -> 3 chunks)
    const auto multi_data = MakePattern(kDefaultChunkSize * 2 + 512 * 1024, 9);
    const auto multi_src = WriteFile(dir_.path() / "multi.bin", multi_data);
    auto b_multi = client_->BackupFile(multi_src, "dir/multi.bin");
    ASSERT_TRUE(b_multi.ok()) << b_multi.status().ToString();
    EXPECT_EQ(b_multi.value().total_chunks, 3u);
    EXPECT_EQ(b_multi.value().uploaded_chunks, 3u);

    const auto multi_dst = dir_.path() / "restored" / "multi.bin";
    auto r_multi = client_->RestoreFile("dir/multi.bin", multi_dst);
    ASSERT_TRUE(r_multi.ok()) << r_multi.status().ToString();
    EXPECT_EQ(ReadFile(multi_dst), multi_data);
}

TEST_F(ClusterTestFixture, DeduplicatesRepeatedAndSharedChunks) {
    const auto shared_block = MakePattern(kDefaultChunkSize, 11);
    const auto tail_a = MakePattern(1024, 21);
    const auto tail_b = MakePattern(2048, 31);

    std::vector<uint8_t> file_a = shared_block;
    file_a.insert(file_a.end(), tail_a.begin(), tail_a.end());

    std::vector<uint8_t> file_b = shared_block;
    file_b.insert(file_b.end(), tail_b.begin(), tail_b.end());

    const auto src_a = WriteFile(dir_.path() / "a.bin", file_a);
    const auto src_b = WriteFile(dir_.path() / "b.bin", file_b);

    auto ba1 = client_->BackupFile(src_a, "a.bin");
    ASSERT_TRUE(ba1.ok());
    EXPECT_EQ(ba1.value().uploaded_chunks, 2u);
    EXPECT_EQ(ba1.value().deduplicated_chunks, 0u);

    // Identical re-backup skips all uploads.
    auto ba2 = client_->BackupFile(src_a, "a.bin");
    ASSERT_TRUE(ba2.ok());
    EXPECT_EQ(ba2.value().uploaded_chunks, 0u);
    EXPECT_EQ(ba2.value().deduplicated_chunks, 2u);

    // Second file shares chunk 0 and uploads only chunk 1.
    auto bb = client_->BackupFile(src_b, "b.bin");
    ASSERT_TRUE(bb.ok());
    EXPECT_EQ(bb.value().total_chunks, 2u);
    EXPECT_EQ(bb.value().deduplicated_chunks, 1u);
    EXPECT_EQ(bb.value().uploaded_chunks, 1u);

    auto status = client_->GetClusterStatus();
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(status.value().total_files, 2u);
    EXPECT_EQ(status.value().total_unique_chunks, 3u);
}

TEST_F(ClusterTestFixture, PersistsAcrossCoordinatorRestart) {
    const auto data = MakePattern(kDefaultChunkSize + 777, 44);
    const auto src = WriteFile(dir_.path() / "persist.bin", data);
    ASSERT_TRUE(client_->BackupFile(src, "persist.bin").ok());

    StopCoordinator();
    StartCoordinator();

    auto files = client_->ListFiles();
    ASSERT_TRUE(files.ok());
    ASSERT_EQ(files.value().size(), 1u);
    EXPECT_EQ(files.value()[0].logical_name, "persist.bin");

    const auto dst = dir_.path() / "restored_after_restart.bin";
    ASSERT_TRUE(client_->RestoreFile("persist.bin", dst).ok());
    EXPECT_EQ(ReadFile(dst), data);
}

TEST_F(ClusterTestFixture, RestoresWithNodeDownAndCorruptReplicaFallback) {
    const auto data = MakePattern(kDefaultChunkSize + 4096, 55);
    const auto src = WriteFile(dir_.path() / "resilient.bin", data);
    ASSERT_TRUE(client_->BackupFile(src, "resilient.bin").ok());

    auto info = client_->GetFileInfo("resilient.bin");
    ASSERT_TRUE(info.ok());
    ASSERT_EQ(info.value().chunks.size(), 2u);

    // Stop storage1 and corrupt chunk 0 on whichever other node holds it (if not storage1),
    // ensuring at least one surviving valid copy remains on storage2/storage3.
    nodes_[0].Stop();

    // If chunk 0 was on storage1 and storage2, corrupting nothing on storage2 still tests node down.
    // Let's explicitly test corrupting one replica when all nodes are running in a dedicated check:
    const auto dst1 = dir_.path() / "restore_node_down.bin";
    auto r1 = client_->RestoreFile("resilient.bin", dst1);
    ASSERT_TRUE(r1.ok()) << r1.status().ToString();
    EXPECT_EQ(ReadFile(dst1), data);

    // Now test corrupting one replica on disk for chunk 0 while another replica survives.
    const std::string c0_hash = info.value().chunks[0].chunk_hash;
    int corrupted_one = 0;
    for (size_t i = 1; i < nodes_.size(); ++i) {
        const auto path = nodes_[i].store->ChunkPathForHash(c0_hash);
        if (std::filesystem::exists(path)) {
            std::ofstream out(path, std::ios::binary | std::ios::trunc);
            out << "tampered";
            ++corrupted_one;
            break;
        }
    }
    if (corrupted_one > 0) {
        // Bring storage1 back up or verify if another surviving replica exists.
        nodes_[0].Start(dir_.path(), "storage1");
        node_mgr_->RecordHealthProbeSuccess("storage1");
        const auto dst2 = dir_.path() / "restore_after_corruption.bin";
        auto r2 = client_->RestoreFile("resilient.bin", dst2);
        ASSERT_TRUE(r2.ok()) << r2.status().ToString();
        EXPECT_EQ(ReadFile(dst2), data);
    }

    // Corrupt ALL replicas of chunk 0 and confirm restore fails cleanly with no partial file left.
    for (auto& n : nodes_) {
        if (n.store) {
            const auto path = n.store->ChunkPathForHash(c0_hash);
            if (std::filesystem::exists(path)) {
                std::ofstream out(path, std::ios::binary | std::ios::trunc);
                out << "all-corrupt";
            }
        }
    }
    const auto bad_dst = dir_.path() / "should_not_exist.bin";
    auto r_bad = client_->RestoreFile("resilient.bin", bad_dst);
    EXPECT_FALSE(r_bad.ok());
    EXPECT_FALSE(std::filesystem::exists(bad_dst));
}

TEST_F(ClusterTestFixture, UnknownFileAndInsufficientNodesHandledCleanly) {
    const auto unknown_dst = dir_.path() / "unknown.bin";
    auto r_unknown = client_->RestoreFile("does_not_exist.bin", unknown_dst);
    EXPECT_EQ(r_unknown.status().code(), StatusCode::kNotFound);
    EXPECT_FALSE(std::filesystem::exists(unknown_dst));

    nodes_[0].Stop();
    nodes_[1].Stop();

    const auto src = WriteFile(dir_.path() / "fail_backup.bin", MakePattern(1024, 77));
    auto b_fail = client_->BackupFile(src, "fail_backup.bin");
    EXPECT_FALSE(b_fail.ok());
    EXPECT_EQ(client_->GetFileInfo("fail_backup.bin").status().code(), StatusCode::kNotFound);
}

TEST_F(ClusterTestFixture, ConcurrentBackupsAndRestoresSucceedWithoutRaces) {
    // 4 concurrent backups (including 2 uploading identical shared content concurrently)
    const auto shared = MakePattern(kDefaultChunkSize + 1000, 88);
    const auto other = MakePattern(kDefaultChunkSize + 2000, 99);

    const auto p1 = WriteFile(dir_.path() / "c1.bin", shared);
    const auto p2 = WriteFile(dir_.path() / "c2.bin", shared);
    const auto p3 = WriteFile(dir_.path() / "c3.bin", other);
    const auto p4 = WriteFile(dir_.path() / "c4.bin", other);

    auto f1 = std::async(std::launch::async, [&]() { return client_->BackupFile(p1, "c1.bin"); });
    auto f2 = std::async(std::launch::async, [&]() { return client_->BackupFile(p2, "c2.bin"); });
    auto f3 = std::async(std::launch::async, [&]() { return client_->BackupFile(p3, "c3.bin"); });
    auto f4 = std::async(std::launch::async, [&]() { return client_->BackupFile(p4, "c4.bin"); });

    ASSERT_TRUE(f1.get().ok());
    ASSERT_TRUE(f2.get().ok());
    ASSERT_TRUE(f3.get().ok());
    ASSERT_TRUE(f4.get().ok());

    // Verify no duplicate active replicas in RocksDB chunk records.
    auto chunks = meta_->ListChunkRecords();
    ASSERT_TRUE(chunks.ok());
    for (const auto& rec : chunks.value()) {
        EXPECT_EQ(rec.replicas.size(), 2u);
        EXPECT_NE(rec.replicas[0].node_id, rec.replicas[1].node_id);
    }

    // 4 concurrent restores
    const auto d1 = dir_.path() / "out1.bin";
    const auto d2 = dir_.path() / "out2.bin";
    const auto d3 = dir_.path() / "out3.bin";
    const auto d4 = dir_.path() / "out4.bin";

    auto r1 = std::async(std::launch::async, [&]() { return client_->RestoreFile("c1.bin", d1); });
    auto r2 = std::async(std::launch::async, [&]() { return client_->RestoreFile("c2.bin", d2); });
    auto r3 = std::async(std::launch::async, [&]() { return client_->RestoreFile("c3.bin", d3); });
    auto r4 = std::async(std::launch::async, [&]() { return client_->RestoreFile("c4.bin", d4); });

    ASSERT_TRUE(r1.get().ok());
    ASSERT_TRUE(r2.get().ok());
    ASSERT_TRUE(r3.get().ok());
    ASSERT_TRUE(r4.get().ok());

    EXPECT_EQ(ReadFile(d1), shared);
    EXPECT_EQ(ReadFile(d2), shared);
    EXPECT_EQ(ReadFile(d3), other);
    EXPECT_EQ(ReadFile(d4), other);
}

}  // namespace
}  // namespace dbrs
