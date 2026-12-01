#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "common/hash.h"
#include "storage/chunk_store.h"
#include "storage/storage_client.h"
#include "storage/storage_service.h"

namespace dbrs {
namespace {

class TempDir {
public:
    TempDir() {
        static std::atomic<uint64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                ("dbrs_grpc_test_" + std::to_string(++counter));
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

class StorageServerFixture : public ::testing::Test {
protected:
    void SetUp() override {
        store_ = std::make_unique<ChunkStore>(dir_.path());
        ASSERT_TRUE(store_->Initialize().ok());
        service_ = std::make_unique<StorageServiceImpl>("test-node-1", *store_);

        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
        builder.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
        int selected_port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &selected_port);
        builder.RegisterService(service_.get());
        server_ = builder.BuildAndStart();
        ASSERT_NE(server_, nullptr);
        ASSERT_GT(selected_port, 0);

        address_ = "127.0.0.1:" + std::to_string(selected_port);
        client_ = std::make_unique<StorageNodeClient>(address_);
    }

    void TearDown() override {
        if (server_) {
            server_->Shutdown();
            server_->Wait();
        }
    }

    TempDir dir_;
    std::unique_ptr<ChunkStore> store_;
    std::unique_ptr<StorageServiceImpl> service_;
    std::unique_ptr<grpc::Server> server_;
    std::string address_;
    std::unique_ptr<StorageNodeClient> client_;
};

TEST_F(StorageServerFixture, HealthPutHasGetDeleteRoundTrip) {
    auto health = client_->HealthCheck(2000);
    ASSERT_TRUE(health.ok()) << health.status().ToString();
    EXPECT_EQ(health.value().node_id, "test-node-1");
    EXPECT_TRUE(health.value().healthy);

    const std::vector<uint8_t> payload = {'d', 'b', 'r', 's', '-', 'g', 'r', 'p', 'c'};
    const std::string hash = Sha256Hex(payload).value();

    auto has_before = client_->HasChunk(hash, 2000);
    ASSERT_TRUE(has_before.ok());
    EXPECT_FALSE(has_before.value());

    ASSERT_TRUE(client_->PutChunk(hash, payload, 2000).ok());

    auto has_after = client_->HasChunk(hash, 2000);
    ASSERT_TRUE(has_after.ok());
    EXPECT_TRUE(has_after.value());

    auto got = client_->GetChunk(hash, 2000);
    ASSERT_TRUE(got.ok()) << got.status().ToString();
    EXPECT_EQ(got.value(), payload);

    ASSERT_TRUE(client_->DeleteChunk(hash, 2000).ok());
    EXPECT_EQ(client_->GetChunk(hash, 2000).status().code(), StatusCode::kNotFound);
}

TEST_F(StorageServerFixture, RejectsMismatchedHashAndDetectsCorruption) {
    const std::vector<uint8_t> payload(1024, 0x42);
    const std::string hash = Sha256Hex(payload).value();
    const std::string wrong_hash =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    EXPECT_EQ(client_->PutChunk(wrong_hash, payload, 2000).code(), StatusCode::kInvalidArgument);

    ASSERT_TRUE(client_->PutChunk(hash, payload, 2000).ok());
    {
        std::ofstream out(store_->ChunkPathForHash(hash), std::ios::binary | std::ios::trunc);
        out << "corrupt";
    }

    EXPECT_EQ(client_->GetChunk(hash, 2000).status().code(), StatusCode::kDataLoss);
    EXPECT_EQ(client_->HasChunk(hash, 2000).status().code(), StatusCode::kDataLoss);
}

TEST_F(StorageServerFixture, UnreachableServerReturnsUnavailable) {
    StorageNodeClient dead_client("127.0.0.1:1");
    auto res = dead_client.HealthCheck(300);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.status().code(), StatusCode::kUnavailable);
}

}  // namespace
}  // namespace dbrs
