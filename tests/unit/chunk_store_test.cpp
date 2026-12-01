#include "storage/chunk_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "common/hash.h"

namespace dbrs {
namespace {

class TempStoreDir {
public:
    TempStoreDir() {
        static std::atomic<uint64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                ("dbrs_store_test_" + std::to_string(++counter));
        std::filesystem::create_directories(path_);
    }
    ~TempStoreDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
};

TEST(ChunkStoreTest, PutGetHasDeleteLifecycle) {
    TempStoreDir dir;
    ChunkStore store(dir.path());
    ASSERT_TRUE(store.Initialize().ok());

    const std::string payload = "hello distributed backup chunk";
    const std::string hash = Sha256Hex(std::string_view(payload)).value();

    auto has_before = store.HasChunk(hash);
    ASSERT_TRUE(has_before.ok());
    EXPECT_FALSE(has_before.value());

    ASSERT_TRUE(store.PutChunk(hash, payload).ok());

    auto has_after = store.HasChunk(hash);
    ASSERT_TRUE(has_after.ok());
    EXPECT_TRUE(has_after.value());

    auto got = store.GetChunk(hash);
    ASSERT_TRUE(got.ok()) << got.status().ToString();
    EXPECT_EQ(std::string(got.value().begin(), got.value().end()), payload);

    // Idempotent put succeeds and does not duplicate files.
    ASSERT_TRUE(store.PutChunk(hash, payload).ok());

    const auto prefix_dir = dir.path() / "chunks" / hash.substr(0, 2);
    size_t file_count = 0;
    for (const auto& entry : std::filesystem::directory_iterator(prefix_dir)) {
        (void)entry;
        ++file_count;
    }
    EXPECT_EQ(file_count, 1u);

    // Delete and idempotent delete.
    ASSERT_TRUE(store.DeleteChunk(hash).ok());
    ASSERT_TRUE(store.DeleteChunk(hash).ok());
    auto has_deleted = store.HasChunk(hash);
    ASSERT_TRUE(has_deleted.ok());
    EXPECT_FALSE(has_deleted.value());
    EXPECT_EQ(store.GetChunk(hash).status().code(), StatusCode::kNotFound);
}

TEST(ChunkStoreTest, RejectsInvalidHashesAndMismatchedData) {
    TempStoreDir dir;
    ChunkStore store(dir.path());
    ASSERT_TRUE(store.Initialize().ok());

    EXPECT_EQ(store.PutChunk("../bad", "abc").code(), StatusCode::kInvalidArgument);
    EXPECT_EQ(store.GetChunk("not-a-sha256").status().code(), StatusCode::kInvalidArgument);
    EXPECT_EQ(store.HasChunk("ABC").status().code(), StatusCode::kInvalidArgument);
    EXPECT_EQ(store.DeleteChunk("").code(), StatusCode::kInvalidArgument);

    const std::string wrong_hash =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    EXPECT_EQ(store.PutChunk(wrong_hash, "non-empty").code(), StatusCode::kInvalidArgument);
}

TEST(ChunkStoreTest, DetectsCorruptionOnGetAndHasAndHealsOnPut) {
    TempStoreDir dir;
    ChunkStore store(dir.path());
    ASSERT_TRUE(store.Initialize().ok());

    const std::string payload = "original valid chunk payload";
    const std::string hash = Sha256Hex(std::string_view(payload)).value();
    ASSERT_TRUE(store.PutChunk(hash, payload).ok());

    // Corrupt stored chunk bytes directly on disk.
    const auto chunk_path = store.ChunkPathForHash(hash);
    ASSERT_FALSE(chunk_path.empty());
    {
        std::ofstream out(chunk_path, std::ios::binary | std::ios::trunc);
        out << "corrupted bytes!";
    }

    EXPECT_EQ(store.GetChunk(hash).status().code(), StatusCode::kDataLoss);
    EXPECT_EQ(store.HasChunk(hash).status().code(), StatusCode::kDataLoss);

    // Putting valid bytes again heals the corrupted copy.
    ASSERT_TRUE(store.PutChunk(hash, payload).ok());
    auto got = store.GetChunk(hash);
    ASSERT_TRUE(got.ok());
    EXPECT_EQ(std::string(got.value().begin(), got.value().end()), payload);
}

TEST(ChunkStoreTest, ConcurrentWritesToSameHashAreSafe) {
    TempStoreDir dir;
    ChunkStore store(dir.path());
    ASSERT_TRUE(store.Initialize().ok());

    const std::vector<uint8_t> payload(64 * 1024, 0x5a);
    const std::string hash = Sha256Hex(payload).value();

    std::vector<std::thread> writers;
    std::atomic<int> successes{0};
    for (int i = 0; i < 8; ++i) {
        writers.emplace_back([&]() {
            for (int iter = 0; iter < 5; ++iter) {
                Status s = store.PutChunk(hash, payload);
                if (s.ok()) {
                    successes.fetch_add(1);
                }
            }
        });
    }
    for (auto& t : writers) {
        t.join();
    }

    EXPECT_EQ(successes.load(), 40);
    auto got = store.GetChunk(hash);
    ASSERT_TRUE(got.ok());
    EXPECT_EQ(got.value(), payload);
}

}  // namespace
}  // namespace dbrs
