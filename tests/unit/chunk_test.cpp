#include "common/chunk.h"
#include "common/config.h"
#include "common/hash.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <vector>

namespace dbrs {
namespace {

class TempDir {
public:
    TempDir() {
        static std::atomic<uint64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                ("dbrs_chunk_test_" + std::to_string(++counter));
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

std::vector<uint8_t> MakeDeterministicBytes(size_t size) {
    std::vector<uint8_t> data(size);
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<uint8_t>((i * 131u + 17u) & 0xffu);
    }
    return data;
}

std::filesystem::path WriteTempFile(const std::filesystem::path& dir,
                                    const std::string& name,
                                    const std::vector<uint8_t>& bytes) {
    const auto p = dir / name;
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    if (!bytes.empty()) {
        out.write(reinterpret_cast<const char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()));
    }
    out.close();
    return p;
}

TEST(ChunkTest, EmptyFileProducesZeroChunks) {
    TempDir dir;
    const auto file = WriteTempFile(dir.path(), "empty.bin", {});

    std::vector<ChunkData> chunks;
    uint64_t total_size = 999;
    Status s = ForEachFileChunk(
        file, kDefaultChunkSize,
        [&](const ChunkData& c) {
            chunks.push_back(c);
            return Status::Ok();
        },
        &total_size);

    ASSERT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(total_size, 0u);
    EXPECT_TRUE(chunks.empty());
}

TEST(ChunkTest, FileSmallerThanFourMiB) {
    TempDir dir;
    const auto payload = MakeDeterministicBytes(1024 * 1024 + 123);
    const auto file = WriteTempFile(dir.path(), "small.bin", payload);

    std::vector<ChunkData> chunks;
    uint64_t total_size = 0;
    Status s = ForEachFileChunk(
        file, kDefaultChunkSize,
        [&](const ChunkData& c) {
            chunks.push_back(c);
            return Status::Ok();
        },
        &total_size);

    ASSERT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(total_size, payload.size());
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks[0].index, 0u);
    EXPECT_EQ(chunks[0].offset, 0u);
    EXPECT_EQ(chunks[0].bytes, payload);
    EXPECT_EQ(chunks[0].hash, Sha256Hex(payload).value());
}

TEST(ChunkTest, FileExactlyFourMiB) {
    TempDir dir;
    const auto payload = MakeDeterministicBytes(kDefaultChunkSize);
    const auto file = WriteTempFile(dir.path(), "exact4m.bin", payload);

    std::vector<ChunkData> chunks;
    uint64_t total_size = 0;
    Status s = ForEachFileChunk(
        file, kDefaultChunkSize,
        [&](const ChunkData& c) {
            chunks.push_back(c);
            return Status::Ok();
        },
        &total_size);

    ASSERT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(total_size, kDefaultChunkSize);
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks[0].bytes.size(), kDefaultChunkSize);
    EXPECT_EQ(chunks[0].index, 0u);
    EXPECT_EQ(chunks[0].offset, 0u);
}

TEST(ChunkTest, FileSlightlyLargerThanFourMiB) {
    TempDir dir;
    const size_t total = kDefaultChunkSize + 17;
    const auto payload = MakeDeterministicBytes(total);
    const auto file = WriteTempFile(dir.path(), "over4m.bin", payload);

    std::vector<ChunkData> chunks;
    uint64_t total_size = 0;
    Status s = ForEachFileChunk(
        file, kDefaultChunkSize,
        [&](const ChunkData& c) {
            chunks.push_back(c);
            return Status::Ok();
        },
        &total_size);

    ASSERT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(total_size, total);
    ASSERT_EQ(chunks.size(), 2u);
    EXPECT_EQ(chunks[0].index, 0u);
    EXPECT_EQ(chunks[0].offset, 0u);
    EXPECT_EQ(chunks[0].bytes.size(), kDefaultChunkSize);
    EXPECT_EQ(chunks[1].index, 1u);
    EXPECT_EQ(chunks[1].offset, kDefaultChunkSize);
    EXPECT_EQ(chunks[1].bytes.size(), 17u);
}

TEST(ChunkTest, MultiChunkOrderingAndReassembly) {
    TempDir dir;
    const size_t total = kDefaultChunkSize * 2 + 500 * 1024;
    const auto payload = MakeDeterministicBytes(total);
    const auto file = WriteTempFile(dir.path(), "multi.bin", payload);

    std::vector<uint8_t> reassembled;
    std::vector<uint64_t> indices;
    uint64_t total_size = 0;

    Status s = ForEachFileChunk(
        file, kDefaultChunkSize,
        [&](const ChunkData& c) {
            indices.push_back(c.index);
            EXPECT_EQ(c.offset, c.index * kDefaultChunkSize);
            EXPECT_EQ(c.hash, Sha256Hex(c.bytes).value());
            reassembled.insert(reassembled.end(), c.bytes.begin(), c.bytes.end());
            return Status::Ok();
        },
        &total_size);

    ASSERT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(total_size, total);
    EXPECT_EQ(indices, (std::vector<uint64_t>{0, 1, 2}));
    EXPECT_EQ(reassembled, payload);
}

TEST(ChunkTest, MissingFileAndInvalidChunkSizeReturnErrors) {
    TempDir dir;
    uint64_t total = 0;
    Status missing = ForEachFileChunk(
        dir.path() / "does_not_exist.bin", kDefaultChunkSize,
        [](const ChunkData&) { return Status::Ok(); }, &total);
    EXPECT_EQ(missing.code(), StatusCode::kNotFound);

    std::istringstream ss("hello");
    Status zero_size = ChunkStream(
        ss, 0, [](const ChunkData&) { return Status::Ok(); }, &total);
    EXPECT_EQ(zero_size.code(), StatusCode::kInvalidArgument);
}

TEST(ChunkTest, LogicalFileNameValidation) {
    EXPECT_TRUE(IsValidLogicalFileName("report.pdf"));
    EXPECT_TRUE(IsValidLogicalFileName("2026/q4/report.pdf"));

    EXPECT_FALSE(IsValidLogicalFileName(""));
    EXPECT_FALSE(IsValidLogicalFileName("/abs/path.txt"));
    EXPECT_FALSE(IsValidLogicalFileName("trailing/"));
    EXPECT_FALSE(IsValidLogicalFileName("../escape.txt"));
    EXPECT_FALSE(IsValidLogicalFileName("a/../b.txt"));
    EXPECT_FALSE(IsValidLogicalFileName("a/./b.txt"));
    EXPECT_FALSE(IsValidLogicalFileName("a//b.txt"));
    EXPECT_FALSE(IsValidLogicalFileName("win\\path.txt"));
    EXPECT_FALSE(IsValidLogicalFileName(std::string_view("a\0b", 3)));
}

}  // namespace
}  // namespace dbrs
