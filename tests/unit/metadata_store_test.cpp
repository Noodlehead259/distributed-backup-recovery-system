#include "coordinator/metadata_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <string>
#include <vector>

#include "common/hash.h"

namespace dbrs {
namespace {

class TempDbDir {
public:
    TempDbDir() {
        static std::atomic<uint64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                ("dbrs_meta_test_" + std::to_string(++counter));
        std::filesystem::create_directories(path_);
    }
    ~TempDbDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
};

TEST(MetadataStoreTest, PersistsManifestsAndChunkRecordsAcrossReopen) {
    TempDbDir dir;
    const std::string h1 = Sha256Hex(std::string_view("chunk-1")).value();
    const std::string h2 = Sha256Hex(std::string_view("chunk-2")).value();

    {
        MetadataStore store(dir.path());
        ASSERT_TRUE(store.Open().ok());

        FileManifest manifest;
        manifest.logical_name = "docs/report.pdf";
        manifest.original_size = 14;
        manifest.created_at_epoch_ms = 123456789;
        manifest.chunks = {
            {h2, 7, 0},   // Intentionally out of lexicographical hash order
            {h1, 7, 7},
        };

        ChunkRecord r1{h1, 7, {{"storage1", ReplicaState::kActive, 100},
                               {"storage2", ReplicaState::kActive, 100}}};
        ChunkRecord r2{h2, 7, {{"storage2", ReplicaState::kActive, 100},
                               {"storage3", ReplicaState::kActive, 100}}};

        ASSERT_TRUE(store.CommitManifestAndChunks(manifest, {r1, r2}).ok());
        store.Close();
    }

    // Reopen fresh instance on same directory.
    MetadataStore reopened(dir.path());
    ASSERT_TRUE(reopened.Open().ok());

    auto got_manifest = reopened.GetFileManifest("docs/report.pdf");
    ASSERT_TRUE(got_manifest.ok()) << got_manifest.status().ToString();
    EXPECT_EQ(got_manifest.value().original_size, 14u);
    ASSERT_EQ(got_manifest.value().chunks.size(), 2u);
    // Verify exact manifest order is preserved.
    EXPECT_EQ(got_manifest.value().chunks[0].chunk_hash, h2);
    EXPECT_EQ(got_manifest.value().chunks[0].offset, 0u);
    EXPECT_EQ(got_manifest.value().chunks[1].chunk_hash, h1);
    EXPECT_EQ(got_manifest.value().chunks[1].offset, 7u);

    auto got_r1 = reopened.GetChunkRecord(h1);
    ASSERT_TRUE(got_r1.ok());
    ASSERT_EQ(got_r1.value().replicas.size(), 2u);
    EXPECT_EQ(got_r1.value().replicas[0].node_id, "storage1");
    EXPECT_EQ(got_r1.value().replicas[1].node_id, "storage2");
}

TEST(MetadataStoreTest, SharedChunksAndManifestOverwriteDoNotCorruptUnrelatedChunks) {
    TempDbDir dir;
    MetadataStore store(dir.path());
    ASSERT_TRUE(store.Open().ok());

    const std::string shared_h = Sha256Hex(std::string_view("shared")).value();
    const std::string unique_a = Sha256Hex(std::string_view("unique-a")).value();
    const std::string unique_b = Sha256Hex(std::string_view("unique-b")).value();

    ChunkRecord shared_rec{shared_h, 6, {{"storage1", ReplicaState::kActive, 1},
                                         {"storage3", ReplicaState::kActive, 1}}};
    ChunkRecord a_rec{unique_a, 8, {{"storage1", ReplicaState::kActive, 1},
                                    {"storage2", ReplicaState::kActive, 1}}};
    ChunkRecord b_rec{unique_b, 8, {{"storage2", ReplicaState::kActive, 1},
                                    {"storage3", ReplicaState::kActive, 1}}};

    FileManifest f1{"alpha.bin", 14, 10, {{shared_h, 6, 0}, {unique_a, 8, 6}}};
    FileManifest f2{"beta.bin", 14, 20, {{shared_h, 6, 0}, {unique_b, 8, 6}}};

    ASSERT_TRUE(store.CommitManifestAndChunks(f1, {shared_rec, a_rec}).ok());
    ASSERT_TRUE(store.CommitManifestAndChunks(f2, {shared_rec, b_rec}).ok());

    // Overwrite alpha.bin with a single shared chunk; beta.bin and b_rec must remain intact.
    FileManifest f1_v2{"alpha.bin", 6, 30, {{shared_h, 6, 0}}};
    ASSERT_TRUE(store.PutFileManifest(f1_v2).ok());

    auto list_res = store.ListFileManifests();
    ASSERT_TRUE(list_res.ok());
    ASSERT_EQ(list_res.value().size(), 2u);

    auto beta = store.GetFileManifest("beta.bin");
    ASSERT_TRUE(beta.ok());
    ASSERT_EQ(beta.value().chunks.size(), 2u);
    EXPECT_EQ(beta.value().chunks[1].chunk_hash, unique_b);
    EXPECT_TRUE(store.GetChunkRecord(unique_b).ok());
    EXPECT_TRUE(store.GetChunkRecord(shared_h).ok());
}

TEST(MetadataStoreTest, DeduplicatesNodeIdsInChunkRecord) {
    TempDbDir dir;
    MetadataStore store(dir.path());
    ASSERT_TRUE(store.Open().ok());

    const std::string h = Sha256Hex(std::string_view("dup-node-test")).value();
    ASSERT_TRUE(store.UpsertChunkReplica(h, 13, "storage1", ReplicaState::kActive).ok());
    ASSERT_TRUE(store.UpsertChunkReplica(h, 13, "storage1", ReplicaState::kUnavailable).ok());
    ASSERT_TRUE(store.UpsertChunkReplica(h, 13, "storage2", ReplicaState::kActive).ok());

    auto rec = store.GetChunkRecord(h);
    ASSERT_TRUE(rec.ok());
    ASSERT_EQ(rec.value().replicas.size(), 2u);
    EXPECT_EQ(rec.value().replicas[0].node_id, "storage1");
    EXPECT_EQ(rec.value().replicas[0].state, ReplicaState::kUnavailable);
    EXPECT_EQ(rec.value().replicas[1].node_id, "storage2");
    EXPECT_EQ(rec.value().replicas[1].state, ReplicaState::kActive);
}

TEST(MetadataStoreTest, RejectsInvalidLogicalNamesAndUnknownManifest) {
    TempDbDir dir;
    MetadataStore store(dir.path());
    ASSERT_TRUE(store.Open().ok());

    FileManifest bad;
    bad.logical_name = "../bad.txt";
    EXPECT_EQ(store.PutFileManifest(bad).code(), StatusCode::kInvalidArgument);
    EXPECT_EQ(store.GetFileManifest("missing.txt").status().code(), StatusCode::kNotFound);
}

}  // namespace
}  // namespace dbrs
