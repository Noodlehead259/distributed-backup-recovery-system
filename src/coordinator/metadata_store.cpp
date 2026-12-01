#include "coordinator/metadata_store.h"

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/write_batch.h>

#include <algorithm>
#include <chrono>
#include <system_error>
#include <unordered_map>

#include "common/chunk.h"
#include "common/hash.h"
#include "metadata.pb.h"

namespace dbrs {

namespace {

constexpr uint32_t kMetadataSchemaVersion = 1;
constexpr std::string_view kFilePrefix = "file:";
constexpr std::string_view kChunkPrefix = "chunk:";

dbrs::metadata::v1::ReplicaStateProto ToProtoState(ReplicaState state) {
    switch (state) {
        case ReplicaState::kActive:
            return dbrs::metadata::v1::REPLICA_STATE_ACTIVE;
        case ReplicaState::kUnavailable:
            return dbrs::metadata::v1::REPLICA_STATE_UNAVAILABLE;
        case ReplicaState::kRepairing:
            return dbrs::metadata::v1::REPLICA_STATE_REPAIRING;
    }
    return dbrs::metadata::v1::REPLICA_STATE_UNSPECIFIED;
}

ReplicaState FromProtoState(dbrs::metadata::v1::ReplicaStateProto state) {
    switch (state) {
        case dbrs::metadata::v1::REPLICA_STATE_ACTIVE:
            return ReplicaState::kActive;
        case dbrs::metadata::v1::REPLICA_STATE_UNAVAILABLE:
            return ReplicaState::kUnavailable;
        case dbrs::metadata::v1::REPLICA_STATE_REPAIRING:
            return ReplicaState::kRepairing;
        default:
            return ReplicaState::kUnavailable;
    }
}

Status FromRocksDbStatus(const rocksdb::Status& s, const std::string& context) {
    if (s.ok()) {
        return Status::Ok();
    }
    if (s.IsNotFound()) {
        return Status::NotFound(context + ": " + s.ToString());
    }
    if (s.IsInvalidArgument()) {
        return Status::InvalidArgument(context + ": " + s.ToString());
    }
    if (s.IsCorruption()) {
        return Status::DataLoss(context + ": " + s.ToString());
    }
    return Status::Internal(context + ": " + s.ToString());
}

std::vector<ReplicaInfo> DeduplicateReplicas(const std::vector<ReplicaInfo>& replicas,
                                             int64_t default_ts) {
    std::vector<ReplicaInfo> deduped;
    std::unordered_map<std::string, size_t> index_by_node;
    for (const auto& r : replicas) {
        if (r.node_id.empty()) {
            continue;
        }
        ReplicaInfo normalized = r;
        if (normalized.updated_at_epoch_ms == 0) {
            normalized.updated_at_epoch_ms = default_ts;
        }
        auto it = index_by_node.find(normalized.node_id);
        if (it == index_by_node.end()) {
            index_by_node[normalized.node_id] = deduped.size();
            deduped.push_back(std::move(normalized));
        } else {
            deduped[it->second] = std::move(normalized);
        }
    }
    return deduped;
}

}  // namespace

MetadataStore::MetadataStore(std::filesystem::path db_path) : db_path_(std::move(db_path)) {}

MetadataStore::~MetadataStore() {
    Close();
}

int64_t MetadataStore::NowEpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string MetadataStore::FileKey(std::string_view logical_name) {
    return std::string(kFilePrefix) + std::string(logical_name);
}

std::string MetadataStore::ChunkKey(std::string_view chunk_hash) {
    return std::string(kChunkPrefix) + std::string(chunk_hash);
}

Status MetadataStore::Open() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (db_) {
        return Status::Ok();
    }

    std::error_code ec;
    std::filesystem::create_directories(db_path_, ec);
    if (ec) {
        return Status::Internal("Failed to create metadata directory '" + db_path_.string() +
                                "': " + ec.message());
    }

    rocksdb::Options options;
    options.create_if_missing = true;
    rocksdb::DB* raw_db = nullptr;
    rocksdb::Status rs = rocksdb::DB::Open(options, db_path_.string(), &raw_db);
    if (!rs.ok()) {
        return FromRocksDbStatus(rs, "Failed to open RocksDB");
    }
    db_.reset(raw_db);
    return Status::Ok();
}

void MetadataStore::Close() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (db_) {
        db_->Flush(rocksdb::FlushOptions());
        db_.reset();
    }
}

bool MetadataStore::is_open() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return db_ != nullptr;
}

Status MetadataStore::SerializeManifest(const FileManifest& manifest, std::string& out_bytes) {
    if (!IsValidLogicalFileName(manifest.logical_name)) {
        return Status::InvalidArgument("Invalid logical file name: " + manifest.logical_name);
    }
    dbrs::metadata::v1::FileManifestProto proto;
    proto.set_schema_version(kMetadataSchemaVersion);
    proto.set_logical_name(manifest.logical_name);
    proto.set_original_size(manifest.original_size);
    proto.set_created_at_epoch_ms(
        manifest.created_at_epoch_ms != 0 ? manifest.created_at_epoch_ms : NowEpochMs());

    for (const auto& chunk : manifest.chunks) {
        if (!IsValidSha256Hex(chunk.chunk_hash)) {
            return Status::InvalidArgument("Invalid chunk hash in manifest: " + chunk.chunk_hash);
        }
        auto* c = proto.add_chunks();
        c->set_chunk_hash(chunk.chunk_hash);
        c->set_chunk_size(chunk.chunk_size);
        c->set_offset(chunk.offset);
    }

    if (!proto.SerializeToString(&out_bytes)) {
        return Status::Internal("Failed to serialize FileManifestProto");
    }
    return Status::Ok();
}

Status MetadataStore::DeserializeManifest(const std::string& bytes, FileManifest& out_manifest) {
    dbrs::metadata::v1::FileManifestProto proto;
    if (!proto.ParseFromString(bytes)) {
        return Status::DataLoss("Corrupt FileManifestProto bytes in RocksDB");
    }
    if (proto.schema_version() != kMetadataSchemaVersion) {
        return Status::DataLoss("Unsupported FileManifest schema_version: " +
                                std::to_string(proto.schema_version()));
    }

    out_manifest.logical_name = proto.logical_name();
    out_manifest.original_size = proto.original_size();
    out_manifest.created_at_epoch_ms = proto.created_at_epoch_ms();
    out_manifest.chunks.clear();
    out_manifest.chunks.reserve(static_cast<size_t>(proto.chunks_size()));
    for (const auto& c : proto.chunks()) {
        ManifestChunk mc;
        mc.chunk_hash = c.chunk_hash();
        mc.chunk_size = c.chunk_size();
        mc.offset = c.offset();
        out_manifest.chunks.push_back(std::move(mc));
    }
    return Status::Ok();
}

Status MetadataStore::SerializeChunkRecord(const ChunkRecord& record, std::string& out_bytes) {
    if (!IsValidSha256Hex(record.chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash in ChunkRecord: " + record.chunk_hash);
    }

    dbrs::metadata::v1::ChunkRecordProto proto;
    proto.set_schema_version(kMetadataSchemaVersion);
    proto.set_chunk_hash(record.chunk_hash);
    proto.set_chunk_size(record.chunk_size);

    const auto deduped = DeduplicateReplicas(record.replicas, NowEpochMs());
    for (const auto& r : deduped) {
        auto* entry = proto.add_replicas();
        entry->set_node_id(r.node_id);
        entry->set_state(ToProtoState(r.state));
        entry->set_updated_at_epoch_ms(r.updated_at_epoch_ms);
    }

    if (!proto.SerializeToString(&out_bytes)) {
        return Status::Internal("Failed to serialize ChunkRecordProto");
    }
    return Status::Ok();
}

Status MetadataStore::DeserializeChunkRecord(const std::string& bytes, ChunkRecord& out_record) {
    dbrs::metadata::v1::ChunkRecordProto proto;
    if (!proto.ParseFromString(bytes)) {
        return Status::DataLoss("Corrupt ChunkRecordProto bytes in RocksDB");
    }
    if (proto.schema_version() != kMetadataSchemaVersion) {
        return Status::DataLoss("Unsupported ChunkRecord schema_version: " +
                                std::to_string(proto.schema_version()));
    }

    out_record.chunk_hash = proto.chunk_hash();
    out_record.chunk_size = proto.chunk_size();
    out_record.replicas.clear();
    out_record.replicas.reserve(static_cast<size_t>(proto.replicas_size()));
    for (const auto& r : proto.replicas()) {
        ReplicaInfo info;
        info.node_id = r.node_id();
        info.state = FromProtoState(r.state());
        info.updated_at_epoch_ms = r.updated_at_epoch_ms();
        out_record.replicas.push_back(std::move(info));
    }
    return Status::Ok();
}

Status MetadataStore::PutFileManifest(const FileManifest& manifest) {
    std::string serialized;
    Status s = SerializeManifest(manifest, serialized);
    if (!s.ok()) {
        return s;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    rocksdb::WriteBatch batch;
    batch.Put(FileKey(manifest.logical_name), serialized);
    rocksdb::WriteOptions wo;
    wo.sync = true;
    return FromRocksDbStatus(db_->Write(wo, &batch), "PutFileManifest");
}

StatusOr<FileManifest> MetadataStore::GetFileManifest(std::string_view logical_name) const {
    if (!IsValidLogicalFileName(logical_name)) {
        return Status::InvalidArgument("Invalid logical file name");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    std::string raw;
    rocksdb::Status rs = db_->Get(rocksdb::ReadOptions(), FileKey(logical_name), &raw);
    if (!rs.ok()) {
        return FromRocksDbStatus(rs, "GetFileManifest(" + std::string(logical_name) + ")");
    }

    FileManifest manifest;
    Status ds = DeserializeManifest(raw, manifest);
    if (!ds.ok()) {
        return ds;
    }
    return manifest;
}

StatusOr<std::vector<FileManifest>> MetadataStore::ListFileManifests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    std::vector<FileManifest> manifests;
    std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions()));
    for (it->Seek(std::string(kFilePrefix));
         it->Valid() && it->key().starts_with(std::string(kFilePrefix));
         it->Next()) {
        FileManifest manifest;
        Status ds = DeserializeManifest(it->value().ToString(), manifest);
        if (!ds.ok()) {
            return ds;
        }
        manifests.push_back(std::move(manifest));
    }
    if (!it->status().ok()) {
        return FromRocksDbStatus(it->status(), "ListFileManifests");
    }
    return manifests;
}

Status MetadataStore::DeleteFileManifest(std::string_view logical_name) {
    if (!IsValidLogicalFileName(logical_name)) {
        return Status::InvalidArgument("Invalid logical file name");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }
    rocksdb::WriteOptions wo;
    wo.sync = true;
    return FromRocksDbStatus(db_->Delete(wo, FileKey(logical_name)), "DeleteFileManifest");
}

Status MetadataStore::PutChunkRecord(const ChunkRecord& record) {
    std::string serialized;
    Status s = SerializeChunkRecord(record, serialized);
    if (!s.ok()) {
        return s;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    rocksdb::WriteBatch batch;
    batch.Put(ChunkKey(record.chunk_hash), serialized);
    rocksdb::WriteOptions wo;
    wo.sync = true;
    return FromRocksDbStatus(db_->Write(wo, &batch), "PutChunkRecord");
}

StatusOr<ChunkRecord> MetadataStore::GetChunkRecord(std::string_view chunk_hash) const {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    std::string raw;
    rocksdb::Status rs = db_->Get(rocksdb::ReadOptions(), ChunkKey(chunk_hash), &raw);
    if (!rs.ok()) {
        return FromRocksDbStatus(rs, "GetChunkRecord(" + std::string(chunk_hash) + ")");
    }

    ChunkRecord record;
    Status ds = DeserializeChunkRecord(raw, record);
    if (!ds.ok()) {
        return ds;
    }
    return record;
}

StatusOr<std::vector<ChunkRecord>> MetadataStore::ListChunkRecords() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    std::vector<ChunkRecord> records;
    std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions()));
    for (it->Seek(std::string(kChunkPrefix));
         it->Valid() && it->key().starts_with(std::string(kChunkPrefix));
         it->Next()) {
        ChunkRecord record;
        Status ds = DeserializeChunkRecord(it->value().ToString(), record);
        if (!ds.ok()) {
            return ds;
        }
        records.push_back(std::move(record));
    }
    if (!it->status().ok()) {
        return FromRocksDbStatus(it->status(), "ListChunkRecords");
    }
    return records;
}

Status MetadataStore::CommitManifestAndChunks(const FileManifest& manifest,
                                              const std::vector<ChunkRecord>& chunk_records) {
    rocksdb::WriteBatch batch;

    std::string manifest_bytes;
    Status s = SerializeManifest(manifest, manifest_bytes);
    if (!s.ok()) {
        return s;
    }
    batch.Put(FileKey(manifest.logical_name), manifest_bytes);

    for (const auto& rec : chunk_records) {
        std::string rec_bytes;
        s = SerializeChunkRecord(rec, rec_bytes);
        if (!s.ok()) {
            return s;
        }
        batch.Put(ChunkKey(rec.chunk_hash), rec_bytes);
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }
    rocksdb::WriteOptions wo;
    wo.sync = true;
    return FromRocksDbStatus(db_->Write(wo, &batch), "CommitManifestAndChunks");
}

Status MetadataStore::UpsertChunkReplica(std::string_view chunk_hash,
                                         uint64_t chunk_size,
                                         const std::string& node_id,
                                         ReplicaState state) {
    if (!IsValidSha256Hex(chunk_hash)) {
        return Status::InvalidArgument("Invalid chunk hash");
    }
    if (node_id.empty()) {
        return Status::InvalidArgument("node_id cannot be empty");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_) {
        return Status::FailedPrecondition("MetadataStore is not open");
    }

    ChunkRecord record;
    record.chunk_hash = std::string(chunk_hash);
    record.chunk_size = chunk_size;

    std::string existing_raw;
    rocksdb::Status rs = db_->Get(rocksdb::ReadOptions(), ChunkKey(chunk_hash), &existing_raw);
    if (rs.ok()) {
        Status ds = DeserializeChunkRecord(existing_raw, record);
        if (!ds.ok()) {
            return ds;
        }
        if (chunk_size > 0) {
            record.chunk_size = chunk_size;
        }
    } else if (!rs.IsNotFound()) {
        return FromRocksDbStatus(rs, "UpsertChunkReplica read");
    }

    const int64_t now = NowEpochMs();
    bool updated = false;
    for (auto& r : record.replicas) {
        if (r.node_id == node_id) {
            r.state = state;
            r.updated_at_epoch_ms = now;
            updated = true;
            break;
        }
    }
    if (!updated) {
        record.replicas.push_back(ReplicaInfo{node_id, state, now});
    }

    std::string serialized;
    Status s = SerializeChunkRecord(record, serialized);
    if (!s.ok()) {
        return s;
    }

    rocksdb::WriteOptions wo;
    wo.sync = true;
    return FromRocksDbStatus(db_->Put(wo, ChunkKey(chunk_hash), serialized),
                             "UpsertChunkReplica write");
}

Status MetadataStore::ReplaceChunkReplicas(std::string_view chunk_hash,
                                           uint64_t chunk_size,
                                           const std::vector<ReplicaInfo>& replicas) {
    ChunkRecord record;
    record.chunk_hash = std::string(chunk_hash);
    record.chunk_size = chunk_size;
    record.replicas = replicas;
    return PutChunkRecord(record);
}

}  // namespace dbrs
