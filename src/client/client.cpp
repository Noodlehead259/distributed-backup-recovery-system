#include "client/client.h"

#include <atomic>
#include <deque>
#include <fstream>
#include <future>
#include <system_error>
#include <utility>

#include "common/chunk.h"
#include "common/grpc_utils.h"
#include "common/hash.h"
#include "common/thread_pool.h"

namespace dbrs {

namespace {

std::atomic<uint64_t> g_restore_tmp_seq{0};

struct InFlightBackupChunk {
    std::future<StatusOr<bool>> future;
};

struct InFlightRestoreChunk {
    std::string chunk_hash;
    uint64_t chunk_size = 0;
    std::future<StatusOr<std::vector<uint8_t>>> future;
};

FileManifestView ToManifestView(const dbrs::coordinator::v1::FileManifestResponse& m) {
    FileManifestView view;
    view.logical_name = m.logical_name();
    view.original_size = m.original_size();
    view.created_at_epoch_ms = m.created_at_epoch_ms();
    view.chunks.reserve(static_cast<size_t>(m.chunks_size()));
    for (const auto& c : m.chunks()) {
        ManifestChunkView mc;
        mc.chunk_hash = c.chunk_hash();
        mc.chunk_size = c.chunk_size();
        mc.offset = c.offset();
        mc.active_replica_nodes.assign(c.active_replica_nodes().begin(),
                                       c.active_replica_nodes().end());
        mc.unavailable_replica_nodes.assign(c.unavailable_replica_nodes().begin(),
                                            c.unavailable_replica_nodes().end());
        view.chunks.push_back(std::move(mc));
    }
    return view;
}

}  // namespace

BackupClient::BackupClient(ClientConfig config)
    : config_(std::move(config)),
      stub_(dbrs::coordinator::v1::CoordinatorService::NewStub(
          CreateGrpcChannel(config_.coordinator_address))) {}

StatusOr<bool> BackupClient::UploadOrDeduplicateChunk(const std::string& chunk_hash,
                                                      std::vector<uint8_t> bytes) const {
    {
        dbrs::coordinator::v1::CheckChunkExistsRequest check_req;
        check_req.set_chunk_hash(chunk_hash);
        check_req.set_chunk_size(bytes.size());
        dbrs::coordinator::v1::CheckChunkExistsResponse check_resp;
        grpc::ClientContext check_ctx;
        ApplyDeadline(check_ctx, config_.rpc_timeout_ms);

        const grpc::Status s = stub_->CheckChunkExists(&check_ctx, check_req, &check_resp);
        if (!s.ok()) {
            return FromGrpcStatus(s);
        }
        if (check_resp.exists()) {
            return true;  // Deduplicated without transferring chunk payload.
        }
    }

    dbrs::coordinator::v1::BackupChunkRequest req;
    req.set_chunk_hash(chunk_hash);
    if (!bytes.empty()) {
        req.set_data(bytes.data(), bytes.size());
    }
    dbrs::coordinator::v1::BackupChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status s = stub_->BackupChunk(&ctx, req, &resp);
    if (!s.ok()) {
        return FromGrpcStatus(s);
    }
    return resp.deduplicated();
}

StatusOr<BackupSummary> BackupClient::BackupFile(const std::filesystem::path& source_path,
                                                 const std::string& logical_name) const {
    if (!IsValidLogicalFileName(logical_name)) {
        return Status::InvalidArgument("Invalid logical file name: " + logical_name);
    }

    const size_t concurrency = std::max<size_t>(1, config_.concurrency);
    const size_t max_in_flight = concurrency * 2;
    ThreadPool pool(concurrency, max_in_flight);

    struct ManifestRecordEntry {
        std::string hash;
        uint64_t size = 0;
        uint64_t offset = 0;
    };
    std::vector<ManifestRecordEntry> manifest_entries;
    std::deque<InFlightBackupChunk> in_flight;

    uint64_t uploaded_chunks = 0;
    uint64_t deduplicated_chunks = 0;

    auto drain_one = [&]() -> Status {
        auto item = std::move(in_flight.front());
        in_flight.pop_front();
        auto res = item.future.get();
        if (!res.ok()) {
            return res.status();
        }
        if (res.value()) {
            ++deduplicated_chunks;
        } else {
            ++uploaded_chunks;
        }
        return Status::Ok();
    };

    auto drain_remaining_no_throw = [&]() {
        while (!in_flight.empty()) {
            auto item = std::move(in_flight.front());
            in_flight.pop_front();
            (void)item.future.get();
        }
    };

    uint64_t total_size = 0;
    Status chunk_status = ForEachFileChunk(
        source_path, config_.chunk_size,
        [&](const ChunkData& chunk) -> Status {
            manifest_entries.push_back(
                ManifestRecordEntry{chunk.hash, chunk.bytes.size(), chunk.offset});

            std::vector<uint8_t> payload = chunk.bytes;
            std::string hash = chunk.hash;
            in_flight.push_back(InFlightBackupChunk{
                pool.Submit([this, hash = std::move(hash), bytes = std::move(payload)]() mutable {
                    return UploadOrDeduplicateChunk(hash, std::move(bytes));
                })});

            while (in_flight.size() >= max_in_flight) {
                Status ds = drain_one();
                if (!ds.ok()) {
                    return ds;
                }
            }
            return Status::Ok();
        },
        &total_size);

    if (!chunk_status.ok()) {
        drain_remaining_no_throw();
        return chunk_status;
    }

    while (!in_flight.empty()) {
        Status ds = drain_one();
        if (!ds.ok()) {
            drain_remaining_no_throw();
            return ds;
        }
    }

    dbrs::coordinator::v1::CommitFileManifestRequest commit_req;
    commit_req.set_logical_name(logical_name);
    commit_req.set_original_size(total_size);
    for (const auto& entry : manifest_entries) {
        auto* c = commit_req.add_chunks();
        c->set_chunk_hash(entry.hash);
        c->set_chunk_size(entry.size);
        c->set_offset(entry.offset);
    }

    dbrs::coordinator::v1::CommitFileManifestResponse commit_resp;
    grpc::ClientContext commit_ctx;
    ApplyDeadline(commit_ctx, config_.rpc_timeout_ms);
    const grpc::Status grpc_status =
        stub_->CommitFileManifest(&commit_ctx, commit_req, &commit_resp);
    if (!grpc_status.ok()) {
        return FromGrpcStatus(grpc_status);
    }

    BackupSummary summary;
    summary.logical_name = logical_name;
    summary.original_size = total_size;
    summary.total_chunks = manifest_entries.size();
    summary.uploaded_chunks = uploaded_chunks;
    summary.deduplicated_chunks = deduplicated_chunks;
    return summary;
}

StatusOr<std::vector<uint8_t>> BackupClient::FetchAndVerifyChunk(const std::string& chunk_hash,
                                                                   uint64_t expected_size) const {
    dbrs::coordinator::v1::RestoreChunkRequest req;
    req.set_chunk_hash(chunk_hash);
    dbrs::coordinator::v1::RestoreChunkResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status s = stub_->RestoreChunk(&ctx, req, &resp);
    if (!s.ok()) {
        return FromGrpcStatus(s);
    }

    const std::string& raw = resp.data();
    if (raw.size() != expected_size) {
        return Status::DataLoss("Restored chunk size mismatch for " + chunk_hash +
                                ": expected " + std::to_string(expected_size) + ", got " +
                                std::to_string(raw.size()));
    }

    std::vector<uint8_t> bytes(raw.begin(), raw.end());
    std::string actual_hash;
    Status hs = ComputeSha256Hex(bytes, actual_hash);
    if (!hs.ok()) {
        return hs;
    }
    if (actual_hash != chunk_hash) {
        return Status::DataLoss("Restored chunk SHA-256 verification failed for " + chunk_hash);
    }
    return bytes;
}

StatusOr<RestoreSummary> BackupClient::RestoreFile(
    const std::string& logical_name,
    const std::filesystem::path& destination_path) const {
    if (!IsValidLogicalFileName(logical_name)) {
        return Status::InvalidArgument("Invalid logical file name: " + logical_name);
    }

    dbrs::coordinator::v1::GetFileManifestRequest req;
    req.set_logical_name(logical_name);
    dbrs::coordinator::v1::GetFileManifestResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status manifest_rpc = stub_->GetFileManifest(&ctx, req, &resp);
    if (!manifest_rpc.ok()) {
        return FromGrpcStatus(manifest_rpc);
    }
    const auto& manifest = resp.manifest();

    std::error_code ec;
    if (destination_path.has_parent_path()) {
        std::filesystem::create_directories(destination_path.parent_path(), ec);
        if (ec) {
            return Status::Internal("Failed to create destination parent directory: " +
                                    ec.message());
        }
    }

    const uint64_t seq = g_restore_tmp_seq.fetch_add(1, std::memory_order_relaxed);
    const std::filesystem::path temp_path =
        destination_path.string() + ".partial." + std::to_string(seq);

    auto cleanup_temp = [&]() {
        std::error_code rm_ec;
        std::filesystem::remove(temp_path, rm_ec);
    };

    {
        std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open()) {
            return Status::Internal("Failed to open temporary restore file '" +
                                    temp_path.string() + "'");
        }

        const size_t concurrency = std::max<size_t>(1, config_.concurrency);
        const size_t window_size = concurrency * 2;
        ThreadPool pool(concurrency, window_size);
        std::deque<InFlightRestoreChunk> window;

        auto drain_remaining = [&]() {
            while (!window.empty()) {
                auto item = std::move(window.front());
                window.pop_front();
                (void)item.future.get();
            }
        };

        auto write_next = [&]() -> Status {
            auto item = std::move(window.front());
            window.pop_front();
            auto chunk_or = item.future.get();
            if (!chunk_or.ok()) {
                return Status(chunk_or.status().code(),
                              "Restore failed at chunk " + item.chunk_hash + ": " +
                                  chunk_or.status().message());
            }
            const auto& bytes = chunk_or.value();
            if (!bytes.empty()) {
                out.write(reinterpret_cast<const char*>(bytes.data()),
                          static_cast<std::streamsize>(bytes.size()));
                if (!out) {
                    return Status::Internal("Write error on temporary restore file");
                }
            }
            return Status::Ok();
        };

        for (int i = 0; i < manifest.chunks_size(); ++i) {
            const auto& chunk = manifest.chunks(i);
            std::string hash = chunk.chunk_hash();
            uint64_t expected_size = chunk.chunk_size();
            window.push_back(InFlightRestoreChunk{
                hash, expected_size,
                pool.Submit([this, hash, expected_size]() {
                    return FetchAndVerifyChunk(hash, expected_size);
                })});

            while (window.size() >= window_size) {
                Status ws = write_next();
                if (!ws.ok()) {
                    drain_remaining();
                    out.close();
                    cleanup_temp();
                    return ws;
                }
            }
        }

        while (!window.empty()) {
            Status ws = write_next();
            if (!ws.ok()) {
                drain_remaining();
                out.close();
                cleanup_temp();
                return ws;
            }
        }

        out.flush();
        if (!out) {
            out.close();
            cleanup_temp();
            return Status::Internal("Flush failed on temporary restore file");
        }
    }

    const uint64_t actual_size = std::filesystem::file_size(temp_path, ec);
    if (ec) {
        cleanup_temp();
        return Status::Internal("Failed to stat restored temporary file: " + ec.message());
    }
    if (actual_size != manifest.original_size()) {
        cleanup_temp();
        return Status::DataLoss("Final restored size mismatch: expected " +
                                std::to_string(manifest.original_size()) + ", got " +
                                std::to_string(actual_size));
    }

    std::filesystem::rename(temp_path, destination_path, ec);
    if (ec) {
        cleanup_temp();
        return Status::Internal("Failed to finalize restored file '" + destination_path.string() +
                                "': " + ec.message());
    }

    RestoreSummary summary;
    summary.logical_name = logical_name;
    summary.restored_size = actual_size;
    summary.total_chunks = static_cast<uint64_t>(manifest.chunks_size());
    return summary;
}

StatusOr<std::vector<FileSummaryInfo>> BackupClient::ListFiles() const {
    dbrs::coordinator::v1::ListFilesRequest req;
    dbrs::coordinator::v1::ListFilesResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status s = stub_->ListFiles(&ctx, req, &resp);
    if (!s.ok()) {
        return FromGrpcStatus(s);
    }

    std::vector<FileSummaryInfo> files;
    files.reserve(static_cast<size_t>(resp.files_size()));
    for (const auto& f : resp.files()) {
        files.push_back(FileSummaryInfo{f.logical_name(), f.original_size(), f.chunk_count(),
                                        f.created_at_epoch_ms()});
    }
    return files;
}

StatusOr<FileManifestView> BackupClient::GetFileInfo(const std::string& logical_name) const {
    if (!IsValidLogicalFileName(logical_name)) {
        return Status::InvalidArgument("Invalid logical file name: " + logical_name);
    }

    dbrs::coordinator::v1::GetFileInfoRequest req;
    req.set_logical_name(logical_name);
    dbrs::coordinator::v1::GetFileInfoResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status s = stub_->GetFileInfo(&ctx, req, &resp);
    if (!s.ok()) {
        return FromGrpcStatus(s);
    }
    return ToManifestView(resp.manifest());
}

StatusOr<ClusterStatusView> BackupClient::GetClusterStatus() const {
    dbrs::coordinator::v1::GetClusterStatusRequest req;
    dbrs::coordinator::v1::GetClusterStatusResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status s = stub_->GetClusterStatus(&ctx, req, &resp);
    if (!s.ok()) {
        return FromGrpcStatus(s);
    }

    ClusterStatusView view;
    view.replication_factor = resp.replication_factor();
    view.total_files = resp.total_files();
    view.total_unique_chunks = resp.total_unique_chunks();
    view.under_replicated_chunks = resp.under_replicated_chunks();
    view.unavailable_chunks = resp.unavailable_chunks();
    view.nodes.reserve(static_cast<size_t>(resp.nodes_size()));
    for (const auto& n : resp.nodes()) {
        view.nodes.push_back(NodeStatusView{n.node_id(), n.address(), n.healthy(),
                                            n.consecutive_failures(), n.last_error()});
    }
    return view;
}

StatusOr<RepairStats> BackupClient::TriggerRepair() const {
    dbrs::coordinator::v1::TriggerRepairRequest req;
    dbrs::coordinator::v1::TriggerRepairResponse resp;
    grpc::ClientContext ctx;
    ApplyDeadline(ctx, config_.rpc_timeout_ms);

    const grpc::Status s = stub_->TriggerRepair(&ctx, req, &resp);
    if (!s.ok()) {
        return FromGrpcStatus(s);
    }

    RepairStats stats;
    stats.scanned_chunks = resp.scanned_chunks();
    stats.repaired_chunks = resp.repaired_chunks();
    stats.still_under_replicated = resp.still_under_replicated();
    stats.unrecoverable_chunks = resp.unrecoverable_chunks();
    return stats;
}

}  // namespace dbrs
