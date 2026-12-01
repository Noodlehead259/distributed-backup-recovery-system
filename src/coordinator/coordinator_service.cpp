#include "coordinator/coordinator_service.h"

#include <algorithm>
#include <chrono>
#include <unordered_set>

#include "common/chunk.h"
#include "common/grpc_utils.h"
#include "common/hash.h"
#include "coordinator/placement.h"

namespace dbrs {

namespace {

int64_t NowEpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

CoordinatorServiceImpl::CoordinatorServiceImpl(CoordinatorConfig config,
                                               MetadataStore& metadata_store,
                                               NodeManager& node_manager,
                                               ChunkLockMap& lock_map,
                                               RepairTriggerFn repair_trigger)
    : config_(std::move(config)),
      metadata_store_(metadata_store),
      node_manager_(node_manager),
      lock_map_(lock_map),
      repair_trigger_(std::move(repair_trigger)) {}

void CoordinatorServiceImpl::SetRepairTrigger(RepairTriggerFn repair_trigger) {
    repair_trigger_ = std::move(repair_trigger);
}

std::vector<std::string> CoordinatorServiceImpl::VerifyHealthyReplicas(
    const ChunkRecord& record) const {
    std::vector<std::string> valid_nodes;
    for (const auto& replica : record.replicas) {
        if (replica.state != ReplicaState::kActive) {
            continue;
        }
        if (!node_manager_.IsNodeHealthy(replica.node_id)) {
            continue;
        }
        auto client = node_manager_.GetClient(replica.node_id);
        if (!client) {
            continue;
        }
        auto has_res = client->HasChunk(record.chunk_hash, config_.rpc_timeout_ms);
        if (has_res.ok() && has_res.value()) {
            valid_nodes.push_back(replica.node_id);
        } else if (!has_res.ok() && has_res.status().code() == StatusCode::kUnavailable) {
            node_manager_.RecordRpcFailure(replica.node_id, has_res.status().ToString());
        }
    }
    return valid_nodes;
}

grpc::Status CoordinatorServiceImpl::CheckChunkExists(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::CheckChunkExistsRequest* request,
    dbrs::coordinator::v1::CheckChunkExistsResponse* response) {
    if (!IsValidSha256Hex(request->chunk_hash())) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid chunk_hash");
    }

    auto lock_guard = lock_map_.Acquire(request->chunk_hash());
    auto rec_or = metadata_store_.GetChunkRecord(request->chunk_hash());
    if (!rec_or.ok()) {
        if (rec_or.status().code() == StatusCode::kNotFound) {
            response->set_exists(false);
            response->set_healthy_replicas(0);
            return grpc::Status::OK;
        }
        return ToGrpcStatus(rec_or.status());
    }

    if (request->chunk_size() > 0 && rec_or.value().chunk_size != request->chunk_size()) {
        response->set_exists(false);
        response->set_healthy_replicas(0);
        return grpc::Status::OK;
    }

    const auto valid_nodes = VerifyHealthyReplicas(rec_or.value());
    response->set_healthy_replicas(static_cast<uint32_t>(valid_nodes.size()));
    response->set_exists(valid_nodes.size() >= config_.replication_factor);
    for (const auto& node_id : valid_nodes) {
        response->add_replica_node_ids(node_id);
    }
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::BackupChunk(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::BackupChunkRequest* request,
    dbrs::coordinator::v1::BackupChunkResponse* response) {
    const std::string& chunk_hash = request->chunk_hash();
    if (!IsValidSha256Hex(chunk_hash)) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid chunk_hash");
    }

    const std::string& raw_data = request->data();
    std::vector<uint8_t> data(raw_data.begin(), raw_data.end());
    std::string computed_hash;
    Status hash_status = ComputeSha256Hex(data, computed_hash);
    if (!hash_status.ok()) {
        return ToGrpcStatus(hash_status);
    }
    if (computed_hash != chunk_hash) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                            "Chunk hash mismatch: expected " + chunk_hash + ", got " +
                                computed_hash);
    }

    auto lock_guard = lock_map_.Acquire(chunk_hash);

    std::vector<std::string> confirmed_nodes;
    std::unordered_set<std::string> attempted_or_present;

    auto existing_or = metadata_store_.GetChunkRecord(chunk_hash);
    if (existing_or.ok()) {
        confirmed_nodes = VerifyHealthyReplicas(existing_or.value());
        for (const auto& id : confirmed_nodes) {
            attempted_or_present.insert(id);
        }
        if (confirmed_nodes.size() >= config_.replication_factor) {
            response->set_deduplicated(true);
            response->set_replica_count(static_cast<uint32_t>(confirmed_nodes.size()));
            for (const auto& id : confirmed_nodes) {
                response->add_node_ids(id);
            }
            return grpc::Status::OK;
        }
    } else if (existing_or.status().code() != StatusCode::kNotFound) {
        return ToGrpcStatus(existing_or.status());
    }

    const bool had_existing_copy = !confirmed_nodes.empty();

    while (confirmed_nodes.size() < config_.replication_factor) {
        const uint32_t needed =
            config_.replication_factor - static_cast<uint32_t>(confirmed_nodes.size());
        const auto candidates = SelectReplicaNodes(
            chunk_hash, node_manager_.GetPlacementCandidates(), needed, attempted_or_present);
        if (candidates.empty()) {
            break;
        }

        for (const auto& candidate : candidates) {
            attempted_or_present.insert(candidate.node_id);
            auto client = node_manager_.GetClient(candidate.node_id);
            if (!client) {
                continue;
            }
            Status put_status = client->PutChunk(chunk_hash, data, config_.rpc_timeout_ms);
            if (put_status.ok()) {
                confirmed_nodes.push_back(candidate.node_id);
                if (confirmed_nodes.size() >= config_.replication_factor) {
                    break;
                }
            } else if (put_status.code() == StatusCode::kUnavailable) {
                node_manager_.RecordRpcFailure(candidate.node_id, put_status.ToString());
            }
        }
    }

    if (confirmed_nodes.size() < config_.replication_factor) {
        // Persist any partial verified replicas if at least one succeeded, or leave clean,
        // but return UNAVAILABLE so the caller never treats this chunk as fully replicated.
        if (!confirmed_nodes.empty()) {
            std::vector<ReplicaInfo> partial_replicas;
            const int64_t now = NowEpochMs();
            for (const auto& id : confirmed_nodes) {
                partial_replicas.push_back(ReplicaInfo{id, ReplicaState::kActive, now});
            }
            (void)metadata_store_.ReplaceChunkReplicas(chunk_hash, data.size(), partial_replicas);
        }
        return grpc::Status(
            grpc::StatusCode::UNAVAILABLE,
            "Insufficient healthy storage nodes to reach replication factor " +
                std::to_string(config_.replication_factor) + " (confirmed " +
                std::to_string(confirmed_nodes.size()) + ")");
    }

    std::vector<ReplicaInfo> replicas;
    replicas.reserve(confirmed_nodes.size());
    const int64_t now = NowEpochMs();
    for (const auto& id : confirmed_nodes) {
        replicas.push_back(ReplicaInfo{id, ReplicaState::kActive, now});
    }
    Status persist_status =
        metadata_store_.ReplaceChunkReplicas(chunk_hash, data.size(), replicas);
    if (!persist_status.ok()) {
        return ToGrpcStatus(persist_status);
    }

    response->set_deduplicated(had_existing_copy);
    response->set_replica_count(static_cast<uint32_t>(confirmed_nodes.size()));
    for (const auto& id : confirmed_nodes) {
        response->add_node_ids(id);
    }
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::CommitFileManifest(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::CommitFileManifestRequest* request,
    dbrs::coordinator::v1::CommitFileManifestResponse* response) {
    if (!IsValidLogicalFileName(request->logical_name())) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                            "Invalid logical_name: " + request->logical_name());
    }

    FileManifest manifest;
    manifest.logical_name = request->logical_name();
    manifest.original_size = request->original_size();
    manifest.created_at_epoch_ms = NowEpochMs();

    uint64_t computed_total_size = 0;
    for (const auto& input : request->chunks()) {
        if (!IsValidSha256Hex(input.chunk_hash())) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                "Invalid chunk_hash in manifest: " + input.chunk_hash());
        }
        if (input.offset() != computed_total_size) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                "Non-contiguous chunk offset in manifest");
        }

        auto rec_or = metadata_store_.GetChunkRecord(input.chunk_hash());
        if (!rec_or.ok()) {
            return ToGrpcStatus(rec_or.status());
        }
        if (rec_or.value().chunk_size != input.chunk_size()) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                "Chunk size mismatch for " + input.chunk_hash());
        }

        uint32_t active_count = 0;
        for (const auto& r : rec_or.value().replicas) {
            if (r.state == ReplicaState::kActive) {
                ++active_count;
            }
        }
        if (active_count < config_.replication_factor) {
            return grpc::Status(
                grpc::StatusCode::FAILED_PRECONDITION,
                "Cannot commit manifest: chunk " + input.chunk_hash() + " has only " +
                    std::to_string(active_count) + " active replicas (need " +
                    std::to_string(config_.replication_factor) + ")");
        }

        manifest.chunks.push_back(ManifestChunk{
            input.chunk_hash(),
            input.chunk_size(),
            input.offset(),
        });
        computed_total_size += input.chunk_size();
    }

    if (computed_total_size != manifest.original_size) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                            "Manifest original_size does not match sum of chunk sizes");
    }

    Status put_status = metadata_store_.PutFileManifest(manifest);
    if (!put_status.ok()) {
        return ToGrpcStatus(put_status);
    }

    response->set_success(true);
    response->set_logical_name(manifest.logical_name);
    response->set_chunk_count(manifest.chunks.size());
    return grpc::Status::OK;
}

void CoordinatorServiceImpl::PopulateManifestResponse(
    const FileManifest& manifest,
    dbrs::coordinator::v1::FileManifestResponse* out) const {
    out->set_logical_name(manifest.logical_name);
    out->set_original_size(manifest.original_size);
    out->set_created_at_epoch_ms(manifest.created_at_epoch_ms);

    for (const auto& mc : manifest.chunks) {
        auto* entry = out->add_chunks();
        entry->set_chunk_hash(mc.chunk_hash);
        entry->set_chunk_size(mc.chunk_size);
        entry->set_offset(mc.offset);

        auto rec_or = metadata_store_.GetChunkRecord(mc.chunk_hash);
        if (rec_or.ok()) {
            for (const auto& r : rec_or.value().replicas) {
                if (r.state == ReplicaState::kActive && node_manager_.IsNodeHealthy(r.node_id)) {
                    entry->add_active_replica_nodes(r.node_id);
                } else {
                    entry->add_unavailable_replica_nodes(r.node_id);
                }
            }
        }
    }
}

grpc::Status CoordinatorServiceImpl::GetFileManifest(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::GetFileManifestRequest* request,
    dbrs::coordinator::v1::GetFileManifestResponse* response) {
    if (!IsValidLogicalFileName(request->logical_name())) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid logical_name");
    }
    auto manifest_or = metadata_store_.GetFileManifest(request->logical_name());
    if (!manifest_or.ok()) {
        return ToGrpcStatus(manifest_or.status());
    }
    PopulateManifestResponse(manifest_or.value(), response->mutable_manifest());
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::RestoreChunk(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::RestoreChunkRequest* request,
    dbrs::coordinator::v1::RestoreChunkResponse* response) {
    const std::string& chunk_hash = request->chunk_hash();
    if (!IsValidSha256Hex(chunk_hash)) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid chunk_hash");
    }

    auto rec_or = metadata_store_.GetChunkRecord(chunk_hash);
    if (!rec_or.ok()) {
        return ToGrpcStatus(rec_or.status());
    }

    // Try healthy active replicas first, then any remaining recorded replicas, then any other
    // healthy node in case a previously unavailable replica came back before repair ran.
    std::vector<std::string> candidate_nodes;
    std::unordered_set<std::string> seen;

    for (const auto& r : rec_or.value().replicas) {
        if (r.state == ReplicaState::kActive && node_manager_.IsNodeHealthy(r.node_id) &&
            seen.insert(r.node_id).second) {
            candidate_nodes.push_back(r.node_id);
        }
    }
    for (const auto& r : rec_or.value().replicas) {
        if (seen.insert(r.node_id).second) {
            candidate_nodes.push_back(r.node_id);
        }
    }
    for (const auto& c : node_manager_.GetPlacementCandidates()) {
        if (c.healthy && seen.insert(c.node_id).second) {
            candidate_nodes.push_back(c.node_id);
        }
    }

    std::string last_err = "no replicas available";
    for (const auto& node_id : candidate_nodes) {
        auto client = node_manager_.GetClient(node_id);
        if (!client) {
            continue;
        }
        auto get_res = client->GetChunk(chunk_hash, config_.rpc_timeout_ms);
        if (get_res.ok()) {
            const auto& bytes = get_res.value();
            response->set_chunk_hash(chunk_hash);
            response->set_data(bytes.data(), bytes.size());
            response->set_source_node_id(node_id);
            return grpc::Status::OK;
        }
        last_err = node_id + ": " + get_res.status().ToString();
        if (get_res.status().code() == StatusCode::kUnavailable) {
            node_manager_.RecordRpcFailure(node_id, get_res.status().ToString());
        }
    }

    return grpc::Status(grpc::StatusCode::DATA_LOSS,
                        "No valid replica found for chunk " + chunk_hash + " (" + last_err + ")");
}

grpc::Status CoordinatorServiceImpl::ListFiles(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::ListFilesRequest* /*request*/,
    dbrs::coordinator::v1::ListFilesResponse* response) {
    auto list_or = metadata_store_.ListFileManifests();
    if (!list_or.ok()) {
        return ToGrpcStatus(list_or.status());
    }
    for (const auto& m : list_or.value()) {
        auto* summary = response->add_files();
        summary->set_logical_name(m.logical_name);
        summary->set_original_size(m.original_size);
        summary->set_chunk_count(m.chunks.size());
        summary->set_created_at_epoch_ms(m.created_at_epoch_ms);
    }
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::GetFileInfo(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::GetFileInfoRequest* request,
    dbrs::coordinator::v1::GetFileInfoResponse* response) {
    if (!IsValidLogicalFileName(request->logical_name())) {
        return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid logical_name");
    }
    auto manifest_or = metadata_store_.GetFileManifest(request->logical_name());
    if (!manifest_or.ok()) {
        return ToGrpcStatus(manifest_or.status());
    }
    PopulateManifestResponse(manifest_or.value(), response->mutable_manifest());
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::GetClusterStatus(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::GetClusterStatusRequest* /*request*/,
    dbrs::coordinator::v1::GetClusterStatusResponse* response) {
    response->set_replication_factor(config_.replication_factor);

    auto files_or = metadata_store_.ListFileManifests();
    if (!files_or.ok()) {
        return ToGrpcStatus(files_or.status());
    }
    response->set_total_files(files_or.value().size());

    auto chunks_or = metadata_store_.ListChunkRecords();
    if (!chunks_or.ok()) {
        return ToGrpcStatus(chunks_or.status());
    }
    response->set_total_unique_chunks(chunks_or.value().size());

    uint64_t under_replicated = 0;
    uint64_t unavailable = 0;
    for (const auto& rec : chunks_or.value()) {
        uint32_t healthy_active = 0;
        for (const auto& r : rec.replicas) {
            if (r.state == ReplicaState::kActive && node_manager_.IsNodeHealthy(r.node_id)) {
                ++healthy_active;
            }
        }
        if (healthy_active == 0) {
            ++unavailable;
            ++under_replicated;
        } else if (healthy_active < config_.replication_factor) {
            ++under_replicated;
        }
    }
    response->set_under_replicated_chunks(under_replicated);
    response->set_unavailable_chunks(unavailable);

    for (const auto& st : node_manager_.GetAllNodeStates()) {
        auto* n = response->add_nodes();
        n->set_node_id(st.node_id);
        n->set_address(st.address);
        n->set_healthy(st.healthy);
        n->set_consecutive_failures(st.consecutive_failures);
        n->set_last_error(st.last_error);
    }
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::TriggerRepair(
    grpc::ServerContext* /*context*/,
    const dbrs::coordinator::v1::TriggerRepairRequest* /*request*/,
    dbrs::coordinator::v1::TriggerRepairResponse* response) {
    if (!repair_trigger_) {
        return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                            "Repair manager is not configured");
    }
    auto res = repair_trigger_();
    if (!res.ok()) {
        return ToGrpcStatus(res.status());
    }
    response->set_scanned_chunks(res.value().scanned_chunks);
    response->set_repaired_chunks(res.value().repaired_chunks);
    response->set_still_under_replicated(res.value().still_under_replicated);
    response->set_unrecoverable_chunks(res.value().unrecoverable_chunks);
    return grpc::Status::OK;
}

}  // namespace dbrs
