#include "coordinator/placement.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <openssl/evp.h>

namespace dbrs {

namespace {

uint64_t RendezvousScore(std::string_view chunk_hash, std::string_view node_id) {
    // Use SHA-256(chunk_hash || "|" || node_id) truncated to big-endian uint64 for
    // uniform, platform-independent deterministic ranking.
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    if (ctx == nullptr) {
        return 0;
    }

    uint64_t score = 0;
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int digest_len = 0;

    if (EVP_DigestInit_ex(ctx, EVP_sha256(), nullptr) == 1 &&
        EVP_DigestUpdate(ctx, chunk_hash.data(), chunk_hash.size()) == 1 &&
        EVP_DigestUpdate(ctx, "|", 1) == 1 &&
        EVP_DigestUpdate(ctx, node_id.data(), node_id.size()) == 1 &&
        EVP_DigestFinal_ex(ctx, digest.data(), &digest_len) == 1 &&
        digest_len >= 8) {
        for (int i = 0; i < 8; ++i) {
            score = (score << 8) | static_cast<uint64_t>(digest[static_cast<size_t>(i)]);
        }
    }
    EVP_MD_CTX_free(ctx);
    return score;
}

}  // namespace

std::vector<PlacementCandidate> SelectReplicaNodes(
    std::string_view chunk_hash,
    const std::vector<PlacementCandidate>& candidates,
    uint32_t desired_count,
    const std::unordered_set<std::string>& exclude_node_ids) {
    if (desired_count == 0) {
        return {};
    }

    struct ScoredCandidate {
        uint64_t score;
        PlacementCandidate candidate;
    };

    std::vector<ScoredCandidate> eligible;
    std::unordered_set<std::string> seen_ids;
    eligible.reserve(candidates.size());

    for (const auto& c : candidates) {
        if (!c.healthy || c.node_id.empty()) {
            continue;
        }
        if (exclude_node_ids.count(c.node_id) > 0) {
            continue;
        }
        if (!seen_ids.insert(c.node_id).second) {
            continue;
        }
        eligible.push_back(ScoredCandidate{RendezvousScore(chunk_hash, c.node_id), c});
    }

    std::sort(eligible.begin(), eligible.end(),
              [](const ScoredCandidate& a, const ScoredCandidate& b) {
                  if (a.score != b.score) {
                      return a.score > b.score;
                  }
                  return a.candidate.node_id < b.candidate.node_id;
              });

    const size_t limit = std::min<size_t>(desired_count, eligible.size());
    std::vector<PlacementCandidate> selected;
    selected.reserve(limit);
    for (size_t i = 0; i < limit; ++i) {
        selected.push_back(std::move(eligible[i].candidate));
    }
    return selected;
}

}  // namespace dbrs
