#include "common/hash.h"

#include <array>
#include <memory>
#include <openssl/evp.h>

namespace dbrs {

namespace {

struct EvpMdCtxDeleter {
    void operator()(EVP_MD_CTX* ctx) const {
        if (ctx != nullptr) {
            EVP_MD_CTX_free(ctx);
        }
    }
};

using EvpMdCtxPtr = std::unique_ptr<EVP_MD_CTX, EvpMdCtxDeleter>;

}  // namespace

Status ComputeSha256Hex(const uint8_t* data, size_t size, std::string& out_hex) {
    if (size > 0 && data == nullptr) {
        return Status::InvalidArgument("Null data pointer with non-zero size");
    }

    EvpMdCtxPtr ctx(EVP_MD_CTX_new());
    if (!ctx) {
        return Status::Internal("Failed to allocate OpenSSL EVP_MD_CTX");
    }

    if (EVP_DigestInit_ex(ctx.get(), EVP_sha256(), nullptr) != 1) {
        return Status::Internal("EVP_DigestInit_ex(EVP_sha256) failed");
    }

    if (size > 0 && EVP_DigestUpdate(ctx.get(), data, size) != 1) {
        return Status::Internal("EVP_DigestUpdate failed");
    }

    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int digest_len = 0;
    if (EVP_DigestFinal_ex(ctx.get(), digest.data(), &digest_len) != 1) {
        return Status::Internal("EVP_DigestFinal_ex failed");
    }

    static constexpr char kHexDigits[] = "0123456789abcdef";
    out_hex.resize(static_cast<size_t>(digest_len) * 2);
    for (unsigned int i = 0; i < digest_len; ++i) {
        const unsigned char b = digest[i];
        out_hex[2 * i] = kHexDigits[(b >> 4) & 0x0f];
        out_hex[2 * i + 1] = kHexDigits[b & 0x0f];
    }
    return Status::Ok();
}

Status ComputeSha256Hex(std::string_view data, std::string& out_hex) {
    return ComputeSha256Hex(reinterpret_cast<const uint8_t*>(data.data()), data.size(), out_hex);
}

Status ComputeSha256Hex(const std::vector<uint8_t>& data, std::string& out_hex) {
    return ComputeSha256Hex(data.data(), data.size(), out_hex);
}

StatusOr<std::string> Sha256Hex(const uint8_t* data, size_t size) {
    std::string hex;
    Status s = ComputeSha256Hex(data, size, hex);
    if (!s.ok()) {
        return s;
    }
    return hex;
}

StatusOr<std::string> Sha256Hex(std::string_view data) {
    return Sha256Hex(reinterpret_cast<const uint8_t*>(data.data()), data.size());
}

StatusOr<std::string> Sha256Hex(const std::vector<uint8_t>& data) {
    return Sha256Hex(data.data(), data.size());
}

bool IsValidSha256Hex(std::string_view hex) {
    if (hex.size() != kSha256HexLength) {
        return false;
    }
    for (unsigned char c : hex) {
        const bool is_digit = (c >= '0' && c <= '9');
        const bool is_lower_hex = (c >= 'a' && c <= 'f');
        if (!is_digit && !is_lower_hex) {
            return false;
        }
    }
    return true;
}

}  // namespace dbrs
