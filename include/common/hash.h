#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace dbrs {

inline constexpr size_t kSha256HexLength = 64;

// Computes lowercase 64-char hex SHA-256 digest using OpenSSL EVP.
Status ComputeSha256Hex(const uint8_t* data, size_t size, std::string& out_hex);
Status ComputeSha256Hex(std::string_view data, std::string& out_hex);
Status ComputeSha256Hex(const std::vector<uint8_t>& data, std::string& out_hex);

// Convenience wrapper returning StatusOr<std::string>.
StatusOr<std::string> Sha256Hex(const uint8_t* data, size_t size);
StatusOr<std::string> Sha256Hex(std::string_view data);
StatusOr<std::string> Sha256Hex(const std::vector<uint8_t>& data);

// Validates that hex is exactly 64 lowercase hexadecimal characters [0-9a-f].
bool IsValidSha256Hex(std::string_view hex);

}  // namespace dbrs
