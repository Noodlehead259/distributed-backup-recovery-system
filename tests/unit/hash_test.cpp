#include "common/hash.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace dbrs {
namespace {

TEST(HashTest, EmptyVectorMatchesKnownSha256) {
    auto res = Sha256Hex(std::string_view(""));
    ASSERT_TRUE(res.ok());
    EXPECT_EQ(res.value(),
              "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    EXPECT_EQ(res.value().size(), 64u);
    EXPECT_TRUE(IsValidSha256Hex(res.value()));
}

TEST(HashTest, AbcVectorMatchesKnownSha256) {
    auto res = Sha256Hex(std::string_view("abc"));
    ASSERT_TRUE(res.ok());
    EXPECT_EQ(res.value(),
              "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    EXPECT_TRUE(IsValidSha256Hex(res.value()));
}

TEST(HashTest, DeterministicAndDistinctDigests) {
    std::vector<uint8_t> a = {1, 2, 3, 4, 5};
    std::vector<uint8_t> b = {1, 2, 3, 4, 6};

    auto ha1 = Sha256Hex(a);
    auto ha2 = Sha256Hex(a);
    auto hb = Sha256Hex(b);

    ASSERT_TRUE(ha1.ok());
    ASSERT_TRUE(ha2.ok());
    ASSERT_TRUE(hb.ok());
    EXPECT_EQ(ha1.value(), ha2.value());
    EXPECT_NE(ha1.value(), hb.value());
}

TEST(HashTest, ValidatesLowercase64CharHex) {
    const std::string valid =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    EXPECT_TRUE(IsValidSha256Hex(valid));

    std::string uppercase = valid;
    uppercase[0] = 'E';
    EXPECT_FALSE(IsValidSha256Hex(uppercase));

    EXPECT_FALSE(IsValidSha256Hex(valid.substr(0, 63)));
    EXPECT_FALSE(IsValidSha256Hex(valid + "a"));

    std::string bad_char = valid;
    bad_char[10] = 'g';
    EXPECT_FALSE(IsValidSha256Hex(bad_char));
}

}  // namespace
}  // namespace dbrs
