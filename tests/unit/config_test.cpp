#include "common/config.h"

#include <gtest/gtest.h>

namespace dbrs {
namespace {

TEST(ConfigTest, ParsesValidStorageNodesSpec) {
    auto res = ParseStorageNodesSpec("node1=storage1:50051, node2 = storage2:50052 ,node3=127.0.0.1:50053");
    ASSERT_TRUE(res.ok()) << res.status().ToString();
    ASSERT_EQ(res.value().size(), 3u);
    EXPECT_EQ(res.value()[0], (StorageNodeEndpoint{"node1", "storage1:50051"}));
    EXPECT_EQ(res.value()[1], (StorageNodeEndpoint{"node2", "storage2:50052"}));
    EXPECT_EQ(res.value()[2], (StorageNodeEndpoint{"node3", "127.0.0.1:50053"}));
}

TEST(ConfigTest, RejectsInvalidOrDuplicateStorageNodesSpec) {
    EXPECT_FALSE(ParseStorageNodesSpec("").ok());
    EXPECT_FALSE(ParseStorageNodesSpec("node1").ok());
    EXPECT_FALSE(ParseStorageNodesSpec("=localhost:50051").ok());
    EXPECT_FALSE(ParseStorageNodesSpec("node1=").ok());
    EXPECT_FALSE(ParseStorageNodesSpec("node1=a:1,node1=b:2").ok());
}

}  // namespace
}  // namespace dbrs
