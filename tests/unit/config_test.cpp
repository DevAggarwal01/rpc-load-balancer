#include "common/config.h"
#include "common/request.h"
#include <gtest/gtest.h>
#include <fstream>
#include <unistd.h>

namespace {
class ConfigTest : public testing::Test {
 protected:
  std::filesystem::path dir;
  void SetUp() override {
    char name[] = "/tmp/rpc-config-XXXXXX";
    auto* created = mkdtemp(name); ASSERT_NE(created, nullptr); dir = created;
  }
  void TearDown() override { if (!dir.empty()) std::filesystem::remove_all(dir); }
  std::filesystem::path Write(const std::string& text) { auto p = dir / "config.json"; std::ofstream(p) << text; return p; }
};
TEST_F(ConfigTest, RejectsUnknownFieldsAndInvalidRelationships) {
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[],"typo":1})")), std::exception);
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42"}],"default_timeout_ms":6000})")), std::exception);
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42"}],"max_pending":-1})")), std::exception);
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42","typo":1}]})")), std::exception);
}
TEST_F(ConfigTest, DerivesRecordBudgetAndRejectsDuplicateReplicas) {
  auto c = rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42","concurrency":7}],"max_pending":10})"));
  EXPECT_EQ(c.max_records(), 17);
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42"},{"id":"a","address":"localhost:43"}]})")), std::exception);
}
TEST_F(ConfigTest, FaultInjectionMustBeExplicitlyEnabled) {
  EXPECT_THROW(rpc::LoadBackendConfig(Write(R"({"manifest":"images.json","test_delay_ms":10})")), std::exception);
}
TEST_F(ConfigTest, AffinityConfigurationIsValidatedAndSupportsDisabledWaiting) {
  auto c = rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42"}],"policy":"adaptive_affinity","affinity_wait_ms":0,"max_hint_keys":20})"));
  EXPECT_EQ(c.scheduler.policy, rpc::Policy::AdaptiveAffinity); EXPECT_EQ(c.scheduler.affinity_wait.count(), 0);
  EXPECT_EQ(c.scheduler.max_hint_keys, 20);
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42"}],"affinity_wait_ms":101})")), std::exception);
  EXPECT_THROW(rpc::LoadProxyConfig(Write(R"({"replicas":[{"id":"a","address":"localhost:42"}],"max_hint_keys":0})")), std::exception);
}
TEST_F(ConfigTest, RuntimeFaultFilesAlsoRequireExplicitOptIn) {
  EXPECT_THROW(rpc::LoadBackendConfig(Write(R"({"manifest":"images.json","test_control_file":"fault.json"})")), std::exception);
  EXPECT_THROW(rpc::LoadBackendConfig(Write(R"({"manifest":"images.json","test_generation_delay_ms":10})")), std::exception);
}
TEST(Request, KeysIncludeEveryOutputFieldAndHaveUnambiguousBoundaries) {
  thumbnail::v1::ThumbnailRequest a;
  a.set_image_id("a"); a.set_image_version("bc"); a.set_width(10); a.set_height(20); a.set_output_format(thumbnail::v1::PNG);
  auto b = a; b.set_image_id("ab"); b.set_image_version("c"); EXPECT_NE(rpc::CacheKey(a), rpc::CacheKey(b));
  b = a; b.set_width(11); EXPECT_NE(rpc::CacheKey(a), rpc::CacheKey(b));
  b = a; b.set_output_format(thumbnail::v1::JPEG); EXPECT_NE(rpc::CacheKey(a), rpc::CacheKey(b));
  a.set_image_id("../outside"); EXPECT_FALSE(rpc::ValidateRequest(a).ok());
}
}
