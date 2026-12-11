#include "backend/backend.h"
#include "proxy/transport/proxy.h"
#include "health.grpc.pb.h"
#include "thumbnail.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <opencv2/imgcodecs.hpp>
#include <chrono>
#include <fstream>
#include <future>
#include <set>
#include <thread>
#include <unistd.h>

namespace {
using namespace std::chrono_literals;
thumbnail::v1::ThumbnailRequest Request() {
  thumbnail::v1::ThumbnailRequest r;
  r.set_image_id("demo"); r.set_image_version("1"); r.set_width(64); r.set_height(32); r.set_output_format(thumbnail::v1::PNG);
  return r;
}
class Services : public testing::Test {
 protected:
  std::filesystem::path dir;
  void SetUp() override {
    char name[] = "/tmp/rpc-services-XXXXXX";
    auto* created = mkdtemp(name); ASSERT_NE(created, nullptr); dir = created;
    cv::Mat image(128, 256, CV_8UC3, cv::Scalar(40, 120, 200));
    ASSERT_TRUE(cv::imwrite((dir / "demo.png").string(), image));
    std::ofstream(dir / "manifest.json") << R"({"images":[{"id":"demo","version":"1","file":"demo.png"}]})";
  }
  void TearDown() override { if (!dir.empty()) std::filesystem::remove_all(dir); }
  rpc::BackendConfig Backend(rpc::Millis delay = rpc::Millis{0}) {
    rpc::BackendConfig c; c.listen = "127.0.0.1:0"; c.manifest = dir / "manifest.json";
    c.enable_test_faults = true; c.test_delay = delay; return c;
  }
  rpc::ProxyConfig Proxy(const std::vector<std::string>& addresses, std::size_t slots = 1) {
    rpc::ProxyConfig c; c.listen = "127.0.0.1:0"; c.metrics = "";
    c.probe_interval = rpc::Millis{30}; c.probe_timeout = rpc::Millis{10}; c.scheduler.recovery_step = rpc::Millis{10};
    for (std::size_t i = 0; i < addresses.size(); ++i) c.upstreams.push_back({std::to_string(i), addresses[i], slots});
    return c;
  }
  bool WaitReady(rpc::ProxyServer& proxy, bool wanted = true) {
    auto until = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < until) {
      if (proxy.ready() == wanted) return true;
      std::this_thread::sleep_for(5ms);
    }
    return false;
  }
  std::unique_ptr<thumbnail::v1::ThumbnailService::Stub> Stub(const rpc::ProxyServer& proxy) {
    return thumbnail::v1::ThumbnailService::NewStub(grpc::CreateChannel(proxy.address(), grpc::InsecureChannelCredentials()));
  }
};
TEST_F(Services, ProxyMatchesBackendAndDirectRepeatIsCacheHit) {
  rpc::BackendServer backend(Backend()); rpc::ProxyServer proxy(Proxy({backend.address()})); ASSERT_TRUE(WaitReady(proxy));
  auto direct = thumbnail::v1::ReplicaService::NewStub(grpc::CreateChannel(backend.address(), grpc::InsecureChannelCredentials()));
  auto request = Request(); thumbnail::v1::BackendReply first, second;
  grpc::ClientContext a, b; a.set_deadline(std::chrono::system_clock::now() + 2s); b.set_deadline(std::chrono::system_clock::now() + 2s);
  ASSERT_TRUE(direct->GetThumbnail(&a, request, &first).ok()); EXPECT_EQ(first.cache_result(), thumbnail::v1::GENERATED_AND_CACHED);
  ASSERT_TRUE(direct->GetThumbnail(&b, request, &second).ok()); EXPECT_EQ(second.cache_result(), thumbnail::v1::HIT);
  auto stub = Stub(proxy); grpc::ClientContext c; c.set_deadline(std::chrono::system_clock::now() + 2s);
  thumbnail::v1::ThumbnailReply reply; ASSERT_TRUE(stub->GetThumbnail(&c, request, &reply).ok());
  EXPECT_EQ(reply.encoded_image(), first.encoded_image());
  auto decoded = cv::imdecode(std::vector<unsigned char>(reply.encoded_image().begin(), reply.encoded_image().end()), cv::IMREAD_COLOR);
  EXPECT_EQ(decoded.cols, 64); EXPECT_EQ(decoded.rows, 32);
}
TEST_F(Services, InvalidAndMissingRequestsHaveDifferentStatuses) {
  rpc::BackendServer backend(Backend()); rpc::ProxyServer proxy(Proxy({backend.address()})); ASSERT_TRUE(WaitReady(proxy));
  auto stub = Stub(proxy); auto request = Request(); request.set_width(0);
  grpc::ClientContext a; thumbnail::v1::ThumbnailReply reply;
  EXPECT_EQ(stub->GetThumbnail(&a, request, &reply).error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  request = Request(); request.set_image_id("missing"); grpc::ClientContext b;
  EXPECT_EQ(stub->GetThumbnail(&b, request, &reply).error_code(), grpc::StatusCode::NOT_FOUND);
}
TEST_F(Services, ActiveCancellationAndDeadlineDoNotLeakSlots) {
  rpc::BackendServer backend(Backend(rpc::Millis{100})); rpc::ProxyServer proxy(Proxy({backend.address()})); ASSERT_TRUE(WaitReady(proxy));
  auto stub = Stub(proxy); grpc::ClientContext cancelled; cancelled.set_deadline(std::chrono::system_clock::now() + 2s);
  auto call = std::async(std::launch::async, [&] { thumbnail::v1::ThumbnailReply reply; return stub->GetThumbnail(&cancelled, Request(), &reply); });
  std::this_thread::sleep_for(20ms); cancelled.TryCancel(); EXPECT_EQ(call.get().error_code(), grpc::StatusCode::CANCELLED);
  grpc::ClientContext deadline; deadline.set_deadline(std::chrono::system_clock::now() + 10ms);
  thumbnail::v1::ThumbnailReply reply;
  EXPECT_EQ(stub->GetThumbnail(&deadline, Request(), &reply).error_code(), grpc::StatusCode::DEADLINE_EXCEEDED);
  std::this_thread::sleep_for(20ms);
  grpc::ClientContext healthy; healthy.set_deadline(std::chrono::system_clock::now() + 2s);
  EXPECT_TRUE(stub->GetThumbnail(&healthy, Request(), &reply).ok());
}
TEST_F(Services, ConfiguredDefaultDeadlineAppliesWithoutCallerDeadline) {
  rpc::BackendServer backend(Backend(rpc::Millis{100})); auto config = Proxy({backend.address()}); config.default_timeout = rpc::Millis{20};
  rpc::ProxyServer proxy(config); ASSERT_TRUE(WaitReady(proxy)); auto stub = Stub(proxy);
  grpc::ClientContext context; thumbnail::v1::ThumbnailReply reply;
  EXPECT_EQ(stub->GetThumbnail(&context, Request(), &reply).error_code(), grpc::StatusCode::DEADLINE_EXCEEDED);
}
TEST_F(Services, SlowReplicaDoesNotBlockFastReplica) {
  rpc::BackendServer slow(Backend(rpc::Millis{300})), fast(Backend());
  rpc::ProxyServer proxy(Proxy({slow.address(), fast.address()})); ASSERT_TRUE(WaitReady(proxy));
  // Wait for both independent health transitions, not only the first healthy replica.
  std::this_thread::sleep_for(100ms); auto stub = Stub(proxy);
  std::vector<std::future<grpc::Status>> calls;
  auto start = std::chrono::steady_clock::now();
  for (int i = 0; i < 8; ++i) calls.push_back(std::async(std::launch::async, [&] {
    grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
    thumbnail::v1::ThumbnailReply reply; return stub->GetThumbnail(&context, Request(), &reply);
  }));
  std::size_t early_successes = 0;
  for (auto& future : calls) if (future.wait_until(start + 150ms) == std::future_status::ready && future.get().ok()) ++early_successes;
  EXPECT_GE(early_successes, 5);
}
TEST_F(Services, QueueOverloadIsRejectedAndSystemRecovers) {
  rpc::BackendServer backend(Backend(rpc::Millis{150})); auto config = Proxy({backend.address()});
  config.scheduler.max_pending = 1; config.scheduler.max_queue_wait = rpc::Millis{50};
  rpc::ProxyServer proxy(config); ASSERT_TRUE(WaitReady(proxy)); auto stub = Stub(proxy);
  std::vector<std::future<grpc::Status>> calls;
  for (int i = 0; i < 12; ++i) calls.push_back(std::async(std::launch::async, [&] {
    grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
    thumbnail::v1::ThumbnailReply reply; return stub->GetThumbnail(&context, Request(), &reply);
  }));
  std::size_t rejected = 0, successes = 0;
  for (auto& future : calls) { auto code = future.get().error_code(); if (code == grpc::StatusCode::RESOURCE_EXHAUSTED) ++rejected; if (code == grpc::StatusCode::OK) ++successes; }
  EXPECT_GE(rejected, 8); EXPECT_GE(successes, 1);
  grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
  thumbnail::v1::ThumbnailReply reply; EXPECT_TRUE(stub->GetThumbnail(&context, Request(), &reply).ok());
}
TEST_F(Services, AllUnhealthyFailsPromptlyAndRestartRecovers) {
  auto backend = std::make_unique<rpc::BackendServer>(Backend()); auto address = backend->address();
  rpc::ProxyServer proxy(Proxy({address})); ASSERT_TRUE(WaitReady(proxy)); backend->Stop(); backend.reset();
  ASSERT_TRUE(WaitReady(proxy, false)); auto stub = Stub(proxy);
  grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
  thumbnail::v1::ThumbnailReply reply; auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(stub->GetThumbnail(&context, Request(), &reply).error_code(), grpc::StatusCode::UNAVAILABLE);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 200ms);
  auto config = Backend(); config.listen = address; backend = std::make_unique<rpc::BackendServer>(config);
  ASSERT_TRUE(WaitReady(proxy)); grpc::ClientContext recovered; recovered.set_deadline(std::chrono::system_clock::now() + 2s);
  EXPECT_TRUE(stub->GetThumbnail(&recovered, Request(), &reply).ok());
}
TEST_F(Services, BackendReportsGeneratedNotCachedForOversizedCacheEntry) {
  auto config = Backend(); config.cache_bytes = 1; rpc::BackendServer backend(config);
  auto stub = thumbnail::v1::ReplicaService::NewStub(grpc::CreateChannel(backend.address(), grpc::InsecureChannelCredentials()));
  grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s); thumbnail::v1::BackendReply reply;
  ASSERT_TRUE(stub->GetThumbnail(&context, Request(), &reply).ok()); EXPECT_EQ(reply.cache_result(), thumbnail::v1::GENERATED_NOT_CACHED);
}
TEST_F(Services, ShutdownWithActiveAndQueuedCallsCompletesCleanly) {
  rpc::BackendServer backend(Backend(rpc::Millis{100})); rpc::ProxyServer proxy(Proxy({backend.address()})); ASSERT_TRUE(WaitReady(proxy));
  auto stub = Stub(proxy); std::vector<std::future<grpc::Status>> calls;
  for (int i = 0; i < 5; ++i) calls.push_back(std::async(std::launch::async, [&] {
    grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
    thumbnail::v1::ThumbnailReply reply; return stub->GetThumbnail(&context, Request(), &reply);
  }));
  std::this_thread::sleep_for(20ms); proxy.Stop();
  for (auto& future : calls) EXPECT_EQ(future.wait_for(2s), std::future_status::ready);
}
TEST_F(Services, FixedAffinityKeepsAKeyOnItsHomeAndFallsBackAfterFailure) {
  rpc::BackendServer a(Backend()), b(Backend()); auto config = Proxy({a.address(), b.address()});
  config.scheduler.policy = rpc::Policy::FixedAffinity;
  rpc::ProxyServer proxy(config); ASSERT_TRUE(WaitReady(proxy)); std::this_thread::sleep_for(80ms);
  auto stub = Stub(proxy); std::string home;
  for (int i = 0; i < 5; ++i) {
    grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
    thumbnail::v1::ThumbnailReply reply; ASSERT_TRUE(stub->GetThumbnail(&context, Request(), &reply).ok());
    const auto& metadata = context.GetServerTrailingMetadata(); auto replica = metadata.find("x-replica-id"); ASSERT_NE(replica, metadata.end());
    std::string id(replica->second.data(), replica->second.size());
    if (home.empty()) home = id;
    EXPECT_EQ(home, id);
  }
  if (home == "0") a.Stop(); else b.Stop();
  std::this_thread::sleep_for(150ms);
  grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
  thumbnail::v1::ThumbnailReply reply; ASSERT_TRUE(stub->GetThumbnail(&context, Request(), &reply).ok());
  auto replica = context.GetServerTrailingMetadata().find("x-replica-id"); ASSERT_NE(replica, context.GetServerTrailingMetadata().end());
  EXPECT_NE(std::string(replica->second.data(), replica->second.size()), home);
}
TEST_F(Services, AdaptiveBurstWarmsSecondCopyAndReportsCacheOutcomes) {
  auto backend_config = Backend(rpc::Millis{2}); backend_config.test_generation_delay = rpc::Millis{15};
  rpc::BackendServer a(backend_config), b(backend_config);
  auto config = Proxy({a.address(), b.address()}); config.scheduler.policy = rpc::Policy::AdaptiveAffinity;
  config.scheduler.max_queue_wait = rpc::Millis{500};
  rpc::ProxyServer proxy(config); ASSERT_TRUE(WaitReady(proxy)); std::this_thread::sleep_for(80ms); auto stub = Stub(proxy);
  grpc::ClientContext warm; warm.set_deadline(std::chrono::system_clock::now() + 2s);
  thumbnail::v1::ThumbnailReply initial; ASSERT_TRUE(stub->GetThumbnail(&warm, Request(), &initial).ok());
  std::vector<std::future<std::pair<std::string, bool>>> calls;
  for (int i = 0; i < 40; ++i) calls.push_back(std::async(std::launch::async, [&] {
    grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
    thumbnail::v1::ThumbnailReply reply; auto status = stub->GetThumbnail(&context, Request(), &reply);
    std::string id;
    auto replica = context.GetServerTrailingMetadata().find("x-replica-id");
    if (replica != context.GetServerTrailingMetadata().end()) id.assign(replica->second.data(), replica->second.size());
    return std::pair{id, status.ok() && reply.encoded_image() == initial.encoded_image() && context.GetServerTrailingMetadata().contains("x-cache-result")};
  }));
  std::set<std::string> replicas;
  for (auto& future : calls) { auto [id, ok] = future.get(); EXPECT_TRUE(ok); replicas.insert(id); }
  EXPECT_EQ(replicas.size(), 2);
}
TEST_F(Services, ActualBackendEvictionRepairsProxyHintWithoutAffectingOutput) {
  auto backend_config = Backend(); backend_config.cache_entries = 1; rpc::BackendServer backend(backend_config);
  auto config = Proxy({backend.address()}); config.scheduler.policy = rpc::Policy::AdaptiveAffinity;
  rpc::ProxyServer proxy(config); ASSERT_TRUE(WaitReady(proxy)); auto stub = Stub(proxy);
  std::string initial;
  for (int i = 0; i < 3; ++i) {
    auto request = Request(); if (i == 1) request.set_width(65);
    grpc::ClientContext context; context.set_deadline(std::chrono::system_clock::now() + 2s);
    thumbnail::v1::ThumbnailReply reply; ASSERT_TRUE(stub->GetThumbnail(&context, request, &reply).ok());
    auto outcome = context.GetServerTrailingMetadata().find("x-cache-result"); ASSERT_NE(outcome, context.GetServerTrailingMetadata().end());
    EXPECT_EQ(std::string(outcome->second.data(), outcome->second.size()), "2");
    if (i == 0) initial = reply.encoded_image();
    if (i == 2) { EXPECT_EQ(initial, reply.encoded_image()); }
  }
}
TEST_F(Services, OptInFaultControlCanChangeBetweenCalls) {
  auto config = Backend(); config.test_control_file = dir / "fault.json";
  std::ofstream(config.test_control_file) << R"({"unavailable":true})";
  rpc::BackendServer backend(config);
  auto stub = thumbnail::v1::ReplicaService::NewStub(grpc::CreateChannel(backend.address(), grpc::InsecureChannelCredentials()));
  grpc::ClientContext failed; failed.set_deadline(std::chrono::system_clock::now() + 2s); thumbnail::v1::BackendReply reply;
  EXPECT_EQ(stub->GetThumbnail(&failed, Request(), &reply).error_code(), grpc::StatusCode::UNAVAILABLE);
  std::ofstream(config.test_control_file) << R"({"unavailable":false,"generation_delay_ms":1})";
  grpc::ClientContext recovered; recovered.set_deadline(std::chrono::system_clock::now() + 2s);
  EXPECT_TRUE(stub->GetThumbnail(&recovered, Request(), &reply).ok());
}
}
