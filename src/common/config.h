#pragma once
#include "proxy/scheduler/scheduler.h"
#include <filesystem>

namespace rpc {
struct Upstream { std::string id, address; std::size_t concurrency = 4; };
struct ProxyConfig {
  std::string listen = "127.0.0.1:50051";
  std::string metrics = "127.0.0.1:9090";
  std::vector<Upstream> upstreams;
  SchedulerConfig scheduler;
  Millis default_timeout{2000}, max_lifetime{5000};
  Millis probe_interval{1000}, probe_timeout{200};
  std::size_t max_request_bytes = 4096, max_response_bytes = 4 * 1024 * 1024;
  std::size_t max_records() const;
};
struct BackendConfig {
  std::string listen = "127.0.0.1:50061";
  std::filesystem::path manifest;
  std::size_t workers = 4, max_pending = 16;
  std::size_t cache_bytes = 64 * 1024 * 1024, cache_entries = 10000;
  std::size_t max_request_bytes = 4096, max_response_bytes = 4 * 1024 * 1024;
  std::size_t max_source_bytes = 32 * 1024 * 1024, max_source_pixels = 16000000;
  bool enable_test_faults = false;
  Millis test_delay{0};
  Millis test_generation_delay{0};
  std::filesystem::path test_control_file;
  bool test_unavailable = false;
};
ProxyConfig LoadProxyConfig(const std::filesystem::path& path);
BackendConfig LoadBackendConfig(const std::filesystem::path& path);
void Validate(const ProxyConfig& config);
void Validate(const BackendConfig& config);
}  // namespace rpc

