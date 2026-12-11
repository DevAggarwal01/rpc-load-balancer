#include "common/config.h"
#include <nlohmann/json.hpp>
#include <fstream>
#include <cmath>
#include <set>
#include <stdexcept>

namespace rpc {
namespace {
using Json = nlohmann::json;
Json Read(const std::filesystem::path& path) {
  std::ifstream stream(path);
  if (!stream) throw std::invalid_argument("cannot open configuration: " + path.string());
  return Json::parse(stream);
}
void Fields(const Json& j, const std::set<std::string>& allowed) {
  if (!j.is_object()) throw std::invalid_argument("configuration must be an object");
  for (const auto& [key, value] : j.items()) {
    (void)value;
    if (!allowed.contains(key)) throw std::invalid_argument("unknown configuration field: " + key);
  }
}
std::size_t Number(const Json& j, const std::string& key, std::size_t fallback, bool zero = false) {
  if (!j.contains(key)) return fallback;
  const auto& value = j.at(key);
  if (!value.is_number_integer() || value.get<std::int64_t>() < (zero ? 0 : 1) ||
      value.get<std::uint64_t>() > 1024ULL * 1024 * 1024)
    throw std::invalid_argument("invalid numeric configuration field: " + key);
  return value.get<std::size_t>();
}
void Address(const std::string& address) {
  auto colon = address.rfind(':');
  if (colon == std::string::npos || !colon || colon + 1 == address.size())
    throw std::invalid_argument("address must be host:port");
  const auto port = address.substr(colon + 1);
  if (port.find_first_not_of("0123456789") != std::string::npos || port.size() > 5 ||
      std::stoul(port) > 65535) throw std::invalid_argument("invalid port");
}
}
std::size_t ProxyConfig::max_records() const {
  std::size_t count = scheduler.max_pending;
  for (const auto& r : upstreams) count += r.concurrency;
  return count;
}
void Validate(const ProxyConfig& c) {
  Address(c.listen);
  if (!c.metrics.empty()) Address(c.metrics);
  if (c.upstreams.empty() || c.upstreams.size() > 64) throw std::invalid_argument("need 1..64 replicas");
  std::set<std::string> ids, addresses;
  for (const auto& r : c.upstreams) {
    Address(r.address);
    if (r.id.empty() || !ids.insert(r.id).second || !addresses.insert(r.address).second ||
        !r.concurrency || r.concurrency > 1024)
      throw std::invalid_argument("invalid or duplicate replica ID/address/concurrency");
  }
  if (!c.scheduler.max_pending || c.scheduler.max_pending > 100000 ||
      !c.scheduler.max_pending_bytes || c.scheduler.max_queue_wait <= Millis::zero() ||
      c.scheduler.recovery_step <= Millis::zero() || c.default_timeout <= Millis::zero() ||
      c.default_timeout > c.max_lifetime || c.max_lifetime > Millis{60000} ||
      c.probe_timeout <= Millis::zero() || c.probe_timeout >= c.probe_interval ||
      !c.scheduler.max_hint_keys || c.scheduler.max_hint_keys > 1000000 || c.scheduler.hint_ttl <= Millis::zero() ||
      c.scheduler.affinity_wait < Millis::zero() || c.scheduler.affinity_wait > c.scheduler.max_queue_wait ||
      !std::isfinite(c.scheduler.affinity_margin_ms) || c.scheduler.affinity_margin_ms < 0 ||
      !std::isfinite(c.scheduler.seed_hit_ms) || c.scheduler.seed_hit_ms <= 0 ||
      !std::isfinite(c.scheduler.seed_generation_ms) || c.scheduler.seed_generation_ms <= 0 ||
      !c.max_request_bytes || c.max_request_bytes > 1024 * 1024 ||
      !c.max_response_bytes || c.max_response_bytes > 64 * 1024 * 1024)
    throw std::invalid_argument("invalid proxy limits or timeout relationships");
}
void Validate(const BackendConfig& c) {
  Address(c.listen);
  if (c.manifest.empty() || !c.workers || c.workers > 128 || !c.max_pending || c.max_pending > 10000 ||
      !c.cache_bytes || !c.cache_entries || !c.max_request_bytes || c.max_request_bytes > 1024 * 1024 ||
      !c.max_response_bytes || c.max_response_bytes > 64 * 1024 * 1024 ||
      !c.max_source_bytes || !c.max_source_pixels || c.test_delay < Millis::zero() ||
      c.test_delay > Millis{10000}) throw std::invalid_argument("invalid backend limits");
  if (c.test_generation_delay < Millis::zero() || c.test_generation_delay > Millis{10000})
    throw std::invalid_argument("invalid generation delay");
  if (!c.enable_test_faults && (c.test_delay.count() || c.test_unavailable || c.test_generation_delay.count() || !c.test_control_file.empty()))
    throw std::invalid_argument("fault injection requires enable_test_faults");
}
ProxyConfig LoadProxyConfig(const std::filesystem::path& path) {
  auto j = Read(path);
  Fields(j, {"listen", "metrics", "replicas", "policy", "max_pending", "max_pending_bytes",
      "max_queue_wait_ms", "recovery_step_ms", "default_timeout_ms", "max_lifetime_ms",
      "probe_interval_ms", "probe_timeout_ms", "max_request_bytes", "max_response_bytes",
      "max_hint_keys", "hint_ttl_ms", "affinity_wait_ms", "affinity_margin_ms", "seed_hit_ms", "seed_generation_ms"});
  ProxyConfig c;
  c.listen = j.value("listen", c.listen); c.metrics = j.value("metrics", c.metrics);
  auto policy = j.value("policy", "least_in_flight");
  if (policy == "least_in_flight") c.scheduler.policy = Policy::LeastInFlight;
  else if (policy == "round_robin") c.scheduler.policy = Policy::RoundRobin;
  else if (policy == "ewma") c.scheduler.policy = Policy::Ewma;
  else if (policy == "fixed_affinity") c.scheduler.policy = Policy::FixedAffinity;
  else if (policy == "adaptive_affinity") c.scheduler.policy = Policy::AdaptiveAffinity;
  else throw std::invalid_argument("unknown routing policy: " + policy);
  if (!j.contains("replicas") || !j.at("replicas").is_array())
    throw std::invalid_argument("replicas must be an array");
  for (const auto& r : j.at("replicas")) {
    Fields(r, {"id", "address", "concurrency"});
    c.upstreams.push_back({r.at("id").get<std::string>(), r.at("address").get<std::string>(), Number(r, "concurrency", 4)});
    const auto& item = c.upstreams.back();
    c.scheduler.replicas.push_back({item.id, item.concurrency});
  }
  c.scheduler.max_pending = Number(j, "max_pending", c.scheduler.max_pending);
  c.scheduler.max_pending_bytes = Number(j, "max_pending_bytes", c.scheduler.max_pending_bytes);
  c.scheduler.max_queue_wait = Millis{Number(j, "max_queue_wait_ms", 100)};
  c.scheduler.recovery_step = Millis{Number(j, "recovery_step_ms", 1000)};
  c.scheduler.max_hint_keys = Number(j, "max_hint_keys", 10000);
  c.scheduler.hint_ttl = Millis{Number(j, "hint_ttl_ms", 30000)};
  c.scheduler.affinity_wait = Millis{Number(j, "affinity_wait_ms", 5, true)};
  c.scheduler.affinity_margin_ms = Number(j, "affinity_margin_ms", 1, true);
  c.scheduler.seed_hit_ms = Number(j, "seed_hit_ms", 2);
  c.scheduler.seed_generation_ms = Number(j, "seed_generation_ms", 50);
  c.default_timeout = Millis{Number(j, "default_timeout_ms", 2000)};
  c.max_lifetime = Millis{Number(j, "max_lifetime_ms", 5000)};
  c.probe_interval = Millis{Number(j, "probe_interval_ms", 1000)};
  c.probe_timeout = Millis{Number(j, "probe_timeout_ms", 200)};
  c.max_request_bytes = Number(j, "max_request_bytes", c.max_request_bytes);
  c.max_response_bytes = Number(j, "max_response_bytes", c.max_response_bytes);
  Validate(c);
  return c;
}
BackendConfig LoadBackendConfig(const std::filesystem::path& path) {
  auto j = Read(path);
  Fields(j, {"listen", "manifest", "workers", "max_pending", "cache_bytes", "cache_entries",
      "max_request_bytes", "max_response_bytes", "max_source_bytes", "max_source_pixels",
      "enable_test_faults", "test_delay_ms", "test_unavailable", "test_generation_delay_ms", "test_control_file"});
  BackendConfig c;
  c.listen = j.value("listen", c.listen);
  c.manifest = j.at("manifest").get<std::string>();
  if (c.manifest.is_relative()) c.manifest = path.parent_path() / c.manifest;
  c.workers = Number(j, "workers", c.workers);
  c.max_pending = Number(j, "max_pending", c.max_pending);
  c.cache_bytes = Number(j, "cache_bytes", c.cache_bytes);
  c.cache_entries = Number(j, "cache_entries", c.cache_entries);
  c.max_request_bytes = Number(j, "max_request_bytes", c.max_request_bytes);
  c.max_response_bytes = Number(j, "max_response_bytes", c.max_response_bytes);
  c.max_source_bytes = Number(j, "max_source_bytes", c.max_source_bytes);
  c.max_source_pixels = Number(j, "max_source_pixels", c.max_source_pixels);
  c.enable_test_faults = j.value("enable_test_faults", false);
  c.test_delay = Millis{Number(j, "test_delay_ms", 0, true)};
  c.test_generation_delay = Millis{Number(j, "test_generation_delay_ms", 0, true)};
  c.test_control_file = j.value("test_control_file", "");
  if (!c.test_control_file.empty() && c.test_control_file.is_relative()) c.test_control_file = path.parent_path() / c.test_control_file;
  c.test_unavailable = j.value("test_unavailable", false);
  Validate(c);
  return c;
}
}  // namespace rpc

