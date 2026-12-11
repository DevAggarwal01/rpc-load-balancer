#pragma once
#include "proxy/scheduler/scheduler.h"
#include <prometheus/counter.h>
#include <prometheus/exposer.h>
#include <prometheus/gauge.h>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>
#include <memory>
#include <cstdint>
#include <string>
#include <vector>

namespace rpc {
class Metrics {
 public:
  Metrics(const std::string& address, const std::vector<std::string>& replica_ids);
  void Finish(int code, const std::string& reason, double seconds);
  void Dispatch(std::size_t replica, double queue_seconds, double affinity_seconds = 0);
  void Upstream(std::size_t replica, double seconds, int cache_result);
  void State(std::size_t pending, std::size_t live, bool ready,
             const std::vector<std::size_t>& active, const std::vector<int>& health);
  void Loop(double seconds);
  void DroppedLogs(std::uint64_t count);
  void Affinity(const SchedulerStats& stats, std::size_t hints, std::size_t fills, std::size_t evictions);
 private:
  std::shared_ptr<prometheus::Registry> registry_;
  std::unique_ptr<prometheus::Exposer> exposer_;
  prometheus::Family<prometheus::Counter>* finished_;
  prometheus::Family<prometheus::Counter>* cache_;
  prometheus::Histogram *latency_, *queue_, *upstream_, *loop_;
  prometheus::Histogram* affinity_wait_;
  prometheus::Gauge *hints_, *fills_, *prediction_error_;
  std::vector<prometheus::Counter*> affinity_counters_;
  std::vector<double> previous_counters_ = std::vector<double>(8, 0);
  prometheus::Gauge *pending_, *live_, *ready_, *dropped_logs_;
  std::vector<prometheus::Counter*> dispatches_;
  std::vector<prometheus::Gauge*> active_, health_;
  std::vector<std::string> ids_;
};
}  // namespace rpc

