#include "common/metrics.h"

namespace rpc {
Metrics::Metrics(const std::string& address, const std::vector<std::string>& ids)
    : registry_(std::make_shared<prometheus::Registry>()), ids_(ids) {
  finished_ = &prometheus::BuildCounter().Name("rpc_finished_total").Help("Client results by status and reason").Register(*registry_);
  cache_ = &prometheus::BuildCounter().Name("rpc_cache_results_total").Help("Successful backend cache results").Register(*registry_);
  auto histogram = [&](const char* name, const char* help) {
    return &prometheus::BuildHistogram().Name(name).Help(help).Register(*registry_).Add({},
        prometheus::Histogram::BucketBoundaries{.0001, .0005, .001, .002, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5});
  };
  latency_ = histogram("rpc_client_duration_seconds", "Proxy residence until client completion initiated");
  queue_ = histogram("rpc_queue_wait_seconds", "Queue residence of dispatched requests");
  upstream_ = histogram("rpc_upstream_duration_seconds", "Upstream attempt duration including failures");
  loop_ = histogram("rpc_scheduler_tick_gap_seconds", "Time between scheduler ticks including CQ wait");
  affinity_wait_ = histogram("rpc_affinity_wait_seconds", "Intentional affinity wait before dispatch");
  auto gauge = [&](const char* name) { return &prometheus::BuildGauge().Name(name).Help(name).Register(*registry_).Add({}); };
  pending_ = gauge("rpc_pending_requests"); live_ = gauge("rpc_live_request_records"); ready_ = gauge("rpc_ready");
  dropped_logs_ = gauge("rpc_dropped_log_records");
  hints_ = gauge("rpc_cache_hint_keys"); fills_ = gauge("rpc_pending_cache_fills");
  prediction_error_ = gauge("rpc_prediction_mean_absolute_error_ms");
  for (const auto* name : {"rpc_affinity_holds_total", "rpc_queue_bypasses_total", "rpc_stale_hints_total",
       "rpc_overlapping_fills_total", "rpc_predictions_total", "rpc_prediction_absolute_error_ms_total", "rpc_hint_evictions_total", "rpc_slot_predictions_total"})
    affinity_counters_.push_back(&prometheus::BuildCounter().Name(name).Help(name).Register(*registry_).Add({}));
  auto& dispatched = prometheus::BuildCounter().Name("rpc_dispatches_total").Help("Attempts by replica").Register(*registry_);
  auto& active = prometheus::BuildGauge().Name("rpc_active_attempts").Help("Attempts by replica").Register(*registry_);
  auto& health = prometheus::BuildGauge().Name("rpc_replica_health").Help("0 starting, 1 healthy, 2 unhealthy, 3 recovering").Register(*registry_);
  for (const auto& id : ids) {
    dispatches_.push_back(&dispatched.Add({{"replica", id}}));
    active_.push_back(&active.Add({{"replica", id}}));
    health_.push_back(&health.Add({{"replica", id}}));
  }
  if (!address.empty()) {
    exposer_ = std::make_unique<prometheus::Exposer>(address, 1);
    exposer_->RegisterCollectable(registry_);
  }
}
void Metrics::Finish(int code, const std::string& reason, double seconds) {
  finished_->Add({{"code", std::to_string(code)}, {"reason", reason}}).Increment();
  latency_->Observe(seconds);
}
void Metrics::Dispatch(std::size_t replica, double seconds, double affinity_seconds) {
  dispatches_.at(replica)->Increment(); queue_->Observe(seconds); affinity_wait_->Observe(affinity_seconds);
}
void Metrics::Upstream(std::size_t replica, double seconds, int result) {
  upstream_->Observe(seconds);
  if (result) cache_->Add({{"replica", ids_.at(replica)}, {"result", std::to_string(result)}}).Increment();
}
void Metrics::State(std::size_t pending, std::size_t live, bool ready,
                    const std::vector<std::size_t>& active, const std::vector<int>& health) {
  pending_->Set(pending); live_->Set(live); ready_->Set(ready);
  for (std::size_t i = 0; i < active_.size(); ++i) { active_[i]->Set(active.at(i)); health_[i]->Set(health.at(i)); }
}
void Metrics::Loop(double seconds) { loop_->Observe(seconds); }
void Metrics::DroppedLogs(std::uint64_t count) { dropped_logs_->Set(static_cast<double>(count)); }
void Metrics::Affinity(const SchedulerStats& stats, std::size_t hints, std::size_t fills, std::size_t evictions) {
  hints_->Set(hints); fills_->Set(fills);
  const std::vector<double> values{double(stats.affinity_holds), double(stats.bypasses), double(stats.stale_hints),
      double(stats.overlapping_fills), double(stats.predictions), stats.absolute_prediction_error_ms, double(evictions), double(stats.slot_predictions)};
  for (std::size_t i = 0; i < values.size(); ++i) affinity_counters_[i]->Increment(values[i] - previous_counters_[i]);
  previous_counters_ = values;
  prediction_error_->Set(stats.predictions ? stats.absolute_prediction_error_ms / stats.predictions : 0);
}
}  // namespace rpc

