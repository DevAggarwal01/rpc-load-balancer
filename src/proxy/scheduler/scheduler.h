#pragma once
#include "proxy/cache_hints/cache_hints.h"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace rpc {
using Time = std::chrono::steady_clock::time_point;
using Millis = std::chrono::milliseconds;
using RequestId = std::uint64_t;
// Numeric values deliberately match the standard gRPC status codes.
enum class Code { Ok = 0, Cancelled = 1, Invalid = 3, Deadline = 4,
                  NotFound = 5, Exhausted = 8, Internal = 13, Unavailable = 14 };
enum class Policy { LeastInFlight, RoundRobin, Ewma, FixedAffinity, AdaptiveAffinity };
enum class CacheOutcome { Unknown = 0, Hit = 1, Generated = 2, NotCached = 3 };
enum class Health { Starting, Healthy, Unhealthy, Recovering };
struct ReplicaConfig { std::string id; std::size_t concurrency = 4; };
struct SchedulerConfig {
  std::vector<ReplicaConfig> replicas;
  std::size_t max_pending = 256;
  std::size_t max_pending_bytes = 1024 * 1024;
  Millis max_queue_wait{100};
  Millis recovery_step{1000};
  Policy policy = Policy::LeastInFlight;
  std::size_t max_hint_keys = 10000;
  Millis hint_ttl{30000}, affinity_wait{5};
  double affinity_margin_ms = 1, seed_hit_ms = 2, seed_generation_ms = 50;
};
struct ReplicaState {
  ReplicaConfig config;
  Health health = Health::Starting;
  std::size_t active = 0;
  std::size_t effective_limit = 0;
  unsigned failed_probes = 0, successful_probes = 0, transport_failures = 0;
  double ewma_ms = 50;
  double hit_ms = 2, generation_ms = 50;
  std::uint64_t epoch = 0;
  std::size_t samples = 0;
  std::uint64_t last_dispatch = 0;
  Time recovery_started{};
};
enum class ActionKind { Dispatch, Finish, CancelUpstream };
struct Action {
  ActionKind kind;
  RequestId id;
  std::size_t replica = 0;
  Code code = Code::Ok;
  std::string reason;
  double expected_ms = 0, affinity_wait_ms = 0;
};
struct SchedulerStats {
  std::uint64_t affinity_holds = 0, bypasses = 0, stale_hints = 0, overlapping_fills = 0;
  std::uint64_t predictions = 0;
  std::uint64_t slot_predictions = 0;
  double absolute_prediction_error_ms = 0;
};

// All methods run on one owner thread. Time is supplied explicitly for deterministic tests.
class Scheduler {
 public:
  explicit Scheduler(SchedulerConfig config);
  void Arrive(RequestId id, std::size_t bytes, Time deadline, Time now, std::string key = {});
  void Cancel(RequestId id, Time now);
  void Complete(RequestId id, Code code, Time now, CacheOutcome outcome = CacheOutcome::Unknown);
  void Probe(std::size_t replica, bool success, bool explicitly_not_serving, Time now);
  void Tick(Time now);
  void Shutdown(Time now);
  void CancelActive(Time now);
  std::vector<Action> TakeActions();
  const std::vector<ReplicaState>& replicas() const { return replicas_; }
  std::size_t pending() const { return queue_.size(); }
  std::size_t pending_bytes() const { return pending_bytes_; }
  std::size_t active() const;
  bool ready() const;
  bool stopping() const { return stopping_; }
  void CheckInvariants() const;
  bool HasHint(const std::string& key, std::size_t replica, Time now) { return hints_.Contains(key, replica, now); }
  std::size_t hint_keys() const { return hints_.size(); }
  std::size_t hint_evictions() const { return hints_.evictions(); }
  std::size_t fills() const { return fills_.size(); }
  const SchedulerStats& stats() const { return stats_; }
 private:
  struct Request {
    std::size_t bytes;
    Time arrived, deadline, started{};
    std::optional<std::size_t> replica;
    bool client_finished = false;
    std::string key;
    std::vector<std::uint64_t> home_scores;
    bool expected_hit = false, held = false;
    double expected_ms = 0;
    std::uint64_t replica_epoch = 0;
  };
  void Run(Time now);
  void Finish(RequestId id, Code code, const std::string& reason);
  void RemoveQueued(RequestId id);
  void Eject(std::size_t replica);
  std::optional<std::size_t> Select() const;
  double SlotWait(std::size_t replica, Time now);
  void Dispatch(RequestId id, std::size_t replica, double expected_ms, const char* reason, Time now);
  void DispatchQueued(Time now);
  struct Fill { std::string key; std::size_t replica; Time predicted; };
  SchedulerConfig config_;
  std::vector<ReplicaState> replicas_;
  std::unordered_map<RequestId, Request> requests_;
  std::deque<RequestId> queue_;
  std::vector<Action> actions_;
  CacheHints hints_;
  std::unordered_map<RequestId, Fill> fills_;
  SchedulerStats stats_;
  Time next_hint_expiry_{};
  std::size_t pending_bytes_ = 0, tie_cursor_ = 0;
  std::uint64_t dispatch_count_ = 0;
  bool stopping_ = false;
};
}  // namespace rpc

