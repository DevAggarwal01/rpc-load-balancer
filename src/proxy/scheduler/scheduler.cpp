#include "proxy/scheduler/scheduler.h"
#include "proxy/policies/policies.h"
#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>
#include <unordered_set>

namespace rpc {
Scheduler::Scheduler(SchedulerConfig config) : config_(std::move(config)), hints_(config_.max_hint_keys, config_.hint_ttl) {
  if (config_.replicas.empty() || !config_.max_pending || !config_.max_pending_bytes ||
      config_.max_queue_wait <= Millis::zero() || config_.recovery_step <= Millis::zero() ||
      !config_.max_hint_keys || config_.hint_ttl <= Millis::zero() || config_.affinity_wait < Millis::zero() ||
      !std::isfinite(config_.affinity_margin_ms) || config_.affinity_margin_ms < 0 ||
      !std::isfinite(config_.seed_hit_ms) || config_.seed_hit_ms <= 0 ||
      !std::isfinite(config_.seed_generation_ms) || config_.seed_generation_ms <= 0)
    throw std::invalid_argument("invalid scheduler limits");
  std::unordered_set<std::string> ids;
  for (const auto& item : config_.replicas) {
    if (item.id.empty() || !item.concurrency || !ids.insert(item.id).second)
      throw std::invalid_argument("invalid or duplicate replica");
    ReplicaState replica;
    replica.config = item;
    replica.hit_ms = config_.seed_hit_ms; replica.generation_ms = config_.seed_generation_ms;
    replicas_.push_back(std::move(replica));
  }
}
bool Scheduler::ready() const {
  return !stopping_ && std::any_of(replicas_.begin(), replicas_.end(), [](const auto& r) {
    return r.health == Health::Healthy || r.health == Health::Recovering;
  });
}
std::size_t Scheduler::active() const {
  std::size_t count = 0;
  for (const auto& r : replicas_) count += r.active;
  return count;
}
void Scheduler::Arrive(RequestId id, std::size_t bytes, Time deadline, Time now, std::string key) {
  if (requests_.contains(id)) throw std::logic_error("duplicate request ID");
  Code error = Code::Ok;
  std::string reason;
  if (deadline <= now) { error = Code::Deadline; reason = "deadline"; }
  else if (!ready()) { error = Code::Unavailable; reason = stopping_ ? "shutdown" : "no_healthy_replica"; }
  else if (queue_.size() >= config_.max_pending || bytes > config_.max_pending_bytes - pending_bytes_) {
    error = Code::Exhausted; reason = "pending_limit";
  }
  if (error != Code::Ok) {
    actions_.push_back({ActionKind::Finish, id, 0, error, reason});
    return;
  }
  Request request;
  request.bytes = bytes; request.arrived = now; request.deadline = deadline; request.key = std::move(key);
  if (config_.policy == Policy::FixedAffinity || config_.policy == Policy::AdaptiveAffinity) {
    request.home_scores.reserve(replicas_.size());
    for (const auto& replica : replicas_) request.home_scores.push_back(RendezvousScore(request.key, replica.config.id));
  }
  requests_.emplace(id, std::move(request));
  queue_.push_back(id);
  pending_bytes_ += bytes;
  Run(now);
}
void Scheduler::Finish(RequestId id, Code code, const std::string& reason) {
  auto& request = requests_.at(id);
  if (request.client_finished) return;
  request.client_finished = true;
  fills_.erase(id);
  actions_.push_back({ActionKind::Finish, id, request.replica.value_or(0), code, reason});
}
void Scheduler::RemoveQueued(RequestId id) {
  pending_bytes_ -= requests_.at(id).bytes;
  queue_.erase(std::find(queue_.begin(), queue_.end(), id));
  requests_.erase(id);
}
void Scheduler::Cancel(RequestId id, Time now) {
  auto it = requests_.find(id);
  if (it == requests_.end() || it->second.client_finished) return;
  if (it->second.replica) actions_.push_back({ActionKind::CancelUpstream, id, 0, Code::Ok, {}});
  const bool expired = it->second.deadline <= now;
  Finish(id, expired ? Code::Deadline : Code::Cancelled, expired ? "deadline" : "client_cancelled");
  if (!it->second.replica) RemoveQueued(id);
  Run(now);
}
void Scheduler::Complete(RequestId id, Code code, Time now, CacheOutcome outcome) {
  auto it = requests_.find(id);
  if (it == requests_.end() || !it->second.replica) return; // late/duplicate event
  auto& r = replicas_.at(*it->second.replica);
  fills_.erase(id);
  --r.active;
  if (!it->second.client_finished && it->second.deadline <= now)
    Finish(id, Code::Deadline, "deadline");
  if (!it->second.client_finished) {
    if (code == Code::Ok) {
      const auto duration = std::chrono::duration<double, std::milli>(now - it->second.started).count();
      r.ewma_ms = 0.2 * std::max(0.001, duration) + 0.8 * r.ewma_ms;
      ++r.samples;
      stats_.absolute_prediction_error_ms += std::abs(duration - it->second.expected_ms);
      ++stats_.predictions;
      if (outcome == CacheOutcome::Hit) r.hit_ms = .2 * duration + .8 * r.hit_ms;
      else if (outcome == CacheOutcome::Generated || outcome == CacheOutcome::NotCached)
        r.generation_ms = .2 * duration + .8 * r.generation_ms;
      if (it->second.replica_epoch == r.epoch && r.effective_limit) {
        if (outcome == CacheOutcome::Generated || outcome == CacheOutcome::NotCached) {
          if (it->second.expected_hit) ++stats_.stale_hints;
          hints_.Invalidate(it->second.key, *it->second.replica);
        }
        if (outcome == CacheOutcome::Hit || outcome == CacheOutcome::Generated)
          hints_.Remember(it->second.key, *it->second.replica, now);
      }
    }
    if (code == Code::Unavailable) {
      if (++r.transport_failures >= 3) Eject(*it->second.replica);
    } else r.transport_failures = 0;
    Finish(id, code, code == Code::Ok ? "ok" : "upstream_status");
  }
  requests_.erase(it);
  Run(now);
}
void Scheduler::Eject(std::size_t index) {
  auto& r = replicas_.at(index);
  r.health = Health::Unhealthy;
  r.effective_limit = 0;
  r.successful_probes = 0;
  ++r.epoch;
  hints_.RemoveReplica(index);
  for (auto it = fills_.begin(); it != fills_.end();)
    if (it->second.replica == index) it = fills_.erase(it); else ++it;
}
void Scheduler::Probe(std::size_t index, bool success, bool explicitly_not_serving, Time now) {
  auto& r = replicas_.at(index);
  if (success) {
    r.failed_probes = 0;
    if (++r.successful_probes >= 2 && (r.health == Health::Starting || r.health == Health::Unhealthy)) {
      r.health = Health::Recovering;
      r.effective_limit = 1;
      r.recovery_started = now;
      r.transport_failures = 0;
    }
  } else {
    r.successful_probes = 0;
    ++r.failed_probes;
    if (explicitly_not_serving || r.failed_probes >= 3 || r.health == Health::Recovering) Eject(index);
  }
  Run(now);
}
std::optional<std::size_t> Scheduler::Select() const {
  std::optional<std::size_t> best;
  double best_score = std::numeric_limits<double>::infinity();
  bool seeded = true;
  for (const auto& r : replicas_)
    if (r.effective_limit && r.samples < 5) seeded = false;
  for (std::size_t offset = 0; offset < replicas_.size(); ++offset) {
    const auto index = (tie_cursor_ + offset) % replicas_.size();
    const auto& r = replicas_[index];
    if (!r.effective_limit || r.active >= r.effective_limit) continue;
    if (config_.policy == Policy::RoundRobin) return index;
    double score = static_cast<double>(r.active);
    if (config_.policy == Policy::Ewma && seeded) {
      score = (dispatch_count_ + 1) % 20 == 0
          ? static_cast<double>(r.last_dispatch)
          : r.ewma_ms * (r.active + 1) / r.effective_limit;
    }
    if (score < best_score) { best = index; best_score = score; }
  }
  return best;
}
void Scheduler::Run(Time now) {
  if (now >= next_hint_expiry_) { hints_.Expire(now); next_hint_expiry_ = now + Millis{1000}; }
  for (auto& r : replicas_) {
    if (r.health != Health::Recovering) continue;
    r.effective_limit = std::min(r.config.concurrency,
        std::size_t{1} + static_cast<std::size_t>((now - r.recovery_started) / config_.recovery_step));
    if (r.effective_limit == r.config.concurrency) r.health = Health::Healthy;
  }
  std::vector<RequestId> expired;
  for (const auto& [id, request] : requests_) {
    if (request.client_finished) continue;
    Code code = Code::Ok;
    const char* reason = "";
    if (request.deadline <= now) { code = Code::Deadline; reason = "deadline"; }
    else if (!request.replica && now - request.arrived >= config_.max_queue_wait) {
      code = Code::Exhausted; reason = "queue_timeout";
    } else if (!request.replica && !ready()) { code = Code::Unavailable; reason = "no_healthy_replica"; }
    if (code == Code::Ok) continue;
    if (request.replica) actions_.push_back({ActionKind::CancelUpstream, id, 0, Code::Ok, {}});
    else expired.push_back(id);
    Finish(id, code, reason);
  }
  for (auto id : expired) RemoveQueued(id);
  DispatchQueued(now);
}
double Scheduler::SlotWait(std::size_t replica, Time now) {
  ++stats_.slot_predictions;
  const auto& r = replicas_[replica];
  if (r.active < r.effective_limit) return 0;
  std::vector<double> remaining;
  for (const auto& [id, request] : requests_) {
    (void)id;
    if (request.replica == replica)
      remaining.push_back(std::max(1., request.expected_ms - std::chrono::duration<double, std::milli>(now - request.started).count()));
  }
  std::sort(remaining.begin(), remaining.end());
  return remaining.at(r.active - r.effective_limit);
}
void Scheduler::Dispatch(RequestId id, std::size_t replica, double expected_ms, const char* reason, Time now) {
  auto& request = requests_.at(id);
  // Reservation is a core invariant, independent of a policy's scoring logic.
  if (replica >= replicas_.size() || !replicas_[replica].effective_limit ||
      replicas_[replica].active >= replicas_[replica].effective_limit || request.replica || request.client_finished)
    throw std::logic_error("policy selected an ineligible dispatch");
  queue_.erase(std::find(queue_.begin(), queue_.end(), id));
  pending_bytes_ -= request.bytes;
  request.replica = replica; request.started = now;
  request.expected_hit = hints_.Contains(request.key, replica, now);
  request.expected_ms = expected_ms;
  auto& r = replicas_[replica];
  request.replica_epoch = r.epoch;
  if (!request.expected_hit && !request.key.empty()) {
    for (const auto& [other_id, fill] : fills_) {
      (void)other_id;
      if (fill.key == request.key) { ++stats_.overlapping_fills; break; }
    }
    fills_.emplace(id, Fill{request.key, replica, now + std::chrono::duration_cast<Time::duration>(std::chrono::duration<double, std::milli>(expected_ms))});
  }
  ++r.active; r.last_dispatch = ++dispatch_count_; tie_cursor_ = (replica + 1) % replicas_.size();
  const auto waited = request.held ? std::min(static_cast<double>(config_.affinity_wait.count()),
      std::chrono::duration<double, std::milli>(now - request.arrived).count()) : 0.;
  actions_.push_back({ActionKind::Dispatch, id, replica, Code::Ok, reason, expected_ms, waited});
}
void Scheduler::DispatchQueued(Time now) {
  if (queue_.empty() || stopping_) return;
  std::vector<double> slot_waits;
  if (config_.policy == Policy::AdaptiveAffinity) slot_waits.assign(replicas_.size(), -1);
  std::size_t position = 0;
  while (!stopping_ && position < queue_.size()) {
    // No policy can dispatch without a free slot. Avoid O(queue * replicas *
    // active attempts) prediction work for every arrival while saturated.
    if (std::none_of(replicas_.begin(), replicas_.end(), [](const auto& r) {
          return r.effective_limit && r.active < r.effective_limit;
        })) break;
    const auto id = queue_[position];
    auto& request = requests_.at(id);
    if (config_.policy == Policy::FixedAffinity) {
      std::optional<std::size_t> home;
      for (std::size_t index = 0; index < replicas_.size(); ++index)
        if (replicas_[index].effective_limit && (!home || request.home_scores[index] > request.home_scores[*home])) home = index;
      if (!home || replicas_[*home].active >= replicas_[*home].effective_limit) { ++position; continue; }
      const auto& replica = replicas_[*home];
      if (position) ++stats_.bypasses;
      Dispatch(id, *home, hints_.Contains(request.key, *home, now) ? replica.hit_ms : replica.generation_ms, "hash_home", now);
      continue;
    }
    if (config_.policy != Policy::FixedAffinity && config_.policy != Policy::AdaptiveAffinity) {
      const auto replica = Select();
      if (!replica) break;
      const auto& r = replicas_[*replica];
      const auto estimate = hints_.Contains(request.key, *replica, now) ? r.hit_ms : r.generation_ms;
      Dispatch(id, *replica, estimate, config_.policy == Policy::Ewma ? "ewma" :
          config_.policy == Policy::RoundRobin ? "round_robin" : "least_in_flight", now);
      continue;
    }
    std::vector<AffinityCandidate> candidates;
    for (std::size_t index = 0; index < replicas_.size(); ++index) {
      const auto& r = replicas_[index];
      if (!r.effective_limit) continue;
      const bool hit = hints_.Contains(request.key, index, now);
      if (slot_waits[index] < 0) slot_waits[index] = SlotWait(index, now);
      const double slot = slot_waits[index];
      bool pending_fill = false;
      double future_wait = slot, future_cost = hit ? r.hit_ms : r.generation_ms;
      for (const auto& [fill_id, fill] : fills_) {
        (void)fill_id;
        if (fill.replica != index || fill.key != request.key) continue;
        pending_fill = true;
        const auto fill_wait = std::max(1., std::chrono::duration<double, std::milli>(fill.predicted - now).count());
        const auto available_after_fill = std::max(slot, fill_wait);
        if (available_after_fill + r.hit_ms < future_wait + future_cost) {
          future_wait = available_after_fill; future_cost = r.hit_ms;
        }
      }
      candidates.push_back({index, r.active < r.effective_limit, hit ? r.hit_ms : r.generation_ms,
          future_wait, future_cost, request.home_scores[index], pending_fill});
    }
    const auto remaining_budget = std::max(0., static_cast<double>(config_.affinity_wait.count()) -
        std::chrono::duration<double, std::milli>(now - request.arrived).count());
    const auto deadline = std::chrono::duration<double, std::milli>(request.deadline - now).count();
    auto decision = AdaptiveAffinity(candidates, remaining_budget, deadline, config_.affinity_margin_ms);
    if (decision.replica) {
      if (position) ++stats_.bypasses;
      Dispatch(id, *decision.replica, decision.expected_ms, decision.reason, now);
      slot_waits[*decision.replica] = -1;
    } else {
      if (decision.hold && !request.held) { request.held = true; ++stats_.affinity_holds; }
      ++position;
    }
  }
}
void Scheduler::Tick(Time now) { Run(now); }
void Scheduler::Shutdown(Time now) {
  stopping_ = true;
  auto queued = queue_;
  for (auto id : queued) { Finish(id, Code::Unavailable, "shutdown"); RemoveQueued(id); }
  Run(now);
}
void Scheduler::CancelActive(Time now) {
  for (auto& [id, request] : requests_) {
    if (!request.replica || request.client_finished) continue;
    actions_.push_back({ActionKind::CancelUpstream, id, 0, Code::Ok, {}});
    Finish(id, Code::Unavailable, "shutdown");
  }
  Run(now);
}
std::vector<Action> Scheduler::TakeActions() { std::vector<Action> out; out.swap(actions_); return out; }
void Scheduler::CheckInvariants() const {
  std::vector<std::size_t> counts(replicas_.size(), 0);
  std::unordered_set<RequestId> queued(queue_.begin(), queue_.end());
  std::size_t bytes = 0;
  if (queued.size() != queue_.size() || queue_.size() > config_.max_pending)
    throw std::logic_error("queue invariant");
  for (const auto& [id, request] : requests_) {
    if (request.replica) {
      ++counts.at(*request.replica);
      if (queued.contains(id)) throw std::logic_error("active request queued");
    } else {
      if (!queued.contains(id) || request.client_finished) throw std::logic_error("orphan request");
      bytes += request.bytes;
    }
  }
  if (bytes != pending_bytes_ || bytes > config_.max_pending_bytes) throw std::logic_error("byte invariant");
  if (hints_.size() > config_.max_hint_keys || fills_.size() > active()) throw std::logic_error("cache state invariant");
  for (const auto& [id, fill] : fills_) {
    const auto& request = requests_.at(id);
    if (request.client_finished || request.key != fill.key || request.replica != fill.replica)
      throw std::logic_error("orphan cache fill");
  }
  for (std::size_t i = 0; i < counts.size(); ++i)
    if (counts[i] != replicas_[i].active || counts[i] > replicas_[i].config.concurrency)
      throw std::logic_error("slot invariant");
}
}  // namespace rpc
