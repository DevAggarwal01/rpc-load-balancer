#pragma once
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace rpc {
// FNV-1a 64, explicitly specified bytes; do not use platform-dependent std::hash.
inline std::uint64_t StableHash(std::string_view text, std::uint64_t seed = 14695981039346656037ULL) {
  for (unsigned char ch : text) { seed ^= ch; seed *= 1099511628211ULL; }
  return seed;
}
inline std::uint64_t RendezvousScore(std::string_view key, std::string_view replica) {
  std::string prefix(8, '\0');
  for (unsigned i = 0; i < 8; ++i) prefix[i] = static_cast<char>((std::uint64_t{key.size()} >> (i * 8)) & 255);
  auto hash = StableHash(replica, StableHash(key, StableHash(prefix)));
  // Avalanche avoids correlated rankings for IDs such as A/B/C/D.
  hash ^= hash >> 30; hash *= 0xbf58476d1ce4e5b9ULL;
  hash ^= hash >> 27; hash *= 0x94d049bb133111ebULL;
  return hash ^ (hash >> 31);
}
struct AffinityCandidate {
  std::size_t replica;
  bool available;
  double immediate_ms;
  double future_wait_ms;
  double future_process_ms;
  std::uint64_t home_score;
  bool pending_fill = false;
};
struct AffinityDecision {
  std::optional<std::size_t> replica;
  bool hold = false;
  double expected_ms = 0;
  const char* reason = "capacity";
};
inline AffinityDecision FixedAffinity(const std::vector<AffinityCandidate>& candidates) {
  if (candidates.empty()) return {};
  auto best = std::max_element(candidates.begin(), candidates.end(), [](const auto& a, const auto& b) { return a.home_score < b.home_score; });
  return {best->available ? std::optional{best->replica} : std::nullopt, false, best->immediate_ms, "hash_home"};
}
inline AffinityDecision AdaptiveAffinity(const std::vector<AffinityCandidate>& candidates,
                                          double wait_budget_ms, double deadline_ms, double margin_ms) {
  const AffinityCandidate* available = nullptr;
  const AffinityCandidate* future = nullptr;
  auto better = [](double cost, std::uint64_t home, double current, std::uint64_t current_home) {
    return cost < current - 1e-9 || (std::abs(cost - current) < 1e-9 && home > current_home);
  };
  for (const auto& candidate : candidates) {
    if (candidate.available && (!available || candidate.immediate_ms < available->immediate_ms - 1e-9 ||
        (std::abs(candidate.immediate_ms - available->immediate_ms) < 1e-9 &&
         ((available->pending_fill && !candidate.pending_fill) ||
          (available->pending_fill == candidate.pending_fill && candidate.home_score > available->home_score))))) available = &candidate;
    if (candidate.future_wait_ms > 0 && candidate.future_wait_ms <= wait_budget_ms &&
        candidate.future_wait_ms + candidate.future_process_ms < deadline_ms &&
        (!future || better(candidate.future_wait_ms + candidate.future_process_ms, candidate.home_score,
         future->future_wait_ms + future->future_process_ms, future->home_score))) future = &candidate;
  }
  if (future && available && future->future_wait_ms + future->future_process_ms + margin_ms < available->immediate_ms)
    return {{}, true, future->future_wait_ms + future->future_process_ms, "affinity_wait"};
  if (!available) return {};
  return {available->replica, false, available->immediate_ms, wait_budget_ms <= 0 ? "affinity_budget_exhausted" : "estimated_finish"};
}
}  // namespace rpc

