#pragma once
#include <chrono>
#include <cstddef>
#include <list>
#include <string>
#include <unordered_map>

namespace rpc {
// Scheduler-owned soft state: a hint is evidence, never a correctness requirement.
class CacheHints {
 public:
  using Time = std::chrono::steady_clock::time_point;
  CacheHints(std::size_t capacity, std::chrono::milliseconds lifetime)
      : capacity_(capacity), lifetime_(lifetime) {}
  bool Contains(const std::string& key, std::size_t replica, Time now) {
    auto it = entries_.find(key);
    if (it == entries_.end()) return false;
    auto location = it->second.locations.find(replica);
    if (location == it->second.locations.end()) return false;
    if (now - location->second >= lifetime_) {
      it->second.locations.erase(location);
      if (it->second.locations.empty()) Erase(it);
      return false;
    }
    recency_.splice(recency_.begin(), recency_, it->second.position);
    return true;
  }
  void Remember(const std::string& key, std::size_t replica, Time now) {
    if (key.empty() || !capacity_) return;
    auto it = entries_.find(key);
    if (it == entries_.end()) {
      if (entries_.size() == capacity_) { entries_.erase(recency_.back()); recency_.pop_back(); ++evictions_; }
      recency_.push_front(key);
      it = entries_.emplace(key, Entry{{}, recency_.begin()}).first;
    } else recency_.splice(recency_.begin(), recency_, it->second.position);
    it->second.locations[replica] = now;
  }
  void Invalidate(const std::string& key, std::size_t replica) {
    auto it = entries_.find(key);
    if (it == entries_.end()) return;
    it->second.locations.erase(replica);
    if (it->second.locations.empty()) Erase(it);
  }
  void RemoveReplica(std::size_t replica) {
    for (auto it = entries_.begin(); it != entries_.end();) {
      it->second.locations.erase(replica);
      if (it->second.locations.empty()) { auto dead = it++; Erase(dead); } else ++it;
    }
  }
  void Expire(Time now) {
    for (auto it = entries_.begin(); it != entries_.end();) {
      for (auto loc = it->second.locations.begin(); loc != it->second.locations.end();)
        if (now - loc->second >= lifetime_) loc = it->second.locations.erase(loc); else ++loc;
      if (it->second.locations.empty()) { auto dead = it++; Erase(dead); } else ++it;
    }
  }
  std::size_t size() const { return entries_.size(); }
  std::size_t evictions() const { return evictions_; }
 private:
  struct Entry { std::unordered_map<std::size_t, Time> locations; std::list<std::string>::iterator position; };
  using Map = std::unordered_map<std::string, Entry>;
  void Erase(Map::iterator it) { recency_.erase(it->second.position); entries_.erase(it); }
  std::size_t capacity_, evictions_ = 0;
  std::chrono::milliseconds lifetime_;
  std::list<std::string> recency_;
  Map entries_;
};
}  // namespace rpc

