#pragma once
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace rpc {
class LruCache {
 public:
  LruCache(std::size_t max_bytes, std::size_t max_entries)
      : max_bytes_(max_bytes), max_entries_(max_entries) {}
  std::optional<std::string> Get(const std::string& key) {
    std::lock_guard lock(mutex_);
    auto it = entries_.find(key);
    if (it == entries_.end()) return {};
    order_.splice(order_.begin(), order_, it->second.position);
    return it->second.value;
  }
  bool Put(const std::string& key, std::string value) {
    std::lock_guard lock(mutex_);
    if (!max_entries_ || value.size() > max_bytes_) return false;
    auto old = entries_.find(key);
    if (old != entries_.end()) {
      bytes_ -= old->second.value.size(); order_.erase(old->second.position); entries_.erase(old);
    }
    while (!order_.empty() && (entries_.size() >= max_entries_ || value.size() > max_bytes_ - bytes_)) {
      auto it = entries_.find(order_.back());
      bytes_ -= it->second.value.size(); entries_.erase(it); order_.pop_back();
    }
    order_.push_front(key);
    bytes_ += value.size();
    entries_.emplace(key, Entry{std::move(value), order_.begin()});
    return true;
  }
  std::size_t bytes() const { std::lock_guard lock(mutex_); return bytes_; }
 private:
  struct Entry { std::string value; std::list<std::string>::iterator position; };
  std::size_t max_bytes_, max_entries_, bytes_ = 0;
  mutable std::mutex mutex_;
  std::list<std::string> order_;
  std::unordered_map<std::string, Entry> entries_;
};
}  // namespace rpc

