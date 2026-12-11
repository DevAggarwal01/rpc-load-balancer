#pragma once
#include <nlohmann/json.hpp>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <mutex>
#include <thread>

namespace rpc {
// Only the logging thread writes event logs; producers never wait for a slow sink.
class EventLogger {
 public:
  EventLogger() : thread_([this] { Run(); }) {}
  ~EventLogger() {
    { std::lock_guard lock(mutex_); stopping_ = true; }
    changed_.notify_one(); thread_.join();
  }
  void Write(nlohmann::json event) {
    auto text = event.dump();
    {
      std::lock_guard lock(mutex_);
      if (queue_.size() >= 1024) { ++dropped_; return; }
      queue_.push_back(std::move(text));
    }
    changed_.notify_one();
  }
  std::uint64_t dropped() const { return dropped_.load(); }
 private:
  void Run() {
    for (;;) {
      std::string text;
      {
        std::unique_lock lock(mutex_);
        changed_.wait(lock, [&] { return stopping_ || !queue_.empty(); });
        if (queue_.empty()) return;
        text = std::move(queue_.front()); queue_.pop_front();
      }
      std::cerr << text << '\n';
    }
  }
  std::atomic<std::uint64_t> dropped_{0};
  std::mutex mutex_;
  std::condition_variable changed_;
  std::deque<std::string> queue_;
  bool stopping_ = false;
  std::thread thread_;
};
}  // namespace rpc

