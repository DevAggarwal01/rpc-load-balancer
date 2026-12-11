#pragma once
#include <csignal>
#include <pthread.h>
#include <stdexcept>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <thread>

namespace rpc {
// An outer process bound even if a library call or a logging sink cannot drain.
// Status 124 distinguishes a forced exit from a successful graceful shutdown.
class ShutdownWatchdog {
 public:
  explicit ShutdownWatchdog(std::chrono::milliseconds limit = std::chrono::seconds(10))
      : thread_([this, limit] {
          std::unique_lock lock(mutex_);
          if (!changed_.wait_for(lock, limit, [&] { return done_; })) std::_Exit(124);
        }) {}
  ~ShutdownWatchdog() {
    { std::lock_guard lock(mutex_); done_ = true; }
    changed_.notify_one(); thread_.join();
  }
 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  bool done_ = false;
  std::thread thread_;
};
// Block before starting any service threads; all threads inherit the mask.
inline sigset_t ShutdownSignals() {
  sigset_t signals;
  sigemptyset(&signals); sigaddset(&signals, SIGINT); sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr)) throw std::runtime_error("cannot mask shutdown signals");
  return signals;
}
inline void WaitForShutdown(sigset_t signals) {
  int received = 0;
  if (sigwait(&signals, &received)) throw std::runtime_error("sigwait failed");
}
}  // namespace rpc
