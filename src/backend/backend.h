#pragma once
#include "common/config.h"
#include <memory>

namespace rpc {
class BackendServer {
 public:
  explicit BackendServer(BackendConfig config);
  ~BackendServer();
  BackendServer(const BackendServer&) = delete;
  BackendServer& operator=(const BackendServer&) = delete;
  std::string address() const;
  void Stop();
 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace rpc

