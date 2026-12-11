#pragma once
#include "common/config.h"
#include <memory>

namespace rpc {
class ProxyServer {
 public:
  explicit ProxyServer(ProxyConfig config);
  ~ProxyServer();
  ProxyServer(const ProxyServer&) = delete;
  ProxyServer& operator=(const ProxyServer&) = delete;
  std::string address() const;
  bool ready() const;
  void Stop();
 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace rpc

