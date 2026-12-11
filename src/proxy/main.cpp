#include "proxy/transport/proxy.h"
#include "common/process.h"
#include <iostream>
#include <optional>
#include <nlohmann/json.hpp>

int main(int argc, char** argv) {
  if (argc != 2) { std::cerr << "usage: thumbnail_proxy CONFIG.json\n"; return 2; }
  try {
    auto signals = rpc::ShutdownSignals();
    std::optional<rpc::ShutdownWatchdog> watchdog;
    rpc::ProxyServer server(rpc::LoadProxyConfig(argv[1]));
    std::cout << nlohmann::json{{"event", "proxy_started"}, {"address", server.address()}}.dump() << std::endl;
    rpc::WaitForShutdown(signals);
    watchdog.emplace();
    server.Stop();
  } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
