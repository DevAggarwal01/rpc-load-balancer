#include "backend/backend.h"
#include "common/process.h"
#include <iostream>
#include <optional>
#include <nlohmann/json.hpp>

int main(int argc, char** argv) {
  if (argc != 2) { std::cerr << "usage: thumbnail_backend CONFIG.json\n"; return 2; }
  try {
    auto signals = rpc::ShutdownSignals();
    std::optional<rpc::ShutdownWatchdog> watchdog;
    rpc::BackendServer server(rpc::LoadBackendConfig(argv[1]));
    std::cout << nlohmann::json{{"event", "backend_started"}, {"address", server.address()}}.dump() << std::endl;
    rpc::WaitForShutdown(signals);
    watchdog.emplace();
    server.Stop();
  } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
