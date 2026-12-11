#include "common/request.h"
#include "thumbnail.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <nlohmann/json.hpp>
#include <chrono>
#include <cmath>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <thread>

namespace {
using Json = nlohmann::json;
using Clock = std::chrono::steady_clock;
struct Entry {
  std::chrono::microseconds at{0};
  int timeout_ms = 2000;
  int cancel_after_ms = -1;
  thumbnail::v1::ThumbnailRequest request;
};
Entry Parse(const Json& j) {
  Entry entry;
  double at_ms = j.value("at_ms", 0.0);
  if (!std::isfinite(at_ms) || at_ms < 0 || at_ms > 3600000) throw std::runtime_error("at_ms must be 0..3600000");
  entry.at = std::chrono::microseconds(static_cast<long long>(at_ms * 1000));
  entry.timeout_ms = j.value("timeout_ms", 2000);
  if (entry.timeout_ms < 1 || entry.timeout_ms > 60000) throw std::runtime_error("timeout_ms must be 1..60000");
  entry.cancel_after_ms = j.value("cancel_after_ms", -1);
  if (entry.cancel_after_ms < -1 || entry.cancel_after_ms >= entry.timeout_ms)
    throw std::runtime_error("cancel_after_ms must be -1 or below timeout_ms");
  entry.request.set_image_id(j.value("image_id", "demo"));
  entry.request.set_image_version(j.value("image_version", "1"));
  entry.request.set_width(j.value("width", 128)); entry.request.set_height(j.value("height", 128));
  auto format = j.value("format", "png");
  if (format != "png" && format != "jpeg") throw std::runtime_error("format must be png or jpeg");
  entry.request.set_output_format(format == "jpeg" ? thumbnail::v1::JPEG : thumbnail::v1::PNG);
  auto status = rpc::ValidateRequest(entry.request);
  if (!status.ok()) throw std::runtime_error(status.error_message());
  return entry;
}
struct Call {
  std::size_t index;
  Clock::time_point sent;
  Clock::time_point cancel_at = Clock::time_point::max();
  bool cancellation_requested = false;
  grpc::ClientContext context;
  thumbnail::v1::ThumbnailReply reply;
  thumbnail::v1::BackendReply backend_reply;
  grpc::Status status;
  std::unique_ptr<grpc::ClientAsyncResponseReader<thumbnail::v1::ThumbnailReply>> reader;
  std::unique_ptr<grpc::ClientAsyncResponseReader<thumbnail::v1::BackendReply>> backend_reader;
};
}
int main(int argc, char** argv) {
  try {
    std::map<std::string, std::string> args;
    bool backend = false;
    for (int i = 1; i < argc; ++i) {
      std::string key = argv[i];
      if (key == "--backend") { backend = true; continue; }
      if (key == "--help") {
        std::cout << "thumbnail_client [--address HOST:PORT] [--backend] [--trace FILE.jsonl]\n"
                     "  [--image ID] [--version VERSION] [--width N] [--height N]\n"
                     "  [--format png|jpeg] [--timeout-ms N] [--output IMAGE]\n";
        return 0;
      }
      if (key != "--address" && key != "--trace" && key != "--image" && key != "--version" &&
          key != "--width" && key != "--height" && key != "--format" && key != "--timeout-ms" && key != "--output" && key != "--start-file")
        throw std::runtime_error("unknown argument: " + key);
      if (++i >= argc || !args.emplace(key, argv[i]).second) throw std::runtime_error("missing or duplicate argument: " + key);
    }
    auto value = [&](const std::string& key, const std::string& fallback) { return args.contains(key) ? args.at(key) : fallback; };
    std::vector<Entry> entries;
    if (args.contains("--trace")) {
      if (args.contains("--output")) throw std::runtime_error("--output is for single calls only");
      std::ifstream stream(args.at("--trace"));
      if (!stream) throw std::runtime_error("cannot open trace");
      std::string line;
      while (std::getline(stream, line)) {
        if (line.empty()) continue;
        entries.push_back(Parse(Json::parse(line)));
        if (entries.size() > 1000000) throw std::runtime_error("trace too large");
        if (entries.size() > 1 && entries.back().at < entries[entries.size()-2].at)
          throw std::runtime_error("trace arrivals must be sorted");
      }
    } else {
      entries.push_back(Parse(Json{{"image_id", value("--image", "demo")}, {"image_version", value("--version", "1")},
          {"width", std::stoi(value("--width", "128"))}, {"height", std::stoi(value("--height", "128"))},
          {"format", value("--format", "png")}, {"timeout_ms", std::stoi(value("--timeout-ms", "2000"))}}));
    }
    if (entries.empty()) throw std::runtime_error("empty trace");
    grpc::ChannelArguments channel_args;
    channel_args.SetMaxReceiveMessageSize(4 * 1024 * 1024 + 64);
    channel_args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    auto channel = grpc::CreateCustomChannel(value("--address", "127.0.0.1:50051"), grpc::InsecureChannelCredentials(), channel_args);
    // Establish transport before the timed run; service readiness is checked by the runner.
    if (!channel->WaitForConnected(std::chrono::system_clock::now() + std::chrono::seconds(3)))
      throw std::runtime_error("cannot connect to target");
    auto stub = thumbnail::v1::ThumbnailService::NewStub(channel);
    auto backend_stub = thumbnail::v1::ReplicaService::NewStub(channel);
    grpc::CompletionQueue cq;
    std::map<Call*, std::unique_ptr<Call>> active;
    const auto start = Clock::now() + std::chrono::milliseconds(args.contains("--start-file") ? 50 : 0);
    if (args.contains("--start-file")) {
      std::ofstream marker(args.at("--start-file"));
      if (!(marker << Json{{"monotonic_ns", std::chrono::duration_cast<std::chrono::nanoseconds>(start.time_since_epoch()).count()}}.dump()))
        throw std::runtime_error("cannot write start marker");
    }
    std::size_t next = 0, failed = 0, missed = 0;
    while (next < entries.size() || !active.empty()) {
      auto now = Clock::now();
      while (next < entries.size() && start + entries[next].at <= now) {
        const auto index = next++;
        if (active.size() >= 4096) {
          ++missed;
          std::cout << Json{{"index", index}, {"scheduled_us", entries[index].at.count()}, {"client_capacity_miss", true}}.dump() << '\n';
          continue;
        }
        auto call = std::make_unique<Call>();
        call->index = index; call->sent = Clock::now();
        if (entries[index].cancel_after_ms >= 0) call->cancel_at = call->sent + std::chrono::milliseconds(entries[index].cancel_after_ms);
        call->context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(entries[index].timeout_ms));
        auto* raw = call.get();
        if (backend) {
          call->backend_reader = backend_stub->AsyncGetThumbnail(&call->context, entries[index].request, &cq);
          call->backend_reader->Finish(&call->backend_reply, &call->status, raw);
        } else {
          call->reader = stub->AsyncGetThumbnail(&call->context, entries[index].request, &cq);
          call->reader->Finish(&call->reply, &call->status, raw);
        }
        active.emplace(raw, std::move(call));
        now = Clock::now();
      }
      for (auto& [raw, call] : active) {
        (void)raw;
        if (!call->cancellation_requested && now >= call->cancel_at) {
          call->context.TryCancel(); call->cancellation_requested = true;
        }
      }
      if (active.empty() && next < entries.size()) { std::this_thread::sleep_until(start + entries[next].at); continue; }
      void* tag; bool ok;
      auto wait = std::chrono::milliseconds(10);
      auto deadline = std::chrono::system_clock::now() + wait;
      if (next < entries.size()) deadline = std::chrono::system_clock::now() + std::max(Clock::duration::zero(), start + entries[next].at - Clock::now());
      for (const auto& [raw, call] : active) {
        (void)raw;
        if (!call->cancellation_requested && call->cancel_at != Clock::time_point::max())
          deadline = std::min(deadline, std::chrono::system_clock::now() + std::max(Clock::duration::zero(), call->cancel_at - Clock::now()));
      }
      auto result = cq.AsyncNext(&tag, &ok, deadline);
      if (result != grpc::CompletionQueue::GOT_EVENT) continue;
      auto& call = *active.at(static_cast<Call*>(tag));
      now = Clock::now();
      auto code = ok ? call.status.error_code() : grpc::StatusCode::UNKNOWN;
      if (code != grpc::StatusCode::OK) ++failed;
      const auto& bytes = backend ? call.backend_reply.encoded_image() : call.reply.encoded_image();
      std::string replica;
      auto metadata = call.context.GetServerTrailingMetadata().find("x-replica-id");
      if (metadata != call.context.GetServerTrailingMetadata().end()) replica.assign(metadata->second.data(), metadata->second.size());
      auto number_metadata = [&](const char* key) -> long long {
        auto item = call.context.GetServerTrailingMetadata().find(key);
        if (item == call.context.GetServerTrailingMetadata().end()) return 0;
        try { return std::stoll(std::string(item->second.data(), item->second.size())); } catch (...) { return 0; }
      };
      const auto scheduled = entries[call.index].at.count();
      const auto sent = std::chrono::duration_cast<std::chrono::microseconds>(call.sent - start).count();
      const auto& request = entries[call.index].request;
      const auto key = request.image_id() + ":" + request.image_version() + ":" + std::to_string(request.width()) + "x" +
          std::to_string(request.height()) + ":" + std::to_string(request.output_format());
      std::cout << Json{{"index", call.index}, {"scheduled_us", scheduled}, {"sent_us", sent},
          {"send_lag_us", sent - scheduled}, {"latency_ms", std::chrono::duration<double, std::milli>(now - call.sent).count()},
          {"status", static_cast<int>(code)}, {"message", call.status.error_message()},
          {"replica", replica}, {"key", key}, {"bytes", bytes.size()},
          {"queue_us", number_metadata("x-proxy-queue-us")}, {"affinity_wait_us", number_metadata("x-affinity-wait-us")},
          {"cancel_requested", call.cancellation_requested},
          {"cache_result", backend ? static_cast<long long>(call.backend_reply.cache_result()) : number_metadata("x-cache-result")}}.dump() << '\n';
      if (args.contains("--output") && code == grpc::StatusCode::OK) {
        std::ofstream output(args.at("--output"), std::ios::binary);
        if (!output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()))) throw std::runtime_error("cannot write output");
      }
      active.erase(static_cast<Call*>(tag));
    }
    cq.Shutdown();
    std::cerr << Json{{"requests", entries.size()}, {"failed", failed}, {"client_capacity_misses", missed}}.dump() << '\n';
    return failed || missed ? 1 : 0;
  } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 2; }
}

