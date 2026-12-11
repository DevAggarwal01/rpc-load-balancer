#include "backend/backend.h"
#include "backend/cache.h"
#include "common/request.h"
#include "thumbnail.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <grpcpp/alarm.h>
#include <grpcpp/health_check_service_interface.h>
#include <nlohmann/json.hpp>
#include <opencv2/imgcodecs.hpp>
#include <opencv2/imgproc.hpp>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <fstream>
#include <thread>
#include <unordered_map>

namespace rpc {
namespace {
using Request = thumbnail::v1::ThumbnailRequest;
using Reply = thumbnail::v1::BackendReply;
std::vector<unsigned char> ReadImage(const std::filesystem::path& path, std::size_t max_bytes) {
  const auto size = std::filesystem::file_size(path);
  if (!size || size > max_bytes) throw std::runtime_error("source file size exceeds limit");
  std::vector<unsigned char> data(size);
  std::ifstream stream(path, std::ios::binary);
  if (!stream.read(reinterpret_cast<char*>(data.data()), static_cast<std::streamsize>(size)))
    throw std::runtime_error("cannot read image");
  return data;
}
std::pair<std::uint64_t, std::uint64_t> Dimensions(const std::vector<unsigned char>& d) {
  const std::vector<unsigned char> signature{137, 80, 78, 71, 13, 10, 26, 10};
  if (d.size() >= 24 && std::equal(signature.begin(), signature.end(), d.begin()) &&
      d[12] == 'I' && d[13] == 'H' && d[14] == 'D' && d[15] == 'R') {
    auto u32 = [&](std::size_t at) {
      return (std::uint64_t{d[at]} << 24) | (std::uint64_t{d[at+1]} << 16) |
             (std::uint64_t{d[at+2]} << 8) | d[at+3];
    };
    return {u32(16), u32(20)};
  }
  if (d.size() >= 4 && d[0] == 255 && d[1] == 216) {
    std::size_t p = 2;
    while (p + 3 < d.size()) {
      if (d[p++] != 255) break;
      while (p < d.size() && d[p] == 255) ++p;
      if (p >= d.size()) break;
      unsigned marker = d[p++];
      if (marker == 217 || marker == 218) break;
      if (marker == 1 || (marker >= 208 && marker <= 215)) continue;
      if (p + 1 >= d.size()) break;
      std::size_t length = (std::size_t{d[p]} << 8) | d[p+1];
      if (length < 2 || length > d.size() - p) break;
      if ((marker >= 192 && marker <= 195) || (marker >= 197 && marker <= 199) ||
          (marker >= 201 && marker <= 203) || (marker >= 205 && marker <= 207)) {
        if (length < 8) break;
        return {(std::uint64_t{d[p+5]} << 8) | d[p+6], (std::uint64_t{d[p+3]} << 8) | d[p+4]};
      }
      p += length;
    }
  }
  throw std::runtime_error("corpus accepts PNG/JPEG with readable dimensions only");
}
void CheckImage(const std::vector<unsigned char>& data, std::size_t limit) {
  const auto [width, height] = Dimensions(data);
  if (!width || !height || width > limit || height > limit || width * height > limit)
    throw std::runtime_error("source pixel limit exceeded");
}
}

struct BackendServer::Impl {
  enum class Kind { Accept, Done, Finish, Ready };
  struct Call;
  struct Tag { Call* call; Kind kind; };
  struct Call {
    grpc::ServerContext context;
    Request request;
    Reply reply;
    grpc::ServerAsyncResponseWriter<Reply> writer{&context};
    Tag accept{this, Kind::Accept}, done{this, Kind::Done}, finish{this, Kind::Finish};
    Tag ready{this, Kind::Ready};
    grpc::Alarm result_alarm;
    std::mutex result_mutex;
    grpc::Status result_status;
    std::atomic<bool> cancelled{false};
    bool accepted = false, notified = false, finished = false;
  };
  BackendConfig config;
  LruCache cache;
  thumbnail::v1::ReplicaService::AsyncService service;
  std::unique_ptr<grpc::ServerCompletionQueue> cq;
  std::unique_ptr<grpc::Server> server;
  std::unordered_map<Call*, std::shared_ptr<Call>> calls;
  std::unordered_map<std::string, std::filesystem::path> images;
  std::mutex work_mutex;
  std::condition_variable work_cv;
  std::deque<std::shared_ptr<Call>> work;
  std::vector<std::thread> workers;
  std::thread poller;
  std::mutex drain_mutex;
  std::condition_variable drain_cv;
  std::size_t live_calls = 0;
  std::atomic<bool> stopping{false};
  bool workers_stop = false, listener = false;
  int port = 0;

  explicit Impl(BackendConfig c) : config(std::move(c)), cache(config.cache_bytes, config.cache_entries) {
    Validate(config);
    std::ifstream manifest(config.manifest);
    if (!manifest) throw std::runtime_error("cannot open corpus manifest");
    auto json = nlohmann::json::parse(manifest);
    if (!json.is_object() || json.size() != 1 || !json.contains("images") || !json["images"].is_array())
      throw std::runtime_error("manifest must contain only an images array");
    auto base = std::filesystem::canonical(config.manifest.parent_path().empty() ? "." : config.manifest.parent_path());
    if (json["images"].size() > 10000) throw std::runtime_error("manifest too large");
    for (const auto& image : json["images"]) {
      if (!image.is_object() || image.size() != 3) throw std::runtime_error("invalid manifest entry");
      Request r;
      r.set_image_id(image.at("id").get<std::string>());
      r.set_image_version(image.at("version").get<std::string>());
      r.set_width(1); r.set_height(1); r.set_output_format(thumbnail::v1::PNG);
      if (!ValidateRequest(r).ok()) throw std::runtime_error("invalid manifest ID/version");
      auto relative = std::filesystem::path(image.at("file").get<std::string>());
      if (relative.is_absolute()) throw std::runtime_error("manifest paths must be relative");
      auto path = std::filesystem::canonical(base / relative);
      auto inside = path.lexically_relative(base);
      if (inside.empty() || *inside.begin() == "..") throw std::runtime_error("manifest path escapes corpus");
      auto data = ReadImage(path, config.max_source_bytes);
      CheckImage(data, config.max_source_pixels);
      if (!images.emplace(ManifestKey(r.image_id(), r.image_version()), path).second)
        throw std::runtime_error("duplicate manifest ID/version");
    }
    grpc::EnableDefaultHealthCheckService(true);
    grpc::ServerBuilder builder;
    builder.AddListeningPort(config.listen, grpc::InsecureServerCredentials(), &port);
    builder.SetMaxReceiveMessageSize(static_cast<int>(config.max_request_bytes));
    builder.SetMaxSendMessageSize(static_cast<int>(config.max_response_bytes + 64));
    builder.RegisterService(&service);
    cq = builder.AddCompletionQueue();
    server = builder.BuildAndStart();
    if (!server || !port) throw std::runtime_error("cannot bind backend listener");
    server->GetHealthCheckService()->SetServingStatus(true);
    for (std::size_t i = 0; i < config.workers; ++i) workers.emplace_back([this] { Worker(); });
    Listen();
    poller = std::thread([this] { Poll(); });
  }
  void Listen() {
    if (stopping || listener || calls.size() >= config.workers + config.max_pending + 1) return;
    auto call = std::make_shared<Call>();
    calls.emplace(call.get(), call);
    UpdateDrain();
    listener = true;
    call->context.AsyncNotifyWhenDone(&call->done);
    service.RequestGetThumbnail(&call->context, &call->request, &call->writer, cq.get(), cq.get(), &call->accept);
  }
  void UpdateDrain() {
    { std::lock_guard lock(drain_mutex); live_calls = calls.size(); }
    drain_cv.notify_all();
  }
  bool Cancelled(const Call& call) const {
    return call.cancelled || std::chrono::system_clock::now() >= call.context.deadline() || stopping;
  }
  struct Fault { Millis delay, generation_delay; bool unavailable; };
  Fault Faults() const {
    Fault fault{config.test_delay, config.test_generation_delay, config.test_unavailable};
    if (!config.test_control_file.empty()) {
      if (std::filesystem::file_size(config.test_control_file) > 4096) throw std::runtime_error("fault control too large");
      std::ifstream stream(config.test_control_file);
      auto value = nlohmann::json::parse(stream);
      if (!value.is_object()) throw std::runtime_error("fault control must be an object");
      for (const auto& [key, item] : value.items()) {
        (void)item;
        if (key != "delay_ms" && key != "generation_delay_ms" && key != "unavailable")
          throw std::runtime_error("unknown fault control field");
      }
      auto delay = value.value("delay_ms", static_cast<int>(fault.delay.count()));
      auto generation = value.value("generation_delay_ms", static_cast<int>(fault.generation_delay.count()));
      if (delay < 0 || delay > 10000 || generation < 0 || generation > 10000) throw std::runtime_error("invalid fault delay");
      fault.delay = Millis{delay}; fault.generation_delay = Millis{generation};
      fault.unavailable = value.value("unavailable", fault.unavailable);
    }
    return fault;
  }
  bool Delay(Call& call, Millis remaining) const {
    while (remaining > Millis::zero()) {
      const auto duration = std::min(remaining, Millis{2});
      std::this_thread::sleep_for(duration); remaining -= duration;
      if (Cancelled(call)) return false;
    }
    return !Cancelled(call);
  }
  grpc::Status Generate(Call& call) {
    if (Cancelled(call)) return {grpc::StatusCode::CANCELLED, "request no longer live"};
    auto valid = ValidateRequest(call.request);
    if (!valid.ok()) return valid;
    const auto fault = Faults();
    if (fault.unavailable) return {grpc::StatusCode::UNAVAILABLE, "injected failure"};
    if (!Delay(call, fault.delay)) return {grpc::StatusCode::CANCELLED, "cancelled during test delay"};
    const auto key = CacheKey(call.request);
    if (auto cached = cache.Get(key)) {
      call.reply.set_encoded_image(std::move(*cached));
      call.reply.set_cache_result(thumbnail::v1::HIT);
      return grpc::Status::OK;
    }
    auto source = images.find(ManifestKey(call.request.image_id(), call.request.image_version()));
    if (source == images.end()) return {grpc::StatusCode::NOT_FOUND, "unknown image/version"};
    if (!Delay(call, fault.generation_delay)) return {grpc::StatusCode::CANCELLED, "cancelled during generation delay"};
    auto bytes = ReadImage(source->second, config.max_source_bytes);
    CheckImage(bytes, config.max_source_pixels);
    if (Cancelled(call)) return {grpc::StatusCode::CANCELLED, "cancelled before decode"};
    auto image = cv::imdecode(bytes, cv::IMREAD_COLOR | cv::IMREAD_IGNORE_ORIENTATION);
    if (image.empty()) return {grpc::StatusCode::INTERNAL, "cannot decode corpus image"};
    if (Cancelled(call)) return {grpc::StatusCode::CANCELLED, "cancelled before resize"};
    cv::Mat resized;
    cv::resize(image, resized, cv::Size(call.request.width(), call.request.height()), 0, 0, cv::INTER_AREA);
    if (Cancelled(call)) return {grpc::StatusCode::CANCELLED, "cancelled before encode"};
    std::vector<unsigned char> result;
    const bool jpeg = call.request.output_format() == thumbnail::v1::JPEG;
    if (!cv::imencode(jpeg ? ".jpg" : ".png", resized, result,
                     jpeg ? std::vector<int>{cv::IMWRITE_JPEG_QUALITY, 85} : std::vector<int>{cv::IMWRITE_PNG_COMPRESSION, 3}))
      return {grpc::StatusCode::INTERNAL, "encoding failed"};
    if (result.size() > config.max_response_bytes)
      return {grpc::StatusCode::RESOURCE_EXHAUSTED, "encoded response exceeds limit"};
    if (Cancelled(call)) return {grpc::StatusCode::CANCELLED, "cancelled before cache insertion"};
    std::string encoded(reinterpret_cast<const char*>(result.data()), result.size());
    const bool inserted = cache.Put(key, encoded);
    call.reply.set_encoded_image(std::move(encoded));
    call.reply.set_cache_result(inserted ? thumbnail::v1::GENERATED_AND_CACHED : thumbnail::v1::GENERATED_NOT_CACHED);
    return grpc::Status::OK;
  }
  void Worker() {
    for (;;) {
      std::shared_ptr<Call> call;
      {
        std::unique_lock lock(work_mutex);
        work_cv.wait(lock, [&] { return workers_stop || !work.empty(); });
        if (work.empty()) return;
        call = std::move(work.front()); work.pop_front();
      }
      grpc::Status status;
      try { status = Generate(*call); }
      catch (const std::exception&) { status = {grpc::StatusCode::INTERNAL, "image generation failed"}; }
      // Publish results with an explicit C++ happens-before edge. All gRPC
      // response operations and their completions stay on the CQ owner thread.
      { std::lock_guard lock(call->result_mutex); call->result_status = std::move(status); }
      call->result_alarm.Set(cq.get(), std::chrono::system_clock::now(), &call->ready);
    }
  }
  void Poll() {
    void* raw; bool ok;
    while (cq->Next(&raw, &ok)) {
      const auto tag = *static_cast<Tag*>(raw);
      auto it = calls.find(tag.call);
      if (it == calls.end()) std::terminate();
      auto call = it->second;
      if (tag.kind == Kind::Accept) {
        listener = false;
        if (!ok) { calls.erase(it); UpdateDrain(); continue; }
        call->accepted = true;
        bool rejected = false;
        {
          std::lock_guard lock(work_mutex);
          if (stopping || work.size() >= config.max_pending) rejected = true;
          else work.push_back(call);
        }
        if (rejected) call->writer.Finish(call->reply,
            {stopping ? grpc::StatusCode::UNAVAILABLE : grpc::StatusCode::RESOURCE_EXHAUSTED, "backend work queue full"}, &call->finish);
        else work_cv.notify_one();
      } else if (tag.kind == Kind::Done) {
        call->cancelled = call->context.IsCancelled();
        call->notified = true;
      } else if (tag.kind == Kind::Ready) {
        std::lock_guard lock(call->result_mutex);
        call->writer.Finish(call->reply, call->result_status, &call->finish);
      } else call->finished = true;
      if (call->accepted && call->notified && call->finished) { calls.erase(call.get()); UpdateDrain(); }
      Listen();
    }
  }
  void Stop() {
    if (stopping.exchange(true)) return;
    server->GetHealthCheckService()->SetServingStatus(false);
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    { std::lock_guard lock(work_mutex); workers_stop = true; }
    work_cv.notify_all();
    for (auto& worker : workers) worker.join();
    // Ready events may still need to start a Finish operation. Keep the CQ open
    // until every request has completed its response and cancellation tags.
    { std::unique_lock lock(drain_mutex); drain_cv.wait(lock, [&] { return live_calls == 0; }); }
    cq->Shutdown();
    poller.join();
  }
};
BackendServer::BackendServer(BackendConfig config) : impl_(std::make_unique<Impl>(std::move(config))) {}
BackendServer::~BackendServer() { Stop(); }
std::string BackendServer::address() const {
  auto colon = impl_->config.listen.rfind(':');
  return impl_->config.listen.substr(0, colon + 1) + std::to_string(impl_->port);
}
void BackendServer::Stop() { if (impl_) impl_->Stop(); }
}  // namespace rpc

