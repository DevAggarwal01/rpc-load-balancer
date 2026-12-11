#include "proxy/transport/proxy.h"
#include "common/metrics.h"
#include "common/logger.h"
#include "common/request.h"
#include "health.grpc.pb.h"
#include "thumbnail.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <random>
#include <thread>
#include <unordered_map>

namespace rpc {
namespace {
using Request = thumbnail::v1::ThumbnailRequest;
using Reply = thumbnail::v1::ThumbnailReply;
using BackendReply = thumbnail::v1::BackendReply;
ProxyConfig Normalize(ProxyConfig config) {
  Validate(config);
  config.scheduler.replicas.clear();
  for (const auto& r : config.upstreams) config.scheduler.replicas.push_back({r.id, r.concurrency});
  return config;
}
std::vector<std::string> Ids(const ProxyConfig& config) {
  std::vector<std::string> ids;
  for (const auto& r : config.upstreams) ids.push_back(r.id);
  return ids;
}
double Seconds(Time begin, Time end) { return std::chrono::duration<double>(end - begin).count(); }
}
struct ProxyServer::Impl {
  enum class Kind { Accept, Done, Finish, Upstream, Probe };
  struct Tag { Kind kind; void* owner; };
  struct Call {
    explicit Call(RequestId value) : id(value) {}
    RequestId id;
    grpc::ServerContext context;
    Request request;
    Reply reply;
    grpc::ServerAsyncResponseWriter<Reply> writer{&context};
    grpc::ClientContext upstream_context;
    BackendReply backend_reply;
    grpc::Status upstream_status;
    std::unique_ptr<grpc::ClientAsyncResponseReader<BackendReply>> reader;
    Tag accept{Kind::Accept, this}, done{Kind::Done, this}, finish{Kind::Finish, this}, upstream{Kind::Upstream, this};
    Time arrived{}, deadline{}, started{};
    std::size_t replica = 0;
    bool accepted = false, admitted = false, notified = false, finish_started = false;
    bool finish_done = false, upstream_started = false, upstream_done = false;
    bool cancelled = false;
  };
  struct Probe {
    explicit Probe(std::size_t value) : index(value) {}
    std::size_t index;
    std::unique_ptr<grpc::health::v1::Health::Stub> stub;
    std::unique_ptr<grpc::ClientContext> context;
    grpc::health::v1::HealthCheckResponse reply;
    grpc::Status status;
    std::unique_ptr<grpc::ClientAsyncResponseReader<grpc::health::v1::HealthCheckResponse>> reader;
    Tag tag{Kind::Probe, this};
    Time next{};
    bool active = false;
  };
  ProxyConfig config;
  Scheduler scheduler;
  Metrics metrics;
  EventLogger logger;
  thumbnail::v1::ThumbnailService::AsyncService service;
  std::unique_ptr<grpc::ServerCompletionQueue> cq;
  std::unique_ptr<grpc::Server> server;
  std::vector<std::unique_ptr<thumbnail::v1::ReplicaService::Stub>> stubs;
  std::vector<std::unique_ptr<Probe>> probes;
  std::unordered_map<RequestId, std::unique_ptr<Call>> calls;
  std::thread poller;
  std::mutex drain_mutex;
  std::condition_variable drain_cv;
  std::size_t live_calls = 0;
  std::atomic<bool> stopping{false}, ready{false};
  std::mt19937 random{12345};
  RequestId next_id = 1;
  std::size_t admitted_count = 0;
  bool listener = false, shutdown_applied = false;
  std::vector<int> previous_health;
  std::uint64_t finish_count = 0, dispatch_count = 0;
  int port = 0;

  explicit Impl(ProxyConfig c) : config(Normalize(std::move(c))), scheduler(config.scheduler), metrics(config.metrics, Ids(config)) {
    grpc::EnableDefaultHealthCheckService(true);
    grpc::ServerBuilder builder;
    builder.AddListeningPort(config.listen, grpc::InsecureServerCredentials(), &port);
    builder.SetMaxReceiveMessageSize(static_cast<int>(config.max_request_bytes));
    builder.SetMaxSendMessageSize(static_cast<int>(config.max_response_bytes + 64));
    builder.RegisterService(&service);
    cq = builder.AddCompletionQueue();
    server = builder.BuildAndStart();
    if (!server || !port) throw std::runtime_error("cannot bind proxy listener");
    server->GetHealthCheckService()->SetServingStatus(false);
    grpc::ChannelArguments args;
    args.SetMaxReceiveMessageSize(static_cast<int>(config.max_response_bytes + 64));
    args.SetMaxSendMessageSize(static_cast<int>(config.max_request_bytes));
    args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    for (std::size_t i = 0; i < config.upstreams.size(); ++i) {
      auto channel = grpc::CreateCustomChannel(config.upstreams[i].address, grpc::InsecureChannelCredentials(), args);
      stubs.push_back(thumbnail::v1::ReplicaService::NewStub(channel));
      auto probe = std::make_unique<Probe>(i);
      probe->stub = grpc::health::v1::Health::NewStub(channel);
      probes.push_back(std::move(probe));
    }
    Listen();
    poller = std::thread([this] { Poll(); });
  }
  void Listen() {
    // One extra record is reserved for accepting/rejecting overload. Stop accepting
    // until a record is cleaned up rather than accumulating rejection responses.
    if (stopping || listener || calls.size() >= config.max_records() + 1) return;
    auto call = std::make_unique<Call>(next_id++);
    auto* raw = call.get();
    calls.emplace(raw->id, std::move(call));
    UpdateDrain();
    listener = true;
    raw->context.AsyncNotifyWhenDone(&raw->done);
    service.RequestGetThumbnail(&raw->context, &raw->request, &raw->writer, cq.get(), cq.get(), &raw->accept);
  }
  void UpdateDrain() {
    { std::lock_guard lock(drain_mutex); live_calls = calls.size(); }
    drain_cv.notify_all();
  }
  void Finish(Call& call, grpc::Status status, const std::string& reason, Time now) {
    if (call.finish_started) return;
    call.finish_started = true;
    metrics.Finish(status.error_code(), reason, Seconds(call.arrived, now));
    if (++finish_count % 100 == 1 && !status.ok())
      logger.Write({{"event", "request_failed"}, {"request_id", call.id}, {"status", status.error_code()}, {"reason", reason}});
    call.writer.Finish(call.reply, status, &call.finish);
  }
  void Accept(Call& call, bool ok, Time now) {
    listener = false;
    if (!ok) { calls.erase(call.id); UpdateDrain(); return; }
    call.accepted = true;
    call.arrived = now;
    const auto system_now = std::chrono::system_clock::now();
    const auto caller_deadline = call.context.deadline();
    const auto timeout = caller_deadline == std::chrono::system_clock::time_point::max()
        ? config.default_timeout : config.max_lifetime;
    const auto effective = std::min(caller_deadline, system_now + timeout);
    call.deadline = now + std::chrono::duration_cast<Time::duration>(effective - system_now);
    auto valid = ValidateRequest(call.request);
    if (!valid.ok()) { Finish(call, valid, "invalid_request", now); return; }
    if (call.deadline <= now) { Finish(call, {grpc::StatusCode::DEADLINE_EXCEEDED, "deadline"}, "deadline", now); return; }
    if (call.cancelled) { Finish(call, {grpc::StatusCode::CANCELLED, "client cancelled"}, "client_cancelled", now); return; }
    if (!scheduler.ready()) { Finish(call, {grpc::StatusCode::UNAVAILABLE, "no healthy replica"}, "no_healthy_replica", now); return; }
    if (admitted_count >= config.max_records()) {
      Finish(call, {grpc::StatusCode::RESOURCE_EXHAUSTED, "live request record limit"}, "record_limit", now);
      return;
    }
    ++admitted_count; call.admitted = true;
    scheduler.Arrive(call.id, call.request.ByteSizeLong(), call.deadline, now, CacheKey(call.request));
  }
  void Actions(Time now) {
    // A synchronous start failure can generate another scheduler action batch.
    for (;;) {
      auto actions = scheduler.TakeActions();
      if (actions.empty()) break;
      for (const auto& action : actions) {
        auto it = calls.find(action.id);
        if (it == calls.end()) std::terminate();
        auto& call = *it->second;
        if (action.kind == ActionKind::Dispatch) {
          // A scheduler turn can consume time after the event timestamp. Use
          // the actual send time so upstream never receives a renewed budget.
          const auto dispatch_now = std::chrono::steady_clock::now();
          if (call.deadline <= dispatch_now) {
            scheduler.Complete(call.id, Code::Deadline, dispatch_now);
            continue;
          }
          call.replica = action.replica;
          call.started = dispatch_now;
          const auto remaining = call.deadline - dispatch_now;
          call.upstream_context.set_deadline(std::chrono::system_clock::now() + remaining);
          call.context.AddTrailingMetadata("x-replica-id", config.upstreams[action.replica].id);
          call.context.AddTrailingMetadata("x-proxy-queue-us", std::to_string(static_cast<long long>(Seconds(call.arrived, dispatch_now) * 1000000)));
          call.context.AddTrailingMetadata("x-affinity-wait-us", std::to_string(static_cast<long long>(action.affinity_wait_ms * 1000)));
          call.reader = stubs[action.replica]->AsyncGetThumbnail(&call.upstream_context, call.request, cq.get());
          if (!call.reader) {
            scheduler.Complete(call.id, Code::Internal, now);
            continue;
          }
          call.upstream_started = true;
          metrics.Dispatch(action.replica, Seconds(call.arrived, dispatch_now), action.affinity_wait_ms / 1000);
          if (++dispatch_count % 100 == 1)
            logger.Write({{"event", "dispatch"}, {"request_id", call.id}, {"replica", config.upstreams[action.replica].id},
                {"policy", static_cast<int>(config.scheduler.policy)}, {"queue_ms", Seconds(call.arrived, dispatch_now) * 1000},
                {"reason", action.reason}, {"expected_ms", action.expected_ms}});
          call.reader->Finish(&call.backend_reply, &call.upstream_status, &call.upstream);
        } else if (action.kind == ActionKind::CancelUpstream) {
          if (call.upstream_started && !call.upstream_done) call.upstream_context.TryCancel();
        } else {
          grpc::Status status(static_cast<grpc::StatusCode>(action.code), action.reason);
          if (action.code == Code::Ok) status = grpc::Status::OK;
          else if (action.reason == "upstream_status") status = call.upstream_status;
          Finish(call, status, action.reason, now);
        }
      }
    }
  }
  void Cleanup(RequestId id) {
    auto it = calls.find(id);
    if (it == calls.end()) return;
    const auto& call = *it->second;
    if (call.accepted && call.notified && call.finish_done && (!call.upstream_started || call.upstream_done)) {
      if (call.admitted) --admitted_count;
      calls.erase(it);
      UpdateDrain();
    }
  }
  void ProbeResult(Probe& probe, Time now) {
    probe.active = false;
    const bool serving = probe.status.ok() && probe.reply.status() == grpc::health::v1::HealthCheckResponse::SERVING;
    scheduler.Probe(probe.index, serving, probe.status.ok() && !serving, now);
    std::uniform_int_distribution<int> jitter(-100, 100);
    probe.next = now + config.probe_interval + Millis{config.probe_interval.count() * jitter(random) / 1000};
    probe.reader.reset(); probe.context.reset();
  }
  void Tick(Time now) {
    if (stopping && !shutdown_applied) { scheduler.Shutdown(now); shutdown_applied = true; }
    scheduler.Tick(now);
    for (auto& probe : probes) {
      if (stopping || probe->active || now < probe->next) continue;
      probe->active = true;
      probe->context = std::make_unique<grpc::ClientContext>();
      probe->context->set_deadline(std::chrono::system_clock::now() + config.probe_timeout);
      probe->reply.Clear();
      grpc::health::v1::HealthCheckRequest request;
      probe->reader = probe->stub->AsyncCheck(probe->context.get(), request, cq.get());
      probe->reader->Finish(&probe->reply, &probe->status, &probe->tag);
    }
    const bool current = !stopping && scheduler.ready();
    if (ready.exchange(current) != current) server->GetHealthCheckService()->SetServingStatus(current);
    Actions(now);
  }
  void Poll() {
    auto last_tick = std::chrono::steady_clock::now();
    auto last_metrics = last_tick;
    for (;;) {
      void* raw = nullptr; bool ok = false;
      auto result = cq->AsyncNext(&raw, &ok, std::chrono::system_clock::now() + Millis{1});
      if (result == grpc::CompletionQueue::SHUTDOWN) break;
      const auto now = std::chrono::steady_clock::now();
      if (result == grpc::CompletionQueue::GOT_EVENT) {
        auto tag = *static_cast<Tag*>(raw);
        if (tag.kind == Kind::Probe) ProbeResult(*static_cast<Probe*>(tag.owner), now);
        else {
          auto& call = *static_cast<Call*>(tag.owner);
          const auto id = call.id;
          switch (tag.kind) {
            case Kind::Accept: Accept(call, ok, now); break;
            case Kind::Done:
              call.notified = true; call.cancelled = call.context.IsCancelled();
              if (call.cancelled && call.admitted) scheduler.Cancel(id, now);
              break;
            case Kind::Finish: call.finish_done = true; break;
            case Kind::Upstream: {
              call.upstream_done = true;
              if (!ok) call.upstream_status = {grpc::StatusCode::UNAVAILABLE, "upstream completion failed"};
              if (call.backend_reply.encoded_image().size() > config.max_response_bytes)
                call.upstream_status = {grpc::StatusCode::RESOURCE_EXHAUSTED, "encoded response exceeds limit"};
              if (!call.finish_started && call.upstream_status.ok())
                call.reply.mutable_encoded_image()->swap(*call.backend_reply.mutable_encoded_image());
              if (!call.finish_started)
                call.context.AddTrailingMetadata("x-cache-result", std::to_string(call.backend_reply.cache_result()));
              metrics.Upstream(call.replica, Seconds(call.started, now), call.upstream_status.ok() ? call.backend_reply.cache_result() : 0);
              scheduler.Complete(id, static_cast<Code>(call.upstream_status.error_code()), now,
                  static_cast<CacheOutcome>(call.backend_reply.cache_result()));
              break;
            }
            default: break;
          }
          Actions(now);
          Cleanup(id);
        }
      }
      Tick(now);
      Listen();
      if (now - last_metrics >= Millis{10}) {
        std::vector<std::size_t> active; std::vector<int> health;
        for (const auto& r : scheduler.replicas()) { active.push_back(r.active); health.push_back(static_cast<int>(r.health)); }
        if (previous_health.size() != health.size()) previous_health.assign(health.size(), -1);
        for (std::size_t i = 0; i < health.size(); ++i)
          if (health[i] != previous_health[i])
            logger.Write({{"event", "replica_health"}, {"replica", config.upstreams[i].id}, {"state", health[i]}});
        previous_health = health;
        metrics.State(scheduler.pending(), calls.size(), ready, active, health);
        metrics.DroppedLogs(logger.dropped());
        metrics.Affinity(scheduler.stats(), scheduler.hint_keys(), scheduler.fills(), scheduler.hint_evictions());
        metrics.Loop(Seconds(last_tick, now));
        last_metrics = now;
      }
      last_tick = now;
    }
  }
  void Stop() {
    if (stopping.exchange(true)) return;
    ready = false;
    server->GetHealthCheckService()->SetServingStatus(false);
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    { std::unique_lock lock(drain_mutex); drain_cv.wait(lock, [&] { return live_calls == 0; }); }
    cq->Shutdown();
    poller.join();
  }
};
ProxyServer::ProxyServer(ProxyConfig config) : impl_(std::make_unique<Impl>(std::move(config))) {}
ProxyServer::~ProxyServer() { Stop(); }
std::string ProxyServer::address() const {
  return impl_->config.listen.substr(0, impl_->config.listen.rfind(':') + 1) + std::to_string(impl_->port);
}
bool ProxyServer::ready() const { return !impl_->stopping && impl_->ready.load(); }
void ProxyServer::Stop() { if (impl_) impl_->Stop(); }
}  // namespace rpc

