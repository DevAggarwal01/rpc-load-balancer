#include "proxy/scheduler/scheduler.h"
#include <gtest/gtest.h>
#include <algorithm>
#include <random>
#include <set>

namespace rpc {
namespace {
class SchedulerTest : public testing::Test {
 protected:
  Time now{};
  SchedulerConfig Config(std::size_t replicas = 2, std::size_t concurrency = 1) {
    SchedulerConfig config;
    config.recovery_step = Millis{10};
    for (std::size_t i = 0; i < replicas; ++i) config.replicas.push_back({std::to_string(i), concurrency});
    return config;
  }
  void Healthy(Scheduler& scheduler) {
    for (std::size_t i = 0; i < scheduler.replicas().size(); ++i) {
      scheduler.Probe(i, true, false, now); scheduler.Probe(i, true, false, now);
    }
    now += Millis{100}; scheduler.Tick(now); scheduler.TakeActions();
  }
  void Arrive(Scheduler& s, RequestId id, Millis lifetime = Millis{2000}, std::size_t bytes = 10) {
    s.Arrive(id, bytes, now + lifetime, now); s.CheckInvariants();
  }
};
TEST_F(SchedulerTest, StartingRejectsThenTwoProbesEnableTraffic) {
  Scheduler s(Config()); Arrive(s, 1);
  ASSERT_EQ(s.TakeActions().at(0).code, Code::Unavailable);
  s.Probe(0, true, false, now); EXPECT_FALSE(s.ready());
  s.Probe(0, true, false, now); EXPECT_TRUE(s.ready());
  Arrive(s, 2); EXPECT_EQ(s.TakeActions().at(0).kind, ActionKind::Dispatch);
}
TEST_F(SchedulerTest, FifoAndRotationKeepOtherReplicasMoving) {
  Scheduler s(Config()); Healthy(s);
  Arrive(s, 1); Arrive(s, 2); Arrive(s, 3); Arrive(s, 4);
  auto a = s.TakeActions(); ASSERT_EQ(a.size(), 2); EXPECT_EQ(a[0].replica, 0); EXPECT_EQ(a[1].replica, 1);
  s.Complete(2, Code::Ok, now + Millis{1}); s.CheckInvariants();
  a = s.TakeActions(); ASSERT_EQ(a.size(), 2); EXPECT_EQ(a[1].id, 3); EXPECT_EQ(a[1].replica, 1);
  EXPECT_EQ(s.replicas()[0].active, 1); EXPECT_EQ(s.pending(), 1);
}
TEST_F(SchedulerTest, CountAndByteLimitsRejectNewArrivals) {
  auto c = Config(1); c.max_pending = 1; c.max_pending_bytes = 10;
  Scheduler s(c); Healthy(s); Arrive(s, 1); Arrive(s, 2); Arrive(s, 3);
  auto a = s.TakeActions(); ASSERT_EQ(a.size(), 2); EXPECT_EQ(a.back().code, Code::Exhausted);
  EXPECT_EQ(s.pending_bytes(), 10);
  s.Cancel(2, now); s.TakeActions(); Arrive(s, 4, Millis{2000}, 11);
  EXPECT_EQ(s.TakeActions().at(0).code, Code::Exhausted); s.CheckInvariants();
}
TEST_F(SchedulerTest, ActiveCancellationHoldsSlotUntilCompletion) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); Arrive(s, 2); s.TakeActions();
  s.Cancel(1, now); s.Cancel(1, now);
  auto a = s.TakeActions(); ASSERT_EQ(a.size(), 2); EXPECT_EQ(a[0].kind, ActionKind::CancelUpstream);
  EXPECT_EQ(s.active(), 1); EXPECT_EQ(s.pending(), 1);
  s.Complete(1, Code::Cancelled, now); s.CheckInvariants();
  a = s.TakeActions(); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].kind, ActionKind::Dispatch); EXPECT_EQ(a[0].id, 2);
  s.Complete(1, Code::Ok, now); EXPECT_TRUE(s.TakeActions().empty()); s.CheckInvariants();
}
TEST_F(SchedulerTest, CancelledQueuedCallIsNeverDispatched) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); Arrive(s, 2); s.TakeActions();
  s.Cancel(2, now); s.Complete(1, Code::Ok, now);
  auto a = s.TakeActions(); ASSERT_EQ(a.size(), 2);
  EXPECT_TRUE(std::all_of(a.begin(), a.end(), [](auto x) { return x.kind == ActionKind::Finish; }));
  s.CheckInvariants();
}
TEST_F(SchedulerTest, ExactDeadlineWinsOverQueueResidence) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); Arrive(s, 2, Millis{100}); s.TakeActions();
  now += Millis{100}; s.Tick(now);
  auto a = s.TakeActions(); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].code, Code::Deadline);
  s.CheckInvariants();
}
TEST_F(SchedulerTest, QueueResidenceExpiresWithoutNewEvents) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); Arrive(s, 2); s.TakeActions();
  s.Tick(now + Millis{100}); auto a = s.TakeActions(); ASSERT_EQ(a.size(), 1);
  EXPECT_EQ(a[0].reason, "queue_timeout"); EXPECT_EQ(s.pending(), 0); s.CheckInvariants();
}
TEST_F(SchedulerTest, ActiveDeadlineCancelsWithoutFreeingSlot) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1, Millis{10}); s.TakeActions();
  s.Tick(now + Millis{10}); auto a = s.TakeActions(); ASSERT_EQ(a.size(), 2);
  EXPECT_EQ(a[1].code, Code::Deadline); EXPECT_EQ(s.active(), 1);
  s.Complete(1, Code::Ok, now + Millis{11}); EXPECT_TRUE(s.TakeActions().empty()); EXPECT_EQ(s.active(), 0);
}
TEST_F(SchedulerTest, CompletionAndCancellationAtDeadlineCannotReportSuccess) {
  Scheduler s(Config()); Healthy(s); Arrive(s, 1, Millis{10}); Arrive(s, 2, Millis{10}); s.TakeActions();
  now += Millis{10}; s.Complete(1, Code::Ok, now); s.Cancel(2, now);
  auto a = s.TakeActions();
  std::size_t finishes = 0;
  for (const auto& action : a) {
    if (action.kind == ActionKind::Finish) { EXPECT_EQ(action.code, Code::Deadline); ++finishes; }
  }
  EXPECT_EQ(finishes, 2); EXPECT_EQ(s.active(), 1); s.CheckInvariants();
}
TEST_F(SchedulerTest, EjectionDoesNotReleaseSlotsAndLateCompletionIsSafe) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); Arrive(s, 2); s.TakeActions();
  s.Probe(0, false, true, now); EXPECT_FALSE(s.ready()); EXPECT_EQ(s.active(), 1);
  auto a = s.TakeActions(); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].id, 2); EXPECT_EQ(a[0].code, Code::Unavailable);
  s.Complete(1, Code::Ok, now); s.CheckInvariants(); EXPECT_EQ(s.active(), 0);
}
TEST_F(SchedulerTest, RecoveryRampsAndProbeFailureImmediatelyAbortsRecovery) {
  Scheduler s(Config(1, 4));
  s.Probe(0, true, false, now); s.Probe(0, true, false, now);
  EXPECT_EQ(s.replicas()[0].effective_limit, 1);
  s.Tick(now + Millis{10}); EXPECT_EQ(s.replicas()[0].effective_limit, 2);
  s.Probe(0, false, false, now + Millis{11}); EXPECT_EQ(s.replicas()[0].health, Health::Unhealthy);
  s.Probe(0, true, false, now + Millis{12}); s.Probe(0, true, false, now + Millis{13});
  s.Tick(now + Millis{43}); EXPECT_EQ(s.replicas()[0].health, Health::Healthy);
  EXPECT_EQ(s.replicas()[0].effective_limit, 4); s.CheckInvariants();
}
TEST_F(SchedulerTest, OnlyConsecutiveTransportFailuresEject) {
  Scheduler s(Config(1)); Healthy(s);
  for (RequestId i = 1; i <= 2; ++i) { Arrive(s, i); s.Complete(i, Code::Unavailable, now); }
  EXPECT_TRUE(s.ready());
  Arrive(s, 3); s.Complete(3, Code::NotFound, now);
  for (RequestId i = 4; i <= 6; ++i) { Arrive(s, i); s.Complete(i, Code::Unavailable, now); }
  EXPECT_FALSE(s.ready()); s.CheckInvariants();
}
TEST_F(SchedulerTest, ShutdownFailsQueuedAndDrainsActive) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); Arrive(s, 2); s.TakeActions();
  s.Shutdown(now); auto a = s.TakeActions(); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].id, 2);
  EXPECT_EQ(s.active(), 1); EXPECT_FALSE(s.ready());
  s.Complete(1, Code::Ok, now); EXPECT_EQ(s.TakeActions().at(0).code, Code::Ok); s.CheckInvariants();
}
TEST_F(SchedulerTest, StartupFailureReturnsItsSlot) {
  Scheduler s(Config(1)); Healthy(s); Arrive(s, 1); s.TakeActions();
  s.Complete(1, Code::Internal, now); Arrive(s, 2); s.CheckInvariants();
  auto a = s.TakeActions(); EXPECT_EQ(a.back().kind, ActionKind::Dispatch); EXPECT_EQ(s.active(), 1);
}
TEST_F(SchedulerTest, EwmaFavorsFasterReplicaAndStillExplores) {
  auto c = Config(); c.policy = Policy::Ewma; Scheduler s(c); Healthy(s);
  std::size_t fast = 0, slow = 0;
  for (RequestId i = 1; i <= 200; ++i) {
    Arrive(s, i); auto a = s.TakeActions(); ASSERT_EQ(a.size(), 1);
    if (i > 30) { if (a[0].replica == 0) ++fast; else ++slow; }
    now += Millis{a[0].replica == 0 ? 1 : 80}; s.Complete(i, Code::Ok, now); s.TakeActions();
  }
  EXPECT_GT(fast, slow * 4); EXPECT_GT(slow, 0); s.CheckInvariants();
}
TEST_F(SchedulerTest, RandomizedEventOrderPreservesAllInvariants) {
  auto c = Config(4, 4); c.max_pending = 32; Scheduler s(c); Healthy(s);
  std::mt19937 random(42); RequestId next = 1;
  std::set<RequestId> dispatched, finished, active;
  auto check = [&] {
    for (const auto& a : s.TakeActions()) {
      if (a.kind == ActionKind::Dispatch) { EXPECT_TRUE(dispatched.insert(a.id).second); active.insert(a.id); }
      if (a.kind == ActionKind::Finish) { EXPECT_TRUE(finished.insert(a.id).second); }
    }
    s.CheckInvariants();
  };
  for (int step = 0; step < 20000; ++step) {
    now += Millis{random() % 3};
    switch (random() % 5) {
      case 0: Arrive(s, next++, Millis{1 + random() % 200}); break;
      case 1: if (next > 1) s.Cancel(1 + random() % (next - 1), now); break;
      case 2:
        if (!active.empty()) { auto id = *active.begin(); active.erase(id); s.Complete(id, Code::Ok, now); }
        break;
      case 3: s.Probe(random() % 4, random() % 4 != 0, false, now); break;
      default: s.Tick(now);
    }
    check();
  }
  s.Shutdown(now); check();
  for (auto id : active) { s.Complete(id, Code::Cancelled, now); check(); }
  EXPECT_EQ(s.active(), 0); EXPECT_EQ(s.pending(), 0);
}
}  // namespace
}  // namespace rpc

