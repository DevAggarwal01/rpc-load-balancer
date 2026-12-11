#include "proxy/scheduler/scheduler.h"
#include "proxy/policies/policies.h"
#include "common/process.h"
#include <gtest/gtest.h>
#include <random>
#include <set>

namespace rpc {
namespace {
TEST(Shutdown, WatchdogForcesExitAndCanBeDisarmed) {
  EXPECT_EXIT({ ShutdownWatchdog guard(Millis{10}); std::this_thread::sleep_for(Millis{100}); }, testing::ExitedWithCode(124), "");
  { ShutdownWatchdog guard(Millis{100}); }
}
TEST(Hash, KnownFnvVectorsAndUnambiguousRendezvousFields) {
  EXPECT_EQ(StableHash(""), 0xcbf29ce484222325ULL);
  EXPECT_EQ(StableHash("hello"), 0xa430d84680aabd0bULL);
  EXPECT_NE(RendezvousScore("a", "bc"), RendezvousScore("ab", "c"));
  std::size_t a = 0;
  for (int i = 0; i < 1000; ++i)
    if (RendezvousScore(std::to_string(i), "A") > RendezvousScore(std::to_string(i), "B")) ++a;
  EXPECT_GT(a, 350); EXPECT_LT(a, 650);
}
TEST(Hints, LruCapacityExpiryAndReplicaInvalidation) {
  CacheHints hints(2, Millis{10}); Time now{};
  hints.Remember("a", 0, now); hints.Remember("b", 1, now);
  ASSERT_TRUE(hints.Contains("a", 0, now)); hints.Remember("c", 0, now);
  EXPECT_FALSE(hints.Contains("b", 1, now)); EXPECT_EQ(hints.evictions(), 1);
  hints.Remember("a", 1, now); hints.RemoveReplica(0);
  EXPECT_FALSE(hints.Contains("a", 0, now)); EXPECT_TRUE(hints.Contains("a", 1, now));
  hints.Expire(now + Millis{10}); EXPECT_EQ(hints.size(), 0);
}
class AffinityTest : public testing::Test {
 protected:
  Time now{};
  SchedulerConfig Config(Policy policy = Policy::AdaptiveAffinity, std::size_t slots = 1) {
    SchedulerConfig c; c.replicas = {{"A", slots}, {"B", slots}}; c.policy = policy; c.recovery_step = Millis{1}; return c;
  }
  void Healthy(Scheduler& s) {
    for (std::size_t i = 0; i < s.replicas().size(); ++i) {
      s.Probe(i, true, false, now); s.Probe(i, true, false, now);
    }
    now += Millis{10}; s.Tick(now); s.TakeActions();
  }
  std::string KeyFor(std::size_t home) {
    for (int i = 0;; ++i) {
      auto key = "key-" + std::to_string(i);
      if ((RendezvousScore(key, "A") > RendezvousScore(key, "B") ? 0u : 1u) == home) return key;
    }
  }
  std::vector<Action> Arrive(Scheduler& s, RequestId id, const std::string& key, Millis deadline = Millis{1000}) {
    s.Arrive(id, key.size(), now + deadline, now, key); s.CheckInvariants(); return s.TakeActions();
  }
  void Warm(Scheduler& s, const std::string& key, RequestId id = 1) {
    auto a = Arrive(s, id, key); ASSERT_EQ(a.size(), 1); ASSERT_EQ(a[0].replica, 0);
    now += Millis{1}; s.Complete(id, Code::Ok, now, CacheOutcome::Generated); s.TakeActions();
  }
};
TEST_F(AffinityTest, FixedHomeWaitsButOtherKeysBypassAndFailureFallsBack) {
  Scheduler s(Config(Policy::FixedAffinity)); Healthy(s);
  auto a = Arrive(s, 1, KeyFor(0)); ASSERT_EQ(a.at(0).replica, 0);
  EXPECT_TRUE(Arrive(s, 2, KeyFor(0)).empty());
  a = Arrive(s, 3, KeyFor(1)); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].replica, 1); EXPECT_EQ(s.pending(), 1);
  s.Complete(3, Code::Ok, now, CacheOutcome::Generated); s.TakeActions();
  s.Probe(0, false, true, now); a = s.TakeActions();
  ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].id, 2); EXPECT_EQ(a[0].replica, 1); s.CheckInvariants();
}
TEST_F(AffinityTest, FixedAffinityDoesNotPredictFinishTimesForBusyHome) {
  Scheduler s(Config(Policy::FixedAffinity)); Healthy(s); auto key = KeyFor(0);
  Arrive(s, 1, key);
  for (RequestId id = 2; id <= 200; ++id) EXPECT_TRUE(Arrive(s, id, key).empty());
  s.Tick(now + Millis{1});
  EXPECT_EQ(s.pending(), 199); EXPECT_EQ(s.stats().slot_predictions, 0); s.CheckInvariants();
}
TEST_F(AffinityTest, AdaptiveQueueSharesSlotPredictionsWithinOneSchedulerTurn) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Warm(s, key); Arrive(s, 2, key);
  for (RequestId id = 3; id <= 100; ++id) EXPECT_TRUE(Arrive(s, id, key).empty());
  const auto before = s.stats().slot_predictions;
  s.Tick(now + Millis{1});
  EXPECT_LE(s.stats().slot_predictions - before, 2); s.CheckInvariants();
}
TEST_F(AffinityTest, WaitingForCachedHomeWinsWhenItWillFreeSoon) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Warm(s, key);
  auto a = Arrive(s, 2, key); ASSERT_EQ(a.at(0).replica, 0);
  EXPECT_TRUE(Arrive(s, 3, key).empty()); EXPECT_EQ(s.stats().affinity_holds, 1);
  now += Millis{2}; s.Complete(2, Code::Ok, now, CacheOutcome::Hit); a = s.TakeActions();
  ASSERT_EQ(a.size(), 2); EXPECT_EQ(a[1].kind, ActionKind::Dispatch); EXPECT_EQ(a[1].id, 3); EXPECT_EQ(a[1].replica, 0);
  EXPECT_DOUBLE_EQ(a[1].affinity_wait_ms, 2); s.CheckInvariants();
}
TEST_F(AffinityTest, ColdReplicaWinsWhenHomeIsBackedUpThenBothCopiesServe) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Warm(s, key);
  // A's measured generation estimate is lower than B's seed, so unrelated cold work goes to A.
  auto a = Arrive(s, 2, "different-cold-key"); ASSERT_EQ(a.at(0).replica, 0);
  a = Arrive(s, 3, key); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].replica, 1);
  now += Millis{30}; s.Complete(2, Code::Ok, now, CacheOutcome::Generated); s.Complete(3, Code::Ok, now, CacheOutcome::Generated); s.TakeActions();
  EXPECT_TRUE(s.HasHint(key, 0, now)); EXPECT_TRUE(s.HasHint(key, 1, now));
  auto first = Arrive(s, 4, key); auto second = Arrive(s, 5, key);
  ASSERT_EQ(first.size(), 1); ASSERT_EQ(second.size(), 1); EXPECT_NE(first[0].replica, second[0].replica); s.CheckInvariants();
}
TEST_F(AffinityTest, InaccuratePredictionCannotExtendAffinityBudget) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Warm(s, key);
  Arrive(s, 2, key); EXPECT_TRUE(Arrive(s, 3, key).empty());
  now += Millis{5}; s.Tick(now); auto a = s.TakeActions();
  ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].id, 3); EXPECT_EQ(a[0].replica, 1); EXPECT_EQ(s.active(), 2);
  EXPECT_EQ(a[0].reason, "affinity_budget_exhausted"); s.CheckInvariants();
}
TEST_F(AffinityTest, DeadlineBudgetPreventsUnhelpfulWaiting) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Warm(s, key); Arrive(s, 2, key);
  auto a = Arrive(s, 3, key, Millis{3}); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].replica, 1);
  now += Millis{3}; s.Tick(now); a = s.TakeActions(); ASSERT_EQ(a.size(), 2); EXPECT_EQ(a[1].code, Code::Deadline);
  EXPECT_EQ(s.fills(), 0); EXPECT_EQ(s.active(), 2); s.CheckInvariants();
}
TEST_F(AffinityTest, PendingFillCanBeWaitedForAndFailureNeverConfirmsIt) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Arrive(s, 1, key);
  EXPECT_EQ(s.fills(), 1); EXPECT_FALSE(s.HasHint(key, 0, now));
  now += Millis{47}; EXPECT_TRUE(Arrive(s, 2, key).empty()); EXPECT_EQ(s.fills(), 1);
  s.Complete(1, Code::Unavailable, now); auto a = s.TakeActions(); ASSERT_EQ(a.size(), 2);
  EXPECT_EQ(a[1].id, 2); EXPECT_FALSE(s.HasHint(key, 0, now)); EXPECT_EQ(s.fills(), 1);
  s.Cancel(2, now); EXPECT_EQ(s.fills(), 0); s.CheckInvariants();
}
TEST_F(AffinityTest, SimultaneousArrivalsReserveFillsBeforeTransportStarts) {
  auto c = Config(Policy::AdaptiveAffinity, 4); c.replicas.push_back({"C", 4}); c.replicas.push_back({"D", 4});
  Scheduler s(c); Healthy(s); std::set<std::size_t> destinations;
  for (RequestId id = 1; id <= 4; ++id) { auto a = Arrive(s, id, "hot"); ASSERT_EQ(a.size(), 1); destinations.insert(a[0].replica); }
  EXPECT_EQ(destinations.size(), 4); EXPECT_EQ(s.fills(), 4); EXPECT_EQ(s.stats().overlapping_fills, 3);
  for (std::size_t r = 0; r < 4; ++r) { EXPECT_FALSE(s.HasHint("hot", r, now)); } s.CheckInvariants();
}
TEST_F(AffinityTest, MissRepairsStaleHintAndUncachedResultDoesNotAddLocation) {
  Scheduler s(Config(Policy::FixedAffinity)); Healthy(s); auto key = KeyFor(0); Warm(s, key);
  Arrive(s, 2, key); now += Millis{1}; s.Complete(2, Code::Ok, now, CacheOutcome::NotCached); s.TakeActions();
  EXPECT_FALSE(s.HasHint(key, 0, now)); EXPECT_EQ(s.stats().stale_hints, 1);
  Arrive(s, 3, key); now += Millis{1}; s.Complete(3, Code::Ok, now, CacheOutcome::Generated); s.TakeActions();
  EXPECT_TRUE(s.HasHint(key, 0, now)); s.CheckInvariants();
}
TEST_F(AffinityTest, LateReplyAfterEjectionAndRecoveryCannotRestoreHint) {
  Scheduler s(Config()); Healthy(s); auto key = KeyFor(0); Arrive(s, 1, key);
  s.Probe(0, false, true, now); EXPECT_EQ(s.fills(), 0);
  s.Probe(0, true, false, now); s.Probe(0, true, false, now);
  s.Complete(1, Code::Ok, now, CacheOutcome::Generated); EXPECT_FALSE(s.HasHint(key, 0, now)); s.CheckInvariants();
}
TEST_F(AffinityTest, CancelledFillAndQueuedExpiryNeverCreateHintsOrDoubleDispatch) {
  Scheduler s(Config(Policy::FixedAffinity)); Healthy(s); auto key = KeyFor(0);
  Arrive(s, 1, key); EXPECT_TRUE(Arrive(s, 2, key, Millis{2}).empty());
  s.Cancel(1, now); s.TakeActions(); EXPECT_EQ(s.fills(), 0);
  now += Millis{2}; s.Tick(now); auto a = s.TakeActions(); ASSERT_EQ(a.size(), 1); EXPECT_EQ(a[0].id, 2);
  s.Complete(1, Code::Ok, now, CacheOutcome::Generated); EXPECT_FALSE(s.HasHint(key, 0, now));
  EXPECT_TRUE(s.TakeActions().empty()); s.CheckInvariants();
}
TEST_F(AffinityTest, HintExpiryAndCapacityAreBoundedInScheduler) {
  auto c = Config(Policy::FixedAffinity); c.max_hint_keys = 1; c.hint_ttl = Millis{10}; Scheduler s(c); Healthy(s);
  auto key = KeyFor(0); Warm(s, key);
  auto a = Arrive(s, 2, "another"); (void)a; now += Millis{1}; s.Complete(2, Code::Ok, now, CacheOutcome::Generated); s.TakeActions();
  EXPECT_EQ(s.hint_keys(), 1); EXPECT_EQ(s.hint_evictions(), 1); EXPECT_FALSE(s.HasHint(key, 0, now));
  now += Millis{10}; EXPECT_FALSE(s.HasHint("another", 0, now)); EXPECT_FALSE(s.HasHint("another", 1, now));
  EXPECT_EQ(s.hint_keys(), 0); s.CheckInvariants();
}
TEST_F(AffinityTest, RandomizedAffinityPoliciesPreserveLifetimeAndCacheInvariants) {
  for (auto policy : {Policy::FixedAffinity, Policy::AdaptiveAffinity}) {
    auto c = Config(policy, 4); c.max_hint_keys = 8; c.hint_ttl = Millis{20}; c.max_pending = 32;
    Scheduler s(c); Healthy(s); std::mt19937 random(2026); RequestId next = 1;
    std::set<RequestId> dispatched, finished, active;
    auto check = [&] {
      for (const auto& action : s.TakeActions()) {
        if (action.kind == ActionKind::Dispatch) { EXPECT_TRUE(dispatched.insert(action.id).second); active.insert(action.id); }
        if (action.kind == ActionKind::Finish) { EXPECT_TRUE(finished.insert(action.id).second); }
      }
      s.CheckInvariants();
    };
    for (int step = 0; step < 10000; ++step) {
      now += Millis{random() % 3};
      switch (random() % 5) {
        case 0: s.Arrive(next++, 10, now + Millis{1 + random() % 100}, now, std::to_string(random() % 20)); break;
        case 1: if (next > 1) s.Cancel(1 + random() % (next - 1), now); break;
        case 2: if (!active.empty()) { auto id = *active.begin(); active.erase(id); s.Complete(id,
            random() % 5 ? Code::Ok : Code::Unavailable, now, static_cast<CacheOutcome>(1 + random() % 3)); } break;
        case 3: s.Probe(random() % 2, random() % 5 != 0, false, now); break;
        default: s.Tick(now);
      }
      check();
    }
    s.Shutdown(now); check(); for (auto id : active) { s.Complete(id, Code::Cancelled, now); check(); }
    EXPECT_EQ(s.fills(), 0); EXPECT_EQ(s.active(), 0);
  }
}
}  // namespace
}  // namespace rpc
