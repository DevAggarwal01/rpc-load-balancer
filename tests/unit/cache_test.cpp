#include "backend/cache.h"
#include <gtest/gtest.h>
#include <thread>
#include <vector>

TEST(Cache, EvictsByRecencyAndByteSize) {
  rpc::LruCache cache(6, 3);
  ASSERT_TRUE(cache.Put("a", "aa")); ASSERT_TRUE(cache.Put("b", "bb")); ASSERT_TRUE(cache.Put("c", "cc"));
  ASSERT_TRUE(cache.Get("a")); ASSERT_TRUE(cache.Put("d", "ddd"));
  EXPECT_FALSE(cache.Get("b")); EXPECT_FALSE(cache.Get("c")); EXPECT_EQ(*cache.Get("a"), "aa");
  EXPECT_EQ(cache.bytes(), 5); EXPECT_FALSE(cache.Put("large", "1234567")); EXPECT_EQ(cache.bytes(), 5);
}
TEST(Cache, ReplacementAndEntryCountStayBounded) {
  rpc::LruCache cache(100, 1);
  cache.Put("a", "one"); cache.Put("a", "two"); EXPECT_EQ(cache.bytes(), 3);
  cache.Put("b", ""); EXPECT_FALSE(cache.Get("a")); EXPECT_TRUE(cache.Get("b")); EXPECT_EQ(cache.bytes(), 0);
}
TEST(Cache, ConcurrentReadersAndWritersStayWithinBudget) {
  rpc::LruCache cache(1024, 20);
  std::vector<std::thread> threads;
  for (int i = 0; i < 8; ++i) threads.emplace_back([&, i] {
    for (int j = 0; j < 2000; ++j) {
      auto key = std::to_string((j + i) % 40);
      cache.Put(key, std::string(100, 'x')); cache.Get(key);
    }
  });
  for (auto& thread : threads) thread.join();
  EXPECT_LE(cache.bytes(), 1024);
}

