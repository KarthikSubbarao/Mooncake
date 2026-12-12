#include "storage/distributed/valkey/valkey_object_storage_adapter.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <unistd.h>

namespace mooncake {
namespace {

// Stores values in memory. Can hold every Get until `hold_gets` of them are
// in flight at once, and then keep the n-th Get to arrive running for
// n * `get_delay`, so the first one finishes well before the rest.
class FakeDriver final : public ValkeyDriver {
   public:
    explicit FakeDriver(size_t concurrency = 1, size_t hold_gets = 0,
                        std::chrono::milliseconds get_delay = {})
        : concurrency_(concurrency),
          hold_gets_(hold_gets),
          get_delay_(get_delay) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    size_t Concurrency() const override { return concurrency_; }

    tl::expected<void, ErrorCode> Set(std::string_view key, const void* data,
                                      size_t size) override {
        std::lock_guard lock(mutex_);
        values_[std::string(key)].assign(static_cast<const char*>(data), size);
        return {};
    }

    tl::expected<size_t, ErrorCode> Get(std::string_view key, void* buf,
                                        size_t len) override {
        std::unique_lock lock(mutex_);
        const size_t arrival = arrivals_++;
        ++active_gets_;
        max_active_gets_ = std::max(max_active_gets_, active_gets_);
        changed_.notify_all();
        // Bounded, so an adapter that runs Gets one at a time fails the
        // test's in-flight check instead of hanging it.
        changed_.wait_for(lock, std::chrono::seconds(2),
                          [&] { return max_active_gets_ >= hold_gets_; });
        if (get_delay_.count()) {
            lock.unlock();
            std::this_thread::sleep_for(get_delay_ * arrival);
            lock.lock();
        }
        auto it = values_.find(std::string(key));
        tl::expected<size_t, ErrorCode> result =
            tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        if (it != values_.end() && it->second.size() <= len) {
            std::memcpy(buf, it->second.data(), it->second.size());
            result = it->second.size();
        }
        --active_gets_;
        return result;
    }

    tl::expected<void, ErrorCode> Delete(std::string_view key) override {
        std::lock_guard lock(mutex_);
        values_.erase(std::string(key));
        return {};
    }

    std::map<std::string, std::string> Values() {
        std::lock_guard lock(mutex_);
        return values_;
    }
    size_t ActiveGets() {
        std::lock_guard lock(mutex_);
        return active_gets_;
    }
    size_t MaxActiveGets() {
        std::lock_guard lock(mutex_);
        return max_active_gets_;
    }

   private:
    const size_t concurrency_;
    const size_t hold_gets_;
    const std::chrono::milliseconds get_delay_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::map<std::string, std::string> values_;
    size_t arrivals_ = 0;
    size_t active_gets_ = 0;
    size_t max_active_gets_ = 0;
};

struct Fixture {
    explicit Fixture(size_t concurrency = 1, size_t hold_gets = 0,
                     std::chrono::milliseconds get_delay = {}) {
        auto owned =
            std::make_unique<FakeDriver>(concurrency, hold_gets, get_delay);
        driver = owned.get();
        adapter = std::make_unique<ValkeyObjectStorageAdapter>(std::move(owned),
                                                               "mc:");
        EXPECT_TRUE(adapter->Init());
    }
    FakeDriver* driver;
    std::unique_ptr<ValkeyObjectStorageAdapter> adapter;
};

TEST(ValkeyObjectStorageAdapterTest, PutGetDeleteUnderKeyPrefix) {
    Fixture f;
    const std::string value = "hello";
    ASSERT_TRUE(f.adapter->Put("k", {value.data(), value.size()}));
    EXPECT_EQ(f.driver->Values(),
              (std::map<std::string, std::string>{{"mc:k", "hello"}}));

    std::string out(value.size(), '\0');
    auto read = f.adapter->Get("k", out.data(), out.size());
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, value.size());
    EXPECT_EQ(out, value);

    ASSERT_TRUE(f.adapter->Delete("k"));
    read = f.adapter->Get("k", out.data(), out.size());
    ASSERT_FALSE(read);
    // The client turns this into a reconciled miss for the DFS replica.
    EXPECT_EQ(read.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(ValkeyObjectStorageAdapterTest, ScatteredPutStoresOneContiguousValue) {
    Fixture f;
    char a[] = "ab", b[] = "cde";
    const iovec iov[] = {{a, 2}, {b, 3}};
    ASSERT_TRUE(f.adapter->PutV("k", iov, 2));
    EXPECT_EQ(f.driver->Values().at("mc:k"), "abcde");
}

TEST(ValkeyObjectStorageAdapterTest, BatchRunsInParallelAndCompletesOnCaller) {
    constexpr size_t kKeys = 4;
    // Every Get waits until all four are in flight, so the batch only
    // finishes if the adapter runs them concurrently.
    Fixture f(kKeys, kKeys);
    std::vector<std::string> values(kKeys), outs(kKeys);
    std::vector<ObjectGetRequest> requests;
    for (size_t i = 0; i < kKeys; ++i) {
        values[i] = "v" + std::to_string(i);
        ASSERT_TRUE(f.adapter->Put("k" + std::to_string(i),
                                   {values[i].data(), values[i].size()}));
        outs[i].assign(values[i].size(), '\0');
        requests.push_back(
            {"k" + std::to_string(i), outs[i].data(), outs[i].size()});
    }

    const auto caller = std::this_thread::get_id();
    std::vector<int> completions(kKeys, 0);
    auto results = f.adapter->GetBatchWithCompletion(
        requests, [&](size_t i, const tl::expected<size_t, ErrorCode>& read) {
            EXPECT_EQ(std::this_thread::get_id(), caller);
            EXPECT_TRUE(read);
            ++completions[i];
        });
    EXPECT_EQ(f.driver->MaxActiveGets(), kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(results[i]);
        EXPECT_EQ(outs[i], values[i]);
        EXPECT_EQ(completions[i], 1);
    }
}

TEST(ValkeyObjectStorageAdapterTest, ThrowingCompletionDrainsInFlightReads) {
    constexpr size_t kKeys = 4;
    // The first read finishes alone, so the callback throws while the other
    // reads still borrow their buffers.
    Fixture f(kKeys, kKeys, std::chrono::milliseconds(200));
    std::vector<std::string> outs(kKeys, std::string(1, '\0'));
    std::vector<ObjectGetRequest> requests;
    for (size_t i = 0; i < kKeys; ++i)
        requests.push_back({"missing" + std::to_string(i), outs[i].data(), 1});

    EXPECT_THROW(f.adapter->GetBatchWithCompletion(
                     requests,
                     [](size_t, const tl::expected<size_t, ErrorCode>&) {
                         throw std::runtime_error("callback");
                     }),
                 std::runtime_error);
    // The buffers belong to the caller again, so no read may still run.
    EXPECT_EQ(f.driver->ActiveGets(), 0u);
}

TEST(ValkeyObjectStorageAdapterTest, RejectsInvalidAndUninitializedRequests) {
    Fixture f;
    char byte = 0;
    EXPECT_EQ(f.adapter->Get("", &byte, 1).error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(f.adapter->Get("k", nullptr, 1).error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(f.adapter->PutV("k", nullptr, 0).error(),
              ErrorCode::INVALID_PARAMS);

    ValkeyObjectStorageAdapter uninitialized(std::make_unique<FakeDriver>(),
                                             "mc:");
    EXPECT_EQ(uninitialized.Get("k", &byte, 1).error(),
              ErrorCode::INTERNAL_ERROR);
}

#ifndef MOONCAKE_VALKEY_TEST_GLIDE
TEST(ValkeyObjectStorageAdapterTest, BuildWithoutGlideIsExplicitlyUnsupported) {
    auto driver = CreateGlideValkeyDriver();
    ASSERT_FALSE(driver);
    EXPECT_EQ(driver.error(), ErrorCode::NOT_SUPPORTED);
}
#else
// Runs against a live Valkey with the valkey-large-object module, for example
// one started with `fabric-provider Emulated` and this test run with
// MOONCAKE_VALKEY_RDMA_PROVIDER=tcp. Skipped unless
// MOONCAKE_VALKEY_ADDRESSES names it.
TEST(ValkeyObjectStorageAdapterTest, LiveModuleRoundTrip) {
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
        GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
    ValkeyObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());

    constexpr size_t kKeys = 16;
    constexpr size_t kSize = 4 << 20;
    std::vector<std::vector<char> > values(kKeys), outs(kKeys);
    std::vector<ObjectPutRequest> puts;
    std::vector<iovec> iovs(kKeys);
    std::vector<ObjectGetRequest> gets;
    const std::string run = std::to_string(::getpid()) + ":";
    for (size_t i = 0; i < kKeys; ++i) {
        values[i].resize(kSize);
        for (size_t j = 0; j < kSize; ++j)
            values[i][j] = static_cast<char>(i * 131 + j);
        iovs[i] = {values[i].data(), kSize};
        puts.push_back({run + std::to_string(i), &iovs[i], 1});
        outs[i].assign(kSize, 0);
        gets.push_back({run + std::to_string(i), outs[i].data(), kSize});
    }
    for (const auto& put : adapter.PutBatch(puts)) ASSERT_TRUE(put);
    auto reads = adapter.GetBatch(gets);
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(reads[i]);
        EXPECT_EQ(*reads[i], kSize);
        EXPECT_EQ(outs[i], values[i]);
    }

    std::vector<std::string> keys;
    for (const auto& get : gets) keys.push_back(get.logical_key);
    for (const auto& deleted : adapter.DeleteBatch(keys)) ASSERT_TRUE(deleted);
    auto missing = adapter.Get(keys[0], outs[0].data(), kSize);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
}

std::string LiveRunPrefix() { return std::to_string(::getpid()) + ":"; }

// Values large enough that the allocator maps them fresh each time, so a
// freed buffer's address can come back over new zeroed pages. Each round
// writes and reads through newly allocated buffers and checks every page.
TEST(ValkeyObjectStorageAdapterTest, LiveLargeValuesSurviveBufferReuse) {
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
        GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
    ValkeyObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());
    const std::string key = LiveRunPrefix() + "large";
    for (const size_t size : {size_t{64} << 20, size_t{256} << 20}) {
        for (int round = 0; round < 3; ++round) {
            const char seed = static_cast<char>((size >> 20) + round);
            {
                std::vector<char> value(size);
                for (size_t j = 0; j < size; j += 4096)
                    value[j] = static_cast<char>(seed + j / 4096);
                value.back() = seed;
                ASSERT_TRUE(adapter.Put(key, {value.data(), value.size()}));
            }
            std::vector<char> out(size, 0);
            auto read = adapter.Get(key, out.data(), out.size());
            ASSERT_TRUE(read) << "size " << size << " round " << round;
            ASSERT_EQ(*read, size);
            size_t wrong = 0;
            for (size_t j = 0; j < size; j += 4096)
                wrong += out[j] != static_cast<char>(seed + j / 4096);
            EXPECT_EQ(wrong, 0u) << "size " << size << " round " << round;
            EXPECT_EQ(out.back(), seed);
        }
    }
    EXPECT_TRUE(adapter.Delete(key));
}

// The server refuses a value larger than the buffer before writing any of
// it, so the caller's memory is left as it was.
TEST(ValkeyObjectStorageAdapterTest, LiveGetIntoSmallerBufferIsRefused) {
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
        GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
    ValkeyObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());
    const std::string key = LiveRunPrefix() + "too_large";
    std::vector<char> value(1 << 20, 'v');
    ASSERT_TRUE(adapter.Put(key, {value.data(), value.size()}));
    std::vector<char> out(value.size() / 2, 'x');
    auto read = adapter.Get(key, out.data(), out.size());
    EXPECT_FALSE(read);
    EXPECT_EQ(out, std::vector<char>(out.size(), 'x'));
    // The connections are still usable after the refusal.
    std::vector<char> whole(value.size());
    auto again = adapter.Get(key, whole.data(), whole.size());
    ASSERT_TRUE(again);
    EXPECT_EQ(whole, value);
    EXPECT_TRUE(adapter.Delete(key));
}

// Many small keys in one batch, so that against a cluster with several
// shards the commands spread over every node and many slots.
TEST(ValkeyObjectStorageAdapterTest, LiveBatchSpreadsOverManyKeys) {
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
        GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
    ValkeyObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());
    constexpr size_t kKeys = 512;
    constexpr size_t kSize = 64 << 10;
    std::vector<std::vector<char> > values(kKeys), outs(kKeys);
    std::vector<iovec> iovs(kKeys);
    std::vector<ObjectPutRequest> puts;
    std::vector<ObjectGetRequest> gets;
    std::vector<std::string> keys;
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back(LiveRunPrefix() + "spread:" + std::to_string(i));
        values[i].assign(kSize, static_cast<char>(i));
        iovs[i] = {values[i].data(), kSize};
        outs[i].assign(kSize, 0);
    }
    for (size_t i = 0; i < kKeys; ++i) {
        puts.push_back({keys[i], &iovs[i], 1});
        gets.push_back({keys[i], outs[i].data(), kSize});
    }
    for (const auto& put : adapter.PutBatch(puts)) ASSERT_TRUE(put);
    auto reads = adapter.GetBatch(gets);
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(reads[i]) << keys[i];
        EXPECT_EQ(outs[i], values[i]) << keys[i];
    }
    for (const auto& deleted : adapter.DeleteBatch(keys)) EXPECT_TRUE(deleted);
}

// Against a cluster, a standalone client is refused at Init instead of
// working only until the cluster gains a second shard.
TEST(ValkeyObjectStorageAdapterTest, LiveStandaloneClientRefusesCluster) {
    const char* cluster = std::getenv("MOONCAKE_VALKEY_CLUSTER_MODE");
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES") || !cluster ||
        std::string(cluster) != "true")
        GTEST_SKIP() << "needs a cluster and MOONCAKE_VALKEY_CLUSTER_MODE=true";
    ::setenv("MOONCAKE_VALKEY_CLUSTER_MODE", "false", 1);
    ValkeyObjectStorageAdapter adapter;
    auto init = adapter.Init();
    ::setenv("MOONCAKE_VALKEY_CLUSTER_MODE", "true", 1);
    ASSERT_FALSE(init);
    EXPECT_EQ(init.error(), ErrorCode::INVALID_PARAMS);
}

// Values just under, at and just over the staging size take the staged and
// the per-transfer path, from unaligned offsets in the caller's memory.
TEST(ValkeyObjectStorageAdapterTest, LiveValuesAroundStagingSize) {
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
        GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
    constexpr size_t kStaging = 1 << 20;
    const char* saved = std::getenv("MOONCAKE_VALKEY_STAGING_BYTES");
    const std::string previous = saved ? saved : "";
    ::setenv("MOONCAKE_VALKEY_STAGING_BYTES", std::to_string(kStaging).c_str(),
             1);
    ValkeyObjectStorageAdapter adapter;
    auto init = adapter.Init();
    if (saved)
        ::setenv("MOONCAKE_VALKEY_STAGING_BYTES", previous.c_str(), 1);
    else
        ::unsetenv("MOONCAKE_VALKEY_STAGING_BYTES");
    ASSERT_TRUE(init);

    const std::string key = LiveRunPrefix() + "staging_edge";
    for (const size_t size : {kStaging - 1, kStaging, kStaging + 1}) {
        std::vector<char> value(size + 3), out(size + 5, 0);
        for (size_t j = 0; j < value.size(); ++j)
            value[j] = static_cast<char>(j * 13 + size);
        ASSERT_TRUE(adapter.Put(key, {value.data() + 3, size})) << size;
        auto read = adapter.Get(key, out.data() + 5, size);
        ASSERT_TRUE(read) << size;
        ASSERT_EQ(*read, size);
        EXPECT_TRUE(std::equal(out.begin() + 5, out.end(), value.begin() + 3))
            << size;
        // Nothing outside the requested window is written.
        EXPECT_EQ(std::count(out.begin(), out.begin() + 5, 0), 5) << size;
    }
    EXPECT_TRUE(adapter.Delete(key));
}
#endif

}  // namespace
}  // namespace mooncake
