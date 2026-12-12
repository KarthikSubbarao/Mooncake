#include "storage/distributed/valkey/valkey_object_storage_adapter.h"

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

// Transfers into registered memory reuse the connections' registrations,
// and once it is unregistered they register their own buffer again.
TEST(ValkeyObjectStorageAdapterTest,
     LiveRegisteredMemorySkipsPerTransferRegistration) {
    if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
        GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
    ValkeyObjectStorageAdapter adapter;
    constexpr size_t kKeys = 16;
    constexpr size_t kSize = 4 << 20;
    std::vector<char> values(kKeys * kSize), outs(kKeys * kSize, 0);
    for (size_t j = 0; j < values.size(); ++j)
        values[j] = static_cast<char>(j * 131 + j / kSize);
    adapter.RegisterBuffer(values.data(), values.size());  // before Init
    ASSERT_TRUE(adapter.Init());
    adapter.RegisterBuffer(outs.data(), outs.size());  // after Init

    // Both buffers fit in one piece, kept on every connection.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    const char* configured = std::getenv("MOONCAKE_VALKEY_CONNECTIONS");
    const size_t connections = configured ? std::stoul(configured) : 8;
    while (adapter.RegistrationStats().registrations < 2 * connections) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    const std::string run = std::to_string(::getpid()) + ":kept:";
    std::vector<iovec> iovs(kKeys);
    std::vector<ObjectPutRequest> puts;
    std::vector<ObjectGetRequest> gets;
    for (size_t i = 0; i < kKeys; ++i) {
        iovs[i] = {values.data() + i * kSize, kSize};
        puts.push_back({run + std::to_string(i), &iovs[i], 1});
        gets.push_back(
            {run + std::to_string(i), outs.data() + i * kSize, kSize});
    }
    for (const auto& put : adapter.PutBatch(puts)) ASSERT_TRUE(put);
    for (const auto& read : adapter.GetBatch(gets)) ASSERT_TRUE(read);
    EXPECT_EQ(outs, values);
    auto stats = adapter.RegistrationStats();
    EXPECT_EQ(stats.window_transfers, 2 * kKeys);
    EXPECT_EQ(stats.fallback_transfers, 0u);
    EXPECT_EQ(stats.failed_registrations, 0u);

    adapter.UnregisterBuffer(outs.data());
    adapter.UnregisterBuffer(values.data());
    EXPECT_EQ(adapter.RegistrationStats().registered_bytes, 0u);
    std::fill(outs.begin(), outs.end(), 0);
    ASSERT_TRUE(adapter.Get(gets[3].logical_key, gets[3].buffer, kSize));
    EXPECT_TRUE(std::equal(outs.begin() + 3 * kSize, outs.begin() + 4 * kSize,
                           values.begin() + 3 * kSize));
    EXPECT_EQ(adapter.RegistrationStats().fallback_transfers, 1u);

    std::vector<std::string> keys;
    for (const auto& get : gets) keys.push_back(get.logical_key);
    for (const auto& deleted : adapter.DeleteBatch(keys)) ASSERT_TRUE(deleted);
}
#endif

}  // namespace
}  // namespace mooncake
