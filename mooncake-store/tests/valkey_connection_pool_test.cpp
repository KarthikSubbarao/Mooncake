#include "storage/distributed/valkey/valkey_connection_pool.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

constexpr size_t kMiB = size_t{1} << 20;

// Stands in for GLIDE: hands out handles, records what is registered, and
// can make registration fail or wait until the test opens a gate.
class FakeRegistrar {
   public:
    struct Registration {
        const void* client;
        uintptr_t base;
        size_t size;
        bool freed = false;
    };

    ValkeyRegistrationOps Ops() {
        ValkeyRegistrationOps ops;
        ops.register_region = [this](const void* client, void* base,
                                     size_t size) -> void* {
            std::unique_lock lock(mutex_);
            ++register_calls_;
            changed_.notify_all();
            changed_.wait(lock, [&] { return gate_open_; });
            if (fail_) return nullptr;
            void* handle = reinterpret_cast<void*>(next_handle_++);
            registrations_[handle] = {client, reinterpret_cast<uintptr_t>(base),
                                      size};
            return handle;
        };
        ops.free_region = [this](void* handle) {
            std::lock_guard lock(mutex_);
            auto& registration = registrations_.at(handle);
            EXPECT_FALSE(registration.freed) << "freed twice";
            registration.freed = true;
            events_.push_back("free");
        };
        ops.close_client = [this](const void* client) {
            std::lock_guard lock(mutex_);
            closed_clients_.push_back(client);
            events_.push_back("close");
        };
        return ops;
    }

    void SetFail(bool fail) {
        std::lock_guard lock(mutex_);
        fail_ = fail;
    }
    void SetGateOpen(bool open) {
        std::lock_guard lock(mutex_);
        gate_open_ = open;
        changed_.notify_all();
    }
    void WaitForRegisterCalls(size_t calls) {
        std::unique_lock lock(mutex_);
        ASSERT_TRUE(changed_.wait_for(lock, std::chrono::seconds(5), [&] {
            return register_calls_ >= calls;
        }));
    }
    size_t register_calls() const {
        std::lock_guard lock(mutex_);
        return register_calls_;
    }
    size_t LiveRegistrations() const {
        std::lock_guard lock(mutex_);
        size_t live = 0;
        for (const auto& [handle, registration] : registrations_)
            live += !registration.freed;
        return live;
    }
    Registration Get(void* handle) const {
        std::lock_guard lock(mutex_);
        return registrations_.at(handle);
    }
    std::vector<std::string> events() const {
        std::lock_guard lock(mutex_);
        return events_;
    }
    std::vector<const void*> closed_clients() const {
        std::lock_guard lock(mutex_);
        return closed_clients_;
    }

   private:
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    bool fail_ = false;
    bool gate_open_ = true;
    size_t register_calls_ = 0;
    uintptr_t next_handle_ = 1;
    std::map<void*, Registration> registrations_;
    std::vector<std::string> events_;
    std::vector<const void*> closed_clients_;
};

std::vector<const void*> Clients(size_t count) {
    std::vector<const void*> clients;
    for (size_t i = 0; i < count; ++i)
        clients.push_back(reinterpret_cast<const void*>(0x1000 * (i + 1)));
    return clients;
}

void WaitForStats(
    ValkeyConnectionPool& pool,
    const std::function<bool(const ValkeyConnectionPool::Stats&)>& done) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!done(pool.GetStats())) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

TEST(ValkeyConnectionPoolTest, TransferIntoKeptRegistrationGetsAWindow) {
    FakeRegistrar registrar;
    std::vector<char> memory(3 * kMiB);
    std::vector<char> other_memory(kMiB);
    ValkeyConnectionPool pool(Clients(2), registrar.Ops(),
                              {.chunk_bytes = kMiB, .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    WaitForStats(pool, [](const auto& stats) {
        return stats.registrations == 6;  // 3 pieces on each of 2 slots
    });

    {
        auto lease = pool.Acquire(memory.data() + kMiB + kMiB / 2, kMiB / 4);
        ASSERT_TRUE(lease.window());
        EXPECT_EQ(lease.window()->offset, kMiB / 2);
        const auto registration = registrar.Get(lease.window()->handle);
        EXPECT_EQ(registration.client, lease.client());
        EXPECT_EQ(registration.base,
                  reinterpret_cast<uintptr_t>(memory.data() + kMiB));
        EXPECT_EQ(registration.size, kMiB);
    }
    // A window that crosses a piece boundary, or memory never added, has to
    // register its own buffer.
    EXPECT_FALSE(pool.Acquire(memory.data() + kMiB - 8, 16).window());
    EXPECT_FALSE(pool.Acquire(other_memory.data(), 64).window());
    // A command without data is not counted as a transfer.
    EXPECT_FALSE(pool.Acquire().window());

    const auto stats = pool.GetStats();
    EXPECT_EQ(stats.window_transfers, 1u);
    EXPECT_EQ(stats.fallback_transfers, 2u);
}

TEST(ValkeyConnectionPoolTest, BudgetCoversEveryPieceOnceBeforeAnySecondCopy) {
    FakeRegistrar registrar;
    std::vector<char> memory(4 * kMiB);
    // Room for 5 of the 8 possible registrations (4 pieces x 2 slots).
    ValkeyConnectionPool pool(Clients(2), registrar.Ops(),
                              {.chunk_bytes = kMiB, .total_bytes = 5 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    WaitForStats(pool,
                 [](const auto& stats) { return stats.registrations == 5; });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(pool.GetStats().registrations, 5u);
    EXPECT_EQ(pool.GetStats().registered_bytes, 5 * kMiB);
    // Every piece has a slot holding it, which Acquire picks.
    for (size_t piece = 0; piece < 4; ++piece)
        EXPECT_TRUE(pool.Acquire(memory.data() + piece * kMiB, 64).window())
            << "piece " << piece;
}

TEST(ValkeyConnectionPoolTest, RemoveMemoryWaitsForTheTransferUsingIt) {
    FakeRegistrar registrar;
    std::vector<char> memory(kMiB);
    ValkeyConnectionPool pool(Clients(2), registrar.Ops(),
                              {.chunk_bytes = kMiB, .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    WaitForStats(pool,
                 [](const auto& stats) { return stats.registrations == 2; });

    auto lease = pool.Acquire(memory.data(), kMiB);
    ASSERT_TRUE(lease.window());
    void* handle_in_use = lease.window()->handle;
    std::atomic<bool> removed{false};
    std::thread remover([&] {
        pool.RemoveMemory(memory.data());
        removed = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_FALSE(removed);
    EXPECT_FALSE(registrar.Get(handle_in_use).freed);
    // New transfers no longer pick the memory being removed.
    EXPECT_FALSE(pool.Acquire(memory.data(), kMiB).window());

    {
        auto finished = std::move(lease);
    }
    remover.join();
    EXPECT_TRUE(registrar.Get(handle_in_use).freed);
    EXPECT_EQ(registrar.LiveRegistrations(), 0u);
    EXPECT_EQ(pool.GetStats().registered_bytes, 0u);
    EXPECT_EQ(pool.GetStats().memory_ranges, 0u);
}

TEST(ValkeyConnectionPoolTest, SlowRegistrationLeavesHalfTheSlotsToTransfers) {
    FakeRegistrar registrar;
    registrar.SetGateOpen(false);
    std::vector<char> memory(kMiB);
    // Asks for more registration threads than half the slots.
    ValkeyConnectionPool pool(Clients(4), registrar.Ops(),
                              {.chunk_bytes = kMiB,
                               .registration_threads = 4,
                               .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    registrar.WaitForRegisterCalls(2);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(registrar.register_calls(), 2u);  // the other two slots stay free

    // Two transfers get slots while the registrations wait on the gate. Run
    // on another thread so a pool that let registration take every slot
    // fails here instead of hanging.
    auto transfers = std::async(std::launch::async, [&] {
        auto first = pool.Acquire(memory.data(), kMiB);
        auto second = pool.Acquire(memory.data(), kMiB);
        return !first.window() && !second.window();
    });
    const bool got_slots = transfers.wait_for(std::chrono::milliseconds(500)) ==
                           std::future_status::ready;
    EXPECT_TRUE(got_slots);
    registrar.SetGateOpen(true);
    EXPECT_TRUE(transfers.get());
    WaitForStats(pool,
                 [](const auto& stats) { return stats.registrations == 4; });
}

TEST(ValkeyConnectionPoolTest, RegistersOnSeveralConnectionsAtOnce) {
    FakeRegistrar registrar;
    registrar.SetGateOpen(false);
    std::vector<char> memory(kMiB);
    ValkeyConnectionPool pool(Clients(8), registrar.Ops(),
                              {.chunk_bytes = kMiB,
                               .registration_threads = 4,
                               .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    // Four registrations wait on the gate together, leaving four slots free.
    registrar.WaitForRegisterCalls(4);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(registrar.register_calls(), 4u);
    std::vector<ValkeyConnectionPool::Lease> leases;
    for (int i = 0; i < 4; ++i) leases.push_back(pool.Acquire());
    leases.clear();
    registrar.SetGateOpen(true);
    WaitForStats(pool,
                 [](const auto& stats) { return stats.registrations == 8; });
}

TEST(ValkeyConnectionPoolTest,
     RemoveDuringRegistrationFreesTheNewRegistration) {
    FakeRegistrar registrar;
    registrar.SetGateOpen(false);
    std::vector<char> memory(kMiB);
    ValkeyConnectionPool pool(Clients(1), registrar.Ops(),
                              {.chunk_bytes = kMiB, .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    registrar.WaitForRegisterCalls(1);

    std::atomic<bool> removed{false};
    std::thread remover([&] {
        pool.RemoveMemory(memory.data());
        removed = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_FALSE(removed);  // waits for the registration in progress
    registrar.SetGateOpen(true);
    remover.join();
    EXPECT_EQ(registrar.LiveRegistrations(), 0u);
    EXPECT_EQ(pool.GetStats().registrations, 0u);
    EXPECT_EQ(pool.GetStats().registered_bytes, 0u);
}

TEST(ValkeyConnectionPoolTest, FailedRegistrationFallsBackWithoutRetrying) {
    FakeRegistrar registrar;
    registrar.SetFail(true);
    std::vector<char> memory(2 * kMiB);
    ValkeyConnectionPool pool(Clients(2), registrar.Ops(),
                              {.chunk_bytes = kMiB, .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    WaitForStats(pool, [](const auto& stats) {
        return stats.failed_registrations == 4;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(registrar.register_calls(), 4u);
    EXPECT_EQ(pool.GetStats().registered_bytes, 0u);
    EXPECT_FALSE(pool.Acquire(memory.data(), 64).window());
}

TEST(ValkeyConnectionPoolTest, ResetFreesTheSlotsRegistrationsBeforeItsClient) {
    FakeRegistrar registrar;
    std::vector<char> memory(kMiB);
    const auto clients = Clients(1);
    ValkeyConnectionPool pool(clients, registrar.Ops(),
                              {.chunk_bytes = kMiB, .total_bytes = 64 * kMiB});
    pool.AddMemory(memory.data(), memory.size());
    WaitForStats(pool,
                 [](const auto& stats) { return stats.registrations == 1; });
    {
        auto lease = pool.Acquire(memory.data(), kMiB);
        ASSERT_TRUE(lease.window());
        lease.Reset();
        EXPECT_EQ(lease.client(), nullptr);
        EXPECT_FALSE(lease.window());
        EXPECT_EQ(registrar.events(),
                  (std::vector<std::string>{"free", "close"}));
        EXPECT_EQ(registrar.closed_clients(), clients);
        // The reconnected client gets the memory registered again.
        lease.set_client(reinterpret_cast<const void*>(0x9000));
    }
    WaitForStats(pool,
                 [](const auto& stats) { return stats.registrations == 2; });
    auto lease = pool.Acquire(memory.data(), kMiB);
    ASSERT_TRUE(lease.window());
    EXPECT_EQ(registrar.Get(lease.window()->handle).client,
              reinterpret_cast<const void*>(0x9000));
}

TEST(ValkeyConnectionPoolTest, DestructorFreesRegistrationsThenClosesClients) {
    FakeRegistrar registrar;
    std::vector<char> memory(2 * kMiB);
    {
        ValkeyConnectionPool pool(
            Clients(2), registrar.Ops(),
            {.chunk_bytes = kMiB, .total_bytes = 64 * kMiB});
        pool.AddMemory(memory.data(), memory.size());
        WaitForStats(
            pool, [](const auto& stats) { return stats.registrations == 4; });
    }
    EXPECT_EQ(registrar.LiveRegistrations(), 0u);
    EXPECT_EQ(registrar.events(),
              (std::vector<std::string>{"free", "free", "free", "free", "close",
                                        "close"}));
}

}  // namespace
}  // namespace mooncake
