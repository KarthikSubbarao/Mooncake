#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <vector>

namespace mooncake {

// What the pool calls to register and free memory and to close a connection.
// The GLIDE driver supplies real calls; tests supply fakes.
struct ValkeyRegistrationOps {
    // Registers [base, base + size) on `client` for server-initiated RDMA.
    // Returns a handle, or nullptr if registration failed.
    std::function<void*(const void* client, void* base, size_t size)>
        register_region;
    // Frees a handle that no transfer is using, returning once the server can
    // no longer reach the memory.
    std::function<void(void* handle)> free_region;
    std::function<void(const void* client)> close_client;
};

// Counters of the memory the Valkey connections keep registered.
struct ValkeyRegistrationStats {
    size_t memory_ranges = 0;
    size_t registered_bytes = 0;
    uint64_t registrations = 0;
    uint64_t failed_registrations = 0;
    uint64_t window_transfers = 0;    // sent through a kept registration
    uint64_t fallback_transfers = 0;  // buffer registered for one transfer
};

struct ValkeyRegistrationLimits {
    // Memory is registered in pieces of at most this many bytes, so one call
    // never asks the NIC to map a whole large buffer. A transfer whose window
    // crosses a piece boundary registers its buffer for that transfer only.
    size_t chunk_bytes = size_t{1} << 30;
    // Threads registering at once, each on a different connection; capped at
    // half the connections.
    size_t registration_threads = 4;
    // Bytes registered over all connections together. Each connection holds
    // its own registration of a piece, and every registration takes NIC
    // page-table entries that Mooncake's Transfer Engine also needs.
    size_t total_bytes = size_t{16} << 30;
};

// A fixed set of Valkey connections ("slots"), each used by one transfer at a
// time, and the long-lived host memory each slot has registered.
//
// Memory registered once is reused by every later transfer into it: a
// transfer sends a window of an existing registration instead of registering
// its buffer. Registration runs on a background thread, one piece per slot at
// a time, so it never holds the lock transfers take and never makes a
// transfer wait; a transfer into memory not registered yet on its slot falls
// back to registering its own buffer. Copies are spread breadth-first: every
// piece gets one slot's registration before any piece gets a second, until
// the byte budget is used.
//
// A registration is only freed by a thread holding that slot, so no transfer
// can be using it, which makes RemoveMemory safe while transfers run.
class ValkeyConnectionPool {
   public:
    struct Window {
        void* handle = nullptr;
        size_t offset = 0;  // of the transfer's buffer inside the registration
    };

    using Stats = ValkeyRegistrationStats;

    // Exclusive use of one slot. Movable, released on destruction.
    class Lease {
       public:
        Lease(Lease&& other) noexcept;
        Lease& operator=(Lease&&) = delete;
        ~Lease();

        size_t slot() const { return slot_; }
        // Null when the slot lost its connection; reconnect and set_client.
        const void* client() const { return client_; }
        void set_client(const void* client);
        // A registration on this slot holding the whole window the lease was
        // taken for, if there is one.
        const std::optional<Window>& window() const { return window_; }
        // Frees every registration this slot holds, closes its client and
        // leaves the slot empty to reconnect. For a connection GLIDE closed.
        void Reset();

       private:
        friend class ValkeyConnectionPool;
        Lease(ValkeyConnectionPool* pool, size_t slot, const void* client,
              std::optional<Window> window)
            : pool_(pool), slot_(slot), client_(client), window_(window) {}
        ValkeyConnectionPool* pool_;
        size_t slot_;
        // Only the lease holder changes the slot's client, so this copy is
        // current for the lease's lifetime.
        const void* client_;
        std::optional<Window> window_;
    };

    // Takes `clients` (one per slot, null ones reconnect on first use).
    ValkeyConnectionPool(std::vector<const void*> clients,
                         ValkeyRegistrationOps ops,
                         ValkeyRegistrationLimits limits);
    // Stops the background registration, frees every registration and closes
    // every client. No lease may be outstanding.
    ~ValkeyConnectionPool();
    ValkeyConnectionPool(const ValkeyConnectionPool&) = delete;
    ValkeyConnectionPool& operator=(const ValkeyConnectionPool&) = delete;

    size_t size() const { return slot_count_; }

    // Waits for an idle slot, preferring one that has registered the memory
    // holding [buf, buf + len). Pass a null buf for a command with no data.
    Lease Acquire(const void* buf = nullptr, size_t len = 0);

    // Starts registering [base, base + size), host memory that stays mapped
    // until RemoveMemory(base). Returns at once. Ignored if it overlaps memory
    // already added.
    void AddMemory(void* base, size_t size);
    // Returns once no slot holds or is making a registration of the memory
    // added at `base`, waiting only for slots that do. Call it before the
    // memory is freed, and never while holding a lease.
    void RemoveMemory(void* base);

    Stats GetStats() const;

   private:
    enum class State : uint8_t { kNone, kRegistering, kReady, kFailed };
    struct Chunk {
        uintptr_t base;
        size_t size;
        std::vector<void*> handles;  // per slot
        std::vector<State> states;   // per slot
        size_t copies = 0;           // slots registering or ready
    };
    struct Memory {
        uint64_t id;
        uintptr_t base;
        size_t size;
        bool live = true;
        std::vector<Chunk> chunks;
    };
    struct Slot {
        const void* client = nullptr;
        bool busy = false;
        size_t wanted = 0;  // threads waiting for this exact slot
    };
    struct Job {
        std::shared_ptr<Memory> memory;
        size_t chunk;
        size_t slot;
    };

    // Waits for exactly `slot` (false only when stopping). Caller holds lock.
    bool TakeSlot(std::unique_lock<std::mutex>& lock, size_t slot);
    void ReleaseSlot(size_t slot);
    void ResetSlot(size_t slot);
    // Frees this slot's registrations of `memory`. Caller holds the slot.
    void FreeOnSlot(Memory& memory, size_t slot);
    std::optional<Job> NextJob();  // caller holds lock
    void RunRegistrar();
    // At most every 30 s unless `now` (at shutdown), and only on a change.
    void LogStatsIfChanged(bool now = false);

    const size_t slot_count_;
    const ValkeyRegistrationOps ops_;
    const ValkeyRegistrationLimits limits_;

    mutable std::mutex mutex_;
    // A slot no one waits for specifically became idle: wakes one Acquire.
    std::condition_variable any_slot_;
    // Per slot, for threads that need that exact slot (registration, removal).
    std::vector<std::condition_variable> slot_freed_;
    std::condition_variable work_;
    std::vector<Slot> slots_;
    std::map<uintptr_t, std::shared_ptr<Memory>> live_;  // by base
    std::set<std::shared_ptr<Memory>> removing_;
    uint64_t next_memory_id_ = 1;
    bool pending_ = false;  // something changed that may need registering
    bool stop_ = false;
    Stats stats_;
    Stats logged_;
    std::chrono::steady_clock::time_point logged_at_{};
    std::vector<std::thread> registrars_;
};

}  // namespace mooncake
