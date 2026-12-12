#include "storage/distributed/valkey/valkey_connection_pool.h"

#include <algorithm>
#include <chrono>
#include <iterator>
#include <utility>

#include <glog/logging.h>

namespace mooncake {

// ─── Lease ───────────────────────────────────────────────────────────────────

ValkeyConnectionPool::Lease::Lease(Lease&& other) noexcept
    : pool_(std::exchange(other.pool_, nullptr)),
      slot_(other.slot_),
      client_(other.client_),
      window_(std::move(other.window_)) {}

ValkeyConnectionPool::Lease::~Lease() {
    if (pool_) pool_->ReleaseSlot(slot_);
}

void ValkeyConnectionPool::Lease::set_client(const void* client) {
    client_ = client;
    {
        std::lock_guard lock(pool_->mutex_);
        pool_->slots_[slot_].client = client;
        pool_->pending_ = true;
    }
    pool_->work_.notify_all();
}

void ValkeyConnectionPool::Lease::Reset() {
    window_.reset();
    client_ = nullptr;
    pool_->ResetSlot(slot_);
}

// ─── Pool ────────────────────────────────────────────────────────────────────

ValkeyConnectionPool::ValkeyConnectionPool(std::vector<const void*> clients,
                                           ValkeyRegistrationOps ops,
                                           ValkeyRegistrationLimits limits)
    : slot_count_(clients.size()),
      ops_(std::move(ops)),
      limits_(
          limits.chunk_bytes
              ? limits
              : ValkeyRegistrationLimits{.chunk_bytes =
                                             ValkeyRegistrationLimits{}
                                                 .chunk_bytes,
                                         .registration_threads =
                                             limits.registration_threads,
                                         .total_bytes = limits.total_bytes}),
      slot_freed_(clients.size()),
      slots_(clients.size()) {
    for (size_t i = 0; i < clients.size(); ++i) slots_[i].client = clients[i];
    // Registration holds a slot, so at most half the slots register at once
    // and the rest stay free for transfers.
    const size_t threads = std::max<size_t>(
        1, std::min(limits_.registration_threads, slot_count_ / 2));
    for (size_t i = 0; i < threads; ++i)
        registrars_.emplace_back([this] { RunRegistrar(); });
}

ValkeyConnectionPool::~ValkeyConnectionPool() {
    {
        std::lock_guard lock(mutex_);
        stop_ = true;
    }
    work_.notify_all();
    for (auto& freed : slot_freed_) freed.notify_all();
    any_slot_.notify_all();
    for (auto& registrar : registrars_) registrar.join();
    // No lease is outstanding, so every registration can go.
    for (auto& [base, memory] : live_)
        for (size_t s = 0; s < slot_count_; ++s) FreeOnSlot(*memory, s);
    for (const auto& memory : removing_)
        for (size_t s = 0; s < slot_count_; ++s) FreeOnSlot(*memory, s);
    for (auto& slot : slots_)
        if (slot.client) ops_.close_client(slot.client);
    LogStatsIfChanged(/*now=*/true);
}

ValkeyConnectionPool::Lease ValkeyConnectionPool::Acquire(const void* buf,
                                                          size_t len) {
    std::unique_lock lock(mutex_);
    while (true) {
        // The piece holding the whole window, if the window lies in one.
        const Chunk* chunk = nullptr;
        const auto address = reinterpret_cast<uintptr_t>(buf);
        if (buf && len) {
            auto it = live_.upper_bound(address);
            if (it != live_.begin()) {
                const Memory& memory = *std::prev(it)->second;
                if (address >= memory.base &&
                    address + len <= memory.base + memory.size) {
                    const Chunk& candidate =
                        memory.chunks[(address - memory.base) /
                                      limits_.chunk_bytes];
                    if (address + len <= candidate.base + candidate.size)
                        chunk = &candidate;
                }
            }
        }
        size_t chosen = slot_count_;
        for (size_t s = 0; s < slot_count_; ++s) {
            if (slots_[s].busy || slots_[s].wanted) continue;
            if (chosen == slot_count_) chosen = s;
            if (chunk && chunk->states[s] == State::kReady) {
                chosen = s;
                break;
            }
        }
        if (chosen == slot_count_) {
            any_slot_.wait(lock);
            continue;
        }
        slots_[chosen].busy = true;
        std::optional<Window> window;
        if (chunk && chunk->states[chosen] == State::kReady)
            window = Window{chunk->handles[chosen], address - chunk->base};
        if (buf && len)
            ++(window ? stats_.window_transfers : stats_.fallback_transfers);
        return Lease(this, chosen, slots_[chosen].client, window);
    }
}

bool ValkeyConnectionPool::TakeSlot(std::unique_lock<std::mutex>& lock,
                                    size_t slot) {
    ++slots_[slot].wanted;
    slot_freed_[slot].wait(lock, [&] { return stop_ || !slots_[slot].busy; });
    --slots_[slot].wanted;
    if (stop_) return false;
    slots_[slot].busy = true;
    return true;
}

void ValkeyConnectionPool::ReleaseSlot(size_t slot) {
    bool wanted;
    {
        std::lock_guard lock(mutex_);
        slots_[slot].busy = false;
        wanted = slots_[slot].wanted > 0;
    }
    // A slot someone waits for goes to them; otherwise one Acquire wakes.
    if (wanted)
        slot_freed_[slot].notify_all();
    else
        any_slot_.notify_one();
}

void ValkeyConnectionPool::FreeOnSlot(Memory& memory, size_t slot) {
    std::vector<void*> handles;
    {
        std::lock_guard lock(mutex_);
        for (auto& chunk : memory.chunks) {
            if (chunk.states[slot] == State::kReady) {
                handles.push_back(chunk.handles[slot]);
                --chunk.copies;
                stats_.registered_bytes -= chunk.size;
            }
            chunk.handles[slot] = nullptr;
            chunk.states[slot] = State::kNone;
        }
    }
    for (void* handle : handles) ops_.free_region(handle);
}

void ValkeyConnectionPool::ResetSlot(size_t slot) {
    std::vector<std::shared_ptr<Memory>> memories;
    const void* client;
    {
        std::lock_guard lock(mutex_);
        for (auto& [base, memory] : live_) memories.push_back(memory);
        memories.insert(memories.end(), removing_.begin(), removing_.end());
        client = std::exchange(slots_[slot].client, nullptr);
    }
    // Registrations must go before their client.
    for (auto& memory : memories) FreeOnSlot(*memory, slot);
    if (client) ops_.close_client(client);
    {
        std::lock_guard lock(mutex_);
        pending_ = true;
    }
    work_.notify_all();
}

void ValkeyConnectionPool::AddMemory(void* base, size_t size) {
    if (!base || size == 0) return;
    const auto start = reinterpret_cast<uintptr_t>(base);
    {
        std::lock_guard lock(mutex_);
        auto next = live_.lower_bound(start);
        if (next != live_.end() && next->first < start + size) {
            LOG(WARNING) << "Valkey: not registering " << size << " bytes at "
                         << base << ", which overlaps memory already added";
            return;
        }
        if (next != live_.begin()) {
            const auto& previous = *std::prev(next)->second;
            if (previous.base + previous.size > start) {
                LOG(WARNING)
                    << "Valkey: not registering " << size << " bytes at "
                    << base << ", which overlaps memory already added";
                return;
            }
        }
        auto memory = std::make_shared<Memory>();
        memory->id = next_memory_id_++;
        memory->base = start;
        memory->size = size;
        for (size_t offset = 0; offset < size; offset += limits_.chunk_bytes) {
            memory->chunks.push_back(Chunk{
                start + offset, std::min(limits_.chunk_bytes, size - offset),
                std::vector<void*>(slot_count_, nullptr),
                std::vector<State>(slot_count_, State::kNone)});
        }
        live_.emplace(start, std::move(memory));
        ++stats_.memory_ranges;
        pending_ = true;
    }
    work_.notify_all();
}

void ValkeyConnectionPool::RemoveMemory(void* base) {
    std::shared_ptr<Memory> memory;
    std::vector<size_t> holders;
    {
        std::lock_guard lock(mutex_);
        auto it = live_.find(reinterpret_cast<uintptr_t>(base));
        if (it == live_.end()) return;
        memory = std::move(it->second);
        live_.erase(it);
        memory->live = false;  // no transfer or registration picks it now
        removing_.insert(memory);
        --stats_.memory_ranges;
        for (size_t s = 0; s < slot_count_; ++s)
            for (const auto& chunk : memory->chunks)
                if (chunk.states[s] == State::kReady ||
                    chunk.states[s] == State::kRegistering) {
                    holders.push_back(s);
                    break;
                }
    }
    // Holding a slot means no transfer on it can be using a registration,
    // and a registration in progress on it has finished.
    for (size_t s : holders) {
        {
            std::unique_lock lock(mutex_);
            if (!TakeSlot(lock, s)) break;  // stopping: the destructor frees
        }
        FreeOnSlot(*memory, s);
        ReleaseSlot(s);
    }
    {
        std::lock_guard lock(mutex_);
        removing_.erase(memory);
        pending_ = true;  // budget may have come back
    }
    work_.notify_all();
}

ValkeyConnectionPool::Stats ValkeyConnectionPool::GetStats() const {
    std::lock_guard lock(mutex_);
    return stats_;
}

std::optional<ValkeyConnectionPool::Job> ValkeyConnectionPool::NextJob() {
    // Breadth-first: the copy-th registration of every piece before any piece
    // gets the next, so memory is covered before it is covered twice.
    for (size_t copy = 0; copy < slot_count_; ++copy) {
        for (auto& [base, memory] : live_) {
            for (size_t c = 0; c < memory->chunks.size(); ++c) {
                const Chunk& chunk = memory->chunks[c];
                if (chunk.copies > copy) continue;
                if (stats_.registered_bytes + chunk.size > limits_.total_bytes)
                    continue;
                // Spread pieces over the slots rather than piling on slot 0.
                for (size_t k = 0; k < slot_count_; ++k) {
                    const size_t s = (memory->id + c + copy + k) % slot_count_;
                    if (chunk.states[s] == State::kNone && slots_[s].client &&
                        slots_[s].wanted == 0)
                        return Job{memory, c, s};
                }
            }
        }
    }
    return std::nullopt;
}

void ValkeyConnectionPool::RunRegistrar() {
    std::unique_lock lock(mutex_);
    while (!stop_) {
        if (!pending_) {
            work_.wait_for(lock, std::chrono::seconds(30),
                           [&] { return stop_ || pending_; });
            if (!pending_) {
                lock.unlock();
                LogStatsIfChanged();
                lock.lock();
            }
            continue;
        }
        auto job = NextJob();
        if (!job) {
            pending_ = false;
            lock.unlock();
            LogStatsIfChanged();
            lock.lock();
            continue;
        }
        if (!TakeSlot(lock, job->slot)) break;
        // Things may have changed while waiting for the slot.
        Chunk& chunk = job->memory->chunks[job->chunk];
        const void* client = slots_[job->slot].client;
        if (!job->memory->live || chunk.states[job->slot] != State::kNone ||
            !client ||
            stats_.registered_bytes + chunk.size > limits_.total_bytes) {
            lock.unlock();
            ReleaseSlot(job->slot);
            lock.lock();
            continue;
        }
        chunk.states[job->slot] = State::kRegistering;
        ++chunk.copies;
        stats_.registered_bytes += chunk.size;
        const uintptr_t base = chunk.base;
        const size_t size = chunk.size;
        lock.unlock();

        void* handle =
            ops_.register_region(client, reinterpret_cast<void*>(base), size);

        lock.lock();
        void* orphan = nullptr;
        if (!handle) {
            chunk.states[job->slot] = State::kFailed;  // not retried
            --chunk.copies;
            stats_.registered_bytes -= size;
            ++stats_.failed_registrations;
        } else if (!job->memory->live) {
            // RemoveMemory is waiting for this slot; free it here instead.
            chunk.states[job->slot] = State::kNone;
            --chunk.copies;
            stats_.registered_bytes -= size;
            orphan = handle;
        } else {
            chunk.handles[job->slot] = handle;
            chunk.states[job->slot] = State::kReady;
            ++stats_.registrations;
        }
        // Jobs other registrars skipped while this one held the slot.
        pending_ = true;
        lock.unlock();
        if (orphan) ops_.free_region(orphan);
        ReleaseSlot(job->slot);
        work_.notify_all();
        lock.lock();
    }
}

void ValkeyConnectionPool::LogStatsIfChanged(bool force) {
    Stats now;
    {
        std::lock_guard lock(mutex_);
        const auto time = std::chrono::steady_clock::now();
        if (!force && time - logged_at_ < std::chrono::seconds(30)) return;
        now = stats_;
        if (now.registrations == logged_.registrations &&
            now.failed_registrations == logged_.failed_registrations &&
            now.registered_bytes == logged_.registered_bytes &&
            now.window_transfers == logged_.window_transfers &&
            now.fallback_transfers == logged_.fallback_transfers)
            return;
        logged_ = now;
        logged_at_ = time;
    }
    LOG(INFO) << "Valkey registrations: memory_ranges=" << now.memory_ranges
              << ", registered_bytes=" << now.registered_bytes << " (limit "
              << limits_.total_bytes << ", piece " << limits_.chunk_bytes
              << ", connections " << slot_count_
              << "), registrations=" << now.registrations
              << ", failed=" << now.failed_registrations
              << ", window_transfers=" << now.window_transfers
              << ", fallback_transfers=" << now.fallback_transfers;
}

}  // namespace mooncake
