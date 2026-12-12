#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "device/accelerator_registry.h"
#include "pinned_host_buffer.h"

namespace mooncake {

/**
 * PinnedBufferPool: Thread-safe pool of reusable pinned host memory buffers.
 *
 * Platform-specific pinned host allocation is delegated to AcceleratorDevice.
 *
 * Pinned memory provides 10x~100x higher D2H bandwidth than pageable memory.
 * Falls back to new char[] if pinned allocation fails.
 *
 * The pool enforces a maximum number of cached buffers (kDefaultMaxPoolSize).
 * When the pool is full, Release() frees the buffer immediately instead of
 * caching it, preventing unbounded pinned memory growth.
 */
class PinnedBufferPool {
   public:
    static constexpr size_t kDefaultMaxPoolSize = 32;

    struct Buffer {
        PinnedHostBuffer pinned_host;
        std::unique_ptr<char[]> pageable_host;
        char* data = nullptr;
        size_t capacity = 0;

        Buffer() = default;
        explicit Buffer(PinnedHostBuffer pinned_host)
            : pinned_host(std::move(pinned_host)),
              data(static_cast<char*>(this->pinned_host.addr)),
              capacity(this->pinned_host.size) {}

        static Buffer Pageable(size_t size) {
            Buffer buf;
            buf.pageable_host = std::make_unique<char[]>(size);
            buf.data = buf.pageable_host.get();
            buf.capacity = size;
            return buf;
        }

        Buffer(const Buffer&) = delete;
        Buffer& operator=(const Buffer&) = delete;
        Buffer(Buffer&& other) noexcept
            : pinned_host(std::move(other.pinned_host)),
              pageable_host(std::move(other.pageable_host)),
              data(other.data),
              capacity(other.capacity) {
            other.data = nullptr;
            other.capacity = 0;
        }
        Buffer& operator=(Buffer&& other) noexcept {
            if (this != &other) {
                pinned_host = std::move(other.pinned_host);
                pageable_host = std::move(other.pageable_host);
                data = other.data;
                capacity = other.capacity;
                other.data = nullptr;
                other.capacity = 0;
            }
            return *this;
        }
    };

    // Told about each pinned buffer: registered=true after it is allocated,
    // registered=false before it is freed. Never called under the pool's lock.
    using MemoryHook =
        std::function<void(void* base, size_t size, bool registered)>;

    explicit PinnedBufferPool(size_t max_pool_size = kDefaultMaxPoolSize)
        : max_pool_size_(max_pool_size) {}

    // Set before the first Acquire: buffers allocated earlier are not reported.
    void SetMemoryHook(MemoryHook hook) {
        std::lock_guard<std::mutex> lk(mutex_);
        hook_ = std::move(hook);
    }

    ~PinnedBufferPool() { Clear(); }

    Buffer Acquire(size_t size) {
        {
            std::lock_guard<std::mutex> lk(mutex_);
            for (size_t i = 0; i < pool_.size(); ++i) {
                if (pool_[i].capacity >= size) {
                    Buffer buf = std::move(pool_[i]);
                    if (i != pool_.size() - 1) {
                        pool_[i] = std::move(pool_.back());
                    }
                    pool_.pop_back();
                    return buf;
                }
            }
        }
        Buffer buf = AllocNew(size);
        if (buf.pinned_host.addr) {
            if (auto hook = Hook()) hook(buf.data, buf.capacity, true);
        }
        return buf;
    }

    // Never falls back to pageable memory.
    static Buffer AllocatePinned(size_t size) {
        auto accelerators =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        for (auto* accelerator : accelerators.Devices()) {
            auto host = accelerator->AllocatePinnedHost(size);
            if (host.addr) return Buffer(std::move(host));
        }
        return {};
    }

    void Release(Buffer buf) {
        MemoryHook hook;
        {
            std::lock_guard<std::mutex> lk(mutex_);
            if (pool_.size() < max_pool_size_) {
                pool_.push_back(std::move(buf));
                return;
            }
            hook = hook_;
        }
        // Pool full: free immediately to bound pinned memory usage.
        FreeBuffer(buf, hook);
    }

    void Clear() {
        std::vector<Buffer> buffers;
        MemoryHook hook;
        {
            std::lock_guard<std::mutex> lk(mutex_);
            buffers.swap(pool_);
            hook = hook_;
        }
        for (auto& buf : buffers) {
            FreeBuffer(buf, hook);
        }
    }

   private:
    static Buffer AllocNew(size_t size) {
        auto pinned = AllocatePinned(size);
        if (pinned.data) return pinned;
        return Buffer::Pageable(size);
    }

    MemoryHook Hook() {
        std::lock_guard<std::mutex> lk(mutex_);
        return hook_;
    }

    static void FreeBuffer(Buffer& buf, const MemoryHook& hook) {
        if (hook && buf.pinned_host.addr) hook(buf.data, buf.capacity, false);
        buf.pinned_host.reset();
        buf.pageable_host.reset();
        buf = {};
    }

    const size_t max_pool_size_;
    std::mutex mutex_;
    std::vector<Buffer> pool_;
    MemoryHook hook_;
};

}  // namespace mooncake
