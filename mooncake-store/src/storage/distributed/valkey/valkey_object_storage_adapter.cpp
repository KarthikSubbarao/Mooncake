#include "storage/distributed/valkey/valkey_object_storage_adapter.h"

#include <array>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <mutex>
#include <utility>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"
#include "thread_pool.h"

namespace mooncake {
namespace {

template <typename T>
std::vector<tl::expected<T, ErrorCode>> Errors(size_t count, ErrorCode error) {
    std::vector<tl::expected<T, ErrorCode>> results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i)
        results.emplace_back(tl::make_unexpected(error));
    return results;
}

}  // namespace

ValkeyObjectStorageAdapter::ValkeyObjectStorageAdapter()
    : key_prefix_(Environ::ReadOr(
          ValkeyEnvironmentVariables::MOONCAKE_VALKEY_KEY_PREFIX,
          std::string("mooncake:"))) {}

ValkeyObjectStorageAdapter::ValkeyObjectStorageAdapter(
    std::unique_ptr<ValkeyDriver> driver, std::string key_prefix)
    : driver_(std::move(driver)), key_prefix_(std::move(key_prefix)) {}

ValkeyObjectStorageAdapter::~ValkeyObjectStorageAdapter() = default;

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::Init() {
    if (initialized_) return {};
    if (!driver_) {
        auto driver = CreateGlideValkeyDriver();
        if (!driver) return tl::make_unexpected(driver.error());
        driver_ = std::move(*driver);
    }
    auto init = driver_->Init();
    if (!init) return init;
    if (driver_->Concurrency() == 0)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    try {
        if (driver_->Concurrency() > 1)
            workers_ = std::make_unique<ThreadPool>(driver_->Concurrency());
    } catch (...) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    {
        std::lock_guard lock(buffers_mutex_);
        for (const auto& [base, size] : pending_buffers_)
            driver_->RegisterMemory(base, size);
        pending_buffers_.clear();
        initialized_ = true;
    }
    LOG(INFO) << "Valkey DFS backend initialized, key_prefix=" << key_prefix_
              << ", concurrency=" << driver_->Concurrency();
    return {};
}

void ValkeyObjectStorageAdapter::RegisterBuffer(void* base, size_t size) {
    std::lock_guard lock(buffers_mutex_);
    if (initialized_)
        driver_->RegisterMemory(base, size);
    else
        pending_buffers_[base] = size;
}

ValkeyRegistrationStats ValkeyObjectStorageAdapter::RegistrationStats() const {
    std::lock_guard lock(buffers_mutex_);
    return initialized_ ? driver_->RegistrationStats()
                        : ValkeyRegistrationStats{};
}

void ValkeyObjectStorageAdapter::UnregisterBuffer(void* base) {
    {
        std::lock_guard lock(buffers_mutex_);
        if (!initialized_) {
            pending_buffers_.erase(base);
            return;
        }
    }
    // Waits for transfers on the memory, so not under the lock.
    driver_->UnregisterMemory(base);
}

// Valkey keys are binary-safe, so the logical key needs no encoding; the
// prefix keeps Mooncake's objects in their own namespace.
std::string ValkeyObjectStorageAdapter::WireKey(
    const std::string& logical_key) const {
    return key_prefix_ + logical_key;
}

void ValkeyObjectStorageAdapter::RunBatch(
    size_t count, const std::function<void(size_t)>& op,
    const std::function<void(size_t)>& done) {
    if (!workers_ || count <= 1) {
        for (size_t i = 0; i < count; ++i) {
            op(i);
            done(i);
        }
        return;
    }
    std::mutex mutex;
    std::condition_variable changed;
    std::deque<size_t> finished;
    size_t outstanding = 0;
    // Every op borrows caller buffers, so nothing returns, or rethrows from
    // done(), before the last op has finished.
    struct Drain {
        std::mutex& mutex;
        std::condition_variable& changed;
        size_t& outstanding;
        ~Drain() {
            std::unique_lock lock(mutex);
            changed.wait(lock, [&] { return outstanding == 0; });
        }
    } drain{mutex, changed, outstanding};
    for (size_t i = 0; i < count; ++i) {
        {
            std::lock_guard lock(mutex);
            ++outstanding;
        }
        try {
            workers_->enqueue([&, i] {
                op(i);
                std::lock_guard lock(mutex);
                finished.push_back(i);
                --outstanding;
                changed.notify_all();
            });
        } catch (...) {
            std::lock_guard lock(mutex);
            --outstanding;
            throw;
        }
    }
    for (size_t notified = 0; notified < count; ++notified) {
        size_t i;
        {
            std::unique_lock lock(mutex);
            changed.wait(lock, [&] { return !finished.empty(); });
            i = finished.front();
            finished.pop_front();
        }
        done(i);
    }
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::Put(
    const std::string& key, std::span<const char> data) {
    iovec iov{const_cast<char*>(data.data()), data.size()};
    return PutV(key, &iov, 1);
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::PutV(
    const std::string& key, const iovec* iov, int iovcnt) {
    auto results = PutBatch({{key, iov, iovcnt}});
    return std::move(results.front());
}

std::vector<tl::expected<void, ErrorCode>> ValkeyObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    if (!initialized_)
        return Errors<void>(requests.size(), ErrorCode::INTERNAL_ERROR);
    auto results = Errors<void>(requests.size(), ErrorCode::INVALID_PARAMS);
    RunBatch(
        requests.size(),
        [&](size_t i) {
            const auto& request = requests[i];
            if (request.logical_key.empty() || !request.iov ||
                request.iovcnt <= 0)
                return;
            size_t size = 0;
            for (int j = 0; j < request.iovcnt; ++j) {
                if (!request.iov[j].iov_base || request.iov[j].iov_len == 0)
                    return;
                size += request.iov[j].iov_len;
            }
            const auto key = WireKey(request.logical_key);
            try {
                if (request.iovcnt == 1) {
                    results[i] =
                        driver_->Set(key, request.iov[0].iov_base, size);
                    return;
                }
                // One BLOB.RDMA_SET reads one window, so a scattered value
                // is gathered first.
                std::vector<char> value(size);
                size_t offset = 0;
                for (int j = 0; j < request.iovcnt; ++j) {
                    std::memcpy(value.data() + offset, request.iov[j].iov_base,
                                request.iov[j].iov_len);
                    offset += request.iov[j].iov_len;
                }
                results[i] = driver_->Set(key, value.data(), size);
            } catch (...) {
                results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        },
        [](size_t) {});
    return results;
}

tl::expected<size_t, ErrorCode> ValkeyObjectStorageAdapter::Get(
    const std::string& key, void* buf, size_t len) {
    auto results = GetBatch({{key, buf, len}});
    return std::move(results.front());
}

std::vector<tl::expected<size_t, ErrorCode>>
ValkeyObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    return GetBatchWithCompletion(requests, {});
}

std::vector<tl::expected<size_t, ErrorCode>>
ValkeyObjectStorageAdapter::GetBatchWithCompletion(
    const std::vector<ObjectGetRequest>& requests,
    const ReadCompletion& completed) {
    auto results = Errors<size_t>(
        requests.size(),
        initialized_ ? ErrorCode::INVALID_PARAMS : ErrorCode::INTERNAL_ERROR);
    RunBatch(
        requests.size(),
        [&](size_t i) {
            const auto& request = requests[i];
            if (!initialized_ || request.logical_key.empty() ||
                !request.buffer || request.size == 0)
                return;
            try {
                results[i] = driver_->Get(WireKey(request.logical_key),
                                          request.buffer, request.size);
            } catch (...) {
                results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        },
        [&](size_t i) {
            if (completed) completed(i, results[i]);
        });
    return results;
}

// Master metadata is the authority on existence and the key listing, as for
// the other key-value DFS backends.
tl::expected<bool, ErrorCode> ValkeyObjectStorageAdapter::Exists(
    const std::string&) {
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
ValkeyObjectStorageAdapter::ListKeys() {
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

tl::expected<void, ErrorCode> ValkeyObjectStorageAdapter::Delete(
    const std::string& key) {
    const std::array<std::string, 1> keys{key};
    auto results = DeleteBatch(keys);
    return std::move(results.front());
}

ObjectStorageIoResults ValkeyObjectStorageAdapter::DeleteBatch(
    std::span<const std::string> keys) {
    if (!initialized_)
        return Errors<void>(keys.size(), ErrorCode::INTERNAL_ERROR);
    auto results = Errors<void>(keys.size(), ErrorCode::INVALID_PARAMS);
    RunBatch(
        keys.size(),
        [&](size_t i) {
            if (keys[i].empty()) return;
            try {
                results[i] = driver_->Delete(WireKey(keys[i]));
            } catch (...) {
                results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        },
        [](size_t) {});
    return results;
}

}  // namespace mooncake
