#pragma once

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "storage/distributed/object_storage_adapter.h"
#include "storage/distributed/valkey/valkey_driver.h"

namespace mooncake {

class ThreadPool;

// Bridges the distributed object-storage contract to Valkey with the
// valkey-large-object module. The adapter owns key naming and fans batches
// out over the driver's concurrency; the driver owns I/O.
class ValkeyObjectStorageAdapter final : public ObjectStorageAdapter {
   public:
    // Reads the driver and key prefix configuration from the environment.
    ValkeyObjectStorageAdapter();
    ValkeyObjectStorageAdapter(std::unique_ptr<ValkeyDriver> driver,
                               std::string key_prefix);
    ~ValkeyObjectStorageAdapter() override;

    tl::expected<void, ErrorCode> Put(const std::string& logical_key,
                                      std::span<const char> data) override;
    tl::expected<void, ErrorCode> PutV(const std::string& logical_key,
                                       const iovec* iov, int iovcnt) override;
    std::vector<tl::expected<void, ErrorCode>> PutBatch(
        const std::vector<ObjectPutRequest>& requests) override;
    tl::expected<size_t, ErrorCode> Get(const std::string& logical_key,
                                        void* buf, size_t len) override;
    std::vector<tl::expected<size_t, ErrorCode>> GetBatch(
        const std::vector<ObjectGetRequest>& requests) override;
    std::vector<tl::expected<size_t, ErrorCode>> GetBatchWithCompletion(
        const std::vector<ObjectGetRequest>& requests,
        const ReadCompletion& completed) override;
    tl::expected<bool, ErrorCode> Exists(
        const std::string& logical_key) override;
    tl::expected<void, ErrorCode> Delete(
        const std::string& logical_key) override;
    ObjectStorageIoResults DeleteBatch(
        std::span<const std::string> logical_keys) override;
    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override;

    tl::expected<void, ErrorCode> Init() override;
    void RegisterBuffer(void* base, size_t size) override;
    void UnregisterBuffer(void* base) override;
    ValkeyRegistrationStats RegistrationStats() const;
    const char* GetName() const override { return kValkeyAdapterName; }

   private:
    std::string WireKey(const std::string& logical_key) const;
    // Runs op(i) for i in [0, count) on the workers, calling done(i) on this
    // thread as each finishes. Returns only after every op has finished.
    void RunBatch(size_t count, const std::function<void(size_t)>& op,
                  const std::function<void(size_t)>& done);

    std::unique_ptr<ValkeyDriver> driver_;
    std::string key_prefix_;
    std::unique_ptr<ThreadPool> workers_;
    bool initialized_ = false;
    // Memory registered before Init(), handed to the driver once it is up.
    mutable std::mutex buffers_mutex_;
    std::map<void*, size_t> pending_buffers_;
};

}  // namespace mooncake
