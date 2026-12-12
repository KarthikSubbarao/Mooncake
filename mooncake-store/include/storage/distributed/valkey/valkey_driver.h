#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/valkey/valkey_connection_pool.h"
#include "types.h"

namespace mooncake {

inline constexpr char kValkeyAdapterName[] = "valkey-large-object";

/**
 * The client-facing boundary of the Valkey DFS backend. A driver talks to a
 * Valkey deployment running the valkey-large-object module, whose BLOB
 * commands move each value by server-initiated RDMA: the server reads a SET
 * value out of, and writes a GET value into, caller memory.
 *
 * Every call blocks until the server replies. Up to Concurrency() calls may
 * run at once from different threads; the adapter never exceeds that.
 */
class ValkeyDriver {
   public:
    virtual ~ValkeyDriver() = default;

    virtual tl::expected<void, ErrorCode> Init() = 0;
    virtual size_t Concurrency() const = 0;

    // Stores `size` bytes from `data`, replacing any existing value.
    virtual tl::expected<void, ErrorCode> Set(std::string_view key,
                                              const void* data,
                                              size_t size) = 0;
    // Fills `buf` with the value and returns its length. A missing key is
    // OBJECT_NOT_FOUND; a value larger than `len` is refused by the server
    // before anything is written.
    virtual tl::expected<size_t, ErrorCode> Get(std::string_view key, void* buf,
                                                size_t len) = 0;
    // A missing key is success.
    virtual tl::expected<void, ErrorCode> Delete(std::string_view key) = 0;

    // Host memory that stays mapped until UnregisterMemory(base). Transfers
    // into it may reuse a registration instead of registering their buffer.
    // Called after Init().
    virtual void RegisterMemory(void* /*base*/, size_t /*size*/) {}
    // Returns once nothing the driver holds lets the server reach the memory
    // added at `base`.
    virtual void UnregisterMemory(void* /*base*/) {}
    virtual ValkeyRegistrationStats RegistrationStats() const { return {}; }
};

// Builds the GLIDE-backed driver from MOONCAKE_VALKEY_* variables.
// NOT_SUPPORTED when Mooncake was built without USE_VALKEY.
tl::expected<std::unique_ptr<ValkeyDriver>, ErrorCode>
CreateGlideValkeyDriver();

}  // namespace mooncake
