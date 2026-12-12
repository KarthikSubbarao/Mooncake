#include "storage/distributed/valkey/valkey_driver.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"

#ifdef MOONCAKE_HAVE_GLIDE
#include "connection_request.pb.h"  // generated from GLIDE's .proto

// GLIDE's cbindgen header has no extern "C" guard and many unscoped
// enumerators, so it gets its own namespace.
namespace glide {
extern "C" {
#include <glide_ffi.h>
}
}  // namespace glide
#endif

namespace mooncake {
namespace {
#ifdef MOONCAKE_HAVE_GLIDE

struct Config {
    std::vector<std::pair<std::string, uint16_t>> addresses;
    bool cluster_mode = false;
    bool tls = false;
    std::string username;
    std::string password;
    // GLIDE's sync client blocks for a whole transfer and a region carries
    // one transfer, so each connection runs one transfer at a time and this
    // is the backend's concurrency.
    size_t connections = 8;
    std::string rdma_provider = "efa-direct";
    // Fabric domains, as `fi_info -p efa` names them, taken round-robin by
    // the connections. Empty lets the provider choose.
    std::vector<std::string> rdma_interfaces;
    // Bounds non-transfer commands; GLIDE applies no timeout to a transfer.
    uint32_t request_timeout_ms = 5000;
    // Memory kept registered across transfers; see ValkeyConnectionPool.
    ValkeyRegistrationLimits registration;
};

std::vector<std::string> SplitList(const std::string& list) {
    std::vector<std::string> items;
    std::stringstream stream(list);
    std::string item;
    while (std::getline(stream, item, ','))
        if (!item.empty()) items.push_back(item);
    return items;
}

tl::expected<Config, ErrorCode> ReadConfig() {
    using Variables = ValkeyEnvironmentVariables;
    Config config;
    for (const auto& address : SplitList(Environ::ReadOr(
             Variables::MOONCAKE_VALKEY_ADDRESSES, std::string()))) {
        const auto colon = address.rfind(':');
        int port = 0;
        try {
            if (colon != std::string::npos)
                port = std::stoi(address.substr(colon + 1));
        } catch (...) {
        }
        if (colon == 0 || colon == std::string::npos || port <= 0 ||
            port > 65535) {
            LOG(ERROR) << "Valkey: invalid address " << address
                       << ", expected host:port";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.addresses.emplace_back(address.substr(0, colon),
                                      static_cast<uint16_t>(port));
    }
    config.cluster_mode = Environ::ReadOr(
        Variables::MOONCAKE_VALKEY_CLUSTER_MODE, config.cluster_mode);
    config.tls = Environ::ReadOr(Variables::MOONCAKE_VALKEY_TLS, config.tls);
    config.username =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_USERNAME, config.username);
    config.password =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_PASSWORD, config.password);
    const int connections =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_CONNECTIONS,
                        static_cast<int>(config.connections));
    config.rdma_provider = Environ::ReadOr(
        Variables::MOONCAKE_VALKEY_RDMA_PROVIDER, config.rdma_provider);
    config.rdma_interfaces = SplitList(Environ::ReadOr(
        Variables::MOONCAKE_VALKEY_RDMA_INTERFACES, std::string()));
    const int timeout_ms =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_REQUEST_TIMEOUT_MS,
                        static_cast<int>(config.request_timeout_ms));
    const auto region_bytes =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_REGION_BYTES,
                        static_cast<int64_t>(config.registration.chunk_bytes));
    const auto registered_bytes_limit =
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_REGISTERED_BYTES_LIMIT,
                        static_cast<int64_t>(config.registration.total_bytes));

    if (config.addresses.empty()) {
        LOG(ERROR) << "Valkey: MOONCAKE_VALKEY_ADDRESSES is not set";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (connections <= 0 || timeout_ms <= 0 || region_bytes <= 0 ||
        registered_bytes_limit < 0 ||
        (config.rdma_provider != "efa-direct" &&
         config.rdma_provider != "tcp") ||
        (!config.username.empty() && config.password.empty())) {
        LOG(ERROR) << "Valkey: invalid configuration, connections="
                   << connections << ", request_timeout_ms=" << timeout_ms
                   << ", rdma_provider=" << config.rdma_provider
                   << ", region_bytes=" << region_bytes
                   << ", registered_bytes_limit=" << registered_bytes_limit
                   << ", username set without a password="
                   << (!config.username.empty() && config.password.empty());
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.connections = static_cast<size_t>(connections);
    config.request_timeout_ms = static_cast<uint32_t>(timeout_ms);
    config.registration.chunk_bytes = static_cast<size_t>(region_bytes);
    config.registration.total_bytes =
        static_cast<size_t>(registered_bytes_limit);
    return config;
}

const char* ErrorText(const char* message) {
    return message ? message : "unknown error";
}

class GlideValkeyDriver final : public ValkeyDriver {
   public:
    explicit GlideValkeyDriver(Config config) : config_(std::move(config)) {}

    // The pool frees its registrations, then closes its clients.
    ~GlideValkeyDriver() override = default;

    tl::expected<void, ErrorCode> Init() override {
        if (!glide::rdma_usable()) {
            LOG(ERROR) << "Valkey: GLIDE cannot open a fabric; check that "
                          "libfabric is installed (GLIDE_LIBFABRIC_PATH "
                          "overrides its location)";
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        std::vector<const void*> clients;
        for (size_t i = 0; i < config_.connections; ++i) {
            const void* client = Open(next_index_++);
            if (!client) {
                for (const void* opened : clients) glide::close_client(opened);
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            clients.push_back(client);
        }
        ValkeyRegistrationOps ops;
        ops.register_region = [](const void* client, void* base,
                                 size_t size) -> void* {
            return Register(client, base, size);
        };
        ops.free_region = [this](void* handle) {
            FreeRegion(static_cast<glide::RdmaRegion*>(handle));
        };
        ops.close_client = [](const void* client) {
            glide::close_client(client);
        };
        pool_ = std::make_unique<ValkeyConnectionPool>(
            std::move(clients), std::move(ops), config_.registration);
        return {};
    }

    void RegisterMemory(void* base, size_t size) override {
        if (pool_) pool_->AddMemory(base, size);
    }

    void UnregisterMemory(void* base) override {
        if (pool_) pool_->RemoveMemory(base);
    }

    ValkeyRegistrationStats RegistrationStats() const override {
        return pool_ ? pool_->GetStats() : ValkeyRegistrationStats{};
    }

    size_t Concurrency() const override { return config_.connections; }

    tl::expected<void, ErrorCode> Set(std::string_view key, const void* data,
                                      size_t size) override {
        auto result =
            Transfer(/*write=*/true, key, const_cast<void*>(data), size);
        if (!result) return tl::make_unexpected(result.error());
        return {};
    }

    tl::expected<size_t, ErrorCode> Get(std::string_view key, void* buf,
                                        size_t len) override {
        return Transfer(/*write=*/false, key, buf, len);
    }

    tl::expected<void, ErrorCode> Delete(std::string_view key) override {
        auto lease = pool_->Acquire();
        const void* client = Connected(lease);
        if (!client) return tl::make_unexpected(ErrorCode::RPC_FAIL);
        static constexpr char kDel[] = "DEL";
        const uintptr_t args[] = {reinterpret_cast<uintptr_t>(kDel),
                                  reinterpret_cast<uintptr_t>(key.data())};
        const unsigned long lens[] = {sizeof(kDel) - 1, key.size()};
        glide::CommandResult* result = glide::command(
            client, 0, glide::CustomCommand, 2, args, lens, nullptr, 0, 0);
        tl::expected<void, ErrorCode> status;
        if (!result || result->command_error) {
            LOG(ERROR) << "Valkey: DEL failed: "
                       << ErrorText(
                              result && result->command_error
                                  ? result->command_error->command_error_message
                                  : nullptr);
            status = tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        glide::free_command_result(result);
        return status;
    }

   private:
    // The slot's client, reconnecting a slot left empty by a failed
    // reconnect or by a transfer that ended without a server reply.
    const void* Connected(ValkeyConnectionPool::Lease& lease) {
        if (const void* client = lease.client()) return client;
        const void* client = Open(next_index_++);
        if (client) lease.set_client(client);
        return client;
    }

    // Registers [base, base + size) on `client`, or returns null.
    static glide::RdmaRegion* Register(const void* client, void* base,
                                       size_t size) {
        glide::RdmaRegistration* registration = glide::register_rdma_region(
            client, static_cast<uint8_t*>(base), size);
        glide::RdmaRegion* region =
            registration ? registration->region : nullptr;
        if (!region)
            LOG(ERROR) << "Valkey: registering " << size << " bytes failed: "
                       << ErrorText(registration ? registration->error_message
                                                 : nullptr);
        glide::free_rdma_registration(registration);
        return region;
    }

    // Frees a region no transfer is using. The memory may be reused once
    // this returns, so it waits until the server can no longer reach it.
    void FreeRegion(glide::RdmaRegion* region) {
        glide::RdmaMemoryHold* hold = glide::free_rdma_region(region);
        if (!hold) return;
        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(config_.request_timeout_ms);
        while (!glide::rdma_memory_released(hold) &&
               !glide::rdma_memory_leaked(hold) &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (!glide::rdma_memory_released(hold))
            LOG(ERROR) << "Valkey: the server may still reach a buffer "
                          "after a failed transfer";
        glide::free_rdma_memory_hold(hold);
    }

    const void* Open(size_t index) {
        connection_request::ConnectionRequest request;
        for (const auto& [host, port] : config_.addresses) {
            auto* address = request.add_addresses();
            address->set_host(host);
            address->set_port(port);
        }
        if (config_.tls) request.set_tls_mode(connection_request::SecureTls);
        request.set_cluster_mode_enabled(config_.cluster_mode);
        request.set_request_timeout(config_.request_timeout_ms);
        request.set_connection_timeout(config_.request_timeout_ms);
        if (!config_.password.empty()) {
            auto* auth = request.mutable_authentication_info();
            auth->set_password(config_.password);
            auth->set_username(config_.username);
        }
        auto* rdma = request.mutable_rdma_config();
        if (config_.rdma_provider == "tcp")
            rdma->mutable_tcp();
        else
            rdma->mutable_efa_direct();
        if (!config_.rdma_interfaces.empty())
            rdma->set_interface(
                config_
                    .rdma_interfaces[index % config_.rdma_interfaces.size()]);
        const std::string bytes = request.SerializeAsString();

        glide::ClientType type = {};
        type.tag = glide::SyncClient;
        const glide::ConnectionResponse* response =
            glide::create_client(reinterpret_cast<const uint8_t*>(bytes.data()),
                                 bytes.size(), &type, nullptr, nullptr, 0);
        const void* client = response ? response->conn_ptr : nullptr;
        if (!client)
            LOG(ERROR) << "Valkey: connecting failed: "
                       << ErrorText(response
                                        ? response->connection_error_message
                                        : nullptr);
        if (response)
            glide::free_connection_response(
                const_cast<glide::ConnectionResponse*>(response));
        return client;
    }

    // Sends a window of a registration the slot keeps when one holds the
    // buffer; otherwise registers the buffer for this one transfer, so any
    // host memory works without a staging copy.
    tl::expected<size_t, ErrorCode> Transfer(bool write, std::string_view key,
                                             void* buf, size_t len) {
        auto lease = pool_->Acquire(buf, len);
        const void* client = Connected(lease);
        if (!client) return tl::make_unexpected(ErrorCode::RPC_FAIL);
        const bool kept = lease.window().has_value();
        glide::RdmaRegion* region =
            kept ? static_cast<glide::RdmaRegion*>(lease.window()->handle)
                 : Register(client, buf, len);
        if (!region) return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        const size_t offset = kept ? lease.window()->offset : 0;

        const auto* key_bytes = reinterpret_cast<const uint8_t*>(key.data());
        glide::RdmaResult* result =
            write ? glide::rdma_set(client, key_bytes, key.size(), region,
                                    offset, len, glide::Skip, 0)
                  : glide::rdma_get(client, key_bytes, key.size(), region,
                                    offset, len);
        tl::expected<size_t, ErrorCode> status = len;
        if (result->error_message) {
            LOG(ERROR) << "Valkey: "
                       << (write ? "BLOB.RDMA_SET" : "BLOB.RDMA_GET")
                       << " failed: " << result->error_message;
            status = tl::make_unexpected(write ? ErrorCode::FILE_WRITE_FAIL
                                               : ErrorCode::FILE_READ_FAIL);
        } else if (!write && !result->found) {
            status = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        } else if (!write) {
            status = result->bytes_written;
        }
        const bool closed = result->region_closed;
        glide::free_rdma_result(result);

        // The caller may reuse its buffer once this returns, so a region made
        // for this transfer goes now; a kept one stays for the next.
        if (!kept) FreeRegion(region);
        // The transfer ended without the server's reply, so GLIDE revoked the
        // region: replace the connection along with every region it keeps.
        if (closed) lease.Reset();
        return status;
    }

    const Config config_;
    std::unique_ptr<ValkeyConnectionPool> pool_;
    // Picks the fabric interface of a reconnecting slot.
    std::atomic<size_t> next_index_{0};
};

#endif  // MOONCAKE_HAVE_GLIDE
}  // namespace

tl::expected<std::unique_ptr<ValkeyDriver>, ErrorCode>
CreateGlideValkeyDriver() {
#ifdef MOONCAKE_HAVE_GLIDE
    auto config = ReadConfig();
    if (!config) return tl::make_unexpected(config.error());
    return std::unique_ptr<ValkeyDriver>(
        std::make_unique<GlideValkeyDriver>(std::move(*config)));
#else
    LOG(ERROR) << "Valkey DFS backend requires a build with -DUSE_VALKEY=ON";
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

}  // namespace mooncake
