#include "storage/distributed/valkey/valkey_driver.h"

#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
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
    // Each connection keeps a buffer of this size registered for its
    // lifetime, and values up to this size are copied through it instead of
    // registering the caller's memory for every transfer. 0 turns it off.
    size_t staging_bytes = 16 << 20;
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
    config.staging_bytes = static_cast<size_t>(
        Environ::ReadOr(Variables::MOONCAKE_VALKEY_STAGING_BYTES,
                        static_cast<uint64_t>(config.staging_bytes)));

    if (config.addresses.empty()) {
        LOG(ERROR) << "Valkey: MOONCAKE_VALKEY_ADDRESSES is not set";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (connections <= 0 || timeout_ms <= 0 ||
        (config.rdma_provider != "efa-direct" &&
         config.rdma_provider != "tcp") ||
        (!config.username.empty() && config.password.empty())) {
        LOG(ERROR) << "Valkey: invalid configuration, connections="
                   << connections << ", request_timeout_ms=" << timeout_ms
                   << ", rdma_provider=" << config.rdma_provider
                   << ", username set without a password="
                   << (!config.username.empty() && config.password.empty());
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.connections = static_cast<size_t>(connections);
    config.request_timeout_ms = static_cast<uint32_t>(timeout_ms);
    return config;
}

const char* ErrorText(const char* message) {
    return message ? message : "unknown error";
}

class GlideValkeyDriver final : public ValkeyDriver {
   public:
    explicit GlideValkeyDriver(Config config) : config_(std::move(config)) {}

    ~GlideValkeyDriver() override {
        for (auto& slot : slots_) {
            CloseSlot(*slot);
            FreeStaging(*slot);
        }
    }

    tl::expected<void, ErrorCode> Init() override {
        if (!glide::rdma_usable()) {
            LOG(ERROR) << "Valkey: GLIDE cannot open a fabric; check that "
                          "libfabric is installed (GLIDE_LIBFABRIC_PATH "
                          "overrides its location)";
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        for (size_t i = 0; i < config_.connections; ++i) {
            slots_.push_back(std::make_unique<Slot>());
            OpenSlot(*slots_.back());
            if (!slots_.back()->client)
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            idle_.push_back(slots_.back().get());
        }
        if (config_.staging_bytes > 0)
            LOG(INFO) << "Valkey: values up to " << config_.staging_bytes
                      << " bytes go through a registered staging buffer on "
                         "each connection";
        if (!config_.cluster_mode)
            return CheckNotCluster(slots_.front()->client);
        return {};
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
        Lease lease(*this);
        if (!lease.slot->client)
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        if (!Command(lease.slot->client, {"DEL", key}))
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        return {};
    }

   private:
    // Sends one command and passes its reply to `read`. False, with the error
    // logged, when the command failed.
    bool Command(
        const void* client, std::initializer_list<std::string_view> argv,
        const std::function<void(const glide::CommandResponse&)>& read = {}) {
        std::vector<uintptr_t> args;
        std::vector<unsigned long> lens;
        for (const auto arg : argv) {
            args.push_back(reinterpret_cast<uintptr_t>(arg.data()));
            lens.push_back(arg.size());
        }
        glide::CommandResult* result =
            glide::command(client, 0, glide::CustomCommand, args.size(),
                           args.data(), lens.data(), nullptr, 0, 0);
        const bool ok = result && !result->command_error;
        if (!ok)
            LOG(ERROR) << "Valkey: " << *argv.begin() << " failed: "
                       << ErrorText(
                              result && result->command_error
                                  ? result->command_error->command_error_message
                                  : nullptr);
        else if (read && result->response)
            read(*result->response);
        glide::free_command_result(result);
        return ok;
    }

    // A standalone client works against a cluster only while one shard owns
    // every slot, and its commands fail with MOVED once the cluster scales
    // out, so the mismatch is refused up front.
    tl::expected<void, ErrorCode> CheckNotCluster(const void* client) {
        std::string info;
        if (!Command(client, {"INFO", "cluster"},
                     [&](const glide::CommandResponse& reply) {
                         if (reply.response_type == glide::String &&
                             reply.string_value)
                             info.assign(reply.string_value,
                                         reply.string_value_len);
                     }))
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        if (info.find("cluster_enabled:1") != std::string::npos) {
            LOG(ERROR) << "Valkey: the server runs in cluster mode; set "
                          "MOONCAKE_VALKEY_CLUSTER_MODE=true";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        return {};
    }

    // One connection and its staging buffer, used by one call at a time.
    // The staging region belongs to the connection, so it is registered
    // again whenever the connection is replaced.
    struct Slot {
        const void* client = nullptr;
        char* staging = nullptr;
        // NUMA node the staging pages were placed on, -1 for no preference.
        int staging_node = -1;
        glide::RdmaRegion* staging_region = nullptr;
    };

    // Borrows one of the fixed connection slots for one call. A slot left
    // without a connection, by a failed reconnect or by a transfer that ended
    // without a server reply (GLIDE then revokes the connection's regions),
    // reconnects here.
    struct Lease {
        explicit Lease(GlideValkeyDriver& driver) : driver(driver) {
            {
                std::unique_lock lock(driver.mutex_);
                driver.changed_.wait(lock,
                                     [&] { return !driver.idle_.empty(); });
                slot = driver.idle_.back();
                driver.idle_.pop_back();
            }
            if (!slot->client) driver.OpenSlot(*slot);
        }
        ~Lease() {
            std::lock_guard lock(driver.mutex_);
            driver.idle_.push_back(slot);
            driver.changed_.notify_one();
        }
        GlideValkeyDriver& driver;
        Slot* slot = nullptr;
    };

    // Connects the slot and registers its staging buffer. Without a staging
    // region the slot still works, registering every transfer.
    void OpenSlot(Slot& slot) {
        const size_t index = next_index_++;
        slot.client = Open(index);
        if (!slot.client || config_.staging_bytes == 0) return;
        // The server writes a GET straight into the staging pages, so they
        // live on the NIC's NUMA node. A NIC on the other socket halves GET
        // throughput and, on a p5.48xlarge, made a few reads fail GLIDE's
        // checksum.
        const int node =
            config_.rdma_interfaces.empty()
                ? -1
                : NumaNodeOf(
                      config_.rdma_interfaces[index %
                                              config_.rdma_interfaces.size()]);
        if (slot.staging && slot.staging_node != node) FreeStaging(slot);
        if (!slot.staging) {
            void* memory =
                ::mmap(nullptr, StagingMapBytes(), PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (memory == MAP_FAILED) {
                LOG(WARNING) << "Valkey: allocating a " << StagingMapBytes()
                             << " byte staging buffer failed";
                return;
            }
            // Huge pages keep the NIC's page-table cost of every staging
            // region low. Both calls only advise; nothing is touched yet, so
            // the pages are placed when registration faults them in.
            ::madvise(memory, StagingMapBytes(), MADV_HUGEPAGE);
            if (node >= 0) Prefer(memory, StagingMapBytes(), node);
            slot.staging = static_cast<char*>(memory);
            slot.staging_node = node;
        }
        glide::RdmaRegistration* registration = glide::register_rdma_region(
            slot.client, reinterpret_cast<uint8_t*>(slot.staging),
            config_.staging_bytes);
        slot.staging_region = registration ? registration->region : nullptr;
        if (!slot.staging_region)
            LOG(WARNING) << "Valkey: registering a staging buffer failed, "
                            "this connection registers every transfer: "
                         << ErrorText(registration ? registration->error_message
                                                   : nullptr);
        glide::free_rdma_registration(registration);
    }

    // The staging mapping is a whole number of 2 MiB pages.
    size_t StagingMapBytes() const {
        constexpr size_t kHugePage = 2 << 20;
        return (config_.staging_bytes + kHugePage - 1) / kHugePage * kHugePage;
    }

    void FreeStaging(Slot& slot) {
        if (slot.staging) ::munmap(slot.staging, StagingMapBytes());
        slot.staging = nullptr;
        slot.staging_node = -1;
    }

    // NUMA node of a fabric interface, given as a device ("rdmap79s0") or as
    // its libfabric domain ("rdmap79s0-rdm"); -1 when sysfs does not say.
    static int NumaNodeOf(std::string_view interface) {
        constexpr std::string_view kSuffix = "-rdm";
        if (interface.size() > kSuffix.size() &&
            interface.substr(interface.size() - kSuffix.size()) == kSuffix)
            interface.remove_suffix(kSuffix.size());
        std::ifstream file("/sys/class/infiniband/" + std::string(interface) +
                           "/device/numa_node");
        int node = -1;
        if (!(file >> node)) return -1;
        return node;
    }

    // Asks the kernel to place the pages of [memory, memory + bytes) on
    // `node`, falling back to other nodes when it is full. Calls mbind
    // directly so the Store does not need libnuma.
    static void Prefer(void* memory, size_t bytes, int node) {
        constexpr int kMpolPreferred = 1;
        constexpr size_t kBits = 8 * sizeof(unsigned long);
        std::vector<unsigned long> mask(node / kBits + 1, 0);
        mask[node / kBits] = 1UL << (node % kBits);
        if (::syscall(SYS_mbind, memory, bytes, kMpolPreferred, mask.data(),
                      mask.size() * kBits + 1, 0) != 0)
            VLOG(1) << "Valkey: mbind to NUMA node " << node << " failed";
    }

    // Waits until the server can no longer reach the memory behind `hold`,
    // up to the request timeout. False if it still may.
    bool WaitReleased(glide::RdmaMemoryHold* hold) {
        if (!hold) return true;
        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(config_.request_timeout_ms);
        while (!glide::rdma_memory_released(hold) &&
               !glide::rdma_memory_leaked(hold) &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const bool released = glide::rdma_memory_released(hold);
        if (!released)
            LOG(ERROR) << "Valkey: the server may still reach a buffer after "
                          "a failed transfer ("
                       << (glide::rdma_memory_leaked(hold)
                               ? "the region failed to close"
                               : "not released in time")
                       << ")";
        glide::free_rdma_memory_hold(hold);
        return released;
    }

    // Drops the slot's connection and staging region. A staging buffer the
    // server may still reach is abandoned rather than freed or reused.
    void CloseSlot(Slot& slot) {
        glide::RdmaMemoryHold* hold =
            slot.staging_region ? glide::free_rdma_region(slot.staging_region)
                                : nullptr;
        slot.staging_region = nullptr;
        // On the tcp provider a closed region keeps parked memory until its
        // client is closed, so the client goes first.
        if (slot.client) glide::close_client(slot.client);
        slot.client = nullptr;
        if (!WaitReleased(hold)) {
            slot.staging = nullptr;
            slot.staging_node = -1;
        }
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
        // Names the client in CLIENT LIST and stops GLIDE warning about it.
        request.set_lib_name("mooncake");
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
        if (!client) {
            const char* error = ErrorText(
                response ? response->connection_error_message : nullptr);
            LOG(ERROR) << "Valkey: connecting failed: " << error;
            // A TLS-only server, such as ElastiCache with in-transit
            // encryption, never answers a plaintext handshake.
            if (!config_.tls && std::strstr(error, "timed out"))
                LOG(ERROR) << "Valkey: if the server requires TLS, set "
                              "MOONCAKE_VALKEY_TLS=true";
        }
        if (response)
            glide::free_connection_response(
                const_cast<glide::ConnectionResponse*>(response));
        return client;
    }

    // Runs one transfer, and runs it once more when it failed only because
    // its connection dropped or because the bytes that landed did not match
    // the server's checksum. GET and SET are both idempotent, and the retry
    // starts only once the server can no longer reach the buffer.
    tl::expected<size_t, ErrorCode> Transfer(bool write, std::string_view key,
                                             void* buf, size_t len) {
        bool retry = false;
        auto status = TransferOnce(write, key, buf, len, retry);
        if (!retry) return status;
        LOG(WARNING) << "Valkey: retrying "
                     << (write ? "BLOB.RDMA_SET" : "BLOB.RDMA_GET")
                     << " after a dropped connection or a read that failed "
                        "its checksum";
        return TransferOnce(write, key, buf, len, retry);
    }

    // Copies a value that fits through the slot's staging region, and
    // registers the caller's buffer for this one transfer otherwise. Sets
    // `retry` when the transfer failed on a dropped connection or a checksum
    // mismatch and the server can no longer reach the caller's buffer.
    tl::expected<size_t, ErrorCode> TransferOnce(bool write,
                                                 std::string_view key,
                                                 void* buf, size_t len,
                                                 bool& retry) {
        retry = false;
        Lease lease(*this);
        Slot& slot = *lease.slot;
        if (!slot.client) return tl::make_unexpected(ErrorCode::RPC_FAIL);
        const bool staged = slot.staging_region && len <= config_.staging_bytes;
        glide::RdmaRegion* region = slot.staging_region;
        if (staged) {
            if (write) std::memcpy(slot.staging, buf, len);
        } else {
            glide::RdmaRegistration* registration = glide::register_rdma_region(
                slot.client, static_cast<uint8_t*>(buf), len);
            region = registration ? registration->region : nullptr;
            if (!region)
                LOG(ERROR) << "Valkey: registering " << len << " bytes failed: "
                           << ErrorText(registration
                                            ? registration->error_message
                                            : nullptr);
            glide::free_rdma_registration(registration);
            if (!region)
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        const auto* key_bytes = reinterpret_cast<const uint8_t*>(key.data());
        glide::RdmaResult* result =
            write ? glide::rdma_set(slot.client, key_bytes, key.size(), region,
                                    0, len, glide::Skip, 0)
                  : glide::rdma_get(slot.client, key_bytes, key.size(), region,
                                    0, len);
        const ErrorCode failure =
            write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL;
        tl::expected<size_t, ErrorCode> status = len;
        bool disconnected = false;
        bool mismatched = false;
        // Without a result nothing says whether the region still works, so
        // the connection is replaced.
        bool closed = true;
        if (!result) {
            LOG(ERROR) << "Valkey: "
                       << (write ? "BLOB.RDMA_SET" : "BLOB.RDMA_GET")
                       << " returned no result";
            status = tl::make_unexpected(failure);
        } else {
            if (result->error_message) {
                LOG(ERROR) << "Valkey: "
                           << (write ? "BLOB.RDMA_SET" : "BLOB.RDMA_GET")
                           << " failed: " << result->error_message;
                status = tl::make_unexpected(failure);
                disconnected = result->error_type == glide::Disconnect;
                mismatched = !write && std::string_view(result->error_message)
                                               .find("checksum mismatch") !=
                                           std::string_view::npos;
            } else if (!write && !result->found) {
                status = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            } else if (!write) {
                status = result->bytes_written;
            }
            closed = result->region_closed;
            glide::free_rdma_result(result);
        }
        if (staged && !write && status)
            std::memcpy(buf, slot.staging, std::min(*status, len));

        // A closed region means GLIDE revoked every region of the connection,
        // the staging one included, so the whole slot is replaced. The
        // caller's buffer is safe to hand back once the server can no longer
        // reach it; a staged transfer never lent it at all.
        glide::RdmaMemoryHold* hold =
            staged ? nullptr : glide::free_rdma_region(region);
        if (closed) CloseSlot(slot);
        const bool released = WaitReleased(hold);
        retry = (disconnected || mismatched) && released;
        return status;
    }

    const Config config_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::unique_ptr<Slot>> slots_;
    std::vector<Slot*> idle_;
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
