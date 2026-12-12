// Client and Master end to end over the valkey-large-object DFS backend.
// Runs against a live Valkey with the module and is skipped unless
// MOONCAKE_VALKEY_ADDRESSES names one; see
// storage/distributed/valkey/README.md for a local setup.

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/valkey/valkey_object_storage_adapter.h"
#include "test_server_helpers.h"

namespace mooncake::test {

class DfsValkeyClientTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (!std::getenv("MOONCAKE_VALKEY_ADDRESSES"))
            GTEST_SKIP() << "MOONCAKE_VALKEY_ADDRESSES is not set";
        SetEnv("MOONCAKE_DFS_FS_ADAPTER", "valkey-large-object");
        SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");
        SetEnv("MOONCAKE_VALKEY_KEY_PREFIX",
               "mooncake-test:" + std::to_string(::getpid()) + ":");
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        auto client = Client::Create("127.0.0.1:18201", "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        ASSERT_TRUE(client);
        client_ = *client;

        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        auto adapter = std::make_unique<ValkeyObjectStorageAdapter>();
        adapter_ = adapter.get();
        backend_ = std::make_shared<DistributedStorageBackend>(
            file_config, DistributedStorageConfig::FromEnvironment(), nullptr,
            std::move(adapter));
        ASSERT_TRUE(backend_->Init());
        client_->SetDfsStorageBackend(backend_);
        // A second adapter on the same deployment, to see and change what
        // the backend stored without going through Mooncake.
        direct_.emplace();
        ASSERT_TRUE(direct_->Init());
    }

    void TearDown() override {
        direct_.reset();
        client_.reset();
        backend_.reset();
        master_.Stop();
        for (auto it = saved_env_.rbegin(); it != saved_env_.rend(); ++it) {
            if (it->second)
                ::setenv(it->first.c_str(), it->second->c_str(), 1);
            else
                ::unsetenv(it->first.c_str());
        }
    }

    static ReplicateConfig DfsOnlyConfig() {
        ReplicateConfig config;
        config.replica_num = 0;
        config.dfs_replica_num = 1;
        return config;
    }

    // Reads the key through Query and Client::Get, from its only replica.
    tl::expected<std::string, ErrorCode> ReadThroughClient(
        const std::string& key, size_t size) {
        auto query = client_->Query(key);
        if (!query) return tl::make_unexpected(query.error());
        EXPECT_EQ(query->replicas.size(), 1u);
        EXPECT_TRUE(query->replicas[0].is_dfs_replica());
        lease_deadline_ = query->lease_timeout;
        std::string out(size, '\0');
        std::vector<Slice> slices{{out.data(), out.size()}};
        auto got = client_->Get(key, *query, slices);
        if (!got) return tl::make_unexpected(got.error());
        return out;
    }

    tl::expected<std::string, ErrorCode> ReadDirect(const std::string& key,
                                                    size_t size) {
        std::string out(size, '\0');
        auto read = direct_->Get(key, out.data(), out.size());
        if (!read) return tl::make_unexpected(read.error());
        out.resize(*read);
        return out;
    }

    void WaitForReadLease() {
        std::this_thread::sleep_until(lease_deadline_ +
                                      std::chrono::milliseconds(100));
    }

    void SetEnv(const std::string& key, const std::string& value) {
        const char* old = ::getenv(key.c_str());
        saved_env_.push_back(
            {key, old ? std::optional<std::string>(old) : std::nullopt});
        ::setenv(key.c_str(), value.c_str(), 1);
    }

    testing::InProcMaster master_;
    std::shared_ptr<Client> client_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    ValkeyObjectStorageAdapter* adapter_ = nullptr;  // owned by backend_
    // Built in SetUp, after the key prefix is set in the environment.
    std::optional<ValkeyObjectStorageAdapter> direct_;
    std::chrono::steady_clock::time_point lease_deadline_{};
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_env_;
};

TEST_F(DfsValkeyClientTest, PutGetAndRemoveGoThroughValkey) {
    const std::string key = "put_get_remove";
    std::string value(4 << 20, '\0');
    for (size_t i = 0; i < value.size(); ++i)
        value[i] = static_cast<char>(i * 7);
    std::vector<Slice> slices{{value.data(), value.size()}};
    ASSERT_TRUE(client_->Put(key, slices, DfsOnlyConfig()));

    EXPECT_EQ(ReadDirect(key, value.size()), value);
    EXPECT_EQ(ReadThroughClient(key, value.size()), value);

    WaitForReadLease();
    ASSERT_TRUE(client_->Remove(key));
    EXPECT_EQ(ReadDirect(key, value.size()).error(),
              ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(client_->Query(key).error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(DfsValkeyClientTest, ValueEvictedByModuleIsReconciledAsMiss) {
    const std::string key = "evicted";
    std::string value(1 << 20, 'e');
    std::vector<Slice> slices{{value.data(), value.size()}};
    ASSERT_TRUE(client_->Put(key, slices, DfsOnlyConfig()));

    // The module dropping the value looks the same to Mooncake as this.
    ASSERT_TRUE(direct_->Delete(key));
    EXPECT_EQ(ReadThroughClient(key, value.size()).error(),
              ErrorCode::OBJECT_NOT_FOUND);
    // The client removed the stale DFS replica, so Master no longer lists it
    // and the key can be stored again.
    EXPECT_FALSE(client_->Query(key));
    ASSERT_TRUE(client_->Put(key, slices, DfsOnlyConfig()));
    EXPECT_EQ(ReadThroughClient(key, value.size()), value);
}

TEST_F(DfsValkeyClientTest,
       RegisteredClientMemoryIsReachedThroughKeptRegistrations) {
    const std::string key = "registered_memory";
    std::string value(4 << 20, '\0'), out(value.size(), '\0');
    for (size_t i = 0; i < value.size(); ++i)
        value[i] = static_cast<char>(i * 13);
    ASSERT_TRUE(
        client_->RegisterLocalMemory(value.data(), value.size(), "cpu:0"));
    ASSERT_TRUE(client_->RegisterLocalMemory(out.data(), out.size(), "cpu:0"));
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    // Each buffer is one piece, kept on every connection.
    const char* configured = std::getenv("MOONCAKE_VALKEY_CONNECTIONS");
    const size_t connections = configured ? std::stoul(configured) : 8;
    while (adapter_->RegistrationStats().registrations < 2 * connections) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    std::vector<Slice> slices{{value.data(), value.size()}};
    ASSERT_TRUE(client_->Put(key, slices, DfsOnlyConfig()));
    auto query = client_->Query(key);
    ASSERT_TRUE(query);
    std::vector<Slice> out_slices{{out.data(), out.size()}};
    ASSERT_TRUE(client_->Get(key, *query, out_slices));
    EXPECT_EQ(out, value);
    const auto stats = adapter_->RegistrationStats();
    EXPECT_EQ(stats.window_transfers, 2u);
    EXPECT_EQ(stats.fallback_transfers, 0u);

    // Unregistering returns only once Valkey can no longer reach the memory.
    ASSERT_TRUE(client_->unregisterLocalMemory(out.data()));
    ASSERT_TRUE(client_->unregisterLocalMemory(value.data()));
    EXPECT_EQ(adapter_->RegistrationStats().registered_bytes, 0u);
    lease_deadline_ = query->lease_timeout;
    WaitForReadLease();
    ASSERT_TRUE(client_->Remove(key));
}

}  // namespace mooncake::test
