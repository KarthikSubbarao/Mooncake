// Load generator for the valkey-large-object DFS backend through the Mooncake
// Client: GET threads Query + Get prefilled keys, SET threads Put fresh keys,
// all as DFS-only objects, so every byte moves between this process and
// Valkey over the module's RDMA commands.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/valkey/valkey_object_storage_adapter.h"

DEFINE_string(master, "127.0.0.1:50051", "Mooncake master address");
DEFINE_string(local_hostname, "127.0.0.1:18301", "This client's hostname");
DEFINE_string(prefix, "bench", "Key prefix; use one per run");
DEFINE_uint64(value_size, 4 << 20, "Object size in bytes");
DEFINE_uint64(keys, 256, "Keys to prefill and read");
DEFINE_uint32(get_threads, 8, "Threads issuing Query + Get");
DEFINE_uint32(set_threads, 8, "Threads issuing Put of fresh keys");
DEFINE_uint32(duration, 60, "Seconds of mixed load after the fill");
DEFINE_uint32(interval, 10, "Seconds between progress lines");
DEFINE_bool(fill, true, "Prefill the read keys before the mixed phase");
DEFINE_bool(register_buffers, true,
            "Register each thread's buffer with the client, as an engine "
            "registers the buffers it reads and writes KV through");
DEFINE_uint32(churn_ms, 0,
              "Every N ms, unregister and re-register every worker's buffer "
              "from another thread while the workers keep transferring "
              "(0 = off), and report how long unregistering took");
DEFINE_uint64(churn_extra_bytes, 0,
              "With churn_ms, also register and unregister a buffer of this "
              "many bytes each round");
DEFINE_uint32(verify_every, 0,
              "Check every Nth GET's bytes against what the fill wrote "
              "(0 checks none); a failed check counts as a GET error");

namespace mooncake {
namespace {

using Clock = std::chrono::steady_clock;

struct Stats {
    std::mutex mutex;
    std::vector<uint32_t> latency_us;
    uint64_t ops = 0, errors = 0;
    void Add(bool ok, Clock::duration latency) {
        std::lock_guard lock(mutex);
        if (!ok) {
            ++errors;
            return;
        }
        ++ops;
        latency_us.push_back(static_cast<uint32_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(latency)
                .count()));
    }
    // Returns and clears this interval's counts.
    std::string Drain(const char* name, double seconds, bool bandwidth = true) {
        std::lock_guard lock(mutex);
        std::sort(latency_us.begin(), latency_us.end());
        auto pct = [&](double p) {
            return latency_us.empty()
                       ? 0.0
                       : latency_us[std::min(
                             latency_us.size() - 1,
                             static_cast<size_t>(p * latency_us.size()))] /
                             1000.0;
        };
        char gbps[32] = "";
        if (bandwidth)
            std::snprintf(gbps, sizeof(gbps), " %.1f Gbps",
                          ops * FLAGS_value_size * 8 / seconds / 1e9);
        char line[256];
        std::snprintf(line, sizeof(line),
                      "%s%s %.0f ops/s p50 %.2f ms p99 %.2f ms p99.9 %.2f ms "
                      "errors %lu",
                      name, gbps, ops / seconds, pct(0.50), pct(0.99),
                      pct(0.999), errors);
        latency_us.clear();
        ops = errors = 0;
        return line;
    }
};

ReplicateConfig DfsOnly() {
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    return config;
}

std::string ReadKey(uint64_t i) {
    return FLAGS_prefix + ":r:" + std::to_string(i);
}

// The value the fill writes for read key `i`: every 8 bytes differ, and so do
// the values of different keys, so a short, stale or misplaced read fails.
uint64_t PatternWord(uint64_t key, uint64_t word) {
    uint64_t x = (key + 1) * 0x9E3779B97F4A7C15ull + word;
    x ^= x >> 31;
    return x * 0xBF58476D1CE4E5B9ull;
}

void FillPattern(std::vector<char>& buffer, uint64_t key) {
    auto* words = reinterpret_cast<uint64_t*>(buffer.data());
    for (size_t w = 0; w < buffer.size() / 8; ++w)
        words[w] = PatternWord(key, w);
    for (size_t b = buffer.size() / 8 * 8; b < buffer.size(); ++b)
        buffer[b] = static_cast<char>(key);
}

bool MatchesPattern(const std::vector<char>& buffer, uint64_t key) {
    const auto* words = reinterpret_cast<const uint64_t*>(buffer.data());
    for (size_t w = 0; w < buffer.size() / 8; ++w)
        if (words[w] != PatternWord(key, w)) return false;
    for (size_t b = buffer.size() / 8 * 8; b < buffer.size(); ++b)
        if (buffer[b] != static_cast<char>(key)) return false;
    return true;
}

// Registers a thread's buffer with the client for the thread's lifetime.
// Register and Unregister may also run from the churn thread.
class RegisteredBuffer {
   public:
    RegisteredBuffer(Client& client, size_t size, char fill)
        : bytes(size, fill), client_(client) {
        if (FLAGS_register_buffers) Register();
    }
    ~RegisteredBuffer() { Unregister(); }

    void Register() {
        std::lock_guard lock(mutex_);
        if (registered_) return;
        registered_ =
            client_.RegisterLocalMemory(bytes.data(), bytes.size(), "cpu:0")
                .has_value();
        if (!registered_)
            LOG(ERROR) << "RegisterLocalMemory of " << bytes.size()
                       << " bytes failed";
    }
    void Unregister() {
        std::lock_guard lock(mutex_);
        if (registered_) (void)client_.unregisterLocalMemory(bytes.data());
        registered_ = false;
    }

    std::vector<char> bytes;

   private:
    Client& client_;
    std::mutex mutex_;
    bool registered_ = false;
};

// The workers' buffers, for the churn thread.
struct BufferList {
    std::mutex mutex;
    std::vector<RegisteredBuffer*> buffers;
    void Add(RegisteredBuffer* buffer) {
        std::lock_guard lock(mutex);
        buffers.push_back(buffer);
    }
    void Remove(RegisteredBuffer* buffer) {
        std::lock_guard lock(mutex);
        buffers.erase(std::find(buffers.begin(), buffers.end(), buffer));
    }
};

int Run() {
    auto created = Client::Create(FLAGS_local_hostname, "P2PHANDSHAKE", "tcp",
                                  std::nullopt, FLAGS_master);
    if (!created) {
        LOG(ERROR) << "Client::Create failed";
        return 1;
    }
    std::shared_ptr<Client> client = *created;
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    auto backend = std::make_shared<DistributedStorageBackend>(
        file_config, DistributedStorageConfig::FromEnvironment(), nullptr,
        std::make_unique<ValkeyObjectStorageAdapter>());
    if (!backend->Init()) {
        LOG(ERROR) << "Valkey DFS backend init failed";
        return 1;
    }
    client->SetDfsStorageBackend(backend);

    const size_t size = FLAGS_value_size;
    if (FLAGS_fill) {
        // Fill with every thread so it runs at the backend's concurrency.
        const uint32_t threads = FLAGS_get_threads + FLAGS_set_threads;
        std::atomic<uint64_t> next{0}, failed{0};
        const auto start = Clock::now();
        std::vector<std::thread> workers;
        for (uint32_t t = 0; t < threads; ++t)
            workers.emplace_back([&] {
                RegisteredBuffer value(*client, size, 'f');
                std::vector<Slice> slices{{value.bytes.data(), size}};
                for (uint64_t i; (i = next++) < FLAGS_keys;) {
                    if (FLAGS_verify_every) FillPattern(value.bytes, i);
                    if (!client->Put(ReadKey(i), slices, DfsOnly())) ++failed;
                }
            });
        for (auto& worker : workers) worker.join();
        const double seconds =
            std::chrono::duration<double>(Clock::now() - start).count();
        std::printf("fill %lu keys x %lu B in %.1f s: %.1f Gbps, failed %lu\n",
                    FLAGS_keys, size, seconds,
                    FLAGS_keys * size * 8 / seconds / 1e9, failed.load());
        std::fflush(stdout);
    }

    Stats gets, sets, queries;
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> verified{0}, verify_failures{0};
    BufferList churned;
    std::vector<std::thread> workers;
    for (uint32_t t = 0; t < FLAGS_get_threads; ++t)
        workers.emplace_back([&, t] {
            std::mt19937_64 random(t + 1);
            RegisteredBuffer out(*client, size, 0);
            churned.Add(&out);
            std::vector<Slice> slices{{out.bytes.data(), size}};
            for (uint64_t n = 1; !stop; ++n) {
                const uint64_t index = random() % FLAGS_keys;
                const auto key = ReadKey(index);
                const auto start = Clock::now();
                auto query = client->Query(key);
                // The master RPC's share of the GET, reported on its own.
                queries.Add(query.has_value(), Clock::now() - start);
                bool ok = query && client->Get(key, *query, slices);
                const auto latency = Clock::now() - start;
                if (ok && FLAGS_verify_every && n % FLAGS_verify_every == 0) {
                    ok = MatchesPattern(out.bytes, index);
                    if (!ok) {
                        LOG(ERROR) << "GET of " << key
                                   << " returned bytes the fill did not write";
                        ++verify_failures;
                    }
                    ++verified;
                    std::fill(out.bytes.begin(), out.bytes.end(), 0);
                }
                gets.Add(ok, latency);
            }
            churned.Remove(&out);
        });
    for (uint32_t t = 0; t < FLAGS_set_threads; ++t)
        workers.emplace_back([&, t] {
            RegisteredBuffer value(*client, size, 's');
            churned.Add(&value);
            std::vector<Slice> slices{{value.bytes.data(), size}};
            for (uint64_t seq = 0; !stop; ++seq) {
                const auto key = FLAGS_prefix + ":w:" + std::to_string(t) +
                                 ":" + std::to_string(seq);
                const auto start = Clock::now();
                const bool ok = client->Put(key, slices, DfsOnly()).has_value();
                sets.Add(ok, Clock::now() - start);
            }
            churned.Remove(&value);
        });
    Stats unregisters;
    std::thread churn;
    if (FLAGS_churn_ms)
        churn = std::thread([&] {
            std::unique_ptr<RegisteredBuffer> extra;
            while (!stop) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(FLAGS_churn_ms));
                if (stop) break;
                std::vector<RegisteredBuffer*> buffers;
                {
                    std::lock_guard lock(churned.mutex);
                    buffers = churned.buffers;
                }
                // Removing a buffer waits for the transfers using it.
                for (auto* buffer : buffers) {
                    const auto start = Clock::now();
                    buffer->Unregister();
                    unregisters.Add(true, Clock::now() - start);
                    buffer->Register();
                }
                if (FLAGS_churn_extra_bytes) {
                    if (extra) {  // the previous round's buffer
                        const auto start = Clock::now();
                        extra->Unregister();
                        unregisters.Add(true, Clock::now() - start);
                    }
                    extra = std::make_unique<RegisteredBuffer>(
                        *client, FLAGS_churn_extra_bytes, 'x');
                }
            }
        });

    const auto end = Clock::now() + std::chrono::seconds(FLAGS_duration);
    auto last = Clock::now();
    while (Clock::now() < end) {
        std::this_thread::sleep_for(std::chrono::seconds(FLAGS_interval));
        const auto now = Clock::now();
        const double seconds =
            std::chrono::duration<double>(now - last).count();
        last = now;
        std::printf(
            "[%4.0fs] %s | %s | QUERY-in-GET %s\n",
            FLAGS_duration - std::chrono::duration<double>(end - now).count(),
            gets.Drain("GET", seconds).c_str(),
            sets.Drain("SET", seconds).c_str(),
            queries.Drain("", seconds, /*bandwidth=*/false).c_str());
        std::fflush(stdout);
    }
    stop = true;
    if (churn.joinable()) churn.join();
    for (auto& worker : workers) worker.join();
    if (FLAGS_churn_ms) {
        auto& times = unregisters.latency_us;
        std::sort(times.begin(), times.end());
        std::printf(
            "churn: %zu unregisters, p50 %.2f ms, p99 %.2f ms, max %.2f ms\n",
            times.size(),
            times.empty() ? 0.0 : times[times.size() / 2] / 1000.0,
            times.empty() ? 0.0 : times[times.size() * 99 / 100] / 1000.0,
            times.empty() ? 0.0 : times.back() / 1000.0);
    }
    if (FLAGS_verify_every)
        std::printf("verified %lu GETs, %lu with wrong bytes\n",
                    verified.load(), verify_failures.load());
    std::fflush(stdout);
    return verify_failures ? 2 : 0;
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    return mooncake::Run();
}
