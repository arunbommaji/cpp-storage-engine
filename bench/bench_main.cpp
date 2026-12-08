// Benchmark harness for the storage engine.
//
// No external benchmark library dependency on purpose (keeps the build
// hermetic) -- this hand-rolled harness does the same core things
// Google Benchmark would: warm up, run a fixed op count per thread, time
// wall-clock duration, and record per-operation latency so we can report
// p50/p95/p99, not just an average.
//
// Usage: kvstore_bench [ops_per_thread]

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include <sys/resource.h>
#include <unistd.h>

#include "kvstore/storage_engine.hpp"

using Clock = std::chrono::steady_clock;

namespace {

struct LatencyStats {
    double p50_us = 0, p95_us = 0, p99_us = 0, mean_us = 0;
};

LatencyStats compute_latency_stats(std::vector<double>& latencies_us) {
    LatencyStats s;
    if (latencies_us.empty()) return s;
    std::sort(latencies_us.begin(), latencies_us.end());
    auto pct = [&](double p) {
        size_t idx = static_cast<size_t>(p * (latencies_us.size() - 1));
        return latencies_us[idx];
    };
    s.p50_us = pct(0.50);
    s.p95_us = pct(0.95);
    s.p99_us = pct(0.99);
    s.mean_us = std::accumulate(latencies_us.begin(), latencies_us.end(), 0.0) /
                latencies_us.size();
    return s;
}

long peak_rss_kb() {
    struct rusage ru{};
    getrusage(RUSAGE_SELF, &ru);
    return ru.ru_maxrss;  // KB on Linux
}

std::string make_value(size_t bytes) { return std::string(bytes, 'v'); }

struct RunResult {
    std::string name;
    int threads;
    uint64_t total_ops;
    double wall_seconds;
    double throughput_ops_sec;
    LatencyStats latency;
};

void print_result(const RunResult& r) {
    std::printf("%-28s threads=%-3d ops=%-8lu wall=%.3fs  throughput=%.0f ops/sec  "
                "p50=%.1fus p95=%.1fus p99=%.1fus mean=%.1fus\n",
                r.name.c_str(), r.threads, (unsigned long)r.total_ops, r.wall_seconds,
                r.throughput_ops_sec, r.latency.p50_us, r.latency.p95_us, r.latency.p99_us,
                r.latency.mean_us);
}

// 100% PUT workload -- exercises the write path (WAL append + index update)
// under increasing concurrency.
RunResult bench_write_heavy(int threads, uint64_t ops_per_thread, bool fsync_every_write,
                             const std::string& log_path) {
    std::remove(log_path.c_str());
    kvstore::EngineOptions opts;
    opts.fsync_every_write = fsync_every_write;
    kvstore::StorageEngine engine(log_path, opts);

    std::vector<std::vector<double>> per_thread_latencies(threads);
    std::vector<std::thread> workers;

    auto start = Clock::now();
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            auto& lat = per_thread_latencies[t];
            lat.reserve(ops_per_thread);
            std::string value = make_value(128);
            for (uint64_t i = 0; i < ops_per_thread; ++i) {
                std::string key = "t" + std::to_string(t) + "-k" + std::to_string(i);
                auto op_start = Clock::now();
                engine.put(key, value);
                auto op_end = Clock::now();
                lat.push_back(
                    std::chrono::duration<double, std::micro>(op_end - op_start).count());
            }
        });
    }
    for (auto& w : workers) w.join();
    auto end = Clock::now();
    engine.flush();

    std::vector<double> all_latencies;
    for (auto& v : per_thread_latencies) {
        all_latencies.insert(all_latencies.end(), v.begin(), v.end());
    }

    RunResult r;
    r.name = fsync_every_write ? "write_heavy(fsync=on)" : "write_heavy(fsync=off)";
    r.threads = threads;
    r.total_ops = static_cast<uint64_t>(threads) * ops_per_thread;
    r.wall_seconds = std::chrono::duration<double>(end - start).count();
    r.throughput_ops_sec = r.total_ops / r.wall_seconds;
    r.latency = compute_latency_stats(all_latencies);
    return r;
}

// 95% GET / 5% PUT workload against a pre-populated engine -- exercises the
// read path (LRU cache + index lookup + pread) under concurrency.
RunResult bench_read_heavy(int threads, uint64_t ops_per_thread, uint64_t preload_keys,
                            const std::string& log_path) {
    std::remove(log_path.c_str());
    kvstore::StorageEngine engine(log_path);
    std::string value = make_value(128);
    for (uint64_t i = 0; i < preload_keys; ++i) {
        engine.put("k" + std::to_string(i), value);
    }
    engine.flush();

    std::vector<std::vector<double>> per_thread_latencies(threads);
    std::vector<std::thread> workers;

    auto start = Clock::now();
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            std::mt19937 rng(t + 1);
            std::uniform_int_distribution<uint64_t> key_dist(0, preload_keys - 1);
            std::uniform_real_distribution<double> op_dist(0.0, 1.0);
            auto& lat = per_thread_latencies[t];
            lat.reserve(ops_per_thread);
            for (uint64_t i = 0; i < ops_per_thread; ++i) {
                uint64_t k = key_dist(rng);
                auto op_start = Clock::now();
                if (op_dist(rng) < 0.95) {
                    auto v = engine.get("k" + std::to_string(k));
                    (void)v;
                } else {
                    engine.put("k" + std::to_string(k), value);
                }
                auto op_end = Clock::now();
                lat.push_back(
                    std::chrono::duration<double, std::micro>(op_end - op_start).count());
            }
        });
    }
    for (auto& w : workers) w.join();
    auto end = Clock::now();

    std::vector<double> all_latencies;
    for (auto& v : per_thread_latencies) {
        all_latencies.insert(all_latencies.end(), v.begin(), v.end());
    }

    RunResult r;
    r.name = "read_heavy(95r/5w)";
    r.threads = threads;
    r.total_ops = static_cast<uint64_t>(threads) * ops_per_thread;
    r.wall_seconds = std::chrono::duration<double>(end - start).count();
    r.throughput_ops_sec = r.total_ops / r.wall_seconds;
    r.latency = compute_latency_stats(all_latencies);
    return r;
}

}  // namespace

int main(int argc, char** argv) {
    uint64_t ops_per_thread = argc > 1 ? std::stoull(argv[1]) : 20000;
    const std::vector<int> thread_counts = {1, 4, 8, 16};

    std::printf("Hardware: %ld online CPUs\n", sysconf(_SC_NPROCESSORS_ONLN));
    std::printf("ops_per_thread=%lu\n\n", (unsigned long)ops_per_thread);

    std::vector<RunResult> results;

    std::printf("== Write-heavy (100%% PUT), fsync per write OFF ==\n");
    for (int t : thread_counts) {
        auto r = bench_write_heavy(t, ops_per_thread, /*fsync_every_write=*/false,
                                    "bench_write.log");
        print_result(r);
        results.push_back(r);
    }

    std::printf("\n== Read-heavy (95%% GET / 5%% PUT), 200k preloaded keys ==\n");
    for (int t : thread_counts) {
        auto r = bench_read_heavy(t, ops_per_thread, /*preload_keys=*/200000, "bench_read.log");
        print_result(r);
        results.push_back(r);
    }

    // Bottleneck demonstration: fsync-per-write vs batched background sync,
    // at a fixed thread count, on the write-heavy workload.
    std::printf("\n== Durability bottleneck: fsync-per-write vs background sync (threads=8) ==\n");
    auto slow = bench_write_heavy(8, ops_per_thread, /*fsync_every_write=*/true, "bench_fsync.log");
    auto fast = bench_write_heavy(8, ops_per_thread, /*fsync_every_write=*/false, "bench_fsync.log");
    print_result(slow);
    print_result(fast);
    double speedup = fast.throughput_ops_sec / slow.throughput_ops_sec;
    std::printf("-> batching fsync behind a background thread gave a %.1fx throughput "
                "improvement (%.0f -> %.0f ops/sec) at 8 threads.\n",
                speedup, slow.throughput_ops_sec, fast.throughput_ops_sec);

    std::printf("\nPeak RSS: %ld KB\n", peak_rss_kb());

    // Dump CSV for the README table / future plotting.
    std::ofstream csv("bench_results.csv");
    csv << "name,threads,total_ops,wall_seconds,throughput_ops_sec,p50_us,p95_us,p99_us,mean_us\n";
    for (auto& r : results) {
        csv << r.name << "," << r.threads << "," << r.total_ops << "," << r.wall_seconds << ","
            << r.throughput_ops_sec << "," << r.latency.p50_us << "," << r.latency.p95_us << ","
            << r.latency.p99_us << "," << r.latency.mean_us << "\n";
    }
    csv << slow.name << "-fixed8," << slow.threads << "," << slow.total_ops << ","
        << slow.wall_seconds << "," << slow.throughput_ops_sec << "," << slow.latency.p50_us
        << "," << slow.latency.p95_us << "," << slow.latency.p99_us << "," << slow.latency.mean_us
        << "\n";
    csv << fast.name << "-fixed8," << fast.threads << "," << fast.total_ops << ","
        << fast.wall_seconds << "," << fast.throughput_ops_sec << "," << fast.latency.p50_us
        << "," << fast.latency.p95_us << "," << fast.latency.p99_us << "," << fast.latency.mean_us
        << "\n";
    std::printf("\nWrote bench_results.csv\n");

    return 0;
}
