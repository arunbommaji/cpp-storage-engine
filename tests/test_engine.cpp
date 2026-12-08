// Minimal, dependency-free test harness (no gtest) so the project builds
// with nothing beyond a C++20 compiler + CMake. Each TEST() block returns
// early with a printed failure on the first violated CHECK, and main()
// reports a pass/fail summary with a non-zero exit code on any failure
// (so `ctest` / CI integration works out of the box).

#include <cassert>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <thread>
#include <unistd.h>
#include <vector>
#include <atomic>
#include <set>

#include "kvstore/storage_engine.hpp"
#include "kvstore/lru_cache.hpp"

namespace {

int g_failures = 0;
int g_checks = 0;

#define CHECK(cond)                                                                    \
    do {                                                                                \
        ++g_checks;                                                                     \
        if (!(cond)) {                                                                  \
            ++g_failures;                                                               \
            std::fprintf(stderr, "  FAIL: %s (%s:%d)\n", #cond, __FILE__, __LINE__);    \
        }                                                                                \
    } while (0)

void remove_if_exists(const std::string& path) { std::remove(path.c_str()); }

void test_basic_put_get_delete() {
    std::printf("test_basic_put_get_delete\n");
    const std::string path = "test_basic.log";
    remove_if_exists(path);
    {
        kvstore::StorageEngine engine(path);
        CHECK(!engine.get("missing").has_value());

        engine.put("a", "1");
        engine.put("b", "2");
        CHECK(engine.get("a").value() == "1");
        CHECK(engine.get("b").value() == "2");

        engine.put("a", "overwritten");
        CHECK(engine.get("a").value() == "overwritten");

        engine.remove("b");
        CHECK(!engine.get("b").has_value());
    }
    remove_if_exists(path);
}

void test_persistence_across_reopen() {
    std::printf("test_persistence_across_reopen\n");
    const std::string path = "test_persist.log";
    remove_if_exists(path);
    {
        kvstore::StorageEngine engine(path);
        for (int i = 0; i < 100; ++i) {
            engine.put("key" + std::to_string(i), "value" + std::to_string(i));
        }
        engine.remove("key5");
        engine.flush();
    }
    {
        // Reopen: replay must reconstruct the exact same state.
        kvstore::StorageEngine engine(path);
        for (int i = 0; i < 100; ++i) {
            if (i == 5) {
                CHECK(!engine.get("key5").has_value());
                continue;
            }
            auto v = engine.get("key" + std::to_string(i));
            CHECK(v.has_value() && *v == "value" + std::to_string(i));
        }
    }
    remove_if_exists(path);
}

void test_crash_recovery_truncated_tail() {
    std::printf("test_crash_recovery_truncated_tail\n");
    const std::string path = "test_crash.log";
    remove_if_exists(path);
    {
        kvstore::StorageEngine engine(path);
        for (int i = 0; i < 50; ++i) {
            engine.put("k" + std::to_string(i), "v" + std::to_string(i));
        }
        engine.flush();
    }

    // Simulate a crash mid-append: append a few garbage/partial bytes that
    // look like the start of a record but never complete.
    {
        int fd = ::open(path.c_str(), O_RDWR | O_APPEND);
        CHECK(fd >= 0);
        const char garbage[] = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07};
        ssize_t written = ::write(fd, garbage, sizeof(garbage));
        CHECK(written == static_cast<ssize_t>(sizeof(garbage)));
        ::close(fd);
    }

    {
        // Reopen must recover: all 50 valid records present, garbage tail
        // silently discarded (crash-recovery path in Wal::open_and_replay).
        kvstore::StorageEngine engine(path);
        int found = 0;
        for (int i = 0; i < 50; ++i) {
            auto v = engine.get("k" + std::to_string(i));
            if (v.has_value() && *v == "v" + std::to_string(i)) ++found;
        }
        CHECK(found == 50);

        // Engine must still be writable after recovery.
        engine.put("post-recovery", "ok");
        CHECK(engine.get("post-recovery").value() == "ok");
    }
    remove_if_exists(path);
}

void test_concurrent_puts_and_gets_are_consistent() {
    std::printf("test_concurrent_puts_and_gets_are_consistent\n");
    const std::string path = "test_concurrent.log";
    remove_if_exists(path);
    {
        kvstore::StorageEngine engine(path);
        constexpr int kThreads = 8;
        constexpr int kOpsPerThread = 2000;
        std::vector<std::thread> workers;
        std::atomic<int> mismatches{0};

        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t] {
                for (int i = 0; i < kOpsPerThread; ++i) {
                    std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
                    std::string value = "val-" + std::to_string(t) + "-" + std::to_string(i);
                    engine.put(key, value);
                    auto readback = engine.get(key);
                    if (!readback.has_value() || *readback != value) {
                        mismatches.fetch_add(1);
                    }
                }
            });
        }
        for (auto& w : workers) w.join();
        CHECK(mismatches.load() == 0);

        auto s = engine.stats();
        CHECK(s.puts == static_cast<uint64_t>(kThreads) * kOpsPerThread);
        CHECK(s.keys_live == static_cast<uint64_t>(kThreads) * kOpsPerThread);
    }
    remove_if_exists(path);
}

void test_compaction_preserves_live_state() {
    std::printf("test_compaction_preserves_live_state\n");
    const std::string path = "test_compact.log";
    remove_if_exists(path);
    {
        kvstore::StorageEngine engine(path);
        for (int i = 0; i < 20; ++i) engine.put("k" + std::to_string(i), "v" + std::to_string(i));
        // Overwrite half of them and delete a few -- compaction should only
        // keep the final live values, shrinking the log.
        for (int i = 0; i < 10; ++i) engine.put("k" + std::to_string(i), "updated");
        for (int i = 15; i < 20; ++i) engine.remove("k" + std::to_string(i));

        auto before_size = engine.stats().log_size_bytes;
        engine.compact();
        auto after_size = engine.stats().log_size_bytes;
        CHECK(after_size < before_size);

        for (int i = 0; i < 10; ++i) CHECK(engine.get("k" + std::to_string(i)).value() == "updated");
        for (int i = 10; i < 15; ++i)
            CHECK(engine.get("k" + std::to_string(i)).value() == "v" + std::to_string(i));
        for (int i = 15; i < 20; ++i) CHECK(!engine.get("k" + std::to_string(i)).has_value());
    }
    remove_if_exists(path);
}

void test_lru_cache_eviction() {
    std::printf("test_lru_cache_eviction\n");
    kvstore::LruCache cache(2);
    cache.put("a", "1");
    cache.put("b", "2");
    CHECK(cache.get("a").has_value());  // touch "a" -> now most recently used
    cache.put("c", "3");                // should evict "b" (least recently used)
    CHECK(!cache.get("b").has_value());
    CHECK(cache.get("a").has_value());
    CHECK(cache.get("c").has_value());
}

}  // namespace

int main() {
    test_basic_put_get_delete();
    test_persistence_across_reopen();
    test_crash_recovery_truncated_tail();
    test_concurrent_puts_and_gets_are_consistent();
    test_compaction_preserves_live_state();
    test_lru_cache_eviction();

    std::printf("\n%d checks run, %d failures\n", g_checks, g_failures);
    return g_failures == 0 ? 0 : 1;
}
