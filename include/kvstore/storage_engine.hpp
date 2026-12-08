#pragma once
#include <string>
#include <unordered_map>
#include <shared_mutex>
#include <optional>
#include <memory>
#include <atomic>
#include <thread>
#include "kvstore/wal.hpp"
#include "kvstore/lru_cache.hpp"

namespace kvstore {

struct EngineOptions {
    size_t lru_capacity = 10000;
    // Durability/throughput trade-off: if true, every write is fsync'd
    // before returning (safe, slow). If false, writes land in the OS page
    // cache and a background thread fsyncs periodically (fast, bounded
    // durability window). This is the knob exercised in the benchmark's
    // "bottleneck -> fix -> re-measure" section.
    bool fsync_every_write = false;
    // How often the background syncer flushes to disk when
    // fsync_every_write is false.
    std::chrono::milliseconds background_sync_interval{20};
};

struct EngineStats {
    uint64_t puts = 0;
    uint64_t gets = 0;
    uint64_t deletes = 0;
    uint64_t cache_hits = 0;
    uint64_t cache_misses = 0;
    uint64_t keys_live = 0;
    uint64_t log_size_bytes = 0;
};

// StorageEngine is a single-node, append-only, crash-recoverable key-value
// store. See README.md for the full architecture diagram; in short:
//
//   client threads
//        |
//        v
//   StorageEngine (this class) -- coordinates index + cache + WAL
//        |             (branches to)
//        v             v
//   in-memory index   LRU cache
//   (shared_mutex)     (own mutex)
//        |
//        v
//   Wal (append-only log == the write-ahead log, crash recovery on open)
//        |
//        v
//   Linux file I/O (pwrite/pread)
//
// Concurrency: reads take a shared_lock on the index (many readers run
// concurrently); writes take a unique_lock only for the brief in-memory
// index update, while the actual file append is serialized separately
// inside Wal. This means readers are never blocked behind a slow disk
// write except for the moment the index itself is being updated.
class StorageEngine {
  public:
    explicit StorageEngine(std::string path, EngineOptions options = {});
    ~StorageEngine();

    StorageEngine(const StorageEngine&) = delete;
    StorageEngine& operator=(const StorageEngine&) = delete;

    void put(const std::string& key, const std::string& value);
    std::optional<std::string> get(const std::string& key);
    void remove(const std::string& key);

    // Rewrites the log keeping only the current value of each live key,
    // dropping overwritten/deleted history. Blocks new writers for the
    // duration (documented limitation; see README "what I'd build next").
    void compact();

    EngineStats stats() const;

    void flush() const;  // force fsync now, regardless of fsync_every_write

  private:
    struct IndexEntry {
        uint64_t value_offset;
        uint32_t value_len;
    };

    void replay_apply(OpType op, const std::string& key, uint64_t value_offset,
                       uint32_t value_len);
    void background_sync_loop();

    std::string path_;
    EngineOptions options_;
    std::unique_ptr<Wal> wal_;
    LruCache cache_;

    mutable std::shared_mutex index_mutex_;
    std::unordered_map<std::string, IndexEntry> index_;

    mutable std::atomic<uint64_t> puts_{0};
    mutable std::atomic<uint64_t> gets_{0};
    mutable std::atomic<uint64_t> deletes_{0};
    mutable std::atomic<uint64_t> cache_hits_{0};
    mutable std::atomic<uint64_t> cache_misses_{0};

    std::atomic<bool> stop_background_{false};
    std::thread background_thread_;
};

}  // namespace kvstore
