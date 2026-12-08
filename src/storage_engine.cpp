#include "kvstore/storage_engine.hpp"
#include <chrono>

namespace kvstore {

StorageEngine::StorageEngine(std::string path, EngineOptions options)
    : path_(std::move(path)), options_(options), cache_(options.lru_capacity) {
    wal_ = std::make_unique<Wal>(path_);

    wal_->open_and_replay([this](OpType op, const std::string& key, uint64_t value_offset,
                                  uint32_t value_len) {
        replay_apply(op, key, value_offset, value_len);
    });

    if (!options_.fsync_every_write) {
        background_thread_ = std::thread([this] { background_sync_loop(); });
    }
}

StorageEngine::~StorageEngine() {
    stop_background_.store(true);
    if (background_thread_.joinable()) background_thread_.join();
    wal_->sync();
}

void StorageEngine::replay_apply(OpType op, const std::string& key, uint64_t value_offset,
                                  uint32_t value_len) {
    // Called only during single-threaded startup replay -- no locking needed,
    // but we take the lock anyway for consistency with the rest of the API.
    std::unique_lock lock(index_mutex_);
    if (op == OpType::Put) {
        index_[key] = IndexEntry{value_offset, value_len};
    } else {
        index_.erase(key);
    }
}

void StorageEngine::background_sync_loop() {
    while (!stop_background_.load()) {
        std::this_thread::sleep_for(options_.background_sync_interval);
        wal_->sync();
    }
}

void StorageEngine::put(const std::string& key, const std::string& value) {
    // 1) Append to the log first (this *is* the WAL write).
    auto res = wal_->append(OpType::Put, key, value, options_.fsync_every_write);

    // 2) Update the in-memory index under a short-lived exclusive lock.
    {
        std::unique_lock lock(index_mutex_);
        index_[key] = IndexEntry{res.value_offset, res.value_len};
    }

    // 3) Keep the cache coherent.
    cache_.put(key, value);
    puts_.fetch_add(1, std::memory_order_relaxed);
}

std::optional<std::string> StorageEngine::get(const std::string& key) {
    gets_.fetch_add(1, std::memory_order_relaxed);

    if (auto cached = cache_.get(key)) {
        cache_hits_.fetch_add(1, std::memory_order_relaxed);
        return cached;
    }
    cache_misses_.fetch_add(1, std::memory_order_relaxed);

    IndexEntry entry{};
    {
        std::shared_lock lock(index_mutex_);
        auto it = index_.find(key);
        if (it == index_.end()) return std::nullopt;
        entry = it->second;
    }

    // pread happens outside the index lock -- disk I/O never blocks other
    // readers or writers from touching the index.
    std::string value = wal_->read_value(entry.value_offset, entry.value_len);
    cache_.put(key, value);
    return value;
}

void StorageEngine::remove(const std::string& key) {
    wal_->append(OpType::Delete, key, "", options_.fsync_every_write);
    {
        std::unique_lock lock(index_mutex_);
        index_.erase(key);
    }
    cache_.erase(key);
    deletes_.fetch_add(1, std::memory_order_relaxed);
}

void StorageEngine::compact() {
    // Snapshot all live entries, then rewrite the log containing only their
    // current values. Simple, correct, but blocks writers for the duration
    // -- see README for the online-compaction design this would evolve into.
    std::unordered_map<std::string, std::string> live;
    {
        std::shared_lock lock(index_mutex_);
        live.reserve(index_.size());
        for (const auto& [key, entry] : index_) {
            live[key] = wal_->read_value(entry.value_offset, entry.value_len);
        }
    }

    std::string tmp_path = path_ + ".compact.tmp";
    {
        auto new_wal = std::make_unique<Wal>(tmp_path);
        new_wal->open_and_replay([](OpType, const std::string&, uint64_t, uint32_t) {});
        std::unordered_map<std::string, IndexEntry> new_index;
        new_index.reserve(live.size());
        for (const auto& [key, value] : live) {
            auto res = new_wal->append(OpType::Put, key, value, false);
            new_index[key] = IndexEntry{res.value_offset, res.value_len};
        }
        new_wal->sync();

        std::unique_lock lock(index_mutex_);
        index_ = std::move(new_index);
        wal_ = std::move(new_wal);
    }
    std::rename(tmp_path.c_str(), path_.c_str());
}

EngineStats StorageEngine::stats() const {
    EngineStats s;
    s.puts = puts_.load(std::memory_order_relaxed);
    s.gets = gets_.load(std::memory_order_relaxed);
    s.deletes = deletes_.load(std::memory_order_relaxed);
    s.cache_hits = cache_hits_.load(std::memory_order_relaxed);
    s.cache_misses = cache_misses_.load(std::memory_order_relaxed);
    {
        std::shared_lock lock(index_mutex_);
        s.keys_live = index_.size();
    }
    s.log_size_bytes = wal_->size_bytes();
    return s;
}

void StorageEngine::flush() const { wal_->sync(); }

}  // namespace kvstore
