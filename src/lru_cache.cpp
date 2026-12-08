#include "kvstore/lru_cache.hpp"

namespace kvstore {

LruCache::LruCache(size_t capacity) : capacity_(capacity) {}

std::optional<std::string> LruCache::get(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = index_.find(key);
    if (it == index_.end()) return std::nullopt;

    // Move to front (most recently used).
    items_.splice(items_.begin(), items_, it->second);
    return it->second->second;
}

void LruCache::put(const std::string& key, const std::string& value) {
    if (capacity_ == 0) return;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = index_.find(key);
    if (it != index_.end()) {
        it->second->second = value;
        items_.splice(items_.begin(), items_, it->second);
        return;
    }

    items_.emplace_front(key, value);
    index_[key] = items_.begin();

    if (items_.size() > capacity_) {
        auto& lru = items_.back();
        index_.erase(lru.first);
        items_.pop_back();
    }
}

void LruCache::erase(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = index_.find(key);
    if (it == index_.end()) return;
    items_.erase(it->second);
    index_.erase(it);
}

size_t LruCache::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return items_.size();
}

}  // namespace kvstore
