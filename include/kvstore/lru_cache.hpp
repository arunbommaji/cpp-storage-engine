#pragma once
#include <string>
#include <unordered_map>
#include <list>
#include <mutex>
#include <optional>
#include <cstddef>

namespace kvstore {

// A thread-safe, fixed-capacity LRU cache mapping key -> value.
//
// Implementation: unordered_map<key, list-iterator> + a doubly linked list
// (std::list) ordered from most- to least-recently-used. Both get() and
// put() are O(1). A single mutex guards both structures -- simplest correct
// design; documented in the README as the first thing to shard/replace with
// a lock-free structure if profiling shows it's a bottleneck under heavy
// read concurrency.
class LruCache {
  public:
    explicit LruCache(size_t capacity);

    std::optional<std::string> get(const std::string& key);
    void put(const std::string& key, const std::string& value);
    void erase(const std::string& key);

    size_t size() const;

  private:
    using ListIt = std::list<std::pair<std::string, std::string>>::iterator;

    size_t capacity_;
    mutable std::mutex mutex_;
    std::list<std::pair<std::string, std::string>> items_;  // front = most recently used
    std::unordered_map<std::string, ListIt> index_;
};

}  // namespace kvstore
