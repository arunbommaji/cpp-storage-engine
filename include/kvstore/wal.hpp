#pragma once
#include <string>
#include <mutex>
#include <cstdint>
#include <functional>
#include "kvstore/record.hpp"

namespace kvstore {

// A callback invoked once per valid record found during log replay.
// `offset` is the byte offset of the *value* within the file (so the caller
// can build an index that points straight at the value payload for reads).
using ReplayCallback = std::function<void(OpType op, const std::string& key,
                                           uint64_t value_offset, uint32_t value_len)>;

// Wal owns the single append-only log file that backs the storage engine.
// It is also the write-ahead log: because every mutation is appended here
// before the index is updated, replaying this file from byte 0 is enough to
// recover full state after a crash (see `replay`).
//
// Thread-safety: `append` serializes concurrent writers with a mutex so the
// file's end-of-file offset is only ever advanced by one thread at a time.
// `read_value` uses pread(2) with an explicit offset, so it is safe to call
// concurrently with other reads and does not contend with writers at all
// (no shared file-position state is involved).
class Wal {
  public:
    explicit Wal(std::string path);
    ~Wal();

    Wal(const Wal&) = delete;
    Wal& operator=(const Wal&) = delete;

    // Opens (creating if necessary) the log file and replays every valid
    // record found in it via `cb`. Any trailing partially-written record
    // (the signature of a crash mid-append) is detected via CRC/length
    // mismatch and the file is truncated back to the last valid record
    // boundary -- this is the crash-recovery path.
    void open_and_replay(const ReplayCallback& cb);

    // Appends one record to the log. `fsync_every_write` controls durability
    // vs. throughput: when true, each append is followed by fsync(2), which
    // is safe but slow; when false, writes are left to the OS page cache and
    // only synced periodically (see StorageEngine's background syncer).
    // Returns the byte offset of the value payload within the file, and the
    // encoded value length, for use as the new index entry.
    struct AppendResult {
        uint64_t value_offset;
        uint32_t value_len;
    };
    AppendResult append(OpType op, const std::string& key, const std::string& value,
                         bool fsync_every_write);

    // Reads `len` bytes at `offset` directly from the log file. Safe to call
    // concurrently with other readers and with append().
    std::string read_value(uint64_t offset, uint32_t len) const;

    void sync() const;

    uint64_t size_bytes() const;

  private:
    std::string path_;
    int fd_ = -1;
    mutable std::mutex write_mutex_;
    uint64_t write_offset_ = 0;  // next append position; only touched under write_mutex_
};

}  // namespace kvstore
