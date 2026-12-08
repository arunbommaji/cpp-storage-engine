# kvstore — High-Performance Concurrent Storage Engine

A single-node, crash-recoverable, append-only key-value store written in
C++20, with a multithreaded read/write path, an in-memory hash index, an
LRU cache, and a write-ahead log that doubles as the storage format itself.
Built as a systems-depth project — zero third-party dependencies, everything
from the CRC32 checksum to the LRU cache is implemented from scratch.

## Architecture

```
                    Client Threads
                         |
                         v
              Concurrent Request Layer
             (StorageEngine::put/get/remove)
                         |
            +------------+------------+
            |                         |
            v                         v
   Read/Write Synchronization    LRU Block Cache
   (std::shared_mutex over the   (fixed-capacity,
    in-memory index: many        own mutex, checked
    concurrent readers, brief    first on every get)
    exclusive lock per write)
            |
            v
     In-Memory Hash Index
   (key -> {file offset, length})
            |
            v
   Append-Only Storage Engine
  (every mutation is one append)
            |
            v
        WAL / Recovery
 (the log IS the WAL; CRC-checked
  replay rebuilds the index on
  startup; truncated/corrupt tail
  is discarded — crash recovery)
            |
            v
       Linux File I/O
     (pwrite / pread, no
      lseek races between
      concurrent threads)

Metrics tracked per run:
  -> throughput (ops/sec)
  -> p50 / p95 / p99 latency
  -> peak RSS (memory)
  -> concurrency scaling (1 / 4 / 8 / 16 threads)
```

## Why append-only + a single log file

Every `put` and `delete` is serialized into one record and appended to a
single log file (`record.hpp`). That log **is** the write-ahead log: on
startup, `Wal::open_and_replay` reads it from byte 0, verifies a CRC32 over
every record, and rebuilds the in-memory index. If the process crashed
mid-write, the last record is either missing a CRC match or runs past
EOF — either way, replay stops there and the file is truncated back to the
last fully-written record. No separate WAL + data file to keep in sync, no
window where the two can disagree.

## Concurrency design

- **Index** (`unordered_map<key, {offset, length}>`) is guarded by a
  `std::shared_mutex`. Reads take a `shared_lock` (many readers run truly
  concurrently); writes take a brief `unique_lock` only to update one entry.
- **File writes** are serialized by a separate mutex inside `Wal`, because
  the append offset must advance atomically — but this lock is held only
  for the `pwrite` itself, not for the index update or the cache update.
- **File reads** use `pread(fd, buf, len, offset)` with an explicit offset,
  so concurrent readers never race on a shared file cursor (no `lseek` +
  `read`), and reads never block behind the write lock.
- **LRU cache** sits in front of the index/file lookup and has its own
  mutex, intentionally decoupled from the index lock (see *What I'd build
  next*).

This means the hot read path — cache hit — touches exactly one mutex for a
map lookup and a list splice; the hot write path touches the WAL's write
mutex (for the actual append) and then briefly the index mutex.

## Crash recovery, demonstrated

`tests/test_engine.cpp::test_crash_recovery_truncated_tail` writes 50
records, then manually appends 7 bytes of garbage directly to the log file
to simulate a process dying mid-write. Reopening the engine replays the
log, silently discards the unreadable tail via the CRC/length check, and
verifies exactly the original 50 records survive, then confirms the engine
is still writable afterward. This is a real, running test, not a
theoretical claim — see `test_crash_recovery_truncated_tail()`.

## Benchmarks

Hardware: 2 vCPUs (sandboxed container — see *Notes on the benchmark
environment* below). Measured with the hand-rolled harness in
`bench/bench_main.cpp` (20,000 ops/thread; value size 128 bytes). No
external benchmark library dependency, but the methodology mirrors what
Google Benchmark would do: warm run, fixed op count per thread, wall-clock
timing, per-operation latency recorded and reduced to p50/p95/p99.

### Write-heavy (100% PUT)

| Threads | Total ops | Throughput (ops/sec) | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 1  | 20,000  | 456,335 | 1.7us | 4.4us  | 9.7us |
| 4  | 80,000  | 355,086 | 1.9us | 12.8us | 68.5us |
| 8  | 160,000 | 375,855 | 2.0us | 5.0us  | 86.1us |
| 16 | 320,000 | 372,093 | 2.1us | 8.8us  | 221.5us |

### Read-heavy (95% GET / 5% PUT, 200k preloaded keys)

| Threads | Total ops | Throughput (ops/sec) | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 1  | 20,000  | 511,320 | 1.7us | 2.3us   | 6.1us |
| 4  | 80,000  | 318,343 | 2.3us | 58.5us  | 120.9us |
| 8  | 160,000 | 354,863 | 3.0us | 107.6us | 232.0us |
| 16 | 320,000 | 363,734 | 2.9us | 161.2us | 800.6us |

Throughput is roughly flat from 4 to 16 threads on this 2-vCPU box — the
system is CPU-bound at that point (see next section), so more threads
mostly means more context-switch overhead and tail-latency growth (p99
climbs from 68.5us to 221.5us on writes, 120.9us to 800.6us on reads) while
throughput itself barely moves. On real multi-core hardware I'd expect
throughput to keep climbing well past 4 threads before hitting the same
ceiling.

### Profiling result: the fsync-per-write bottleneck

I benchmarked the write path two ways at a fixed 8 threads: fsync'ing after
every single write (safe, naive) versus leaving writes in the OS page cache
and syncing periodically from a background thread (`EngineOptions::fsync_every_write`).

| Mode | Throughput | p50 | p99 |
|---|---|---|---|
| fsync every write | 5,094 ops/sec | 187.2us | 27,981.5us |
| background sync (20ms interval) | 334,618 ops/sec | 2.2us | 75.8us |

**Profiling showed `fsync(2)` on every append was the bottleneck — each
call forces a synchronous disk flush, serializing every writer behind
physical I/O. Moving the sync off the write path into a periodic
background thread gave a 65.7x throughput improvement** (5,094 ->
334,618 ops/sec), at the cost of up to one background-sync-interval
(20ms, configurable) of unflushed writes if the process crashes — a
deliberate, documented durability/throughput trade-off, not an oversight.

### Memory

Peak RSS across the full benchmark run (all thread counts, both
workloads, plus the fsync comparison): **~65 MB**, most of it the 200k
preloaded key/value pairs held in the LRU cache and OS page cache for the
read-heavy benchmark.

### Reproducing these numbers

```
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j
./kvstore_bench 20000        # ops_per_thread, optional (default 20000)
./kvstore_tests              # 137 correctness checks, including crash recovery
```

### Notes on the benchmark environment

These numbers were captured on a 2-vCPU sandboxed container, not dedicated
server hardware — they demonstrate real, measured behavior and a real
methodology, not a marketing claim about absolute performance. The
interesting result isn't "456K ops/sec is fast," it's the *shape* of the
data: flat throughput once CPU-bound, growing tail latency under
contention, and a 65x improvement from moving one system call off the hot
path. That shape would reproduce on any hardware; the absolute numbers
would move.

## Design trade-offs

- **Single log file, not sharded/log-structured merge (LSM).** Simpler to
  reason about and to make crash-safe; the cost is that `compact()` has to
  rewrite the whole live set at once and briefly blocks writers. A real
  storage engine (RocksDB, Bitcask) would use multiple immutable segment
  files and merge them in the background without blocking writers at all.
- **One global index lock, not sharded.** A `std::shared_mutex` over a
  single `unordered_map` is simple and correct, and the benchmarks show
  it isn't the bottleneck yet (the fsync call was). At higher core counts
  or higher write rates, sharding the index by key hash into N independently
  locked partitions would be the next lever.
- **fsync-per-write is opt-in, not default.** Defaulting to `fsync=off`
  favors throughput; anything requiring stronger durability guarantees
  (e.g. a financial ledger) should set `fsync_every_write = true` and pay
  the ~65x cost, or implement group commit (batch N pending writers behind
  one fsync) as a middle ground — see below.

## What I'd build next

- **Group commit**: instead of "no fsync" or "fsync every write," batch
  concurrently-arriving writers behind a single fsync call so durability is
  near-immediate without paying a full fsync per operation.
- **Sharded index locking**: partition the index by `hash(key) % N` into N
  independently-locked shards to reduce contention under heavy concurrent
  writes at higher core counts.
- **Background/online compaction**: rewrite the log in segments and merge
  old segments in a background thread, so `compact()` never blocks live
  writers.
- **Range scans**: the current index is a hash map (O(1) point lookups,
  no ordering); a B-tree or skip-list index would add ordered iteration
  and range queries at the cost of O(log n) point lookups.
- **Checksummed block cache**: extend the LRU cache to store fixed-size
  pages rather than whole values, closer to how a real storage engine's
  buffer pool works, and add corruption detection on cached reads too.

## Project layout

```
include/kvstore/     public headers (record, wal, lru_cache, storage_engine)
src/                 implementation
bench/bench_main.cpp benchmark harness (throughput, p50/p95/p99, memory)
tests/test_engine.cpp  137 correctness checks incl. crash recovery + concurrency
```
