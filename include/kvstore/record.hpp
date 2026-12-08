#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include <cstring>

namespace kvstore {

// On-disk record layout (append-only log / WAL entry):
//
//   [ uint32_t crc32       ]  4 bytes  - CRC32 over (op, key, value)
//   [ uint8_t  op          ]  1 byte   - 1 = PUT, 2 = DELETE
//   [ uint32_t key_len     ]  4 bytes
//   [ uint32_t val_len     ]  4 bytes  - 0 for DELETE
//   [ key bytes            ]  key_len
//   [ value bytes          ]  val_len
//
// The log itself *is* the write-ahead log: every mutation is appended here
// before the in-memory index is updated, so replaying the log from offset 0
// on startup is sufficient to rebuild full state (crash recovery).

enum class OpType : uint8_t { Put = 1, Delete = 2 };

struct RecordHeader {
    uint32_t crc32 = 0;
    uint8_t op = 0;
    uint32_t key_len = 0;
    uint32_t val_len = 0;

    static constexpr size_t kEncodedSize =
        sizeof(uint32_t) + sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
};

// Minimal CRC32 (IEEE 802.3 polynomial), table-driven. Self-contained on
// purpose so this project has zero third-party dependencies.
uint32_t crc32(const uint8_t* data, size_t len);

// Serializes a full record (header + key + value) into `out`, appending to
// whatever is already there. Returns the number of bytes written.
size_t encode_record(OpType op, const std::string& key, const std::string& value,
                      std::vector<uint8_t>& out);

}  // namespace kvstore
