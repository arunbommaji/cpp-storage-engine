#include "kvstore/record.hpp"

namespace kvstore {

namespace {
// Standard reflected CRC32 table (IEEE 802.3), generated once at startup.
struct Crc32Table {
    uint32_t table[256];
    Crc32Table() {
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) {
                c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            }
            table[i] = c;
        }
    }
};
const Crc32Table kCrcTable;
}  // namespace

uint32_t crc32(const uint8_t* data, size_t len) {
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        c = kCrcTable.table[(c ^ data[i]) & 0xFF] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFu;
}

size_t encode_record(OpType op, const std::string& key, const std::string& value,
                      std::vector<uint8_t>& out) {
    const uint32_t key_len = static_cast<uint32_t>(key.size());
    const uint32_t val_len = static_cast<uint32_t>(value.size());

    // Compute CRC over (op, key_len, val_len, key, value) so any bit flip in
    // the payload or the length fields is caught on replay.
    std::vector<uint8_t> crc_input;
    crc_input.reserve(1 + 8 + key_len + val_len);
    crc_input.push_back(static_cast<uint8_t>(op));
    auto append_u32 = [&crc_input](uint32_t v) {
        for (int i = 0; i < 4; ++i) crc_input.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
    };
    append_u32(key_len);
    append_u32(val_len);
    crc_input.insert(crc_input.end(), key.begin(), key.end());
    crc_input.insert(crc_input.end(), value.begin(), value.end());
    const uint32_t crc = crc32(crc_input.data(), crc_input.size());

    const size_t start = out.size();
    auto push_u32 = [&out](uint32_t v) {
        for (int i = 0; i < 4; ++i) out.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
    };
    push_u32(crc);
    out.push_back(static_cast<uint8_t>(op));
    push_u32(key_len);
    push_u32(val_len);
    out.insert(out.end(), key.begin(), key.end());
    out.insert(out.end(), value.begin(), value.end());
    return out.size() - start;
}

}  // namespace kvstore
