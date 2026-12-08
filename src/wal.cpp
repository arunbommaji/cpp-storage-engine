#include "kvstore/wal.hpp"

#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <stdexcept>
#include <vector>
#include <cstring>

namespace kvstore {

Wal::Wal(std::string path) : path_(std::move(path)) {}

Wal::~Wal() {
    if (fd_ >= 0) {
        ::fsync(fd_);
        ::close(fd_);
    }
}

namespace {
bool read_exact(int fd, uint64_t offset, void* buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = ::pread(fd, static_cast<uint8_t*>(buf) + total, len - total,
                             static_cast<off_t>(offset + total));
        if (n <= 0) return false;  // EOF or error -> short/truncated record
        total += static_cast<size_t>(n);
    }
    return true;
}
}  // namespace

void Wal::open_and_replay(const ReplayCallback& cb) {
    fd_ = ::open(path_.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd_ < 0) {
        throw std::runtime_error("Wal: failed to open " + path_);
    }

    struct stat st{};
    if (::fstat(fd_, &st) != 0) {
        throw std::runtime_error("Wal: fstat failed on " + path_);
    }
    const uint64_t file_size = static_cast<uint64_t>(st.st_size);

    uint64_t offset = 0;
    uint64_t last_valid_end = 0;

    while (offset + RecordHeader::kEncodedSize <= file_size) {
        uint8_t header_buf[RecordHeader::kEncodedSize];
        if (!read_exact(fd_, offset, header_buf, sizeof(header_buf))) break;

        RecordHeader h{};
        std::memcpy(&h.crc32, header_buf + 0, 4);
        h.op = header_buf[4];
        std::memcpy(&h.key_len, header_buf + 5, 4);
        std::memcpy(&h.val_len, header_buf + 9, 4);

        const uint64_t payload_start = offset + RecordHeader::kEncodedSize;
        const uint64_t record_end = payload_start + h.key_len + h.val_len;
        if (record_end > file_size) {
            // Truncated mid-write (crash). Stop replay here; the caller
            // will truncate the file back to `last_valid_end` below.
            break;
        }
        if (h.op != static_cast<uint8_t>(OpType::Put) &&
            h.op != static_cast<uint8_t>(OpType::Delete)) {
            break;  // corrupt op byte -> treat rest of file as garbage
        }

        std::vector<uint8_t> payload(h.key_len + h.val_len);
        if (!read_exact(fd_, payload_start, payload.data(), payload.size())) break;

        // Verify CRC over (op, key_len, val_len, key, value) -- must match
        // what encode_record() computed at write time.
        std::vector<uint8_t> crc_input;
        crc_input.reserve(1 + 8 + payload.size());
        crc_input.push_back(h.op);
        auto append_u32 = [&crc_input](uint32_t v) {
            for (int i = 0; i < 4; ++i)
                crc_input.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
        };
        append_u32(h.key_len);
        append_u32(h.val_len);
        crc_input.insert(crc_input.end(), payload.begin(), payload.end());
        if (crc32(crc_input.data(), crc_input.size()) != h.crc32) {
            // Corrupt/partially-flushed record. Stop replay here.
            break;
        }

        std::string key(reinterpret_cast<char*>(payload.data()), h.key_len);
        const uint64_t value_offset = payload_start + h.key_len;

        cb(static_cast<OpType>(h.op), key, value_offset, h.val_len);

        offset = record_end;
        last_valid_end = record_end;
    }

    if (last_valid_end < file_size) {
        // Discard the corrupt/incomplete tail -- this is the crash-recovery
        // truncation. Every fully-written record before it is preserved.
        if (::ftruncate(fd_, static_cast<off_t>(last_valid_end)) != 0) {
            throw std::runtime_error("Wal: failed to truncate corrupt tail of " + path_);
        }
    }

    write_offset_ = last_valid_end;
}

Wal::AppendResult Wal::append(OpType op, const std::string& key, const std::string& value,
                               bool fsync_every_write) {
    std::vector<uint8_t> buf;
    encode_record(op, key, value, buf);

    std::lock_guard<std::mutex> lock(write_mutex_);
    const uint64_t start = write_offset_;

    size_t total = 0;
    while (total < buf.size()) {
        ssize_t n = ::pwrite(fd_, buf.data() + total, buf.size() - total,
                              static_cast<off_t>(start + total));
        if (n <= 0) {
            throw std::runtime_error("Wal: write failed on " + path_);
        }
        total += static_cast<size_t>(n);
    }
    if (fsync_every_write) {
        ::fsync(fd_);
    }

    const uint64_t value_offset = start + RecordHeader::kEncodedSize + key.size();
    write_offset_ = start + buf.size();
    return AppendResult{value_offset, static_cast<uint32_t>(value.size())};
}

std::string Wal::read_value(uint64_t offset, uint32_t len) const {
    if (len == 0) return {};
    std::string out(len, '\0');
    if (!read_exact(fd_, offset, out.data(), len)) {
        throw std::runtime_error("Wal: read_value failed at offset " + std::to_string(offset));
    }
    return out;
}

void Wal::sync() const { ::fsync(fd_); }

uint64_t Wal::size_bytes() const {
    std::lock_guard<std::mutex> lock(write_mutex_);
    return write_offset_;
}

}  // namespace kvstore
