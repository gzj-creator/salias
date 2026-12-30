#include "ipc/reservation.hpp"

#include "ipc/shm_lifecycle.hpp"

namespace salias::channel::hybrid_detail {
namespace {

struct Record {
    std::uint32_t length;
    std::uint32_t meta;
    std::uint64_t stride;
    std::uint64_t count;
};

// Never search payload bytes for a plausible header. Only traverse established
// frame boundaries. An interrupted batch may contain stale or half-written
// interior headers, so the pending first header describes the entire suffix.
Record read_record(ring::MagicRing& ring, std::uint64_t pos, std::uint64_t end) noexcept {
    const auto word = AtomicHeader(*header_at(ring, pos)).load(std::memory_order_acquire);
    const auto length = static_cast<std::uint32_t>(word);
    const auto meta = static_cast<std::uint32_t>(word >> 32);
    const auto stride = frame::frame_len(length, (meta & frame::FLAG_HAS_EXPIRY) != 0);
    const auto count = meta & ReservationLog::kPendingBatch ? (end - pos) / stride : 1;
    return {length, meta, stride, count};
}

bool valid(const Record& rec, std::uint64_t remaining, std::uint32_t fixed_size) noexcept {
    constexpr auto required = frame::FLAG_BEGIN | frame::FLAG_END;
    constexpr auto allowed = required | frame::FLAG_HAS_EXPIRY | frame::FLAG_COMMITTED |
                             frame::FLAG_PADDING | ReservationLog::kPendingBatch;
    if ((rec.meta & required) != required || (rec.meta & 0xffu & ~allowed) != 0 ||
        (fixed_size && rec.length != fixed_size) || rec.stride > remaining) return false;
    if (rec.meta & ReservationLog::kPendingBatch) {
        return !(rec.meta & (frame::FLAG_COMMITTED | frame::FLAG_PADDING)) &&
               rec.count >= 2 && rec.count <= UINT32_MAX && rec.count * rec.stride == remaining;
    }
    return !(rec.meta & frame::FLAG_PADDING) || (rec.meta & frame::FLAG_COMMITTED);
}

void pad(ring::MagicRing& ring, std::uint64_t pos, const Record& rec) noexcept {
    const auto seq = frame::sequence_low_from_meta(rec.meta);
    // Publish the batch head last. A second takeover can always retry the whole
    // batch or see a complete set of independent padding frames.
    for (auto i = rec.count; i != 0; --i) {
        const auto meta = meta_for_sequence(seq + i - 1, true) | frame::FLAG_PADDING |
                          (rec.meta & frame::FLAG_HAS_EXPIRY);
        AtomicHeader(*header_at(ring, pos + (i - 1) * rec.stride))
            .store(pack_header(rec.length, meta), std::memory_order_release);
    }
}

}  // namespace

bool repair_reservations(ring::MagicRing& ring, ReservationLog& log, unsigned lane,
                         std::uint64_t* order, std::uint64_t& published, std::uint64_t reader_floor,
                         std::uint64_t window, bool low_latency, std::uint32_t fixed_size) noexcept {
    const auto snapshot = log.snapshot(order, lane);
    const auto tail = snapshot.cursor;
    const auto start = std::atomic_ref(published).load(std::memory_order_acquire);
    if (start > tail.position || reader_floor > tail.position ||
        (start | tail.position) % frame::kFrameAlign != 0 || tail.position - start > window ||
        window > ring.capacity() - (low_latency ? frame::kHeaderSize : 0)) return false;
    if (start == tail.position) {
        // A crash before the selector switched can leave a speculative header.
        if (low_latency) AtomicHeader(*header_at(ring, start)).store(0, std::memory_order_release);
        return true;
    }

    // Do not rewind past a late subscriber's starting cursor, any completed
    // out-of-order commit, or an already allocated cross-producer sequence.
    auto keep = start;
    std::uint64_t total = 0;
    std::uint64_t retained = 0;
    std::uint64_t next = 0;
    for (auto pos = start; pos < tail.position;) {
        const auto rec = read_record(ring, pos, tail.position);
        if (!valid(rec, tail.position - pos, fixed_size)) return false;
        if (!order) {
            const auto seq = frame::sequence_low_from_meta(rec.meta);
            if (total && seq != frame::sequence_low(next)) return false;
            next = seq + rec.count;
        }
        const auto end = pos + rec.stride * rec.count;
        if (reader_floor > pos && reader_floor < end) return false;
        total += rec.count;
        if (order || end <= reader_floor || (rec.meta & frame::FLAG_COMMITTED)) {
            keep = end;
            retained = total;
        }
        pos = end;
    }
    if (total > tail.messages ||
        (!order && frame::sequence_low(next) != frame::sequence_low(tail.messages))) {
        return false;
    }
    if (keep != tail.position) {
        const auto bank = snapshot.bank ^ 1u;
        log.prepare(bank, {keep, tail.messages - (total - retained)});
        std::atomic_ref(log.selected).store(bank, std::memory_order_release);
    }
    // Install the stop before exposing a gap to a header-polling reader. An
    // already committed first header may have become visible before the crash.
    if (low_latency) AtomicHeader(*header_at(ring, keep)).store(0, std::memory_order_release);
    for (auto pos = start; pos < keep;) {
        const auto rec = read_record(ring, pos, keep);
        if (!(rec.meta & frame::FLAG_COMMITTED)) pad(ring, pos, rec);
        pos += rec.stride * rec.count;
    }
    shm_detail::before_recovered_tail_publish();
    std::atomic_ref(published).store(keep, std::memory_order_release);
    return true;
}

}  // namespace salias::channel::hybrid_detail
