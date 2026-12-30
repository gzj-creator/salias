#pragma once

#include <atomic>
#include <cstdint>

#include "ipc/hybrid_detail.hpp"

namespace salias::channel::hybrid_detail {

// A reservation is visible to registration and takeover only after the selector
// flips. Until then the previous (byte position, message count) pair is intact.
// The two copies fit in one cache line, separate from the published position.
struct ReservationLog {
    struct Cursor {
        std::uint64_t position = 0;
        std::uint64_t messages = 0;
    };

    struct Snapshot {
        std::uint64_t selector;
        unsigned bank;
        Cursor cursor;
    };

    // A synchronous batch has only one open header until commit_batch publishes
    // its first frame. If interrupted, this reservation extends to the current tail.
    static constexpr std::uint32_t kPendingBatch = 1u << 5;
    static constexpr unsigned kLanes = 16;
    static constexpr std::uint64_t sequence_mask = UINT64_MAX >> kLanes;
    static_assert(64 - kLanes >= frame::kSequenceLowBits);
    Cursor cursors[2]{};
    std::uint64_t selected = 0;

    // Multi-writer Ordered uses one 64-bit CAS to allocate sequence numbers AND
    // switch this producer's cursor. Low 16 bits select one bank per lane. The
    // other 48 supply the low 24 wire bits. New readers get the full 64-bit
    // sequence by summing all selected counts while holding the registration gate.
    // FIFO and single-writer Ordered need only a lane-local release store.
    Snapshot snapshot(std::uint64_t* order, unsigned lane) noexcept {
        const auto selector = std::atomic_ref(order ? *order : selected).load(std::memory_order_acquire);
        const unsigned bank = (selector >> (order ? lane : 0u)) & 1u;
        auto& cursor = cursors[bank];
        return {selector, bank,
            {std::atomic_ref(cursor.position).load(std::memory_order_relaxed),
                std::atomic_ref(cursor.messages).load(std::memory_order_relaxed)}};
    }

    Cursor read(std::uint64_t* order, unsigned lane) noexcept {
        return snapshot(order, lane).cursor;
    }

    void prepare(unsigned next, Cursor cursor) noexcept {
        std::atomic_ref(cursors[next].position).store(cursor.position, std::memory_order_relaxed);
        std::atomic_ref(cursors[next].messages).store(cursor.messages, std::memory_order_relaxed);
    }

    [[gnu::always_inline]] std::uint64_t reserve(
        std::uint64_t* order, unsigned lane, unsigned next, Cursor cursor, std::uint64_t* header,
        std::uint32_t length, std::uint32_t count, std::uint32_t flags,
        std::uint64_t& predicted) noexcept {
        prepare(next, cursor);
        const auto mark = [&](std::uint64_t seq) {
            // A LowLatency reader may already be polling this word. Keep COMMITTED
            // clear until the payload, expiry and any interior batch frames are ready.
            AtomicHeader(*header).store(pack_header(length, meta_for_sequence(seq, false) | flags),
                                        std::memory_order_relaxed);
        };
        if (!order) {
            const auto seq = cursor.messages - count;
            mark(seq);
            std::atomic_ref(selected).store(next, std::memory_order_release);
            return seq;
        }

        auto global = std::atomic_ref(*order);
        // Start with the opening snapshot or our previous CAS result.
        // On a miss compare_exchange refreshes old before we stamp the next guess.
        auto old = predicted;
        const auto delta = std::uint64_t{count} << kLanes;
        const auto bit = std::uint64_t{1} << lane;
        for (;;) {
            const auto seq = old >> kLanes;
            mark(seq);
            const auto desired = (old + delta) ^ bit;
            if (global.compare_exchange_weak(old, desired, std::memory_order_release,
                                             std::memory_order_relaxed)) {
                predicted = desired;
                return seq;
            }
        }
    }
};

// Called only for an exclusively claimed abandoned writer, with new reservations
// and subscriber registration excluded. A live reader can still consume the prefix.
bool repair_reservations(ring::MagicRing& ring, ReservationLog& log, unsigned lane,
                         std::uint64_t* order, std::uint64_t& published, std::uint64_t reader_floor,
                         std::uint64_t window, bool low_latency, std::uint32_t fixed_size) noexcept;

}  // namespace salias::channel::hybrid_detail
