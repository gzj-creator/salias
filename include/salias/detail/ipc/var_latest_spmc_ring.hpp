#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

#include "salias/detail/ipc/latest_spmc_ring.hpp"

namespace salias::ring {

// 控制段存放 Per-slot Seqlock 描述符环与分块覆写前哨，MagicRing 存放无帧头的 8B 对齐负载字节流。
template <std::size_t Capacity>
class VarLatestSpmcRing {
    static_assert(std::has_single_bit(Capacity) && Capacity >= 64 && Capacity <= SIZE_MAX / 2);
    static constexpr std::size_t kLine = latest_detail::kCacheLine;
    static constexpr std::size_t kReserveEnd = kLine;
    static constexpr std::size_t kCommittedCount = kLine * 2;
    static constexpr std::size_t kDescOffset = kLine * 3;
    static constexpr std::size_t kDescStride = 64;
    static constexpr std::size_t kDescSlots = std::min<std::size_t>(Capacity / 8, 32768);
    // 按 1/16 容量分块推进覆写前哨，既保持严格 O(1) 无扫帧，又让 99.9%+ 消息免写前哨缓存行。
    static constexpr std::size_t kReserveQuantum = std::max<std::size_t>(Capacity / 16, 8);
    static_assert(std::has_single_bit(kDescSlots) && kDescSlots >= 8);

    static constexpr std::size_t arena_step(std::size_t size) noexcept {
        return size == 0 ? 8 : fast_ring_detail::align_up(size, 8);
    }
    static constexpr std::size_t desc_offset(std::uint64_t index) noexcept {
        return kDescOffset + (index & (kDescSlots - 1)) * kDescStride;
    }

public:
    static constexpr latest_detail::Identity identity{0x53414C5653504D32ull, 1, 0, Capacity, 0, 1};
    static constexpr std::size_t required_storage_size() noexcept {
        return kDescOffset + kDescSlots * kDescStride;
    }
    static constexpr std::size_t producer_count() noexcept { return 1; }
    static constexpr std::size_t capacity_bytes() noexcept { return Capacity; }
    static constexpr std::size_t descriptor_slots() noexcept { return kDescSlots; }
    static constexpr std::size_t max_payload_size() noexcept {
        return Capacity - kReserveQuantum - 8;
    }

    // data 是一条 MagicRing 的两段连续别名。
    static latest_detail::Result<VarLatestSpmcRing> create(latest_detail::Bytes control,
                                                           latest_detail::Bytes data) noexcept {
        auto ok = latest_detail::validate(control, required_storage_size(), identity, true);
        if (!ok) return salias::detail::unexpected(ok.error());
        if (!valid_data(data)) return salias::detail::unexpected(FastRingError::InvalidArgument);
        std::memset(control.data() + kLine, 0, required_storage_size() - kLine);
        latest_detail::initialize(control, identity);
        return VarLatestSpmcRing(control.data(), data.data(), control.data(), data.data());
    }
    static latest_detail::Result<VarLatestSpmcRing> attach(latest_detail::ReadBytes control,
                                                           latest_detail::ReadBytes data) noexcept {
        auto ok = latest_detail::validate(control, required_storage_size(), identity, false);
        if (!ok) return salias::detail::unexpected(ok.error());
        if (!valid_data(data)) return salias::detail::unexpected(FastRingError::InvalidArgument);
        return VarLatestSpmcRing(control.data(), data.data(), nullptr, nullptr);
    }
    static latest_detail::Result<VarLatestSpmcRing> attach_writable(
        latest_detail::Bytes control, latest_detail::Bytes data) noexcept {
        auto ring = attach(control, data);
        if (!ring) return salias::detail::unexpected(ring.error());
        return VarLatestSpmcRing(control.data(), data.data(), control.data(), data.data());
    }

    class Producer {
    public:
        Producer(std::byte* control, std::byte* data)
            : control_(control),
              data_(data),
              scratch_(control ? std::make_unique_for_overwrite<std::byte[]>(max_payload_size())
                               : nullptr) {
            if (control_) {
                count_ = latest_detail::load(control_, kCommittedCount);
                reserved_horizon_ = latest_detail::load(control_, kReserveEnd);
                std::uint64_t last_end = 0;
                if (count_ > 0) {
                    const auto* prev = control_ + desc_offset(count_ - 1);
                    const auto prev_off = latest_detail::load(prev, 8, std::memory_order_relaxed);
                    const auto prev_sz = latest_detail::load(prev, 16, std::memory_order_relaxed);
                    if (prev_sz <= max_payload_size()) {
                        last_end = prev_off + arena_step(prev_sz);
                    }
                }
                // 正常交接时 reserved_horizon_ - last_end <= kReserveQuantum，从上一条已提交帧末尾续写；
                // 若曾有旧写端崩溃并把 kReserveEnd 推进超过一个量子，保守跳到 reserved_horizon_。
                const bool horizon_jumped =
                    reserved_horizon_ > last_end && (reserved_horizon_ - last_end) > kReserveQuantum;
                arena_pos_ = (last_end == 0 || horizon_jumped) ? reserved_horizon_ : last_end;
                if (arena_pos_ > reserved_horizon_) reserved_horizon_ = arena_pos_;
                std::atomic_thread_fence(std::memory_order_release);
            }
        }
        Producer(std::byte* control, std::byte* data, std::uint64_t count, std::uint64_t arena_pos,
                 std::uint64_t reserved_horizon)
            : control_(control),
              data_(data),
              count_(count),
              arena_pos_(arena_pos),
              reserved_horizon_(reserved_horizon),
              scratch_(control ? std::make_unique_for_overwrite<std::byte[]>(max_payload_size())
                               : nullptr) {}

        latest_detail::Result<void> try_push(latest_detail::ReadBytes bytes) noexcept {
            if (!control_) return salias::detail::unexpected(FastRingError::InvalidArgument);
            if (claimed_) return salias::detail::unexpected(FastRingError::ClaimOutstanding);
            if (bytes.size() > max_payload_size()) return salias::detail::unexpected(FastRingError::MessageTooLarge);

            const auto idx = count_;
            const auto offset = arena_pos_;
            const auto next_arena = offset + arena_step(bytes.size());

            if (next_arena > reserved_horizon_) [[unlikely]] {
                reserved_horizon_ = next_arena + kReserveQuantum;
                fast_ring_detail::atomic_at(control_, kReserveEnd)
                    .store(reserved_horizon_, std::memory_order_relaxed);
            }

            auto* desc = control_ + desc_offset(idx);
            auto seq = fast_ring_detail::atomic_at(desc, 0);
            seq.store(2 * idx + 1, std::memory_order_relaxed);
            // 单次 release 屏障同时排序前面的 kReserveEnd 更新与 seq=odd 写入，先于后续数据与描述符写入。
            std::atomic_thread_fence(std::memory_order_release);
            latest_detail::store_bytes(data_ + (offset & (Capacity - 1)), bytes);
            fast_ring_detail::atomic_at(desc, 8).store(offset, std::memory_order_relaxed);
            fast_ring_detail::atomic_at(desc, 16).store(bytes.size(), std::memory_order_relaxed);
            seq.store(2 * idx + 2, std::memory_order_release);

            count_ = idx + 1;
            arena_pos_ = next_arena;
            fast_ring_detail::atomic_at(control_, kCommittedCount)
                .store(count_, std::memory_order_release);
            __builtin_prefetch(control_ + desc_offset(count_), 1, 3);
            return {};
        }

        latest_detail::Result<latest_detail::Bytes> try_claim(std::size_t size) noexcept {
            if (!control_ || !scratch_) return salias::detail::unexpected(FastRingError::InvalidArgument);
            if (claimed_) return salias::detail::unexpected(FastRingError::ClaimOutstanding);
            if (size > max_payload_size()) return salias::detail::unexpected(FastRingError::MessageTooLarge);
            claimed_ = true;
            claimed_size_ = size;
            return latest_detail::Bytes(scratch_.get(), size);
        }
        latest_detail::Result<void> commit() noexcept {
            if (!std::exchange(claimed_, false))
              return salias::detail::unexpected(FastRingError::NoOutstandingClaim);
            const auto size = std::exchange(claimed_size_, 0);
            return try_push(latest_detail::ReadBytes(scratch_.get(), size));
        }
        void cancel() noexcept {
            claimed_ = false;
            claimed_size_ = 0;
        }

    private:
        std::byte* control_;
        std::byte* data_;
        std::uint64_t count_ = 0;
        std::uint64_t arena_pos_ = 0;
        std::uint64_t reserved_horizon_ = 0;
        bool claimed_ = false;
        std::size_t claimed_size_ = 0;
        std::unique_ptr<std::byte[]> scratch_;
    };

    class Consumer {
    public:
        Consumer(const std::byte* control, const std::byte* data) noexcept
            : control_(control),
              data_(data),
              next_(latest_detail::load(control, kCommittedCount)) {}

        latest_detail::Result<std::size_t> try_read_copy(latest_detail::Bytes dest) noexcept {
            const auto* desc = control_ + desc_offset(next_);
            const auto v1 = latest_detail::load(desc, 0);
            const auto expected = 2 * next_ + 2;
            if (v1 < expected) return salias::detail::unexpected(FastRingError::Empty);
            if (v1 != expected) return recover(v1 / 2);

            const auto offset = latest_detail::load(desc, 8, std::memory_order_relaxed);
            const auto size = latest_detail::load(desc, 16, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_acquire);
            const auto v2 = latest_detail::load(desc, 0, std::memory_order_relaxed);
            if (v2 != expected) return recover(v2 / 2);

            if (size > max_payload_size()) {
                return salias::detail::unexpected(FastRingError::IncompatibleLayout);
            }
            const auto r1 = latest_detail::load(control_, kReserveEnd);
            if (r1 < offset || r1 - offset > Capacity) return recover(next_ + 1);

            if (size > dest.size()) return salias::detail::unexpected(FastRingError::PayloadSizeMismatch);

            if (size > 0) {
                latest_detail::load_bytes(data_ + (offset & (Capacity - 1)), dest.first(size));
                std::atomic_thread_fence(std::memory_order_acquire);
                const auto r2 = latest_detail::load(control_, kReserveEnd, std::memory_order_relaxed);
                if (r2 < offset || r2 - offset > Capacity) return recover(next_ + 1);
            }
            ++next_;
            return size;
        }

        std::uint64_t lagged_messages() const noexcept { return lagged_; }
        std::uint64_t skipped_messages() const noexcept { return skipped_; }
        std::uint64_t skip_to_latest() noexcept {
            const auto tail = latest_detail::load(control_, kCommittedCount);
            if (tail <= next_ + 1) return 0;
            const auto target = tail - 1;
            const auto advance = target - next_;
            const auto reserved = latest_detail::load(control_, kReserveEnd);

            auto low = tail > kDescSlots ? std::max(next_, tail - kDescSlots) : next_;
            auto high = target;
            while (low < high) {
                const auto mid = low + (high - low) / 2;
                if (frame_alive_at(mid, reserved)) {
                    high = mid;
                } else {
                    low = mid + 1;
                }
            }
            const auto lost = low - next_;
            lagged_ += lost;
            skipped_ += advance - lost;
            next_ = target;
            return advance;
        }

    private:
        bool frame_alive_at(std::uint64_t index, std::uint64_t reserved) const noexcept {
            const auto* desc = control_ + desc_offset(index);
            const auto expected = 2 * index + 2;
            if (latest_detail::load(desc, 0) != expected) return false;
            const auto offset = latest_detail::load(desc, 8, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_acquire);
            if (latest_detail::load(desc, 0, std::memory_order_relaxed) != expected) return false;
            return reserved >= offset && reserved - offset <= Capacity;
        }

        bool frame_alive(std::uint64_t index) const noexcept {
            const auto* desc = control_ + desc_offset(index);
            const auto expected = 2 * index + 2;
            if (latest_detail::load(desc, 0) != expected) return false;
            const auto offset = latest_detail::load(desc, 8, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_acquire);
            if (latest_detail::load(desc, 0, std::memory_order_relaxed) != expected) return false;
            const auto reserved = latest_detail::load(control_, kReserveEnd);
            return reserved >= offset && reserved - offset <= Capacity;
        }

        latest_detail::Result<std::size_t> recover(std::uint64_t min_tail) noexcept {
            const auto tail = std::max(min_tail, latest_detail::load(control_, kCommittedCount));
            if (tail - 1 > next_) {
                const auto target = tail - 1;
                if (frame_alive(target)) {
                    lagged_ += target - next_;
                    next_ = target;
                    return salias::detail::unexpected(FastRingError::Lagged);
                }
            }
            lagged_ += tail - next_;
            next_ = tail;
            return salias::detail::unexpected(FastRingError::Lagged);
        }

        const std::byte* control_;
        const std::byte* data_;
        std::uint64_t next_;
        std::uint64_t lagged_ = 0;
        std::uint64_t skipped_ = 0;
    };

    Producer producer() const { return Producer(write_control_, write_data_); }
    latest_detail::Result<Producer> open_producer(bool takeover) const {
        if (!write_control_ || !write_data_) {
            return salias::detail::unexpected(FastRingError::InvalidArgument);
        }
        if (!takeover) return Producer(write_control_, write_data_);

        const auto t = latest_detail::load(write_control_, kCommittedCount);
        const auto reserve_end = latest_detail::load(write_control_, kReserveEnd);
        if (t > (UINT64_MAX - 2u) / 2u || (reserve_end & 7u) != 0 ||
            reserve_end > UINT64_MAX - Capacity) {
            return salias::detail::unexpected(FastRingError::RecoveryRequired);
        }
        if (t > 0 && latest_detail::load(write_control_ + desc_offset(t - 1), 0) != 2u * (t - 1) + 2u) {
            return salias::detail::unexpected(FastRingError::RecoveryRequired);
        }

        const auto* desc = write_control_ + desc_offset(t);
        const auto seq = latest_detail::load(desc, 0);
        const auto even = 2u * t + 2u;
        const auto odd = 2u * t + 1u;
        std::uint64_t count = t;
        if (seq == even) {
            const auto off = latest_detail::load(desc, 8, std::memory_order_relaxed);
            const auto sz = latest_detail::load(desc, 16, std::memory_order_relaxed);
            if (sz > max_payload_size() || (off & 7u) != 0) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
            const auto step = arena_step(sz);
            if (off > UINT64_MAX - step || off + step > reserve_end) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
            const auto next = t + 1u;
            const auto next_seq = latest_detail::load(write_control_ + desc_offset(next), 0);
            const auto expected_next =
                next < kDescSlots ? std::uint64_t{0} : 2u * (next - kDescSlots) + 2u;
            if (next_seq != expected_next) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
            fast_ring_detail::atomic_at(write_control_, kCommittedCount)
                .store(next, std::memory_order_release);
            count = next;
        } else if (seq != odd) {
            const auto expected_old = t < kDescSlots ? std::uint64_t{0} : 2u * (t - kDescSlots) + 2u;
            if (seq != expected_old) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
        }

        if (count > 0) {
            const auto* prev = write_control_ + desc_offset(count - 1);
            const auto prev_off = latest_detail::load(prev, 8, std::memory_order_relaxed);
            const auto prev_sz = latest_detail::load(prev, 16, std::memory_order_relaxed);
            if (prev_sz > max_payload_size() || (prev_off & 7u) != 0) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
            const auto step = arena_step(prev_sz);
            if (prev_off > UINT64_MAX - step || reserve_end < prev_off + step) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
        }
        // 崩溃接管以 kReserveEnd 同时初始化 arena_pos_ 和 reserved_horizon_，
        // 首次发送会先推进覆盖前哨再写正文，跳过旧写者可能写了一半的字节区。
        return Producer(write_control_, write_data_, count, reserve_end, reserve_end);
    }
    Consumer consumer() const noexcept { return Consumer(control_, data_); }

    static bool valid_data(latest_detail::ReadBytes data) noexcept {
        return data.size() == Capacity * 2 && reinterpret_cast<std::uintptr_t>(data.data()) % 8 == 0;
    }

private:
    VarLatestSpmcRing(const std::byte* control, const std::byte* data, std::byte* write_control,
                      std::byte* write_data) noexcept
        : control_(control), data_(data), write_control_(write_control), write_data_(write_data) {}
    const std::byte* control_;
    const std::byte* data_;
    std::byte* write_control_;
    std::byte* write_data_;
};
}  // namespace salias::ring
