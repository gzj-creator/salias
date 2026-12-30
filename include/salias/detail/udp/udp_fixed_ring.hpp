/**
 * @file include/salias/detail/udp/udp_fixed_ring.hpp
 * @brief 纯 UDP 专用定长滑窗环（紧密 stride = sizeof(T)，零 64B 伪共享填充，零原子指令）。
 * @details 与跨进程共享内存 Fast*Ring 不同，纯 Transport::Udp 端点由单发送者/单接收者独占私有内存：
 *          - 发送端 UdpFixedTxRing 维护非原子三游标 [acked_head_, sent_cursor_, committed_tail_]：
 *            try_claim() 仅需一次无符号减法校验窗口，commit() 仅需一条 ++committed_tail_；
 *            连续已提交槽位在内存中以 K * sizeof(T) 紧密相邻，sendmsg iovec 直接零拷贝切片上卡。
 *          - 接收端 UdpFixedRxRing 集成 SlotSackBitmap 乱序直落重组，并在 poll<Chunk, Max>(handler)
 *            中直接将对齐槽位以 const T& 原位传递给内联回调（零 copy_from_bytes 栈临时拷贝）。
 */
#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <span>

#include "salias/detail/common/expected.hpp"
#include "salias/detail/common/ring_error.hpp"
#include "salias/detail/udp/sack_bitmap.hpp"

namespace salias::detail::udp {

template <std::size_t PayloadSize, std::size_t CapacitySlots, std::size_t Alignment = 64>
class UdpFixedTxRing {
    static_assert(PayloadSize > 0, "PayloadSize must be positive");
    static_assert(CapacitySlots > 0 && std::has_single_bit(CapacitySlots),
                  "CapacitySlots must be a power of two");
    static constexpr std::size_t kMask = CapacitySlots - 1;
    static constexpr std::size_t kAllocAlign = std::max<std::size_t>(64, Alignment);
    static constexpr std::size_t kTotalBytes = CapacitySlots * PayloadSize;

public:
    using ClaimResult = Expected<std::span<std::byte>, ring::FastRingError>;

    UdpFixedTxRing() {
        storage_ = static_cast<std::byte*>(::operator new(kTotalBytes, std::align_val_t{kAllocAlign}));
        std::memset(storage_, 0, kTotalBytes);
    }

    ~UdpFixedTxRing() noexcept {
        if (storage_ != nullptr) {
            ::operator delete(storage_, std::align_val_t{kAllocAlign});
        }
    }

    UdpFixedTxRing(const UdpFixedTxRing&) = delete;
    UdpFixedTxRing& operator=(const UdpFixedTxRing&) = delete;

    UdpFixedTxRing(UdpFixedTxRing&& other) noexcept
        : storage_(other.storage_),
          acked_head_(other.acked_head_),
          sent_cursor_(other.sent_cursor_),
          committed_tail_(other.committed_tail_),
          remote_window_slots_(other.remote_window_slots_),
          claimed_(other.claimed_) {
        other.storage_ = nullptr;
        other.claimed_ = false;
    }

    UdpFixedTxRing& operator=(UdpFixedTxRing&& other) noexcept {
        if (this != &other) {
            if (storage_ != nullptr) {
                ::operator delete(storage_, std::align_val_t{kAllocAlign});
            }
            storage_ = other.storage_;
            acked_head_ = other.acked_head_;
            sent_cursor_ = other.sent_cursor_;
            committed_tail_ = other.committed_tail_;
            remote_window_slots_ = other.remote_window_slots_;
            claimed_ = other.claimed_;
            other.storage_ = nullptr;
            other.claimed_ = false;
        }
        return *this;
    }

    [[nodiscard]] ClaimResult try_claim() noexcept {
        if (storage_ == nullptr) return unexpected(ring::FastRingError::InvalidArgument);
        if (claimed_) return unexpected(ring::FastRingError::ClaimOutstanding);
        const std::size_t window = std::min<std::size_t>(CapacitySlots, remote_window_slots_);
        if (committed_tail_ - acked_head_ >= window) {
            return unexpected(ring::FastRingError::BackPressured);
        }
        claimed_ = true;
        std::byte* slot = storage_ + ((committed_tail_ & kMask) * PayloadSize);
        return std::span<std::byte>(slot, PayloadSize);
    }

    Expected<void, ring::FastRingError> commit() noexcept {
        if (!claimed_) return unexpected(ring::FastRingError::NoOutstandingClaim);
        claimed_ = false;
        ++committed_tail_;
        return {};
    }

    Expected<void, ring::FastRingError> try_push(std::span<const std::byte> bytes) noexcept {
        if (bytes.size() != PayloadSize) return unexpected(ring::FastRingError::PayloadSizeMismatch);
        auto claim = try_claim();
        if (!claim) return unexpected(claim.error());
        std::memcpy(claim->data(), bytes.data(), PayloadSize);
        return commit();
    }

    /// 获取从 start_seq 起最多 max_slots 个槽位的至多两段连续内存视图（用于 sendmsg scatter-gather）。
    struct ContiguousSlices {
        std::span<const std::byte> first{};
        std::span<const std::byte> second{};
        std::size_t slot_count = 0;
    };

    [[nodiscard]] ContiguousSlices slice_slots(std::uint64_t start_seq,
                                               std::size_t max_slots) const noexcept {
        ContiguousSlices out{};
        if (storage_ == nullptr || max_slots == 0 || start_seq >= committed_tail_) return out;
        const std::size_t avail = static_cast<std::size_t>(committed_tail_ - start_seq);
        const std::size_t count = std::min(avail, max_slots);
        const std::size_t idx = static_cast<std::size_t>(start_seq) & kMask;
        const std::size_t first_slots = std::min(count, CapacitySlots - idx);
        out.first = std::span<const std::byte>(storage_ + idx * PayloadSize, first_slots * PayloadSize);
        if (count > first_slots) {
            out.second = std::span<const std::byte>(storage_, (count - first_slots) * PayloadSize);
        }
        out.slot_count = count;
        return out;
    }

    void advance_sent(std::uint64_t new_sent) noexcept {
        if (new_sent > sent_cursor_ && new_sent <= committed_tail_) {
            sent_cursor_ = new_sent;
        }
    }

    void advance_acked(std::uint64_t new_acked) noexcept {
        if (new_acked > acked_head_) {
            acked_head_ = std::min(new_acked, committed_tail_);
            if (sent_cursor_ < acked_head_) sent_cursor_ = acked_head_;
        }
    }

    void set_remote_window_slots(std::size_t slots) noexcept {
        if (slots > 0) remote_window_slots_ = std::min(slots, CapacitySlots);
    }

    [[nodiscard]] std::uint64_t acked_head() const noexcept { return acked_head_; }
    [[nodiscard]] std::uint64_t sent_cursor() const noexcept { return sent_cursor_; }
    [[nodiscard]] std::uint64_t committed_tail() const noexcept { return committed_tail_; }
    [[nodiscard]] bool has_space() const noexcept {
        return committed_tail_ - acked_head_ < remote_window_slots_;
    }
    [[nodiscard]] std::size_t unsent_slots() const noexcept {
        return static_cast<std::size_t>(committed_tail_ - sent_cursor_);
    }
    [[nodiscard]] static constexpr std::size_t capacity_slots() noexcept { return CapacitySlots; }
    [[nodiscard]] static constexpr std::size_t payload_size() noexcept { return PayloadSize; }

private:
    std::byte* storage_ = nullptr;
    std::uint64_t acked_head_ = 0;
    std::uint64_t sent_cursor_ = 0;
    std::uint64_t committed_tail_ = 0;
    std::size_t remote_window_slots_ = CapacitySlots;
    bool claimed_ = false;
};

template <std::size_t PayloadSize, std::size_t CapacitySlots, std::size_t Alignment = 64>
class UdpFixedRxRing {
    static_assert(PayloadSize > 0, "PayloadSize must be positive");
    static_assert(CapacitySlots > 0 && std::has_single_bit(CapacitySlots),
                  "CapacitySlots must be a power of two");
    static constexpr std::size_t kMask = CapacitySlots - 1;
    static constexpr std::size_t kAllocAlign = std::max<std::size_t>(64, Alignment);
    static constexpr std::size_t kTotalBytes = CapacitySlots * PayloadSize;

public:
    UdpFixedRxRing() {
        storage_ = static_cast<std::byte*>(::operator new(kTotalBytes, std::align_val_t{kAllocAlign}));
        std::memset(storage_, 0, kTotalBytes);
    }

    ~UdpFixedRxRing() noexcept {
        if (storage_ != nullptr) {
            ::operator delete(storage_, std::align_val_t{kAllocAlign});
        }
    }

    UdpFixedRxRing(const UdpFixedRxRing&) = delete;
    UdpFixedRxRing& operator=(const UdpFixedRxRing&) = delete;

    UdpFixedRxRing(UdpFixedRxRing&& other) noexcept
        : storage_(other.storage_),
          consumed_head_(other.consumed_head_),
          contiguous_tail_(other.contiguous_tail_),
          sack_(other.sack_),
          reading_(other.reading_) {
        other.storage_ = nullptr;
        other.reading_ = false;
    }

    UdpFixedRxRing& operator=(UdpFixedRxRing&& other) noexcept {
        if (this != &other) {
            if (storage_ != nullptr) {
                ::operator delete(storage_, std::align_val_t{kAllocAlign});
            }
            storage_ = other.storage_;
            consumed_head_ = other.consumed_head_;
            contiguous_tail_ = other.contiguous_tail_;
            sack_ = other.sack_;
            reading_ = other.reading_;
            other.storage_ = nullptr;
            other.reading_ = false;
        }
        return *this;
    }

    void reset_session(std::uint64_t start_seq = 0) noexcept {
        consumed_head_ = start_seq;
        contiguous_tail_ = start_seq;
        reading_ = false;
        sack_.reset(start_seq);
    }

    /// 将网络收到的 K 个连续定长槽 [start_seq, start_seq + count) 直接写入对应环槽并推进连续尾。
    bool ingest_slots(std::uint64_t start_seq, std::span<const std::byte> data) noexcept {
        if (storage_ == nullptr) return false;
        if (data.empty()) return true;
        if ((data.size() % PayloadSize) != 0) return false;
        std::size_t count = data.size() / PayloadSize;
        std::size_t src_off = 0;

        // 过滤已确认/重复的前缀
        if (start_seq < contiguous_tail_) {
            const std::uint64_t dup = contiguous_tail_ - start_seq;
            if (dup >= count) return true;
            start_seq += dup;
            count -= static_cast<std::size_t>(dup);
            src_off += static_cast<std::size_t>(dup) * PayloadSize;
        }

        // 超出接收窗口的包裁切至可用窗口上限，防止覆盖未消费槽
        const std::uint64_t window_end =
            consumed_head_ <= std::numeric_limits<std::uint64_t>::max() - CapacitySlots
                ? consumed_head_ + CapacitySlots
                : std::numeric_limits<std::uint64_t>::max();
        if (start_seq >= window_end) return false;
        if (count > window_end - start_seq) {
            count = static_cast<std::size_t>(window_end - start_seq);
        }

        const std::size_t idx = static_cast<std::size_t>(start_seq) & kMask;
        const std::size_t first_slots = std::min(count, CapacitySlots - idx);
        std::memcpy(storage_ + idx * PayloadSize, data.data() + src_off, first_slots * PayloadSize);
        if (count > first_slots) {
            std::memcpy(storage_, data.data() + src_off + first_slots * PayloadSize,
                        (count - first_slots) * PayloadSize);
        }

        contiguous_tail_ = sack_.mark_and_advance(contiguous_tail_, start_seq, count);
        return true;
    }

    bool skip_to_gap(std::uint64_t new_seq) noexcept {
        if (new_seq > contiguous_tail_) {
            if (reading_ && new_seq > consumed_head_) {
                return false;
            }
            contiguous_tail_ = sack_.skip_to(contiguous_tail_, new_seq);
            if (consumed_head_ < new_seq) consumed_head_ = new_seq;
        }
        return true;
    }

    /// 原位零拷贝读取下一就绪槽指针；无可读槽返回 nullptr。
    [[nodiscard]] const std::byte* peek_slot() noexcept {
        if (reading_ || consumed_head_ >= contiguous_tail_ || storage_ == nullptr) return nullptr;
        reading_ = true;
        return storage_ + ((consumed_head_ & kMask) * PayloadSize);
    }

    void cancel_read() noexcept { reading_ = false; }

    void release_slot() noexcept {
        if (reading_) {
            reading_ = false;
            ++consumed_head_;
        }
    }

    [[nodiscard]] std::uint64_t consumed_head() const noexcept { return consumed_head_; }
    [[nodiscard]] std::uint64_t contiguous_tail() const noexcept { return contiguous_tail_; }
    [[nodiscard]] std::size_t readable_slots() const noexcept {
        return static_cast<std::size_t>(contiguous_tail_ - consumed_head_);
    }
    [[nodiscard]] const SlotSackBitmap<CapacitySlots>& sack() const noexcept { return sack_; }
    [[nodiscard]] static constexpr std::size_t capacity_slots() noexcept { return CapacitySlots; }
    [[nodiscard]] static constexpr std::size_t payload_size() noexcept { return PayloadSize; }

private:
    std::byte* storage_ = nullptr;
    std::uint64_t consumed_head_ = 0;
    std::uint64_t contiguous_tail_ = 0;
    SlotSackBitmap<CapacitySlots> sack_{};
    bool reading_ = false;
};

}  // namespace salias::detail::udp
