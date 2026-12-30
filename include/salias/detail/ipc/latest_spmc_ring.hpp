#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include "salias/detail/common/expected.hpp"
#include <memory>
#include <span>
#include <utility>

#include "salias/detail/common/ring_error.hpp"
#include "salias/detail/common/ring_layout.hpp"

namespace salias::ring {
namespace latest_detail {
using fast_ring_detail::atomic_at;
using fast_ring_detail::kCacheLine;
using Bytes = std::span<std::byte>;
using ReadBytes = std::span<const std::byte>;
template <class T>
using Result = salias::detail::Expected<T, FastRingError>;

inline constexpr std::size_t kInlineScratchLimit = 4096;

static_assert(std::atomic_ref<std::uint64_t>::is_always_lock_free);
inline auto load(const std::byte* base, std::size_t offset,
                 std::memory_order order = std::memory_order_acquire) noexcept {
    // libc++ 的 atomic_ref<const T> 无法实例化 load。此处仅加载，映射可为 PROT_READ。
    return atomic_at(const_cast<std::byte*>(base), offset).load(order);
}

// 读写双方始终以相同的原子粒度访问共享字，包括末尾不足 8 字节的部分。
inline void store_bytes(std::byte* dest, ReadBytes source) noexcept {
    for (std::size_t i = 0; i < source.size(); i += 8) {
        std::uint64_t word = 0;
        std::memcpy(&word, source.data() + i, std::min<std::size_t>(8, source.size() - i));
        atomic_at(dest, i).store(word, std::memory_order_relaxed);
    }
}

inline void load_bytes(const std::byte* source, Bytes dest) noexcept {
    for (std::size_t i = 0; i < dest.size(); i += 8) {
        const auto word = load(source, i, std::memory_order_relaxed);
        std::memcpy(dest.data() + i, &word, std::min<std::size_t>(8, dest.size() - i));
    }
}

// 小消息内联未清零缓冲以保持 L1 局部性；大消息在可写端点构造期一次性分配堆缓冲，避免爆栈。
template <std::size_t Size, bool Inline = (Size <= kInlineScratchLimit)>
class FixedScratch {
public:
    explicit FixedScratch(bool) noexcept {}
    Bytes view() noexcept { return Bytes(data_, Size); }

private:
    alignas(8) std::byte data_[Size];
};

template <std::size_t Size>
class FixedScratch<Size, false> {
public:
    explicit FixedScratch(bool writable)
        : data_(writable ? std::make_unique_for_overwrite<std::byte[]>(Size) : nullptr) {}
    Bytes view() noexcept { return data_ ? Bytes(data_.get(), Size) : Bytes{}; }

private:
    std::unique_ptr<std::byte[]> data_;
};

struct alignas(kCacheLine) Identity {
    std::uint64_t magic;
    std::uint64_t version;
    std::uint64_t payload;
    std::uint64_t capacity;
    std::uint64_t ready;
    std::uint64_t producers;
};
static_assert(sizeof(Identity) == kCacheLine);
static_assert(offsetof(Identity, ready) == fast_ring_detail::kIdentityReadyOffset);

inline Result<void> validate(ReadBytes storage, std::size_t size, const Identity& expected,
                             bool create) noexcept {
    if (storage.size() < size) return salias::detail::unexpected(FastRingError::StorageTooSmall);
    if (reinterpret_cast<std::uintptr_t>(storage.data()) % kCacheLine) {
        return salias::detail::unexpected(FastRingError::UnalignedStorage);
    }
    const auto ready = load(storage.data(), offsetof(Identity, ready));
    if (create) {
        if (ready) return salias::detail::unexpected(FastRingError::AlreadyInitialized);
        return {};
    }
    if (ready != 1) return salias::detail::unexpected(FastRingError::IncompatibleLayout);
    const auto& id = *reinterpret_cast<const Identity*>(storage.data());
    if (id.magic != expected.magic) return salias::detail::unexpected(FastRingError::BadMagic);
    if (id.version != expected.version || id.payload != expected.payload ||
        id.capacity != expected.capacity || id.producers != expected.producers) {
        return salias::detail::unexpected(FastRingError::IncompatibleLayout);
    }
    return {};
}

inline void initialize(Bytes storage, const Identity& layout) noexcept {
    auto& id = *reinterpret_cast<Identity*>(storage.data());
    id.magic = layout.magic;
    id.version = layout.version;
    id.payload = layout.payload;
    id.capacity = layout.capacity;
    id.producers = layout.producers;
    std::atomic_ref(id.ready).store(1, std::memory_order_release);
}
}  // namespace latest_detail

// 一个 lane 仅由一个发布端写入。消费者只持有只读映射和各自的本地游标。
template <std::size_t PayloadSize, std::size_t CapacitySlotCount>
class LatestSpmcRing {
    static_assert(PayloadSize > 0 && PayloadSize <= UINT32_MAX);
    static_assert(CapacitySlotCount >= 2 && std::has_single_bit(CapacitySlotCount));
    static constexpr auto kTail = latest_detail::kCacheLine;
    static constexpr auto kData = 2 * kTail;
    static constexpr auto kStride = fast_ring_detail::align_up(8 + PayloadSize, 64);
    static_assert(CapacitySlotCount <= (SIZE_MAX - kData) / kStride);
    static constexpr std::size_t slot(std::uint64_t pos) noexcept {
        return kData + (pos & (CapacitySlotCount - 1)) * kStride;
    }

public:
    static constexpr latest_detail::Identity identity{0x53414C53504D4331ull, 1, PayloadSize,
        CapacitySlotCount,     0, 1};
    static constexpr std::size_t required_storage_size() noexcept {
        return kData + kStride * CapacitySlotCount;
    }
    static constexpr std::size_t producer_count() noexcept { return 1; }
    static constexpr std::size_t payload_size() noexcept { return PayloadSize; }
    static constexpr std::size_t capacity_slots() noexcept { return CapacitySlotCount; }

    static latest_detail::Result<LatestSpmcRing> create(latest_detail::Bytes storage) noexcept {
        auto ok = latest_detail::validate(storage, required_storage_size(), identity, true);
        if (!ok) return salias::detail::unexpected(ok.error());
        std::memset(storage.data() + kTail, 0, required_storage_size() - kTail);
        latest_detail::initialize(storage, identity);
        return LatestSpmcRing(storage.data(), storage.data());
    }

    static latest_detail::Result<LatestSpmcRing> attach(latest_detail::ReadBytes storage) noexcept {
        auto ok = latest_detail::validate(storage, required_storage_size(), identity, false);
        if (!ok) return salias::detail::unexpected(ok.error());
        return LatestSpmcRing(storage.data(), nullptr);
    }

    static latest_detail::Result<LatestSpmcRing> attach_writable(
        latest_detail::Bytes storage) noexcept {
        auto ring = attach(storage);
        if (ring) ring->write_ = storage.data();
        return ring;
    }

    class Producer {
    public:
        explicit Producer(std::byte* base) noexcept(PayloadSize <= latest_detail::kInlineScratchLimit)
            : base_(base),
              pos_(base ? latest_detail::load(base, kTail) : 0),
              scratch_(base != nullptr) {}
        Producer(std::byte* base, std::uint64_t pos) noexcept(
            PayloadSize <= latest_detail::kInlineScratchLimit)
            : base_(base), pos_(pos), scratch_(base != nullptr) {}

        latest_detail::Result<void> try_push(latest_detail::ReadBytes bytes) noexcept {
            if (!base_) return salias::detail::unexpected(FastRingError::InvalidArgument);
            if (claimed_) return salias::detail::unexpected(FastRingError::ClaimOutstanding);
            if (bytes.size() != PayloadSize) return salias::detail::unexpected(FastRingError::PayloadSizeMismatch);
            auto* address = base_ + slot(pos_);
            auto sequence = fast_ring_detail::atomic_at(address, 0);
            sequence.store(2 * pos_ + 1, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_release);
            latest_detail::store_bytes(address + 8, bytes);
            sequence.store(2 * pos_ + 2, std::memory_order_release);
            fast_ring_detail::atomic_at(base_, kTail).store(++pos_, std::memory_order_release);
            __builtin_prefetch(base_ + slot(pos_), 1, 3);
            return {};
        }

        // 写入器使用本地缓冲。直接给出共享槽的可写 span 会与读者的原子拷贝竞争。
        latest_detail::Result<latest_detail::Bytes> try_claim() noexcept {
            if (!base_) return salias::detail::unexpected(FastRingError::InvalidArgument);
            if (claimed_) return salias::detail::unexpected(FastRingError::ClaimOutstanding);
            claimed_ = true;
            return scratch_.view();
        }
        latest_detail::Result<void> commit() noexcept {
            if (!std::exchange(claimed_, false))
              return salias::detail::unexpected(FastRingError::NoOutstandingClaim);
            return try_push(scratch_.view());
        }
        void cancel() noexcept { claimed_ = false; }

    private:
        std::byte* base_;
        std::uint64_t pos_;
        bool claimed_ = false;
        latest_detail::FixedScratch<PayloadSize> scratch_;
    };

    class Consumer {
    public:
        explicit Consumer(const std::byte* base) noexcept
            : base_(base), next_(latest_detail::load(base, kTail)) {}

        latest_detail::Result<std::size_t> try_read_copy(latest_detail::Bytes dest) noexcept {
            if (dest.size() < PayloadSize) return salias::detail::unexpected(FastRingError::PayloadSizeMismatch);
            const auto* address = base_ + slot(next_);
            const auto version = latest_detail::load(address, 0);
            const auto expected = 2 * next_ + 2;
            if (version < expected) return salias::detail::unexpected(FastRingError::Empty);
            if (version != expected) return recover(version);
            latest_detail::load_bytes(address + 8, dest.first(PayloadSize));
            std::atomic_thread_fence(std::memory_order_acquire);
            const auto after = latest_detail::load(address, 0, std::memory_order_relaxed);
            if (after != version) return recover(after);
            ++next_;
            return PayloadSize;
        }

        std::uint64_t lagged_messages() const noexcept { return lagged_; }
        std::uint64_t skipped_messages() const noexcept { return skipped_; }
        std::uint64_t skip_to_latest() noexcept {
            const auto tail = latest_detail::load(base_, kTail);
            if (tail <= next_) return 0;
            const auto advance = tail - 1 - next_;
            const auto lost = tail - next_ > CapacitySlotCount ? tail - next_ - CapacitySlotCount : 0;
            lagged_ += lost;
            skipped_ += advance - lost;
            next_ += advance;
            return advance;
        }

    private:
        latest_detail::Result<std::size_t> recover(std::uint64_t version) noexcept {
            // seq 可能已可见而写端尚未更新 tail。奇数代表本轮仍在写，保留上一条完整消息。
            const auto tail = std::max(version / 2, latest_detail::load(base_, kTail));
            lagged_ += tail - 1 - next_;
            next_ = tail - 1;
            return salias::detail::unexpected(FastRingError::Lagged);
        }
        const std::byte* base_;
        std::uint64_t next_;
        std::uint64_t lagged_ = 0;
        std::uint64_t skipped_ = 0;
    };

    Producer producer() const noexcept(PayloadSize <= latest_detail::kInlineScratchLimit) {
        return Producer(write_);
    }
    latest_detail::Result<Producer> open_producer(bool takeover) const
        noexcept(PayloadSize <= latest_detail::kInlineScratchLimit) {
        if (!write_) return salias::detail::unexpected(FastRingError::InvalidArgument);
        if (!takeover) return Producer(write_);

        const auto t = latest_detail::load(write_, kTail);
        if (t > (UINT64_MAX - 2u) / 2u) {
            return salias::detail::unexpected(FastRingError::RecoveryRequired);
        }
        if (t > 0 && latest_detail::load(write_ + slot(t - 1), 0) != 2u * (t - 1) + 2u) {
            return salias::detail::unexpected(FastRingError::RecoveryRequired);
        }

        const auto seq = latest_detail::load(write_ + slot(t), 0);
        const auto even = 2u * t + 2u;
        const auto odd = 2u * t + 1u;
        if (seq == even) {
            const auto next = t + 1u;
            const auto next_seq = latest_detail::load(write_ + slot(next), 0);
            const auto expected_next =
                next < CapacitySlotCount ? std::uint64_t{0} : 2u * (next - CapacitySlotCount) + 2u;
            if (next_seq != expected_next) {
                return salias::detail::unexpected(FastRingError::RecoveryRequired);
            }
            fast_ring_detail::atomic_at(write_, kTail).store(next, std::memory_order_release);
            return Producer(write_, next);
        }
        if (seq == odd) {
            return Producer(write_, t);
        }
        const auto expected_old =
            t < CapacitySlotCount ? std::uint64_t{0} : 2u * (t - CapacitySlotCount) + 2u;
        if (seq != expected_old) {
            return salias::detail::unexpected(FastRingError::RecoveryRequired);
        }
        return Producer(write_, t);
    }
    Consumer consumer() const noexcept { return Consumer(read_); }

private:
    LatestSpmcRing(const std::byte* read, std::byte* write) : read_(read), write_(write) {}
    const std::byte* read_;
    std::byte* write_;
};
}  // namespace salias::ring
