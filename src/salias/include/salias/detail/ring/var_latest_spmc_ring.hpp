#pragma once

#include <optional>
#include <vector>

#include "salias/detail/ring/latest_spmc_ring.hpp"

namespace salias::ring {

// 控制字与 MagicRing 独立映射。每帧为长度字和 8 字节对齐的正文，允许跨镜像边界。
template <std::size_t Capacity>
class VarLatestSpmcRing {
  static_assert(std::has_single_bit(Capacity) && Capacity >= 64 && Capacity <= SIZE_MAX / 2);
  static constexpr auto kCount = latest_detail::kCacheLine;
  static constexpr auto kRetained = kCount + 8;
  static constexpr auto kHigh = Capacity - (Capacity + 9) / 10;
  static constexpr auto kLow = kHigh - Capacity / 10;
  static constexpr std::size_t frame_size(std::size_t size) noexcept {
    return fast_ring_detail::align_up(8 + size, 8);
  }

  // 按已提交消息数交替发布两份游标。即使写端停在提交前，仍可读取上一份完整快照。
  struct Cursor {
    std::uint64_t count = 0;
    std::uint64_t tail = 0;
    std::uint64_t last = 0;
    std::uint64_t floor = 0;
    std::uint64_t first = 0;
  };
  static constexpr auto record(std::uint64_t count) noexcept {
    return kCount + 16 + (count & 1) * 32;
  }
  static std::optional<Cursor> try_snapshot(const std::byte* control) noexcept {
    const auto count = latest_detail::load(control, kCount);
    const auto offset = record(count);
    Cursor result{count, latest_detail::load(control, offset, std::memory_order_relaxed),
                  latest_detail::load(control, offset + 8, std::memory_order_relaxed),
                  latest_detail::load(control, offset + 16, std::memory_order_relaxed),
                  latest_detail::load(control, offset + 24, std::memory_order_relaxed)};
    std::atomic_thread_fence(std::memory_order_acquire);
    if (count != latest_detail::load(control, kCount, std::memory_order_relaxed))
      return std::nullopt;
    return result;
  }
  static Cursor snapshot(const std::byte* control) noexcept {
    while (true) {
      if (auto cursor = try_snapshot(control)) return *cursor;
    }
  }

 public:
  static constexpr latest_detail::Identity identity{0x53414C5653504D31ull, 1, 0, Capacity, 0, 1};
  static constexpr std::size_t required_storage_size() noexcept { return kCount * 2; }
  static constexpr std::size_t producer_count() noexcept { return 1; }
  static constexpr std::size_t capacity_bytes() noexcept { return Capacity; }
  static constexpr auto max_payload_size() noexcept { return (kHigh & ~std::size_t{7}) - 8; }

  // data 是一条 MagicRing 的两段连续别名。
  static latest_detail::Result<VarLatestSpmcRing> create(latest_detail::Bytes control,
                                                         latest_detail::Bytes data) noexcept {
    auto ok = latest_detail::validate(control, required_storage_size(), identity, true);
    if (!ok) return std::unexpected(ok.error());
    if (!valid_data(data)) return std::unexpected(FastRingError::InvalidArgument);
    std::memset(control.data() + kCount, 0, kCount);
    latest_detail::initialize(control, identity);
    return VarLatestSpmcRing(control.data(), data.data(), control.data(), data.data());
  }
  static latest_detail::Result<VarLatestSpmcRing> attach(latest_detail::ReadBytes control,
                                                         latest_detail::ReadBytes data) noexcept {
    auto ok = latest_detail::validate(control, required_storage_size(), identity, false);
    if (!ok) return std::unexpected(ok.error());
    if (!valid_data(data)) return std::unexpected(FastRingError::InvalidArgument);
    return VarLatestSpmcRing(control.data(), data.data(), nullptr, nullptr);
  }
  static latest_detail::Result<VarLatestSpmcRing> attach_writable(
      latest_detail::Bytes control, latest_detail::Bytes data) noexcept {
    auto ring = attach(control, data);
    if (!ring) return std::unexpected(ring.error());
    return VarLatestSpmcRing(control.data(), data.data(), control.data(), data.data());
  }

  class Producer {
   public:
    Producer(std::byte* control, std::byte* data) noexcept
        : control_(control), data_(data), cursor_(control ? snapshot(control) : Cursor{}) {
      // 接替旧发布者时，后续的覆盖写也必须排在此前已公布的淘汰位置之后。
      std::atomic_thread_fence(std::memory_order_release);
    }

    latest_detail::Result<void> try_push(latest_detail::ReadBytes bytes) noexcept {
      if (!control_) return std::unexpected(FastRingError::InvalidArgument);
      if (claimed_) return std::unexpected(FastRingError::ClaimOutstanding);
      if (bytes.size() > max_payload_size()) return std::unexpected(FastRingError::MessageTooLarge);
      const auto tail = cursor_.tail + frame_size(bytes.size());
      if (tail - cursor_.floor > kHigh) {
        // 按完整帧退到低水位。同一批次只发布一次淘汰边界，先公布再复用空间。
        auto floor = cursor_.floor;
        auto first = cursor_.first;
        while (floor < cursor_.tail && tail - floor > kLow) {
          const auto size =
              latest_detail::load(data_, floor & (Capacity - 1), std::memory_order_relaxed);
          if (size > max_payload_size() || frame_size(size) > cursor_.tail - floor) {
            return std::unexpected(FastRingError::IncompatibleLayout);
          }
          floor += frame_size(size);
          ++first;
        }
        cursor_.floor = floor;
        cursor_.first = first;
        fast_ring_detail::atomic_at(control_, kRetained).store(floor, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_release);
      }
      auto* address = data_ + (cursor_.tail & (Capacity - 1));
      fast_ring_detail::atomic_at(address, 0).store(bytes.size(), std::memory_order_relaxed);
      latest_detail::store_bytes(address + 8, bytes);
      cursor_.last = cursor_.tail;
      cursor_.tail = tail;
      const auto offset = record(++cursor_.count);
      // 复用两轮前的快照前建立屏障，和 snapshot 的读后复核配对。
      std::atomic_thread_fence(std::memory_order_release);
      fast_ring_detail::atomic_at(control_, offset).store(tail, std::memory_order_relaxed);
      fast_ring_detail::atomic_at(control_, offset + 8)
          .store(cursor_.last, std::memory_order_relaxed);
      fast_ring_detail::atomic_at(control_, offset + 16)
          .store(cursor_.floor, std::memory_order_relaxed);
      fast_ring_detail::atomic_at(control_, offset + 24)
          .store(cursor_.first, std::memory_order_relaxed);
      fast_ring_detail::atomic_at(control_, kCount).store(cursor_.count, std::memory_order_release);
      return {};
    }

    latest_detail::Result<latest_detail::Bytes> try_claim(std::size_t size) {
      if (!control_) return std::unexpected(FastRingError::InvalidArgument);
      if (claimed_) return std::unexpected(FastRingError::ClaimOutstanding);
      if (size > max_payload_size()) return std::unexpected(FastRingError::MessageTooLarge);
      scratch_.resize(size);
      claimed_ = true;
      return latest_detail::Bytes(scratch_);
    }
    latest_detail::Result<void> commit() noexcept {
      if (!std::exchange(claimed_, false))
        return std::unexpected(FastRingError::NoOutstandingClaim);
      return try_push(scratch_);
    }
    void cancel() noexcept { claimed_ = false; }

   private:
    std::byte* control_;
    std::byte* data_;
    Cursor cursor_;
    bool claimed_ = false;
    std::vector<std::byte> scratch_;
  };

  class Consumer {
   public:
    Consumer(const std::byte* control, const std::byte* data) noexcept
        : control_(control), data_(data) {
      const auto cursor = snapshot(control);
      pos_ = cursor.tail;
      next_ = cursor.count;
    }

    latest_detail::Result<std::size_t> try_read_copy(latest_detail::Bytes dest) noexcept {
      const auto count = latest_detail::load(control_, kCount);
      if (next_ >= count) return std::unexpected(FastRingError::Empty);
      const auto available = latest_detail::load(control_, record(count)) - pos_;
      if (available >= Capacity || latest_detail::load(control_, kRetained) > pos_)
        return recover();
      const auto* address = data_ + (pos_ & (Capacity - 1));
      const auto size = latest_detail::load(address, 0, std::memory_order_relaxed);
      if (size <= max_payload_size() && size <= dest.size()) {
        latest_detail::load_bytes(address + 8, dest.first(size));
      }
      std::atomic_thread_fence(std::memory_order_acquire);
      const auto after = latest_detail::load(control_, kCount);
      if (latest_detail::load(control_, kRetained) > pos_ ||
          latest_detail::load(control_, record(after)) - pos_ >= Capacity)
        return recover();
      if (size > max_payload_size() || frame_size(size) > available) {
        return std::unexpected(FastRingError::IncompatibleLayout);
      }
      if (size > dest.size()) return std::unexpected(FastRingError::PayloadSizeMismatch);
      pos_ += frame_size(size);
      ++next_;
      return size;
    }
    std::uint64_t lagged_messages() const noexcept { return lagged_; }
    std::uint64_t skipped_messages() const noexcept { return skipped_; }
    std::uint64_t skip_to_latest() noexcept {
      const auto cursor = snapshot(control_);
      if (cursor.count <= next_) return 0;
      const auto advance = cursor.count - 1 - next_;
      const auto lost = cursor.first > next_ ? cursor.first - next_ : 0;
      lagged_ += lost;
      skipped_ += advance - lost;
      next_ = cursor.count - 1;
      pos_ = cursor.last;
      return advance;
    }

   private:
    latest_detail::Result<std::size_t> recover() noexcept {
      const auto cursor = try_snapshot(control_);
      // 写者可能正在发布新快照。让本次非阻塞读取有界，在下次轮询时再恢复。
      if (!cursor || cursor->first <= next_) return std::unexpected(FastRingError::Empty);
      lagged_ += cursor->first - next_;
      next_ = cursor->first;
      pos_ = cursor->floor;
      return std::unexpected(FastRingError::Lagged);
    }
    const std::byte* control_;
    const std::byte* data_;
    std::uint64_t pos_;
    std::uint64_t next_;
    std::uint64_t lagged_ = 0;
    std::uint64_t skipped_ = 0;
  };

  Producer producer() const noexcept { return Producer(write_control_, write_data_); }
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
