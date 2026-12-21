/**
 * @file include/salias/detail/udp/sack_bitmap.hpp
 * @brief UDP 选择性重传（Selective Repeat）乱序接收位图与字节区间归并表。
 * @details 纯 C++20 内存数据结构（零 OS 系统头依赖、零堆分配）：
 *          1. SlotSackBitmap<CapacitySlots>：面向定长槽 UdpFixedRxRing，以 64 位机器字环形位图记录乱序槽位，
 *             使用硬件 std::countr_one 单指令推进最多 64 个连续已就绪槽，并在消费或推进时即时清零，回绕零 memset。
 *          2. ByteSackIntervals：面向变长流 UdpVarRxRing，以固定 64 项有序不相交字节区间表精确合并任意长度
 *             （Sub-MTU 合包或跨 MTU 分片）的乱序报文切片，稳态顺序到达 O(1) 零表扫描。
 */
#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>

namespace salias::detail::udp {

template <std::size_t CapacitySlots>
class SlotSackBitmap {
  static_assert(CapacitySlots > 0 && std::has_single_bit(CapacitySlots),
                "CapacitySlots must be a power of two");
  static constexpr std::size_t kSlotMask = CapacitySlots - 1;
  static constexpr std::size_t kWordCount = (CapacitySlots + 63) / 64;

 public:
  constexpr void reset(std::uint64_t base_seq = 0) noexcept {
    words_.fill(0);
    ooo_slots_ = 0;
    (void)base_seq;
  }

  /// 标记乱序区间 [start_seq, start_seq + count) 已落盘，并从 expected_seq 起推进连续边界。
  /// 返回推进后的新 contiguous_seq。
  constexpr std::uint64_t mark_and_advance(std::uint64_t expected_seq, std::uint64_t start_seq,
                                           std::size_t count) noexcept {
    if (count == 0) return expected_seq;
    if (start_seq == expected_seq && ooo_slots_ == 0) {
      return expected_seq + count;
    }

    const std::uint64_t end_seq = start_seq + count;
    for (std::uint64_t s = std::max(start_seq, expected_seq); s < end_seq; ++s) {
      const std::size_t idx = static_cast<std::size_t>(s) & kSlotMask;
      const std::size_t word_i = idx >> 6;
      const std::uint64_t bit = std::uint64_t{1} << (idx & 63u);
      if ((words_[word_i] & bit) == 0) {
        words_[word_i] |= bit;
        ++ooo_slots_;
      }
    }

    return advance_contiguous(expected_seq);
  }

  constexpr std::uint64_t advance_contiguous(std::uint64_t expected_seq) noexcept {
    while (ooo_slots_ > 0) {
      const std::size_t idx = static_cast<std::size_t>(expected_seq) & kSlotMask;
      const std::size_t word_i = idx >> 6;
      const unsigned bit_off = static_cast<unsigned>(idx & 63u);
      const std::uint64_t shifted = words_[word_i] >> bit_off;
      if ((shifted & 1u) == 0) break;

      const unsigned max_in_word =
          static_cast<unsigned>(std::min<std::size_t>(64u - bit_off, CapacitySlots - idx));
      unsigned run = static_cast<unsigned>(std::countr_one(shifted));
      if (run > max_in_word) run = max_in_word;

      const std::uint64_t clear_mask =
          (run == 64u) ? ~std::uint64_t{0} : (((std::uint64_t{1} << run) - 1u) << bit_off);
      words_[word_i] &= ~clear_mask;
      ooo_slots_ -= run;
      expected_seq += run;
    }
    return expected_seq;
  }

  /// 生成紧随 missing_seq 之后的 64 个槽位 SACK 接收掩码（bit k == 1 表示 missing_seq + 1 + k 已收到）。
  [[nodiscard]] constexpr std::uint64_t sack_mask_after(std::uint64_t missing_seq) const noexcept {
    if (ooo_slots_ == 0) return 0;
    std::uint64_t mask = 0;
    const std::size_t limit = std::min<std::size_t>(64u, CapacitySlots - 1u);
    for (std::size_t k = 0; k < limit; ++k) {
      const std::size_t idx = static_cast<std::size_t>(missing_seq + 1u + k) & kSlotMask;
      if ((words_[idx >> 6] & (std::uint64_t{1} << (idx & 63u))) != 0) {
        mask |= (std::uint64_t{1} << k);
      }
    }
    return mask;
  }

  /// 查找从 expected_seq 起的第一个缺口长度（若尚无后续乱序包到达则返回 0）。
  [[nodiscard]] constexpr std::uint32_t first_missing_count(
      std::uint64_t expected_seq) const noexcept {
    if (ooo_slots_ == 0) return 0;
    for (std::size_t d = 1; d < CapacitySlots;) {
      const auto idx = static_cast<std::size_t>(expected_seq + d) & kSlotMask;
      const auto offset = idx & 63u;
      const auto bits = words_[idx >> 6] >> offset;
      const auto width = std::min({64 - offset, CapacitySlots - idx, CapacitySlots - d});
      if (bits && static_cast<std::size_t>(std::countr_zero(bits)) < width) {
        return static_cast<std::uint32_t>(d + std::countr_zero(bits));
      }
      d += width;
    }
    return 0;
  }

  /// LocalPriority / GAP 强制跳读到 new_seq 时清理被跳过的乱序位。
  constexpr std::uint64_t skip_to(std::uint64_t old_seq, std::uint64_t new_seq) noexcept {
    if (new_seq <= old_seq) return old_seq;
    if (ooo_slots_ == 0 || (new_seq - old_seq) >= CapacitySlots) {
      words_.fill(0);
      ooo_slots_ = 0;
      return new_seq;
    }
    for (std::uint64_t s = old_seq; s < new_seq; ++s) {
      const std::size_t idx = static_cast<std::size_t>(s) & kSlotMask;
      const std::size_t word_i = idx >> 6;
      const std::uint64_t bit = std::uint64_t{1} << (idx & 63u);
      if ((words_[word_i] & bit) != 0) {
        words_[word_i] &= ~bit;
        --ooo_slots_;
      }
    }
    return advance_contiguous(new_seq);
  }

  [[nodiscard]] constexpr bool has_out_of_order() const noexcept { return ooo_slots_ != 0; }

 private:
  std::array<std::uint64_t, kWordCount> words_{};
  std::size_t ooo_slots_ = 0;
};

struct ByteRange {
  std::uint64_t begin = 0;
  std::uint64_t end = 0;
};

class ByteSackIntervals {
 public:
  static constexpr std::size_t kMaxRanges = 64;

  constexpr void reset() noexcept { count_ = 0; }

  /// 记录字节区间 [pos, pos + len) 已落入双映射环，并从 contiguous_pos 起合并连续前缀。
  constexpr std::uint64_t mark_and_advance(std::uint64_t contiguous_pos, std::uint64_t pos,
                                           std::size_t len) noexcept {
    if (len == 0) return contiguous_pos;
    const std::uint64_t end = pos + len;
    if (end <= contiguous_pos) return contiguous_pos;

    if (pos <= contiguous_pos) {
      contiguous_pos = end;
      drain_prefix(contiguous_pos);
      return contiguous_pos;
    }

    // 乱序区间 [pos, end)，pos > contiguous_pos：插入并就地归并重叠/相邻区间
    std::size_t insert_at = 0;
    while (insert_at < count_ && ranges_[insert_at].end < pos) {
      ++insert_at;
    }

    std::uint64_t merged_begin = pos;
    std::uint64_t merged_end = end;
    std::size_t merge_end = insert_at;
    while (merge_end < count_ && ranges_[merge_end].begin <= merged_end) {
      merged_begin = std::min(merged_begin, ranges_[merge_end].begin);
      merged_end = std::max(merged_end, ranges_[merge_end].end);
      ++merge_end;
    }

    if (merge_end > insert_at) {
      ranges_[insert_at] = ByteRange{merged_begin, merged_end};
      const std::size_t extra = merge_end - insert_at - 1;
      if (extra > 0) {
        for (std::size_t i = insert_at + 1; i + extra < count_; ++i) {
          ranges_[i] = ranges_[i + extra];
        }
        count_ -= extra;
      }
    } else if (count_ < kMaxRanges) {
      for (std::size_t i = count_; i > insert_at; --i) {
        ranges_[i] = ranges_[i - 1];
      }
      ranges_[insert_at] = ByteRange{merged_begin, merged_end};
      ++count_;
    } else {
      // 表满极端保护：保留前序更靠近缺口的乱序块，丢弃最远端尾区间记录（对应字节稍后重传）
      if (insert_at < kMaxRanges) {
        for (std::size_t i = kMaxRanges - 1; i > insert_at; --i) {
          ranges_[i] = ranges_[i - 1];
        }
        ranges_[insert_at] = ByteRange{merged_begin, merged_end};
      }
    }

    return contiguous_pos;
  }

  /// 返回首个缺失字节缺口 [contiguous_pos, first_ooo_begin) 的长度；无缺口返回 0。
  [[nodiscard]] constexpr std::uint32_t first_missing_bytes(
      std::uint64_t contiguous_pos) const noexcept {
    if (count_ == 0 || ranges_[0].begin <= contiguous_pos) return 0;
    const std::uint64_t gap = ranges_[0].begin - contiguous_pos;
    return static_cast<std::uint32_t>(std::min<std::uint64_t>(gap, 0xFFFF'FFFFull));
  }

  /// 以 unit_bytes（通常为发送端最大净荷块大小）为粒度生成 missing_pos+missing_len 之后的 64 位 SACK 位图。
  [[nodiscard]] constexpr std::uint64_t sack_mask_after(std::uint64_t gap_end,
                                                        std::size_t unit_bytes) const noexcept {
    if (count_ == 0 || unit_bytes == 0) return 0;
    std::uint64_t mask = 0;
    for (std::size_t k = 0; k < 64; ++k) {
      const std::uint64_t chunk_begin = gap_end + k * unit_bytes;
      const std::uint64_t chunk_end = chunk_begin + unit_bytes;
      for (std::size_t i = 0; i < count_; ++i) {
        if (ranges_[i].begin > chunk_begin) break;
        if (ranges_[i].end >= chunk_end) {
          mask |= (std::uint64_t{1} << k);
          break;
        }
      }
    }
    return mask;
  }

  constexpr std::uint64_t skip_to(std::uint64_t new_pos) noexcept {
    drain_prefix(new_pos);
    return new_pos;
  }

  [[nodiscard]] constexpr bool has_out_of_order() const noexcept { return count_ != 0; }

 private:
  constexpr void drain_prefix(std::uint64_t& contiguous_pos) noexcept {
    std::size_t consumed = 0;
    while (consumed < count_ && ranges_[consumed].begin <= contiguous_pos) {
      contiguous_pos = std::max(contiguous_pos, ranges_[consumed].end);
      ++consumed;
    }
    if (consumed > 0) {
      for (std::size_t i = 0; i + consumed < count_; ++i) {
        ranges_[i] = ranges_[i + consumed];
      }
      count_ -= consumed;
    }
  }

  std::array<ByteRange, kMaxRanges> ranges_{};
  std::size_t count_ = 0;
};

}  // namespace salias::detail::udp
