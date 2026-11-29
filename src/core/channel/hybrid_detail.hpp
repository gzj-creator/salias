/**
 * @file src/core/channel/hybrid_detail.hpp
 * @brief hybrid MPSC 共享引擎使用的消息序枚举 Order 与无状态工具函数集 hybrid_detail。
 * @details 由已删除的进程内引擎（hybrid_mpsc.hpp、hybrid_control.hpp）逐字迁出，
 *          函数体与枚举体未作修改。SharedHybridMpscChannel 经本头文件获得 Order 与 hybrid_detail。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "core/frame/codec.hpp"
#include "core/frame/header.hpp"
#include "core/frame/sequence.hpp"
#include "core/ring/magic_ring.hpp"

namespace salias::channel {

enum class Order : std::uint8_t {
  Fifo,     ///< 每环内 FIFO：各 producer 独立 local_sequence，环间无序。
  Ordered,  ///< 全局有序：所有 producer 共享 global_seq，consumer 按序消费。
};

namespace hybrid_detail {

/**
 * @brief 判定 ring 是否有足够剩余空间容纳 need 字节。
 * @param capacity 有效容量(可能被流控窗口收窄)。
 * @param tail 生产者尾位置(单调递增，非取模)。
 * @param head 消费者头位置(单调递增)。
 * @param need 本次申请字节数。
 * @return true 当已用空间不超过容量且 need 不超过剩余空间。
 * @note 位置为单调递增的全量值，用减法得到已用字节，避免取模回绕。
 */
inline bool has_capacity(std::size_t capacity, std::uint64_t tail, std::uint64_t head,
                         std::size_t need) noexcept {
  const std::uint64_t used = tail - head;
  return used <= capacity && need <= capacity - used;
}

/**
 * @brief 计算定长批量申请可容纳的帧数。
 * @param capacity 有效容量(可能被流控窗口收窄)。
 * @param tail 生产者尾位置(单调递增)。
 * @param head 消费者头位置(单调递增)。
 * @param frame_len 单帧长度(含帧头+payload+对齐)。
 * @param max_frames 调用方期望的最大帧数上限。
 * @return 可容纳帧数(0 表示无空间)；不超过 max_frames。
 * @note 批量边界对齐：所有帧等长，整除得可容纳帧数，便于消费端解码。
 */
inline std::uint32_t batch_fit(std::size_t capacity, std::uint64_t tail, std::uint64_t head,
                               std::size_t frame_len, std::uint32_t max_frames) noexcept {
  if (frame_len == 0 || max_frames == 0) {
    return 0;
  }
  const std::uint64_t used = tail - head;
  if (used > capacity) {
    return 0;
  }
  const std::uint64_t free_bytes = capacity - used;
  const std::uint64_t fit = free_bytes / frame_len;
  if (fit == 0) {
    return 0;
  }
  return fit < max_frames ? static_cast<std::uint32_t>(fit) : max_frames;
}

/**
 * @brief 静态校验：序列号低位(24 bit)窗口是否足以支撑给定生产者数。
 * @param num_producers 生产者(或序列域)数量。
 * @param capacity_per_producer 单环字节容量。
 * @return true 配置安全，不会因低位回绕混淆跨环序列号；false 应拒绝建表。
 * @details 帧头仅存序列号低 24 位。在缺少高位旁路存储时，若某环能容纳
 *          一个低位周期(kSequenceLowPeriod=2^24 帧的领先量)，消费者可能将本环
 *          超过一个低位周期(2^24 帧领先量)，消费者可能将本环某帧低位
 *          环的同低位混淆。单生产者恒安全；多生产者需保证其余环不可能
 *          领先预期序列达一个完整低位周期。该不变式建表时一次性校验。
 */
inline bool sequence_low_window_fits(std::uint32_t num_producers,
                                     std::size_t capacity_per_producer) noexcept {
  if (num_producers == 0 || capacity_per_producer == 0) {
    return false;
  }
  if (num_producers == 1) {
    return true;
  }

  const std::uint64_t frames_per_ring =
      static_cast<std::uint64_t>(capacity_per_producer / frame::kFrameAlign);
  if (frames_per_ring == 0) {
    return false;
  }

  // 帧头仅存低 24 位序列号；在补齐高位旁路存储前，禁止其它生产者环
  // 领先预期序列达一个完整低位周期，否则消费者无法凭低位区分来源。
  constexpr std::uint64_t kSequenceLowPeriod = std::uint64_t{1} << frame::kSequenceLowBits;
  return static_cast<std::uint64_t>(num_producers - 1) <
         ((kSequenceLowPeriod + frames_per_ring - 1) / frames_per_ring);
}

/**
 * @brief 为给定序列号构造标准单帧的元数据字(含低位序列号与标志位)。
 * @param sequence 全局序列号，其低 24 位被编码进 meta 高位。
 * @param committed 是否已置 COMMITTED 标志(消费者据此判断帧可见)。
 * @return 32 位元数据字：低字节 flags(BEGIN|END[|COMMITTED])，高位序列号低位。
 * @note sequence_high 在 hybrid 模式下不单独存储(见 sequence_low_window_fits)。
 */
inline std::uint32_t meta_for_sequence(std::uint64_t sequence, bool committed) noexcept {
  std::uint32_t meta = frame::FLAG_BEGIN | frame::FLAG_END;
  if (committed) {
    meta |= frame::FLAG_COMMITTED;
  }
  std::uint64_t sequence_high = 0;
  frame::encode_sequence(sequence, meta, sequence_high);
  return meta;
}

/**
 * @brief 将 payload_len 与 meta 打包为一个 64 位帧头字。
 * @details 布局：低 32 位 payload_len，高 32 位 meta；与 FrameHeader 小端一致。
 */
inline std::uint64_t pack_header(std::uint32_t payload_len, std::uint32_t meta) noexcept {
  return static_cast<std::uint64_t>(payload_len) | (static_cast<std::uint64_t>(meta) << 32u);
}

/**
 * @brief 普通写入 8 字节帧头，不带 release 语义。
 * @details 可见性由随后对 visible_producer_pos 的 release store 建立。消费者
 *          acquire 该水位后，此次写入以及此前的 payload 均已对其可见。
 */
inline void store_header_plain(ring::MagicRing& ring, std::uint64_t position,
                               std::uint32_t payload_len, std::uint32_t meta) noexcept {
  auto header_dst = ring.slice_mut(position, frame::kHeaderSize);
  if (header_dst.size() < frame::kHeaderSize) {
    return;
  }
  const std::uint64_t word = pack_header(payload_len, meta);
  std::memcpy(header_dst.data(), &word, sizeof(word));
}

inline void store_expiry_plain(ring::MagicRing& ring, std::uint64_t position,
                               std::uint64_t expires_at_monotonic_ns) noexcept {
  auto expiry_dst = ring.slice_mut(position + frame::kHeaderSize, sizeof(expires_at_monotonic_ns));
  if (expiry_dst.size() == sizeof(expires_at_monotonic_ns)) {
    std::memcpy(expiry_dst.data(), &expires_at_monotonic_ns, sizeof(expires_at_monotonic_ns));
  }
}

/**
 * @brief 普通读取 8 字节帧头。
 * @details 调用方必须已经 acquire 观察到覆盖该位置的 visible_producer_pos，
 *          否则与生产者的发布不构成 happens-before。
 */
inline std::uint64_t load_header_plain(const ring::MagicRing& ring,
                                       std::uint64_t position) noexcept {
  auto header_src = ring.slice(position, frame::kHeaderSize);
  std::uint64_t word = 0;
  if (header_src.size() < sizeof(word)) {
    return 0;
  }
  std::memcpy(&word, header_src.data(), sizeof(word));
  return word;
}

inline std::uint64_t load_expiry_plain(const ring::MagicRing& ring,
                                       std::uint64_t position) noexcept {
  auto expiry_src = ring.slice(position + frame::kHeaderSize, sizeof(std::uint64_t));
  std::uint64_t expiry = 0;
  if (expiry_src.size() == sizeof(expiry)) {
    std::memcpy(&expiry, expiry_src.data(), sizeof(expiry));
  }
  return expiry;
}

/// @brief 一段已提交但尚未并入连续水位的字节区间 [start, end)。
struct CommitSpan {
  std::uint64_t start = 0;
  std::uint64_t end = 0;
};

/**
 * @brief 记录一个乱序提交区间，保持按 start 升序且相邻区间合并。
 * @note 热路径(按 claim 顺序 commit)不会调用。容量不足时扩容；分配失败会
 *       因为调用方是 noexcept 而终止，与建表路径的分配失败策略一致。
 */
inline void note_pending_commit(std::vector<CommitSpan>& pending, std::uint64_t start,
                                std::uint64_t end) noexcept {
  if (end <= start) {
    return;
  }
  std::size_t index = 0;
  while (index < pending.size() && pending[index].start < start) {
    ++index;
  }
  if (index < pending.size() && pending[index].start == start) {
    if (end > pending[index].end) {
      pending[index].end = end;
    }
    return;
  }
  if (index > 0 && pending[index - 1].end == start) {
    pending[index - 1].end = end;
    if (index < pending.size() && pending[index].start == pending[index - 1].end) {
      pending[index - 1].end = pending[index].end;
      pending.erase(pending.begin() + static_cast<std::ptrdiff_t>(index));
    }
    return;
  }
  if (index < pending.size() && pending[index].start == end) {
    pending[index].start = start;
    return;
  }
  if (pending.size() == pending.capacity()) {
    pending.reserve(pending.capacity() == 0 ? 8 : pending.capacity() * 2);
  }
  pending.insert(pending.begin() + static_cast<std::ptrdiff_t>(index), CommitSpan{start, end});
}

/// @brief 把水位吞掉所有紧挨着 end 的已提交区间，返回新的连续末端。
inline std::uint64_t consume_pending_contiguous(std::vector<CommitSpan>& pending,
                                                std::uint64_t end) noexcept {
  while (!pending.empty() && pending.front().start == end) {
    end = pending.front().end;
    pending.erase(pending.begin());
  }
  return end;
}

/**
 * @brief 预取 position 处帧头到 L1(只读)，减少批量消费缓存未命中。
 * @note GCC/Clang 下用 __builtin_prefetch 提示 locality=3(尽量留在所有层)；
 *       其它平台为空实现以保持编译通过。
 */
inline void prefetch_header(const ring::MagicRing& ring, std::uint64_t position) noexcept {
#if defined(__GNUC__) || defined(__clang__)
  __builtin_prefetch(ring.slice(position, 1).data(), 0, 3);
#else
  static_cast<void>(ring);
  static_cast<void>(position);
#endif
}

}  // namespace hybrid_detail

}  // namespace salias::channel
