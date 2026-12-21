/**
 * @file include/salias/detail/udp/udp_var_ring.hpp
 * @brief 纯 UDP 专用双映射变长滑窗环（非原子三游标 + L2 8B 帧头兼容 + 跨机相对 TTL 转换）。
 * @details 底层由 src/udp 通过 common::ring::MagicRing 提供 2 * capacity 虚拟地址双映射连续内存（通过不透明
 *          shared_ptr<void> 持有生命周期，零 OS 头文件泄漏至公共头文件）：
 *          - UdpVarTxRing：帧格式与 SHM L2 8B FrameHeader 完全一致 [len(4B) | meta(4B) | 可选 8B 相对TTL | 8B对齐Payload]，
 *            跨环回绕预留与切片均为单段连续虚拟内存，try_claim/commit 100% 用户编译单元内联、零原子指令。
 *          - UdpVarRxRing：使用 ByteSackIntervals 将任意长度乱序切片原位落入双映射环，连续边界推进时自动把线上
 *            相对剩余寿命转换为本机单调时钟绝对截止时间，poll<Chunk, Max> 直接零拷贝借用环内 span。
 */
#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>

#include "salias/detail/common/channel_error.hpp"
#include "salias/detail/common/channel_message.hpp"
#include "salias/detail/common/expected.hpp"
#include "salias/detail/udp/sack_bitmap.hpp"

namespace salias::detail::udp {

inline constexpr std::size_t kVarHeaderBytes = 8;
inline constexpr std::size_t kVarFrameAlign = 8;
// 对端可能运行在 4 KiB 页的主机上。握手前只使用所有接收环都能保证的窗口。
inline constexpr std::size_t kMinVarRingBytes = 4096;
inline constexpr std::uint32_t kVarFlagBegin = 1u << 0;
inline constexpr std::uint32_t kVarFlagEnd = 1u << 1;
inline constexpr std::uint32_t kVarFlagCommitted = 1u << 3;
inline constexpr std::uint32_t kVarFlagHasExpiry = 1u << 4;
inline constexpr std::uint32_t kVarStandardFlags =
    kVarFlagBegin | kVarFlagEnd | kVarFlagCommitted;

inline constexpr std::size_t var_align_up(std::size_t n) noexcept {
  return (n + (kVarFrameAlign - 1u)) & ~(kVarFrameAlign - 1u);
}

inline constexpr std::size_t var_frame_bytes(std::size_t payload_len, bool has_expiry) noexcept {
  return kVarHeaderBytes + (has_expiry ? sizeof(std::uint64_t) : 0u) + var_align_up(payload_len);
}

struct VarHeader {
  std::uint32_t len = 0;
  std::uint32_t meta = 0;
};
static_assert(sizeof(VarHeader) == kVarHeaderBytes);

class UdpVarTxRing {
 public:
  UdpVarTxRing() noexcept = default;

  UdpVarTxRing(std::shared_ptr<void> backing, std::byte* double_mapped_base,
               std::size_t capacity_bytes, std::uint16_t producer_id = 0) noexcept
      : backing_(std::move(backing)),
        base_(double_mapped_base),
        capacity_(capacity_bytes),
        mask_(capacity_bytes - 1u),
        producer_id_(producer_id) {}

  [[nodiscard]] channel::ClaimResult try_claim(
      std::uint32_t payload_len, std::optional<std::uint64_t> relative_ttl_ns = std::nullopt,
      std::uint64_t claim_now_ns = 0) noexcept {
    if (base_ == nullptr || capacity_ == 0 || claimed_) {
      return unexpected(channel::PublishError::BackPressured);
    }
    const bool has_expiry = relative_ttl_ns.has_value();
    const std::size_t total = var_frame_bytes(payload_len, has_expiry);
    if (total > capacity_) {
      return unexpected(channel::PublishError::MessageTooLarge);
    }
    const std::size_t window = effective_window();
    if (remote_window_bytes_ != 0 && total > window) {
      return unexpected(channel::PublishError::MessageTooLarge);
    }
    if ((committed_tail_ - acked_head_) + total > window) {
      return unexpected(channel::PublishError::BackPressured);
    }

    const std::size_t meta_offset = kVarHeaderBytes + (has_expiry ? sizeof(std::uint64_t) : 0u);
    std::byte* frame_ptr = base_ + (static_cast<std::size_t>(committed_tail_) & mask_);
    claimed_ = true;
    pending_has_expiry_ = has_expiry;
    pending_ttl_ns_ = relative_ttl_ns.value_or(0);
    pending_claim_now_ns_ = claim_now_ns;

    channel::Claim claim{};
    claim.payload = std::span<std::byte>(frame_ptr + meta_offset, payload_len);
    claim.start_pos = committed_tail_;
    claim.payload_len = payload_len;
    const std::uint32_t seq_low = static_cast<std::uint32_t>(next_sequence_ & 0x00FF'FFFFull);
    const std::uint32_t flags = kVarStandardFlags | (has_expiry ? kVarFlagHasExpiry : 0u);
    claim.meta = (flags & 0xFFu) | (seq_low << 8u);
    claim.sequence = next_sequence_;
    claim.producer_id = producer_id_;
    claim.expires_at_monotonic_ns = relative_ttl_ns.value_or(0);
    return claim;
  }

  bool commit(const channel::Claim& claim, std::uint64_t commit_now_ns = 0) noexcept {
    if (!claimed_ || claim.start_pos != committed_tail_ || base_ == nullptr) return false;

    std::byte* frame_ptr = base_ + (static_cast<std::size_t>(claim.start_pos) & mask_);
    const VarHeader hdr{
        .len = claim.payload_len,
        .meta = claim.meta,
    };
    std::memcpy(frame_ptr, &hdr, sizeof(hdr));

    if (pending_has_expiry_) {
      std::uint64_t rem_ns = pending_ttl_ns_;
      if (commit_now_ns > pending_claim_now_ns_ && pending_claim_now_ns_ != 0) {
        const std::uint64_t elapsed = commit_now_ns - pending_claim_now_ns_;
        rem_ns = (rem_ns > elapsed) ? (rem_ns - elapsed) : 0u;
      }
      std::memcpy(frame_ptr + kVarHeaderBytes, &rem_ns, sizeof(rem_ns));
    }

    // 清零对齐尾字节，确保线上报文确定性且开启 CRC32C 时无未初始化填充字节
    const std::size_t total = var_frame_bytes(claim.payload_len, pending_has_expiry_);
    const std::size_t meta_offset =
        kVarHeaderBytes + (pending_has_expiry_ ? sizeof(std::uint64_t) : 0u);
    const std::size_t pad_bytes = total - meta_offset - claim.payload_len;
    if (pad_bytes > 0) {
      std::memset(frame_ptr + meta_offset + claim.payload_len, 0, pad_bytes);
    }

    claimed_ = false;
    pending_has_expiry_ = false;
    committed_tail_ += total;
    ++next_sequence_;
    return true;
  }

  Expected<void, channel::PublishError> try_push(
      std::span<const std::byte> payload,
      std::optional<std::uint64_t> relative_ttl_ns = std::nullopt) noexcept {
    if (payload.size() > 0xFFFF'FFFFull) {
      return unexpected(channel::PublishError::MessageTooLarge);
    }
    auto claim = try_claim(static_cast<std::uint32_t>(payload.size()), relative_ttl_ns, 0);
    if (!claim) return unexpected(claim.error());
    if (!payload.empty()) {
      std::memcpy(claim->payload.data(), payload.data(), payload.size());
    }
    (void)commit(*claim, 0);
    return {};
  }

  /// 双映射连续虚拟内存切片：任意跨回绕区间 [pos, pos + len) 均为单段连续 span！
  [[nodiscard]] std::span<const std::byte> slice(std::uint64_t pos, std::size_t len) const noexcept {
    if (base_ == nullptr || len > capacity_) return {};
    return std::span<const std::byte>(base_ + (static_cast<std::size_t>(pos) & mask_), len);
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

  void set_remote_window_bytes(std::size_t window_bytes) noexcept {
    remote_window_bytes_ = std::min(window_bytes, capacity_);
  }

  [[nodiscard]] std::uint64_t acked_head() const noexcept { return acked_head_; }
  [[nodiscard]] std::uint64_t sent_cursor() const noexcept { return sent_cursor_; }
  [[nodiscard]] std::uint64_t committed_tail() const noexcept { return committed_tail_; }
  [[nodiscard]] std::size_t unsent_bytes() const noexcept {
    return static_cast<std::size_t>(committed_tail_ - sent_cursor_);
  }
  [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
  [[nodiscard]] std::size_t effective_window() const noexcept {
    return remote_window_bytes_ ? remote_window_bytes_ : std::min(capacity_, kMinVarRingBytes);
  }
  [[nodiscard]] bool has_outstanding_claim() const noexcept { return claimed_; }

 private:
  std::shared_ptr<void> backing_{};
  std::byte* base_ = nullptr;
  std::size_t capacity_ = 0;
  std::size_t mask_ = 0;
  std::size_t remote_window_bytes_ = 0;

  std::uint64_t acked_head_ = 0;
  std::uint64_t sent_cursor_ = 0;
  std::uint64_t committed_tail_ = 0;
  std::uint64_t next_sequence_ = 0;

  std::uint64_t pending_ttl_ns_ = 0;
  std::uint64_t pending_claim_now_ns_ = 0;
  std::uint16_t producer_id_ = 0;
  bool claimed_ = false;
  bool pending_has_expiry_ = false;
};

class UdpVarRxRing {
 public:
  UdpVarRxRing() noexcept = default;

  UdpVarRxRing(std::shared_ptr<void> backing, std::byte* double_mapped_base,
               std::size_t capacity_bytes, std::uint16_t producer_id = 0) noexcept
      : backing_(std::move(backing)),
        base_(double_mapped_base),
        capacity_(capacity_bytes),
        mask_(capacity_bytes - 1u),
        producer_id_(producer_id) {}

  void reset_session(std::uint64_t start_pos = 0) noexcept {
    consumed_head_ = start_pos;
    read_cursor_ = start_pos;
    scanned_tail_ = start_pos;
    contiguous_tail_ = start_pos;
    decoded_sequence_ = 0;
    sack_.reset();
  }

  /// 将收到的字节切片 [stream_pos, data.size()) 落入双映射环，推进连续尾并在收包时刻转换相对 TTL。
  bool ingest_bytes(std::uint64_t stream_pos, std::span<const std::byte> data,
                    std::uint64_t arrival_now_ns) noexcept {
    if (base_ == nullptr || capacity_ == 0) return false;
    if (data.empty()) return true;

    std::size_t len = data.size();
    std::size_t src_off = 0;
    if (stream_pos < contiguous_tail_) {
      const std::uint64_t dup = contiguous_tail_ - stream_pos;
      if (dup >= len) return true;
      stream_pos += dup;
      len -= static_cast<std::size_t>(dup);
      src_off += static_cast<std::size_t>(dup);
    }

    const std::uint64_t window_end = consumed_head_ + capacity_;
    if (stream_pos >= window_end) return false;
    if (stream_pos + len > window_end) {
      len = static_cast<std::size_t>(window_end - stream_pos);
    }

    std::memcpy(base_ + (static_cast<std::size_t>(stream_pos) & mask_), data.data() + src_off, len);
    const std::uint64_t prev_contig = contiguous_tail_;
    contiguous_tail_ = sack_.mark_and_advance(contiguous_tail_, stream_pos, len);
    if (contiguous_tail_ > prev_contig) {
      scan_newly_contiguous_frames(arrival_now_ns);
    }
    return true;
  }

  void skip_to_gap(std::uint64_t new_pos, std::uint64_t now_ns = 0) noexcept {
    if (new_pos > contiguous_tail_) {
      contiguous_tail_ = sack_.skip_to(new_pos);
      scanned_tail_ = new_pos;
      if (read_cursor_ < new_pos) read_cursor_ = new_pos;
      if (consumed_head_ < new_pos) consumed_head_ = new_pos;
      // GAP 可能直接接上已缓存的乱序片段，此后未必还有新包触发扫描。
      scan_newly_contiguous_frames(now_ns);
    }
  }

  // 只借用同一长度且没有 TTL 的连续前缀。SHM 可能只接受其中一部分。
  [[nodiscard]] std::size_t peek_plain_batch(std::span<std::span<const std::byte>> out) const noexcept {
    auto pos = read_cursor_;
    std::size_t count = 0;
    while (count < out.size() && pos < scanned_tail_) {
      const auto* frame = base_ + (static_cast<std::size_t>(pos) & mask_);
      VarHeader header{};
      std::memcpy(&header, frame, sizeof(header));
      if ((header.meta & kVarFlagHasExpiry) || (count && header.len != out.front().size())) break;
      out[count++] = {frame + kVarHeaderBytes, header.len};
      pos += var_frame_bytes(header.len, false);
    }
    return count;
  }

  void consume_plain_batch(std::size_t payload_size, std::size_t count) noexcept {
    read_cursor_ += count * var_frame_bytes(payload_size, false);
    decoded_sequence_ += count;
    release_to_read_cursor();
  }

  /// 读取下一条完整且未过期的消息（零拷贝借用双映射环内 span）；无完整可读帧返回 std::nullopt。
  [[nodiscard]] std::optional<Message> try_read(std::uint64_t now_ns = 0) noexcept {
    while (read_cursor_ < scanned_tail_) {
      std::byte* frame_ptr = base_ + (static_cast<std::size_t>(read_cursor_) & mask_);
      VarHeader hdr{};
      std::memcpy(&hdr, frame_ptr, sizeof(hdr));
      const bool has_expiry = (hdr.meta & kVarFlagHasExpiry) != 0;
      const std::size_t total = var_frame_bytes(hdr.len, has_expiry);
      if (total == 0 || read_cursor_ + total > scanned_tail_) break;

      const std::uint64_t frame_pos = read_cursor_;
      const std::uint64_t seq = decoded_sequence_++;
      read_cursor_ += total;

      std::uint64_t deadline_ns = 0;
      if (has_expiry) {
        std::memcpy(&deadline_ns, frame_ptr + kVarHeaderBytes, sizeof(deadline_ns));
        if (deadline_ns == 0 || (now_ns != 0 && now_ns >= deadline_ns)) {
          ++expired_messages_;
          if (consumed_head_ == frame_pos) consumed_head_ = read_cursor_;
          continue;
        }
      }

      const std::size_t meta_offset = kVarHeaderBytes + (has_expiry ? sizeof(std::uint64_t) : 0u);
      Message msg{};
      msg.payload = std::span<const std::byte>(frame_ptr + meta_offset, hdr.len);
      msg.position = frame_pos;
      msg.next_position = read_cursor_;
      msg.meta = hdr.meta;
      msg.sequence = seq;
      msg.producer_id = producer_id_;
      msg.expires_at_monotonic_ns = deadline_ns;
      return msg;
    }
    return std::nullopt;
  }

  /// 释放单条消息或将已读边界一并确认为已消费（供 poll 块末尾批量确认）。
  void release_to_read_cursor() noexcept { consumed_head_ = read_cursor_; }

  void release_message(const Message& msg) noexcept {
    if (msg.next_position > consumed_head_ && msg.next_position <= read_cursor_) {
      consumed_head_ = msg.next_position;
    }
  }

  void set_producer_id(std::uint16_t id) noexcept { producer_id_ = id; }

  [[nodiscard]] std::uint64_t consumed_head() const noexcept { return consumed_head_; }
  [[nodiscard]] std::uint64_t read_cursor() const noexcept { return read_cursor_; }
  [[nodiscard]] std::uint64_t scanned_tail() const noexcept { return scanned_tail_; }
  [[nodiscard]] std::uint64_t contiguous_tail() const noexcept { return contiguous_tail_; }
  [[nodiscard]] std::uint64_t expired_messages() const noexcept { return expired_messages_; }
  [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
  [[nodiscard]] bool has_readable_frames() const noexcept { return read_cursor_ < scanned_tail_; }
  [[nodiscard]] const ByteSackIntervals& sack() const noexcept { return sack_; }

 private:
  void scan_newly_contiguous_frames(std::uint64_t arrival_now_ns) noexcept {
    while (scanned_tail_ + kVarHeaderBytes <= contiguous_tail_) {
      std::byte* frame_ptr = base_ + (static_cast<std::size_t>(scanned_tail_) & mask_);
      VarHeader hdr{};
      std::memcpy(&hdr, frame_ptr, sizeof(hdr));
      const bool has_expiry = (hdr.meta & kVarFlagHasExpiry) != 0;
      const std::size_t total = var_frame_bytes(hdr.len, has_expiry);
      if (total == 0 || total > capacity_) {
        // 防御非法帧头死循环：停止推进等待会话重置
        break;
      }
      if (scanned_tail_ + total > contiguous_tail_) {
        // 跨包大消息尚未收齐完整帧体，等待后续分片补齐
        break;
      }
      if (has_expiry) {
        std::uint64_t rem_ns = 0;
        std::memcpy(&rem_ns, frame_ptr + kVarHeaderBytes, sizeof(rem_ns));
        std::uint64_t abs_deadline = 0;
        if (rem_ns > 0 && arrival_now_ns > 0) {
          abs_deadline = (arrival_now_ns <= (~std::uint64_t{0} - rem_ns))
                             ? (arrival_now_ns + rem_ns)
                             : ~std::uint64_t{0};
        } else if (rem_ns > 0) {
          abs_deadline = rem_ns;
        }
        std::memcpy(frame_ptr + kVarHeaderBytes, &abs_deadline, sizeof(abs_deadline));
      }
      scanned_tail_ += total;
    }
  }

  std::shared_ptr<void> backing_{};
  std::byte* base_ = nullptr;
  std::size_t capacity_ = 0;
  std::size_t mask_ = 0;

  std::uint64_t consumed_head_ = 0;
  std::uint64_t read_cursor_ = 0;
  std::uint64_t scanned_tail_ = 0;
  std::uint64_t contiguous_tail_ = 0;
  std::uint64_t decoded_sequence_ = 0;
  std::uint64_t expired_messages_ = 0;
  std::uint16_t producer_id_ = 0;
  ByteSackIntervals sack_{};
};

}  // namespace salias::detail::udp
