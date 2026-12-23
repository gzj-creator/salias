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
#include <limits>
#include <memory>
#include <optional>
#include <span>

#include "salias/detail/common/channel_error.hpp"
#include "salias/detail/common/channel_message.hpp"
#include "salias/detail/common/expected.hpp"
#include "salias/detail/udp/sack_bitmap.hpp"
#include "salias/error.hpp"

namespace salias::detail::udp {

inline constexpr std::size_t kVarHeaderBytes = 8;
inline constexpr std::size_t kVarFrameAlign = 8;
// 对端可能运行在 4 KiB 页的主机上。握手前只使用所有接收环都能保证的窗口。
inline constexpr std::size_t kMinVarRingBytes = 4096;
inline constexpr std::uint32_t kVarFlagBegin = 1u << 0;
inline constexpr std::uint32_t kVarFlagEnd = 1u << 1;
inline constexpr std::uint32_t kVarFlagPadding = 1u << 2;  // 旧 SLUD v2 发送端的环尾填充。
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
      std::uint32_t payload_len, std::optional<std::uint64_t> deadline_ns = std::nullopt) noexcept {
    if (base_ == nullptr || capacity_ == 0 || has_outstanding_claim()) {
      return unexpected(channel::PublishError::BadConfig);
    }
    const bool has_expiry = deadline_ns.has_value();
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
    claimed_frame_units_ = static_cast<std::uint32_t>(total / kVarFrameAlign);

    channel::Claim claim{};
    claim.payload = std::span<std::byte>(frame_ptr + meta_offset, payload_len);
    claim.start_pos = committed_tail_;
    claim.payload_len = payload_len;
    const std::uint32_t seq_low = static_cast<std::uint32_t>(next_sequence_ & 0x00FF'FFFFull);
    const std::uint32_t flags = kVarStandardFlags | (has_expiry ? kVarFlagHasExpiry : 0u);
    claim.meta = (flags & 0xFFu) | (seq_low << 8u);
    claim.sequence = next_sequence_;
    claim.producer_id = producer_id_;
    claim.expires_at_monotonic_ns = deadline_ns.value_or(0);
    return claim;
  }

  bool commit(const channel::Claim& claim) noexcept {
    if (!has_outstanding_claim() || claim.start_pos != committed_tail_ || base_ == nullptr) return false;

    std::byte* frame_ptr = base_ + (static_cast<std::size_t>(claim.start_pos) & mask_);
    const VarHeader hdr{
        .len = claim.payload_len,
        .meta = claim.meta,
    };
    std::memcpy(frame_ptr, &hdr, sizeof(hdr));

    const bool has_expiry = (claim.meta & kVarFlagHasExpiry) != 0;
    if (has_expiry) {
      std::memcpy(frame_ptr + kVarHeaderBytes, &claim.expires_at_monotonic_ns, sizeof(std::uint64_t));
      if (!first_expiry_) first_expiry_ = claim.start_pos;
      last_expiry_ = claim.start_pos;
    }

    // 清零对齐尾字节，确保线上报文确定性且开启 CRC32C 时无未初始化填充字节
    const std::size_t total = var_frame_bytes(claim.payload_len, has_expiry);
    const std::size_t meta_offset =
        kVarHeaderBytes + (has_expiry ? sizeof(std::uint64_t) : 0u);
    const std::size_t pad_bytes = total - meta_offset - claim.payload_len;
    if (pad_bytes > 0) {
      std::memset(frame_ptr + meta_offset + claim.payload_len, 0, pad_bytes);
    }

    claimed_frame_units_ = 0;
    committed_tail_ += total;
    ++next_sequence_;
    return true;
  }

  Expected<void, channel::PublishError> try_push(
      std::span<const std::byte> payload,
      std::optional<std::uint64_t> deadline_ns = std::nullopt) noexcept {
    if (payload.size() > 0xFFFF'FFFFull) {
      return unexpected(channel::PublishError::MessageTooLarge);
    }
    auto claim = try_claim(static_cast<std::uint32_t>(payload.size()), deadline_ns);
    if (!claim) return unexpected(claim.error());
    if (!payload.empty()) {
      std::memcpy(claim->payload.data(), payload.data(), payload.size());
    }
    (void)commit(*claim);
    return {};
  }

  // 未发出的 TTL 存本机截止时间。按包边界转换，已发出的字节在重传时保持一致。
  // 若内核只接受前缀，恢复后缀的绝对截止时间，以便下次发送继续扣除等待时间。
  bool has_unsent_expiry() const noexcept { return first_expiry_.has_value(); }

  void prepare_expiries(std::uint64_t end, std::uint64_t now) noexcept {
    if (!first_expiry_) return;
    visit_expiries(end, [&](std::uint64_t, std::uint64_t deadline) {
      return deadline > now ? deadline - now : 0;
    });
  }

  void finish_expiries(std::uint64_t sent, std::uint64_t end, std::uint64_t now) noexcept {
    if (!first_expiry_) return;
    if (sent > last_expiry_ + kVarHeaderBytes) {
      first_expiry_.reset();
      return;
    }
    const auto next = visit_expiries(end, [&](std::uint64_t field, std::uint64_t remaining) {
      return field < sent ? remaining : now + remaining;
    }, sent);
    first_expiry_ = next;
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
      if (acked_head_ == committed_tail_) first_expiry_.reset();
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
  [[nodiscard]] bool has_outstanding_claim() const noexcept { return claimed_frame_units_ != 0; }
  [[nodiscard]] std::size_t claimed_frame_bytes() const noexcept {
    return claimed_frame_units_ * kVarFrameAlign;
  }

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

  template <class Convert>
  std::optional<std::uint64_t> visit_expiries(std::uint64_t end, Convert convert,
                                               std::uint64_t sent = 0) noexcept {
    std::optional<std::uint64_t> next;
    auto pos = *first_expiry_;
    while (pos <= last_expiry_) {
      auto* frame = base_ + (static_cast<std::size_t>(pos) & mask_);
      VarHeader header{};
      std::memcpy(&header, frame, sizeof(header));
      const bool expires = (header.meta & kVarFlagHasExpiry) != 0;
      if (expires) {
        const auto field = pos + kVarHeaderBytes;
        if (!next && field >= sent) next = pos;
        if (field >= end) break;
        std::uint64_t value;
        std::memcpy(&value, frame + kVarHeaderBytes, sizeof(value));
        value = convert(field, value);
        std::memcpy(frame + kVarHeaderBytes, &value, sizeof(value));
      }
      pos += var_frame_bytes(header.len, expires);
    }
    return next;
  }

  std::optional<std::uint64_t> first_expiry_;
  std::uint64_t last_expiry_ = 0;
  std::uint16_t producer_id_ = 0;
  // 用对齐单元记录完整预留帧（含帧头和 TTL），即使 UINT32_MAX 字节的净荷也能表示。
  std::uint32_t claimed_frame_units_ = 0;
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
    last_borrowed_end_ = start_pos;
    scanned_tail_ = start_pos;
    contiguous_tail_ = start_pos;
    decoded_sequence_ = 0;
    corruption_error_ = Error::Ok;
    sack_.reset();
  }

  /// 将收到的字节切片 [stream_pos, data.size()) 落入双映射环，推进连续尾并在收包时刻转换相对 TTL。
  bool ingest_bytes(std::uint64_t stream_pos, std::span<const std::byte> data,
                    std::uint64_t arrival_now_ns) noexcept {
    if (base_ == nullptr || capacity_ == 0 || corruption_error_ != Error::Ok) return false;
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

    const std::uint64_t window_end =
        consumed_head_ <= std::numeric_limits<std::uint64_t>::max() - capacity_
            ? consumed_head_ + capacity_
            : std::numeric_limits<std::uint64_t>::max();
    if (stream_pos >= window_end) return false;
    if (len > window_end - stream_pos) {
      len = static_cast<std::size_t>(window_end - stream_pos);
    }

    std::memcpy(base_ + (static_cast<std::size_t>(stream_pos) & mask_), data.data() + src_off, len);
    const std::uint64_t prev_contig = contiguous_tail_;
    contiguous_tail_ = sack_.mark_and_advance(contiguous_tail_, stream_pos, len);
    if (contiguous_tail_ > prev_contig) {
      scan_newly_contiguous_frames(arrival_now_ns);
    }
    return corruption_error_ == Error::Ok;
  }

  bool skip_to_gap(std::uint64_t new_pos, std::uint64_t now_ns = 0) noexcept {
    if (corruption_error_ != Error::Ok) return false;
    if (new_pos > contiguous_tail_) {
      if (consumed_head_ < read_cursor_ && new_pos > consumed_head_) {
        return false;
      }
      contiguous_tail_ = sack_.skip_to(new_pos);
      scanned_tail_ = new_pos;
      if (read_cursor_ < new_pos) read_cursor_ = new_pos;
      if (last_borrowed_end_ < new_pos) last_borrowed_end_ = new_pos;
      if (consumed_head_ < new_pos) consumed_head_ = new_pos;
      // GAP 可能直接接上已缓存的乱序片段，此后未必还有新包触发扫描。
      scan_newly_contiguous_frames(now_ns);
    }
    return corruption_error_ == Error::Ok;
  }

  // 只借用同一长度且没有 TTL 的连续前缀。SHM 可能只接受其中一部分。
  [[nodiscard]] std::size_t peek_plain_batch(std::span<std::span<const std::byte>> out) const noexcept {
    auto pos = read_cursor_;
    std::size_t count = 0;
    while (count < out.size() && pos < scanned_tail_) {
      const auto* frame = base_ + (static_cast<std::size_t>(pos) & mask_);
      VarHeader header{};
      std::memcpy(&header, frame, sizeof(header));
      if ((header.meta & (kVarFlagHasExpiry | kVarFlagPadding)) || (count && header.len != out.front().size())) break;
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
      const bool padding = (hdr.meta & kVarFlagPadding) != 0;
      const bool has_expiry = !padding && (hdr.meta & kVarFlagHasExpiry) != 0;
      const std::size_t total = var_frame_bytes(hdr.len, has_expiry);
      if (total == 0 || read_cursor_ + total > scanned_tail_) break;

      const std::uint64_t frame_pos = read_cursor_;
      read_cursor_ += total;
      if (padding) {
        if (consumed_head_ == frame_pos) consumed_head_ = read_cursor_;
        continue;
      }
      const std::uint64_t seq = decoded_sequence_++;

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
      last_borrowed_end_ = read_cursor_;
      return msg;
    }
    return std::nullopt;
  }

  /// 释放单条消息或将已读边界一并确认为已消费（供 poll 块末尾批量确认）。
  void release_to_read_cursor() noexcept {
    consumed_head_ = read_cursor_;
    last_borrowed_end_ = read_cursor_;
  }

  void release_message(const Message& msg) noexcept {
    if (msg.next_position > consumed_head_ && msg.next_position <= read_cursor_) {
      consumed_head_ = (msg.next_position >= last_borrowed_end_) ? read_cursor_ : msg.next_position;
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
  [[nodiscard]] Error corruption_error() const noexcept { return corruption_error_; }
  [[nodiscard]] const ByteSackIntervals& sack() const noexcept { return sack_; }

 private:
  void scan_newly_contiguous_frames(std::uint64_t arrival_now_ns) noexcept {
    while (scanned_tail_ + kVarHeaderBytes <= contiguous_tail_) {
      std::byte* frame_ptr = base_ + (static_cast<std::size_t>(scanned_tail_) & mask_);
      VarHeader hdr{};
      std::memcpy(&hdr, frame_ptr, sizeof(hdr));
      const bool padding = (hdr.meta & kVarFlagPadding) != 0;
      const bool has_expiry = !padding && (hdr.meta & kVarFlagHasExpiry) != 0;
      const std::size_t total = var_frame_bytes(hdr.len, has_expiry);
      if (hdr.len > capacity_ || total == 0 || total > capacity_) {
        corruption_error_ = (hdr.len > capacity_ || total > capacity_) ? Error::MessageTooLarge
                                                                       : Error::BadConfig;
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
  std::uint64_t last_borrowed_end_ = 0;
  std::uint64_t scanned_tail_ = 0;
  std::uint64_t contiguous_tail_ = 0;
  std::uint64_t decoded_sequence_ = 0;
  std::uint64_t expired_messages_ = 0;
  std::uint16_t producer_id_ = 0;
  Error corruption_error_ = Error::Ok;
  ByteSackIntervals sack_{};
};

}  // namespace salias::detail::udp
