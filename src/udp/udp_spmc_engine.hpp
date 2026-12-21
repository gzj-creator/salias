/**
 * @file src/udp/udp_spmc_engine.hpp
 * @brief SPMC / MPMC 多订阅者双模扇出发送引擎（L2/L3 硬件组播 + 共享 iovec MultiUnicast + 慢远端熔断驱逐）。
 * @details 严格遵循设计文档 §5.2：
 *          1. RemoteConsumerTable：64 字节对齐 SoA 紧凑数组（kMaxRemoteConsumers = 64），
 *             非活跃槽置 UINT64_MAX 使 min_consumed_pos() / min_window_capacity() 编译为无分支可 SIMD 向量化归约；
 *          2. Multicast 模式：O(1) 单次 sendmmsg 发往组播组（支持 8972B Jumbo Frame），组播 NAK 重传与定向 token RESET 驱逐；
 *          3. MultiUnicast 模式：共享物理内存 iovec 单次 sendmmsg 扇出，单点丢包时仅对 requester 单播精准补包（零健康节点浪费）；
 *          4. slow_consumer_timeout 慢远端熔断：仅在 sent > consumed_[i] 且停滞超阈值时驱逐慢节点（不误杀空闲健康节点），
 *             自动发送 RESET(Error::SessionLost, target_token)、移出 MultiUnicast 目标集并立即推进 acked_head 解除背压。
 */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <thread>
#include <vector>

#include "salias/config.hpp"
#include "salias/detail/udp/udp_publisher.hpp"
#include "salias/detail/udp/udp_var_ring.hpp"
#include "salias/error.hpp"
#include "udp/datagram_sink.hpp"
#include "udp/sack_tracker.hpp"
#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"
#include "udp/udp_spsc_engine.hpp"

namespace salias::udp {

class RemoteConsumerTable {
 public:
  static constexpr std::size_t kMaxRemoteConsumers = 64;
  static constexpr std::uint64_t kInactiveCursor = std::numeric_limits<std::uint64_t>::max();

  enum class State : std::uint8_t {
    Free = 0,
    Active = 1,
  };

  enum class UpsertStatus : std::uint8_t {
    Ok = 0,
    Added = 1,
    AlreadyEvicted = 2,
    Full = 3,
  };

  struct EvictedPeer {
    Ipv4Endpoint endpoint{};
    std::uint32_t token = 0;
  };

  explicit RemoteConsumerTable(std::uint16_t max_consumers = kMaxRemoteConsumers) noexcept
      : max_consumers_(static_cast<std::uint16_t>(
            std::clamp<std::size_t>(max_consumers, 1u, kMaxRemoteConsumers))) {
    consumed_.fill(kInactiveCursor);
    window_cap_.fill(kInactiveCursor);
    stall_since_ns_.fill(0);
    tokens_.fill(0);
    state_.fill(State::Free);
    handshake_ready_.fill(false);
  }

  /// 静态 MultiUnicast 对端预注册：防止在某订阅者尚未回复 READY 前，其他快订阅者推进 min_consumed 覆写尚未发出的首段数据
  void pre_register_peer(const Ipv4Endpoint& ep) noexcept {
    if (!ep.valid_port() || active_count_ >= max_consumers_) return;
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      if (state_[i] == State::Active && endpoints_[i] == ep) return;
    }
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      if (state_[i] == State::Free) {
        state_[i] = State::Active;
        endpoints_[i] = ep;
        tokens_[i] = 0;
        consumed_[i] = 0;
        window_cap_[i] = kInactiveCursor;
        stall_since_ns_[i] = 0;
        handshake_ready_[i] = false;
        ++active_count_;
        ++pre_registered_count_;
        return;
      }
    }
  }

  bool required_endpoint(const Ipv4Endpoint& ep) const noexcept {
    for (std::size_t i = 0; i < pre_registered_count_; ++i) {
      if (endpoints_[i] == ep) return true;
    }
    return false;
  }

  std::uint64_t admitted_window(std::uint32_t token, const Ipv4Endpoint& ep) const noexcept {
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      if (handshake_ready_[i] && tokens_[i] == token && endpoints_[i] == ep) {
        return window_cap_[i];
      }
    }
    return 0;
  }

  bool identity_conflict(std::uint32_t token, const Ipv4Endpoint& ep) const noexcept {
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      if (!handshake_ready_[i]) continue;
      if (tokens_[i] == token) return endpoints_[i] != ep;
      if (i < pre_registered_count_ && endpoints_[i] == ep) return true;
    }
    return false;
  }

  UpsertStatus upsert(std::uint32_t token, const Ipv4Endpoint& ep, std::uint64_t consumed_pos,
                      std::uint64_t window_cap, std::uint64_t sent_pos,
                      std::uint64_t now_ns) noexcept {
    if (is_evicted(token, ep)) return UpsertStatus::AlreadyEvicted;
    // 1. 优先按 token 精确匹配（兼容同机 SO_REUSEPORT 多组播订阅者共享源端口或 NAT 漂移）
    std::size_t match = kMaxRemoteConsumers;
    if (token != 0) {
      for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
        if (state_[i] != State::Free && tokens_[i] == token) {
          match = i;
          break;
        }
      }
    }
    // 2. 其次按 endpoint 匹配预注册的静态 MultiUnicast 对端（尚未绑定 token）或无 token 报文
    if (match == kMaxRemoteConsumers && ep.valid_port()) {
      for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
        if (state_[i] != State::Free && endpoints_[i] == ep &&
            (tokens_[i] == 0 || token == 0)) {
          match = i;
          break;
        }
      }
    }

    if (match != kMaxRemoteConsumers) {
      if (tokens_[match] == 0 && token != 0) {
        tokens_[match] = token;
      }
      if (ep.valid_port()) {
        endpoints_[match] = ep;
      }
      if (!handshake_ready_[match]) {
        handshake_ready_[match] = true;
        ++ready_count_;
      }
      if (consumed_pos > consumed_[match]) {
        consumed_[match] = consumed_pos;
        stall_since_ns_[match] = (sent_pos > consumed_[match]) ? now_ns : 0u;
      } else if (consumed_[match] >= sent_pos) {
        stall_since_ns_[match] = 0u;
      }
      if (window_cap > 0) {
        window_cap_[match] = window_cap;
      }
      return UpsertStatus::Ok;
    }

    if (active_count_ >= max_consumers_) {
      return UpsertStatus::Full;
    }
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      if (state_[i] == State::Free) {
        state_[i] = State::Active;
        tokens_[i] = token;
        endpoints_[i] = ep;
        consumed_[i] = consumed_pos;
        window_cap_[i] = (window_cap > 0) ? window_cap : kInactiveCursor;
        stall_since_ns_[i] = (sent_pos > consumed_pos) ? now_ns : 0u;
        handshake_ready_[i] = true;
        ++active_count_;
        ++ready_count_;
        return UpsertStatus::Added;
      }
    }
    return UpsertStatus::Full;
  }

  [[nodiscard]] bool is_evicted(std::uint32_t token, const Ipv4Endpoint& ep) const noexcept {
    for (std::size_t i = 0; i < std::min(next_eviction_, kMaxRemoteConsumers); ++i) {
      const auto& old = evicted_[i];
      if (token != 0 && old.token == token) return true;
      if (!token && !old.token && ep.valid_port() && old.endpoint == ep) return true;
    }
    return false;
  }

  /// 无分支可 SIMD 向量化归约：所有非活跃槽均存 UINT64_MAX
  [[nodiscard]] std::uint64_t min_consumed_pos() const noexcept {
    std::uint64_t m = kInactiveCursor;
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      m = std::min(m, consumed_[i]);
    }
    return m;
  }

  [[nodiscard]] std::uint64_t min_window_capacity() const noexcept {
    std::uint64_t m = kInactiveCursor;
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      m = std::min(m, window_cap_[i]);
    }
    return m;
  }

  /// 检查并驱逐超过 slow_consumer_timeout 仍停滞在 sent_pos 之后的慢远端消费者
  std::size_t evict_slow_consumers(std::uint64_t now_ns, std::uint64_t sent_pos,
                                   std::uint64_t timeout_ns,
                                   std::span<EvictedPeer> out_evicted) noexcept {
    if (timeout_ns == 0 || active_count_ == 0) return 0;
    std::size_t count = 0;
    for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
      if (state_[i] != State::Active) continue;
      if (sent_pos > consumed_[i]) {
        if (stall_since_ns_[i] == 0) {
          stall_since_ns_[i] = now_ns;
        } else if (now_ns >= stall_since_ns_[i] && (now_ns - stall_since_ns_[i]) >= timeout_ns) {
          if (count < out_evicted.size()) {
            out_evicted[count] = EvictedPeer{endpoints_[i], tokens_[i]};
          }
          ++count;
          // 延迟报文的拒绝记录与活动槽分开，循环保留最近 64 次驱逐。
          evicted_[next_eviction_++ % kMaxRemoteConsumers] = {endpoints_[i], tokens_[i]};
          state_[i] = State::Free;
          consumed_[i] = kInactiveCursor;
          window_cap_[i] = kInactiveCursor;
          stall_since_ns_[i] = 0;
          if (handshake_ready_[i]) {
            handshake_ready_[i] = false;
            --ready_count_;
          }
          --active_count_;
        }
      } else {
        stall_since_ns_[i] = 0;
      }
    }
    return count;
  }

  [[nodiscard]] std::uint32_t active_count() const noexcept {
    return static_cast<std::uint32_t>(active_count_);
  }
  [[nodiscard]] bool full() const noexcept { return active_count_ >= max_consumers_; }
  [[nodiscard]] std::uint32_t ready_count() const noexcept {
    return static_cast<std::uint32_t>(ready_count_);
  }
  [[nodiscard]] std::uint32_t pre_registered_count() const noexcept {
    return static_cast<std::uint32_t>(pre_registered_count_);
  }

 private:
  alignas(64) std::array<std::uint64_t, kMaxRemoteConsumers> consumed_{};
  alignas(64) std::array<std::uint64_t, kMaxRemoteConsumers> window_cap_{};
  alignas(64) std::array<std::uint64_t, kMaxRemoteConsumers> stall_since_ns_{};
  std::array<std::uint32_t, kMaxRemoteConsumers> tokens_{};
  std::array<Ipv4Endpoint, kMaxRemoteConsumers> endpoints_{};
  std::array<State, kMaxRemoteConsumers> state_{};
  std::array<EvictedPeer, kMaxRemoteConsumers> evicted_{};
  std::size_t next_eviction_ = 0;
  std::array<bool, kMaxRemoteConsumers> handshake_ready_{};
  std::uint16_t max_consumers_ = kMaxRemoteConsumers;
  std::size_t active_count_ = 0;
  std::size_t ready_count_ = 0;
  std::size_t pre_registered_count_ = 0;
};

// ─────────────────────────────────────────────────────────────────────────────
// SPMC / MPMC 双模扇出发送核心（Multicast + MultiUnicast + 慢远端熔断）
// ─────────────────────────────────────────────────────────────────────────────
class UdpSpmcTxCore : public UdpTxDataPlane {
  static constexpr std::uint64_t kDiscoveryIntervalNs = 50'000'000;

 public:
  UdpSpmcTxCore(const UdpConfig& cfg, detail::SchemaDescriptor schema,
                std::uint32_t wire_family_mode, bool is_fixed, std::size_t unit_bytes,
                std::uint64_t ring_capacity_units, UdpSocket sock, Ipv4Endpoint group_or_peer_ep,
                std::span<const Ipv4Endpoint> unicast_peers, std::uint16_t producer_id,
                std::atomic<std::uint32_t>* active_consumer_counter,
                std::uint64_t required_units)
      : UdpTxDataPlane(cfg, schema, wire_family_mode, is_fixed, unit_bytes, ring_capacity_units,
                       std::move(sock), producer_id, active_consumer_counter, required_units),
        slow_timeout_ns_(cfg.slow_consumer_timeout.count() > 0
                             ? static_cast<std::uint64_t>(cfg.slow_consumer_timeout.count()) *
                                   1'000'000ull
                             : 0ull),
        consumers_(cfg.num_consumers) {
    if (cfg.fanout == UdpFanout::Multicast) {
      sink_.configure_multicast(group_or_peer_ep);
    } else if (cfg.fanout == UdpFanout::MultiUnicast || !unicast_peers.empty()) {
      sink_.configure_multi_unicast(unicast_peers);
      for (const auto& ep : unicast_peers) {
        consumers_.pre_register_peer(ep);
      }
      if (unicast_peers.empty() && group_or_peer_ep.valid_port()) {
        sink_.add_or_update_peer(group_or_peer_ep);
        consumers_.pre_register_peer(group_or_peer_ep);
      }
    } else {
      sink_.configure_single(group_or_peer_ep, sock_.is_connected());
      if (group_or_peer_ep.valid_port()) {
        consumers_.pre_register_peer(group_or_peer_ep);
      }
    }
    sync_active_counter();
  }

  void send_initial_hello() noexcept {
    if (sink_.has_targets()) {
      (void)send_hello_broadcast(now_monotonic_ns());
    }
  }

  Result<void> step(bool flush_data, bool automatic = false) noexcept {
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);
    auto result = drive(flush_data, automatic);
    // 批量发送可在完整前缀之后失败，先推进该前缀，再报告错误。重传也走同一个 socket。
    if (sock_.send_errno()) sticky_error_ = Error::PlatformFail;
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);
    return result;
  }

 private:
  Result<void> drive(bool flush_data, bool automatic) noexcept {
    const std::uint64_t now_ns = now_monotonic_ns();
    if (admission_.expired(now_ns, is_peer_ready())) {
      sticky_error_ = admission_.timeout_error;
      return salias::unexpected(sticky_error_);
    }
    if (control_due(now_ns, automatic && !slow_timeout_ns_, is_peer_ready())) {
      if (auto dr = drain_control_packets(now_ns); !dr) return salias::unexpected(dr.error());
    }
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);

    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);

    // 1. 慢远端熔断检查：任一活跃远端在 sent > consumed_[i] 下停滞超 slow_consumer_timeout 立即驱逐
    if (slow_timeout_ns_ > 0 && consumers_.active_count() > 0) {
      auto& evicted = evicted_peers_;
      const std::size_t n_evicted =
          consumers_.evict_slow_consumers(now_ns, sent, slow_timeout_ns_, evicted);
      if (n_evicted > 0) {
        const std::size_t report_n = std::min(n_evicted, evicted.size());
        for (std::size_t i = 0; i < report_n; ++i) {
          send_reset_to_peer(evicted[i]);
          if (sink_.fanout() == UdpFanout::MultiUnicast && evicted[i].endpoint.valid_port()) {
            sink_.remove_peer(evicted[i].endpoint);
          }
        }
        sync_active_counter();
        if (admission_.strict() && (consumers_.active_count() == 0 ||
                                    consumers_.pre_registered_count() != 0)) {
          sticky_error_ = Error::SessionLost;
          return salias::unexpected(sticky_error_);
        }
        recompute_window_and_acked(sent);
        read_cursors(acked, sent, committed);
      }
    }

    if (!sink_.has_targets()) return {};

    // 握手期间快速重试，组播就绪后低频发现新成员。HELLO 使用独立于数据 PTO 的定时器。
    if (waiting_for_members()) {
      if (last_hello_ns_ == 0 || (now_ns - last_hello_ns_ >= rtt_.handshake_retry_ns()) ||
          (flush_data && sent == 0 && committed > 0 && !hello_pipelined_)) {
        (void)send_hello_broadcast(now_ns);
        hello_pipelined_ = true;
      }
    } else if (discovering_members() && now_ns - last_hello_ns_ >= kDiscoveryIntervalNs) {
      (void)send_hello_broadcast(now_ns);
    }

    // 3. 冲刷 [sent, committed) 新提交区间（组播 O(1) 单发或 MultiUnicast 共享 iovec 扇出）
    if (admission_.strict() && !is_peer_ready()) return {};
    if (flush_data && committed > sent) {
      auto fl = flush_unsent_range(sent, committed, now_ns);
      if (!fl) return salias::unexpected(fl.error());
      read_cursors(acked, sent, committed);
    }

    // 4. Tail-Loss PTO 探测：存在在途未确认数据时周期发送 24B 零净荷尾位置信标
    if (sent > acked && last_tx_ns_ != 0 && (now_ns - last_tx_ns_ >= rtt_.pto_ns())) {
      (void)send_tail_probe(sent, now_ns);
    }
    return {};
  }

 public:
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    const std::uint64_t start = now_monotonic_ns();
    const std::uint64_t limit_ns =
        (timeout.count() > 0) ? static_cast<std::uint64_t>(timeout.count()) * 1'000'000ull : 0ull;
    send_initial_hello();
    for (;;) {
      if (auto s = step(false); !s) return s;
      if (is_peer_ready()) return {};
      if (now_monotonic_ns() - start >= limit_ns) {
        return salias::unexpected(Error::TimedOut);
      }
      std::this_thread::sleep_for(std::chrono::microseconds{50});
    }
  }

  [[nodiscard]] bool is_peer_ready() const noexcept {
    const auto required = std::min(consumers_.active_count(), consumers_.pre_registered_count());
    return consumers_.ready_count() >= std::max(1u, required);
  }
  [[nodiscard]] std::uint32_t active_consumer_count() const noexcept {
    return consumers_.active_count();
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);
    if (sticky_error_ != Error::Ok || committed > sent) return std::chrono::nanoseconds::zero();
    if (admission_.strict() && !is_peer_ready()) {
      return admission_.next_timeout(last_hello_ns_, rtt_.handshake_retry_ns());
    }
    std::uint64_t target = std::numeric_limits<std::uint64_t>::max();
    if (waiting_for_members()) {
      target = last_hello_ns_ + rtt_.handshake_retry_ns();
    } else if (discovering_members()) {
      target = last_hello_ns_ + kDiscoveryIntervalNs;
    }
    if (sent > acked) target = std::min(target, last_tx_ns_ + rtt_.pto_ns());
    if (target == std::numeric_limits<std::uint64_t>::max()) return std::chrono::milliseconds{10};
    const auto now = now_monotonic_ns();
    return std::chrono::nanoseconds(target > now ? target - now : 0);
  }

 private:
  bool waiting_for_members() const noexcept {
    return consumers_.ready_count() == 0 || consumers_.ready_count() < consumers_.active_count();
  }

  bool discovering_members() const noexcept {
    return sink_.fanout() == UdpFanout::Multicast && !consumers_.full();
  }

  void sync_active_counter() noexcept {
    if (active_consumer_counter_ != nullptr) {
      active_consumer_counter_->store(consumers_.active_count(), std::memory_order_relaxed);
    }
  }

  void recompute_window_and_acked(std::uint64_t sent_pos) noexcept {
    if (consumers_.active_count() == 0) {
      // 所有订阅者均已退出/驱逐：允许推进 acked 至 sent 避免阻塞
      advance_acked(sent_pos);
      if (!is_fixed_) var_ring_->set_remote_window_bytes(0);
      return;
    }
    const std::uint64_t min_win = consumers_.min_window_capacity();
    // 静态多单播仍有未应答的目标时，不能按先回复的大窗口放行变长帧。
    if ((is_fixed_ || !waiting_for_members()) &&
        min_win != RemoteConsumerTable::kInactiveCursor && min_win > 0) {
      set_remote_window(static_cast<std::size_t>(min_win));
    }
    const std::uint64_t min_cons = consumers_.min_consumed_pos();
    if (min_cons != RemoteConsumerTable::kInactiveCursor) {
      advance_acked(min_cons);
    }
  }

  Result<void> send_hello_broadcast(std::uint64_t now_ns) noexcept {
    std::uint64_t start_pos = 0;
    if (sink_.fanout() == UdpFanout::Multicast) {
      std::uint64_t acked = 0;
      std::uint64_t sent = 0;
      std::uint64_t committed = 0;
      read_cursors(acked, sent, committed);
      // 空闲时从发送尾加入。部分发送可能停在帧中间，此时从确认的整帧边界补收。
      start_pos = consumers_.ready_count() > 0 && sent == committed ? sent : acked;
    }
    CapacityHello hello{};
    auto pkt = build_hello_packet(hello, cfg_, schema_, wire_family_mode_, ring_capacity_units_,
                                  producer_id_, session_epoch_, admission_, now_ns, start_pos);
    last_hello_ns_ = now_ns;
    auto sent = sink_.send_packets(sock_, std::span<const PreparedPacket>(&pkt, 1));
    if (!sent) return salias::unexpected(sent.error());
    return {};
  }

  void send_hello_targeted(const Ipv4Endpoint& target, std::uint64_t now_ns) noexcept {
    if (sink_.fanout() != UdpFanout::MultiUnicast || !target.valid_port()) {
      (void)send_hello_broadcast(now_ns);
      return;
    }
    CapacityHello hello{};
    auto pkt = build_hello_packet(hello, cfg_, schema_, wire_family_mode_, ring_capacity_units_,
                                  producer_id_, session_epoch_, admission_, now_ns);
    (void)sink_.send_targeted(sock_, target, pkt);
  }

  void send_reset_to_peer(const RemoteConsumerTable::EvictedPeer& peer,
                          Error reason = Error::SessionLost) noexcept {
    ResetBody rb{};
    rb.error_code = static_cast<std::uint32_t>(reason);
    rb.target_subscriber_token = peer.token;

    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Reset);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : 0u;
    pkt.header.producer_id = producer_id_;
    pkt.header.payload_bytes = sizeof(ResetBody);
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = session_epoch_;
    pkt.header.stream_pos = 0;
    pkt.slice1 = std::span<const std::byte>(reinterpret_cast<const std::byte*>(&rb), sizeof(rb));
    finalize_packet_crc(pkt, cfg_.enable_crc32c);

    if (sink_.fanout() == UdpFanout::Multicast) {
      // 组播下携 target_subscriber_token 发至组播组，确保同机 SO_REUSEPORT 场景准确命中被驱逐节点
      (void)sink_.send_packets(sock_, std::span<const PreparedPacket>(&pkt, 1));
    } else if (peer.endpoint.valid_port()) {
      (void)sink_.send_targeted(sock_, peer.endpoint, pkt);
    }
  }

  void send_gap_targeted(const Ipv4Endpoint& target, std::uint64_t new_pos) noexcept {
    GapBody gb{};
    gb.new_stream_pos = new_pos;

    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Gap);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : 0u;
    pkt.header.producer_id = producer_id_;
    pkt.header.payload_bytes = sizeof(GapBody);
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = session_epoch_;
    pkt.header.stream_pos = new_pos;
    pkt.slice1 = std::span<const std::byte>(reinterpret_cast<const std::byte*>(&gb), sizeof(gb));
    finalize_packet_crc(pkt, cfg_.enable_crc32c);

    if (sink_.fanout() == UdpFanout::MultiUnicast && target.valid_port()) {
      (void)sink_.send_targeted(sock_, target, pkt);
    } else {
      (void)sink_.send_packets(sock_, std::span<const PreparedPacket>(&pkt, 1));
    }
  }

  void handle_retransmit_nak(const NakBody& nak, const Ipv4Endpoint& requester,
                             std::uint64_t now_ns) noexcept {
    const std::uint32_t token = nak.token_and_flags & ~kNakFlagNeedHello;
    if (consumers_.is_evicted(token, requester)) {
      send_reset_to_peer(RemoteConsumerTable::EvictedPeer{requester, token});
      return;
    }

    if ((nak.token_and_flags & kNakFlagNeedHello) != 0) {
      send_hello_targeted(requester, now_ns);
    }

    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);

    if (nak.missing_len == 0 || nak.missing_pos >= sent) return;
    if (nak.missing_pos < acked) {
      send_gap_targeted(requester, acked);
      return;
    }

    std::uint64_t start = nak.missing_pos;
    const std::uint64_t end = std::min<std::uint64_t>(nak.missing_pos + nak.missing_len, sent);
    if (start >= end) return;

    retransmit(start, end, requester, now_ns);
  }

  Result<void> drain_control_packets(std::uint64_t now_ns) noexcept {
    auto buf = rx_arena_.prepare(32);
    auto got = sock_.recv_batch(buf);
    if (!got) return salias::unexpected(got.error());
    if (*got == 0) return {};

    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);
    bool table_updated = false;

    for (std::size_t i = 0; i < *got; ++i) {
      const auto& d = buf[i];
      if (d.size < kSludHeaderBytes) continue;
      SludHeader hdr{};
      std::memcpy(&hdr, d.buffer, sizeof(hdr));
      if (hdr.magic != kSludMagic || unpack_version(hdr.ver_kind) != kSludVersion) continue;
      if (hdr.channel_id != cfg_.channel_id || hdr.producer_id != producer_id_) continue;
      if (admission_.strict() && hdr.session_epoch != session_epoch_) continue;
      if (!verify_incoming_crc(hdr, d.buffer, d.size, cfg_.enable_crc32c)) continue;

      const PacketKind kind = unpack_kind(hdr.ver_kind);
      const bool strict = admission_.strict();
      const bool open_group = consumers_.pre_registered_count() == 0;
      if (strict && !open_group && !consumers_.required_endpoint(d.sender)) continue;
      if (kind == PacketKind::Reset && hdr.payload_bytes >= sizeof(ResetBody)) {
        if (hdr.session_epoch == 0 || hdr.session_epoch == session_epoch_) {
          ResetBody rb{};
          std::memcpy(&rb, d.buffer + kSludHeaderBytes, sizeof(rb));
          if (open_group && (strict || consumers_.ready_count() != 0) &&
              !consumers_.admitted_window(rb.target_subscriber_token, d.sender)) {
            admission_.timeout_error = Error::BadConfig;
            continue;
          }
          sticky_error_ = static_cast<Error>(rb.error_code);
          if (sticky_error_ == Error::Ok) sticky_error_ = Error::SessionLost;
          return salias::unexpected(sticky_error_);
        }
        continue;
      }

      if (hdr.session_epoch != session_epoch_) continue;

      if (kind == PacketKind::Ready && hdr.payload_bytes >= sizeof(ReadyBody)) {
        ReadyBody rb{};
        std::memcpy(&rb, d.buffer + kSludHeaderBytes, sizeof(rb));
        if (strict || !is_fixed_) {
          if (strict && consumers_.identity_conflict(rb.subscriber_token, d.sender)) continue;
          const auto previous = consumers_.admitted_window(rb.subscriber_token, d.sender);
          auto error = admission_.check_ready(hdr, rb.window_capacity, is_fixed_);
          if (previous && previous != rb.window_capacity) error = Error::BadConfig;
          if (error != Error::Ok) {
            if (previous || !open_group) {
              sticky_error_ = error;
              return salias::unexpected(error);
            }
            admission_.timeout_error = error;
            if (rb.subscriber_token != 0) {
              send_reset_to_peer({d.sender, rb.subscriber_token}, error);
            }
            continue;
          }
        }
        const auto st = consumers_.upsert(rb.subscriber_token, d.sender, rb.consumed_pos,
                                          rb.window_capacity, sent, now_ns);
        if (st == RemoteConsumerTable::UpsertStatus::Full) continue;
        if (st == RemoteConsumerTable::UpsertStatus::AlreadyEvicted) {
          send_reset_to_peer(RemoteConsumerTable::EvictedPeer{d.sender, rb.subscriber_token});
          continue;
        }
        if (st == RemoteConsumerTable::UpsertStatus::Added &&
            sink_.fanout() == UdpFanout::MultiUnicast) {
          sink_.add_or_update_peer(d.sender);
        }
        table_updated = true;
        const std::uint32_t now_us = static_cast<std::uint32_t>((now_ns / 1000ull) & 0xFFFF'FFFFull);
        if (rb.echo_ts_us != 0 && now_us >= rb.echo_ts_us) {
          rtt_.observe_sample_ns(static_cast<std::uint64_t>(now_us - rb.echo_ts_us) * 1000ull);
        }
      } else if (kind == PacketKind::Sm && hdr.payload_bytes >= sizeof(SmBody)) {
        SmBody sm{};
        std::memcpy(&sm, d.buffer + kSludHeaderBytes, sizeof(sm));
        if (strict || !is_fixed_) {
          const auto previous = consumers_.admitted_window(sm.subscriber_token, d.sender);
          if (!previous) continue;
          if (previous != sm.window_capacity || bool(hdr.flags & kFlagFixedSlots) != is_fixed_) {
            sticky_error_ = Error::BadConfig;
            return salias::unexpected(sticky_error_);
          }
        }
        const auto st = consumers_.upsert(sm.subscriber_token, d.sender, sm.consumed_pos,
                                          sm.window_capacity, sent, now_ns);
        if (st == RemoteConsumerTable::UpsertStatus::Full) continue;
        if (st == RemoteConsumerTable::UpsertStatus::AlreadyEvicted) {
          send_reset_to_peer(RemoteConsumerTable::EvictedPeer{d.sender, sm.subscriber_token});
          continue;
        }
        if (st == RemoteConsumerTable::UpsertStatus::Added &&
            sink_.fanout() == UdpFanout::MultiUnicast) {
          sink_.add_or_update_peer(d.sender);
        }
        table_updated = true;
      } else if (kind == PacketKind::Nak && hdr.payload_bytes >= sizeof(NakBody)) {
        NakBody nak{};
        std::memcpy(&nak, d.buffer + kSludHeaderBytes, sizeof(nak));
        handle_retransmit_nak(nak, d.sender, now_ns);
      }
    }

    if (table_updated) {
      sync_active_counter();
      recompute_window_and_acked(sent);
    }
    return {};
  }

  std::uint64_t slow_timeout_ns_ = 0;
  RemoteConsumerTable consumers_{};
  std::array<RemoteConsumerTable::EvictedPeer, RemoteConsumerTable::kMaxRemoteConsumers>
      evicted_peers_{};
};

}  // namespace salias::udp
