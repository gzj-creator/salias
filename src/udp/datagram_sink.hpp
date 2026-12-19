/**
 * @file src/udp/datagram_sink.hpp
 * @brief SPSC/MPSC 单播、SPMC/MPMC 硬件组播与共享 iovec 多单播（MultiUnicast）数据面发送器。
 * @details 严格遵循设计文档 §5.2：
 *          - UnicastSink / MulticastSink：O(1) 单次 send_batch 发往唯一目标地址（单播对端或组播组）；
 *          - MultiUnicastSink：针对禁用组播的云 VPC 环境，一次组帧后为所有活跃订阅者构造扁平 OutgoingDatagram 批次，
 *            其中所有项的 iovec 指向同一份 24B SludHeader 与同一块 Ring/SHM 物理内存切片，单次 sendmmsg 下发内核；
 *            且当单个订阅者发起 NAK 时，支持 send_targeted_one 单点精准单播补包，零健康节点带宽浪费！
 */
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"

namespace salias::udp {

struct PreparedPacket {
  SludHeader header{};
  std::span<const std::byte> slice1{};
  std::span<const std::byte> slice2{};
  std::uint32_t crc32c = 0;
  bool has_crc32c = false;
};

inline void fill_outgoing_iov(OutgoingDatagram& out, const PreparedPacket& pkt) noexcept {
  std::size_t k = 0;
  out.iov[k].iov_base = const_cast<SludHeader*>(&pkt.header);
  out.iov[k].iov_len = sizeof(SludHeader);
  ++k;
  if (!pkt.slice1.empty()) {
    out.iov[k].iov_base = const_cast<std::byte*>(pkt.slice1.data());
    out.iov[k].iov_len = pkt.slice1.size();
    ++k;
  }
  if (!pkt.slice2.empty()) {
    out.iov[k].iov_base = const_cast<std::byte*>(pkt.slice2.data());
    out.iov[k].iov_len = pkt.slice2.size();
    ++k;
  }
  if (pkt.has_crc32c) {
    out.iov[k].iov_base = const_cast<std::uint32_t*>(&pkt.crc32c);
    out.iov[k].iov_len = sizeof(pkt.crc32c);
    ++k;
  }
  out.iov_count = k;
}

class DatagramSink {
 public:
  static constexpr std::size_t kMaxBatchPackets = 64;

  void configure_single(Ipv4Endpoint target, bool socket_connected) noexcept {
    fanout_ = UdpFanout::Unicast;
    primary_target_ = target;
    socket_connected_ = socket_connected;
    peers_.clear();
  }

  void configure_multicast(Ipv4Endpoint multicast_group) noexcept {
    fanout_ = UdpFanout::Multicast;
    primary_target_ = multicast_group;
    socket_connected_ = false;
    peers_.clear();
  }

  void configure_multi_unicast(std::span<const Ipv4Endpoint> initial_peers) {
    fanout_ = UdpFanout::MultiUnicast;
    socket_connected_ = false;
    peers_.assign(initial_peers.begin(), initial_peers.end());
  }

  /// 动态注册或刷新远端对端（用于 SPSC 被动端学习发送源或 MultiUnicast 动态订阅者握手接入）
  void add_or_update_peer(const Ipv4Endpoint& ep) {
    if (!ep.valid_port()) return;
    if (fanout_ == UdpFanout::Unicast) {
      if (!primary_target_.valid_port()) primary_target_ = ep;
      return;
    }
    if (fanout_ == UdpFanout::MultiUnicast) {
      for (const auto& existing : peers_) {
        if (existing == ep) return;
      }
      peers_.push_back(ep);
    }
  }

  void remove_peer(const Ipv4Endpoint& ep) noexcept {
    if (fanout_ == UdpFanout::MultiUnicast) {
      std::erase(peers_, ep);
    }
  }

  /// 发送一批数据包（单播/组播为 1:1 mmsg 批次；MultiUnicast 为共享 iovec 的单次 mmsg 扇出批次）。
  /// 返回成功完整发出的逻辑 PreparedPacket 数量。
  Result<std::size_t> send_packets(UdpSocket& sock,
                                   std::span<const PreparedPacket> packets) noexcept {
    if (packets.empty()) return std::size_t{0};

    if (fanout_ != UdpFanout::MultiUnicast) {
      if (!socket_connected_ && !primary_target_.valid_port()) return std::size_t{0};
      const std::size_t count = std::min(packets.size(), kMaxBatchPackets);
      std::array<OutgoingDatagram, kMaxBatchPackets> batch{};
      for (std::size_t i = 0; i < count; ++i) {
        batch[i].peer = socket_connected_ ? nullptr : &primary_target_;
        fill_outgoing_iov(batch[i], packets[i]);
      }
      return sock.send_batch(std::span<OutgoingDatagram>(batch.data(), count));
    }

    // MultiUnicast：共享物理内存 iovec，单次 sendmmsg 向所有对端扇出
    if (peers_.empty()) return std::size_t{0};
    const std::size_t num_peers = peers_.size();
    std::array<OutgoingDatagram, kMaxBatchPackets> fanout_batch{};
    std::size_t logical_sent = 0;

    if (num_peers <= kMaxBatchPackets) {
      const std::size_t pkts_per_call = std::max<std::size_t>(1u, kMaxBatchPackets / num_peers);
      while (logical_sent < packets.size()) {
        const std::size_t group = std::min(pkts_per_call, packets.size() - logical_sent);
        std::size_t m = 0;
        for (std::size_t i = 0; i < group; ++i) {
          OutgoingDatagram proto{};
          fill_outgoing_iov(proto, packets[logical_sent + i]);
          for (std::size_t p = 0; p < num_peers; ++p) {
            fanout_batch[m] = proto;  // 共享同一 iovec 数组（零 payload 拷贝）
            fanout_batch[m].peer = &peers_[p];
            ++m;
          }
        }
        auto sent_dgrams = sock.send_batch(std::span<OutgoingDatagram>(fanout_batch.data(), m));
        if (!sent_dgrams) {
          if (logical_sent > 0) break;
          return salias::unexpected(sent_dgrams.error());
        }
        const std::size_t completed_pkts = *sent_dgrams / num_peers;
        // 若发生内核缓冲区半截截断，补齐当前逻辑包剩余对端以保持各对端序号一致
        const std::size_t rem = *sent_dgrams % num_peers;
        if (rem != 0) {
          for (std::size_t r = rem; r < num_peers; ++r) {
            (void)sock.send_one(fanout_batch[completed_pkts * num_peers + r]);
          }
          logical_sent += completed_pkts + 1;
          break;
        }
        logical_sent += completed_pkts;
        if (completed_pkts < group) break;
      }
      return logical_sent;
    }

    // 超大订阅群（num_peers > 64）分段共享 iovec 扇出
    for (const auto& pkt : packets) {
      OutgoingDatagram proto{};
      fill_outgoing_iov(proto, pkt);
      for (std::size_t base = 0; base < num_peers; base += kMaxBatchPackets) {
        const std::size_t chunk = std::min(kMaxBatchPackets, num_peers - base);
        for (std::size_t i = 0; i < chunk; ++i) {
          fanout_batch[i] = proto;
          fanout_batch[i].peer = &peers_[base + i];
        }
        auto r = sock.send_batch(std::span<OutgoingDatagram>(fanout_batch.data(), chunk));
        if (!r || *r == 0) return logical_sent;
      }
      ++logical_sent;
    }
    return logical_sent;
  }

  /// MultiUnicast / SPSC 精准单对端发送（用于 READY/SM/NAK 回复，以及 MultiUnicast 下仅向丢包节点单播重传！）
  Result<bool> send_targeted(UdpSocket& sock, const Ipv4Endpoint& target,
                             const PreparedPacket& pkt) noexcept {
    OutgoingDatagram out{};
    out.peer = socket_connected_ ? nullptr : &target;
    fill_outgoing_iov(out, pkt);
    return sock.send_one(out);
  }

  [[nodiscard]] UdpFanout fanout() const noexcept { return fanout_; }
  [[nodiscard]] bool has_targets() const noexcept {
    if (fanout_ == UdpFanout::MultiUnicast) return !peers_.empty();
    return socket_connected_ || primary_target_.valid_port();
  }
  [[nodiscard]] const Ipv4Endpoint& primary_target() const noexcept { return primary_target_; }
  [[nodiscard]] std::span<const Ipv4Endpoint> peers() const noexcept { return peers_; }

 private:
  UdpFanout fanout_ = UdpFanout::Unicast;
  Ipv4Endpoint primary_target_{};
  std::vector<Ipv4Endpoint> peers_{};
  bool socket_connected_ = false;
};

}  // namespace salias::udp
