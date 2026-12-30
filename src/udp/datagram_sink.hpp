/**
 * @file src/udp/datagram_sink.hpp
 * @brief SPSC/MPSC 单播、SPMC/MPMC 硬件组播与共享 iovec 多单播（MultiUnicast）数据面发送器。
 * @details 严格遵循设计文档 §5.2：
 *          - UnicastSink / MulticastSink：O(1) 单次 send_batch 发往唯一目标地址（单播对端或组播组）；
 *          - MultiUnicastSink：针对禁用组播的云 VPC 环境，每个逻辑包仅生成 1 份 OutgoingIov，
 *            N 个订阅者的 mmsghdr 直接共享同一份 msg_iov（24B SludHeader + Ring 物理内存切片），
 *            合并进单次 sendmmsg 系统调用下发内核；
 *          - 当单个订阅者发起 NAK 时，支持 send_targeted_batch 单次 sendmmsg 单点精准补包，零健康节点带宽浪费！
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

template <class Desc>
inline void fill_packet_iov(Desc& out, const PreparedPacket& pkt) noexcept {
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

inline void fill_outgoing_iov(OutgoingDatagram& out, const PreparedPacket& pkt) noexcept {
    fill_packet_iov(out, pkt);
}

class DatagramSink {
public:
    static constexpr std::size_t kDefaultBatchPackets = 64;
    static constexpr std::size_t kMaxBatchPackets = 256;
    static constexpr std::size_t kMaxFanoutPeers = 64;

    DatagramSink() { reserve_batch(kDefaultBatchPackets); }

    void reserve_batch(std::size_t max_logical_packets) {
        const std::size_t cap = std::clamp<std::size_t>(max_logical_packets, 1u, kMaxBatchPackets);
        if (batch_.size() < cap) batch_.resize(cap);
        if (iov_batch_.size() < cap) iov_batch_.resize(cap);
    }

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
        peers_.reserve(kMaxFanoutPeers);
        peers_.assign(initial_peers.begin(), initial_peers.end());
    }

    /// 动态注册或刷新远端对端（用于 SPSC 被动端学习发送源或 MultiUnicast 动态订阅者握手接入）
    void add_or_update_peer(const Ipv4Endpoint& ep) noexcept {
        if (!ep.valid_port()) return;
        if (fanout_ == UdpFanout::Unicast) {
            if (!primary_target_.valid_port() || primary_target_.ip_net() == 0) {
                primary_target_ = ep;
            }
            return;
        }
        if (fanout_ == UdpFanout::MultiUnicast) {
            for (const auto& existing : peers_) {
                if (existing == ep) return;
            }
            if (peers_.size() < kMaxFanoutPeers) {
                try {
                    peers_.push_back(ep);
                } catch (...) {
                }
            }
        }
    }

    void remove_peer(const Ipv4Endpoint& ep) noexcept {
        if (fanout_ == UdpFanout::MultiUnicast) {
            std::erase(peers_, ep);
        } else if (fanout_ == UdpFanout::Unicast && !socket_connected_ && primary_target_ == ep) {
            primary_target_ = Ipv4Endpoint{};
        }
    }

    /// 发送一批数据包（单播/组播为 1:1 mmsg 批次；MultiUnicast 为零冗余 iovec 共享的单次 sendmmsg 扇出批次）。
    /// 返回成功完整发出的逻辑 PreparedPacket 数量。
    Result<std::size_t> send_packets(UdpSocket& sock,
                                     std::span<const PreparedPacket> packets) noexcept {
        if (packets.empty()) return std::size_t{0};

        if (fanout_ != UdpFanout::MultiUnicast) {
            if (!socket_connected_ && !primary_target_.valid_port()) return std::size_t{0};
            const std::size_t count = std::min(packets.size(), batch_.size());
            for (std::size_t i = 0; i < count; ++i) {
                batch_[i].peer = socket_connected_ ? nullptr : &primary_target_;
                fill_packet_iov(batch_[i], packets[i]);
            }
            return sock.send_batch(std::span<OutgoingDatagram>(batch_.data(), count));
        }

        if (peers_.empty()) return std::size_t{0};
        if (peers_.size() > kMaxFanoutPeers) return unexpected(Error::BadConfig);

        const std::size_t count = std::min(packets.size(), iov_batch_.size());
        for (std::size_t i = 0; i < count; ++i) {
            fill_packet_iov(iov_batch_[i], packets[i]);
        }
        return sock.send_fanout_batch(std::span<const OutgoingIov>(iov_batch_.data(), count), peers_);
    }

    /// 精准单对端单包发送（用于 READY/SM/RESET/单包 HELLO 回复）
    Result<bool> send_targeted(UdpSocket& sock, const Ipv4Endpoint& target,
                               const PreparedPacket& pkt) noexcept {
        OutgoingDatagram out{};
        out.peer = socket_connected_ ? nullptr : &target;
        fill_packet_iov(out, pkt);
        return sock.send_one(out);
    }

    /// 精准单对端批量重传（将 MultiUnicast 下向单一丢包节点的 N 个补包合并为 1 次 sendmmsg）
    Result<std::size_t> send_targeted_batch(UdpSocket& sock, const Ipv4Endpoint& target,
                                            std::span<const PreparedPacket> packets) noexcept {
        if (packets.empty()) return std::size_t{0};
        const std::size_t count = std::min(packets.size(), batch_.size());
        for (std::size_t i = 0; i < count; ++i) {
            batch_[i].peer = socket_connected_ ? nullptr : &target;
            fill_packet_iov(batch_[i], packets[i]);
        }
        return sock.send_batch(std::span<OutgoingDatagram>(batch_.data(), count));
    }

    [[nodiscard]] UdpFanout fanout() const noexcept { return fanout_; }
    [[nodiscard]] bool has_targets() const noexcept {
        if (fanout_ == UdpFanout::MultiUnicast) return !peers_.empty();
        return socket_connected_ || primary_target_.valid_port();
    }
    [[nodiscard]] const Ipv4Endpoint& primary_target() const noexcept { return primary_target_; }
    [[nodiscard]] std::span<const Ipv4Endpoint> peers() const noexcept { return peers_; }

private:
    std::vector<OutgoingDatagram> batch_{};
    std::vector<OutgoingIov> iov_batch_{};
    UdpFanout fanout_ = UdpFanout::Unicast;
    Ipv4Endpoint primary_target_{};
    std::vector<Ipv4Endpoint> peers_{};
    bool socket_connected_ = false;
};

}  // namespace salias::udp
