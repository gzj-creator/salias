/**
 * @file src/udp/udp_mpsc_engine.hpp
 * @brief MPSC 多生产者独立发送套接字与多端口 RSS 分流（port_sharding）辅助引擎。
 * @details 严格遵循设计文档 §5.3：
 *          1. 每生产者独占独立 UDP Socket（Connected UDP 快路径消除路由查找与内核 sk_lock 争用）；
 *          2. 接收端 O(1) 扁平 Lane 数组按 hdr.producer_id 直接索引（零哈希表、零跨 lane 锁）；
 *          3. 可选 port_sharding（target_port = base_port + producer_id % num_rx_queues）配合网卡硬件 RSS 分流。
 */
#pragma once

#include <arpa/inet.h>
#include <cstdint>
#include <vector>

#include "salias/config.hpp"
#include "salias/error.hpp"
#include "udp/udp_socket.hpp"

namespace salias::udp {

/// 计算端口分流偏移：未开启或单队列时返回 0。
inline constexpr std::uint16_t compute_shard_port_offset(const UdpConfig& cfg,
                                                         std::size_t producer_id) noexcept {
    if (!cfg.port_sharding || cfg.num_rx_queues <= 1u) return 0u;
    return static_cast<std::uint16_t>(producer_id % cfg.num_rx_queues);
}

/// 将 EndpointAddress 端口平移指定偏移并检测 16 位端口溢出。
inline Result<EndpointAddress> shift_endpoint_port(const EndpointAddress& ep,
                                                   std::uint16_t offset) noexcept {
    if (ep.address.size() > 15u) return salias::unexpected(Error::BadConfig);
    EndpointAddress out{};
    out.address.assign(ep.address.data(), ep.address.size());
    out.port = ep.port;
    if (offset == 0u || ep.port == 0u) return out;
    const std::uint32_t shifted = static_cast<std::uint32_t>(ep.port) + offset;
    if (shifted > 65535u) return salias::unexpected(Error::BadConfig);
    out.port = static_cast<std::uint16_t>(shifted);
    return out;
}

/// 将已解析的 Ipv4Endpoint 端口平移指定偏移。
inline Result<Ipv4Endpoint> shift_ipv4_port(const Ipv4Endpoint& ep,
                                            std::uint16_t offset) noexcept {
    if (offset == 0u || !ep.valid_port()) return ep;
    const std::uint32_t shifted = static_cast<std::uint32_t>(ep.port_host()) + offset;
    if (shifted > 65535u) return salias::unexpected(Error::BadConfig);
    Ipv4Endpoint out = ep;
    out.addr.sin_port = htons(static_cast<std::uint16_t>(shifted));
    return out;
}

/// 校验 port_sharding 与 num_rx_queues 配置合法性（含端口上界检查）。
inline Result<void> validate_port_sharding_config(const UdpConfig& cfg) noexcept {
    if (!cfg.port_sharding) return {};
    if (cfg.num_rx_queues == 0u || cfg.num_rx_queues > 64u) {
        return salias::unexpected(Error::BadConfig);
    }
    const std::uint16_t max_off = static_cast<std::uint16_t>(cfg.num_rx_queues - 1u);
    if (cfg.local.port != 0u &&
        static_cast<std::uint32_t>(cfg.local.port) + max_off > 65535u) {
        return salias::unexpected(Error::BadConfig);
    }
    if (cfg.peer.port != 0u &&
        static_cast<std::uint32_t>(cfg.peer.port) + max_off > 65535u) {
        return salias::unexpected(Error::BadConfig);
    }
    for (const auto& up : cfg.unicast_peers) {
        if (static_cast<std::uint32_t>(up.port) + max_off > 65535u) {
            return salias::unexpected(Error::BadConfig);
        }
    }
    return {};
}

/// 为启用 port_sharding 的接收端打开第 1 .. num_rx_queues-1 号额外分片套接字（第 0 号为主 sock_）。
struct ShardedRxExtras {
    std::vector<UdpSocket> sockets;
    std::vector<Ipv4Endpoint> mcast_peers;
};

inline Result<ShardedRxExtras> open_sharded_rx_extras(const UdpConfig& cfg,
                                                      std::uint16_t base_local_port) {
    ShardedRxExtras out{};
    if (!cfg.port_sharding || cfg.num_rx_queues <= 1u) return out;

    if (cfg.fanout != UdpFanout::Multicast && base_local_port == 0u) {
        return salias::unexpected(Error::BadConfig);
    }

    out.sockets.reserve(cfg.num_rx_queues - 1u);
    out.mcast_peers.reserve(cfg.num_rx_queues - 1u);

    for (std::uint16_t q = 1u; q < cfg.num_rx_queues; ++q) {
        EndpointAddress q_local = cfg.local;
        if (base_local_port != 0u) {
            q_local.port = base_local_port;
        }
        auto shifted_local = shift_endpoint_port(q_local, q);
        if (!shifted_local) return salias::unexpected(shifted_local.error());

        if (cfg.fanout == UdpFanout::Multicast) {
            auto shifted_group = shift_endpoint_port(cfg.peer, q);
            if (!shifted_group) return salias::unexpected(shifted_group.error());
            auto group_ep = parse_ipv4_endpoint(*shifted_group, /*allow_zero_port=*/false);
            if (!group_ep) return salias::unexpected(group_ep.error());
            auto s = UdpSocket::open_multicast_rx_tuned(*shifted_local, *shifted_group,
                                                        cfg.multicast_interface,
                                                        make_socket_tune_options(cfg));
            if (!s) return salias::unexpected(s.error());
            out.sockets.push_back(std::move(*s));
            out.mcast_peers.push_back(*group_ep);
        } else {
            auto s = UdpSocket::open_unicast_tuned(*shifted_local, /*reuse_port=*/false,
                                                   make_socket_tune_options(cfg));
            if (!s) return salias::unexpected(s.error());
            out.sockets.push_back(std::move(*s));
            out.mcast_peers.push_back(Ipv4Endpoint{});
        }
    }
    return out;
}

}  // namespace salias::udp
