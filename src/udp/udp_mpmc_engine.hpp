/**
 * @file src/udp/udp_mpmc_engine.hpp
 * @brief MPMC 分布式正交组合引擎辅助（多写者独立扇出 TX + RSS 端口分片对端解析）。
 * @details 严格遵循设计文档 §5.4：
 *          - 分布式 MPMC 由 P 个独立 UdpSpmcTxCore（每写者独立 socket 与 Multicast/MultiUnicast 扇出）
 *            与 C 个独立 UdpStreamRxCore（每读者 O(1) 扁平 P-lane + 可选 RSS 多端口队列）正交组合而成；
 *          - 同机多写者场景可结合 Transport::Both 在主机侧经 SHM 汇聚为单条干线（OrderedMpmc 保持全局全序）。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "salias/config.hpp"
#include "salias/error.hpp"
#include "udp/udp_mpsc_engine.hpp"
#include "udp/udp_socket.hpp"

namespace salias::udp {

/// 解析并按 producer_id % num_rx_queues 对 MultiUnicast 对端列表执行 RSS 端口分片平移。
inline Result<std::vector<Ipv4Endpoint>> resolve_sharded_unicast_peers(
    const UdpConfig& cfg, std::size_t producer_id) {
    const std::uint16_t shard_off = compute_shard_port_offset(cfg, producer_id);
    std::vector<Ipv4Endpoint> out;
    out.reserve(cfg.unicast_peers.size());
    for (const auto& ep : cfg.unicast_peers) {
        auto parsed = parse_ipv4_endpoint(ep, /*allow_zero_port=*/false);
        if (!parsed) return salias::unexpected(parsed.error());
        auto shifted = shift_ipv4_port(*parsed, shard_off);
        if (!shifted) return salias::unexpected(shifted.error());
        out.push_back(*shifted);
    }
    return out;
}

}  // namespace salias::udp
