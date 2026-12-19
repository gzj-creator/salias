/**
 * @file src/both/udp_bridge_engine.hpp
 * @brief SHM <-> UDP 桥接引擎公共辅助（跨时钟域相对 TTL 换算与桥接配置校验）。
 */
#pragma once

#include <cstdint>
#include <optional>

#include "salias/config.hpp"
#include "salias/error.hpp"

namespace salias::both {

/// 将本机 SHM 的 CLOCK_MONOTONIC 绝对截止时间转换为跨机相对剩余寿命（纳秒）；已过期返回 std::nullopt。
[[nodiscard]] std::optional<std::uint64_t> translate_egress_ttl_ns(
    std::uint64_t abs_deadline_ns, std::uint64_t local_now_ns) noexcept;

/// 校验 BothConfig 的 SHM 与 UDP 组合合法性。
[[nodiscard]] Result<void> validate_both_config(const BothConfig& cfg) noexcept;

}  // namespace salias::both
