/**
 * @file src/core/wait/spin_pause.hpp
 * @brief 无通知的忙轮询策略，每次空读后让 CPU 暂停一次。
 */
#pragma once

#include <cstdint>

#include "common/wait/cpu_relax.hpp"

namespace salias::wait {

struct SpinPause {
    constexpr bool needs_wake() const noexcept { return false; }

    // 发布端不会修改等待字。立即返回外层接收循环，重新观察实际发布位置或帧头。
    void wait(std::uint32_t*, std::uint32_t) noexcept { cpu_relax(); }

    void wake(std::uint32_t*) noexcept {}
    void reset() noexcept {}
};

}  // namespace salias::wait
