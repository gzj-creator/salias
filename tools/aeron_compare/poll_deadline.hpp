#pragma once

#include <chrono>
#include <cstdint>

namespace salias::tools {

// 两个 IPC 客户端使用同一超时检查频率。虚拟机上的时钟开销可能超过一次完整轮询。
// 每次仍检查对端的失败标志，只有 60 秒超时的检测最多推迟 4095 次轮询。
template <class Clock = std::chrono::steady_clock>
class PollDeadline {
public:
    explicit PollDeadline(std::chrono::seconds timeout) noexcept : end_(Clock::now() + timeout) {}

    [[nodiscard]] bool expired() noexcept {
        return (++polls_ & 4095u) == 0 && Clock::now() >= end_;
    }

private:
    typename Clock::time_point end_;
    std::uint32_t polls_ = 0;
};

}  // namespace salias::tools
