/**
 * @file src/common/wait/adaptive_io_waiter.hpp
 * @brief 编译期策略派发的后台 I/O 泵循环等待器（同时服务于 Both::BridgeRunner 与 Udp::UdpTxPump）。
 * @details
 *  - 线程启动入口按 IoWaitPolicy 一次性静态派发至三个无 switch 分支的编译期特化紧循环：
 *    1. BusySpin：纯用户态 PAUSE 忙轮询，单跳响应最低；
 *    2. AdaptiveSpin：在 spin_budget_us 微秒预算内保持 100% 纯用户态 PAUSE 自旋（每 32 次空转采样一次单调时钟，
 *       零 sched_yield 上下文切换抖动），超时仍无工作后调用调用方提供的内核态等待闭包（poll/futex/sleep）；
 *    3. Sleep：极短 16 次 PAUSE 后直接进入内核态等待闭包，最大化空闲期省核。
 */
#pragma once

#include <cstdint>
#include <utility>

#include "common/platform/monotonic_clock.hpp"
#include "common/wait/cpu_relax.hpp"
#include "salias/config.hpp"

namespace salias::wait {

enum class IoStepOutcome : std::uint8_t {
    DidWork = 0,
    Idle = 1,
    Stop = 2,
};

template <IoWaitPolicy Policy, class StopToken, class StepFn, class IdleBlockFn>
void run_io_loop(StopToken st, std::uint32_t spin_budget_us, StepFn&& step_fn,
                 IdleBlockFn&& idle_block_fn) noexcept {
    if constexpr (Policy == IoWaitPolicy::BusySpin) {
        while (!st.stop_requested()) {
            const IoStepOutcome out = step_fn();
            if (out == IoStepOutcome::Stop) return;
            if (out == IoStepOutcome::Idle) cpu_relax();
        }
    } else if constexpr (Policy == IoWaitPolicy::AdaptiveSpin) {
        const std::uint64_t budget_ns = static_cast<std::uint64_t>(spin_budget_us) * 1000ull;
        std::uint32_t idle_iters = 0;
        std::uint64_t idle_start_ns = 0;
        bool budget_exhausted = (budget_ns == 0);

        while (!st.stop_requested()) {
            const IoStepOutcome out = step_fn();
            if (out == IoStepOutcome::Stop) return;
            if (out == IoStepOutcome::DidWork) {
                idle_iters = 0;
                idle_start_ns = 0;
                budget_exhausted = (budget_ns == 0);
                continue;
            }

            if (!budget_exhausted) {
                cpu_relax();
                if ((++idle_iters & 31u) == 0u) {
                    const std::uint64_t now_ns = platform::monotonic_now_ns().value_or(0ull);
                    if (idle_start_ns == 0) {
                        idle_start_ns = now_ns;
                    } else if (now_ns >= idle_start_ns && (now_ns - idle_start_ns) >= budget_ns) {
                        budget_exhausted = true;
                    }
                }
                continue;
            }

            idle_block_fn();
        }
    } else {
        // IoWaitPolicy::Sleep / IoWaitPolicy::Futex
        std::uint32_t idle_iters = 0;
        while (!st.stop_requested()) {
            const IoStepOutcome out = step_fn();
            if (out == IoStepOutcome::Stop) return;
            if (out == IoStepOutcome::DidWork) {
                idle_iters = 0;
                continue;
            }
            if (idle_iters < 16u) {
                cpu_relax();
                ++idle_iters;
            } else {
                idle_block_fn();
            }
        }
    }
}

template <class StopToken, class StepFn, class IdleBlockFn>
void dispatch_io_loop(IoWaitPolicy policy, StopToken st, std::uint32_t spin_budget_us,
                      StepFn&& step_fn, IdleBlockFn&& idle_block_fn) noexcept {
    switch (policy) {
        case IoWaitPolicy::BusySpin:
            run_io_loop<IoWaitPolicy::BusySpin>(st, spin_budget_us, std::forward<StepFn>(step_fn),
                                                std::forward<IdleBlockFn>(idle_block_fn));
            return;
        case IoWaitPolicy::AdaptiveSpin:
            run_io_loop<IoWaitPolicy::AdaptiveSpin>(st, spin_budget_us, std::forward<StepFn>(step_fn),
                                                    std::forward<IdleBlockFn>(idle_block_fn));
            return;
        case IoWaitPolicy::Sleep:
            run_io_loop<IoWaitPolicy::Sleep>(st, spin_budget_us, std::forward<StepFn>(step_fn),
                                             std::forward<IdleBlockFn>(idle_block_fn));
            return;
    }
    run_io_loop<IoWaitPolicy::AdaptiveSpin>(st, spin_budget_us, std::forward<StepFn>(step_fn),
                                            std::forward<IdleBlockFn>(idle_block_fn));
}

}  // namespace salias::wait
