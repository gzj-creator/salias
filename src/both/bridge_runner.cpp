#include "both/bridge_runner.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <poll.h>
#include <thread>

#include "common/platform/cpu_affinity.hpp"
#include "common/wait/adaptive_io_waiter.hpp"
#include "salias/detail/both/udp_bridge.hpp"

namespace salias::both {

BridgeRunner::BridgeRunner(Engine engine, IoWaitPolicy wait_policy, int cpu_index,
                           std::uint32_t spin_budget_us, std::uint32_t idle_sleep_us, bool ingress)
    : engine_(std::move(engine)),
      wait_policy_(wait_policy),
      cpu_index_(cpu_index),
      spin_budget_us_(spin_budget_us),
      idle_sleep_us_(idle_sleep_us != 0 ? idle_sleep_us
                                        : (wait_policy == IoWaitPolicy::Sleep ? 200u : 50u)),
      ingress_(ingress),
      thread_([this](std::stop_token st) { run(st); }) {}

BridgeRunner::~BridgeRunner() noexcept { stop(); }

void BridgeRunner::stop() noexcept {
    if (thread_.joinable()) {
        thread_.request_stop();
        thread_.join();
    }
}

void BridgeRunner::run(std::stop_token st) noexcept {
    (void)platform::pin_current_thread_to_cpu(cpu_index_);

    const auto max_sleep_ns = std::chrono::nanoseconds(static_cast<std::int64_t>(idle_sleep_us_) * 1000LL);
    wait::dispatch_io_loop(
        wait_policy_, st, spin_budget_us_,
        [this]() noexcept -> wait::IoStepOutcome {
          const bool work = engine_->drive_once();
          if (!engine_->bridge_status() && !engine_->drain_local_on_error()) {
            return wait::IoStepOutcome::Stop;
        }
          return work ? wait::IoStepOutcome::DidWork : wait::IoStepOutcome::Idle;
    },
        [this, max_sleep_ns]() noexcept {
          const auto timeout = engine_->next_timeout();
          if (timeout <= std::chrono::nanoseconds::zero()) return;
          const int fd = engine_->native_handle();
          // 入站桥在自旋预算耗尽后使用 socket 可读事件等待：网卡来包瞬间由内核唤醒，且彻底空闲期极低功耗
          if (ingress_ && fd >= 0 && timeout >= std::chrono::milliseconds{1}) {
            pollfd pfd{fd, POLLIN, 0};
            const auto cap_ms = std::clamp<long>(
                static_cast<long>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                      std::min<std::chrono::nanoseconds>(
                                          timeout, std::max<std::chrono::nanoseconds>(
                                                       max_sleep_ns, std::chrono::milliseconds{1})))
                                      .count()),
                1L, 10L);
            (void)::poll(&pfd, 1, static_cast<int>(cap_ms));
            return;
        }
          std::this_thread::sleep_for(std::min(timeout, max_sleep_ns));
    });

    // 优雅退出前做最后一次尽力排空，确保析构前刚提交至 SHM 的尾帧发出
    if (engine_) {
        for (int i = 0; i < 4; ++i) {
            if (!engine_->drive_once()) break;
        }
    }
}

}  // namespace salias::both

namespace salias::detail::both {

void BridgeState::wait_input() const noexcept {
    pollfd fd{native_handle(), POLLIN, 0};
    const auto timeout = next_timeout();
    if (timeout <= std::chrono::nanoseconds::zero()) return;
    // poll 的最小正超时是 1 ms。短背压重试和 NAK 到期时间使用更细的等待粒度。
    if (timeout < std::chrono::milliseconds{1}) {
        std::this_thread::sleep_for(timeout);
        return;
    }
    // 多分片由聚合句柄唤醒，最长 1ms 后重查本地 SHM。
    (void)::poll(&fd, 1, 1);
}

struct BridgePump::Impl {
    Impl(std::shared_ptr<BridgeState> engine, IoWaitPolicy wait, int cpu,
         std::uint32_t spin_budget_us, std::uint32_t idle_sleep_us, bool ingress)
        : runner(std::move(engine), wait, cpu, spin_budget_us, idle_sleep_us, ingress) {}
    salias::both::BridgeRunner runner;
};

BridgePump::BridgePump() noexcept = default;
BridgePump::~BridgePump() noexcept { stop(); }
BridgePump::BridgePump(BridgePump&&) noexcept = default;
BridgePump& BridgePump::operator=(BridgePump&&) noexcept = default;

Result<BridgePump> BridgePump::start(std::shared_ptr<BridgeState> engine,
                                     IoWaitPolicy wait_policy, int cpu_index,
                                     std::uint32_t spin_budget_us,
                                     std::uint32_t idle_sleep_us,
                                     bool ingress) noexcept {
    try {
        BridgePump pump;
        pump.impl_ = std::make_unique<Impl>(std::move(engine), wait_policy, cpu_index, spin_budget_us,
                                            idle_sleep_us, ingress);
        return pump;
    } catch (const std::bad_alloc&) {
        return unexpected(Error::OutOfMemory);
    } catch (...) {
        return unexpected(Error::PlatformFail);
    }
}

void BridgePump::stop() noexcept {
    impl_.reset();
}

bool BridgePump::running() const noexcept { return impl_ != nullptr; }

}  // namespace salias::detail::both
