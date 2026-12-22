#include "both/bridge_runner.hpp"

#include <chrono>
#include <poll.h>
#include <cstdint>
#include <memory>
#include <thread>

#include "common/platform/cpu_affinity.hpp"
#include "common/wait/cpu_relax.hpp"
#include "salias/detail/both/udp_bridge.hpp"

namespace salias::both {

BridgeRunner::BridgeRunner(Engine engine, IoWaitPolicy wait_policy, int cpu_index)
    : engine_(std::move(engine)),
      wait_policy_(wait_policy),
      cpu_index_(cpu_index),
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

  std::uint32_t idle_spins = 0;
  while (!st.stop_requested()) {
    const bool work = engine_->drive_once();
    if (!engine_->bridge_status() && !engine_->drain_local_on_error()) return;
    if (work) {
      idle_spins = 0;
      continue;
    }

    switch (wait_policy_) {
      case IoWaitPolicy::BusySpin:
        wait::cpu_relax();
        break;
      case IoWaitPolicy::AdaptiveSpin:
        if (idle_spins < 256u) {
          wait::cpu_relax();
          ++idle_spins;
        } else if (idle_spins < 288u) {
          std::this_thread::yield();
          ++idle_spins;
        } else {
          std::this_thread::sleep_for(std::chrono::microseconds{50});
        }
        break;
      case IoWaitPolicy::Sleep:
        if (idle_spins < 16u) {
          wait::cpu_relax();
          ++idle_spins;
        } else {
          std::this_thread::sleep_for(std::chrono::microseconds{200});
        }
        break;
    }
  }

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
  Impl(std::shared_ptr<BridgeState> engine, IoWaitPolicy wait, int cpu)
      : runner(std::move(engine), wait, cpu) {}
  salias::both::BridgeRunner runner;
};

BridgePump::BridgePump() noexcept = default;
BridgePump::~BridgePump() noexcept { stop(); }
BridgePump::BridgePump(BridgePump&&) noexcept = default;
BridgePump& BridgePump::operator=(BridgePump&&) noexcept = default;

Result<BridgePump> BridgePump::start(std::shared_ptr<BridgeState> engine,
                                     IoWaitPolicy wait_policy, int cpu_index) noexcept {
  try {
    BridgePump pump;
    pump.impl_ = std::make_unique<Impl>(std::move(engine), wait_policy, cpu_index);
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
