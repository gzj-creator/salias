#include "both/bridge_runner.hpp"

#include <chrono>
#include <thread>

#include "common/platform/cpu_affinity.hpp"
#include "common/wait/cpu_relax.hpp"
#include "salias/detail/both/udp_bridge.hpp"

namespace salias::both {

BridgeRunner::BridgeRunner(StepFn step_fn, IoWaitPolicy wait_policy, int cpu_index)
    : step_fn_(std::move(step_fn)),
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
    const bool did_work = step_fn_ ? step_fn_() : false;
    if (did_work) {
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
      case IoWaitPolicy::Futex:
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
  if (step_fn_) {
    for (int i = 0; i < 4; ++i) {
      if (!step_fn_()) break;
    }
  }
}

}  // namespace salias::both

namespace salias::detail::both {

struct BridgePump::Impl {
  std::unique_ptr<salias::both::BridgeRunner> runner;
};

BridgePump::BridgePump() noexcept = default;
BridgePump::~BridgePump() noexcept { stop(); }
BridgePump::BridgePump(BridgePump&&) noexcept = default;
BridgePump& BridgePump::operator=(BridgePump&&) noexcept = default;

Result<BridgePump> BridgePump::start(std::function<bool()> step_fn, IoWaitPolicy wait_policy,
                                     int cpu_index) noexcept {
  try {
    BridgePump pump;
    pump.impl_ = std::make_unique<Impl>();
    pump.impl_->runner =
        std::make_unique<salias::both::BridgeRunner>(std::move(step_fn), wait_policy, cpu_index);
    return pump;
  } catch (const std::bad_alloc&) {
    return unexpected(Error::OutOfMemory);
  } catch (...) {
    return unexpected(Error::PlatformFail);
  }
}

void BridgePump::stop() noexcept {
  if (impl_ && impl_->runner) {
    impl_->runner->stop();
  }
}

bool BridgePump::running() const noexcept { return impl_ && impl_->runner != nullptr; }

}  // namespace salias::detail::both
