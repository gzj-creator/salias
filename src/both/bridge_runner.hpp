/**
 * @file src/both/bridge_runner.hpp
 * @brief Transport::Both 后台 I/O 泵线程运行器内部声明。
 */
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <thread>

#include "salias/config.hpp"

namespace salias::both {

struct BridgeStats {
  std::atomic<std::uint64_t> forwarded_messages{0};
  std::atomic<std::uint64_t> dropped_local_priority{0};
  std::atomic<std::uint64_t> bridge_steps{0};
};

class BridgeRunner {
 public:
  using StepFn = std::function<bool()>;

  BridgeRunner(StepFn step_fn, IoWaitPolicy wait_policy, int cpu_index);
  ~BridgeRunner() noexcept;

  BridgeRunner(const BridgeRunner&) = delete;
  BridgeRunner& operator=(const BridgeRunner&) = delete;

  void stop() noexcept;

 private:
  void run(std::stop_token st) noexcept;

  StepFn step_fn_;
  IoWaitPolicy wait_policy_;
  int cpu_index_;
  std::jthread thread_;
};

}  // namespace salias::both
