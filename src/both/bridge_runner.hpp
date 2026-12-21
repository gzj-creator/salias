/**
 * @file src/both/bridge_runner.hpp
 * @brief Transport::Both 后台 I/O 泵线程运行器内部声明。
 */
#pragma once

#include <memory>
#include <thread>

#include "salias/config.hpp"
#include "salias/error.hpp"

namespace salias::detail::both { class BridgeState; }

namespace salias::both {

class BridgeRunner {
 public:
  using Engine = std::shared_ptr<detail::both::BridgeState>;

  BridgeRunner(Engine engine, IoWaitPolicy wait_policy, int cpu_index);
  ~BridgeRunner() noexcept;

  BridgeRunner(const BridgeRunner&) = delete;
  BridgeRunner& operator=(const BridgeRunner&) = delete;

  void stop() noexcept;

 private:
  void run(std::stop_token st) noexcept;

  Engine engine_;
  IoWaitPolicy wait_policy_;
  int cpu_index_;
  std::jthread thread_;
};

}  // namespace salias::both
