/**
 * @file include/salias/detail/both/udp_bridge.hpp
 * @brief Transport::Both 核心零拷贝 SHM <-> UDP 桥接引擎、后台泵运行器外壳与独立 ExternalBridge 接口。
 * @details 严格遵循设计文档 §3（单真相源 SHM + 一个非阻塞状态机 step() + 三种零开销驱动外壳）：
 *          - DedicatedThread：内部由 src/both/bridge_runner.cpp 驱动绑核 std::jthread（业务写线程 0 syscall）；
 *          - Inline：无后台线程，由调用方在业务循环或事件循环调用 progress() 内联推进同一 step()；
 *          - ExternalBridge：业务进程纯 Ipc 运行，独立进程通过 UdpEgressBridge / UdpIngressBridge 挂载具名 SHM。
 *          支持 StrictReliable（远端未确认保留 SHM 游标，零丢包）与 LocalPriority（永不阻塞本机 SHM）。
 */
#pragma once

#define SALIAS_DETAIL_BOTH_BRIDGE_IN_PROGRESS 1

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "salias/channel.hpp"
#include "salias/config.hpp"
#include "salias/detail/common/expected.hpp"
#include "salias/detail/udp/udp_channel.hpp"
#include "salias/error.hpp"
#include "salias/fixed_channel.hpp"
#include "salias/message.hpp"

#undef SALIAS_DETAIL_BOTH_BRIDGE_IN_PROGRESS

namespace salias::detail::both {

/// 非模板不透明后台 I/O 泵运行器（所有 OS 线程绑核与 cpu_relax 封装在 src/both/bridge_runner.cpp）
class BridgePump {
 public:
  BridgePump() noexcept;
  ~BridgePump() noexcept;
  BridgePump(BridgePump&&) noexcept;
  BridgePump& operator=(BridgePump&&) noexcept;
  BridgePump(const BridgePump&) = delete;
  BridgePump& operator=(const BridgePump&) = delete;

  static Result<BridgePump> start(std::function<bool()> step_fn, IoWaitPolicy wait_policy,
                                  int cpu_index) noexcept;
  void stop() noexcept;
  [[nodiscard]] bool running() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// ─────────────────────────────────────────────────────────────────────────────
// 1. 变长 Channel 的 SHM -> UDP Egress 引擎与 UDP -> SHM Ingress 引擎
// ─────────────────────────────────────────────────────────────────────────────

template <Mode M, class Schema>
class VarEgressEngine {
  static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;
  static constexpr Mode kWireMode = Mode::FifoSpsc;  // 单机干线（含多写者汇聚/Ordered 归并）统一为单流高效打包

 public:
  using ShmChan = Channel<M, RawPayloadSchema, Transport::Ipc>;
  using ShmSub = Subscriber<M, RawPayloadSchema, Transport::Ipc>;
  using UdpChan = Channel<kWireMode, Schema, Transport::Udp>;
  using UdpRawChan = Channel<kWireMode, RawPayloadSchema, Transport::Udp>;
  using UdpRawPub = Publisher<kWireMode, RawPayloadSchema, Transport::Udp>;

  struct PendingFrame {
    Message msg{};
    bool active = false;
  };

  static Result<std::shared_ptr<VarEgressEngine>> create(
      ShmSub shm_sub, const UdpConfig& udp_cfg, SchemaDescriptor schema,
      BothBackpressurePolicy bp_policy) {
    UdpConfig eff = udp_cfg;
    eff.num_producers = 1;
    eff.producer_id = 0;
    const bool multi_remote = (eff.fanout != UdpFanout::Unicast) ||
                              !eff.unicast_peers.empty() || (eff.num_consumers > 1);
    if (multi_remote && eff.num_consumers < 2) {
      eff.num_consumers = static_cast<std::uint16_t>(
          std::max<std::size_t>(64u, eff.unicast_peers.size()));
    } else if (!multi_remote) {
      eff.num_consumers = 1;
    }

    const Mode wire_mode = multi_remote ? Mode::FifoSpmc : Mode::FifoSpsc;
    auto udp_state =
        detail::udp::open_var_udp_channel(wire_mode, eff, schema, /*is_connect=*/true);
    if (!udp_state) return unexpected(udp_state.error());
    auto pub_bind = detail::udp::open_var_udp_publisher(*udp_state, 0);
    if (!pub_bind) return unexpected(pub_bind.error());

    try {
      auto eng = std::make_shared<VarEgressEngine>(std::move(shm_sub), std::move(*udp_state),
                                                   std::move(*pub_bind), bp_policy);
      return eng;
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  VarEgressEngine(ShmSub shm_sub, std::shared_ptr<detail::udp::UdpVarChannelImpl> udp_ch,
                  detail::udp::VarTxBinding pub_bind, BothBackpressurePolicy bp_policy) noexcept
      : shm_sub_(std::move(shm_sub)),
        udp_ch_(std::move(udp_ch)),
        udp_tx_(std::move(pub_bind.handle)),
        udp_ring_(pub_bind.ring),
        bp_policy_(bp_policy) {}

  /// 单次非阻塞步进：排空至多 64 条 SHM 帧并合包发往 UDP，返回是否产生有效进展。
  bool step() noexcept {
    bool did_work = false;
    (void)detail::udp::step_var_udp_tx(udp_tx_.get(), /*flush_now=*/false);

    // 1. 若 StrictReliable 下存在因远端满窗滞留的 SHM 消息，优先重试装填后再释放 SHM 游标
    if (pending_.active) {
      if (!stage_to_udp_ring(pending_.msg)) {
        if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
          (void)detail::udp::step_var_udp_tx(udp_tx_.get(), true);
          return false;
        }
        // LocalPriority：绝不阻塞本机 SHM，立即释放并累加远端丢弃计数
        shm_sub_.release(pending_.msg);
        pending_.active = false;
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
      } else {
        shm_sub_.release(pending_.msg);
        pending_.active = false;
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      }
    }

    // 2. 批量拉取 SHM 帧装填至 UdpVarTxRing，末尾一次 sendmmsg 满 MTU 发出
    constexpr int kMaxStepBatch = 64;
    for (int i = 0; i < kMaxStepBatch; ++i) {
      auto msg = shm_sub_.try_recv();
      if (!msg) break;
      if (stage_to_udp_ring(*msg)) {
        shm_sub_.release(*msg);
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
        pending_.msg = *msg;
        pending_.active = true;
        break;
      } else {
        shm_sub_.release(*msg);
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      }
    }

    (void)detail::udp::step_var_udp_tx(udp_tx_.get(), /*flush_now=*/true);
    return did_work;
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return detail::udp::var_udp_local_endpoint(udp_ch_.get());
  }
  [[nodiscard]] int native_handle() const noexcept {
    return detail::udp::var_udp_tx_native_handle(udp_tx_.get());
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return detail::udp::var_udp_tx_next_timeout(udp_tx_.get());
  }
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    return detail::udp::var_udp_tx_wait_ready(udp_tx_.get(), timeout);
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return forwarded_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return dropped_remote_.load(std::memory_order_relaxed);
  }

 private:
  bool stage_to_udp_ring(const Message& msg) noexcept {
    std::optional<std::uint64_t> rel_ttl = std::nullopt;
    if (msg.expires_at_monotonic_ns != 0) {
      const std::uint64_t now_ns = detail::udp::udp_monotonic_now_ns();
      if (now_ns >= msg.expires_at_monotonic_ns) {
        // 已在 Egress 侧过期的 TTL 帧直接跳过不占网络带宽！
        return true;
      }
      rel_ttl = msg.expires_at_monotonic_ns - now_ns;
    }
    auto pushed = udp_ring_->try_push(msg.payload, rel_ttl);
    return pushed.has_value();
  }

  ShmSub shm_sub_;
  std::shared_ptr<detail::udp::UdpVarChannelImpl> udp_ch_;
  std::shared_ptr<detail::udp::UdpVarTxImpl> udp_tx_;
  detail::udp::UdpVarTxRing* udp_ring_ = nullptr;
  BothBackpressurePolicy bp_policy_;
  PendingFrame pending_{};
  std::atomic<std::uint64_t> forwarded_{0};
  std::atomic<std::uint64_t> dropped_remote_{0};
};

template <Mode M, class Schema>
class VarIngressEngine {
  static constexpr Mode kWireMode = Mode::FifoSpsc;

 public:
  using ShmPub = Publisher<M, RawPayloadSchema, Transport::Ipc>;

  static Result<std::shared_ptr<VarIngressEngine>> create(
      ShmPub shm_pub, const UdpConfig& udp_cfg, SchemaDescriptor schema,
      BothBackpressurePolicy bp_policy) {
    UdpConfig eff = udp_cfg;
    eff.num_consumers = 1;
    const Mode wire_mode = (eff.num_producers > 1) ? Mode::FifoMpsc : Mode::FifoSpsc;
    auto udp_state =
        detail::udp::open_var_udp_channel(wire_mode, eff, schema, /*is_connect=*/false);
    if (!udp_state) return unexpected(udp_state.error());
    auto sub_bind = detail::udp::open_var_udp_subscriber(*udp_state, 0);
    if (!sub_bind) return unexpected(sub_bind.error());

    try {
      return std::make_shared<VarIngressEngine>(std::move(shm_pub), std::move(*udp_state),
                                                std::move(*sub_bind), bp_policy);
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  VarIngressEngine(ShmPub shm_pub, std::shared_ptr<detail::udp::UdpVarChannelImpl> udp_ch,
                   detail::udp::VarRxBinding rx_bind, BothBackpressurePolicy bp_policy) noexcept
      : shm_pub_(std::move(shm_pub)),
        udp_ch_(std::move(udp_ch)),
        udp_rx_(std::move(rx_bind.handle)),
        lanes_(rx_bind.lanes),
        last_sm_pos_(rx_bind.last_sm_pos),
        sm_threshold_(rx_bind.sm_threshold_bytes),
        bp_policy_(bp_policy) {}

  bool step() noexcept {
    auto pumped = detail::udp::pump_var_udp_rx(udp_rx_.get());
    if (!pumped) return false;
    const std::uint64_t now_ns = *pumped;
    bool did_work = false;

    if (pending_.active) {
      if (write_to_shm(pending_.msg, now_ns)) {
        lanes_[pending_.lane].release_message(pending_.msg);
        maybe_sm(pending_.lane);
        pending_.active = false;
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
        return false;
      } else {
        lanes_[pending_.lane].release_message(pending_.msg);
        maybe_sm(pending_.lane);
        pending_.active = false;
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
      }
    }

    constexpr int kMaxStepBatch = 64;
    const std::size_t n = lanes_.size();
    for (int i = 0; i < kMaxStepBatch; ++i) {
      bool got_any = false;
      for (std::size_t l = 0; l < n; ++l) {
        const std::size_t idx = (rr_ + l) % n;
        auto msg = lanes_[idx].try_read(now_ns);
        if (!msg) continue;
        got_any = true;
        rr_ = (idx + 1) % n;
        if (write_to_shm(*msg, now_ns)) {
          lanes_[idx].release_message(*msg);
          maybe_sm(idx);
          forwarded_.fetch_add(1, std::memory_order_relaxed);
          did_work = true;
        } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
          pending_.msg = *msg;
          pending_.lane = idx;
          pending_.active = true;
          return did_work;
        } else {
          lanes_[idx].release_message(*msg);
          maybe_sm(idx);
          dropped_remote_.fetch_add(1, std::memory_order_relaxed);
          did_work = true;
        }
        break;
      }
      if (!got_any) break;
    }
    return did_work;
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return detail::udp::var_udp_local_endpoint(udp_ch_.get());
  }
  [[nodiscard]] int native_handle() const noexcept {
    return detail::udp::var_udp_rx_native_handle(udp_rx_.get());
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return detail::udp::var_udp_rx_next_timeout(udp_rx_.get());
  }
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    return detail::udp::var_udp_rx_wait_ready(udp_rx_.get(), timeout);
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return forwarded_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return dropped_remote_.load(std::memory_order_relaxed);
  }

 private:
  bool write_to_shm(const Message& msg, std::uint64_t now_ns) noexcept {
    if (msg.expires_at_monotonic_ns != 0) {
      if (now_ns >= msg.expires_at_monotonic_ns) return true;
      const auto rem = std::chrono::nanoseconds(msg.expires_at_monotonic_ns - now_ns);
      return shm_pub_.send_for(msg.payload, rem).has_value();
    }
    return shm_pub_.send(msg.payload).has_value();
  }

  void maybe_sm(std::size_t idx) noexcept {
    const std::uint64_t cons = lanes_[idx].consumed_head();
    if (last_sm_pos_ != nullptr && sm_threshold_ > 0 &&
        cons - last_sm_pos_[idx] >= sm_threshold_) {
      last_sm_pos_[idx] = cons;
      detail::udp::notify_var_udp_rx_consumed(udp_rx_.get(), idx, cons);
    }
  }

  struct PendingIngress {
    Message msg{};
    std::size_t lane = 0;
    bool active = false;
  };

  ShmPub shm_pub_;
  std::shared_ptr<detail::udp::UdpVarChannelImpl> udp_ch_;
  std::shared_ptr<detail::udp::UdpVarRxImpl> udp_rx_;
  std::span<detail::udp::UdpVarRxRing> lanes_{};
  std::uint64_t* last_sm_pos_ = nullptr;
  std::size_t sm_threshold_ = 0;
  std::size_t rr_ = 0;
  BothBackpressurePolicy bp_policy_;
  PendingIngress pending_{};
  std::atomic<std::uint64_t> forwarded_{0};
  std::atomic<std::uint64_t> dropped_remote_{0};
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. 定长 FixedChannel 的 SHM <-> UDP Egress / Ingress 桥接引擎
// ─────────────────────────────────────────────────────────────────────────────

template <class ShmFixedChannel>
class FixedEgressEngine {
 public:
  using Schema = typename ShmFixedChannel::SchemaType;
  using T = typename Schema::message_type;
  static constexpr std::size_t kSlots = ShmFixedChannel::capacity_slots();
  using ShmSub = typename ShmFixedChannel::Subscriber;
  using UdpFixedChan =
      FixedChannel<FixedTopology::Spmc, Schema, kSlots, 1, 64, Transport::Udp>;
  using UdpPub = typename UdpFixedChan::Publisher;

  static Result<std::shared_ptr<FixedEgressEngine>> create(
      ShmSub shm_sub, const UdpConfig& udp_cfg, BothBackpressurePolicy bp_policy) {
    UdpConfig eff = udp_cfg;
    eff.num_producers = 1;
    eff.producer_id = 0;
    if (eff.fanout != UdpFanout::Unicast && eff.num_consumers < 2) {
      eff.num_consumers = static_cast<std::uint16_t>(
          std::max<std::size_t>(64u, eff.unicast_peers.size()));
    }

    auto udp_ch = UdpFixedChan::connect(eff);
    if (!udp_ch) return unexpected(udp_ch.error());
    auto udp_pub = udp_ch->publisher();
    if (!udp_pub) return unexpected(udp_pub.error());
    udp_pub->set_auto_flush(false);

    try {
      return std::make_shared<FixedEgressEngine>(std::move(shm_sub), std::move(*udp_ch),
                                                 std::move(*udp_pub), bp_policy);
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  FixedEgressEngine(ShmSub shm_sub, UdpFixedChan udp_ch, UdpPub udp_pub,
                    BothBackpressurePolicy bp_policy) noexcept
      : shm_sub_(std::move(shm_sub)),
        udp_ch_(std::move(udp_ch)),
        udp_pub_(std::move(udp_pub)),
        bp_policy_(bp_policy) {}

  bool step() noexcept {
    bool did_work = false;
    (void)udp_pub_.progress();

    if (pending_.has_value()) {
      if (udp_pub_.send(*pending_)) {
        pending_.reset();
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
        return false;
      } else {
        pending_.reset();
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
      }
    }

    constexpr int kMaxStepBatch = 64;
    for (int i = 0; i < kMaxStepBatch; ++i) {
      auto val = shm_sub_.try_recv_copy();
      if (!val || !val->has_value()) break;
      if (udp_pub_.send(**val)) {
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
        pending_ = **val;
        break;
      } else {
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      }
    }

    (void)udp_pub_.progress();
    return did_work;
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return udp_ch_.local_endpoint();
  }
  [[nodiscard]] int native_handle() const noexcept { return udp_pub_.native_handle(); }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return udp_pub_.next_timeout();
  }
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    return udp_pub_.wait_ready(timeout);
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return forwarded_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return dropped_remote_.load(std::memory_order_relaxed);
  }

 private:
  ShmSub shm_sub_;
  UdpFixedChan udp_ch_;
  UdpPub udp_pub_;
  BothBackpressurePolicy bp_policy_;
  std::optional<T> pending_{};
  std::atomic<std::uint64_t> forwarded_{0};
  std::atomic<std::uint64_t> dropped_remote_{0};
};

template <class ShmFixedChannel>
class FixedIngressEngine {
 public:
  using Schema = typename ShmFixedChannel::SchemaType;
  using T = typename Schema::message_type;
  static constexpr std::size_t kSlots = ShmFixedChannel::capacity_slots();
  using ShmPub = typename ShmFixedChannel::Publisher;
  using UdpFixedChan =
      FixedChannel<FixedTopology::Spsc, Schema, kSlots, 1, 1, Transport::Udp>;
  using UdpSub = typename UdpFixedChan::Subscriber;

  static Result<std::shared_ptr<FixedIngressEngine>> create(
      ShmPub shm_pub, const UdpConfig& udp_cfg, BothBackpressurePolicy bp_policy) {
    UdpConfig eff = udp_cfg;
    eff.num_producers = 1;
    eff.producer_id = 0;
    eff.num_consumers = 1;

    auto udp_ch = UdpFixedChan::create(eff);
    if (!udp_ch) return unexpected(udp_ch.error());
    auto udp_sub = udp_ch->subscriber();
    if (!udp_sub) return unexpected(udp_sub.error());

    try {
      return std::make_shared<FixedIngressEngine>(std::move(shm_pub), std::move(*udp_ch),
                                                  std::move(*udp_sub), bp_policy);
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  FixedIngressEngine(ShmPub shm_pub, UdpFixedChan udp_ch, UdpSub udp_sub,
                     BothBackpressurePolicy bp_policy) noexcept
      : shm_pub_(std::move(shm_pub)),
        udp_ch_(std::move(udp_ch)),
        udp_sub_(std::move(udp_sub)),
        bp_policy_(bp_policy) {}

  bool step() noexcept {
    bool did_work = false;
    if (pending_.has_value()) {
      if (shm_pub_.send(*pending_)) {
        pending_.reset();
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
        return false;
      } else {
        pending_.reset();
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
      }
    }

    constexpr int kMaxStepBatch = 64;
    for (int i = 0; i < kMaxStepBatch; ++i) {
      auto val = udp_sub_.try_recv_copy();
      if (!val || !val->has_value()) break;
      if (shm_pub_.send(**val)) {
        forwarded_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      } else if (bp_policy_ == BothBackpressurePolicy::StrictReliable) {
        pending_ = **val;
        break;
      } else {
        dropped_remote_.fetch_add(1, std::memory_order_relaxed);
        did_work = true;
      }
    }
    return did_work;
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return udp_ch_.local_endpoint();
  }
  [[nodiscard]] int native_handle() const noexcept { return udp_sub_.native_handle(); }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return udp_sub_.next_timeout();
  }
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    return udp_sub_.wait_ready(timeout);
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return forwarded_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return dropped_remote_.load(std::memory_order_relaxed);
  }

 private:
  ShmPub shm_pub_;
  UdpFixedChan udp_ch_;
  UdpSub udp_sub_;
  BothBackpressurePolicy bp_policy_;
  std::optional<T> pending_{};
  std::atomic<std::uint64_t> forwarded_{0};
  std::atomic<std::uint64_t> dropped_remote_{0};
};

}  // namespace salias::detail::both

namespace salias {

/// 独立进程/旁路线程挂载任意具名 SHM 通用 Channel 并向远端 UDP 转发（ExternalBridge 一等公民）
template <Mode M, class Schema = RawPayloadSchema>
class UdpEgressBridge {
  static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;

 public:
  static Result<UdpEgressBridge> attach(std::string_view shm_name, const UdpConfig& udp_cfg,
                                        BothDriveMode drive_mode = BothDriveMode::DedicatedThread,
                                        IoWaitPolicy wait_policy = IoWaitPolicy::AdaptiveSpin,
                                        BothBackpressurePolicy bp =
                                            BothBackpressurePolicy::StrictReliable,
                                        int cpu_index = -1) {
    auto shm_ch = Channel<M, Schema, Transport::Ipc>::connect(shm_name);
    if (!shm_ch) return unexpected(shm_ch.error());
    auto shm_sub = shm_ch->subscriber();
    if (!shm_sub) return unexpected(shm_sub.error());

    if constexpr (kRaw) {
      auto eng = detail::both::VarEgressEngine<M, RawPayloadSchema>::create(
          std::move(*shm_sub), udp_cfg, detail::kRawPayloadSchema, bp);
      if (!eng) return unexpected(eng.error());
      return finish(std::move(*shm_ch), std::move(*eng), drive_mode, wait_policy, cpu_index);
    } else {
      using UdpChan = Channel<Mode::FifoSpmc, Schema, Transport::Udp>;
      UdpConfig eff = udp_cfg;
      eff.num_producers = 1;
      eff.producer_id = 0;
      const bool multi_remote = (eff.fanout != UdpFanout::Unicast) ||
                                !eff.unicast_peers.empty() || (eff.num_consumers > 1);
      if (multi_remote && eff.num_consumers < 2) {
        eff.num_consumers = static_cast<std::uint16_t>(
            std::max<std::size_t>(64u, eff.unicast_peers.size()));
      } else if (!multi_remote) {
        eff.num_consumers = 1;
      }
      auto udp_ch = UdpChan::connect(eff);
      if (!udp_ch) return unexpected(udp_ch.error());
      auto udp_pub = udp_ch->publisher();
      if (!udp_pub) return unexpected(udp_pub.error());
      udp_pub->set_auto_flush(false);
      auto eng = std::make_shared<TypedEngine>(std::move(*shm_sub), std::move(*udp_ch),
                                               std::move(*udp_pub), bp);
      return finish(std::move(*shm_ch), std::move(eng), drive_mode, wait_policy, cpu_index);
    }
  }

  UdpEgressBridge(UdpEgressBridge&&) noexcept = default;
  UdpEgressBridge& operator=(UdpEgressBridge&&) noexcept = default;
  UdpEgressBridge(const UdpEgressBridge&) = delete;
  UdpEgressBridge& operator=(const UdpEgressBridge&) = delete;
  ~UdpEgressBridge() noexcept { pump_.stop(); }

  bool progress() noexcept { return step_fn_ ? step_fn_() : false; }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return ep_fn_ ? ep_fn_() : EndpointAddress{};
  }
  [[nodiscard]] int native_handle() const noexcept { return fd_fn_ ? fd_fn_() : -1; }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return timeout_fn_ ? timeout_fn_() : std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return fwd_fn_ ? fwd_fn_() : 0u;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return drop_fn_ ? drop_fn_() : 0u;
  }

 private:
  struct TypedEngine {
    using ShmSub = Subscriber<M, Schema, Transport::Ipc>;
    using UdpChan = Channel<Mode::FifoSpmc, Schema, Transport::Udp>;
    using UdpPub = Publisher<Mode::FifoSpmc, Schema, Transport::Udp>;

    ShmSub shm_sub;
    UdpChan udp_ch;
    UdpPub udp_pub;
    BothBackpressurePolicy bp;
    std::optional<typename Schema::message_type> pending{};
    std::atomic<std::uint64_t> forwarded{0};
    std::atomic<std::uint64_t> dropped{0};

    TypedEngine(ShmSub s, UdpChan uc, UdpPub up, BothBackpressurePolicy policy) noexcept
        : shm_sub(std::move(s)), udp_ch(std::move(uc)), udp_pub(std::move(up)), bp(policy) {}

    bool step() noexcept {
      bool did = false;
      (void)udp_pub.progress();
      if (pending.has_value()) {
        if (udp_pub.send(*pending)) {
          pending.reset();
          forwarded.fetch_add(1, std::memory_order_relaxed);
          did = true;
        } else if (bp == BothBackpressurePolicy::StrictReliable) {
          return false;
        } else {
          pending.reset();
          dropped.fetch_add(1, std::memory_order_relaxed);
        }
      }
      for (int i = 0; i < 64; ++i) {
        auto v = shm_sub.try_recv_copy();
        if (!v || !v->has_value()) break;
        if (udp_pub.send(**v)) {
          forwarded.fetch_add(1, std::memory_order_relaxed);
          did = true;
        } else if (bp == BothBackpressurePolicy::StrictReliable) {
          pending = **v;
          break;
        } else {
          dropped.fetch_add(1, std::memory_order_relaxed);
          did = true;
        }
      }
      (void)udp_pub.progress();
      return did;
    }

    [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return udp_ch.local_endpoint(); }
    [[nodiscard]] int native_handle() const noexcept { return udp_pub.native_handle(); }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
      return udp_pub.next_timeout();
    }
    [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
      return forwarded.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
      return dropped.load(std::memory_order_relaxed);
    }
  };

  template <class EngPtr>
  static Result<UdpEgressBridge> finish(Channel<M, Schema, Transport::Ipc> shm_ch, EngPtr eng,
                                        BothDriveMode drive_mode, IoWaitPolicy wait_policy,
                                        int cpu_index) {
    UdpEgressBridge b(std::move(shm_ch));
    b.step_fn_ = [eng]() noexcept { return eng->step(); };
    b.ep_fn_ = [eng]() noexcept { return eng->local_endpoint(); };
    b.fd_fn_ = [eng]() noexcept { return eng->native_handle(); };
    b.timeout_fn_ = [eng]() noexcept { return eng->next_timeout(); };
    b.fwd_fn_ = [eng]() noexcept { return eng->forwarded_messages(); };
    b.drop_fn_ = [eng]() noexcept { return eng->dropped_remote_messages(); };
    if (drive_mode == BothDriveMode::DedicatedThread) {
      auto started = detail::both::BridgePump::start(b.step_fn_, wait_policy, cpu_index);
      if (!started) return unexpected(started.error());
      b.pump_ = std::move(*started);
    }
    return b;
  }

  explicit UdpEgressBridge(Channel<M, Schema, Transport::Ipc> shm_ch) noexcept
      : shm_ch_(std::move(shm_ch)) {}

  Channel<M, Schema, Transport::Ipc> shm_ch_;
  std::function<bool()> step_fn_{};
  std::function<EndpointAddress()> ep_fn_{};
  std::function<int()> fd_fn_{};
  std::function<std::chrono::nanoseconds()> timeout_fn_{};
  std::function<std::uint64_t()> fwd_fn_{};
  std::function<std::uint64_t()> drop_fn_{};
  detail::both::BridgePump pump_{};
};

/// 独立进程/旁路线程接收远端 UDP 流并零拷贝灌入本机具名 SHM 通用 Channel（ExternalBridge Ingress）
template <Mode M, class Schema = RawPayloadSchema>
class UdpIngressBridge {
  static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;

 public:
  static Result<UdpIngressBridge> attach(std::string_view shm_name, const UdpConfig& udp_cfg,
                                         BothDriveMode drive_mode = BothDriveMode::DedicatedThread,
                                         IoWaitPolicy wait_policy = IoWaitPolicy::AdaptiveSpin,
                                         BothBackpressurePolicy bp =
                                             BothBackpressurePolicy::StrictReliable,
                                         int cpu_index = -1) {
    auto shm_ch = Channel<M, Schema, Transport::Ipc>::connect(shm_name);
    if (!shm_ch) return unexpected(shm_ch.error());
    auto shm_pub = shm_ch->publisher();
    if (!shm_pub) return unexpected(shm_pub.error());

    if constexpr (kRaw) {
      auto eng = detail::both::VarIngressEngine<M, RawPayloadSchema>::create(
          std::move(*shm_pub), udp_cfg, detail::kRawPayloadSchema, bp);
      if (!eng) return unexpected(eng.error());
      return finish(std::move(*shm_ch), std::move(*eng), drive_mode, wait_policy, cpu_index);
    } else {
      using UdpChan = Channel<Mode::FifoMpsc, Schema, Transport::Udp>;
      UdpConfig eff = udp_cfg;
      eff.num_consumers = 1;
      auto udp_ch = UdpChan::create(eff);
      if (!udp_ch) return unexpected(udp_ch.error());
      auto udp_sub = udp_ch->subscriber();
      if (!udp_sub) return unexpected(udp_sub.error());
      auto eng = std::make_shared<TypedEngine>(std::move(*shm_pub), std::move(*udp_ch),
                                               std::move(*udp_sub), bp);
      return finish(std::move(*shm_ch), std::move(eng), drive_mode, wait_policy, cpu_index);
    }
  }

  UdpIngressBridge(UdpIngressBridge&&) noexcept = default;
  UdpIngressBridge& operator=(UdpIngressBridge&&) noexcept = default;
  UdpIngressBridge(const UdpIngressBridge&) = delete;
  UdpIngressBridge& operator=(const UdpIngressBridge&) = delete;
  ~UdpIngressBridge() noexcept { pump_.stop(); }

  bool progress() noexcept { return step_fn_ ? step_fn_() : false; }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return ep_fn_ ? ep_fn_() : EndpointAddress{};
  }
  [[nodiscard]] int native_handle() const noexcept { return fd_fn_ ? fd_fn_() : -1; }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return timeout_fn_ ? timeout_fn_() : std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return fwd_fn_ ? fwd_fn_() : 0u;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return drop_fn_ ? drop_fn_() : 0u;
  }

 private:
  struct TypedEngine {
    using ShmPub = Publisher<M, Schema, Transport::Ipc>;
    using UdpChan = Channel<Mode::FifoMpsc, Schema, Transport::Udp>;
    using UdpSub = Subscriber<Mode::FifoMpsc, Schema, Transport::Udp>;

    ShmPub shm_pub;
    UdpChan udp_ch;
    UdpSub udp_sub;
    BothBackpressurePolicy bp;
    std::optional<typename Schema::message_type> pending{};
    std::atomic<std::uint64_t> forwarded{0};
    std::atomic<std::uint64_t> dropped{0};

    TypedEngine(ShmPub p, UdpChan uc, UdpSub us, BothBackpressurePolicy policy) noexcept
        : shm_pub(std::move(p)), udp_ch(std::move(uc)), udp_sub(std::move(us)), bp(policy) {}

    bool step() noexcept {
      bool did = false;
      if (pending.has_value()) {
        if (shm_pub.send(*pending)) {
          pending.reset();
          forwarded.fetch_add(1, std::memory_order_relaxed);
          did = true;
        } else if (bp == BothBackpressurePolicy::StrictReliable) {
          return false;
        } else {
          pending.reset();
          dropped.fetch_add(1, std::memory_order_relaxed);
        }
      }
      for (int i = 0; i < 64; ++i) {
        auto v = udp_sub.try_recv_copy();
        if (!v || !v->has_value()) break;
        if (shm_pub.send(**v)) {
          forwarded.fetch_add(1, std::memory_order_relaxed);
          did = true;
        } else if (bp == BothBackpressurePolicy::StrictReliable) {
          pending = **v;
          break;
        } else {
          dropped.fetch_add(1, std::memory_order_relaxed);
          did = true;
        }
      }
      return did;
    }

    [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return udp_ch.local_endpoint(); }
    [[nodiscard]] int native_handle() const noexcept { return udp_sub.native_handle(); }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
      return udp_sub.next_timeout();
    }
    [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
      return forwarded.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
      return dropped.load(std::memory_order_relaxed);
    }
  };

  template <class EngPtr>
  static Result<UdpIngressBridge> finish(Channel<M, Schema, Transport::Ipc> shm_ch, EngPtr eng,
                                         BothDriveMode drive_mode, IoWaitPolicy wait_policy,
                                         int cpu_index) {
    UdpIngressBridge b(std::move(shm_ch));
    b.step_fn_ = [eng]() noexcept { return eng->step(); };
    b.ep_fn_ = [eng]() noexcept { return eng->local_endpoint(); };
    b.fd_fn_ = [eng]() noexcept { return eng->native_handle(); };
    b.timeout_fn_ = [eng]() noexcept { return eng->next_timeout(); };
    b.fwd_fn_ = [eng]() noexcept { return eng->forwarded_messages(); };
    b.drop_fn_ = [eng]() noexcept { return eng->dropped_remote_messages(); };
    if (drive_mode == BothDriveMode::DedicatedThread) {
      auto started = detail::both::BridgePump::start(b.step_fn_, wait_policy, cpu_index);
      if (!started) return unexpected(started.error());
      b.pump_ = std::move(*started);
    }
    return b;
  }

  explicit UdpIngressBridge(Channel<M, Schema, Transport::Ipc> shm_ch) noexcept
      : shm_ch_(std::move(shm_ch)) {}

  Channel<M, Schema, Transport::Ipc> shm_ch_;
  std::function<bool()> step_fn_{};
  std::function<EndpointAddress()> ep_fn_{};
  std::function<int()> fd_fn_{};
  std::function<std::chrono::nanoseconds()> timeout_fn_{};
  std::function<std::uint64_t()> fwd_fn_{};
  std::function<std::uint64_t()> drop_fn_{};
  detail::both::BridgePump pump_{};
};

}  // namespace salias
