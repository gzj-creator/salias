/**
 * @file include/salias/detail/both/both_channel.hpp
 * @brief Channel 与 FixedChannel 的 Transport::Both 偏特化（本机 100% 兼容 SHM + 远端 UDP 双向桥接）。
 * @details 本机其他进程可直接用纯 Transport::Ipc::connect(name) 零感知挂载同一具名共享内存段，
 *          同时远端进程通过 Transport::Udp（或另一台主机的 Both Ingress）实时收发。
 */
#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "salias/channel.hpp"
#include "salias/config.hpp"
#include "salias/detail/both/both_publisher.hpp"
#include "salias/detail/both/both_subscriber.hpp"
#include "salias/detail/both/udp_bridge.hpp"
#include "salias/error.hpp"
#include "salias/fixed_channel.hpp"
#include "salias/message.hpp"

namespace salias {

namespace detail::both {

template <Mode M>
constexpr bool is_fanout_mode() noexcept {
  return M == Mode::FifoSpmc || M == Mode::FifoMpmc || M == Mode::OrderedMpmc;
}

template <Mode M, class Schema>
struct BothVarChannelState {
  Channel<M, Schema, Transport::Ipc> shm_channel;
  std::string shm_name;
  BothDriveMode drive_mode = BothDriveMode::DedicatedThread;
  bool ingress = false;
  std::shared_ptr<VarEgressEngine<M, Schema>> egress_engine{};
  std::shared_ptr<VarIngressEngine<M, Schema>> ingress_engine{};
  std::shared_ptr<InlineBridgeHooks> inline_hooks{};
  BridgePump pump{};

  BothVarChannelState(Channel<M, Schema, Transport::Ipc> ch, std::string name,
                      BothDriveMode mode, bool is_ingress) noexcept
      : shm_channel(std::move(ch)),
        shm_name(std::move(name)),
        drive_mode(mode),
        ingress(is_ingress) {}

  ~BothVarChannelState() noexcept { pump.stop(); }
};

template <Mode M, class Schema>
Result<std::shared_ptr<BothVarChannelState<M, Schema>>> create_both_var_channel(
    const BothConfig& config) {
  constexpr SchemaDescriptor desc = []() constexpr {
    if constexpr (std::same_as<Schema, RawPayloadSchema>) {
      return kRawPayloadSchema;
    } else {
      return schema_descriptor<Schema>();
    }
  }();

  Config shm_cfg = config.shm;
  // 扇出 Egress 模式下为后台 UDP Egress 预留独立订阅槽，确保本机至少保有 1 个 SHM 消费者槽
  if (!config.ingress && is_fanout_mode<M>() &&
      config.drive_mode != BothDriveMode::ExternalBridge && shm_cfg.num_consumers < 2u) {
    shm_cfg.num_consumers = 2u;
  }

  auto shm_ch = Channel<M, Schema, Transport::Ipc>::create(shm_cfg);
  if (!shm_ch) return unexpected(shm_ch.error());

  try {
    auto state = std::make_shared<BothVarChannelState<M, Schema>>(
        std::move(*shm_ch), shm_cfg.name, config.drive_mode, config.ingress);

    if (config.drive_mode == BothDriveMode::ExternalBridge) {
      return state;
    }

    // 通过原始字节视图连接同机具名 SHM 供 Egress/Ingress 桥接引擎零拷贝搬运，绝不改变 SHM 布局
    auto raw_shm = Channel<M, RawPayloadSchema, Transport::Ipc>::connect(shm_cfg.name);
    if (!raw_shm) {
      // Schema-bound 通道不能直接以 RawPayloadSchema connect（会报 SchemaMismatch），改由内部桥接创建
      // 对于 Typed Schema，下面由类型化桥接路径直接走 Channel<M, Schema, Ipc> 的底层 raw 端点或专用路径
      return unexpected(raw_shm.error());
    }

    if (!config.ingress) {
      auto shm_sub = raw_shm->subscriber();
      if (!shm_sub) return unexpected(shm_sub.error());
      auto eng = VarEgressEngine<M, Schema>::create(std::move(*shm_sub), config.udp, desc,
                                                    config.backpressure);
      if (!eng) return unexpected(eng.error());
      state->egress_engine = std::move(*eng);
      auto e = state->egress_engine;
      if (config.drive_mode == BothDriveMode::DedicatedThread) {
        auto started = BridgePump::start([e]() noexcept { return e->step(); }, config.io_wait,
                                         config.io_thread_cpu);
        if (!started) return unexpected(started.error());
        state->pump = std::move(*started);
      } else {
        auto hooks = std::make_shared<InlineBridgeHooks>();
        hooks->step_fn = [e]() noexcept { return e->step(); };
        hooks->fd_fn = [e]() noexcept { return e->native_handle(); };
        hooks->timeout_fn = [e]() noexcept { return e->next_timeout(); };
        state->inline_hooks = std::move(hooks);
      }
    } else {
      auto shm_pub = raw_shm->publisher();
      if (!shm_pub) return unexpected(shm_pub.error());
      auto eng = VarIngressEngine<M, Schema>::create(std::move(*shm_pub), config.udp, desc,
                                                     config.backpressure);
      if (!eng) return unexpected(eng.error());
      state->ingress_engine = std::move(*eng);
      auto e = state->ingress_engine;
      if (config.drive_mode == BothDriveMode::DedicatedThread) {
        auto started = BridgePump::start([e]() noexcept { return e->step(); }, config.io_wait,
                                         config.io_thread_cpu);
        if (!started) return unexpected(started.error());
        state->pump = std::move(*started);
      } else {
        auto hooks = std::make_shared<InlineBridgeHooks>();
        hooks->step_fn = [e]() noexcept { return e->step(); };
        hooks->fd_fn = [e]() noexcept { return e->native_handle(); };
        hooks->timeout_fn = [e]() noexcept { return e->next_timeout(); };
        state->inline_hooks = std::move(hooks);
      }
    }
    return state;
  } catch (const std::bad_alloc&) {
    return unexpected(Error::OutOfMemory);
  }
}

/// 面向 Typed Schema 的 SHM <-> UDP 桥接引擎（直接绑定 Typed Ipc Subscriber/Publisher，严格遵守 Schema 校验）
template <Mode M, WireSchema Schema>
class TypedVarEgressEngine {
  using T = typename Schema::message_type;
  static constexpr Mode kWireMode = Mode::FifoSpmc;

 public:
  using ShmSub = Subscriber<M, Schema, Transport::Ipc>;

  static Result<std::shared_ptr<TypedVarEgressEngine>> create(
      ShmSub shm_sub, const UdpConfig& udp_cfg, BothBackpressurePolicy bp_policy) {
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

    auto udp_ch = Channel<kWireMode, Schema, Transport::Udp>::connect(eff);
    if (!udp_ch) return unexpected(udp_ch.error());
    auto udp_pub = udp_ch->publisher();
    if (!udp_pub) return unexpected(udp_pub.error());
    udp_pub->set_auto_flush(false);

    try {
      return std::make_shared<TypedVarEgressEngine>(std::move(shm_sub), std::move(*udp_ch),
                                                    std::move(*udp_pub), bp_policy);
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  TypedVarEgressEngine(ShmSub shm_sub, Channel<kWireMode, Schema, Transport::Udp> udp_ch,
                       Publisher<kWireMode, Schema, Transport::Udp> udp_pub,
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
    for (int i = 0; i < 64; ++i) {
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

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return udp_ch_.local_endpoint(); }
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
  Channel<kWireMode, Schema, Transport::Udp> udp_ch_;
  Publisher<kWireMode, Schema, Transport::Udp> udp_pub_;
  BothBackpressurePolicy bp_policy_;
  std::optional<T> pending_{};
  std::atomic<std::uint64_t> forwarded_{0};
  std::atomic<std::uint64_t> dropped_remote_{0};
};

template <Mode M, WireSchema Schema>
class TypedVarIngressEngine {
  using T = typename Schema::message_type;
  static constexpr Mode kWireMode = Mode::FifoMpsc;

 public:
  using ShmPub = Publisher<M, Schema, Transport::Ipc>;

  static Result<std::shared_ptr<TypedVarIngressEngine>> create(
      ShmPub shm_pub, const UdpConfig& udp_cfg, BothBackpressurePolicy bp_policy) {
    UdpConfig eff = udp_cfg;
    eff.num_consumers = 1;
    auto udp_ch = Channel<kWireMode, Schema, Transport::Udp>::create(eff);
    if (!udp_ch) return unexpected(udp_ch.error());
    auto udp_sub = udp_ch->subscriber();
    if (!udp_sub) return unexpected(udp_sub.error());

    try {
      return std::make_shared<TypedVarIngressEngine>(std::move(shm_pub), std::move(*udp_ch),
                                                     std::move(*udp_sub), bp_policy);
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  TypedVarIngressEngine(ShmPub shm_pub, Channel<kWireMode, Schema, Transport::Udp> udp_ch,
                        Subscriber<kWireMode, Schema, Transport::Udp> udp_sub,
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
    for (int i = 0; i < 64; ++i) {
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

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return udp_ch_.local_endpoint(); }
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
  Channel<kWireMode, Schema, Transport::Udp> udp_ch_;
  Subscriber<kWireMode, Schema, Transport::Udp> udp_sub_;
  BothBackpressurePolicy bp_policy_;
  std::optional<T> pending_{};
  std::atomic<std::uint64_t> forwarded_{0};
  std::atomic<std::uint64_t> dropped_remote_{0};
};

template <Mode M, WireSchema Schema>
struct BothTypedChannelState {
  Channel<M, Schema, Transport::Ipc> shm_channel;
  std::string shm_name;
  BothDriveMode drive_mode = BothDriveMode::DedicatedThread;
  bool ingress = false;
  std::shared_ptr<TypedVarEgressEngine<M, Schema>> egress_engine{};
  std::shared_ptr<TypedVarIngressEngine<M, Schema>> ingress_engine{};
  std::shared_ptr<InlineBridgeHooks> inline_hooks{};
  BridgePump pump{};

  BothTypedChannelState(Channel<M, Schema, Transport::Ipc> ch, std::string name,
                        BothDriveMode mode, bool is_ingress) noexcept
      : shm_channel(std::move(ch)),
        shm_name(std::move(name)),
        drive_mode(mode),
        ingress(is_ingress) {}

  ~BothTypedChannelState() noexcept { pump.stop(); }
};

}  // namespace detail::both

// ─────────────────────────────────────────────────────────────────────────────
// 1. Channel<M, RawPayloadSchema, Transport::Both>
// ─────────────────────────────────────────────────────────────────────────────

template <Mode M>
class Channel<M, RawPayloadSchema, Transport::Both> {
 public:
  static Result<Channel> create(const BothConfig& config) {
    auto st = detail::both::create_both_var_channel<M, RawPayloadSchema>(config);
    if (!st) return unexpected(st.error());
    return Channel(std::move(*st));
  }

  Channel(Channel&&) noexcept = default;
  Channel& operator=(Channel&&) noexcept = default;
  Channel(const Channel&) = default;
  Channel& operator=(const Channel&) = default;

  [[nodiscard]] Result<Publisher<M, RawPayloadSchema, Transport::Both>> publisher() noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    auto p = state_->shm_channel.publisher();
    if (!p) return unexpected(p.error());
    return Publisher<M, RawPayloadSchema, Transport::Both>(std::move(*p), state_->inline_hooks);
  }

  [[nodiscard]] Result<Subscriber<M, RawPayloadSchema, Transport::Both>> subscriber() noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    auto s = state_->shm_channel.subscriber();
    if (!s) return unexpected(s.error());
    return Subscriber<M, RawPayloadSchema, Transport::Both>(
        std::move(*s), state_->inline_hooks,
        state_->ingress && state_->drive_mode == BothDriveMode::Inline);
  }

  bool progress() noexcept {
    if (!state_) return false;
    if (state_->egress_engine) return state_->egress_engine->step();
    if (state_->ingress_engine) return state_->ingress_engine->step();
    return false;
  }

  [[nodiscard]] std::string_view shm_name() const noexcept {
    return state_ ? std::string_view(state_->shm_name) : std::string_view{};
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    if (!state_) return {};
    if (state_->egress_engine) return state_->egress_engine->local_endpoint();
    if (state_->ingress_engine) return state_->ingress_engine->local_endpoint();
    return {};
  }
  [[nodiscard]] int native_handle() const noexcept {
    if (!state_) return -1;
    if (state_->egress_engine) return state_->egress_engine->native_handle();
    if (state_->ingress_engine) return state_->ingress_engine->native_handle();
    return -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    if (!state_) return std::chrono::nanoseconds::zero();
    if (state_->egress_engine) return state_->egress_engine->next_timeout();
    if (state_->ingress_engine) return state_->ingress_engine->next_timeout();
    return std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    if (!state_) return 0;
    if (state_->egress_engine) return state_->egress_engine->forwarded_messages();
    if (state_->ingress_engine) return state_->ingress_engine->forwarded_messages();
    return 0;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    if (!state_) return 0;
    if (state_->egress_engine) return state_->egress_engine->dropped_remote_messages();
    if (state_->ingress_engine) return state_->ingress_engine->dropped_remote_messages();
    return 0;
  }
  [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
    return state_ ? state_->shm_channel.connected_consumer_count() : 0u;
  }
  [[nodiscard]] std::size_t capacity() const noexcept {
    return state_ ? state_->shm_channel.capacity() : 0u;
  }
  [[nodiscard]] Profile profile() const noexcept {
    return state_ ? state_->shm_channel.profile() : Profile::Throughput;
  }
  [[nodiscard]] std::size_t publication_window() const noexcept {
    return state_ ? state_->shm_channel.publication_window() : 0u;
  }

 private:
  explicit Channel(
      std::shared_ptr<detail::both::BothVarChannelState<M, RawPayloadSchema>> state) noexcept
      : state_(std::move(state)) {}

  std::shared_ptr<detail::both::BothVarChannelState<M, RawPayloadSchema>> state_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. Channel<M, WireSchema, Transport::Both>
// ─────────────────────────────────────────────────────────────────────────────

template <Mode M, detail::WireSchema Schema>
class Channel<M, Schema, Transport::Both> {
 public:
  using T = typename Schema::message_type;

  static Result<Channel> create(const BothConfig& config) {
    Config shm_cfg = config.shm;
    if (!config.ingress && detail::both::is_fanout_mode<M>() &&
        config.drive_mode != BothDriveMode::ExternalBridge && shm_cfg.num_consumers < 2u) {
      shm_cfg.num_consumers = 2u;
    }
    auto shm_ch = Channel<M, Schema, Transport::Ipc>::create(shm_cfg);
    if (!shm_ch) return unexpected(shm_ch.error());

    try {
      auto state = std::make_shared<detail::both::BothTypedChannelState<M, Schema>>(
          std::move(*shm_ch), shm_cfg.name, config.drive_mode, config.ingress);

      if (config.drive_mode == BothDriveMode::ExternalBridge) {
        return Channel(std::move(state));
      }

      if (!config.ingress) {
        auto shm_sub = state->shm_channel.subscriber();
        if (!shm_sub) return unexpected(shm_sub.error());
        auto eng = detail::both::TypedVarEgressEngine<M, Schema>::create(
            std::move(*shm_sub), config.udp, config.backpressure);
        if (!eng) return unexpected(eng.error());
        state->egress_engine = std::move(*eng);
        auto e = state->egress_engine;
        if (config.drive_mode == BothDriveMode::DedicatedThread) {
          auto started = detail::both::BridgePump::start(
              [e]() noexcept { return e->step(); }, config.io_wait, config.io_thread_cpu);
          if (!started) return unexpected(started.error());
          state->pump = std::move(*started);
        } else {
          auto hooks = std::make_shared<detail::both::InlineBridgeHooks>();
          hooks->step_fn = [e]() noexcept { return e->step(); };
          hooks->fd_fn = [e]() noexcept { return e->native_handle(); };
          hooks->timeout_fn = [e]() noexcept { return e->next_timeout(); };
          state->inline_hooks = std::move(hooks);
        }
      } else {
        auto shm_pub = state->shm_channel.publisher();
        if (!shm_pub) return unexpected(shm_pub.error());
        auto eng = detail::both::TypedVarIngressEngine<M, Schema>::create(
            std::move(*shm_pub), config.udp, config.backpressure);
        if (!eng) return unexpected(eng.error());
        state->ingress_engine = std::move(*eng);
        auto e = state->ingress_engine;
        if (config.drive_mode == BothDriveMode::DedicatedThread) {
          auto started = detail::both::BridgePump::start(
              [e]() noexcept { return e->step(); }, config.io_wait, config.io_thread_cpu);
          if (!started) return unexpected(started.error());
          state->pump = std::move(*started);
        } else {
          auto hooks = std::make_shared<detail::both::InlineBridgeHooks>();
          hooks->step_fn = [e]() noexcept { return e->step(); };
          hooks->fd_fn = [e]() noexcept { return e->native_handle(); };
          hooks->timeout_fn = [e]() noexcept { return e->next_timeout(); };
          state->inline_hooks = std::move(hooks);
        }
      }
      return Channel(std::move(state));
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  Channel(Channel&&) noexcept = default;
  Channel& operator=(Channel&&) noexcept = default;
  Channel(const Channel&) = default;
  Channel& operator=(const Channel&) = default;

  [[nodiscard]] Result<Publisher<M, Schema, Transport::Both>> publisher() noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    auto p = state_->shm_channel.publisher();
    if (!p) return unexpected(p.error());
    return Publisher<M, Schema, Transport::Both>(std::move(*p), state_->inline_hooks);
  }

  [[nodiscard]] Result<Subscriber<M, Schema, Transport::Both>> subscriber() noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    auto s = state_->shm_channel.subscriber();
    if (!s) return unexpected(s.error());
    return Subscriber<M, Schema, Transport::Both>(
        std::move(*s), state_->inline_hooks,
        state_->ingress && state_->drive_mode == BothDriveMode::Inline);
  }

  bool progress() noexcept {
    if (!state_) return false;
    if (state_->egress_engine) return state_->egress_engine->step();
    if (state_->ingress_engine) return state_->ingress_engine->step();
    return false;
  }

  [[nodiscard]] std::string_view shm_name() const noexcept {
    return state_ ? std::string_view(state_->shm_name) : std::string_view{};
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    if (!state_) return {};
    if (state_->egress_engine) return state_->egress_engine->local_endpoint();
    if (state_->ingress_engine) return state_->ingress_engine->local_endpoint();
    return {};
  }
  [[nodiscard]] int native_handle() const noexcept {
    if (!state_) return -1;
    if (state_->egress_engine) return state_->egress_engine->native_handle();
    if (state_->ingress_engine) return state_->ingress_engine->native_handle();
    return -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    if (!state_) return std::chrono::nanoseconds::zero();
    if (state_->egress_engine) return state_->egress_engine->next_timeout();
    if (state_->ingress_engine) return state_->ingress_engine->next_timeout();
    return std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    if (!state_) return 0;
    if (state_->egress_engine) return state_->egress_engine->forwarded_messages();
    if (state_->ingress_engine) return state_->ingress_engine->forwarded_messages();
    return 0;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    if (!state_) return 0;
    if (state_->egress_engine) return state_->egress_engine->dropped_remote_messages();
    if (state_->ingress_engine) return state_->ingress_engine->dropped_remote_messages();
    return 0;
  }
  [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
    return state_ ? state_->shm_channel.connected_consumer_count() : 0u;
  }
  [[nodiscard]] std::size_t capacity() const noexcept {
    return state_ ? state_->shm_channel.capacity() : 0u;
  }
  [[nodiscard]] Profile profile() const noexcept {
    return state_ ? state_->shm_channel.profile() : Profile::Throughput;
  }
  [[nodiscard]] std::size_t publication_window() const noexcept {
    return state_ ? state_->shm_channel.publication_window() : 0u;
  }

 private:
  explicit Channel(std::shared_ptr<detail::both::BothTypedChannelState<M, Schema>> state) noexcept
      : state_(std::move(state)) {}

  std::shared_ptr<detail::both::BothTypedChannelState<M, Schema>> state_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// 3. FixedChannel<Topology, Schema, Slots, P, C, Transport::Both>
// ─────────────────────────────────────────────────────────────────────────────

template <FixedTopology Topology, detail::WireSchema Schema, std::size_t CapacitySlotCount,
          std::size_t ProducerCount, std::size_t ConsumerCount>
class FixedChannel<Topology, Schema, CapacitySlotCount, ProducerCount, ConsumerCount,
                   Transport::Both> {
  using ShmChan = FixedChannel<Topology, Schema, CapacitySlotCount, ProducerCount, ConsumerCount,
                               Transport::Ipc>;

 public:
  using SchemaType = Schema;
  using T = typename Schema::message_type;
  using Ring = typename ShmChan::Ring;
  using Publisher = typename ShmChan::Publisher;
  using Subscriber = typename ShmChan::Subscriber;

  static Result<FixedChannel> create(const BothConfig& config) {
    if (config.shm.name.empty()) return unexpected(Error::BadConfig);
    auto shm_ch = ShmChan::create(config.shm.name, config.shm.huge);
    if (!shm_ch) return unexpected(shm_ch.error());

    try {
      auto st = std::make_shared<State>(std::move(*shm_ch), config.shm.name, config.drive_mode,
                                        config.ingress);
      if (config.drive_mode == BothDriveMode::ExternalBridge) {
        return FixedChannel(std::move(st));
      }

      if (!config.ingress) {
        // Egress：占用最后一个 SHM consumer 索引（C >= 2 时 0..C-2 全部留给本机 Ipc::connect 进程）
        auto shm_sub = [&]() {
          if constexpr (ConsumerCount == 1) {
            return st->shm_channel.subscriber();
          } else {
            return st->shm_channel.subscriber(ConsumerCount - 1u);
          }
        }();
        if (!shm_sub) return unexpected(shm_sub.error());

        auto eng = detail::both::FixedEgressEngine<ShmChan>::create(
            std::move(*shm_sub), config.udp, config.backpressure);
        if (!eng) return unexpected(eng.error());
        st->egress_engine = std::move(*eng);
        if (config.drive_mode == BothDriveMode::DedicatedThread) {
          auto e = st->egress_engine;
          auto started = detail::both::BridgePump::start(
              [e]() noexcept { return e->step(); }, config.io_wait, config.io_thread_cpu);
          if (!started) return unexpected(started.error());
          st->pump = std::move(*started);
        }
      } else {
        auto shm_pub = [&]() {
          if constexpr (ProducerCount == 1) {
            return st->shm_channel.publisher();
          } else {
            return st->shm_channel.publisher(0);
          }
        }();
        if (!shm_pub) return unexpected(shm_pub.error());

        auto eng = detail::both::FixedIngressEngine<ShmChan>::create(
            std::move(*shm_pub), config.udp, config.backpressure);
        if (!eng) return unexpected(eng.error());
        st->ingress_engine = std::move(*eng);
        if (config.drive_mode == BothDriveMode::DedicatedThread) {
          auto e = st->ingress_engine;
          auto started = detail::both::BridgePump::start(
              [e]() noexcept { return e->step(); }, config.io_wait, config.io_thread_cpu);
          if (!started) return unexpected(started.error());
          st->pump = std::move(*started);
        }
      }
      return FixedChannel(std::move(st));
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  FixedChannel(FixedChannel&&) noexcept = default;
  FixedChannel& operator=(FixedChannel&&) noexcept = default;
  FixedChannel(const FixedChannel&) = default;
  FixedChannel& operator=(const FixedChannel&) = default;
  ~FixedChannel() noexcept = default;

  [[nodiscard]] Result<Publisher> publisher() noexcept requires(ProducerCount == 1) {
    if (!state_) return unexpected(Error::BadConfig);
    return state_->shm_channel.publisher();
  }
  [[nodiscard]] Result<Publisher> publisher(std::size_t index) noexcept requires(ProducerCount > 1) {
    if (!state_) return unexpected(Error::BadConfig);
    return state_->shm_channel.publisher(index);
  }

  [[nodiscard]] Result<Subscriber> subscriber() noexcept requires(ConsumerCount == 1) {
    if (!state_) return unexpected(Error::BadConfig);
    return state_->shm_channel.subscriber();
  }
  [[nodiscard]] Result<Subscriber> subscriber(std::size_t index) noexcept requires(ConsumerCount > 1) {
    if (!state_) return unexpected(Error::BadConfig);
    return state_->shm_channel.subscriber(index);
  }

  bool progress() noexcept {
    if (!state_) return false;
    if (state_->egress_engine) return state_->egress_engine->step();
    if (state_->ingress_engine) return state_->ingress_engine->step();
    return false;
  }

  [[nodiscard]] std::string_view shm_name() const noexcept {
    return state_ ? std::string_view(state_->shm_name) : std::string_view{};
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    if (!state_) return {};
    if (state_->egress_engine) return state_->egress_engine->local_endpoint();
    if (state_->ingress_engine) return state_->ingress_engine->local_endpoint();
    return {};
  }
  [[nodiscard]] int native_handle() const noexcept {
    if (!state_) return -1;
    if (state_->egress_engine) return state_->egress_engine->native_handle();
    if (state_->ingress_engine) return state_->ingress_engine->native_handle();
    return -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    if (!state_) return std::chrono::nanoseconds::zero();
    if (state_->egress_engine) return state_->egress_engine->next_timeout();
    if (state_->ingress_engine) return state_->ingress_engine->next_timeout();
    return std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    if (!state_) return 0;
    if (state_->egress_engine) return state_->egress_engine->forwarded_messages();
    if (state_->ingress_engine) return state_->ingress_engine->forwarded_messages();
    return 0;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    if (!state_) return 0;
    if (state_->egress_engine) return state_->egress_engine->dropped_remote_messages();
    if (state_->ingress_engine) return state_->ingress_engine->dropped_remote_messages();
    return 0;
  }

  static constexpr std::size_t payload_size() noexcept { return sizeof(T); }
  static constexpr std::size_t capacity_slots() noexcept { return CapacitySlotCount; }
  static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
  static constexpr std::size_t consumer_count() noexcept { return ConsumerCount; }

 private:
  struct State {
    ShmChan shm_channel;
    std::string shm_name;
    BothDriveMode drive_mode;
    bool ingress;
    std::shared_ptr<detail::both::FixedEgressEngine<ShmChan>> egress_engine{};
    std::shared_ptr<detail::both::FixedIngressEngine<ShmChan>> ingress_engine{};
    detail::both::BridgePump pump{};

    State(ShmChan ch, std::string name, BothDriveMode mode, bool is_ingress) noexcept
        : shm_channel(std::move(ch)),
          shm_name(std::move(name)),
          drive_mode(mode),
          ingress(is_ingress) {}

    ~State() noexcept { pump.stop(); }
  };

  explicit FixedChannel(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

  std::shared_ptr<State> state_{};
};

}  // namespace salias
