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

template <Mode M, class Schema>
struct BothVarChannelState {
  Channel<M, Schema, Transport::Ipc> shm_channel;
  std::string shm_name;
  BothDriveMode drive_mode = BothDriveMode::DedicatedThread;
  bool ingress = false;
  std::shared_ptr<BridgeState> engine{};
  std::shared_ptr<BridgeState> inline_engine() const noexcept {
    return drive_mode == BothDriveMode::Inline ? engine : nullptr;
  }
  BridgePump pump{};

  BothVarChannelState(Channel<M, Schema, Transport::Ipc> ch, std::string name,
                      BothDriveMode mode, bool is_ingress) noexcept
      : shm_channel(std::move(ch)),
        shm_name(std::move(name)),
        drive_mode(mode),
        ingress(is_ingress) {}

  ~BothVarChannelState() noexcept {
    pump.stop();
    if (ingress && drive_mode == BothDriveMode::DedicatedThread && engine) {
      engine->finish_ingress();
    }
  }
};

template <Mode M, class Schema>
Result<std::shared_ptr<BothVarChannelState<M, Schema>>> create_both_var_channel(
    const BothConfig& config) {
  Config shm_cfg = config.shm;
  // 让所有具名 SHM 写者在预留时就拒绝无法放入 UDP 环的帧，包括直接连接的 IPC 写者。
  if (std::same_as<Schema, RawPayloadSchema> &&
      config.drive_mode != BothDriveMode::ExternalBridge &&
      config.backpressure == BothBackpressurePolicy::StrictReliable) {
    auto ring_bytes = udp::normalize_ring_bytes(config.udp.ring_bytes);
    if (!ring_bytes) return unexpected(ring_bytes.error());
    const auto window = ipc_publication_window(shm_cfg);
    if (config.ingress) {
      if (*ring_bytes > window) return unexpected(Error::BadConfig);
    } else {
      if (shm_cfg.publication_window > *ring_bytes) return unexpected(Error::BadConfig);
      shm_cfg.publication_window = std::min(window, *ring_bytes);
    }
  }
  auto shm_ch = config.ingress ? Channel<M, Schema, Transport::Ipc>::create(shm_cfg)
                               : EgressAccess::create<M, Schema>(shm_cfg);
  if (!shm_ch) return unexpected(shm_ch.error());

  try {
    auto state = std::make_shared<BothVarChannelState<M, Schema>>(
        std::move(*shm_ch), shm_cfg.name, config.drive_mode, config.ingress);

    if (config.drive_mode == BothDriveMode::ExternalBridge) {
      return state;
    }

    if (!config.ingress) {
      auto shm_sub = EgressAccess::subscribe(state->shm_channel);
      if (!shm_sub) return unexpected(shm_sub.error());
      auto eng = VarEgressEngine<M, Schema>::create(
          std::move(*shm_sub), config.udp, state->shm_channel.publication_window(),
          config.backpressure);
      if (!eng) return unexpected(eng.error());
      state->engine = std::move(*eng);
    } else {
      auto shm_pub = state->shm_channel.publisher();
      if (!shm_pub) return unexpected(shm_pub.error());
      auto eng = VarIngressEngine<M, Schema>::create(
          std::move(*shm_pub), config.udp, config.backpressure);
      if (!eng) return unexpected(eng.error());
      state->engine = std::move(*eng);
    }
    if (config.drive_mode == BothDriveMode::DedicatedThread) {
      auto started = BridgePump::start(state->engine, config.io_wait, config.io_thread_cpu);
      if (!started) return unexpected(started.error());
      state->pump = std::move(*started);
    }
    return state;
  } catch (const std::bad_alloc&) {
    return unexpected(Error::OutOfMemory);
  }
}

}  // namespace detail::both

// ─────────────────────────────────────────────────────────────────────────────
// 1. Channel<M, Schema, Transport::Both>
// ─────────────────────────────────────────────────────────────────────────────
template <Mode M, class Schema>
  requires (std::same_as<Schema, RawPayloadSchema> || detail::WireSchema<Schema>)
class Channel<M, Schema, Transport::Both> : public detail::ChannelTypes<Schema> {
 public:
  static Result<Channel> create(const BothConfig& config) {
    auto st = detail::both::create_both_var_channel<M, Schema>(config);
    if (!st) return unexpected(st.error());
    return Channel(std::move(*st));
  }

  Channel(Channel&&) noexcept = default;
  Channel& operator=(Channel&&) noexcept = default;
  Channel(const Channel&) = default;
  Channel& operator=(const Channel&) = default;

  [[nodiscard]] Result<Publisher<M, Schema, Transport::Both>> publisher() noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    auto p = state_->shm_channel.publisher();
    if (!p) return unexpected(p.error());
    return Publisher<M, Schema, Transport::Both>(std::move(*p), state_->inline_engine());
  }

  [[nodiscard]] Result<Subscriber<M, Schema, Transport::Both>> subscriber() noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    auto s = state_->shm_channel.subscriber();
    if (!s) return unexpected(s.error());
    const bool background = state_->ingress && state_->drive_mode == BothDriveMode::DedicatedThread;
    return Subscriber<M, Schema, Transport::Both>(
        std::move(*s), state_->inline_engine(), state_->ingress, background ? state_->engine : nullptr);
  }

  [[nodiscard]] Result<bool> bridge_status() const noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    if (state_->engine) return state_->engine->bridge_status();
    return unexpected(Error::BadConfig);
  }
  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
    if (!state_) return 0;
    return state_->engine ? state_->engine->effective_mtu_bytes() : 0;
  }
  bool progress() noexcept {
    if (!state_ || state_->drive_mode != BothDriveMode::Inline) return false;
    if (state_->engine) return state_->engine->step();
    return false;
  }

  [[nodiscard]] std::string_view shm_name() const noexcept {
    return state_ ? std::string_view(state_->shm_name) : std::string_view{};
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    if (!state_) return {};
    if (state_->engine) return state_->engine->local_endpoint();
    return {};
  }
  [[nodiscard]] int native_handle() const noexcept {
    if (!state_) return -1;
    if (state_->engine) return state_->engine->native_handle();
    return -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    if (!state_ || state_->drive_mode != BothDriveMode::Inline) return {};
    if (state_->engine) return state_->engine->next_timeout();
    return std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    if (!state_) return 0;
    if (state_->engine) return state_->engine->forwarded_messages();
    return 0;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    if (!state_) return 0;
    if (state_->engine) return state_->engine->dropped_remote_messages();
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
  explicit Channel(std::shared_ptr<detail::both::BothVarChannelState<M, Schema>> state) noexcept
      : state_(std::move(state)) {}

  std::shared_ptr<detail::both::BothVarChannelState<M, Schema>> state_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. FixedChannel<Topology, Schema, Slots, P, C, Transport::Both>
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
    if (config.drive_mode == BothDriveMode::ExternalBridge) return unexpected(Error::BadConfig);
    const auto slot = config.ingress ? detail::FixedBridgeSlot::Ingress : detail::FixedBridgeSlot::Egress;
    auto shm_ch = ShmChan::create_reserved(config.shm.name, config.shm.huge, slot);
    if (!shm_ch) return unexpected(shm_ch.error());

    try {
      auto st = std::make_shared<State>(std::move(*shm_ch), config.shm.name, config.drive_mode);
      if (!config.ingress) {
        // Egress：占用最后一个 SHM consumer 索引（C >= 2 时 0..C-2 全部留给本机 Ipc::connect 进程）
        auto shm_sub = st->shm_channel.open_subscriber(ConsumerCount - 1, true);
        if (!shm_sub) return unexpected(shm_sub.error());

        auto eng = detail::both::FixedEgressEngine<ShmChan>::create(
            std::move(*shm_sub), config.udp, config.backpressure);
        if (!eng) return unexpected(eng.error());
        st->engine = std::move(*eng);
      } else {
        auto shm_pub = st->shm_channel.open_publisher(0, true);
        if (!shm_pub) return unexpected(shm_pub.error());

        auto eng = detail::both::FixedIngressEngine<ShmChan>::create(
            std::move(*shm_pub), config.udp, config.backpressure);
        if (!eng) return unexpected(eng.error());
        st->engine = std::move(*eng);
      }
      if (config.drive_mode == BothDriveMode::DedicatedThread) {
        auto started = detail::both::BridgePump::start(st->engine, config.io_wait, config.io_thread_cpu);
        if (!started) return unexpected(started.error());
        st->pump = std::move(*started);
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

  [[nodiscard]] Result<bool> bridge_status() const noexcept {
    if (!state_) return unexpected(Error::BadConfig);
    if (state_->engine) return state_->engine->bridge_status();
    return unexpected(Error::BadConfig);
  }
  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
    if (!state_) return 0;
    return state_->engine ? state_->engine->effective_mtu_bytes() : 0;
  }
  bool progress() noexcept {
    if (!state_ || state_->drive_mode != BothDriveMode::Inline) return false;
    if (state_->engine) return state_->engine->step();
    return false;
  }

  [[nodiscard]] std::string_view shm_name() const noexcept {
    return state_ ? std::string_view(state_->shm_name) : std::string_view{};
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    if (!state_) return {};
    if (state_->engine) return state_->engine->local_endpoint();
    return {};
  }
  [[nodiscard]] int native_handle() const noexcept {
    if (!state_) return -1;
    if (state_->engine) return state_->engine->native_handle();
    return -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    if (!state_ || state_->drive_mode != BothDriveMode::Inline) return {};
    if (state_->engine) return state_->engine->next_timeout();
    return std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    if (!state_) return 0;
    if (state_->engine) return state_->engine->forwarded_messages();
    return 0;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    if (!state_) return 0;
    if (state_->engine) return state_->engine->dropped_remote_messages();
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
    std::shared_ptr<detail::both::BridgeState> engine{};
    detail::both::BridgePump pump{};

    State(ShmChan ch, std::string name, BothDriveMode mode) noexcept
        : shm_channel(std::move(ch)),
          shm_name(std::move(name)),
          drive_mode(mode) {}

    ~State() noexcept { pump.stop(); }
  };

  explicit FixedChannel(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

  std::shared_ptr<State> state_{};
};

}  // namespace salias
