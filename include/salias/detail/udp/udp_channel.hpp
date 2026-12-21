/**
 * @file include/salias/detail/udp/udp_channel.hpp
 * @brief Channel 与 FixedChannel 的 Transport::Udp 偏特化（支持 SPSC / SPMC / MPSC / MPMC）。
 * @details - Channel<M, Schema, Transport::Udp>：复用 UdpVarTxRing / UdpVarRxRing 双映射变长帧滑窗；
 *          - FixedChannel<Topology, Schema, Slots, P, C, Transport::Udp>：使用紧密 stride=sizeof(T)
 *            的 UdpFixedTxRing / UdpFixedRxRing，接收侧 poll(handler) 直接以 const T& 原位零拷贝回调。
 */
#pragma once

#define SALIAS_DETAIL_UDP_CHANNEL_IN_PROGRESS 1

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/channel.hpp"
#include "salias/config.hpp"
#include "salias/detail/udp/udp_fixed_ring.hpp"
#include "salias/detail/udp/udp_publisher.hpp"
#include "salias/detail/udp/udp_subscriber.hpp"
#include "salias/error.hpp"
#include "salias/fixed_channel.hpp"
#include "salias/message.hpp"

namespace salias {

namespace detail::both {
template <class ShmFixedChannel>
class FixedEgressEngine;
}  // namespace detail::both

// ─────────────────────────────────────────────────────────────────────────────
// 1. Channel<M, Schema, Transport::Udp>
// ─────────────────────────────────────────────────────────────────────────────

template <Mode M>
class Channel<M, RawPayloadSchema, Transport::Udp> {
 public:
  static Result<Channel> create(const UdpConfig& config) {
    auto state =
        detail::udp::open_var_udp_channel(M, config, detail::kRawPayloadSchema, /*is_connect=*/false);
    if (!state) return unexpected(state.error());
    return Channel(std::move(*state));
  }

  static Result<Channel> connect(const UdpConfig& config) {
    auto state =
        detail::udp::open_var_udp_channel(M, config, detail::kRawPayloadSchema, /*is_connect=*/true);
    if (!state) return unexpected(state.error());
    return Channel(std::move(*state));
  }

  Channel(Channel&&) noexcept = default;
  Channel& operator=(Channel&&) noexcept = default;
  Channel(const Channel&) = default;
  Channel& operator=(const Channel&) = default;

  [[nodiscard]] Result<Publisher<M, RawPayloadSchema, Transport::Udp>> publisher(
      std::size_t index = ~std::size_t{0}) noexcept {
    auto binding = detail::udp::open_var_udp_publisher(state_, index);
    if (!binding) return unexpected(binding.error());
    return Publisher<M, RawPayloadSchema, Transport::Udp>(std::move(*binding));
  }

  [[nodiscard]] Result<Subscriber<M, RawPayloadSchema, Transport::Udp>> subscriber(
      std::size_t index = ~std::size_t{0}) noexcept {
    auto binding = detail::udp::open_var_udp_subscriber(state_, index);
    if (!binding) return unexpected(binding.error());
    return Subscriber<M, RawPayloadSchema, Transport::Udp>(std::move(*binding));
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return detail::udp::var_udp_local_endpoint(state_.get());
  }
  [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
    return detail::udp::var_udp_connected_consumers(state_.get());
  }
  [[nodiscard]] std::size_t capacity() const noexcept {
    return detail::udp::var_udp_capacity(state_.get());
  }
  [[nodiscard]] Profile profile() const noexcept {
    return detail::udp::var_udp_profile(state_.get());
  }
  [[nodiscard]] std::size_t publication_window() const noexcept {
    return detail::udp::var_udp_publication_window(state_.get());
  }

 private:
  static Result<Channel> open_with_schema(const UdpConfig& config, detail::SchemaDescriptor schema,
                                          bool is_connect) {
    auto state = detail::udp::open_var_udp_channel(M, config, schema, is_connect);
    if (!state) return unexpected(state.error());
    return Channel(std::move(*state));
  }

  explicit Channel(std::shared_ptr<detail::udp::UdpVarChannelImpl> state) noexcept
      : state_(std::move(state)) {}

  std::shared_ptr<detail::udp::UdpVarChannelImpl> state_{};

  template <Mode, class, Transport>
  friend class Channel;
};

template <Mode M, detail::WireSchema Schema>
class Channel<M, Schema, Transport::Udp> {
 public:
  using T = typename Schema::message_type;

  static Result<Channel> create(const UdpConfig& config) {
    auto raw = Channel<M, RawPayloadSchema, Transport::Udp>::open_with_schema(
        config, detail::schema_descriptor<Schema>(), /*is_connect=*/false);
    if (!raw) return unexpected(raw.error());
    return Channel(std::move(*raw));
  }

  static Result<Channel> connect(const UdpConfig& config) {
    auto raw = Channel<M, RawPayloadSchema, Transport::Udp>::open_with_schema(
        config, detail::schema_descriptor<Schema>(), /*is_connect=*/true);
    if (!raw) return unexpected(raw.error());
    return Channel(std::move(*raw));
  }

  Channel(Channel&&) noexcept = default;
  Channel& operator=(Channel&&) noexcept = default;
  Channel(const Channel&) = default;
  Channel& operator=(const Channel&) = default;

  [[nodiscard]] Result<Publisher<M, Schema, Transport::Udp>> publisher(
      std::size_t index = ~std::size_t{0}) noexcept {
    auto raw = channel_.publisher(index);
    if (!raw) return unexpected(raw.error());
    return Publisher<M, Schema, Transport::Udp>(std::move(*raw));
  }

  [[nodiscard]] Result<Subscriber<M, Schema, Transport::Udp>> subscriber(
      std::size_t index = ~std::size_t{0}) noexcept {
    auto raw = channel_.subscriber(index);
    if (!raw) return unexpected(raw.error());
    return Subscriber<M, Schema, Transport::Udp>(std::move(*raw));
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return channel_.local_endpoint();
  }
  [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
    return channel_.connected_consumer_count();
  }
  [[nodiscard]] std::size_t capacity() const noexcept { return channel_.capacity(); }
  [[nodiscard]] Profile profile() const noexcept { return channel_.profile(); }
  [[nodiscard]] std::size_t publication_window() const noexcept {
    return channel_.publication_window();
  }

 private:
  explicit Channel(Channel<M, RawPayloadSchema, Transport::Udp> channel) noexcept
      : channel_(std::move(channel)) {}

  Channel<M, RawPayloadSchema, Transport::Udp> channel_;
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. FixedChannel<Topology, Schema, CapacitySlotCount, P, C, Transport::Udp>
// ─────────────────────────────────────────────────────────────────────────────

namespace detail::udp {

template <class TxRingType>
class UdpFixedPublishClaim {
 public:
  UdpFixedPublishClaim(UdpFixedPublishClaim&& other) noexcept
      : owner_(std::exchange(other.owner_, nullptr)),
        payload_(std::exchange(other.payload_, {})) {}

  UdpFixedPublishClaim& operator=(UdpFixedPublishClaim&& other) noexcept {
    if (this != &other) {
      assert(owner_ == nullptr && "UdpFixedPublishClaim move assignment overwrites uncommitted claim");
      owner_ = std::exchange(other.owner_, nullptr);
      payload_ = std::exchange(other.payload_, {});
    }
    return *this;
  }

  UdpFixedPublishClaim(const UdpFixedPublishClaim&) = delete;
  UdpFixedPublishClaim& operator=(const UdpFixedPublishClaim&) = delete;
  ~UdpFixedPublishClaim() noexcept = default;

  [[nodiscard]] std::span<std::byte> payload() noexcept {
    return owner_ ? payload_ : std::span<std::byte>{};
  }

 private:
  UdpFixedPublishClaim(const UdpFixedTxImpl* owner, std::span<std::byte> payload) noexcept
      : owner_(owner), payload_(payload) {}

  const UdpFixedTxImpl* owner_ = nullptr;
  std::span<std::byte> payload_{};

  template <class, WireSchema>
  friend class UdpFixedPublisher;
};

template <class TxRingType, WireSchema Schema>
class UdpFixedPublisher {
 public:
  using T = typename Schema::message_type;
  using Claim = UdpFixedPublishClaim<TxRingType>;

  UdpFixedPublisher(UdpFixedPublisher&& other) noexcept
      : state_(std::move(other.state_)), auto_flush_(other.auto_flush_) {}
  UdpFixedPublisher& operator=(UdpFixedPublisher&& other) noexcept {
    if (this != &other) {
      state_ = std::move(other.state_);
      auto_flush_ = other.auto_flush_;
    }
    return *this;
  }
  UdpFixedPublisher(const UdpFixedPublisher&) = delete;
  UdpFixedPublisher& operator=(const UdpFixedPublisher&) = delete;
  ~UdpFixedPublisher() noexcept = default;

  template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
  Result<void> send(U&& value) noexcept {
    if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
    const Error sticky = fixed_udp_tx_sticky_error(state_->tx.get());
    if (sticky != Error::Ok) return unexpected(sticky);

    auto pushed = state_->ring.try_push(detail::as_bytes(value));
    if (!pushed && pushed.error() == ring::FastRingError::BackPressured) {
      auto stepped = step_fixed_udp_tx(state_->tx.get(), true);
      if (!stepped) return unexpected(stepped.error());
      pushed = state_->ring.try_push(detail::as_bytes(value));
    }
    if (!pushed) return unexpected(map_udp_ring_error(pushed.error()));
    if (auto_flush_ || state_->ring.unsent_slots() * sizeof(T) >= state_->max_payload_bytes) {
      return step_fixed_udp_tx(state_->tx.get(), true, true);
    }
    return {};
  }

  template <class Writer>
    requires requires(Writer& write) {
      { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
  [[nodiscard]] Result<void> try_publish(Writer&& write) noexcept {
    if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
    if constexpr (std::is_pointer_v<std::remove_reference_t<Writer>>) {
      if (!write) return unexpected(Error::BadConfig);
    }
    auto claim = try_claim();
    if (!claim) return unexpected(claim.error());
    write(claim->payload());
    return commit(std::move(*claim));
  }

  [[nodiscard]] Result<Claim> try_claim() noexcept {
    if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
    const Error sticky = fixed_udp_tx_sticky_error(state_->tx.get());
    if (sticky != Error::Ok) return unexpected(sticky);

    auto claimed = state_->ring.try_claim();
    if (!claimed && claimed.error() == ring::FastRingError::BackPressured) {
      auto stepped = step_fixed_udp_tx(state_->tx.get(), true);
      if (!stepped) return unexpected(stepped.error());
      claimed = state_->ring.try_claim();
    }
    if (!claimed) return unexpected(map_udp_ring_error(claimed.error()));
    return Claim(state_->tx.get(), *claimed);
  }

  Result<void> commit(Claim&& claim) noexcept {
    if (!state_ || !state_->tx || claim.owner_ != state_->tx.get()) {
      return unexpected(Error::BadConfig);
    }
    auto committed = state_->ring.commit();
    if (!committed) return unexpected(map_udp_ring_error(committed.error()));
    claim.owner_ = nullptr;
    claim.payload_ = {};

    if (auto_flush_ || state_->ring.unsent_slots() * sizeof(T) >= state_->max_payload_bytes) {
      return step_fixed_udp_tx(state_->tx.get(), true, true);
    }
    return {};
  }

  Result<void> progress() noexcept {
    if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
    return step_fixed_udp_tx(state_->tx.get(), true);
  }

  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
    return state_ ? fixed_udp_tx_mtu(state_->tx.get()) : 0;
  }
  [[nodiscard]] bool is_ready() const noexcept {
    return state_ && fixed_udp_tx_ready(state_->tx.get());
  }
  void set_auto_flush(bool enabled) noexcept { auto_flush_ = enabled; }
  [[nodiscard]] bool auto_flush() const noexcept { return auto_flush_; }
  [[nodiscard]] int native_handle() const noexcept {
    return (state_ && state_->tx) ? fixed_udp_tx_native_handle(state_->tx.get()) : -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return (state_ && state_->tx) ? fixed_udp_tx_next_timeout(state_->tx.get())
                                  : std::chrono::nanoseconds::zero();
  }
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
    return fixed_udp_tx_wait_ready(state_->tx.get(), timeout);
  }

 private:
  template <class> friend class ::salias::detail::both::FixedEgressEngine;
  struct State {
    TxRingType ring{};
    std::shared_ptr<UdpFixedTxImpl> tx{};
    std::size_t max_payload_bytes = 1448;
  };

  UdpFixedPublisher(std::unique_ptr<State> state, Profile profile) noexcept
      : state_(std::move(state)), auto_flush_(profile == Profile::LowLatency) {}

  std::unique_ptr<State> state_{};
  bool auto_flush_ = false;

  template <FixedTopology, WireSchema, std::size_t, std::size_t, std::size_t, Transport>
  friend class ::salias::FixedChannel;
};

template <class RxRingType, WireSchema Schema, std::size_t ProducerCount>
class UdpFixedSubscriber {
  static constexpr bool kSingleProducer = (ProducerCount == 1);
  static constexpr std::uint32_t kLaneBatch = 32;

 public:
  using T = typename Schema::message_type;

  UdpFixedSubscriber(UdpFixedSubscriber&&) noexcept = default;
  UdpFixedSubscriber& operator=(UdpFixedSubscriber&&) noexcept = default;
  UdpFixedSubscriber(const UdpFixedSubscriber&) = delete;
  UdpFixedSubscriber& operator=(const UdpFixedSubscriber&) = delete;
  ~UdpFixedSubscriber() noexcept = default;

  Result<std::optional<T>> try_recv_copy() noexcept {
    if (!state_ || !state_->rx) return unexpected(Error::BadConfig);
    if (auto pumped = pump_fixed_udp_rx(state_->rx.get()); !pumped) {
      return unexpected(pumped.error());
    }
    const Error sticky = fixed_udp_rx_sticky_error(state_->rx.get());
    if (sticky != Error::Ok) return unexpected(sticky);

    if constexpr (kSingleProducer) {
      const std::byte* ptr = state_->lanes[0].peek_slot();
      if (!ptr) return std::optional<T>{};
      const T val = detail::copy_from_bytes<T>(std::span<const std::byte>(ptr, sizeof(T)));
      state_->lanes[0].release_slot();
      maybe_send_sparse_sm(0);
      return std::optional<T>{val};
    } else {
      for (std::size_t step = 0; step < ProducerCount; ++step) {
        const std::size_t idx = (rr_cursor_ + step) % ProducerCount;
        const std::byte* ptr = state_->lanes[idx].peek_slot();
        if (ptr) {
          const T val = detail::copy_from_bytes<T>(std::span<const std::byte>(ptr, sizeof(T)));
          state_->lanes[idx].release_slot();
          maybe_send_sparse_sm(idx);
          rr_cursor_ = (idx + 1) % ProducerCount;
          return std::optional<T>{val};
        }
      }
      return std::optional<T>{};
    }
  }

  /// 原位零拷贝内联轮询：环槽已按 max(64, alignof(T)) 严格对齐，直接向 handler 交付 const T& 引用！
  template <std::uint32_t Chunk = 32, std::uint32_t MaxMessages = Chunk, class Handler>
    requires(Chunk > 0 && MaxMessages > 0 && requires(Handler& handle, const T& value) {
      { handle(value) } noexcept;
    })
  std::size_t poll(Handler&& handler) noexcept {
    if (!state_ || !state_->rx) return 0;
    if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
      if (!handler) return 0;
    }

    if (!pump_fixed_udp_rx(state_->rx.get())) return 0;

    std::uint32_t received = 0;
    if constexpr (kSingleProducer) {
      auto& ring = state_->lanes[0];
      while (received < MaxMessages) {
        const std::uint32_t end = received + std::min(Chunk, MaxMessages - received);
        const std::uint32_t start = received;
        while (received < end) {
          const std::byte* slot = ring.peek_slot();
          if (!slot) break;
          handler(*std::launder(reinterpret_cast<const T*>(slot)));
          ring.release_slot();
          ++received;
        }
        if (received != start) maybe_send_sparse_sm(0);
        if (received < end) break;
      }
    } else {
      std::size_t empty_lanes = 0;
      while (received < MaxMessages && empty_lanes < ProducerCount) {
        const std::size_t idx = rr_cursor_;
        auto& ring = state_->lanes[idx];
        const std::uint32_t burst_limit =
            std::min<std::uint32_t>({Chunk, kLaneBatch, MaxMessages - received});
        std::uint32_t burst = 0;
        while (burst < burst_limit) {
          const std::byte* slot = ring.peek_slot();
          if (!slot) break;
          handler(*std::launder(reinterpret_cast<const T*>(slot)));
          ring.release_slot();
          ++burst;
        }
        if (burst > 0) {
          maybe_send_sparse_sm(idx);
          received += burst;
          empty_lanes = 0;
          if (burst == burst_limit) {
            rr_cursor_ = (idx + 1) % ProducerCount;
          }
        } else {
          ++empty_lanes;
          rr_cursor_ = (idx + 1) % ProducerCount;
        }
      }
    }
    return received;
  }

  Result<void> progress() noexcept {
    if (!state_ || !state_->rx) return unexpected(Error::BadConfig);
    if (auto r = pump_fixed_udp_rx(state_->rx.get()); !r) return unexpected(r.error());
    const Error sticky = fixed_udp_rx_sticky_error(state_->rx.get());
    if (sticky != Error::Ok) return unexpected(sticky);
    return {};
  }

  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
    return state_ ? fixed_udp_rx_mtu(state_->rx.get()) : 0;
  }
  [[nodiscard]] bool is_ready() const noexcept {
    return state_ && fixed_udp_rx_ready(state_->rx.get());
  }
  [[nodiscard]] int native_handle() const noexcept {
    return (state_ && state_->rx) ? fixed_udp_rx_native_handle(state_->rx.get()) : -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return (state_ && state_->rx) ? fixed_udp_rx_next_timeout(state_->rx.get())
                                  : std::chrono::nanoseconds::zero();
  }
  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    if (!state_ || !state_->rx) return unexpected(Error::BadConfig);
    return fixed_udp_rx_wait_ready(state_->rx.get(), timeout);
  }

 private:
  struct State {
    std::array<RxRingType, ProducerCount> lanes{};
    std::array<std::uint64_t, ProducerCount> last_sm_slot{};
    std::shared_ptr<UdpFixedRxImpl> rx{};
    std::size_t sm_threshold_slots = 1;
  };

  explicit UdpFixedSubscriber(std::unique_ptr<State> state) noexcept : state_(std::move(state)) {}

  void maybe_send_sparse_sm(std::size_t idx) noexcept {
    const std::uint64_t consumed = state_->lanes[idx].consumed_head();
    if (consumed - state_->last_sm_slot[idx] >= state_->sm_threshold_slots) {
      state_->last_sm_slot[idx] = consumed;
      notify_fixed_udp_rx_consumed(state_->rx.get(), idx, consumed);
    }
  }

  std::unique_ptr<State> state_{};
  std::size_t rr_cursor_ = 0;

  template <FixedTopology, WireSchema, std::size_t, std::size_t, std::size_t, Transport>
  friend class ::salias::FixedChannel;
};

}  // namespace detail::udp

template <FixedTopology Topology, detail::WireSchema Schema, std::size_t CapacitySlotCount,
          std::size_t ProducerCount, std::size_t ConsumerCount>
class FixedChannel<Topology, Schema, CapacitySlotCount, ProducerCount, ConsumerCount,
                   Transport::Udp> {
  static_assert(Topology != FixedTopology::Spsc || (ProducerCount == 1 && ConsumerCount == 1),
                "Fixed Spsc topology requires one producer and one consumer");
  static_assert(Topology != FixedTopology::Mpsc || ConsumerCount == 1,
                "Fixed Mpsc topology requires one consumer");
  static_assert(Topology != FixedTopology::Spmc || ProducerCount == 1,
                "Fixed Spmc topology requires one producer");
  static_assert(ProducerCount > 0 && ConsumerCount > 0);
  static_assert(std::has_single_bit(CapacitySlotCount),
                "CapacitySlotCount must be a power of two");

 public:
  using SchemaType = Schema;
  using T = typename Schema::message_type;
  using TxRing = detail::udp::UdpFixedTxRing<sizeof(T), CapacitySlotCount, alignof(T)>;
  using RxRing = detail::udp::UdpFixedRxRing<sizeof(T), CapacitySlotCount, alignof(T)>;
  using Ring = TxRing;
  using Claim = detail::udp::UdpFixedPublishClaim<TxRing>;
  using Publisher = detail::udp::UdpFixedPublisher<TxRing, Schema>;
  using Subscriber = detail::udp::UdpFixedSubscriber<RxRing, Schema, ProducerCount>;

  FixedChannel(FixedChannel&&) noexcept = default;
  FixedChannel& operator=(FixedChannel&&) noexcept = default;
  FixedChannel(const FixedChannel&) = default;
  FixedChannel& operator=(const FixedChannel&) = default;
  ~FixedChannel() noexcept = default;

  static Result<FixedChannel> create(const UdpConfig& config) {
    auto state = detail::udp::open_fixed_udp_channel(
        static_cast<std::uint8_t>(Topology), config, detail::schema_descriptor<Schema>(),
        CapacitySlotCount, ProducerCount, ConsumerCount, /*is_connect=*/false);
    if (!state) return unexpected(state.error());
    return FixedChannel(std::move(*state));
  }

  static Result<FixedChannel> connect(const UdpConfig& config) {
    auto state = detail::udp::open_fixed_udp_channel(
        static_cast<std::uint8_t>(Topology), config, detail::schema_descriptor<Schema>(),
        CapacitySlotCount, ProducerCount, ConsumerCount, /*is_connect=*/true);
    if (!state) return unexpected(state.error());
    return FixedChannel(std::move(*state));
  }

  [[nodiscard]] Result<Publisher> publisher() noexcept requires(ProducerCount == 1) {
    return open_publisher(0);
  }
  [[nodiscard]] Result<Publisher> publisher(std::size_t index) noexcept requires(ProducerCount > 1) {
    return open_publisher(index);
  }

  [[nodiscard]] Result<Subscriber> subscriber() noexcept requires(ConsumerCount == 1) {
    return open_subscriber(0);
  }
  [[nodiscard]] Result<Subscriber> subscriber(std::size_t index) noexcept requires(ConsumerCount > 1) {
    return open_subscriber(index);
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return detail::udp::fixed_udp_local_endpoint(state_.get());
  }
  [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
    return detail::udp::fixed_udp_connected_consumers(state_.get());
  }

  static constexpr std::size_t payload_size() noexcept { return sizeof(T); }
  static constexpr std::size_t capacity_slots() noexcept { return CapacitySlotCount; }
  static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
  static constexpr std::size_t consumer_count() noexcept { return ConsumerCount; }

 private:
  template <class>
  friend class detail::both::FixedEgressEngine;

  explicit FixedChannel(std::shared_ptr<detail::udp::UdpFixedChannelImpl> state) noexcept
      : state_(std::move(state)) {}

  Result<Publisher> open_publisher(std::size_t index, bool strict_bridge = false) noexcept {
    if (!state_ || index >= ProducerCount) return unexpected(Error::BadConfig);
    try {
      auto pub_state = std::make_unique<typename Publisher::State>();
      auto tx = detail::udp::open_fixed_udp_publisher(
          state_, index, detail::udp::make_fixed_tx_ops(&pub_state->ring), strict_bridge);
      if (!tx) return unexpected(tx.error());
      pub_state->max_payload_bytes = detail::udp::fixed_udp_tx_payload(tx->get());
      pub_state->tx = std::move(*tx);
      return Publisher(std::move(pub_state), detail::udp::fixed_udp_profile(state_.get()));
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  Result<Subscriber> open_subscriber(std::size_t index) noexcept {
    if (!state_ || index >= ConsumerCount) return unexpected(Error::BadConfig);
    try {
      auto sub_state = std::make_unique<typename Subscriber::State>();
      sub_state->sm_threshold_slots = std::max<std::size_t>(1u, CapacitySlotCount / 4u);
      std::array<detail::udp::FixedRxLaneOps, ProducerCount> ops{};
      for (std::size_t p = 0; p < ProducerCount; ++p) {
        ops[p] = detail::udp::make_fixed_rx_lane_ops(&sub_state->lanes[p]);
      }
      auto rx = detail::udp::open_fixed_udp_subscriber(state_, index, ops);
      if (!rx) return unexpected(rx.error());
      sub_state->rx = std::move(*rx);
      return Subscriber(std::move(sub_state));
    } catch (const std::bad_alloc&) {
      return unexpected(Error::OutOfMemory);
    }
  }

  std::shared_ptr<detail::udp::UdpFixedChannelImpl> state_{};
};

}  // namespace salias

#undef SALIAS_DETAIL_UDP_CHANNEL_IN_PROGRESS
