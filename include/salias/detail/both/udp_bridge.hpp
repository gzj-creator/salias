/**
 * @file include/salias/detail/both/udp_bridge.hpp
 * @brief Transport::Both 的 SHM 与 UDP 桥接引擎、后台泵与独立 ExternalBridge 接口。
 * @details 桥接引擎由以下方式驱动：
 *          - DedicatedThread：内部由 src/both/bridge_runner.cpp 驱动绑核 std::jthread（业务写线程 0 syscall）；
 *          - Inline：无后台线程，由调用方在业务循环或事件循环调用 progress() 内联推进同一 step()；
 *          - ExternalBridge：业务进程纯 Ipc 运行，独立进程通过 UdpEgressBridge / UdpIngressBridge 挂载具名 SHM。
 *          StrictReliable 对暂时满窗的帧保序重试，LocalPriority 允许跳过并计数。
 */
#pragma once

#define SALIAS_DETAIL_BOTH_BRIDGE_IN_PROGRESS 1

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "salias/channel.hpp"
#include "salias/detail/both/both_publisher.hpp"
#include "salias/config.hpp"
#include "salias/detail/common/expected.hpp"
#include "salias/detail/udp/udp_channel.hpp"
#include "salias/error.hpp"
#include "salias/fixed_channel.hpp"
#include "salias/message.hpp"

#undef SALIAS_DETAIL_BOTH_BRIDGE_IN_PROGRESS

namespace salias::detail::both {

inline constexpr std::size_t kMaxStepBatch = 64;
inline constexpr std::size_t kIngressLaneBatch = 16;

/// 非模板不透明后台 I/O 泵运行器（所有 OS 线程绑核与 cpu_relax 封装在 src/both/bridge_runner.cpp）
class BridgePump {
 public:
  BridgePump() noexcept;
  ~BridgePump() noexcept;
  BridgePump(BridgePump&&) noexcept;
  BridgePump& operator=(BridgePump&&) noexcept;
  BridgePump(const BridgePump&) = delete;
  BridgePump& operator=(const BridgePump&) = delete;

  static Result<BridgePump> start(std::shared_ptr<BridgeState> engine, IoWaitPolicy wait_policy,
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

// 具名 IPC 保持原 Mode。保留槽在发布 ready 之前标记，仅桥接入口可领取。
struct EgressAccess {
  template <Mode M, class Schema>
  static Result<Channel<M, Schema>> create(const Config& config) {
    auto raw = Channel<M>::create_with_schema(config, channel_schema<Schema>(), true);
    if (!raw) return unexpected(raw.error());
    return Channel<M, Schema>(std::move(*raw));
  }

  template <Mode M, class Schema>
  static Result<Subscriber<M, Schema>> subscribe(Channel<M, Schema>& ch) {
    if constexpr (std::same_as<Schema, RawPayloadSchema>) {
      return ch.open_subscriber(true);
    } else {
      auto raw = ch.channel_.open_subscriber(true);
      if (!raw) return unexpected(raw.error());
      return Subscriber<M, Schema>(std::move(*raw));
    }
  }
};

inline UdpConfig egress_config(const UdpConfig& udp_cfg) {
  UdpConfig eff = udp_cfg;
  eff.num_producers = 1;
  eff.producer_id = 0;
  if (eff.num_consumers < 2) {
    eff.num_consumers = eff.fanout == UdpFanout::Unicast && eff.unicast_peers.empty() ? 1 : 64;
  }
  return eff;
}

template <Mode M, class Schema>
class VarEgressEngine : public BridgeState {
 public:
  using ShmSub = Subscriber<M, Schema, Transport::Ipc>;

  static Result<std::shared_ptr<VarEgressEngine>> create(
      ShmSub shm_sub, const UdpConfig& udp_cfg, std::size_t publication_window,
      BothBackpressurePolicy bp_policy) {
    constexpr auto schema = channel_schema<Schema>();
    const auto eff = egress_config(udp_cfg);
    const bool multi_remote = eff.num_consumers > 1;
    const Mode wire_mode = multi_remote ? Mode::FifoSpmc : Mode::FifoSpsc;
    auto udp_state =
        detail::udp::open_var_udp_channel(wire_mode, eff, schema, /*is_connect=*/true);
    if (!udp_state) return unexpected(udp_state.error());
    const auto maximum_frame = schema.typed ? udp::var_frame_bytes(schema.payload_size, false)
                                            : publication_window & ~(udp::kVarFrameAlign - 1u);
    const auto required = bp_policy == BothBackpressurePolicy::StrictReliable ? maximum_frame : 0;
    auto pub_bind = udp::open_var_udp_publisher(*udp_state, 0, required);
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
      : BridgeState(bp_policy, true),
        shm_sub_(std::move(shm_sub)),
        udp_ch_(std::move(udp_ch)),
        udp_tx_(std::move(pub_bind.handle)),
        udp_ring_(pub_bind.ring) {}

 private:
  bool drive() noexcept override {
    if (failed() && !drain_local_on_error()) return false;
    if (!failed()) {
      auto control = udp::step_var_udp_tx(udp_tx_.get(), false);
      if (!can_read_local(control, udp::var_udp_tx_ready(udp_tx_.get()))) return false;
    }

    auto& reader = raw_reader();
    bool did_work = false;
    for (std::size_t i = 0; i < kMaxStepBatch; ++i) {
      if (!pending_) pending_ = reader.try_recv();
      const auto& message = pending_;
      if (!message) break;
      const auto deadline = message->expires_at_monotonic_ns;
      const auto now = deadline ? udp::udp_monotonic_now_ns() : 0;
      if (!deadline || now < deadline) {
        std::optional<std::uint64_t> ttl;
        if constexpr (std::same_as<Schema, RawPayloadSchema>) {
          if (deadline) ttl = deadline - now;
        } else if (message->payload.size() != sizeof(typename Schema::message_type)) {
          fail(Error::PayloadSizeMismatch);
          break;
        }
        // 严格背压时保持 SHM 读位置，下次先重试同一条消息。
        if (!stage(message->payload, ttl)) break;
      }
      reader.consume(*message);
      pending_.reset();
      did_work = true;
    }
    if (did_work) reader.flush_batch();
    if (failed() || !udp_ring_->unsent_bytes()) return did_work;
    auto flushed = udp::step_var_udp_tx(udp_tx_.get(), true, udp::ControlPoll::AlreadyPolled);
    if (!flushed) return fail(flushed.error());
    return did_work;
  }

  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept override {
    return udp::var_udp_tx_mtu(udp_tx_.get());
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept override {
    return detail::udp::var_udp_local_endpoint(udp_ch_.get());
  }
  [[nodiscard]] int native_handle() const noexcept override {
    return detail::udp::var_udp_tx_native_handle(udp_tx_.get());
  }
  [[nodiscard]] std::chrono::nanoseconds timeout_impl() const noexcept override {
    return detail::udp::var_udp_tx_next_timeout(udp_tx_.get());
  }

  Subscriber<M, RawPayloadSchema>& raw_reader() noexcept {
    if constexpr (std::same_as<Schema, RawPayloadSchema>) return shm_sub_;
    else return shm_sub_.subscriber_;
  }

  bool stage(std::span<const std::byte> payload, std::optional<std::uint64_t> ttl) noexcept {
    if (failed()) return finish_frame(Error::SessionLost);
    const auto result = udp_ring_->try_push(payload, ttl);
    return finish_frame(result ? Error::Ok : udp::map_udp_publish_error(result.error()));
  }

  ShmSub shm_sub_;
  std::shared_ptr<detail::udp::UdpVarChannelImpl> udp_ch_;
  std::shared_ptr<detail::udp::UdpVarTxImpl> udp_tx_;
  detail::udp::UdpVarTxRing* udp_ring_ = nullptr;
  std::optional<Message> pending_{};
};

template <Mode M, class Schema>
class VarIngressEngine : public BridgeState {
 public:
  using ShmPub = Publisher<M, Schema, Transport::Ipc>;

  static Result<std::shared_ptr<VarIngressEngine>> create(
      ShmPub shm_pub, const UdpConfig& udp_cfg, BothBackpressurePolicy bp_policy) {
    constexpr auto schema = channel_schema<Schema>();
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
      : BridgeState(bp_policy, false),
        shm_pub_(std::move(shm_pub)),
        udp_ch_(std::move(udp_ch)),
        udp_rx_(std::move(rx_bind.handle)),
        lanes_(rx_bind.lanes),
        last_sm_pos_(rx_bind.last_sm_pos),
        sm_threshold_(rx_bind.sm_threshold_bytes) {}

 private:
  bool drive() noexcept override {
    if (failed()) return false;
    auto pumped = udp::pump_var_udp_rx(udp_rx_.get());
    if (!pumped) return fail(pumped.error());
    if (!admitted(udp::var_udp_rx_ready(udp_rx_.get()))) return false;
    // 已借用但因 SHM 背压挂起的帧不会再计入接收环的可读前缀。
    const std::uint64_t now_ns = (!*pumped && pending_ && pending_->expires_at_monotonic_ns)
                                     ? udp::udp_monotonic_now_ns() : *pumped;
    std::size_t count = 0;
    std::size_t empty = 0;
    const auto lane_limit = lanes_.size() == 1 ? kMaxStepBatch : kIngressLaneBatch;
    while (count < kMaxStepBatch && empty < lanes_.size()) {
      const auto idx = rr_;
      auto& lane = lanes_[idx];
      if (++rr_ == lanes_.size()) rr_ = 0;
      if constexpr (std::same_as<Schema, RawPayloadSchema>) {
        const auto limit = std::min(kMaxStepBatch - count, lane_limit);
        const auto frames = pending_ ? 0 : lane.peek_plain_batch(std::span(batch_).first(limit));
        if (frames) {
          const auto sent = shm_pub_.send_batch(std::span(batch_).first(frames));
          // 部分成功只确认已写入的前缀。整批失败时仅 LocalPriority 允许跳过。
          const auto consumed = sent.value_or(frames);
          if (!finish_frame(sent ? Error::Ok : sent.error(), consumed)) {
            rr_ = idx;
            break;
          }
          lane.consume_plain_batch(batch_.front().size(), consumed);
          maybe_sm(idx);
          count += consumed;
          empty = 0;
          continue;
        }
      }

      if (!pending_) {
        const auto before = lane.consumed_head();
        pending_ = lane.try_read(now_ns);
        if (lane.consumed_head() != before) maybe_sm(idx);
      }
      if (!pending_) {
        ++empty;
        continue;
      }
      const auto deadline = pending_->expires_at_monotonic_ns;
      if (!deadline || now_ns < deadline) {
        auto sent = publish(*pending_, now_ns);
        if (!finish_frame(sent ? Error::Ok : sent.error())) {
          rr_ = idx;
          break;
        }
      }
      lane.release_message(*pending_);
      maybe_sm(idx);
      pending_.reset();
      ++count;
      empty = 0;
    }
    return count != 0;
  }

  [[nodiscard]] EndpointAddress local_endpoint() const noexcept override {
    return detail::udp::var_udp_local_endpoint(udp_ch_.get());
  }
  [[nodiscard]] int native_handle() const noexcept override {
    return detail::udp::var_udp_rx_native_handle(udp_rx_.get());
  }
  [[nodiscard]] std::chrono::nanoseconds timeout_impl() const noexcept override {
    return detail::udp::var_udp_rx_next_timeout(udp_rx_.get());
  }
  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept override {
    return udp::var_udp_rx_mtu(udp_rx_.get());
  }

  Result<void> publish(const Message& msg, std::uint64_t now_ns) noexcept {
    if constexpr (std::same_as<Schema, RawPayloadSchema>) {
      if (!msg.expires_at_monotonic_ns) return shm_pub_.send(msg.payload);
      return shm_pub_.send_for(msg.payload,
                               std::chrono::nanoseconds(msg.expires_at_monotonic_ns - now_ns));
    } else {
      using T = typename Schema::message_type;
      if (msg.payload.size() != sizeof(T)) return unexpected(Error::PayloadSizeMismatch);
      return shm_pub_.try_publish([&](std::span<std::byte> dest) noexcept {
        std::memcpy(dest.data(), msg.payload.data(), sizeof(T));
      });
    }
  }

  void maybe_sm(std::size_t idx) noexcept {
    const std::uint64_t cons = lanes_[idx].consumed_head();
    if (last_sm_pos_ != nullptr && sm_threshold_ > 0 &&
        cons - last_sm_pos_[idx] >= sm_threshold_) {
      last_sm_pos_[idx] = cons;
      detail::udp::notify_var_udp_rx_consumed(udp_rx_.get(), idx, cons);
    }
  }

  ShmPub shm_pub_;
  std::shared_ptr<detail::udp::UdpVarChannelImpl> udp_ch_;
  std::shared_ptr<detail::udp::UdpVarRxImpl> udp_rx_;
  std::span<detail::udp::UdpVarRxRing> lanes_{};
  std::uint64_t* last_sm_pos_ = nullptr;
  std::size_t sm_threshold_ = 0;
  std::array<std::span<const std::byte>, std::same_as<Schema, RawPayloadSchema> ? kMaxStepBatch : 0>
      batch_{};
  std::size_t rr_ = 0;
  std::optional<Message> pending_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. 定长 FixedChannel 的 SHM <-> UDP Egress / Ingress 桥接引擎
// ─────────────────────────────────────────────────────────────────────────────

template <class ShmFixedChannel>
class FixedEgressEngine : public BridgeState {
 public:
  using Schema = typename ShmFixedChannel::SchemaType;
  using T = typename Schema::message_type;
  static constexpr std::size_t kSlots = ShmFixedChannel::capacity_slots();
  using ShmSub = typename ShmFixedChannel::Subscriber;
  using TxRing = udp::UdpFixedTxRing<sizeof(T), kSlots, alignof(T)>;

  static Result<std::shared_ptr<FixedEgressEngine>> create(
      ShmSub shm_sub, const UdpConfig& udp_cfg, BothBackpressurePolicy policy) {
    const auto cfg = egress_config(udp_cfg);
    const auto topology = cfg.num_consumers > 1 ? FixedTopology::Spmc : FixedTopology::Spsc;
    auto channel = udp::open_fixed_udp_channel(static_cast<std::uint8_t>(topology), cfg,
        schema_descriptor<Schema>(), kSlots, 1, cfg.num_consumers, true);
    if (!channel) return unexpected(channel.error());
    auto engine = std::make_shared<FixedEgressEngine>(std::move(shm_sub), *channel, policy);
    auto tx = udp::open_fixed_udp_publisher(*channel, 0, udp::make_fixed_tx_ops(&engine->ring_),
                                           engine->strict());
    if (!tx) return unexpected(tx.error());
    engine->tx_ = std::move(*tx);
    return engine;
  }

  FixedEgressEngine(ShmSub shm_sub, std::shared_ptr<udp::UdpFixedChannelImpl> channel,
                    BothBackpressurePolicy policy)
      : BridgeState(policy, true), shm_sub_(std::move(shm_sub)), channel_(std::move(channel)) {}

 private:
  bool drive() noexcept override {
    if (failed() && !drain_local_on_error()) return false;
    if (!failed()) {
      auto control = udp::step_fixed_udp_tx(tx_.get(), false);
      if (!can_read_local(control, udp::fixed_udp_tx_ready(tx_.get()))) return false;
    }
    auto& reader = shm_sub_.consumer_;
    bool did_work = false;
    for (std::size_t i = 0; i < kMaxStepBatch; ++i) {
      // 私有发送环只有本线程写入。先查窗口，避免阻塞时持有未释放的 SHM 借用。
      if (strict() && !ring_.has_space()) break;
      auto bytes = reader.try_read();
      if (!bytes) {
        if (bytes.error() != ring::FastRingError::Empty) fail(map_fixed_ring_error(bytes.error()));
        break;
      }
      Error error = Error::SessionLost;
      if (!failed()) {
        const auto result = ring_.try_push(*bytes);
        error = result ? Error::Ok : udp::map_udp_ring_error(result.error());
      }
      if (!finish_frame(error)) break;
      if (!reader.release(false)) return fail(Error::BadConfig);
      did_work = true;
    }
    if (did_work && !reader.flush_release()) return fail(Error::BadConfig);
    if (failed() || !ring_.unsent_slots()) return did_work;
    auto flushed = udp::step_fixed_udp_tx(tx_.get(), true, udp::ControlPoll::AlreadyPolled);
    if (!flushed) return fail(flushed.error());
    return did_work;
  }

  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept override {
    return udp::fixed_udp_tx_mtu(tx_.get());
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept override {
    return udp::fixed_udp_local_endpoint(channel_.get());
  }
  [[nodiscard]] int native_handle() const noexcept override {
    return udp::fixed_udp_tx_native_handle(tx_.get());
  }
  [[nodiscard]] std::chrono::nanoseconds timeout_impl() const noexcept override {
    return udp::fixed_udp_tx_next_timeout(tx_.get());
  }

  ShmSub shm_sub_;
  std::shared_ptr<udp::UdpFixedChannelImpl> channel_;
  TxRing ring_;
  std::shared_ptr<udp::UdpFixedTxImpl> tx_;
};

template <class ShmFixedChannel>
class FixedIngressEngine : public BridgeState {
 public:
  using Schema = typename ShmFixedChannel::SchemaType;
  using T = typename Schema::message_type;
  static constexpr std::size_t kSlots = ShmFixedChannel::capacity_slots();
  using ShmPub = typename ShmFixedChannel::Publisher;
  using RxRing = udp::UdpFixedRxRing<sizeof(T), kSlots, alignof(T)>;

  static Result<std::shared_ptr<FixedIngressEngine>> create(
      ShmPub shm_pub, const UdpConfig& cfg, BothBackpressurePolicy policy) {
    const auto topology = cfg.num_producers > 1 ? FixedTopology::Mpsc : FixedTopology::Spsc;
    auto channel = udp::open_fixed_udp_channel(static_cast<std::uint8_t>(topology), cfg,
        schema_descriptor<Schema>(), kSlots, cfg.num_producers, 1, false);
    if (!channel) return unexpected(channel.error());
    auto engine = std::make_shared<FixedIngressEngine>(std::move(shm_pub), *channel,
                                                       cfg.num_producers, policy);
    std::vector<udp::FixedRxLaneOps> ops;
    ops.reserve(cfg.num_producers);
    for (auto& lane : engine->lanes_) ops.push_back(udp::make_fixed_rx_lane_ops(&lane));
    auto rx = udp::open_fixed_udp_subscriber(*channel, 0, ops);
    if (!rx) return unexpected(rx.error());
    engine->rx_ = std::move(*rx);
    return engine;
  }

  FixedIngressEngine(ShmPub shm_pub, std::shared_ptr<udp::UdpFixedChannelImpl> channel,
                     std::size_t producers, BothBackpressurePolicy policy)
      : BridgeState(policy, false), shm_pub_(std::move(shm_pub)), channel_(std::move(channel)),
        lanes_(producers), last_sm_(producers) {}

 private:
  bool drive() noexcept override {
    if (failed()) return false;
    auto pumped = udp::pump_fixed_udp_rx(rx_.get());
    if (!pumped) return fail(pumped.error());
    if (!admitted(udp::fixed_udp_rx_ready(rx_.get()))) return false;

    // 每批只收包一次。严格背压时保持当前槽，直到 SHM 成功提交后才归还窗口。
    std::size_t empty = 0;
    std::size_t count = 0;
    const auto lane_limit = lanes_.size() == 1 ? kMaxStepBatch : kIngressLaneBatch;
    while (count < kMaxStepBatch && empty < lanes_.size()) {
      const auto index = next_;
      auto& lane = lanes_[index];
      const auto limit = std::min({lane.readable_slots(), kMaxStepBatch - count, lane_limit});
      if (++next_ == lanes_.size()) next_ = 0;
      if (!limit) {
        ++empty;
        continue;
      }
      empty = 0;
      std::size_t burst = 0;
      for (; burst < limit; ++burst) {
        const auto* bytes = lane.peek_slot();
        if (!bytes) return fail(Error::BadConfig);
        auto sent = shm_pub_.try_publish([&](std::span<std::byte> dest) noexcept {
          std::memcpy(dest.data(), bytes, sizeof(T));
        });
        if (!finish_frame(sent ? Error::Ok : sent.error())) {
          lane.cancel_read();
          break;
        }
        lane.release_slot();
      }
      count += burst;
      const auto consumed = lane.consumed_head();
      if (consumed - last_sm_[index] >= std::max<std::size_t>(1, kSlots / 4)) {
        udp::notify_fixed_udp_rx_consumed(rx_.get(), index, consumed);
        last_sm_[index] = consumed;
      }
      if (burst < limit) {
        // 本轮部分提交后让下一条流先试，避免小 SHM 窗口下长期偏向同一写者。
        if (!burst) next_ = index;
        break;
      }
    }
    return count != 0;
  }

  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept override {
    return udp::fixed_udp_rx_mtu(rx_.get());
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept override {
    return udp::fixed_udp_local_endpoint(channel_.get());
  }
  [[nodiscard]] int native_handle() const noexcept override {
    return udp::fixed_udp_rx_native_handle(rx_.get());
  }
  [[nodiscard]] std::chrono::nanoseconds timeout_impl() const noexcept override {
    return udp::fixed_udp_rx_next_timeout(rx_.get());
  }

  ShmPub shm_pub_;
  std::shared_ptr<udp::UdpFixedChannelImpl> channel_;
  std::vector<RxRing> lanes_;
  std::vector<std::uint64_t> last_sm_;
  std::shared_ptr<udp::UdpFixedRxImpl> rx_;
  std::size_t next_ = 0;
};

class ExternalBridgeBase {
 public:
  bool progress() noexcept { return !pump_.running() && engine_ && engine_->step(); }
  [[nodiscard]] Result<bool> bridge_status() const noexcept {
    if (!engine_) return unexpected(Error::BadConfig);
    return engine_->bridge_status();
  }
  [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
    return engine_ ? engine_->effective_mtu_bytes() : 0;
  }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
    return engine_ ? engine_->local_endpoint() : EndpointAddress{};
  }
  [[nodiscard]] int native_handle() const noexcept { return engine_ ? engine_->native_handle() : -1; }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return !pump_.running() && engine_ ? engine_->next_timeout() : std::chrono::nanoseconds::zero();
  }
  [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
    return engine_ ? engine_->forwarded_messages() : 0u;
  }
  [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
    return engine_ ? engine_->dropped_remote_messages() : 0u;
  }

 protected:
  explicit ExternalBridgeBase(std::shared_ptr<BridgeState> engine) noexcept
      : engine_(std::move(engine)) {}

  Result<void> start(BothDriveMode mode, IoWaitPolicy wait, int cpu) noexcept {
    if (mode == BothDriveMode::DedicatedThread) {
      auto started = BridgePump::start(engine_, wait, cpu);
      if (!started) return unexpected(started.error());
      pump_ = std::move(*started);
    }
    return {};
  }

 private:
  std::shared_ptr<BridgeState> engine_;
  BridgePump pump_;
};

}  // namespace salias::detail::both

namespace salias {

/// 独立进程/旁路线程挂载任意具名 SHM 通用 Channel 并向远端 UDP 转发（ExternalBridge 一等公民）
template <Mode M, class Schema = RawPayloadSchema>
class UdpEgressBridge : public detail::both::ExternalBridgeBase {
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
    // 外部桥接器只能读取创建者选定的窗口，挂载前检查可接受的最大完整帧。
    if (kRaw && bp == BothBackpressurePolicy::StrictReliable) {
      auto ring_bytes = detail::udp::normalize_ring_bytes(udp_cfg.ring_bytes);
      if (!ring_bytes || shm_ch->publication_window() > *ring_bytes) {
        return unexpected(Error::BadConfig);
      }
    }
    auto shm_sub = detail::both::EgressAccess::subscribe(*shm_ch);
    if (!shm_sub) return unexpected(shm_sub.error());

    auto eng = detail::both::VarEgressEngine<M, Schema>::create(
        std::move(*shm_sub), udp_cfg, shm_ch->publication_window(), bp);
    if (!eng) return unexpected(eng.error());
    UdpEgressBridge bridge(std::move(*eng));
    auto started = bridge.start(drive_mode, wait_policy, cpu_index);
    if (!started) return unexpected(started.error());
    return bridge;
  }

 private:
  using ExternalBridgeBase::ExternalBridgeBase;
};

/// 独立进程或旁路线程接收 UDP 流，写入本机具名 SHM 通道。
template <Mode M, class Schema = RawPayloadSchema>
class UdpIngressBridge : public detail::both::ExternalBridgeBase {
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
    if (kRaw && bp == BothBackpressurePolicy::StrictReliable) {
      auto ring_bytes = detail::udp::normalize_ring_bytes(udp_cfg.ring_bytes);
      if (!ring_bytes || *ring_bytes > shm_ch->publication_window()) {
        return unexpected(Error::BadConfig);
      }
    }
    auto shm_pub = shm_ch->publisher();
    if (!shm_pub) return unexpected(shm_pub.error());

    auto eng = detail::both::VarIngressEngine<M, Schema>::create(
        std::move(*shm_pub), udp_cfg, bp);
    if (!eng) return unexpected(eng.error());
    UdpIngressBridge bridge(std::move(*eng));
    auto started = bridge.start(drive_mode, wait_policy, cpu_index);
    if (!started) return unexpected(started.error());
    return bridge;
  }

 private:
  using ExternalBridgeBase::ExternalBridgeBase;
};

}  // namespace salias
