/**
 * @file include/salias/detail/both/udp_bridge.hpp
 * @brief Transport::Both 的 SHM 与 UDP 桥接引擎、后台泵与独立 ExternalBridge 接口。
 * @details 桥接引擎由以下方式驱动：
 *          - DedicatedThread：内部由 src/both/bridge_runner.cpp 驱动绑核 std::jthread（业务写线程 0 syscall）；
 *          - Inline：无后台线程，由调用方在业务循环或事件循环调用 progress() 内联推进同一 step()；
 *          - ExternalBridge：业务进程纯 Ipc 运行，独立进程通过 ChannelBridge::attach 挂载具名 SHM。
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
#include <new>
#include <optional>
#include <span>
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
inline constexpr std::size_t kMaxBridgeBatchCap = 256;
inline constexpr std::size_t kIngressLaneBatch = 16;

inline constexpr std::size_t normalize_bridge_step_batch(std::uint16_t configured) noexcept {
    return configured == 0
               ? kMaxStepBatch
               : std::clamp<std::size_t>(configured, 1u, kMaxBridgeBatchCap);
}

inline constexpr std::size_t normalize_ingress_lane_batch(std::uint16_t configured) noexcept {
    return configured == 0
               ? kIngressLaneBatch
               : std::clamp<std::size_t>(configured, 1u, kMaxBridgeBatchCap);
}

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
                                    int cpu_index, std::uint32_t spin_budget_us = 50,
                                    std::uint32_t idle_sleep_us = 0,
                                    bool ingress = false) noexcept;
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
struct BridgeAccess {
    template <Mode M, class Schema>
    static Result<Channel<M, Schema>> create(const Config& config, bool open_existing,
                                             bool ingress) noexcept {
        const auto bridge = ingress ? ShmBridgeSlot::Ingress : ShmBridgeSlot::Egress;
        auto raw = Channel<M>::create_with_schema(config, channel_schema<Schema>(), open_existing,
                                                  bridge);
        if (!raw) return unexpected(raw.error());
        return Channel<M, Schema>(std::move(*raw));
    }

    // Delay publication of newly created segments until bridge startup succeeds.
    // On failure the creator still owns the lock and rolls back its own mappings.
    template <Mode M, class Schema>
    static void publish_ready(Channel<M, Schema>& ch) noexcept {
        if constexpr (std::same_as<Schema, RawPayloadSchema>) ch.publish_ready();
        else ch.channel_.publish_ready();
    }

    template <Mode M, class Schema>
    static Result<Subscriber<M, Schema>> subscribe(Channel<M, Schema>& ch) noexcept {
        if constexpr (std::same_as<Schema, RawPayloadSchema>) {
            return ch.open_subscriber(true);
        } else {
            auto raw = ch.channel_.open_subscriber(true);
            if (!raw) return unexpected(raw.error());
            return Subscriber<M, Schema>(std::move(*raw));
        }
    }
};

inline std::uint16_t resolve_egress_consumers(const UdpConfig& udp_cfg) noexcept {
    if (udp_cfg.num_consumers == 1) {
        return (udp_cfg.fanout == UdpFanout::Unicast && udp_cfg.unicast_peers.empty()) ? 1u : 64u;
    }
    return udp_cfg.num_consumers;
}

// UDP 端点本身持有通道状态。定长与变长桥共用端点的地址和调度接口。
class EgressEngine : public BridgeState {
protected:
    explicit EgressEngine(BothBackpressurePolicy policy, std::shared_ptr<udp::UdpTxImpl> tx = {}) noexcept
    : BridgeState(policy, true), tx_(std::move(tx)) {}
    std::shared_ptr<udp::UdpTxImpl> tx_;

private:
    std::uint16_t effective_mtu_bytes() const noexcept final { return udp::udp_tx_mtu(tx_.get()); }
    EndpointAddress local_endpoint() const noexcept final { return udp::udp_local_endpoint(tx_.get()); }
    int native_handle() const noexcept final { return udp::udp_tx_native_handle(tx_.get()); }
    virtual bool has_local_work() const noexcept = 0;
    std::chrono::nanoseconds timeout_impl() const noexcept final {
        // 严格模式等待握手时沿用网络定时器。背压重试间隔由 BridgeState 统一处理。
        const bool can_read = failed() ? drain_local_on_error() : !strict() || udp::udp_tx_ready(tx_.get());
        if (can_read && has_local_work()) return {};
        return udp::udp_tx_next_timeout(tx_.get());
    }
};

class IngressEngine : public BridgeState {
protected:
    explicit IngressEngine(BothBackpressurePolicy policy, std::shared_ptr<udp::UdpRxImpl> rx = {}) noexcept
    : BridgeState(policy, false), rx_(std::move(rx)) {}
    std::shared_ptr<udp::UdpRxImpl> rx_;

private:
    std::uint16_t effective_mtu_bytes() const noexcept final { return udp::udp_rx_mtu(rx_.get()); }
    EndpointAddress local_endpoint() const noexcept final { return udp::udp_local_endpoint(rx_.get()); }
    int native_handle() const noexcept final { return udp::udp_rx_native_handle(rx_.get()); }
    std::chrono::nanoseconds timeout_impl() const noexcept final {
        return udp::udp_rx_next_timeout(rx_.get());
    }
};

template <Mode M, class Schema>
class VarEgressEngine : public EgressEngine {
public:
    using ShmSub = Subscriber<M, Schema, Transport::Ipc>;

    static Result<std::shared_ptr<VarEgressEngine>> create(
        ShmSub shm_sub, const UdpConfig& udp_cfg, std::size_t publication_window,
        BothBackpressurePolicy bp_policy, std::uint16_t step_batch = 0) noexcept {
        constexpr auto schema = channel_schema<Schema>();
        const std::uint16_t eff_consumers = resolve_egress_consumers(udp_cfg);
        const bool multi_remote = eff_consumers > 1;
        const Mode wire_mode = udp_cfg.num_producers > 1
            ? (multi_remote ? Mode::FifoMpmc : Mode::FifoMpsc)
            : (multi_remote ? Mode::FifoSpmc : Mode::FifoSpsc);
        auto udp_state = detail::udp::open_var_udp_channel(
            wire_mode, udp_cfg, schema, /*is_connect=*/true, eff_consumers);
        if (!udp_state) return unexpected(udp_state.error());
        const auto maximum_frame = schema.typed ? udp::var_frame_bytes(schema.payload_size, true)
                                                : publication_window & ~(udp::kVarFrameAlign - 1u);
        const auto required = bp_policy == BothBackpressurePolicy::StrictReliable ? maximum_frame : 0;
        auto pub_bind = udp::open_var_udp_publisher(*udp_state, udp_cfg.producer_id, required);
        if (!pub_bind) return unexpected(pub_bind.error());

#if defined(__cpp_exceptions)
        try {
#endif
            return std::make_shared<VarEgressEngine>(
                std::move(shm_sub), std::move(*pub_bind), bp_policy,
                normalize_bridge_step_batch(step_batch));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        }
#endif
    }

    VarEgressEngine(ShmSub shm_sub, detail::udp::VarTxBinding pub_bind,
                    BothBackpressurePolicy bp_policy,
                    std::size_t step_batch = kMaxStepBatch) noexcept
        : EgressEngine(bp_policy, std::move(pub_bind.handle)),
          shm_sub_(std::move(shm_sub)),
          udp_ring_(pub_bind.ring),
          step_batch_(step_batch) {}

private:
    bool has_local_work() const noexcept override {
        return pending_.has_value() || raw_reader(shm_sub_).has_readable_message();
    }

    bool drive() noexcept override {
        auto& reader = raw_reader(shm_sub_);
        if (!reader.ready()) return fail_session_lost();
        if (failed() && !drain_local_on_error()) return false;
        if (!failed()) {
            auto control = udp::step_udp_tx(tx_.get(), false);
            if (!can_read_local(control, udp::udp_tx_ready(tx_.get()))) {
                (void)check_idle(reader);
                return false;
            }
        }

        bool did_work = false;
        for (std::size_t i = 0; i < step_batch_; ++i) {
            if (!pending_) pending_ = reader.try_recv();
            const auto& message = pending_;
            if (!message) break;
            const auto deadline = message->expires_at_monotonic_ns;
            const auto now = deadline ? udp::udp_monotonic_now_ns() : 0;
            if (!deadline || now < deadline) {
                if constexpr (!std::same_as<Schema, RawPayloadSchema>) {
                    if (message->payload.size() != sizeof(typename Schema::message_type)) {
                        fail(Error::PayloadSizeMismatch);
                        break;
                    }
                }
                // SHM 和发送环共享本机单调时钟，首次发包前统一换算为剩余 TTL。
                std::optional<std::uint64_t> expiry;
                if (deadline) expiry = deadline;
                if (!stage(message->payload, expiry)) break;
            }
            reader.consume(*message);
            pending_.reset();
            did_work = true;
        }
        if (did_work) {
            idle_checks_ = 0;
            reader.flush_batch();
        } else if (!check_idle(reader)) {
            return false;
        }
        if (failed() || !udp_ring_->unsent_bytes()) return did_work;
        auto flushed = udp::step_udp_tx(tx_.get(), true, udp::ControlPoll::AlreadyPolled);
        if (!flushed) return fail(flushed.error());
        return did_work;
    }

    static auto& raw_reader(auto& subscriber) noexcept {
        if constexpr (std::same_as<Schema, RawPayloadSchema>) return subscriber;
        else return subscriber.subscriber_;
    }

    bool stage(std::span<const std::byte> payload, std::optional<std::uint64_t> expiry) noexcept {
        if (failed()) return finish_frame(Error::SessionLost);
        const auto result = udp_ring_->try_push(payload, expiry);
        return finish_frame(result ? Error::Ok : udp::map_udp_publish_error(result.error()));
    }

    ShmSub shm_sub_;
    detail::udp::UdpVarTxRing* udp_ring_ = nullptr;
    std::size_t step_batch_ = kMaxStepBatch;
    std::optional<Message> pending_{};
};

template <Mode M, class Schema>
class VarIngressEngine : public IngressEngine {
public:
    using ShmPub = Publisher<M, Schema, Transport::Ipc>;

    static Result<std::shared_ptr<VarIngressEngine>> create(
        ShmPub shm_pub, const UdpConfig& udp_cfg, BothBackpressurePolicy bp_policy,
        std::uint16_t step_batch = 0, std::uint16_t lane_batch = 0) noexcept {
        constexpr auto schema = channel_schema<Schema>();
        const Mode wire_mode = (udp_cfg.num_producers > 1) ? Mode::FifoMpsc : Mode::FifoSpsc;
        auto udp_state = detail::udp::open_var_udp_channel(
            wire_mode, udp_cfg, schema, /*is_connect=*/false, /*override_consumers=*/1u);
        if (!udp_state) return unexpected(udp_state.error());
        auto sub_bind = detail::udp::open_var_udp_subscriber(*udp_state, 0);
        if (!sub_bind) return unexpected(sub_bind.error());

#if defined(__cpp_exceptions)
        try {
#endif
            return std::make_shared<VarIngressEngine>(
                std::move(shm_pub), std::move(*sub_bind), bp_policy,
                normalize_bridge_step_batch(step_batch), normalize_ingress_lane_batch(lane_batch));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        }
#endif
    }

    VarIngressEngine(ShmPub shm_pub, detail::udp::VarRxBinding rx_bind,
                     BothBackpressurePolicy bp_policy, std::size_t step_batch = kMaxStepBatch,
                     std::size_t lane_batch = kIngressLaneBatch) noexcept
        : IngressEngine(bp_policy, std::move(rx_bind.handle)),
          shm_pub_(std::move(shm_pub)),
          lanes_(rx_bind.lanes),
          last_sm_pos_(rx_bind.last_sm_pos),
          sm_threshold_(rx_bind.sm_threshold_bytes),
          step_batch_(step_batch),
          lane_batch_(lane_batch) {}

private:
    [[nodiscard]] bool has_buffered_work() const noexcept {
        return pending_.has_value() || retry_frames_ != 0 ||
               std::ranges::any_of(lanes_, &detail::udp::UdpVarRxRing::has_readable_frames);
    }

    bool drive() noexcept override {
        if (!shm_pub_.ready()) return fail_session_lost();
        if (failed()) return false;
        auto pumped = udp::pump_udp_rx(rx_.get());
        // 首批可能同时含 HELLO、DATA 和重启通知。已入环的完整帧已通过握手校验。
        if (!pumped && !has_buffered_work()) return fail(pumped.error());
        if (!admitted(udp::udp_rx_ready(rx_.get()) || has_buffered_work())) {
            (void)check_idle(shm_pub_);
            return false;
        }
        // 已借用但因 SHM 背压挂起的帧不会再计入接收环的可读前缀。
        const std::uint64_t pumped_now = pumped ? *pumped : 0;
        const std::uint64_t now_ns =
            (!pumped_now && (!pumped || (pending_ && pending_->expires_at_monotonic_ns)))
                ? udp::udp_monotonic_now_ns()
                : pumped_now;
        std::size_t count = 0;
        std::size_t empty = 0;
        const auto lane_limit = lanes_.size() == 1 ? step_batch_ : lane_batch_;
        while (count < step_batch_ && empty < lanes_.size()) {
            const auto idx = rr_;
            auto& lane = lanes_[idx];
            if (++rr_ == lanes_.size()) rr_ = 0;
            if (pending_ && pending_->next_position <= lane.consumed_head()) pending_.reset();
            if constexpr (std::same_as<Schema, RawPayloadSchema>) {
                const auto limit = std::min(step_batch_ - count, lane_limit);
                // 背压期间保留同一条流的只读前缀。GAP 跳读后原描述符立即失效。
                if (retry_frames_ && retry_position_ != lane.read_cursor()) retry_frames_ = 0;
                auto frames = std::exchange(retry_frames_, 0u);
                if (!frames && !pending_) frames = lane.peek_plain_batch(std::span(batch_).first(limit));
                if (frames) {
                    const auto sent = shm_pub_.send_uniform_batch(std::span(batch_).first(frames), std::nullopt);
                    // 部分成功只确认已写入的前缀。整批失败时仅 LocalPriority 允许跳过。
                    const auto consumed = sent.value_or(frames);
                    if (!finish_frame(sent ? Error::Ok : sent.error(), consumed)) {
                        rr_ = idx;
                        retry_frames_ = frames;
                        retry_position_ = lane.read_cursor();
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
                auto sent = publish(*pending_);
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
        if (!pumped && !failed() && !has_buffered_work()) {
            (void)fail(pumped.error());
            return count != 0;
        }
        if (count != 0) {
            idle_checks_ = 0;
        } else if (!check_idle(shm_pub_)) {
            return false;
        }
        return count != 0;
    }

    Result<void> publish(const Message& msg) noexcept {
        auto& writer = [&]() -> Publisher<M, RawPayloadSchema>& {
            if constexpr (std::same_as<Schema, RawPayloadSchema>) return shm_pub_;
            else return shm_pub_.publisher_;
        }();
        if constexpr (!std::same_as<Schema, RawPayloadSchema>) {
            if (msg.payload.size() != sizeof(typename Schema::message_type)) {
                return unexpected(Error::PayloadSizeMismatch);
            }
        }
        if (!msg.expires_at_monotonic_ns) return writer.send(msg.payload);
        // 同机写入 SHM 沿用接收环截止时间，避免逐条重算延长 TTL。
        auto sent = writer.send_uniform_batch(std::span(&msg.payload, 1), msg.expires_at_monotonic_ns);
        if (!sent) return unexpected(sent.error());
        return {};
    }

    void maybe_sm(std::size_t idx) noexcept {
        const std::uint64_t cons = lanes_[idx].consumed_head();
        if (last_sm_pos_ != nullptr && sm_threshold_ > 0 &&
            cons - last_sm_pos_[idx] >= sm_threshold_) {
            last_sm_pos_[idx] = cons;
            detail::udp::notify_udp_rx_consumed(rx_.get(), idx, cons);
        }
    }

    ShmPub shm_pub_;
    std::span<detail::udp::UdpVarRxRing> lanes_{};
    std::uint64_t* last_sm_pos_ = nullptr;
    std::size_t sm_threshold_ = 0;
    std::size_t step_batch_ = kMaxStepBatch;
    std::size_t lane_batch_ = kIngressLaneBatch;
    std::array<std::span<const std::byte>,
               std::same_as<Schema, RawPayloadSchema> ? kMaxBridgeBatchCap : 0>
        batch_{};
    std::size_t rr_ = 0;
    std::size_t retry_frames_ = 0;
    std::uint64_t retry_position_ = 0;
    std::optional<Message> pending_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. 定长 FixedChannel 的 SHM <-> UDP Egress / Ingress 桥接引擎
// ─────────────────────────────────────────────────────────────────────────────

template <class ShmFixedChannel>
class FixedEgressEngine : public EgressEngine {
public:
    using Schema = typename ShmFixedChannel::SchemaType;
    using T = typename Schema::message_type;
    static constexpr std::size_t kSlots = ShmFixedChannel::capacity_slots();
    using ShmSub = typename ShmFixedChannel::Subscriber;
    using TxRing = udp::UdpFixedTxRing<sizeof(T), kSlots, alignof(T)>;

    static Result<std::shared_ptr<FixedEgressEngine>> create(
        ShmSub shm_sub, const UdpConfig& udp_cfg, BothBackpressurePolicy policy,
        std::uint16_t step_batch = 0) noexcept {
        const std::uint16_t eff_consumers = resolve_egress_consumers(udp_cfg);
        const auto topology = udp_cfg.num_producers > 1
            ? (eff_consumers > 1 ? FixedTopology::Mpmc : FixedTopology::Mpsc)
            : (eff_consumers > 1 ? FixedTopology::Spmc : FixedTopology::Spsc);
        auto channel = udp::open_fixed_udp_channel(
            static_cast<std::uint8_t>(topology), udp_cfg, schema_descriptor<Schema>(), kSlots,
            udp_cfg.num_producers, eff_consumers, /*is_connect=*/true);
        if (!channel) return unexpected(channel.error());
#if defined(__cpp_exceptions)
        try {
#endif
            auto engine = std::make_shared<FixedEgressEngine>(
                std::move(shm_sub), policy, normalize_bridge_step_batch(step_batch));
            auto tx = udp::open_fixed_udp_publisher(
                *channel, udp_cfg.producer_id, udp::make_fixed_tx_ops(&engine->ring_), engine->strict());
            if (!tx) return unexpected(tx.error());
            engine->tx_ = std::move(*tx);
            return engine;
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        }
#endif
    }

    FixedEgressEngine(ShmSub shm_sub, BothBackpressurePolicy policy,
                      std::size_t step_batch = kMaxStepBatch) noexcept
        : EgressEngine(policy), shm_sub_(std::move(shm_sub)), step_batch_(step_batch) {}

private:
    bool has_local_work() const noexcept override {
        if (!shm_sub_.ready() || (strict() && !ring_.has_space())) return false;
        // 在本地游标副本上探测，避免查询超时在桥上留下未释放的借用。
        auto cursor = shm_sub_.consumer_;
        return cursor.try_read().has_value();
    }

    bool drive() noexcept override {
        if (!shm_sub_.ready()) return fail_session_lost();
        if (failed() && !drain_local_on_error()) return false;
        if (!failed()) {
            auto control = udp::step_udp_tx(tx_.get(), false);
            if (!can_read_local(control, udp::udp_tx_ready(tx_.get()))) {
                (void)check_idle(shm_sub_);
                return false;
            }
        }
        auto& reader = shm_sub_.consumer_;
        bool did_work = false;
        for (std::size_t i = 0; i < step_batch_; ++i) {
            // 私有发送环只有本线程写入。先查窗口，避免阻塞时持有未释放的 SHM 借用。
            if (strict() && !ring_.has_space()) {
                (void)finish_frame(Error::BackPressured);
                break;
            }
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
        if (did_work) {
            idle_checks_ = 0;
            if (!reader.flush_release()) return fail(Error::BadConfig);
        } else if (!check_idle(shm_sub_)) {
            return false;
        }
        if (failed() || !ring_.unsent_slots()) return did_work;
        auto flushed = udp::step_udp_tx(tx_.get(), true, udp::ControlPoll::AlreadyPolled);
        if (!flushed) return fail(flushed.error());
        return did_work;
    }

    ShmSub shm_sub_;
    TxRing ring_;
    std::size_t step_batch_ = kMaxStepBatch;
};

template <class ShmFixedChannel>
class FixedIngressEngine : public IngressEngine {
public:
    using Schema = typename ShmFixedChannel::SchemaType;
    using T = typename Schema::message_type;
    static constexpr std::size_t kSlots = ShmFixedChannel::capacity_slots();
    using ShmPub = typename ShmFixedChannel::Publisher;
    using RxRing = udp::UdpFixedRxRing<sizeof(T), kSlots, alignof(T)>;

    static Result<std::shared_ptr<FixedIngressEngine>> create(
        ShmPub shm_pub, const UdpConfig& cfg, BothBackpressurePolicy policy,
        std::uint16_t step_batch = 0, std::uint16_t lane_batch = 0) noexcept {
        const auto topology = cfg.num_producers > 1 ? FixedTopology::Mpsc : FixedTopology::Spsc;
        auto channel = udp::open_fixed_udp_channel(
            static_cast<std::uint8_t>(topology), cfg, schema_descriptor<Schema>(), kSlots,
            cfg.num_producers, 1, /*is_connect=*/false);
        if (!channel) return unexpected(channel.error());
#if defined(__cpp_exceptions)
        try {
#endif
            auto engine = std::make_shared<FixedIngressEngine>(
                std::move(shm_pub), policy, cfg.num_producers,
                normalize_bridge_step_batch(step_batch), normalize_ingress_lane_batch(lane_batch),
                udp::fixed_udp_sm_divisor((*channel).get()));
            std::vector<udp::FixedRxLaneOps> ops;
            ops.reserve(cfg.num_producers);
            for (auto& lane : engine->lanes_) {
                ops.push_back(udp::make_fixed_rx_lane_ops(&lane));
            }
            auto rx = udp::open_fixed_udp_subscriber(*channel, 0, ops);
            if (!rx) return unexpected(rx.error());
            engine->rx_ = std::move(*rx);
            return engine;
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        }
#endif
    }

    FixedIngressEngine(ShmPub shm_pub, BothBackpressurePolicy policy, std::size_t producers,
                       std::size_t step_batch = kMaxStepBatch,
                       std::size_t lane_batch = kIngressLaneBatch,
                       std::size_t sm_divisor = 4)
        : IngressEngine(policy),
          shm_pub_(std::move(shm_pub)),
          lanes_(producers),
          last_sm_(producers),
          step_batch_(step_batch),
          lane_batch_(lane_batch),
          sm_threshold_slots_(std::max<std::size_t>(1, kSlots / std::max<std::size_t>(1, sm_divisor))) {}

private:
    [[nodiscard]] bool has_buffered_work() const noexcept {
        return std::ranges::any_of(
            lanes_, [](const RxRing& lane) noexcept { return lane.readable_slots() != 0; });
    }

    bool drive() noexcept override {
        if (!shm_pub_.ready()) return fail_session_lost();
        if (failed()) return false;
        auto pumped = udp::pump_udp_rx(rx_.get());
        // 首批可能同时含 HELLO、DATA 和重启通知。已入环的完整帧已通过握手校验。
        if (!pumped && !has_buffered_work()) return fail(pumped.error());
        if (!admitted(udp::udp_rx_ready(rx_.get()) || has_buffered_work())) {
            (void)check_idle(shm_pub_);
            return false;
        }

        // 每批只收包一次。严格背压时保持当前槽，直到 SHM 成功提交后才归还窗口。
        std::size_t empty = 0;
        std::size_t count = 0;
        const auto lane_limit = lanes_.size() == 1 ? step_batch_ : lane_batch_;
        while (count < step_batch_ && empty < lanes_.size()) {
            const auto index = next_;
            auto& lane = lanes_[index];
            const auto limit = std::min({lane.readable_slots(), step_batch_ - count, lane_limit});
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
            if (consumed - last_sm_[index] >= sm_threshold_slots_) {
                udp::notify_udp_rx_consumed(rx_.get(), index, consumed);
                last_sm_[index] = consumed;
            }
            if (burst < limit) {
                // 本轮部分提交后让下一条流先试，避免小 SHM 窗口下长期偏向同一写者。
                if (!burst) next_ = index;
                break;
            }
        }
        if (!pumped && !failed() && !has_buffered_work()) {
            (void)fail(pumped.error());
            return count != 0;
        }
        if (count != 0) {
            idle_checks_ = 0;
        } else if (!check_idle(shm_pub_)) {
            return false;
        }
        return count != 0;
    }

    ShmPub shm_pub_;
    std::vector<RxRing> lanes_;
    std::vector<std::uint64_t> last_sm_;
    std::size_t step_batch_ = kMaxStepBatch;
    std::size_t lane_batch_ = kIngressLaneBatch;
    std::size_t sm_threshold_slots_ = 1;
    std::size_t next_ = 0;
};

template <class Schema>
inline Result<void> validate_bridge_window(std::size_t shm_window, std::size_t udp_ring,
                                           bool ingress) noexcept {
    auto bytes = udp::normalize_ring_bytes(udp_ring);
    if (!bytes) return unexpected(bytes.error());
    if constexpr (std::same_as<Schema, RawPayloadSchema>) {
        if (ingress ? *bytes > shm_window : shm_window > *bytes) return unexpected(Error::BadConfig);
    } else {
        constexpr auto maximum = udp::var_frame_bytes(sizeof(typename Schema::message_type), true);
        if (maximum > *bytes || maximum > shm_window) return unexpected(Error::BadConfig);
    }
    return {};
}

}  // namespace salias::detail::both

namespace salias {

/// 独立进程或旁路线程挂载本机具名 SHM 通用 Channel 并与远端网络桥接的统一句柄。
class ChannelBridge {
public:
    ChannelBridge() noexcept = default;
    ChannelBridge(ChannelBridge&&) noexcept = default;
    ChannelBridge& operator=(ChannelBridge&&) noexcept = default;
    ChannelBridge(const ChannelBridge&) = delete;
    ChannelBridge& operator=(const ChannelBridge&) = delete;
    ~ChannelBridge() noexcept = default;

    /**
     * @brief 挂载已有具名 SHM 通用 Channel 并按 config.direction 启动桥接。
     * @tparam M 通道模式（须与目标 SHM 通道一致）。
     * @tparam Schema 消息 Schema（默认为 RawPayloadSchema，须与目标 SHM 通道一致）。
     * @param shm_name 本机具名 SHM 通道名。
     * @param config 桥接配置（包含 UDP 参数、方向、驱动模式、背压与调度策略）。
     * @return 成功返回 ChannelBridge 句柄，失败返回对应错误码。
     */
    template <Mode M, class Schema = RawPayloadSchema>
    requires (std::same_as<Schema, RawPayloadSchema> || detail::WireSchema<Schema>)
    static Result<ChannelBridge> attach(std::string_view shm_name,
                                        const BridgeConfig& config) noexcept {
        if (config.drive_mode != BothDriveMode::DedicatedThread &&
            config.drive_mode != BothDriveMode::Inline) {
            return unexpected(Error::BadConfig);
        }
        if (config.direction != BridgeDirection::LocalToRemote &&
            config.direction != BridgeDirection::RemoteToLocal) {
            return unexpected(Error::BadConfig);
        }
        const bool is_ingress = (config.direction == BridgeDirection::RemoteToLocal);
        auto shm_ch = Channel<M, Schema, Transport::Ipc>::connect(shm_name);
        if (!shm_ch) return unexpected(shm_ch.error());
        // 外部桥接器只能读取创建者选定的窗口，挂载前检查可接受的最大完整帧。
        if (config.backpressure == BothBackpressurePolicy::StrictReliable) {
            auto valid = detail::both::validate_bridge_window<Schema>(
                shm_ch->publication_window(), config.udp.ring_bytes, is_ingress);
            if (!valid) return unexpected(valid.error());
        }

        std::shared_ptr<detail::both::BridgeState> eng;
        if (!is_ingress) {
            auto shm_sub = detail::both::BridgeAccess::subscribe(*shm_ch);
            if (!shm_sub) return unexpected(shm_sub.error());
            auto created = detail::both::VarEgressEngine<M, Schema>::create(
                std::move(*shm_sub), config.udp, shm_ch->publication_window(),
                config.backpressure, config.bridge_batch_size);
            if (!created) return unexpected(created.error());
            eng = std::move(*created);
        } else {
            auto shm_pub = shm_ch->publisher();
            if (!shm_pub) return unexpected(shm_pub.error());
            auto created = detail::both::VarIngressEngine<M, Schema>::create(
                std::move(*shm_pub), config.udp, config.backpressure,
                config.bridge_batch_size, config.ingress_lane_batch);
            if (!created) return unexpected(created.error());
            eng = std::move(*created);
        }

        ChannelBridge bridge(std::move(eng));
        auto started = bridge.start(config.drive_mode, config.io_wait, config.io_thread_cpu,
                                    config.spin_budget_us, config.idle_sleep_us, is_ingress);
        if (!started) return unexpected(started.error());
        return bridge;
    }

    /// @brief Inline 模式下在当前线程推进一次桥接步进；DedicatedThread 下返回 false。
    bool progress() noexcept { return !pump_.running() && engine_ && engine_->step(); }
    /// @brief 查询桥接就绪状态；遇到不可恢复错误时返回对应 Error。
    [[nodiscard]] Result<bool> bridge_status() const noexcept {
        if (!engine_) return unexpected(Error::BadConfig);
        return engine_->bridge_status();
    }
    /// @brief 返回当前生效的 UDP 载荷 MTU 字节预算。
    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return engine_ ? engine_->effective_mtu_bytes() : 0;
    }
    /// @brief 返回本端实际绑定的 UDP 地址与端口。
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return engine_ ? engine_->local_endpoint() : EndpointAddress{};
    }
    /// @brief 返回底层 UDP Socket 文件描述符（供外部事件循环集成）。
    [[nodiscard]] int native_handle() const noexcept {
        return engine_ ? engine_->native_handle() : -1;
    }
    /// @brief 返回 Inline 模式下距离下一次定时步进的等待时长。
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return !pump_.running() && engine_ ? engine_->next_timeout() : std::chrono::nanoseconds::zero();
    }
    /// @brief 返回累计成功转发的消息条数。
    [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
        return engine_ ? engine_->forwarded_messages() : 0u;
    }
    /// @brief 返回 LocalPriority 策略下因目标背压跳过的消息条数。
    [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
        return engine_ ? engine_->dropped_remote_messages() : 0u;
    }

private:
    explicit ChannelBridge(std::shared_ptr<detail::both::BridgeState> engine) noexcept
        : engine_(std::move(engine)) {}

    Result<void> start(BothDriveMode mode, IoWaitPolicy wait, int cpu,
                       std::uint32_t spin_budget_us = 50, std::uint32_t idle_sleep_us = 0,
                       bool ingress = false) noexcept {
        if (mode != BothDriveMode::DedicatedThread && mode != BothDriveMode::Inline) {
            return unexpected(Error::BadConfig);
        }
        if (mode == BothDriveMode::DedicatedThread) {
            auto started = detail::both::BridgePump::start(
                engine_, wait, cpu, spin_budget_us, idle_sleep_us, ingress);
            if (!started) return unexpected(started.error());
            pump_ = std::move(*started);
        }
        return {};
    }

    std::shared_ptr<detail::both::BridgeState> engine_;
    detail::both::BridgePump pump_;
};

}  // namespace salias
