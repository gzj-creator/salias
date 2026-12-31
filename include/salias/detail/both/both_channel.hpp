/**
 * @file include/salias/detail/both/both_channel.hpp
 * @brief Channel 与 FixedChannel 的 Transport::Both 偏特化（本机 100% 兼容 SHM + 远端 UDP 双向桥接）。
 * @details 本机其他进程可直接用纯 Transport::Ipc::connect(name) 零感知挂载同一具名共享内存段，
 *          同时远端进程通过 Transport::Udp（或另一台主机的 Both Ingress）实时收发。
 */
#pragma once

#include <algorithm>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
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

template <class ShmChannel>
struct BothChannelState {
    ShmChannel shm_channel;
    std::string shm_name;
    BothDriveMode drive_mode = BothDriveMode::DedicatedThread;
    bool ingress = false;
    std::shared_ptr<const std::atomic<Error>> terminal;
    std::shared_ptr<BridgeState> engine{};
    std::shared_ptr<BridgeState> inline_engine() const noexcept {
        return drive_mode == BothDriveMode::Inline ? engine : nullptr;
    }
    BridgePump pump{};

    BothChannelState(ShmChannel ch, std::string name,
                     BothDriveMode mode, bool is_ingress) noexcept
        : shm_channel(std::move(ch)),
          shm_name(std::move(name)),
          drive_mode(mode),
          ingress(is_ingress) {}

    ~BothChannelState() noexcept {
        pump.stop();
        if (terminal && engine) {
            engine->finish_ingress();
        }
    }
};

template <class ShmChannel>
class BothChannelBase {
protected:
    using State = BothChannelState<ShmChannel>;
    explicit BothChannelBase(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}
    std::shared_ptr<State> state_;

public:
    /**
     * @brief 退役并移除本机具名共享内存段。
     * @param name 待移除的共享内存通道名称。
     * @return 成功返回空结果，失败返回错误码。
     * @note 仅退役本机共享内存；重启后的 UDP 桥仍须重新建立远端会话。
     */
    static Result<void> unlink(std::string_view name) noexcept { return ShmChannel::unlink(name); }

    /**
     * @brief 查询底层 UDP 桥接器的就绪与健康状态。
     * @return 就绪返回 true，尚未就绪返回 false，桥接已进入终止错误状态时返回对应错误码。
     */
    [[nodiscard]] Result<bool> bridge_status() const noexcept {
        if (!state_ || !state_->engine) return unexpected(Error::BadConfig);
        return state_->engine->bridge_status();
    }

    /// @brief 返回 UDP 桥当前生效的 MTU 字节数。
    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return state_ && state_->engine ? state_->engine->effective_mtu_bytes() : 0;
    }

    /**
     * @brief 在 Inline 模式下显式步进一次桥接 I/O 引擎。
     * @return 本次步进实际完成收发或状态推进返回 true，否则返回 false。
     */
    bool progress() noexcept {
        return state_ && state_->drive_mode == BothDriveMode::Inline && state_->engine->step();
    }

    /// @brief 返回本机共享内存通道名称。
    [[nodiscard]] std::string_view shm_name() const noexcept {
        return state_ ? std::string_view(state_->shm_name) : std::string_view{};
    }
    /// @brief 返回 UDP 桥绑定的本地 IPv4 地址与端口。
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        if (!state_ || !state_->engine) return {};
        return state_->engine->local_endpoint();
    }
    /// @brief 返回用于外部 epoll/kqueue 集成的底层文件描述符；不可用时返回 -1。
    [[nodiscard]] int native_handle() const noexcept {
        if (!state_ || !state_->engine) return -1;
        return state_->engine->native_handle();
    }
    /// @brief 返回 Inline 模式下距离下一次超时事件的时间间隔。
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        if (!state_ || state_->drive_mode != BothDriveMode::Inline) return {};
        return state_->engine->next_timeout();
    }
    /// @brief 返回桥接器累计成功转发的消息条数。
    [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
        if (!state_ || !state_->engine) return 0;
        return state_->engine->forwarded_messages();
    }
    /// @brief 返回 LocalPriority 模式下因远端背压丢弃的消息条数。
    [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
        if (!state_ || !state_->engine) return 0;
        return state_->engine->dropped_remote_messages();
    }
};

template <Mode M, class Schema>
using VarChannelState = BothChannelState<Channel<M, Schema, Transport::Ipc>>;

template <Mode M, class Schema>
Result<std::shared_ptr<VarChannelState<M, Schema>>> create_both_var_channel(
    const BothConfig& config, bool open_existing) noexcept {
    if (config.drive_mode != BothDriveMode::DedicatedThread &&
        config.drive_mode != BothDriveMode::Inline &&
        config.drive_mode != BothDriveMode::ExternalBridge) {
        return unexpected(Error::BadConfig);
    }
    if (config.direction != BridgeDirection::LocalToRemote &&
        config.direction != BridgeDirection::RemoteToLocal) {
        return unexpected(Error::BadConfig);
    }
    const bool is_ingress = (config.direction == BridgeDirection::RemoteToLocal);
#if defined(__cpp_exceptions)
    try {
#endif
        Config shm = config.shm;
        // 让所有具名 SHM 写者在预留时就拒绝无法放入 UDP 环的帧，包括直接连接的 IPC 写者；
        // 绝不静默篡改用户配置的 shm.capacity（与 ExternalBridge / Ipc::open_or_create 保持一致）。
        if (config.drive_mode != BothDriveMode::ExternalBridge &&
            config.backpressure == BothBackpressurePolicy::StrictReliable) {
            auto bytes = udp::normalize_ring_bytes(config.udp.ring_bytes);
            if (!bytes) return unexpected(bytes.error());
            if constexpr (std::same_as<Schema, RawPayloadSchema>) {
                if (!is_ingress && !shm.publication_window) {
                    shm.publication_window = std::min(ipc_publication_window(shm), *bytes);
                }
            } else if (shm.profile == Profile::LowLatency && !shm.publication_window) {
                constexpr auto maximum = udp::var_frame_bytes(sizeof(typename Schema::message_type), true);
                if (shm.capacity > maximum && ipc_publication_window(shm) < maximum) {
                    shm.publication_window = maximum;
                }
            }
            auto valid = validate_bridge_window<Schema>(
                ipc_publication_window(shm), config.udp.ring_bytes, is_ingress);
            if (!valid) return unexpected(valid.error());
        }
        auto shm_ch = BridgeAccess::create<M, Schema>(shm, open_existing, is_ingress);
        if (!shm_ch) return unexpected(shm_ch.error());

        auto state = std::make_shared<VarChannelState<M, Schema>>(
            std::move(*shm_ch), config.shm.name, config.drive_mode, is_ingress);

        if (config.drive_mode == BothDriveMode::ExternalBridge) {
            BridgeAccess::publish_ready(state->shm_channel);
            return state;
        }

        if (!is_ingress) {
            auto shm_sub = BridgeAccess::subscribe(state->shm_channel);
            if (!shm_sub) return unexpected(shm_sub.error());
            auto eng = VarEgressEngine<M, Schema>::create(
                std::move(*shm_sub), config.udp, state->shm_channel.publication_window(),
                config.backpressure, config.bridge_batch_size);
            if (!eng) return unexpected(eng.error());
            state->engine = std::move(*eng);
        } else {
            auto shm_pub = state->shm_channel.publisher();
            if (!shm_pub) return unexpected(shm_pub.error());
            auto eng = VarIngressEngine<M, Schema>::create(
                std::move(*shm_pub), config.udp, config.backpressure,
                config.bridge_batch_size, config.ingress_lane_batch);
            if (!eng) return unexpected(eng.error());
            state->engine = std::move(*eng);
        }
        if (config.drive_mode == BothDriveMode::DedicatedThread) {
            if (is_ingress) state->terminal = state->engine->share_terminal_error();
            auto started = BridgePump::start(
                state->engine, config.io_wait, config.io_thread_cpu,
                config.spin_budget_us, config.idle_sleep_us, is_ingress);
            if (!started) return unexpected(started.error());
            state->pump = std::move(*started);
        }
        BridgeAccess::publish_ready(state->shm_channel);
        return state;
#if defined(__cpp_exceptions)
    } catch (const std::bad_alloc&) {
        return unexpected(Error::OutOfMemory);
    } catch (...) {
        return unexpected(Error::PlatformFail);
    }
#endif
}

}  // namespace detail::both

// ─────────────────────────────────────────────────────────────────────────────
// 1. Channel<M, Schema, Transport::Both>
// ─────────────────────────────────────────────────────────────────────────────
template <Mode M, class Schema>
requires (std::same_as<Schema, RawPayloadSchema> || detail::WireSchema<Schema>)
class Channel<M, Schema, Transport::Both>
  : public detail::ChannelTypes<Schema>,
    public detail::both::BothChannelBase<Channel<M, Schema, Transport::Ipc>> {
    using Base = detail::both::BothChannelBase<Channel<M, Schema, Transport::Ipc>>;
    using Base::state_;
    using Base::Base;

public:
    /**
     * @brief 创建本机具名 SHM + 远端 UDP 混合通道。
     * @param config 混合通道配置（包含 SHM、UDP 及桥接驱动参数）。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<Channel> create(const BothConfig& config) noexcept {
        auto st = detail::both::create_both_var_channel<M, Schema>(config, false);
        if (!st) return unexpected(st.error());
        return Channel(std::move(*st));
    }

    /**
     * @brief 创建或挂载已有本机 SHM 并启动远端 UDP 桥接。
     * @param config 混合通道配置。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<Channel> open_or_create(const BothConfig& config) noexcept {
        auto st = detail::both::create_both_var_channel<M, Schema>(config, true);
        if (!st) return unexpected(st.error());
        return Channel(std::move(*st));
    }

    Channel(Channel&&) noexcept = default;
    Channel& operator=(Channel&&) noexcept = default;
    Channel(const Channel&) = default;
    Channel& operator=(const Channel&) = default;

    /**
     * @brief 打开本机直通 SHM 的发布端句柄。
     * @return 成功返回发布端句柄，失败返回错误码。
     */
    [[nodiscard]] Result<Publisher<M, Schema, Transport::Both>> publisher() noexcept {
        if (!state_) return unexpected(Error::BadConfig);
        auto p = state_->shm_channel.publisher();
        if (!p) return unexpected(p.error());
        return Publisher<M, Schema, Transport::Both>(std::move(*p), state_->inline_engine());
    }

    /**
     * @brief 打开本机直通 SHM 的订阅端句柄。
     * @return 成功返回订阅端句柄，失败返回错误码。
     */
    [[nodiscard]] Result<Subscriber<M, Schema, Transport::Both>> subscriber() noexcept {
        if (!state_) return unexpected(Error::BadConfig);
        auto s = state_->shm_channel.subscriber();
        if (!s) return unexpected(s.error());
        return Subscriber<M, Schema, Transport::Both>(
            std::move(*s), state_->inline_engine(), state_->ingress, state_->terminal);
    }

    /// @brief 返回本机共享内存中当前存活的已注册订阅者数量。
    [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
        return state_ ? state_->shm_channel.connected_consumer_count() : 0u;
    }
    /// @brief 返回本机共享内存单环字节容量。
    [[nodiscard]] std::size_t capacity() const noexcept {
        return state_ ? state_->shm_channel.capacity() : 0u;
    }
    /// @brief 返回本机共享内存的发布协议 Profile。
    [[nodiscard]] Profile profile() const noexcept {
        return state_ ? state_->shm_channel.profile() : Profile::Throughput;
    }
    /// @brief 返回本机共享内存的有效在途字节窗口上限。
    [[nodiscard]] std::size_t publication_window() const noexcept {
        return state_ ? state_->shm_channel.publication_window() : 0u;
    }
    /// @brief 检查本机共享内存通道是否仍存活就绪。
    [[nodiscard]] bool alive() const noexcept {
        return state_ ? state_->shm_channel.alive() : false;
    }
};

// ─────────────────────────────────────────────────────────────────────────────
// 2. FixedChannel<Topology, Schema, Slots, P, C, Transport::Both>
// ─────────────────────────────────────────────────────────────────────────────

template <FixedTopology Topology, detail::WireSchema Schema, std::size_t CapacitySlotCount,
          std::size_t ProducerCount, std::size_t ConsumerCount>
class FixedChannel<Topology, Schema, CapacitySlotCount, ProducerCount, ConsumerCount,
                   Transport::Both>
    : public detail::both::BothChannelBase<FixedChannel<Topology, Schema, CapacitySlotCount,
                                                       ProducerCount, ConsumerCount, Transport::Ipc>> {
    using ShmChan = FixedChannel<Topology, Schema, CapacitySlotCount, ProducerCount, ConsumerCount,
                                 Transport::Ipc>;
    using Base = detail::both::BothChannelBase<ShmChan>;
    using typename Base::State;
    using Base::state_;
    using Base::Base;

public:
    using SchemaType = Schema;
    using T = typename Schema::message_type;
    using Ring = typename ShmChan::Ring;
    using Publisher = typename ShmChan::Publisher;
    using Subscriber = typename ShmChan::Subscriber;

    /**
     * @brief 创建固定槽本机 SHM + 远端 UDP 混合通道。
     * @param config 混合通道配置。
     * @return 成功返回固定通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> create(const BothConfig& config) noexcept {
        return open(config, false);
    }

    /**
     * @brief 创建或挂载已有固定槽本机 SHM 并启动远端 UDP 桥接。
     * @param config 混合通道配置。
     * @return 成功返回固定通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> open_or_create(const BothConfig& config) noexcept {
        return open(config, true);
    }

private:
    static Result<FixedChannel> open(const BothConfig& config, bool open_existing) noexcept {
        if (config.shm.name.empty()) return unexpected(Error::BadConfig);
        if (config.drive_mode != BothDriveMode::DedicatedThread &&
            config.drive_mode != BothDriveMode::Inline) {
            return unexpected(Error::BadConfig);
        }
        if (config.direction != BridgeDirection::LocalToRemote &&
            config.direction != BridgeDirection::RemoteToLocal) {
            return unexpected(Error::BadConfig);
        }
        const bool is_ingress = (config.direction == BridgeDirection::RemoteToLocal);
        const auto slot = is_ingress ? detail::ShmBridgeSlot::Ingress : detail::ShmBridgeSlot::Egress;
        auto shm_ch = ShmChan::open(config.shm.name, config.shm.huge, slot, config.shm.shm_options,
                                    open_existing);
        if (!shm_ch) return unexpected(shm_ch.error());

#if defined(__cpp_exceptions)
        try {
#endif
            auto st = std::make_shared<State>(
                std::move(*shm_ch), config.shm.name, config.drive_mode, is_ingress);
            if (!is_ingress) {
                // Egress：占用最后一个 SHM consumer 索引（C >= 2 时 0..C-2 全部留给本机 Ipc::connect 进程）
                auto shm_sub = st->shm_channel.open_subscriber(ConsumerCount - 1, true);
                if (!shm_sub) return unexpected(shm_sub.error());

                auto eng = detail::both::FixedEgressEngine<ShmChan>::create(
                    std::move(*shm_sub), config.udp, config.backpressure, config.bridge_batch_size);
                if (!eng) return unexpected(eng.error());
                st->engine = std::move(*eng);
            } else {
                auto shm_pub = st->shm_channel.open_publisher(0, true);
                if (!shm_pub) return unexpected(shm_pub.error());

                auto eng = detail::both::FixedIngressEngine<ShmChan>::create(
                    std::move(*shm_pub), config.udp, config.backpressure,
                    config.bridge_batch_size, config.ingress_lane_batch);
                if (!eng) return unexpected(eng.error());
                st->engine = std::move(*eng);
            }
            if (config.drive_mode == BothDriveMode::DedicatedThread) {
                auto started = detail::both::BridgePump::start(
                    st->engine, config.io_wait, config.io_thread_cpu,
                    config.spin_budget_us, config.idle_sleep_us, is_ingress);
                if (!started) return unexpected(started.error());
                st->pump = std::move(*started);
            }
            st->shm_channel.state_->segment.publish_ready();
            return FixedChannel(std::move(st));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        } catch (...) {
            return unexpected(Error::PlatformFail);
        }
#endif
    }

public:
    FixedChannel(FixedChannel&&) noexcept = default;
    FixedChannel& operator=(FixedChannel&&) noexcept = default;
    FixedChannel(const FixedChannel&) = default;
    FixedChannel& operator=(const FixedChannel&) = default;
    ~FixedChannel() noexcept = default;

    /// @brief 打开单生产者拓扑下唯一的本机 SHM 发布端。
    [[nodiscard]] Result<Publisher> publisher() noexcept requires(ProducerCount == 1) {
        if (!state_) return unexpected(Error::BadConfig);
        return state_->shm_channel.publisher();
    }
    /// @brief 按索引打开多生产者拓扑下的本机 SHM 发布端。
    [[nodiscard]] Result<Publisher> publisher(std::size_t index) noexcept requires(ProducerCount > 1) {
        if (!state_) return unexpected(Error::BadConfig);
        return state_->shm_channel.publisher(index);
    }

    /// @brief 打开单消费者拓扑下唯一的本机 SHM 订阅端。
    [[nodiscard]] Result<Subscriber> subscriber() noexcept requires(ConsumerCount == 1) {
        if (!state_) return unexpected(Error::BadConfig);
        return state_->shm_channel.subscriber();
    }
    /// @brief 按索引打开多消费者拓扑下的本机 SHM 订阅端。
    [[nodiscard]] Result<Subscriber> subscriber(std::size_t index) noexcept requires(ConsumerCount > 1) {
        if (!state_) return unexpected(Error::BadConfig);
        return state_->shm_channel.subscriber(index);
    }

    /// @brief 返回单条消息负载字节数。
    static constexpr std::size_t payload_size() noexcept { return sizeof(T); }
    /// @brief 返回每 lane 固定槽位数。
    static constexpr std::size_t capacity_slots() noexcept { return CapacitySlotCount; }
    /// @brief 返回编译期固定的生产者数量。
    static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
    /// @brief 返回编译期固定的消费者数量。
    static constexpr std::size_t consumer_count() noexcept { return ConsumerCount; }
    /// @brief 检查本机共享内存通道是否仍存活就绪。
    [[nodiscard]] bool alive() const noexcept {
        return state_ ? state_->shm_channel.alive() : false;
    }
};

}  // namespace salias
