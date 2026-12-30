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
#include <atomic>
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

/**
 * @brief 跨机 UDP 变长/类型化通道句柄（支持 SPSC / SPMC / MPSC / MPMC）。
 * @tparam M 通道传输协议模式。
 * @tparam Schema RawPayloadSchema 或固定 WireSchema。
 */
template <Mode M, class Schema>
requires (std::same_as<Schema, RawPayloadSchema> || detail::WireSchema<Schema>)
class Channel<M, Schema, Transport::Udp> : public detail::ChannelTypes<Schema> {
public:
    /**
     * @brief 创建 UDP 通道（通常用于接收端预绑定本地监听地址或组播入组）。
     * @param config UDP 通道配置。
     * @return 成功返回通道句柄，配置非法或系统调用失败时返回错误码。
     */
    static Result<Channel> create(const UdpConfig& config) noexcept { return open(config, false); }

    /**
     * @brief 连接远端 UDP 通道（通常用于发送端指向远端对端或组播组）。
     * @param config UDP 通道配置。
     * @return 成功返回通道句柄，配置非法或系统调用失败时返回错误码。
     */
    static Result<Channel> connect(const UdpConfig& config) noexcept { return open(config, true); }

    Channel(Channel&&) noexcept = default;
    Channel& operator=(Channel&&) noexcept = default;
    Channel(const Channel&) = default;
    Channel& operator=(const Channel&) = default;

    /**
     * @brief 打开 UDP 发布端。
     * @param index 可选生产者索引；默认值使用配置中的 producer_id。
     * @return 成功返回 UDP 发布端句柄，槽位冲突或配置非法时返回错误码。
     */
    [[nodiscard]] Result<Publisher<M, Schema, Transport::Udp>> publisher(
        std::size_t index = ~std::size_t{0}) noexcept {
        auto binding = detail::udp::open_var_udp_publisher(state_, index);
        if (!binding) return unexpected(binding.error());
        Publisher<M, RawPayloadSchema, Transport::Udp> raw(std::move(*binding));
        return Publisher<M, Schema, Transport::Udp>(std::move(raw));
    }

    /**
     * @brief 打开 UDP 订阅端。
     * @param index 可选消费者索引；默认值自动分配可用槽位。
     * @return 成功返回 UDP 订阅端句柄，槽位耗尽或配置非法时返回错误码。
     */
    [[nodiscard]] Result<Subscriber<M, Schema, Transport::Udp>> subscriber(
        std::size_t index = ~std::size_t{0}) noexcept {
        auto binding = detail::udp::open_var_udp_subscriber(state_, index);
        if (!binding) return unexpected(binding.error());
        Subscriber<M, RawPayloadSchema, Transport::Udp> raw(std::move(*binding));
        return Subscriber<M, Schema, Transport::Udp>(std::move(raw));
    }

    /// @brief 返回通道当前绑定的本地 IPv4 地址与端口。
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return detail::udp::var_udp_local_endpoint(state_.get());
    }
    /// @brief 返回当前已连接/活跃的远端订阅者数量。
    [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
        return detail::udp::var_udp_connected_consumers(state_.get());
    }
    /// @brief 返回 UDP 变长滑窗环的字节容量。
    [[nodiscard]] std::size_t capacity() const noexcept {
        return detail::udp::var_udp_capacity(state_.get());
    }
    /// @brief 返回通道配置的发布协议 Profile。
    [[nodiscard]] Profile profile() const noexcept {
        return detail::udp::var_udp_profile(state_.get());
    }
    /// @brief 返回通道的有效在途字节窗口上限。
    [[nodiscard]] std::size_t publication_window() const noexcept {
        return detail::udp::var_udp_publication_window(state_.get());
    }

private:
    static Result<Channel> open(const UdpConfig& config, bool is_connect) noexcept {
        auto state = detail::udp::open_var_udp_channel(
            M, config, detail::channel_schema<Schema>(), is_connect);
        if (!state) return unexpected(state.error());
        return Channel(std::move(*state));
    }

    explicit Channel(std::shared_ptr<detail::udp::UdpVarChannelImpl> state) noexcept
        : state_(std::move(state)) {}

    std::shared_ptr<detail::udp::UdpVarChannelImpl> state_{};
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
    UdpFixedPublishClaim(const UdpTxImpl* owner, std::span<std::byte> payload) noexcept
        : owner_(owner), payload_(payload) {}

    const UdpTxImpl* owner_ = nullptr;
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
        const Error sticky = udp_tx_sticky_error(state_->tx.get());
        if (sticky != Error::Ok) return unexpected(sticky);

        auto pushed = state_->ring.try_push(detail::as_bytes(value));
        if (!pushed && pushed.error() == ring::FastRingError::BackPressured) {
            auto stepped = step_udp_tx(state_->tx.get(), true);
            if (!stepped) return unexpected(stepped.error());
            pushed = state_->ring.try_push(detail::as_bytes(value));
        }
        if (!pushed) return unexpected(map_udp_ring_error(pushed.error()));
        return after_commit();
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
        const Error sticky = udp_tx_sticky_error(state_->tx.get());
        if (sticky != Error::Ok) return unexpected(sticky);

        auto claimed = state_->ring.try_claim();
        if (!claimed && claimed.error() == ring::FastRingError::BackPressured) {
            auto stepped = step_udp_tx(state_->tx.get(), true);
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
        return after_commit();
    }

    Result<void> progress() noexcept {
        if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
        return step_udp_tx(state_->tx.get(), true);
    }

    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return state_ ? udp_tx_mtu(state_->tx.get()) : 0;
    }
    [[nodiscard]] bool is_ready() const noexcept {
        return state_ && udp_tx_ready(state_->tx.get());
    }
    void set_auto_flush(bool enabled) noexcept {
        auto_flush_ = enabled;
        if (state_ && state_->tx) set_udp_tx_auto_flush(state_->tx.get(), enabled);
    }
    [[nodiscard]] bool auto_flush() const noexcept { return auto_flush_; }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return state_ ? udp_local_endpoint(state_->tx.get()) : EndpointAddress{};
    }
    [[nodiscard]] int native_handle() const noexcept {
        return (state_ && state_->tx) ? udp_tx_native_handle(state_->tx.get()) : -1;
    }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return (state_ && state_->tx) ? udp_tx_next_timeout(state_->tx.get())
                                      : std::chrono::nanoseconds::zero();
    }
    Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
        if (!state_ || !state_->tx) return unexpected(Error::BadConfig);
        return udp_tx_wait_ready(state_->tx.get(), timeout);
    }

private:
    struct State {
        TxRingType ring{};
        std::shared_ptr<UdpTxImpl> tx{};
        const std::size_t* max_payload_bytes = nullptr;
        std::size_t coalesce_packets = 16;
    };

    Result<void> after_commit() noexcept {
        const std::size_t max_pkt = *state_->max_payload_bytes;
        const std::size_t half_ring = std::max<std::size_t>(
            max_pkt, (TxRingType::capacity_slots() * sizeof(T)) / 2u);
        const std::size_t threshold =
            auto_flush_ ? 1u : std::min<std::size_t>(state_->coalesce_packets * max_pkt, half_ring);
        if (state_->ring.unsent_slots() * sizeof(T) >= threshold) [[unlikely]] {
            return step_udp_tx(state_->tx.get(), true, ControlPoll::Automatic);
        }
        return {};
    }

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
    static constexpr std::uint32_t kDefaultLaneBatch = 32;

public:
    using T = typename Schema::message_type;

    UdpFixedSubscriber(UdpFixedSubscriber&&) noexcept = default;
    UdpFixedSubscriber& operator=(UdpFixedSubscriber&&) noexcept = default;
    UdpFixedSubscriber(const UdpFixedSubscriber&) = delete;
    UdpFixedSubscriber& operator=(const UdpFixedSubscriber&) = delete;
    ~UdpFixedSubscriber() noexcept = default;

    Result<std::optional<T>> try_recv_copy() noexcept {
        if (!state_ || !state_->rx) return unexpected(Error::BadConfig);
        auto pumped = pump_udp_rx(state_->rx.get());
        if (pumped || has_any_readable_slots()) {
            if constexpr (kSingleProducer) {
                const std::byte* ptr = state_->lanes[0].peek_slot();
                if (ptr) {
                    const T val = detail::copy_from_bytes<T>(std::span<const std::byte>(ptr, sizeof(T)));
                    state_->lanes[0].release_slot();
                    maybe_send_sparse_sm(0);
                    return std::optional<T>{val};
                }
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
            }
        }
        if (!pumped) return unexpected(pumped.error());
        const Error sticky = udp_rx_sticky_error(state_->rx.get());
        if (sticky != Error::Ok) return unexpected(sticky);
        return std::optional<T>{};
    }

    /// 原位零拷贝内联轮询：环槽已按 max(64, alignof(T)) 严格对齐，直接向 handler 交付 const T& 引用！
    template <std::uint32_t Chunk = 32, std::uint32_t MaxMessages = Chunk,
              std::uint32_t LaneBatch = (Chunk < kDefaultLaneBatch ? Chunk : kDefaultLaneBatch),
              class Handler>
      requires(Chunk > 0 && MaxMessages > 0 && LaneBatch > 0 &&
               requires(Handler& handle, const T& value) { { handle(value) } noexcept; })
    std::size_t poll(Handler&& handler) noexcept {
        if (!state_ || !state_->rx) return 0;
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }

        if (!pump_udp_rx(state_->rx.get()) && !has_any_readable_slots()) return 0;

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
                    std::min<std::uint32_t>({Chunk, LaneBatch, MaxMessages - received});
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
        if (auto r = pump_udp_rx(state_->rx.get(), /*force_mux_poll=*/true); !r) {
            return unexpected(r.error());
        }
        const Error sticky = udp_rx_sticky_error(state_->rx.get());
        if (sticky != Error::Ok) return unexpected(sticky);
        return {};
    }

    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return state_ ? udp_rx_mtu(state_->rx.get()) : 0;
    }
    [[nodiscard]] bool is_ready() const noexcept {
        return state_ && udp_rx_ready(state_->rx.get());
    }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return state_ ? udp_local_endpoint(state_->rx.get()) : EndpointAddress{};
    }
    [[nodiscard]] int native_handle() const noexcept {
        return (state_ && state_->rx) ? udp_rx_native_handle(state_->rx.get()) : -1;
    }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return (state_ && state_->rx) ? udp_rx_next_timeout(state_->rx.get())
                                      : std::chrono::nanoseconds::zero();
    }
    Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
        if (!state_ || !state_->rx) return unexpected(Error::BadConfig);
        return udp_rx_wait_ready(state_->rx.get(), timeout);
    }

private:
    struct State {
        std::array<RxRingType, ProducerCount> lanes{};
        std::array<std::uint64_t, ProducerCount> last_sm_slot{};
        std::shared_ptr<UdpRxImpl> rx{};
        std::size_t sm_threshold_slots = 1;
    };

    explicit UdpFixedSubscriber(std::unique_ptr<State> state) noexcept : state_(std::move(state)) {}

    [[nodiscard]] bool has_any_readable_slots() const noexcept {
        if constexpr (kSingleProducer) {
            return state_->lanes[0].readable_slots() != 0;
        } else {
            return std::ranges::any_of(
                state_->lanes, [](const RxRingType& lane) noexcept { return lane.readable_slots() != 0; });
        }
    }

    void maybe_send_sparse_sm(std::size_t idx) noexcept {
        const std::uint64_t consumed = state_->lanes[idx].consumed_head();
        if (consumed - state_->last_sm_slot[idx] >= state_->sm_threshold_slots) {
            state_->last_sm_slot[idx] = consumed;
            notify_udp_rx_consumed(state_->rx.get(), idx, consumed);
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

    /**
     * @brief 创建跨机 UDP 固定槽通道。
     * @param config UDP 通道配置。
     * @return 成功返回固定通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> create(const UdpConfig& config) noexcept {
        auto state = detail::udp::open_fixed_udp_channel(
            static_cast<std::uint8_t>(Topology), config, detail::schema_descriptor<Schema>(),
            CapacitySlotCount, ProducerCount, ConsumerCount, /*is_connect=*/false);
        if (!state) return unexpected(state.error());
        return FixedChannel(std::move(*state));
    }

    /**
     * @brief 连接跨机 UDP 固定槽通道。
     * @param config UDP 通道配置。
     * @return 成功返回固定通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> connect(const UdpConfig& config) noexcept {
        auto state = detail::udp::open_fixed_udp_channel(
            static_cast<std::uint8_t>(Topology), config, detail::schema_descriptor<Schema>(),
            CapacitySlotCount, ProducerCount, ConsumerCount, /*is_connect=*/true);
        if (!state) return unexpected(state.error());
        return FixedChannel(std::move(*state));
    }

    /**
     * @brief 打开单生产者拓扑下的唯一 UDP 固定发布端。
     * @return 成功返回发布端句柄，失败返回错误码。
     */
    [[nodiscard]] Result<Publisher> publisher() noexcept requires(ProducerCount == 1) {
        return open_publisher(0);
    }

    /**
     * @brief 按索引打开多生产者拓扑下的 UDP 固定发布端。
     * @param index 从 0 开始的生产者索引。
     * @return 成功返回发布端句柄，失败返回错误码。
     */
    [[nodiscard]] Result<Publisher> publisher(std::size_t index) noexcept requires(ProducerCount > 1) {
        return open_publisher(index);
    }

    /**
     * @brief 打开单消费者拓扑下的唯一 UDP 固定订阅端。
     * @return 成功返回订阅端句柄，失败返回错误码。
     */
    [[nodiscard]] Result<Subscriber> subscriber() noexcept requires(ConsumerCount == 1) {
        return open_subscriber(0);
    }

    /**
     * @brief 按索引打开多消费者拓扑下的 UDP 固定订阅端。
     * @param index 从 0 开始的消费者索引。
     * @return 成功返回订阅端句柄，失败返回错误码。
     */
    [[nodiscard]] Result<Subscriber> subscriber(std::size_t index) noexcept requires(ConsumerCount > 1) {
        return open_subscriber(index);
    }

    /// @brief 返回通道绑定的本地 IPv4 地址与端口。
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return detail::udp::fixed_udp_local_endpoint(state_.get());
    }
    /// @brief 返回当前活跃的远端订阅者数量。
    [[nodiscard]] std::uint32_t connected_consumer_count() const noexcept {
        return detail::udp::fixed_udp_connected_consumers(state_.get());
    }

    /// @brief 返回单条消息负载字节数。
    static constexpr std::size_t payload_size() noexcept { return sizeof(T); }
    /// @brief 返回每 lane 固定槽位数。
    static constexpr std::size_t capacity_slots() noexcept { return CapacitySlotCount; }
    /// @brief 返回编译期固定的生产者数量。
    static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
    /// @brief 返回编译期固定的消费者数量。
    static constexpr std::size_t consumer_count() noexcept { return ConsumerCount; }

private:
    explicit FixedChannel(std::shared_ptr<detail::udp::UdpFixedChannelImpl> state) noexcept
        : state_(std::move(state)) {}

    Result<Publisher> open_publisher(std::size_t index) noexcept {
        if (!state_ || index >= ProducerCount) return unexpected(Error::BadConfig);
#if defined(__cpp_exceptions)
        try {
#endif
            auto pub_state = std::make_unique<typename Publisher::State>();
            auto tx = detail::udp::open_fixed_udp_publisher(
                state_, index, detail::udp::make_fixed_tx_ops(&pub_state->ring), false);
            if (!tx) return unexpected(tx.error());
            pub_state->max_payload_bytes = detail::udp::udp_tx_payload(tx->get());
            pub_state->coalesce_packets = detail::udp::udp_tx_coalesce_packets(tx->get());
            pub_state->tx = std::move(*tx);
            return Publisher(std::move(pub_state), detail::udp::fixed_udp_profile(state_.get()));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        } catch (...) {
            return unexpected(Error::PlatformFail);
        }
#endif
    }

    Result<Subscriber> open_subscriber(std::size_t index) noexcept {
        if (!state_ || index >= ConsumerCount) return unexpected(Error::BadConfig);
#if defined(__cpp_exceptions)
        try {
#endif
            auto sub_state = std::make_unique<typename Subscriber::State>();
            const std::size_t div =
                std::max<std::size_t>(1u, detail::udp::fixed_udp_sm_divisor(state_.get()));
            sub_state->sm_threshold_slots = std::max<std::size_t>(1u, CapacitySlotCount / div);
            std::array<detail::udp::FixedRxLaneOps, ProducerCount> ops{};
            for (std::size_t p = 0; p < ProducerCount; ++p) {
                ops[p] = detail::udp::make_fixed_rx_lane_ops(&sub_state->lanes[p]);
            }
            auto rx = detail::udp::open_fixed_udp_subscriber(state_, index, ops);
            if (!rx) return unexpected(rx.error());
            sub_state->rx = std::move(*rx);
            return Subscriber(std::move(sub_state));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return unexpected(Error::OutOfMemory);
        } catch (...) {
            return unexpected(Error::PlatformFail);
        }
#endif
    }

    std::shared_ptr<detail::udp::UdpFixedChannelImpl> state_{};
};

}  // namespace salias

#undef SALIAS_DETAIL_UDP_CHANNEL_IN_PROGRESS
