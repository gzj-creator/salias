/**
 * @file include/salias/detail/udp/udp_subscriber.hpp
 * @brief Transport::Udp 变长与定长订阅端内联热路径（纯 C++20，零 OS 系统头，编译期四拓扑特化）。
 * @details - 单生产者拓扑（FifoSpsc / FifoSpmc）：编译期剥离多 lane 数组轮询，直接对单环执行紧循环内联交付。
 *          - 多生产者拓扑（FifoMpsc / FifoMpmc）：O(1) 扁平连续数组 + kLaneBatch (32) 同 lane 连续排空，
 *            最大化 L1d 局部性并防止单流饿死。
 *          - 稀疏 SM 流控：仅当累计消费跨越 1/4 接收窗口阈值时才触发反向 SM 报文发送。
 */
#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/detail/common/expected.hpp"
#include "salias/detail/udp/udp_fixed_ring.hpp"
#include "salias/detail/udp/udp_publisher.hpp"
#include "salias/detail/udp/udp_var_ring.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"
#include "salias/subscriber.hpp"

namespace salias::detail::udp {

struct VarRxBinding {
    std::shared_ptr<UdpRxImpl> handle{};
    std::span<UdpVarRxRing> lanes{};
    std::size_t* rr_cursor = nullptr;
    std::uint64_t* last_sm_pos = nullptr;
    std::size_t sm_threshold_bytes = 0;
    Profile profile = Profile::Throughput;
};

Result<VarRxBinding> open_var_udp_subscriber(const std::shared_ptr<UdpVarChannelImpl>& ch,
                                             std::size_t consumer_index) noexcept;
EndpointAddress udp_local_endpoint(const UdpRxImpl* rx) noexcept;
Result<std::uint64_t> pump_udp_rx(UdpRxImpl* rx, bool force_mux_poll = false) noexcept;
bool udp_rx_ready(const UdpRxImpl* rx) noexcept;
std::uint16_t udp_rx_mtu(const UdpRxImpl* rx) noexcept;
Error udp_rx_sticky_error(const UdpRxImpl* rx) noexcept;
void notify_udp_rx_consumed(UdpRxImpl* rx, std::size_t lane_index,
                                std::uint64_t consumed_pos) noexcept;
int udp_rx_native_handle(const UdpRxImpl* rx) noexcept;
std::chrono::nanoseconds udp_rx_next_timeout(const UdpRxImpl* rx) noexcept;
Result<void> udp_rx_wait_ready(UdpRxImpl* rx, std::chrono::milliseconds timeout) noexcept;

struct FixedRxLaneOps {
    void* ctx = nullptr;
    void (*reset_session)(void* ctx, std::uint64_t start_seq) noexcept = nullptr;
    bool (*ingest_slots)(void* ctx, std::uint64_t start_seq,
                         std::span<const std::byte> data) noexcept = nullptr;
    bool (*skip_to_gap)(void* ctx, std::uint64_t new_seq) noexcept = nullptr;
    void (*read_cursors)(const void* ctx, std::uint64_t* consumed,
                         std::uint64_t* contiguous) noexcept = nullptr;
    std::uint32_t (*first_missing)(const void* ctx, std::uint64_t expected_seq) noexcept = nullptr;
};

template <class FixedRxRingType>
FixedRxLaneOps make_fixed_rx_lane_ops(FixedRxRingType* ring) noexcept {
    FixedRxLaneOps ops{};
    ops.ctx = ring;
    ops.reset_session = [](void* c, std::uint64_t start) noexcept {
        static_cast<FixedRxRingType*>(c)->reset_session(start);
    };
    ops.ingest_slots = [](void* c, std::uint64_t start, std::span<const std::byte> d) noexcept {
        return static_cast<FixedRxRingType*>(c)->ingest_slots(start, d);
    };
    ops.skip_to_gap = [](void* c, std::uint64_t n) noexcept {
        return static_cast<FixedRxRingType*>(c)->skip_to_gap(n);
    };
    ops.read_cursors = [](const void* c, std::uint64_t* cons, std::uint64_t* cont) noexcept {
        const auto* r = static_cast<const FixedRxRingType*>(c);
        *cons = r->consumed_head();
        *cont = r->contiguous_tail();
    };
    ops.first_missing = [](const void* c, std::uint64_t exp) noexcept {
        return static_cast<const FixedRxRingType*>(c)->sack().first_missing_count(exp);
    };
    return ops;
}

Result<std::shared_ptr<UdpRxImpl>> open_fixed_udp_subscriber(
    const std::shared_ptr<UdpFixedChannelImpl>& ch, std::size_t consumer_index,
    std::span<const FixedRxLaneOps> lane_ops) noexcept;
}  // namespace salias::detail::udp

namespace salias {

template <Mode M>
class Subscriber<M, RawPayloadSchema, Transport::Udp> {
    static constexpr bool kSingleProducer = (M == Mode::FifoSpsc || M == Mode::FifoSpmc);
    static constexpr std::uint32_t kDefaultLaneBatch = 32;

public:
    Subscriber() noexcept = default;
    Subscriber(const Subscriber&) noexcept = default;
    Subscriber& operator=(const Subscriber&) noexcept = default;
    Subscriber(Subscriber&& other) noexcept
        : rx_(std::move(other.rx_)),
          lanes_(std::exchange(other.lanes_, {})),
    last_sm_pos_(std::exchange(other.last_sm_pos_, nullptr)),
    sm_threshold_bytes_(std::exchange(other.sm_threshold_bytes_, 0)),
    rr_cursor_(std::exchange(other.rr_cursor_, nullptr)),
    profile_(other.profile_) {}
    Subscriber& operator=(Subscriber&& other) noexcept {
        if (this != &other) {
            rx_ = std::move(other.rx_);
            lanes_ = std::exchange(other.lanes_, {});
            last_sm_pos_ = std::exchange(other.last_sm_pos_, nullptr);
            sm_threshold_bytes_ = std::exchange(other.sm_threshold_bytes_, 0);
            rr_cursor_ = std::exchange(other.rr_cursor_, nullptr);
            profile_ = other.profile_;
        }
        return *this;
    }

    [[nodiscard]] std::optional<Message> try_recv() noexcept {
        if (!rx_ || lanes_.empty()) return std::nullopt;
        auto pumped = detail::udp::pump_udp_rx(rx_.get());
        if (!pumped && !has_any_readable_frames()) return std::nullopt;
        const std::uint64_t now_ns = pumped ? *pumped : detail::udp::udp_monotonic_now_ns();
        return read_next(now_ns);
    }

    void release(const Message& message) noexcept {
        if (!rx_ || lanes_.empty()) return;
        const std::size_t idx =
            kSingleProducer ? 0u : std::min<std::size_t>(message.producer_id, lanes_.size() - 1u);
        lanes_[idx].release_message(message);
        maybe_send_sparse_sm(idx);
    }

    template <detail::WireMessage T>
    Result<std::optional<T>> try_recv_copy() noexcept {
        auto received = try_recv_checked_fixed(sizeof(T));
        if (!received) return unexpected(received.error());
        if (!*received) return std::optional<T>{};
        const T value = detail::copy_from_bytes<T>((**received).payload);
        release(**received);
        return std::optional<T>{value};
    }

    template <std::uint32_t Chunk, std::uint32_t MaxMessages = Chunk,
              std::uint32_t LaneBatch = (Chunk < kDefaultLaneBatch ? Chunk : kDefaultLaneBatch),
              class Handler>
      requires(Chunk > 0 && MaxMessages > 0 && LaneBatch > 0 &&
               requires(Handler& handle, const Message& msg) { { handle(msg) } noexcept; })
    std::size_t poll(Handler&& handler) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }
        if (!rx_ || lanes_.empty()) return 0;

        auto pumped = detail::udp::pump_udp_rx(rx_.get());
        if (!pumped && !has_any_readable_frames()) return 0;
        const std::uint64_t now_ns = pumped ? *pumped : detail::udp::udp_monotonic_now_ns();

        std::uint32_t total = 0;
        if constexpr (kSingleProducer) {
            auto& ring = lanes_[0];
            while (total < MaxMessages) {
                const std::uint32_t end = total + std::min(Chunk, MaxMessages - total);
                const std::uint32_t start = total;
                while (total < end) {
                    auto msg = ring.try_read(now_ns);
                    if (!msg) break;
                    handler(std::as_const(*msg));
                    ++total;
                }
                if (total != start) ring.release_to_read_cursor();
                maybe_send_sparse_sm(0);
                if (total < end) break;
            }
        } else {
            const std::size_t num_lanes = lanes_.size();
            std::size_t empty_lanes = 0;
            while (total < MaxMessages && empty_lanes < num_lanes) {
                const std::size_t idx = *rr_cursor_;
                auto& ring = lanes_[idx];
                const std::uint32_t burst_limit =
                    std::min<std::uint32_t>({Chunk, LaneBatch, MaxMessages - total});
                std::uint32_t burst = 0;
                while (burst < burst_limit) {
                    auto msg = ring.try_read(now_ns);
                    if (!msg) break;
                    handler(std::as_const(*msg));
                    ++burst;
                }
                if (burst > 0) ring.release_to_read_cursor();
                maybe_send_sparse_sm(idx);
                if (burst > 0) {
                    total += burst;
                    empty_lanes = 0;
                    if (burst == burst_limit) {
                        *rr_cursor_ = (idx + 1) % num_lanes;
                    }
                } else {
                    ++empty_lanes;
                    *rr_cursor_ = (idx + 1) % num_lanes;
                }
            }
        }
        return total;
    }

    template <class Handler>
    requires requires(Handler& handle, const Message& msg) { { handle(msg) } noexcept; }
    std::size_t poll(Handler&& handler) noexcept {
        return (profile_ == Profile::LowLatency) ? poll<8>(std::forward<Handler>(handler))
                                                 : poll<32>(std::forward<Handler>(handler));
    }

    [[nodiscard]] std::uint64_t expired_messages() const noexcept {
        if (!rx_ || lanes_.empty()) return 0;
        std::uint64_t sum = 0;
        for (const auto& lane : lanes_) sum += lane.expired_messages();
        return sum;
    }

    Result<void> progress() noexcept {
        if (!rx_) return unexpected(Error::BadConfig);
        auto r = detail::udp::pump_udp_rx(rx_.get(), /*force_mux_poll=*/true);
        if (!r) return unexpected(r.error());
        const Error sticky = detail::udp::udp_rx_sticky_error(rx_.get());
        if (sticky != Error::Ok) return unexpected(sticky);
        return {};
    }

    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return detail::udp::udp_rx_mtu(rx_.get());
    }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return detail::udp::udp_local_endpoint(rx_.get());
    }
    [[nodiscard]] int native_handle() const noexcept {
        return rx_ ? detail::udp::udp_rx_native_handle(rx_.get()) : -1;
    }

    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return rx_ ? detail::udp::udp_rx_next_timeout(rx_.get()) : std::chrono::nanoseconds::zero();
    }

    Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
        if (!rx_) return unexpected(Error::BadConfig);
        return detail::udp::udp_rx_wait_ready(rx_.get(), timeout);
    }

private:
    explicit Subscriber(detail::udp::VarRxBinding binding) noexcept
        : rx_(std::move(binding.handle)),
          lanes_(binding.lanes),
          last_sm_pos_(binding.last_sm_pos),
          sm_threshold_bytes_(binding.sm_threshold_bytes),
          rr_cursor_(binding.rr_cursor),
          profile_(binding.profile) {}

    std::optional<Message> read_next(std::uint64_t now_ns) noexcept {
        if constexpr (kSingleProducer) {
            return read_lane(0, now_ns);
        } else {
            const std::size_t n = lanes_.size();
            for (std::size_t step = 0; step < n; ++step) {
                const std::size_t idx = (*rr_cursor_ + step) % n;
                if (auto msg = read_lane(idx, now_ns)) {
                    *rr_cursor_ = (idx + 1) % n;
                    return msg;
                }
            }
            return std::nullopt;
        }
    }

    std::optional<Message> read_lane(std::size_t idx, std::uint64_t now_ns) noexcept {
        auto& lane = lanes_[idx];
        const auto before = lane.consumed_head();
        auto msg = lane.try_read(now_ns);
        if (lane.consumed_head() != before) maybe_send_sparse_sm(idx);
        return msg;
    }

    void maybe_send_sparse_sm(std::size_t lane_idx) noexcept {
        const std::uint64_t consumed = lanes_[lane_idx].consumed_head();
        if (last_sm_pos_ != nullptr && sm_threshold_bytes_ > 0) {
            if (consumed - last_sm_pos_[lane_idx] >= sm_threshold_bytes_) {
                last_sm_pos_[lane_idx] = consumed;
                detail::udp::notify_udp_rx_consumed(rx_.get(), lane_idx, consumed);
            }
        }
    }

    [[nodiscard]] bool has_any_readable_frames() const noexcept {
        if constexpr (kSingleProducer) {
            return lanes_[0].has_readable_frames();
        } else {
            return std::ranges::any_of(lanes_, &detail::udp::UdpVarRxRing::has_readable_frames);
        }
    }

    Result<std::optional<Message>> try_recv_checked_fixed(std::size_t expected_size) noexcept {
        if (!rx_ || lanes_.empty()) return unexpected(Error::BadConfig);
        auto pumped = detail::udp::pump_udp_rx(rx_.get());
        if (pumped || has_any_readable_frames()) {
            const std::uint64_t now_ns = pumped ? *pumped : detail::udp::udp_monotonic_now_ns();
            if (auto msg = read_next(now_ns)) {
                if (msg->payload.size() != expected_size) {
                    release(*msg);
                    return unexpected(Error::PayloadSizeMismatch);
                }
                return msg;
            }
        }
        if (!pumped) return unexpected(pumped.error());
        const Error sticky = detail::udp::udp_rx_sticky_error(rx_.get());
        if (sticky != Error::Ok) return unexpected(sticky);
        return std::optional<Message>{};
    }

    std::shared_ptr<detail::udp::UdpRxImpl> rx_{};
    std::span<detail::udp::UdpVarRxRing> lanes_{};
    std::uint64_t* last_sm_pos_ = nullptr;
    std::size_t sm_threshold_bytes_ = 0;
    std::size_t* rr_cursor_ = nullptr;
    Profile profile_ = Profile::Throughput;

    template <Mode, class, Transport>
    friend class Channel;
    template <Mode, class, Transport>
    friend class Subscriber;
};

template <Mode M, detail::WireSchema Schema>
class Subscriber<M, Schema, Transport::Udp> {
public:
    using T = typename Schema::message_type;

    Subscriber() noexcept = default;

    template <std::uint32_t... Limits, class Handler>
    requires(sizeof...(Limits) <= 3 && ((Limits > 0) && ...) &&
             requires(Handler& handle, const T& value) { { handle(value) } noexcept; })
    std::size_t poll(Handler&& handler) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }
        std::size_t delivered = 0;
        subscriber_.template poll<Limits...>([&](const Message& msg) noexcept {
          if (msg.payload.size() == sizeof(T)) {
            const T value = detail::copy_from_bytes<T>(msg.payload);
            handler(value);
            ++delivered;
            }
        });
        return delivered;
    }

    Result<std::optional<T>> try_recv_copy() noexcept {
        return subscriber_.template try_recv_copy<T>();
    }

    [[nodiscard]] std::uint64_t expired_messages() const noexcept {
        return subscriber_.expired_messages();
    }

    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return subscriber_.effective_mtu_bytes();
    }
    Result<void> progress() noexcept { return subscriber_.progress(); }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return subscriber_.local_endpoint(); }
    [[nodiscard]] int native_handle() const noexcept { return subscriber_.native_handle(); }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return subscriber_.next_timeout();
    }
    Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
        return subscriber_.wait_ready(timeout);
    }

private:
    explicit Subscriber(Subscriber<M, RawPayloadSchema, Transport::Udp> subscriber) noexcept
        : subscriber_(std::move(subscriber)) {}

    Subscriber<M, RawPayloadSchema, Transport::Udp> subscriber_;

    template <Mode, class, Transport>
    friend class Channel;
};

}  // namespace salias
