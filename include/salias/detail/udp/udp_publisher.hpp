/**
 * @file include/salias/detail/udp/udp_publisher.hpp
 * @brief Transport::Udp 变长与定长发布端内联热路径（纯 C++20，零 OS 系统头，零原子指令）。
 * @details try_claim / commit / try_publish / send / send_batch 在用户编译单元直接操作非原子三游标
 *          UdpVarTxRing / UdpFixedTxRing，并通过轻量级 step_*_tx 非阻塞推进 SLUD v2 网络引擎。
 */
#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/detail/common/channel_error.hpp"
#include "salias/detail/common/channel_message.hpp"
#include "salias/detail/common/expected.hpp"
#include "salias/detail/common/ring_error.hpp"
#include "salias/detail/udp/udp_fixed_ring.hpp"
#include "salias/detail/udp/udp_var_ring.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"
#include "salias/publisher.hpp"

namespace salias::detail::udp {

struct UdpVarChannelImpl;

struct UdpFixedChannelImpl;
struct UdpTxImpl;
struct UdpRxImpl;

inline constexpr Error map_udp_publish_error(channel::PublishError err) noexcept {
    switch (err) {
        case channel::PublishError::Ok:
            return Error::Ok;
        case channel::PublishError::BackPressured:
            return Error::BackPressured;
        case channel::PublishError::MessageTooLarge:
            return Error::MessageTooLarge;
        case channel::PublishError::BadConfig:
            return Error::BadConfig;
    }
    return Error::BadConfig;
}

inline constexpr Error map_udp_ring_error(ring::FastRingError err) noexcept {
    switch (err) {
        case ring::FastRingError::BackPressured:
            return Error::BackPressured;
        case ring::FastRingError::MessageTooLarge:
            return Error::MessageTooLarge;
        case ring::FastRingError::PayloadSizeMismatch:
            return Error::PayloadSizeMismatch;
        case ring::FastRingError::Lagged:
            return Error::Lagged;
        default:
            return Error::BadConfig;
    }
}

// 由 src/udp/udp_channel.cpp 实现的底层非阻塞钩子（严禁暴露 OS Socket 类型）
std::uint64_t udp_monotonic_now_ns() noexcept;

inline std::uint64_t udp_deadline(std::chrono::nanoseconds ttl) noexcept {
    const auto now = udp_monotonic_now_ns();
    const auto available = std::numeric_limits<std::uint64_t>::max() - now;
    return now + std::min(available, static_cast<std::uint64_t>(ttl.count()));
}

enum class ControlPoll { Always, Automatic, AlreadyPolled };

struct VarTxBinding {
    std::shared_ptr<UdpTxImpl> handle{};
    UdpVarTxRing* ring = nullptr;
    const std::size_t* flush_threshold_bytes = nullptr;
    bool* auto_flush = nullptr;
};

Result<std::size_t> normalize_ring_bytes(std::size_t requested) noexcept;
Result<std::shared_ptr<UdpVarChannelImpl>> open_var_udp_channel(
    Mode mode, const UdpConfig& config, SchemaDescriptor schema, bool is_connect,
    std::uint16_t override_consumers = 0) noexcept;
EndpointAddress var_udp_local_endpoint(const UdpVarChannelImpl* ch) noexcept;
std::size_t var_udp_capacity(const UdpVarChannelImpl* ch) noexcept;
Profile var_udp_profile(const UdpVarChannelImpl* ch) noexcept;
std::size_t var_udp_publication_window(const UdpVarChannelImpl* ch) noexcept;
std::uint32_t var_udp_connected_consumers(const UdpVarChannelImpl* ch) noexcept;

Result<VarTxBinding> open_var_udp_publisher(const std::shared_ptr<UdpVarChannelImpl>& ch,
                                            std::size_t producer_index,
                                            std::size_t required_frame_bytes = 0) noexcept;
EndpointAddress udp_local_endpoint(const UdpTxImpl* tx) noexcept;
Result<void> step_udp_tx(UdpTxImpl* tx, bool flush_now,
                              ControlPoll poll = ControlPoll::Always) noexcept;
bool udp_tx_ready(const UdpTxImpl* tx) noexcept;
std::uint16_t udp_tx_mtu(const UdpTxImpl* tx) noexcept;
Error udp_tx_sticky_error(const UdpTxImpl* tx) noexcept;
int udp_tx_native_handle(const UdpTxImpl* tx) noexcept;
std::chrono::nanoseconds udp_tx_next_timeout(const UdpTxImpl* tx) noexcept;
Result<void> udp_tx_wait_ready(UdpTxImpl* tx, std::chrono::milliseconds timeout) noexcept;
void set_udp_tx_auto_flush(UdpTxImpl* tx, bool enabled) noexcept;
std::size_t udp_tx_coalesce_packets(const UdpTxImpl* tx) noexcept;

// 定长环无虚函数类型擦除回调表（使任意用户 sizeof(T)/CapacitySlots 在用户 TU 内联操作环，同时复用 libsalias.a 网络栈）
struct FixedSlicePair {
    std::span<const std::byte> first{};
    std::span<const std::byte> second{};
    std::size_t slot_count = 0;
};

struct FixedTxRingOps {
    void* ctx = nullptr;
    FixedSlicePair (*slice_slots)(const void* ctx, std::uint64_t start_seq,
                                  std::size_t max_slots) noexcept = nullptr;
    void (*advance_sent)(void* ctx, std::uint64_t new_sent) noexcept = nullptr;
    void (*advance_acked)(void* ctx, std::uint64_t new_acked) noexcept = nullptr;
    void (*set_remote_window)(void* ctx, std::size_t slots) noexcept = nullptr;
    void (*read_cursors)(const void* ctx, std::uint64_t* acked, std::uint64_t* sent,
                         std::uint64_t* committed) noexcept = nullptr;
};

template <class FixedTxRingType>
FixedTxRingOps make_fixed_tx_ops(FixedTxRingType* ring) noexcept {
    FixedTxRingOps ops{};
    ops.ctx = ring;
    ops.slice_slots = [](const void* c, std::uint64_t start, std::size_t max_s) noexcept {
        const auto s = static_cast<const FixedTxRingType*>(c)->slice_slots(start, max_s);
        return FixedSlicePair{s.first, s.second, s.slot_count};
    };
    ops.advance_sent = [](void* c, std::uint64_t s) noexcept {
        static_cast<FixedTxRingType*>(c)->advance_sent(s);
    };
    ops.advance_acked = [](void* c, std::uint64_t a) noexcept {
        static_cast<FixedTxRingType*>(c)->advance_acked(a);
    };
    ops.set_remote_window = [](void* c, std::size_t w) noexcept {
        static_cast<FixedTxRingType*>(c)->set_remote_window_slots(w);
    };
    ops.read_cursors = [](const void* c, std::uint64_t* a, std::uint64_t* s,
                          std::uint64_t* cm) noexcept {
        const auto* r = static_cast<const FixedTxRingType*>(c);
        *a = r->acked_head();
        *s = r->sent_cursor();
        *cm = r->committed_tail();
    };
    return ops;
}

Result<std::shared_ptr<UdpFixedChannelImpl>> open_fixed_udp_channel(
    std::uint8_t topology, const UdpConfig& config, SchemaDescriptor schema,
    std::size_t capacity_slots, std::size_t producer_count, std::size_t consumer_count,
    bool is_connect) noexcept;
EndpointAddress fixed_udp_local_endpoint(const UdpFixedChannelImpl* ch) noexcept;
std::uint32_t fixed_udp_connected_consumers(const UdpFixedChannelImpl* ch) noexcept;
std::size_t fixed_udp_sm_divisor(const UdpFixedChannelImpl* ch) noexcept;

Result<std::shared_ptr<UdpTxImpl>> open_fixed_udp_publisher(
    const std::shared_ptr<UdpFixedChannelImpl>& ch, std::size_t producer_index,
    FixedTxRingOps ring_ops, bool strict_bridge) noexcept;
Profile fixed_udp_profile(const UdpFixedChannelImpl* ch) noexcept;
const std::size_t* udp_tx_payload(const UdpTxImpl* tx) noexcept;
}  // namespace salias::detail::udp

namespace salias {

template <Mode M>
class PublishClaim<M, RawPayloadSchema, Transport::Udp> {
public:
    PublishClaim(PublishClaim&& other) noexcept
        : owner_(std::exchange(other.owner_, nullptr)),
          claim_(std::exchange(other.claim_, {})),
    committed_(std::exchange(other.committed_, true)) {}

    PublishClaim& operator=(PublishClaim&& other) noexcept {
        if (this != &other) {
            assert(committed_ && "PublishClaim move assignment overwrites an uncommitted claim");
            owner_ = std::exchange(other.owner_, nullptr);
            claim_ = std::exchange(other.claim_, {});
            committed_ = std::exchange(other.committed_, true);
        }
        return *this;
    }

    PublishClaim(const PublishClaim&) = delete;
    PublishClaim& operator=(const PublishClaim&) = delete;

    ~PublishClaim() noexcept {
        assert(committed_ && "UDP PublishClaim destroyed without publisher.commit()");
    }

    [[nodiscard]] std::span<std::byte> payload() noexcept { return claim_.payload; }

private:
    PublishClaim(const detail::udp::UdpTxImpl* owner, channel::Claim claim) noexcept
        : owner_(owner), claim_(claim), committed_(false) {}

    void mark_committed() noexcept {
        owner_ = nullptr;
        claim_ = {};
        committed_ = true;
    }

    const detail::udp::UdpTxImpl* owner_ = nullptr;
    channel::Claim claim_{};
    bool committed_ = true;

    friend class Publisher<M, RawPayloadSchema, Transport::Udp>;
};

template <Mode M>
class Publisher<M, RawPayloadSchema, Transport::Udp> {
public:
    using ClaimType = PublishClaim<M, RawPayloadSchema, Transport::Udp>;

    Publisher() noexcept = default;
    Publisher(const Publisher&) = default;
    Publisher& operator=(const Publisher&) = default;
    Publisher(Publisher&& other) noexcept
        : tx_(std::move(other.tx_)),
          ring_(std::exchange(other.ring_, nullptr)),
          flush_threshold_bytes_(std::exchange(other.flush_threshold_bytes_, nullptr)),
          auto_flush_(std::exchange(other.auto_flush_, nullptr)) {}
    Publisher& operator=(Publisher&& other) noexcept {
        if (this != &other) {
            tx_ = std::move(other.tx_);
            ring_ = std::exchange(other.ring_, nullptr);
            flush_threshold_bytes_ = std::exchange(other.flush_threshold_bytes_, nullptr);
            auto_flush_ = std::exchange(other.auto_flush_, nullptr);
        }
        return *this;
    }

    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(std::size_t payload_len, Writer&& write) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Writer>>) {
            if (!write) return unexpected(Error::BadConfig);
        }
        auto claim = try_claim(payload_len);
        if (!claim) return unexpected(claim.error());
        write(claim->payload());
        return commit(std::move(*claim));
    }

    [[nodiscard]] Result<ClaimType> try_claim(std::size_t payload_len) noexcept {
        if (!tx_ || !ring_) return unexpected(Error::BadConfig);
        if (payload_len > std::numeric_limits<std::uint32_t>::max()) {
            return unexpected(Error::MessageTooLarge);
        }
        const Error sticky = detail::udp::udp_tx_sticky_error(tx_.get());
        if (sticky != Error::Ok) return unexpected(sticky);

        auto claimed = ring_->try_claim(static_cast<std::uint32_t>(payload_len));
        if (!claimed && claimed.error() == channel::PublishError::BackPressured) {
            // 尝试非阻塞吸收对端 SM 推进窗口后重试一次
            auto stepped = detail::udp::step_udp_tx(tx_.get(), true);
            if (!stepped) return unexpected(stepped.error());
            claimed = ring_->try_claim(static_cast<std::uint32_t>(payload_len));
        }
        if (!claimed) return unexpected(detail::udp::map_udp_publish_error(claimed.error()));
        return ClaimType(tx_.get(), *claimed);
    }

    [[nodiscard]] Result<ClaimType> try_claim_for(std::size_t payload_len,
                                                  std::chrono::nanoseconds ttl) noexcept {
        if (!tx_ || !ring_ || ttl.count() < 0) return unexpected(Error::BadConfig);
        if (payload_len > std::numeric_limits<std::uint32_t>::max()) {
            return unexpected(Error::MessageTooLarge);
        }
        const Error sticky = detail::udp::udp_tx_sticky_error(tx_.get());
        if (sticky != Error::Ok) return unexpected(sticky);

        const auto deadline = detail::udp::udp_deadline(ttl);
        auto claimed = ring_->try_claim(static_cast<std::uint32_t>(payload_len), deadline);
        if (!claimed && claimed.error() == channel::PublishError::BackPressured) {
            auto stepped = detail::udp::step_udp_tx(tx_.get(), true);
            if (!stepped) return unexpected(stepped.error());
            claimed = ring_->try_claim(static_cast<std::uint32_t>(payload_len), deadline);
        }
        if (!claimed) return unexpected(detail::udp::map_udp_publish_error(claimed.error()));
        return ClaimType(tx_.get(), *claimed);
    }

    Result<void> commit(ClaimType&& claim) noexcept {
        if (claim.committed_ || !tx_ || !ring_ || claim.owner_ != tx_.get()) {
            return unexpected(Error::BadConfig);
        }
        if (!ring_->commit(claim.claim_)) {
            return unexpected(Error::BadConfig);
        }
        claim.mark_committed();

        if (ring_->unsent_bytes() >= *flush_threshold_bytes_) [[unlikely]] {
            return detail::udp::step_udp_tx(tx_.get(), true, detail::udp::ControlPoll::Automatic);
        }
        return {};
    }

    Result<void> send(std::span<const std::byte> payload) noexcept {
        auto claim = try_claim(payload.size());
        if (!claim) return unexpected(claim.error());
        if (!payload.empty()) {
            std::memcpy(claim->payload().data(), payload.data(), payload.size());
        }
        return commit(std::move(*claim));
    }

    Result<void> send_for(std::span<const std::byte> payload,
                          std::chrono::nanoseconds ttl) noexcept {
        auto claim = try_claim_for(payload.size(), ttl);
        if (!claim) return unexpected(claim.error());
        if (!payload.empty()) {
            std::memcpy(claim->payload().data(), payload.data(), payload.size());
        }
        return commit(std::move(*claim));
    }

    template <detail::WireMessage T>
    requires (!std::convertible_to<const T&, std::span<const std::byte>>)
  Result<void> send(const T& value) noexcept {
        return send(detail::as_bytes(value));
    }

    template <detail::WireMessage T>
    requires (!std::convertible_to<const T&, std::span<const std::byte>>)
  Result<void> send_for(const T& value, std::chrono::nanoseconds ttl) noexcept {
        return send_for(detail::as_bytes(value), ttl);
    }

    /// 批量发布：整批帧在用户态双映射环内无系统调用连续写入，末尾一次性按满 MTU 合包经 sendmmsg 发出！
    Result<std::size_t> send_batch(std::span<const std::span<const std::byte>> payloads) noexcept {
        return send_batch_impl(payloads, std::nullopt);
    }

    Result<std::size_t> send_batch_for(std::span<const std::span<const std::byte>> payloads,
                                       std::chrono::nanoseconds ttl) noexcept {
        if (ttl.count() < 0) return unexpected(Error::BadConfig);
        return send_batch_impl(payloads, detail::udp::udp_deadline(ttl));
    }

    /// 推进控制面（SM/NAK 重传/心跳）并冲刷所有待发环切片。
    Result<void> progress() noexcept {
        if (!tx_) return unexpected(Error::BadConfig);
        return detail::udp::step_udp_tx(tx_.get(), true);
    }

    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return detail::udp::udp_tx_mtu(tx_.get());
    }

    /// Throughput 默认合包，批末须调用 progress()。LowLatency 默认逐条刷新。
    void set_auto_flush(bool enabled) noexcept {
        if (tx_) detail::udp::set_udp_tx_auto_flush(tx_.get(), enabled);
    }
    [[nodiscard]] bool auto_flush() const noexcept { return tx_ && *auto_flush_; }

    [[nodiscard]] EndpointAddress local_endpoint() const noexcept {
        return detail::udp::udp_local_endpoint(tx_.get());
    }
    [[nodiscard]] int native_handle() const noexcept {
        return tx_ ? detail::udp::udp_tx_native_handle(tx_.get()) : -1;
    }

    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return tx_ ? detail::udp::udp_tx_next_timeout(tx_.get()) : std::chrono::nanoseconds::zero();
    }

    Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
        if (!tx_) return unexpected(Error::BadConfig);
        return detail::udp::udp_tx_wait_ready(tx_.get(), timeout);
    }

private:
    explicit Publisher(detail::udp::VarTxBinding binding) noexcept
        : tx_(std::move(binding.handle)),
          ring_(binding.ring),
          flush_threshold_bytes_(binding.flush_threshold_bytes),
          auto_flush_(binding.auto_flush) {}

    Result<std::size_t> send_batch_impl(std::span<const std::span<const std::byte>> payloads,
                                        std::optional<std::uint64_t> deadline) noexcept {
        if (!tx_ || !ring_) return unexpected(Error::BadConfig);
        const Error sticky = detail::udp::udp_tx_sticky_error(tx_.get());
        if (sticky != Error::Ok) return unexpected(sticky);
        if (payloads.empty()) return std::size_t{0};

        for (const auto p : payloads) {
            if (p.size() > std::numeric_limits<std::uint32_t>::max()) {
                return unexpected(Error::MessageTooLarge);
            }
        }

        // 先吸收一次网络返回的控制包，腾出最大滑窗
        if (auto stepped = detail::udp::step_udp_tx(tx_.get(), false); !stepped) {
            return unexpected(stepped.error());
        }

        std::size_t count = 0;
        for (const auto p : payloads) {
            auto pushed = ring_->try_push(p, deadline);
            if (!pushed && !count && pushed.error() == channel::PublishError::BackPressured) {
                auto retry = detail::udp::step_udp_tx(tx_.get(), true);
                if (!retry) return unexpected(retry.error());
                pushed = ring_->try_push(p, deadline);
            }
            if (!pushed) {
                if (count == 0) {
                    return unexpected(detail::udp::map_udp_publish_error(pushed.error()));
                }
                break;
            }
            ++count;
        }

        // 已提交的前缀不能由调用方重发，终止错误由下一次 progress 或发布报告。
        (void)detail::udp::step_udp_tx(tx_.get(), true, detail::udp::ControlPoll::AlreadyPolled);
        return count;
    }

    std::shared_ptr<detail::udp::UdpTxImpl> tx_{};
    detail::udp::UdpVarTxRing* ring_ = nullptr;
    const std::size_t* flush_threshold_bytes_ = nullptr;
    bool* auto_flush_ = nullptr;

    template <Mode, class, Transport>
    friend class Channel;
};

template <Mode M, detail::WireSchema Schema>
class PublishClaim<M, Schema, Transport::Udp> {
public:
    using T = typename Schema::message_type;

    PublishClaim(PublishClaim&&) noexcept = default;
    PublishClaim& operator=(PublishClaim&&) noexcept = default;
    PublishClaim(const PublishClaim&) = delete;
    PublishClaim& operator=(const PublishClaim&) = delete;

    [[nodiscard]] std::span<std::byte> payload() noexcept { return claim_.payload(); }

private:
    explicit PublishClaim(PublishClaim<M, RawPayloadSchema, Transport::Udp> claim) noexcept
        : claim_(std::move(claim)) {}

    PublishClaim<M, RawPayloadSchema, Transport::Udp> claim_;

    template <Mode, class, Transport>
    friend class Publisher;
};

template <Mode M, detail::WireSchema Schema>
class Publisher<M, Schema, Transport::Udp> {
public:
    using T = typename Schema::message_type;
    using ClaimType = PublishClaim<M, Schema, Transport::Udp>;

    Publisher() noexcept = default;

    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(Writer&& write) noexcept {
        return publisher_.try_publish(sizeof(T), std::forward<Writer>(write));
    }

    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
  Result<void> send(U&& value) noexcept {
        return publisher_.send(detail::as_bytes(value));
    }

    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
  Result<void> send_for(U&& value, std::chrono::nanoseconds ttl) noexcept {
        return publisher_.send_for(detail::as_bytes(value), ttl);
    }

    [[nodiscard]] Result<ClaimType> try_claim() noexcept {
        auto claim = publisher_.try_claim(sizeof(T));
        if (!claim) return unexpected(claim.error());
        return ClaimType(std::move(*claim));
    }

    [[nodiscard]] Result<ClaimType> try_claim_for(std::chrono::nanoseconds ttl) noexcept {
        auto claim = publisher_.try_claim_for(sizeof(T), ttl);
        if (!claim) return unexpected(claim.error());
        return ClaimType(std::move(*claim));
    }

    Result<void> commit(ClaimType&& claim) noexcept {
        return publisher_.commit(std::move(claim.claim_));
    }

    [[nodiscard]] std::uint16_t effective_mtu_bytes() const noexcept {
        return publisher_.effective_mtu_bytes();
    }
    Result<void> progress() noexcept { return publisher_.progress(); }
    void set_auto_flush(bool enabled) noexcept { publisher_.set_auto_flush(enabled); }
    [[nodiscard]] bool auto_flush() const noexcept { return publisher_.auto_flush(); }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return publisher_.local_endpoint(); }
    [[nodiscard]] int native_handle() const noexcept { return publisher_.native_handle(); }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return publisher_.next_timeout();
    }
    Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
        return publisher_.wait_ready(timeout);
    }

private:
    explicit Publisher(Publisher<M, RawPayloadSchema, Transport::Udp> publisher) noexcept
        : publisher_(std::move(publisher)) {}

    Publisher<M, RawPayloadSchema, Transport::Udp> publisher_;

    template <Mode, class, Transport>
    friend class Channel;
};

}  // namespace salias
