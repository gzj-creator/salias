/**
 * @file include/salias/detail/both/both_publisher.hpp
 * @brief Transport::Both 发布端外观：写热路径 100% 直通本机 SHM Publisher（零系统调用、零双写拷贝）。
 */
#pragma once

#include <chrono>
#include <concepts>
#include <cstddef>
#include <atomic>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"
#include "salias/publisher.hpp"

namespace salias::detail::both {

// 多个本机端点可以同时请求步进，只有取得执行权的线程访问网络状态机。
class BridgeState {
public:
    virtual ~BridgeState() = default;
    bool step() noexcept {
        if (busy_.test(std::memory_order_relaxed) || busy_.test_and_set(std::memory_order_acquire)) return false;
        const bool work = drive_once();
        busy_.clear(std::memory_order_release);
        return work;
    }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        if (busy_.test(std::memory_order_relaxed) || busy_.test_and_set(std::memory_order_acquire)) return {};
        auto timeout = timeout_impl();
        constexpr auto retry = std::chrono::microseconds{50};
        if (backpressured_ && (timeout == std::chrono::nanoseconds::zero() || timeout > retry)) {
            timeout = retry;
        }
        busy_.clear(std::memory_order_release);
        return timeout;
    }
    // 仅在启动专用线程之前调用。业务订阅者只持有终止通知，避免延长 socket 的生命周期。
    std::shared_ptr<const std::atomic<Error>> share_terminal_error() {
        terminal_ = std::make_shared<std::atomic<Error>>(Error::Ok);
        return terminal_;
    }
    // DedicatedThread 的执行权由 BridgePump 独占。
    bool drive_once() noexcept {
        backpressured_ = false;
        const bool work = drive();
        if (batch_forwarded_) forwarded_.fetch_add(std::exchange(batch_forwarded_, 0), std::memory_order_relaxed);
        if (batch_dropped_) dropped_remote_.fetch_add(std::exchange(batch_dropped_, 0), std::memory_order_relaxed);
        return work;
    }
    // 后台线程已经退出。仍持有订阅端的调用方可以排空 SHM 并结束等待。
    void finish_ingress() noexcept {
        if (!failed()) fail(Error::SessionLost);
    }
    virtual int native_handle() const noexcept = 0;
    virtual EndpointAddress local_endpoint() const noexcept = 0;
    virtual std::uint16_t effective_mtu_bytes() const noexcept = 0;

    // Inline 阻塞接收也要驱动网络。短等待后复查 SHM 背压。
    void wait_input() const noexcept;
    [[nodiscard]] Result<bool> bridge_status() const noexcept {
        const Error error = error_.load(std::memory_order_acquire);
        if (error != Error::Ok) return unexpected(error);
        return ready_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::uint64_t forwarded_messages() const noexcept {
        return forwarded_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t dropped_remote_messages() const noexcept {
        return dropped_remote_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] bool drain_local_on_error() const noexcept {
        return drain_local_ && !shm_lost_.load(std::memory_order_acquire);
    }
    bool fail_session_lost() noexcept {
        shm_lost_.store(true, std::memory_order_release);
        return fail(Error::SessionLost);
    }

protected:
    explicit BridgeState(BothBackpressurePolicy policy, bool egress) noexcept
        : strict_(policy == BothBackpressurePolicy::StrictReliable),
          drain_local_(egress && !strict_) {}

    template <class Endpoint>
    bool check_idle(const Endpoint& endpoint) noexcept {
        if (++idle_checks_ < 256u) return true;
        idle_checks_ = 0;
        return endpoint.alive() || fail_session_lost();
    }
    std::uint32_t idle_checks_ = 0;

    bool strict() const noexcept { return strict_; }
    bool failed() const noexcept { return error_.load(std::memory_order_relaxed) != Error::Ok; }
    bool fail(Error error) noexcept {
        error_.store(error, std::memory_order_release);
        if (terminal_) terminal_->store(error, std::memory_order_release);
        return false;
    }
    bool can_read_local(Result<void> control, bool ready) noexcept {
        if (!control) fail(control.error());
        if (failed()) return drain_local_;
        return admitted(ready);
    }
    bool admitted(bool ready) noexcept {
        bool latched = ready_.load(std::memory_order_relaxed);
        if (ready && !latched) {
            ready_.store(true, std::memory_order_release);
            latched = true;
        }
        return latched || !strict_;
    }
    // 返回 true 才能释放源消息。严格模式只有临时背压可在下一轮重试。
    bool finish_frame(Error error, std::size_t count = 1) noexcept {
        if (error == Error::Ok) {
            batch_forwarded_ += count;
        } else if (!strict_) {
            batch_dropped_ += count;
        } else if (error == Error::BackPressured) {
            backpressured_ = true;
            return false;
        } else {
            return fail(error);
        }
        return true;
    }

private:
    virtual bool drive() noexcept = 0;
    virtual std::chrono::nanoseconds timeout_impl() const noexcept = 0;
    mutable std::atomic_flag busy_{};
    std::shared_ptr<std::atomic<Error>> terminal_;
    std::size_t batch_forwarded_ = 0;
    std::size_t batch_dropped_ = 0;
    bool backpressured_ = false;
    bool strict_;
    bool drain_local_;
    std::atomic<bool> shm_lost_{false};
    std::atomic<bool> ready_{false};
    std::atomic<Error> error_{Error::Ok};
    std::atomic<std::uint64_t> forwarded_{0};
    std::atomic<std::uint64_t> dropped_remote_{0};
};

}  // namespace salias::detail::both

namespace salias {

template <Mode M, class Schema>
class PublishClaim<M, Schema, Transport::Both> {
public:
    PublishClaim(PublishClaim&&) noexcept = default;
    PublishClaim& operator=(PublishClaim&&) noexcept = default;
    PublishClaim(const PublishClaim&) = delete;
    PublishClaim& operator=(const PublishClaim&) = delete;

    [[nodiscard]] std::span<std::byte> payload() noexcept { return inner_.payload(); }

private:
    explicit PublishClaim(PublishClaim<M, Schema, Transport::Ipc> inner) noexcept
        : inner_(std::move(inner)) {}

    PublishClaim<M, Schema, Transport::Ipc> inner_;

    template <Mode, class, Transport>
    friend class Publisher;
};

template <Mode M>
class Publisher<M, RawPayloadSchema, Transport::Both> {
public:
    using ClaimType = PublishClaim<M, RawPayloadSchema, Transport::Both>;

    Publisher(Publisher&&) noexcept = default;
    Publisher& operator=(Publisher&&) noexcept = default;
    Publisher(const Publisher&) = default;
    Publisher& operator=(const Publisher&) = default;

    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(std::size_t payload_len, Writer&& write) noexcept {
        return shm_pub_.try_publish(payload_len, std::forward<Writer>(write));
    }

    [[nodiscard]] Result<ClaimType> try_claim(std::size_t payload_len) noexcept {
        auto c = shm_pub_.try_claim(payload_len);
        if (!c) return unexpected(c.error());
        return ClaimType(std::move(*c));
    }

    [[nodiscard]] Result<ClaimType> try_claim_for(std::size_t payload_len,
                                                  std::chrono::nanoseconds ttl) noexcept {
        auto c = shm_pub_.try_claim_for(payload_len, ttl);
        if (!c) return unexpected(c.error());
        return ClaimType(std::move(*c));
    }

    Result<void> commit(ClaimType&& claim) noexcept {
        return shm_pub_.commit(std::move(claim.inner_));
    }

    Result<void> send(std::span<const std::byte> payload) noexcept {
        return shm_pub_.send(payload);
    }

    Result<void> send_for(std::span<const std::byte> payload,
                          std::chrono::nanoseconds ttl) noexcept {
        return shm_pub_.send_for(payload, ttl);
    }

    template <detail::WireMessage T>
    requires (!std::convertible_to<const T&, std::span<const std::byte>>)
  Result<void> send(const T& value) noexcept {
        return shm_pub_.send(value);
    }

    template <detail::WireMessage T>
    requires (!std::convertible_to<const T&, std::span<const std::byte>>)
  Result<void> send_for(const T& value, std::chrono::nanoseconds ttl) noexcept {
        return shm_pub_.send_for(value, ttl);
    }

    Result<std::size_t> send_batch(std::span<const std::span<const std::byte>> payloads) noexcept {
        return shm_pub_.send_batch(payloads);
    }

    Result<std::size_t> send_batch_for(std::span<const std::span<const std::byte>> payloads,
                                       std::chrono::nanoseconds ttl) noexcept {
        return shm_pub_.send_batch_for(payloads, ttl);
    }

    /// Inline 模式下在当前线程推进 SHM -> UDP 桥接步进（DedicatedThread 模式下为空操作）
    bool progress() noexcept {
        return hooks_ ? hooks_->step() : false;
    }
    [[nodiscard]] int native_handle() const noexcept {
        return hooks_ ? hooks_->native_handle() : -1;
    }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return hooks_ ? hooks_->next_timeout() : std::chrono::nanoseconds::zero();
    }
    [[nodiscard]] bool alive() const noexcept { return shm_pub_.alive(); }

private:
    Publisher(Publisher<M, RawPayloadSchema, Transport::Ipc> shm_pub,
              std::shared_ptr<detail::both::BridgeState> hooks) noexcept
        : shm_pub_(std::move(shm_pub)), hooks_(std::move(hooks)) {}

    Publisher<M, RawPayloadSchema, Transport::Ipc> shm_pub_;
    std::shared_ptr<detail::both::BridgeState> hooks_{};

    template <Mode, class, Transport>
    friend class Channel;
};

template <Mode M, detail::WireSchema Schema>
class Publisher<M, Schema, Transport::Both> {
public:
    using T = typename Schema::message_type;
    using ClaimType = PublishClaim<M, Schema, Transport::Both>;

    Publisher(Publisher&&) noexcept = default;
    Publisher& operator=(Publisher&&) noexcept = default;
    Publisher(const Publisher&) = default;
    Publisher& operator=(const Publisher&) = default;

    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(Writer&& write) noexcept {
        return shm_pub_.try_publish(std::forward<Writer>(write));
    }

    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
  Result<void> send(U&& value) noexcept {
        return shm_pub_.send(std::forward<U>(value));
    }

    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
  Result<void> send_for(U&& value, std::chrono::nanoseconds ttl) noexcept {
        return shm_pub_.send_for(std::forward<U>(value), ttl);
    }

    [[nodiscard]] Result<ClaimType> try_claim() noexcept {
        auto c = shm_pub_.try_claim();
        if (!c) return unexpected(c.error());
        return ClaimType(std::move(*c));
    }

    [[nodiscard]] Result<ClaimType> try_claim_for(std::chrono::nanoseconds ttl) noexcept {
        auto c = shm_pub_.try_claim_for(ttl);
        if (!c) return unexpected(c.error());
        return ClaimType(std::move(*c));
    }

    Result<void> commit(ClaimType&& claim) noexcept {
        return shm_pub_.commit(std::move(claim.inner_));
    }

    bool progress() noexcept {
        return hooks_ ? hooks_->step() : false;
    }
    [[nodiscard]] int native_handle() const noexcept {
        return hooks_ ? hooks_->native_handle() : -1;
    }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
        return hooks_ ? hooks_->next_timeout() : std::chrono::nanoseconds::zero();
    }
    [[nodiscard]] bool alive() const noexcept { return shm_pub_.alive(); }

private:
    Publisher(Publisher<M, Schema, Transport::Ipc> shm_pub,
              std::shared_ptr<detail::both::BridgeState> hooks) noexcept
        : shm_pub_(std::move(shm_pub)), hooks_(std::move(hooks)) {}

    Publisher<M, Schema, Transport::Ipc> shm_pub_;
    std::shared_ptr<detail::both::BridgeState> hooks_{};

    template <Mode, class, Transport>
    friend class Channel;
};

}  // namespace salias
