/**
 * @file include/salias/detail/both/both_subscriber.hpp
 * @brief Transport::Both 订阅端外观：直通本机 SHM Subscriber，并在 Inline Ingress 模式下自动步进拉包。
 */
#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "salias/config.hpp"
#include "salias/detail/both/both_publisher.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"
#include "salias/subscriber.hpp"

namespace salias::detail::both {
template <class T, class Receive>
Result<T> wait_copy(BridgeState& bridge, Receive receive) noexcept {
    for (;;) {
        auto result = receive();
        if (!result) return unexpected(result.error());
        if (*result) return Result<T>(std::in_place, **result);
        if (auto status = bridge.bridge_status(); !status) {
            auto retry = receive();
            if (!retry) return unexpected(retry.error());
            if (*retry) return Result<T>(std::in_place, **retry);
            return unexpected(status.error());
        }
        bridge.wait_input();
    }
}
}  // namespace salias::detail::both

namespace salias {

template <Mode M>
class Subscriber<M, RawPayloadSchema, Transport::Both> {
public:
    Subscriber() noexcept = default;

    [[nodiscard]] std::optional<Message> try_recv() noexcept {
        if (inline_ingress_ && hooks_) (void)hooks_->step();
        return shm_sub_.try_recv();
    }

    template <detail::WireMessage T>
    Result<std::optional<T>> try_recv_copy() noexcept {
        if (inline_ingress_ && hooks_) (void)hooks_->step();
        return shm_sub_.template try_recv_copy<T>();
    }

    [[nodiscard]] std::uint64_t expired_messages() const noexcept {
        return shm_sub_.expired_messages();
    }

    Message recv() noexcept { return recv_result().value_or(Message{}); }

    [[nodiscard]] Result<Message> recv_result() noexcept {
        if (terminal_) {
            return shm_sub_.recv_until_error(*terminal_);
        }
        if (!inline_ingress_ || !hooks_) return shm_sub_.recv_result();
        for (;;) {
            if (auto msg = try_recv()) return *msg;
            const bool shm_alive = shm_sub_.alive();
            const auto status = hooks_->bridge_status();
            if (!shm_alive || !status) {
                if (auto msg = try_recv()) return *msg;
                return unexpected(!shm_alive ? Error::SessionLost : status.error());
            }
            hooks_->wait_input();
        }
    }

    template <detail::WireMessage T>
    Result<T> recv_copy() noexcept {
        if (terminal_) return shm_sub_.template copy_until_error<T>(*terminal_);
        if (!inline_ingress_ || !hooks_) return shm_sub_.template recv_copy<T>();
        return detail::both::wait_copy<T>(*hooks_, [&]() -> Result<std::optional<T>> {
            auto r = try_recv_copy<T>();
            if (!r || *r) return r;
            if (!shm_sub_.alive()) {
                auto retry = try_recv_copy<T>();
                if (!retry || *retry) return retry;
                return unexpected(Error::SessionLost);
            }
            return r;
        });
    }

    [[nodiscard]] bool alive() const noexcept { return shm_sub_.alive(); }

    void release(const Message& message) noexcept { shm_sub_.release(message); }

    template <std::uint32_t... Limits, class Handler>
    requires(sizeof...(Limits) <= 2 && ((Limits > 0) && ...) &&
             requires(Handler& handle, const Message& msg) { { handle(msg) } noexcept; })
    std::size_t poll(Handler&& handler) noexcept {
        if (inline_ingress_ && hooks_) (void)hooks_->step();
        return shm_sub_.template poll<Limits...>(std::forward<Handler>(handler));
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

private:
    Subscriber(Subscriber<M, RawPayloadSchema, Transport::Ipc> shm_sub,
               std::shared_ptr<detail::both::BridgeState> hooks,
               bool ingress, std::shared_ptr<const std::atomic<Error>> terminal) noexcept
        : shm_sub_(std::move(shm_sub)),
          hooks_(std::move(hooks)),
          terminal_(std::move(terminal)),
          inline_ingress_(ingress && hooks_) {}

    Subscriber<M, RawPayloadSchema, Transport::Ipc> shm_sub_;
    std::shared_ptr<detail::both::BridgeState> hooks_{};
    std::shared_ptr<const std::atomic<Error>> terminal_{};
    bool inline_ingress_ = false;

    template <Mode, class, Transport>
    friend class Channel;
};

template <Mode M, detail::WireSchema Schema>
class Subscriber<M, Schema, Transport::Both> {
public:
    using T = typename Schema::message_type;

    Subscriber() noexcept = default;

    template <std::uint32_t... Limits, class Handler>
    requires(sizeof...(Limits) <= 2 && ((Limits > 0) && ...) &&
             requires(Handler& handle, const T& value) { { handle(value) } noexcept; })
    std::size_t poll(Handler&& handler) noexcept {
        if (inline_ingress_ && hooks_) (void)hooks_->step();
        return shm_sub_.template poll<Limits...>(std::forward<Handler>(handler));
    }

    Result<std::optional<T>> try_recv_copy() noexcept {
        if (inline_ingress_ && hooks_) (void)hooks_->step();
        return shm_sub_.try_recv_copy();
    }

    Result<T> recv_copy() noexcept {
        if (terminal_) {
            return shm_sub_.subscriber_.template copy_until_error<T>(*terminal_);
        }
        if (!inline_ingress_ || !hooks_) return shm_sub_.recv_copy();
        return detail::both::wait_copy<T>(*hooks_, [&]() -> Result<std::optional<T>> {
          auto r = try_recv_copy();
          if (!r || *r) return r;
          if (!shm_sub_.alive()) {
            auto retry = try_recv_copy();
            if (!retry || *retry) return retry;
            return unexpected(Error::SessionLost);
            }
          return r;
        });
    }

    [[nodiscard]] bool alive() const noexcept { return shm_sub_.alive(); }

    [[nodiscard]] std::uint64_t expired_messages() const noexcept {
        return shm_sub_.expired_messages();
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

private:
    Subscriber(Subscriber<M, Schema, Transport::Ipc> shm_sub,
               std::shared_ptr<detail::both::BridgeState> hooks,
               bool ingress, std::shared_ptr<const std::atomic<Error>> terminal) noexcept
        : shm_sub_(std::move(shm_sub)),
          hooks_(std::move(hooks)),
          terminal_(std::move(terminal)),
          inline_ingress_(ingress && hooks_) {}

    Subscriber<M, Schema, Transport::Ipc> shm_sub_;
    std::shared_ptr<detail::both::BridgeState> hooks_{};
    std::shared_ptr<const std::atomic<Error>> terminal_{};
    bool inline_ingress_ = false;

    template <Mode, class, Transport>
    friend class Channel;
};

}  // namespace salias
