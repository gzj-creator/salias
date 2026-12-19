/**
 * @file include/salias/detail/both/both_subscriber.hpp
 * @brief Transport::Both 订阅端外观：直通本机 SHM Subscriber，并在 Inline Ingress 模式下自动步进拉包。
 */
#pragma once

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

namespace salias {

template <Mode M>
class Subscriber<M, RawPayloadSchema, Transport::Both> {
 public:
  Subscriber() noexcept = default;

  [[nodiscard]] std::optional<Message> try_recv() noexcept {
    if (inline_ingress_ && hooks_ && hooks_->step_fn) (void)hooks_->step_fn();
    return shm_sub_.try_recv();
  }

  template <detail::WireMessage T>
  Result<std::optional<T>> try_recv_copy() noexcept {
    if (inline_ingress_ && hooks_ && hooks_->step_fn) (void)hooks_->step_fn();
    return shm_sub_.template try_recv_copy<T>();
  }

  [[nodiscard]] std::uint64_t expired_messages() const noexcept {
    return shm_sub_.expired_messages();
  }

  Message recv() noexcept { return shm_sub_.recv(); }

  template <detail::WireMessage T>
  Result<T> recv_copy() noexcept {
    return shm_sub_.template recv_copy<T>();
  }

  void release(const Message& message) noexcept { shm_sub_.release(message); }

  template <std::uint32_t... Limits, class Handler>
    requires(sizeof...(Limits) <= 2 && ((Limits > 0) && ...) &&
             requires(Handler& handle, const Message& msg) { { handle(msg) } noexcept; })
  std::size_t poll(Handler&& handler) noexcept {
    if (inline_ingress_ && hooks_ && hooks_->step_fn) (void)hooks_->step_fn();
    return shm_sub_.template poll<Limits...>(std::forward<Handler>(handler));
  }

  bool progress() noexcept {
    return (hooks_ && hooks_->step_fn) ? hooks_->step_fn() : false;
  }
  [[nodiscard]] int native_handle() const noexcept {
    return (hooks_ && hooks_->fd_fn) ? hooks_->fd_fn() : -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return (hooks_ && hooks_->timeout_fn) ? hooks_->timeout_fn() : std::chrono::nanoseconds::zero();
  }

 private:
  Subscriber(Subscriber<M, RawPayloadSchema, Transport::Ipc> shm_sub,
             std::shared_ptr<detail::both::InlineBridgeHooks> hooks,
             bool inline_ingress) noexcept
      : shm_sub_(std::move(shm_sub)),
        hooks_(std::move(hooks)),
        inline_ingress_(inline_ingress) {}

  Subscriber<M, RawPayloadSchema, Transport::Ipc> shm_sub_;
  std::shared_ptr<detail::both::InlineBridgeHooks> hooks_{};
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
    if (inline_ingress_ && hooks_ && hooks_->step_fn) (void)hooks_->step_fn();
    return shm_sub_.template poll<Limits...>(std::forward<Handler>(handler));
  }

  Result<std::optional<T>> try_recv_copy() noexcept {
    if (inline_ingress_ && hooks_ && hooks_->step_fn) (void)hooks_->step_fn();
    return shm_sub_.try_recv_copy();
  }

  Result<T> recv_copy() noexcept { return shm_sub_.recv_copy(); }

  [[nodiscard]] std::uint64_t expired_messages() const noexcept {
    return shm_sub_.expired_messages();
  }

  bool progress() noexcept {
    return (hooks_ && hooks_->step_fn) ? hooks_->step_fn() : false;
  }
  [[nodiscard]] int native_handle() const noexcept {
    return (hooks_ && hooks_->fd_fn) ? hooks_->fd_fn() : -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return (hooks_ && hooks_->timeout_fn) ? hooks_->timeout_fn() : std::chrono::nanoseconds::zero();
  }

 private:
  Subscriber(Subscriber<M, Schema, Transport::Ipc> shm_sub,
             std::shared_ptr<detail::both::InlineBridgeHooks> hooks,
             bool inline_ingress) noexcept
      : shm_sub_(std::move(shm_sub)),
        hooks_(std::move(hooks)),
        inline_ingress_(inline_ingress) {}

  Subscriber<M, Schema, Transport::Ipc> shm_sub_;
  std::shared_ptr<detail::both::InlineBridgeHooks> hooks_{};
  bool inline_ingress_ = false;

  template <Mode, class, Transport>
  friend class Channel;
};

}  // namespace salias
