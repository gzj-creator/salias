/**
 * @file include/salias/detail/both/both_publisher.hpp
 * @brief Transport::Both 发布端外观：写热路径 100% 直通本机 SHM Publisher（零系统调用、零双写拷贝）。
 */
#pragma once

#include <chrono>
#include <concepts>
#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"
#include "salias/publisher.hpp"

namespace salias::detail::both {

struct InlineBridgeHooks {
  std::function<bool()> step_fn{};
  std::function<int()> fd_fn{};
  std::function<std::chrono::nanoseconds()> timeout_fn{};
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
    return (hooks_ && hooks_->step_fn) ? hooks_->step_fn() : false;
  }
  [[nodiscard]] int native_handle() const noexcept {
    return (hooks_ && hooks_->fd_fn) ? hooks_->fd_fn() : -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return (hooks_ && hooks_->timeout_fn) ? hooks_->timeout_fn() : std::chrono::nanoseconds::zero();
  }

 private:
  Publisher(Publisher<M, RawPayloadSchema, Transport::Ipc> shm_pub,
            std::shared_ptr<detail::both::InlineBridgeHooks> hooks) noexcept
      : shm_pub_(std::move(shm_pub)), hooks_(std::move(hooks)) {}

  Publisher<M, RawPayloadSchema, Transport::Ipc> shm_pub_;
  std::shared_ptr<detail::both::InlineBridgeHooks> hooks_{};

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
    return (hooks_ && hooks_->step_fn) ? hooks_->step_fn() : false;
  }
  [[nodiscard]] int native_handle() const noexcept {
    return (hooks_ && hooks_->fd_fn) ? hooks_->fd_fn() : -1;
  }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    return (hooks_ && hooks_->timeout_fn) ? hooks_->timeout_fn() : std::chrono::nanoseconds::zero();
  }

 private:
  Publisher(Publisher<M, Schema, Transport::Ipc> shm_pub,
            std::shared_ptr<detail::both::InlineBridgeHooks> hooks) noexcept
      : shm_pub_(std::move(shm_pub)), hooks_(std::move(hooks)) {}

  Publisher<M, Schema, Transport::Ipc> shm_pub_;
  std::shared_ptr<detail::both::InlineBridgeHooks> hooks_{};

  template <Mode, class, Transport>
  friend class Channel;
};

}  // namespace salias
