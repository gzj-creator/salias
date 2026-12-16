/**
 * @file src/salias/include/salias/subscriber.hpp
 * @brief 单条借用、复制接收和批量轮询。
 * @details 每个订阅者独立消费。端点副本共用游标，须串行使用。
 *          poll 回调和复制接收自动确认进度。借用视图由调用者显式 release。
 */
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/detail/poll_buffer.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {

// 前向声明：避免循环包含，实现细节定义于 L5 channel / L3 flow 实现层。
template <Mode M, class Schema>
class Channel;
template <Mode M>
struct ChannelState;
template <Mode M>
struct SubscriberEndpoint;
template <Mode M, class Schema = RawPayloadSchema>
class Subscriber;

/**
 * @brief 订阅端，从通道读取消息的消费者接口。
 * @details 封装通道接收端，通过 shared_ptr<SubscriberEndpoint> 共享
 *          通道状态。每个端点持有带 generation 的订阅注册；Subscriber 拷贝共享同一注册，
 *          最后一个副本析构时注销并释放槽位。接收到的 Message 为借用视图，
 *          需通过 release() 释放对应环空间以供生产者回收复用。
 */
template <Mode M>
class Subscriber<M, RawPayloadSchema> {
 public:
  Subscriber() noexcept = default;

  /**
   * @brief 非阻塞尝试接收一条已提交消息。
   * @return 已提交消息的借用视图，或当前无可读消息时返回 std::nullopt。
   * @note 在同一端点继续读取前先 release。回调内不可再次接收或确认同一端点。
   *       LatestMpmc 在同一 producer ring 有未释放借用时跳过该 ring，仍可读取其他 ring。
   */
  std::optional<Message> try_recv() noexcept;

  /**
   * @brief 显式报告 DropOldest 订阅端丢旧的非阻塞接收。
   * @return Message、成功但为空（暂无消息），或 Error::Lagged / Error::BadConfig。
   * @note Lagged 会推进到保留窗口起点，但不返回或借用消息；调用方重试即可接收。
   *       Reliable 订阅端保持背压语义，不会生成 Lagged。无效端点返回 BadConfig。
   */
  Result<std::optional<Message>> try_recv_checked() noexcept
    requires(M == Mode::LatestMpmc)
  {
    return receive_checked();
  }

  /**
   * @brief 按固定类型复制接收一条消息，并自动释放共享 ring 槽位。
   * @tparam T 可按对象表示复制的固定大小消息类型。
   * @return 本地拥有的 T；无消息时返回空 optional。
   * @retval Error::PayloadSizeMismatch payload 大小与 sizeof(T) 不一致；该消息已被消费并释放。
   * @retval Error::Lagged LatestMpmc 丢旧订阅端检测到游标落后于保留窗口。
   * @note 该接口不为消息分配堆内存，但会产生一次 payload memcpy。T 及其成员不得包含进程内指针。
   */
  template <detail::WireMessage T>
  Result<std::optional<T>> try_recv_copy() noexcept {
    auto received = receive_checked();
    if (!received) {
      return std::unexpected(received.error());
    }
    if (!*received) {
      return std::optional<T>{};
    }

    return copy_received<T>(**received);
  }

  /// @return DropOldest 端点已观测到的淘汰条数；Reliable 端点始终为 0。
  std::uint64_t lagged_messages() const noexcept
    requires(M == Mode::LatestMpmc);
  /// @return DropOldest 端点主动跳过的保留消息条数；Reliable 端点始终为 0。
  std::uint64_t skipped_messages() const noexcept
    requires(M == Mode::LatestMpmc);
  /// @return 此端点在当前进程中跳过的过期消息数。
  std::uint64_t expired_messages() const noexcept;

  /**
   * @brief 将 DropOldest 订阅端的指定 producer ring 推进到最新已提交帧，保留该帧未读。
   * @return 推进的消息条数（淘汰 + 主动跳过），或 BackPressured / BadConfig。
   * @note 有未释放借用或淘汰竞争时返回 BackPressured，不改变进度或计数。
   *       仅支持 LatestMpmc 的 DropOldest 订阅端；Reliable 端点、非法索引、无效端点和
   *       可靠通道不提供该操作。
   *       仅对该 ring 的已发布快照生效，后续写入仍可能淘汰目标帧。
   */
  Result<std::uint64_t> skip_to_latest(std::uint32_t producer_id = 0) noexcept
    requires(M == Mode::LatestMpmc);

  /**
   * @brief 阻塞等待直到有一条已提交消息可读，并返回借用的 payload 视图。
   * @return 有效端点等待并返回可读消息。默认构造或移出的端点直接返回空 Message。
   * @note 调用者处理完后必须通过 release() 释放消息占用的环形空间。
   *       内部先自旋再等待通知。该调用没有超时或取消，需自行控制退出时用 poll 或 try_recv。
   */
  Message recv() noexcept;

  /**
   * @brief 阻塞等待并按固定类型复制接收一条消息。
   * @tparam T 可按对象表示复制的固定大小消息类型。
   * @return 本地拥有的 T；不可恢复错误直接返回。
   * @retval Error::PayloadSizeMismatch 首条收到的消息长度不匹配；该消息已释放。
   * @retval Error::BadConfig 当前端点无效。
   * @note 与 try_recv_copy() 一样不分配堆内存，返回值脱离共享 ring 生命周期有效。
   */
  template <detail::WireMessage T>
  Result<T> recv_copy() noexcept {
    if (!valid()) {
      return std::unexpected(Error::BadConfig);
    }

    const Message message = recv();
    return copy_received<T>(message);
  }

  /**
   * @brief 释放此前收到的消息，使通道可以复用对应环形空间。
   * @param message 此前从本 Subscriber 收到的消息引用。
   * @note 传入其他通道的消息不属于受支持用法，行为未定义。
   *       release 推进消费者进度，使生产者可回收对应 ring 槽位。
   */
  void release(const Message& message) noexcept;

  /// 一次最多处理 MaxMessages 条，每 Chunk 条确认一次，未满也会返回。
  /// 省略总数时等于 Chunk。全部省略时 Throughput / Latest 为 32，LowLatency 为 8。
  /// 消息只在回调期间可用。不要在回调中手动 release 或重入同一端点。
  template <std::uint32_t Chunk, std::uint32_t MaxMessages = Chunk, class Handler>
    requires(Chunk > 0 && MaxMessages > 0 && requires(Handler& handle, const Message& msg) {
      { handle(msg) } noexcept;
    })
  std::size_t poll(Handler&& handler) noexcept {
    if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
      if (!handler) return 0;
    }
    constexpr auto count = std::min(Chunk, MaxMessages);
    detail::PollMessageBuffer<count> storage;
    auto* messages = storage.data();
    std::uint32_t total = 0;
    while (total < MaxMessages) {
      const auto limit = std::min(count, MaxMessages - total);
      const auto got = fetch_batch(messages, limit);
      if (!got) break;
      for (std::size_t i = 0; i < got; ++i) handler(std::as_const(messages[i]));
      flush_batch();
      total += static_cast<std::uint32_t>(got);
    }
    return total;
  }

  template <class Handler>
    requires requires(Handler& handle, const Message& msg) { { handle(msg) } noexcept; }
  std::size_t poll(Handler&& handler) noexcept {
    return low_latency() ? poll<8>(handler) : poll<32>(handler);
  }

 private:
  Result<std::optional<Message>> receive_checked() noexcept;
  bool valid() const noexcept;
  bool low_latency() const noexcept;

  template <detail::WireMessage T>
  Result<T> copy_received(const Message& message) noexcept {
    if (message.payload.size() != sizeof(T)) {
      release(message);
      return std::unexpected(Error::PayloadSizeMismatch);
    }

    const T value = detail::copy_from_bytes<T>(message.payload);
    release(message);
    return Result<T>{std::in_place, value};
  }

  /// 批量取回最多 cap 条已提交消息到 out[]，只推进消费者本地进度，不发布给生产者。
  /// 返回取回条数；返回 0 表示当前无可读消息。配合 flush_batch() 使用。
  std::size_t fetch_batch(Message* out, std::uint32_t cap) noexcept;

  /// 把本批消费进度发布给生产者，使其可回收环空间。
  void flush_batch() noexcept;

  /// 创建绑定到共享通道状态的订阅端，可携带 MPMC fanout 订阅索引。
  explicit Subscriber(std::shared_ptr<SubscriberEndpoint<M>> endpoint) noexcept;

  Result<std::optional<Message>> try_recv_checked_fixed(std::uint32_t payload_size) noexcept;
  Message recv_fixed(std::uint32_t payload_size) noexcept;
  Result<std::uint64_t> skip_to_latest_fixed(std::uint32_t producer_id,
                                             std::uint32_t payload_size) noexcept;

  std::shared_ptr<SubscriberEndpoint<M>> endpoint_;  ///< 共享通道状态的订阅端句柄。

  template <Mode, class>
  friend class Channel;  ///< Channel 通过私有构造创建 Subscriber。
  template <Mode, class>
  friend class Subscriber;  ///< Schema-bound facade 使用固定 schema 的解析路径。
};

/** @brief Schema-bound subscriber that returns owned values and exposes no borrowed payload API. */
template <Mode M, detail::WireSchema Schema>
class Subscriber<M, Schema> {
 public:
  using T = typename Schema::message_type;

  Subscriber() noexcept = default;

  /// 逐条复制出已校验 schema 的值，确认时机与变长消息的 poll 相同。
  template <std::uint32_t... Limits, class Handler>
    requires(sizeof...(Limits) <= 2 && ((Limits > 0) && ...) &&
             requires(Handler& handle, const T& value) { { handle(value) } noexcept; })
  std::size_t poll(Handler&& handler) noexcept {
    if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
      if (!handler) return 0;
    }
    return subscriber_.template poll<Limits...>([&](const Message& msg) noexcept {
      const T value = detail::copy_from_bytes<T>(msg.payload);
      handler(value);
    });
  }

  Result<std::optional<T>> try_recv_copy() noexcept {
    auto received = subscriber_.try_recv_checked_fixed(sizeof(T));
    if (!received) {
      return std::unexpected(received.error());
    }
    if (!*received) {
      return std::optional<T>{};
    }

    const T value = detail::copy_from_bytes<T>((**received).payload);
    subscriber_.release(**received);
    return std::optional<T>{value};
  }

  Result<T> recv_copy() noexcept {
    if (!subscriber_.valid()) {
      return std::unexpected(Error::BadConfig);
    }
    const Message message = subscriber_.recv_fixed(sizeof(T));
    const T value = detail::copy_from_bytes<T>(message.payload);
    subscriber_.release(message);
    return Result<T>{std::in_place, value};
  }

  std::uint64_t lagged_messages() const noexcept
    requires(M == Mode::LatestMpmc) { return subscriber_.lagged_messages(); }
  std::uint64_t skipped_messages() const noexcept
    requires(M == Mode::LatestMpmc) { return subscriber_.skipped_messages(); }
  std::uint64_t expired_messages() const noexcept { return subscriber_.expired_messages(); }

  Result<std::uint64_t> skip_to_latest(std::uint32_t producer_id = 0) noexcept
    requires(M == Mode::LatestMpmc) {
    return subscriber_.skip_to_latest_fixed(producer_id, sizeof(T));
  }

 private:
  explicit Subscriber(Subscriber<M, RawPayloadSchema> subscriber) noexcept
      : subscriber_(std::move(subscriber)) {}

  Subscriber<M, RawPayloadSchema> subscriber_;

  template <Mode, class>
  friend class Channel;
};

}  // namespace salias
