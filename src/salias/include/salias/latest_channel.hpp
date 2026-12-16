/**
 * @file src/salias/include/salias/latest_channel.hpp
 * @brief 静态配置容量与丢旧水位的 IPC fanout 通道。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <type_traits>
#include <utility>

#include "salias/channel.hpp"

namespace salias {

/**
 * @brief 保留每个 producer 最新窗口的 IPC fanout 通道。
 * @tparam Capacity 每个 producer ring 的字节容量，须符合 Channel 容量约束。
 * @tparam HighWatermarkPercent 环内保留窗口占容量的百分比，默认 90%。
 * @tparam Schema 固定消息 schema；默认 RawPayloadSchema 表示变长 raw payload。
 *
 * 默认订阅者可跳过已移出保留窗口的旧消息；也可为指定订阅者选择 Reliable，
 * 此时其未读消息不会被覆盖，慢订阅者会对生产者施加背压。消费者正在借用的 Message
 * 会被 pin，在 release 前生产者不会覆盖其 payload；pin 暂时阻止写入时仍返回 BackPressured。
 * 保留水位按完整帧计算（含 8 字节帧头与对齐），单帧超出水位返回 MessageTooLarge。
 * 同一订阅端每个 producer ring 同时最多持有一个单条借用或一批 poll 借用。
 * Config::publication_window 必须为 0，因为 LatestMpmc 使用保留水位而非消费者游标背压；
 * 可用 Config::publication_window_messages 进一步限制保留帧数。
 * 若保留水位连一条 Schema 消息都放不下，创建时返回 BadConfig。
 */
template <std::size_t Capacity, std::uint32_t HighWatermarkPercent = 90,
          class Schema = RawPayloadSchema>
class LatestMpmcChannel {
  static_assert(Capacity > 0, "LatestMpmcChannel capacity must be greater than zero");
  static_assert(HighWatermarkPercent > 0 && HighWatermarkPercent <= 100,
                "LatestMpmcChannel watermark must be in [1, 100]");
  static_assert(std::is_same_v<Schema, RawPayloadSchema> || detail::WireSchema<Schema>,
                "LatestMpmcChannel Schema must be RawPayloadSchema or a valid WireSchema");

  using ChannelType = Channel<Mode::LatestMpmc, Schema>;

 public:
  /**
   * @brief 创建通道；容量与丢旧水位由模板参数固定。
   * @param config 设置名称、发布和订阅数量、消息数窗口及大页。
   *        字节容量和水位由模板指定。保留默认 profile，publication_window 须为 0。
   */
  static Result<LatestMpmcChannel> create(const Config& config) {
    auto channel = create_channel(config);
    if (!channel) return std::unexpected(channel.error());
    return LatestMpmcChannel(std::move(*channel));
  }

  /**
   * @brief 连接通道，并校验共享容量与本类型模板参数一致。
   */
  static Result<LatestMpmcChannel> connect(std::string_view name) {
    auto channel = connect_channel(name);
    if (!channel) {
      return std::unexpected(channel.error());
    }
    if (channel->capacity() != Capacity ||
        channel->high_watermark_percent() != HighWatermarkPercent) {
      return std::unexpected(Error::BadConfig);
    }
    return LatestMpmcChannel(std::move(*channel));
  }

  LatestMpmcChannel(LatestMpmcChannel&&) noexcept = default;
  LatestMpmcChannel& operator=(LatestMpmcChannel&&) noexcept = default;
  LatestMpmcChannel(const LatestMpmcChannel&) = default;
  LatestMpmcChannel& operator=(const LatestMpmcChannel&) = default;

  /// @return 当前存活的已注册订阅槽数量。
  std::uint32_t connected_consumer_count() const noexcept {
    return channel_.connected_consumer_count();
  }

  /// @return 创建绑定到该通道的丢旧发布端。
  [[nodiscard]] auto publisher() noexcept { return channel_.publisher(); }

  /// 默认跳过保留窗口外的旧消息。选 Reliable 时，慢读者会对发布者施加背压。
  /// 槽位耗尽返回 NoSubscriberSlots，分配失败返回 OutOfMemory。
  [[nodiscard]] auto subscriber(SubscriptionPolicy policy = SubscriptionPolicy::DropOldest) noexcept {
    return channel_.subscribe(policy);
  }

  /// @return 编译期固定的 ring 容量。
  static constexpr std::size_t capacity() noexcept { return Capacity; }

  /// @return 编译期固定的丢旧水位比例。
  static constexpr std::uint32_t high_watermark_percent() noexcept { return HighWatermarkPercent; }

 private:
  static Result<ChannelType> create_channel(const Config& config) {
    if constexpr (std::is_same_v<Schema, RawPayloadSchema>) {
      return ChannelType::create_with_schema(config, detail::kRawPayloadSchema, Capacity,
                                             HighWatermarkPercent);
    } else {
      return ChannelType::create_with_schema(config, Capacity, HighWatermarkPercent);
    }
  }

  static Result<ChannelType> connect_channel(std::string_view name) {
    if constexpr (std::is_same_v<Schema, RawPayloadSchema>) {
      return ChannelType::connect_with_schema(name, detail::kRawPayloadSchema);
    } else {
      return ChannelType::connect_with_schema(name);
    }
  }

  explicit LatestMpmcChannel(ChannelType channel) noexcept : channel_(std::move(channel)) {}

  ChannelType channel_;
};

}  // namespace salias
