/**
 * @file src/salias/include/salias/channel.hpp
 * @brief salias 公共 API 的具名 IPC 通道句柄。
 * @details 位于 L7 公共外观层，Channel 是用户访问整个 IPC 栈的入口。
 *          create() 负责创建并拥有共享内存段（经 L0 平台层 mmap/memfd_create/huge page），
 *          初始化环形缓冲和流控状态；connect() 作为对端连接已有通道，
 *          在映射环形区前校验共享元数据版本一致性。Channel 持有共享状态的
 *          std::shared_ptr<ChannelState>，多个 Channel 句柄可共享同一底层通道；
 *          引用计数归零时释放共享资源。模板参数 M 选择通道协议（FIFO/Ordered、
 *          MPSC/Fanout）。线程安全：Channel 句柄本身可被多线程持有与拷贝，
 *          但 publisher()/subscriber() 返回的端点各自有独立的线程安全契约。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <utility>

#include "salias/config.hpp"
#include "salias/error.hpp"
#include "salias/publisher.hpp"
#include "salias/subscriber.hpp"

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {

namespace detail {
namespace both {
struct BridgeAccess;
}
std::size_t ipc_publication_window(const Config& config) noexcept;
}

// 前向声明：通道的共享状态实现细节，定义于 L5 channel 实现层，公共头仅暴露指针。
template <Mode M>
struct ChannelState;
template <Mode M, class Schema, Transport Backend>
class Channel;

/**
 * @brief 具名 IPC 通道句柄，连接生产者与消费者的核心抽象。
 * @details 通过共享内存实现进程间通信。生命周期由 std::shared_ptr<ChannelState> 管理：
 *          所有本地句柄析构后解除映射。持久通道仍可按原名挂载。支持移动与拷贝，
 *          拷贝共享底层状态。模板参数 M 编译期固定协议，消除运行时分发开销。
 */
template <Mode M>
class Channel<M, RawPayloadSchema> {
 public:
  /**
   * @brief 创建并拥有一条具名 IPC 通道。
   * @param config 通道配置；name 必须非空。capacity 须为 2 的幂及系统页大小的整数倍；
   *               使用显式大页时还须为所选大页大小的整数倍。
   * @retval Channel 创建成功的通道句柄。
   * @retval Error::PlatformFail 平台层（mmap/memfd_create）失败。
   * @retval Error::BadConfig 配置非法（name 为空或容量不合法）。
   * @retval Error::OutOfMemory 创建通道状态时动态内存分配失败。
   * @note 模板参数 M 决定排序与拓扑，Config::profile 选择提交协议。
   *       创建成功后该进程成为通道 owner，负责初始化共享元数据。
   */
  static Result<Channel> create(const Config& config) noexcept;

  /// 创建或挂载配置一致的已有通道，保留已提交消息、原有订阅和游标。
  static Result<Channel> open_or_create(const Config& config) noexcept;

  /// 退役并移除本账号、同模式、同 schema 的持久通道，唤醒阻塞接收者。
  static Result<void> unlink(std::string_view name) noexcept;

  /**
   * @brief 连接已有或即将创建的具名 IPC 通道。
   * @param name 通道名称，需与 create() 时一致。
   * @retval Channel 连接成功的通道句柄。
   * @retval Error::NotFound 通道不存在。
   * @retval Error::VersionMismatch 共享元数据版本与当前编译版本不一致。
   * @retval Error::OutOfMemory 连接通道状态时动态内存分配失败。
   * @note 会有限等待 owner 发布 ready 标记，并在映射环形区前校验共享元数据。
   *       连接者不拥有共享段，仅映射并附加为生产者/消费者。
   */
  static Result<Channel> connect(std::string_view name) noexcept;

  /// @brief 移动构造通道句柄；底层共享状态保持有效。
  Channel(Channel&&) noexcept = default;
  /// @brief 移动赋值通道句柄；底层共享状态保持有效。
  Channel& operator=(Channel&&) noexcept = default;
  /// @brief 拷贝构造通道句柄并共享底层通道状态。
  Channel(const Channel&) = default;
  /// @brief 拷贝赋值通道句柄并共享底层通道状态。
  Channel& operator=(const Channel&) = default;

  /// 独占一个发布槽。耗尽返回 NoPublisherSlots，分配失败返回 OutOfMemory。
  /// 端点副本共享进度，须串行使用。全部预留都已提交时，最后一个副本析构后归还槽位。
  [[nodiscard]] Result<Publisher<M>> publisher() noexcept;

  /// 从注册时的预留尾开始接收。耗尽返回 NoSubscriberSlots，分配失败返回 OutOfMemory。
  /// 同一端点及其副本须串行使用，最后一个副本析构时注销。
  [[nodiscard]] Result<Subscriber<M>> subscriber() noexcept;

  /**
   * @brief 返回当前仍存活的已注册订阅者数量。
   * @return 共享控制块中进程仍存活的已注册订阅槽数。
   * @note 该值不等于可分配槽位数；进程退出槽位可在后续注册时回收。
   *       进程身份按 PID 与启动标识核对，操作系统暂时无法读取启动标识时退化为 PID 存活检查。
   */
  std::uint32_t connected_consumer_count() const noexcept;

  /// @return 共享通道中每个 producer ring 的字节容量。
  std::size_t capacity() const noexcept;
  /// @return 创建者指定的发布协议。连接方自动采用同一协议。
  [[nodiscard]] Profile profile() const noexcept;

  /// @return 每个发布环的有效在途字节上限。已移出的句柄返回 0。
  [[nodiscard]] std::size_t publication_window() const noexcept;

  /// 持久通道检查就绪状态，Scoped 还要求创建进程未确认死亡。
  [[nodiscard]] bool alive() const noexcept;

 private:
  friend struct detail::both::BridgeAccess;
  Result<Subscriber<M>> open_subscriber(bool egress) noexcept;
  static Result<Channel> create_with_schema(
      const Config& config, detail::SchemaDescriptor schema, bool open_existing = false,
      detail::ShmBridgeSlot bridge = detail::ShmBridgeSlot::None) noexcept;
  void publish_ready() noexcept;
  static Result<void> unlink_with_schema(std::string_view name,
                                         detail::SchemaDescriptor schema) noexcept;
  static Result<Channel> connect_with_schema(std::string_view name,
                                             detail::SchemaDescriptor schema) noexcept;

  /// 封装 create/connect 成功后得到的共享通道状态。
  explicit Channel(std::shared_ptr<ChannelState<M>> state) noexcept;

  std::shared_ptr<ChannelState<M>> state_;

  template <Mode, class, Transport>
  friend class Channel;
};

/** @brief 固定消息 schema 的通道外观，只暴露类型化 publisher/subscriber。 */
template <Mode M, detail::WireSchema Schema>
class Channel<M, Schema> {
 public:
  using T = typename Schema::message_type;

  /// 按 Schema 绑定消息布局。窗口放不下一条普通帧时返回 BadConfig。
  static Result<Channel> create(const Config& config) noexcept {
    auto raw = Channel<M, RawPayloadSchema>::create_with_schema(
        config, detail::schema_descriptor<Schema>());
    if (!raw) return salias::detail::unexpected(raw.error());
    return Channel(std::move(*raw));
  }

  static Result<Channel> open_or_create(const Config& config) noexcept {
    auto raw = Channel<M, RawPayloadSchema>::create_with_schema(
        config, detail::schema_descriptor<Schema>(), true);
    if (!raw) return salias::detail::unexpected(raw.error());
    return Channel(std::move(*raw));
  }

  static Result<void> unlink(std::string_view name) noexcept {
    return Channel<M, RawPayloadSchema>::unlink_with_schema(name, detail::schema_descriptor<Schema>());
  }

  static Result<Channel> connect(std::string_view name) noexcept {
    auto raw = Channel<M, RawPayloadSchema>::connect_with_schema(
        name, detail::schema_descriptor<Schema>());
    if (!raw) return salias::detail::unexpected(raw.error());
    return Channel(std::move(*raw));
  }

  Channel(Channel&&) noexcept = default;
  Channel& operator=(Channel&&) noexcept = default;
  Channel(const Channel&) = default;
  Channel& operator=(const Channel&) = default;

  /// 与变长通道相同的独占发布槽，写入长度由 Schema 决定。
  [[nodiscard]] Result<Publisher<M, Schema>> publisher() noexcept {
    auto raw = channel_.publisher();
    if (!raw) return salias::detail::unexpected(raw.error());
    return Publisher<M, Schema>(std::move(*raw));
  }

  /// 订阅本类型的消息。只返回本地值，不要求手动释放。
  [[nodiscard]] Result<Subscriber<M, Schema>> subscriber() noexcept {
    auto raw = channel_.subscriber();
    if (!raw) return salias::detail::unexpected(raw.error());
    return Subscriber<M, Schema>(std::move(*raw));
  }

  std::uint32_t connected_consumer_count() const noexcept {
    return channel_.connected_consumer_count();
  }

  std::size_t capacity() const noexcept { return channel_.capacity(); }
  [[nodiscard]] Profile profile() const noexcept { return channel_.profile(); }
  [[nodiscard]] std::size_t publication_window() const noexcept {
    return channel_.publication_window();
  }
  [[nodiscard]] bool alive() const noexcept { return channel_.alive(); }

 private:
  friend struct detail::both::BridgeAccess;
  explicit Channel(Channel<M, RawPayloadSchema> channel) noexcept : channel_(std::move(channel)) {}

  Channel<M, RawPayloadSchema> channel_;
};

}  // namespace salias

#if !defined(SALIAS_DETAIL_UDP_CHANNEL_IN_PROGRESS)
#include "salias/detail/udp/udp_channel.hpp"
#if !defined(SALIAS_DETAIL_BOTH_BRIDGE_IN_PROGRESS)
#include "salias/detail/both/both_channel.hpp"
#endif
#endif
