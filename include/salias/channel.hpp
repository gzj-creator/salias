/**
 * @file include/salias/channel.hpp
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

    /**
     * @brief 创建或挂载配置一致的已有具名 IPC 通道。
     * @param config 通道配置，须与已有通道的容量、协议及 schema 一致。
     * @return 成功返回通道句柄（保留已提交消息、原有订阅与游标），失败返回错误码。
     */
    static Result<Channel> open_or_create(const Config& config) noexcept;

    /**
     * @brief 退役并移除本账号下同模式、同 schema 的持久通道，并唤醒阻塞接收者。
     * @param name 待移除的通道名称。
     * @return 成功返回空结果，失败返回错误码。
     */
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

    /**
     * @brief 打开并独占一个发布槽位。
     * @retval Publisher<M> 创建成功的发布端句柄。
     * @retval Error::NoPublisherSlots 发布槽位已耗尽。
     * @retval Error::OutOfMemory 分配发布端状态失败。
     * @note 端点副本共享进度，须串行使用；全部预留提交且最后一个副本析构后归还槽位。
     */
    [[nodiscard]] Result<Publisher<M>> publisher() noexcept;

    /**
     * @brief 打开一个订阅端，从注册时的预留尾开始接收消息。
     * @retval Subscriber<M> 创建成功的订阅端句柄。
     * @retval Error::NoSubscriberSlots 订阅槽位已耗尽。
     * @retval Error::OutOfMemory 分配订阅端状态失败。
     * @note 同一端点及其副本须串行使用，最后一个副本析构时注销。
     */
    [[nodiscard]] Result<Subscriber<M>> subscriber() noexcept;

    /**
     * @brief 返回当前仍存活的已注册订阅者数量。
     * @return 共享控制块中进程仍存活的已注册订阅槽数。
     * @note 该值不等于可分配槽位数；进程退出槽位可在后续注册时回收。
     *       进程身份按 PID 与启动标识核对，操作系统暂时无法读取启动标识时退化为 PID 存活检查。
     */
    std::uint32_t connected_consumer_count() const noexcept;

    /**
     * @brief 返回共享通道中每个 producer ring 的字节容量。
     * @return 单环字节容量；无效或已移出句柄返回 0。
     */
    std::size_t capacity() const noexcept;

    /**
     * @brief 返回通道使用的发布协议 Profile。
     * @return 创建者指定的 Profile；连接方自动采用同一协议。
     */
    [[nodiscard]] Profile profile() const noexcept;

    /**
     * @brief 返回每个发布环的有效在途字节上限。
     * @return 在途字节上限；已移出的句柄返回 0。
     */
    [[nodiscard]] std::size_t publication_window() const noexcept;

    /**
     * @brief 检查通道当前是否仍处于存活就绪状态。
     * @return 持久通道检查就绪状态，Scoped 通道额外要求创建进程未确认死亡。
     */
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

/**
 * @brief 固定消息 Schema 的具名 IPC 通道外观，只暴露类型化发布者与订阅者。
 * @tparam M 通道传输协议模式。
 * @tparam Schema 应用声明的 wire schema。
 */
template <Mode M, detail::WireSchema Schema>
class Channel<M, Schema> {
public:
    using T = typename Schema::message_type;

    /**
     * @brief 按 Schema 绑定消息布局并创建具名 IPC 通道。
     * @param config 通道配置；窗口放不下一条普通帧时返回 Error::BadConfig。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<Channel> create(const Config& config) noexcept {
        auto raw = Channel<M, RawPayloadSchema>::create_with_schema(
            config, detail::schema_descriptor<Schema>());
        if (!raw) return salias::detail::unexpected(raw.error());
        return Channel(std::move(*raw));
    }

    /**
     * @brief 创建或挂载同 Schema、配置一致的已有具名 IPC 通道。
     * @param config 通道配置。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<Channel> open_or_create(const Config& config) noexcept {
        auto raw = Channel<M, RawPayloadSchema>::create_with_schema(
            config, detail::schema_descriptor<Schema>(), true);
        if (!raw) return salias::detail::unexpected(raw.error());
        return Channel(std::move(*raw));
    }

    /**
     * @brief 退役并移除同模式、同 Schema 的持久通道。
     * @param name 待移除的通道名称。
     * @return 成功返回空结果，失败返回错误码。
     */
    static Result<void> unlink(std::string_view name) noexcept {
        return Channel<M, RawPayloadSchema>::unlink_with_schema(name, detail::schema_descriptor<Schema>());
    }

    /**
     * @brief 连接已有具名 IPC 通道并校验 Schema 兼容性。
     * @param name 通道名称。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<Channel> connect(std::string_view name) noexcept {
        auto raw = Channel<M, RawPayloadSchema>::connect_with_schema(
            name, detail::schema_descriptor<Schema>());
        if (!raw) return salias::detail::unexpected(raw.error());
        return Channel(std::move(*raw));
    }

    /// @brief 移动构造通道句柄。
    Channel(Channel&&) noexcept = default;
    /// @brief 移动赋值通道句柄。
    Channel& operator=(Channel&&) noexcept = default;
    /// @brief 拷贝构造通道句柄并共享底层状态。
    Channel(const Channel&) = default;
    /// @brief 拷贝赋值通道句柄并共享底层状态。
    Channel& operator=(const Channel&) = default;

    /**
     * @brief 打开独占的类型化发布端，写入长度由 Schema 决定。
     * @return 成功返回类型化发布端，失败返回错误码。
     */
    [[nodiscard]] Result<Publisher<M, Schema>> publisher() noexcept {
        auto raw = channel_.publisher();
        if (!raw) return salias::detail::unexpected(raw.error());
        return Publisher<M, Schema>(std::move(*raw));
    }

    /**
     * @brief 打开类型化订阅端，只返回本地值，无需手动释放。
     * @return 成功返回类型化订阅端，失败返回错误码。
     */
    [[nodiscard]] Result<Subscriber<M, Schema>> subscriber() noexcept {
        auto raw = channel_.subscriber();
        if (!raw) return salias::detail::unexpected(raw.error());
        return Subscriber<M, Schema>(std::move(*raw));
    }

    /// @brief 返回当前仍存活的已注册订阅者数量。
    std::uint32_t connected_consumer_count() const noexcept {
        return channel_.connected_consumer_count();
    }

    /// @brief 返回每个 producer ring 的字节容量。
    std::size_t capacity() const noexcept { return channel_.capacity(); }
    /// @brief 返回通道的发布协议 Profile。
    [[nodiscard]] Profile profile() const noexcept { return channel_.profile(); }
    /// @brief 返回每个发布环的有效在途字节上限。
    [[nodiscard]] std::size_t publication_window() const noexcept {
        return channel_.publication_window();
    }
    /// @brief 检查通道当前是否存活就绪。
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
