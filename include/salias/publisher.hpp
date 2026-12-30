/**
 * @file include/salias/publisher.hpp
 * @brief 发布者通过 send 复制数据或通过 try_publish 在预留区同步写入。
 * @details 需要延后提交时，使用 try_claim 并在同一发布端 commit。
 *          同一发布者及其副本只能串行使用。不同发布者可并行使用。
 */
#pragma once

#include <cassert>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/detail/common/channel_message.hpp"
#include "salias/config.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {
namespace detail::both {
template <Mode, class> class VarIngressEngine;
}

// 前向声明：避免循环包含，实现细节定义于 L5 channel / L3 flow 实现层。
template <Mode M, class Schema = RawPayloadSchema, Transport Backend = Transport::Ipc>
class Channel;
template <Mode M>
struct ChannelState;
template <Mode M>
struct PublisherEndpoint;
template <Mode M, class Schema = RawPayloadSchema, Transport Backend = Transport::Ipc>
class Publisher;
template <Mode M, class Schema = RawPayloadSchema, Transport Backend = Transport::Ipc>
class PublishClaim;

/**
 * @brief 一次零拷贝发布的预留句柄（值对象，不拥有发布端）。
 * @details 由 Publisher::try_claim() 返回，仅保存 ring 内预留位置信息和发布端身份。
 *          用户通过 payload() 写入后必须调用原 Publisher 的 commit(std::move(claim))。
 *          该设计避免每条消息复制 shared_ptr 的原子引用计数。claim 不得比申请它的
 *          Publisher 活得更久；只有携带匹配身份的 Publisher 才能提交。
 *          乱序提交不会越过未提交的空洞，补齐后才连续发布；放弃未提交 claim 不受支持，
 *          会阻塞后续发布。仅可移动、不可拷贝。
 *          committed_ 默认为 true 表示"无需提交"的无效/moved-from 状态；真实 claim
 *          构造时置为 false，提交后置 true。调试构建中未提交即析构会触发断言。
 */
template <Mode M>
class PublishClaim<M, RawPayloadSchema> {
public:
    /// @brief 转移一个尚未提交的发布 claim；来源对象变为无效，不能再提交。
    /// @param other 被转移的 claim，转移后处于 moved-from 状态。
    PublishClaim(PublishClaim&& other) noexcept;
    /// @brief 接管另一个 claim。目标不能持有尚未提交的预留。
    /// @param other 被转移的 claim。
    /// @return *this。
    PublishClaim& operator=(PublishClaim&& other) noexcept;

    PublishClaim(const PublishClaim&) = delete;  ///< 禁止拷贝：claim 独占预留区。
    PublishClaim& operator=(const PublishClaim&) = delete;  ///< 禁止拷贝赋值。

    /// @brief 销毁未提交 claim 时在调试构建中断言；发布端生命周期由调用方保证。
    ~PublishClaim() noexcept;

    /**
     * @brief 返回已预留的 ring 内 payload 写入区。
     * @return 指向共享内存 ring 内写入区的可变 span。
     * @note 调用方必须在 Publisher::commit() 前完成写入，提交、移出或销毁 claim 后不得再访问该 span。
     *       span 指向的内存位于共享内存段，映射在所有进程地址空间。
     */
    std::span<std::byte> payload() noexcept;

private:
    /// 创建仅携带发布端身份与预留位置的 claim；发布端由调用方保证存活。
    PublishClaim(const PublisherEndpoint<M>* owner, channel::Claim claim) noexcept;

    /// @brief 标记 claim 已提交并清空预留描述，避免重复提交。
    void mark_committed() noexcept {
        owner_ = nullptr;
        claim_ = {};
        committed_ = true;
    }

    const PublisherEndpoint<M>* owner_ = nullptr;  ///< 非拥有发布端身份令牌，不参与生命周期管理。
    channel::Claim claim_{};                       ///< 通道层的底层预留描述符。
    bool committed_ = true;  ///< 是否已提交；默认 true 表示无效默认态，真实 claim 为 false。

    friend class Publisher<M, RawPayloadSchema>;  ///< Publisher 通过私有构造创建 PublishClaim。
};

/**
 * @brief 发布端，向通道写入消息的生产者接口。
 * @details 端点共享通道映射。最后一个副本析构前需提交全部预留，之后发布槽可被复用。
 */
template <Mode M>
class Publisher<M, RawPayloadSchema> {
public:
    /**
     * @brief 零拷贝预留并在回调中同步写入 payload 后立即提交。
     * @tparam Writer 满足 noexcept void(std::span<std::byte>) 的写入器。
     * @param payload_len 期望的负载字节数。
     * @param write 预留成功后调用一次的写入回调；失败时不调用。
     * @return 成功返回空结果，失败返回错误码。
     * @note 回调中的可写视图仅在调用期间有效，不得通过端点副本重入或销毁发布者。
     */
    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(std::size_t payload_len, Writer&& write) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Writer>>) {
            if (!write) return salias::detail::unexpected(Error::BadConfig);
        }
        auto claim = try_claim(payload_len);
        if (!claim) return salias::detail::unexpected(claim.error());
        write(claim->payload());
        return commit(std::move(*claim));
    }

    /**
     * @brief 零拷贝预留一条消息的 ring 内 payload 写入区。
     * @param payload_len 期望的负载字节数。
     * @retval PublishClaim 预留成功，用户写入后需调用 Publisher::commit()。
     * @retval Error::BackPressured 字节/消息数流控窗口达上限，或环形缓冲已满。
     * @retval Error::MessageTooLarge payload_len 超过环容量。
     * @note 成功后调用方必须写入 payload 并调用 Publisher::commit() 发布消息。
     */
    Result<PublishClaim<M>> try_claim(std::size_t payload_len) noexcept;

    /**
     * @brief 预留一条带 TTL 的消息；截止时间在调用时采样，之后填充 payload 的时间也计入 TTL。
     * @param payload_len payload 字节数。
     * @param ttl 非负时长；0 表示截止时间立即到达。
     * @retval PublishClaim 成功后写入 payload 并调用 Publisher::commit()。
     * @retval Error::BadConfig ttl 为负数。
     * @note 截止时间存为同主机 CLOCK_MONOTONIC 纳秒值，发布端和订阅端必须运行于同一系统启动周期。
     */
    Result<PublishClaim<M>> try_claim_for(std::size_t payload_len,
                                          std::chrono::nanoseconds ttl) noexcept;

    /**
     * @brief 提交由当前 Publisher 申请的 claim，使帧对外可见。
     * @param claim 已填充的 claim；通过移动语义转移，提交后失效。
     * @pre claim 必须由当前 Publisher（或其副本）申请，且 Publisher 必须存活。
     * @retval Error::BadConfig 已提交、已移出或发布端不匹配。归属不匹配时原端点仍可提交。
     */
    Result<void> commit(PublishClaim<M, RawPayloadSchema>&& claim) noexcept;

    /**
     * @brief 尝试把 payload 作为一条消息发布（内部拷贝后提交）。
     * @param payload 待发布的字节视图。可传入字节容器，长度为零时发送空消息。
     * @return 发布成功返回空结果，失败返回对应错误。
     * @retval Error::BackPressured 字节/消息数流控窗口达上限，或当前无法复用环空间。
     * @retval Error::MessageTooLarge payload 超过环容量。
     */
    Result<void> send(std::span<const std::byte> payload) noexcept;

    /**
     * @brief 发布一条带 TTL 的原始字节消息。
     * @param payload 待发布的字节视图。
     * @param ttl 非负有效时长；截止时间在调用时采样，0 表示立即到期。
     * @return 成功返回空结果，失败返回错误码。
     */
    Result<void> send_for(std::span<const std::byte> payload, std::chrono::nanoseconds ttl) noexcept;

    /**
     * @brief 按固定类型发布一条消息。
     * @tparam T 可按对象表示复制的固定大小消息类型。
     * @param value 待复制到共享 ring 的本地值。
     * @return 发布成功返回空结果，失败返回对应错误。
     * @retval Error::BackPressured 环形缓冲或流控窗口暂时不可用。
     * @retval Error::MessageTooLarge sizeof(T) 超过通道可容纳的单帧大小。
     * @note 该接口不分配堆内存；内部只将 T 的对象表示复制一次到共享 ring。
     *       T 及其成员不得包含进程内指针，发布端和订阅端必须使用兼容的布局。
     */
    template <detail::WireMessage T>
    requires (!std::convertible_to<const T&, std::span<const std::byte>>)
    Result<void> send(const T& value) noexcept {
        return send(detail::as_bytes(value));
    }

    /**
     * @brief 按固定类型发布一条带 TTL 的消息。
     * @tparam T 可按对象表示复制的固定大小消息类型。
     * @param value 待复制到共享 ring 的本地值。
     * @param ttl 从本次调用开始计算的消息有效时长。
     * @return 发布成功返回空结果，失败返回对应错误。
     * @retval Error::BadConfig ttl 为负数。
     * @note 字节容器只发送其内容，其他类型按对象表示复制。
     */
    template <detail::WireMessage T>
    requires (!std::convertible_to<const T&, std::span<const std::byte>>)
    Result<void> send_for(const T& value, std::chrono::nanoseconds ttl) noexcept {
        return send_for(detail::as_bytes(value), ttl);
    }

    /**
     * @brief 尝试按顺序发布一批消息。
     * @param payloads 待发布的负载数组视图，按顺序提交。
     * @retval std::size_t 已成功发布的消息数；等长批次受窗口限制时可能只发布前缀。
     * @retval Error::BackPressured 第一条消息即遭遇背压。
     * @retval Error::MessageTooLarge 第一条消息过大。
     * @note 批量发布减少每条消息的发布开销；返回值为实际发布条数，调用方据此重试剩余。
     */
    Result<std::size_t> send_batch(std::span<const std::span<const std::byte>> payloads) noexcept;

    /**
     * @brief 按顺序发布共用同一 TTL 的消息批次。
     * @param payloads 待发布的负载数组视图。
     * @param ttl 整个批次共用的有效时长（从本次调用时采样）。
     * @return 成功发布的消息条数；背压时返回已发布前缀长度，首条即失败时返回错误码。
     * @note 变长批次按帧逐条提交。
     */
    Result<std::size_t> send_batch_for(std::span<const std::span<const std::byte>> payloads,
                                        std::chrono::nanoseconds ttl) noexcept;

    /**
     * @brief 检查所属通道当前是否处于存活就绪状态。
     * @return 持久通道检查就绪状态，Scoped 通道额外要求创建进程未确认死亡。
     */
    [[nodiscard]] bool alive() const noexcept;

private:
    template <Mode, class> friend class detail::both::VarIngressEngine;
    bool ready() const noexcept;
    Result<std::size_t> send_uniform_batch(std::span<const std::span<const std::byte>> payloads,
                                           std::optional<std::uint64_t> deadline) noexcept;
    Result<std::size_t> send_batch_impl(std::span<const std::span<const std::byte>> payloads,
                                        std::optional<std::uint64_t> deadline) noexcept;
    /// 创建绑定到共享通道状态的发布端。
    explicit Publisher(std::shared_ptr<PublisherEndpoint<M>> endpoint) noexcept;

    std::shared_ptr<PublisherEndpoint<M>> endpoint_;  ///< 共享通道状态的发布端句柄。

    friend class Channel<M, RawPayloadSchema>;  ///< Channel 通过私有构造创建 Publisher。
    template <Mode, class, Transport>
    friend class Publisher;
};

/**
 * @brief 绑定固定 Schema 的零拷贝发布预留句柄，负载大小由通道 Schema 固定。
 * @note payload 视图仅在 Publisher::commit() 前且本句柄持有预留时可写；claim 不保活发布端。
 */
template <Mode M, detail::WireSchema Schema>
class PublishClaim<M, Schema> {
public:
    using T = typename Schema::message_type;

    /// @brief 移动构造预留句柄。
    PublishClaim(PublishClaim&&) noexcept = default;
    /// @brief 移动赋值预留句柄。
    PublishClaim& operator=(PublishClaim&&) noexcept = default;
    PublishClaim(const PublishClaim&) = delete;
    PublishClaim& operator=(const PublishClaim&) = delete;

    /// @brief 返回已预留的固定长度写入区。
    std::span<std::byte> payload() noexcept { return claim_.payload(); }

private:
    explicit PublishClaim(PublishClaim<M, RawPayloadSchema> claim) noexcept
        : claim_(std::move(claim)) {}

    PublishClaim<M, RawPayloadSchema> claim_;

    template <Mode, class, Transport>
    friend class Publisher;
};

/**
 * @brief 绑定单一注册 wire Schema 的类型化发布端外观。
 * @tparam M 通道传输协议模式。
 * @tparam Schema 应用声明的 wire schema。
 */
template <Mode M, detail::WireSchema Schema>
class Publisher<M, Schema> {
public:
    using T = typename Schema::message_type;

    /**
     * @brief 按 Schema 固定字节数预留并同步写入提交一条消息。
     * @tparam Writer 满足 noexcept void(std::span<std::byte>) 的写入器。
     * @param write 预留成功后调用的写入器，应填入完整的 T 对象表示。
     * @return 成功返回空结果，失败返回错误码。
     */
    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(Writer&& write) noexcept {
        return publisher_.try_publish(sizeof(T), std::forward<Writer>(write));
    }

    /**
     * @brief 发布一条固定 Schema 类型的消息。
     * @param value 待发送的消息对象（类型须严格匹配 Schema::message_type）。
     * @return 成功返回空结果，失败返回错误码。
     */
    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
    Result<void> send(U&& value) noexcept {
        return publisher_.send(detail::as_bytes(value));
    }

    /**
     * @brief 发布一条带 TTL 的固定 Schema 类型消息。
     * @param value 待发送的消息对象。
     * @param ttl 消息有效时长。
     * @return 成功返回空结果，失败返回错误码。
     */
    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
    Result<void> send_for(U&& value, std::chrono::nanoseconds ttl) noexcept {
        return publisher_.send_for(detail::as_bytes(value), ttl);
    }

    /**
     * @brief 零拷贝预留一条 Schema 固定大小的消息写入区。
     * @return 成功返回预留句柄，失败返回错误码。
     */
    Result<PublishClaim<M, Schema>> try_claim() noexcept {
        auto claim = publisher_.try_claim(sizeof(T));
        if (!claim) {
            return salias::detail::unexpected(claim.error());
        }
        return PublishClaim<M, Schema>(std::move(*claim));
    }

    /**
     * @brief 零拷贝预留一条带 TTL 的 Schema 固定大小消息写入区。
     * @param ttl 消息有效时长。
     * @return 成功返回预留句柄，失败返回错误码。
     */
    Result<PublishClaim<M, Schema>> try_claim_for(std::chrono::nanoseconds ttl) noexcept {
        auto claim = publisher_.try_claim_for(sizeof(T), ttl);
        if (!claim) {
            return salias::detail::unexpected(claim.error());
        }
        return PublishClaim<M, Schema>(std::move(*claim));
    }

    /**
     * @brief 提交由当前发布端申请的 Schema 预留句柄。
     * @param claim 待提交的预留句柄。
     * @return 成功返回空结果，失败返回错误码。
     */
    Result<void> commit(PublishClaim<M, Schema>&& claim) noexcept {
        return publisher_.commit(std::move(claim.claim_));
    }

    /// @brief 检查所属通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept { return publisher_.alive(); }

private:
    template <Mode, class> friend class detail::both::VarIngressEngine;
    bool ready() const noexcept { return publisher_.ready(); }
    explicit Publisher(Publisher<M, RawPayloadSchema> publisher) noexcept
        : publisher_(std::move(publisher)) {}

    Publisher<M, RawPayloadSchema> publisher_;

    template <Mode, class, Transport>
    friend class Channel;
};

}  // namespace salias
