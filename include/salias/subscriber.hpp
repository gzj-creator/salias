/**
 * @file include/salias/subscriber.hpp
 * @brief 单条借用、复制接收和批量轮询。
 * @details 每个订阅者独立消费。端点副本共用游标，须串行使用。
 *          poll 回调和复制接收自动确认进度。借用视图由调用者显式 release。
 */
#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/detail/common/poll_buffer.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {
namespace detail::both {
struct BridgeAccess;
template <Mode, class> class VarEgressEngine;
}

// 前向声明：避免循环包含，实现细节定义于 L5 channel / L3 flow 实现层。
template <Mode M, class Schema, Transport Backend>
class Channel;
template <Mode M>
struct ChannelState;
template <Mode M>
struct SubscriberEndpoint;
template <Mode M, class Schema = RawPayloadSchema, Transport Backend = Transport::Ipc>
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
    Subscriber(const Subscriber&) noexcept = default;
    Subscriber& operator=(const Subscriber&) noexcept = default;
    Subscriber(Subscriber&& other) noexcept
        : registration_(std::exchange(other.registration_, nullptr)),
          token_(std::exchange(other.token_, 0)),
          lanes_(std::exchange(other.lanes_, {})),
          endpoint_(std::move(other.endpoint_)) {}
    Subscriber& operator=(Subscriber&& other) noexcept {
        if (this != &other) {
            registration_ = std::exchange(other.registration_, nullptr);
            token_ = std::exchange(other.token_, 0);
            lanes_ = std::exchange(other.lanes_, {});
            endpoint_ = std::move(other.endpoint_);
        }
        return *this;
    }

    /**
     * @brief 非阻塞尝试接收一条已提交消息。
     * @return 已提交消息的借用视图，或当前无可读消息时返回 std::nullopt。
     * @note 在同一端点继续读取前先 release。回调内不可再次接收或确认同一端点。
     */
    std::optional<Message> try_recv() noexcept;

    /**
     * @brief 按固定类型复制接收一条消息，并自动释放共享 ring 槽位。
     * @tparam T 可按对象表示复制的固定大小消息类型。
     * @return 本地拥有的 T；无消息时返回空 optional。
     * @retval Error::PayloadSizeMismatch payload 大小与 sizeof(T) 不一致；该消息已被消费并释放。
     * @note 该接口不为消息分配堆内存，但会产生一次 payload memcpy。T 及其成员不得包含进程内指针。
     */
    template <detail::WireMessage T>
    Result<std::optional<T>> try_recv_copy() noexcept {
        auto received = receive_checked();
        if (!received) {
            return salias::detail::unexpected(received.error());
        }
        if (!*received) {
            return std::optional<T>{};
        }

        return copy_received<T>(**received);
    }

    /// @brief 返回此端点在当前进程中跳过的过期消息数。
    std::uint64_t expired_messages() const noexcept;

    /**
     * @brief 阻塞等待直到有一条已提交消息可读，并返回借用的 payload 视图。
     * @return 有效端点等待并返回可读消息。默认构造、移出或通道已退役时返回空 Message。
     * @note 调用者处理完后必须通过 release() 释放消息占用的环形空间。
     *       内部先自旋再等待通知。需要区分退役等错误时使用 recv_result()。
     */
    Message recv() noexcept;

    /**
     * @brief 阻塞等待直到有一条已提交消息可读，或通道退役/失效时返回明确错误。
     * @retval Message 可读消息的借用视图，处理后须调用 release()。
     * @retval Error::SessionLost 通道已退役或 Scoped 通道的创建进程已退出。
     * @retval Error::BadConfig 当前端点无效。
     */
    [[nodiscard]] Result<Message> recv_result() noexcept;

    /**
     * @brief 阻塞等待并按固定类型复制接收一条消息。
     * @tparam T 可按对象表示复制的固定大小消息类型。
     * @return 本地拥有的 T；不可恢复错误直接返回。
     * @retval Error::PayloadSizeMismatch 首条收到的消息长度不匹配；该消息已释放。
     * @retval Error::SessionLost 通道已退役或 Scoped 通道的创建进程已退出。
     * @retval Error::BadConfig 当前端点无效。
     * @note 与 try_recv_copy() 一样不分配堆内存，返回值脱离共享 ring 生命周期有效。
     */
    template <detail::WireMessage T>
    Result<T> recv_copy() noexcept {
        auto message = recv_result();
        if (!message) {
            return salias::detail::unexpected(message.error());
        }
        return copy_received<T>(*message);
    }

    /**
     * @brief 检查所属通道当前是否处于存活就绪状态。
     * @return 持久通道检查就绪状态，Scoped 通道额外要求创建进程未确认死亡。
     */
    [[nodiscard]] bool alive() const noexcept;

    /**
     * @brief 释放此前收到的消息，使通道可以复用对应环形空间。
     * @param message 此前从本 Subscriber 收到的消息引用。
     * @note 传入其他通道的消息不属于受支持用法，行为未定义。
     *       release 推进消费者进度，使生产者可回收对应 ring 槽位。
     */
    void release(const Message& message) noexcept;

    /**
     * @brief 批量轮询已提交消息并按块自动确认消费进度。
     * @tparam Chunk 每处理多少条消息向生产者确认一次进度。
     * @tparam MaxMessages 本次调用最多处理的消息条数（默认等于 Chunk）。
     * @tparam Handler 满足 noexcept void(const Message&) 的消息回调。
     * @param handler 消息处理回调。
     * @return 本次实际投递的消息条数。
     * @note 消息视图仅在回调期间有效；切勿在回调中手动 release() 或重入同一端点。
     */
    template <std::uint32_t Chunk, std::uint32_t MaxMessages = Chunk, class Handler>
    requires(Chunk > 0 && MaxMessages > 0 && requires(Handler& handle, const Message& msg) {
        { handle(msg) } noexcept;
    })
    std::size_t poll(Handler&& handler) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }
        if (!endpoint_ || empty_low_latency()) return 0;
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

    /**
     * @brief 使用默认批大小批量轮询已提交消息（Throughput 为 32，LowLatency 为 8）。
     * @tparam Handler 满足 noexcept void(const Message&) 的消息回调。
     * @param handler 消息处理回调。
     * @return 本次实际投递的消息条数。
     */
    template <class Handler>
    requires requires(Handler& handle, const Message& msg) { { handle(msg) } noexcept; }
    std::size_t poll(Handler&& handler) noexcept {
        return !lanes_.empty() ? poll<8>(handler) : poll<32>(handler);
    }

private:
    template <Mode, class> friend class detail::both::VarEgressEngine;
    bool ready() const noexcept;
    bool has_readable_message() const noexcept;
    void consume(const Message& message) noexcept;
    Result<std::optional<Message>> receive_checked() noexcept;
    bool valid() const noexcept;

    template <detail::WireMessage T>
    Result<T> copy_received(const Message& message) noexcept {
        if (message.payload.size() != sizeof(T)) {
            release(message);
            return salias::detail::unexpected(Error::PayloadSizeMismatch);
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
    Result<Message> recv_fixed_result(std::uint32_t payload_size) noexcept;
    Result<Message> recv_until_error(const std::atomic<Error>& error) noexcept;

    template <detail::WireMessage T>
    Result<T> copy_until_error(const std::atomic<Error>& error) noexcept {
        auto message = recv_until_error(error);
        if (!message) return unexpected(message.error());
        return copy_received<T>(*message);
    }

    // 端点及其副本共用 Rx 的本地游标。晚加入且前方仍有提交缺口时交给 Rx 校验。
    struct PollLane {
        std::byte* base;
        std::size_t mask;
        const std::uint64_t* position;
        const std::uint64_t* bound;
    };
    friend struct SubscriberEndpoint<M>;

    bool empty_low_latency() const noexcept {
        if (lanes_.empty()) return false;
        if (std::atomic_ref(*registration_).load(std::memory_order_acquire) != token_) return true;
        const auto stopped = [](const PollLane& lane) noexcept {
            if (*lane.bound != std::numeric_limits<std::uint64_t>::max()) return false;
            auto* header = reinterpret_cast<std::uint64_t*>(lane.base + (*lane.position & lane.mask));
            return std::atomic_ref(*header).load(std::memory_order_acquire) == 0;
        };
        if constexpr (M == Mode::FifoSpsc || M == Mode::FifoSpmc) {
            return stopped(lanes_.front());
        } else {
            return std::all_of(lanes_.begin(), lanes_.end(), stopped);
        }
    }

    std::uint64_t* registration_ = nullptr;
    std::uint64_t token_ = 0;
    std::span<const PollLane> lanes_;
    std::shared_ptr<SubscriberEndpoint<M>> endpoint_;  ///< 共享通道状态的订阅端句柄。

    template <Mode, class, Transport>
    friend class Channel;  ///< Channel 通过私有构造创建 Subscriber。
    template <Mode, class, Transport>
    friend class Subscriber;  ///< Schema-bound facade 使用固定 schema 的解析路径。
};

/**
 * @brief 绑定固定 Schema 的类型化订阅端，只返回本地值，不暴露借用 payload 视图。
 * @tparam M 通道传输协议模式。
 * @tparam Schema 应用声明的 wire schema。
 */
template <Mode M, detail::WireSchema Schema>
class Subscriber<M, Schema> {
public:
    using T = typename Schema::message_type;

    Subscriber() noexcept = default;

    /**
     * @brief 批量轮询并逐条复制投递已校验 Schema 的消息值。
     * @tparam Limits 可选的 `<Chunk>` 或 `<Chunk, MaxMessages>` 上限参数。
     * @tparam Handler 满足 noexcept void(const T&) 的消息回调。
     * @param handler 消息处理回调。
     * @return 本次实际投递的消息条数。
     */
    template <std::uint32_t... Limits, class Handler>
    requires(sizeof...(Limits) <= 2 && ((Limits > 0) && ...) &&
             requires(Handler& handle, const T& value) { { handle(value) } noexcept; })
    std::size_t poll(Handler&& handler) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }
        std::size_t delivered = 0;
        subscriber_.template poll<Limits...>([&](const Message& msg) noexcept {
            if (msg.payload.size() == sizeof(T)) {
                const T value = detail::copy_from_bytes<T>(msg.payload);
                handler(value);
                ++delivered;
            }
        });
        return delivered;
    }

    /**
     * @brief 非阻塞复制接收一条 Schema 固定类型的消息。
     * @return 本地拥有的 T；当前无可读消息时返回空 optional；失败返回错误码。
     */
    Result<std::optional<T>> try_recv_copy() noexcept {
        auto received = subscriber_.try_recv_checked_fixed(sizeof(T));
        if (!received) {
            return salias::detail::unexpected(received.error());
        }
        if (!*received) {
            return std::optional<T>{};
        }

        const T value = detail::copy_from_bytes<T>((**received).payload);
        subscriber_.release(**received);
        return std::optional<T>{value};
    }

    /**
     * @brief 阻塞等待并复制接收一条 Schema 固定类型的消息。
     * @return 本地拥有的 T；通道失效或长度不匹配时返回错误码。
     */
    Result<T> recv_copy() noexcept {
        auto message = subscriber_.recv_fixed_result(sizeof(T));
        if (!message) {
            return salias::detail::unexpected(message.error());
        }
        const T value = detail::copy_from_bytes<T>(message->payload);
        subscriber_.release(*message);
        return Result<T>{std::in_place, value};
    }

    /// @brief 返回此端点在当前进程中跳过的过期消息数。
    std::uint64_t expired_messages() const noexcept { return subscriber_.expired_messages(); }
    /// @brief 检查所属通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept { return subscriber_.alive(); }

private:
    bool ready() const noexcept { return subscriber_.ready(); }
    template <Mode, class, Transport> friend class Subscriber;
    friend struct detail::both::BridgeAccess;
    template <Mode, class> friend class detail::both::VarEgressEngine;
    explicit Subscriber(Subscriber<M, RawPayloadSchema> subscriber) noexcept
        : subscriber_(std::move(subscriber)) {}

    Subscriber<M, RawPayloadSchema> subscriber_;

    template <Mode, class, Transport>
    friend class Channel;
};

}  // namespace salias
