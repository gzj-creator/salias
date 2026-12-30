/**
 * @file include/salias/fixed_channel.hpp
 * @brief 固定 schema、固定参与者的同机可靠 IPC 快速通道。
 * @details FixedChannel 只支持编译期固定 payload 与固定 slot 数量，参与者数量由
 *          topology 和模板参数确定。它直接使用固定槽 Ring，不经过通用 Channel 的
 *          变长 frame、动态订阅、TTL 或 Latest 语义。create()/connect() 通过具名
 *          POSIX 共享内存发布控制段，连接端在 ready 可见后校验协议版本、schema
 *          和完整布局，再附加 ring。
 *
 *          线程模型：每个 producer index 只能由一个 producer 线程独占，每个
 *          consumer index 只能由一个 consumer 线程独占。端点创建属于初始化阶段，
 *          流量开始后不得增加新的参与者。
 */
#pragma once

#include <algorithm>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "salias/detail/ipc/fast_mpmc_ring.hpp"
#include "salias/detail/ipc/fast_mpsc_ring.hpp"
#include "salias/detail/common/ring_error.hpp"
#include "salias/detail/ipc/fast_spmc_ring.hpp"
#include "salias/detail/ipc/fast_spsc_ring.hpp"
#include "salias/config.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"

namespace salias {

/// @brief FixedChannel 的四种固定参与者拓扑。
enum class FixedTopology : std::uint8_t { Spsc, Mpsc, Spmc, Mpmc };

namespace detail {

namespace both {
template <class> class FixedEgressEngine;
template <class> class FixedIngressEngine;
}

Error map_fixed_ring_error(ring::FastRingError error) noexcept;

/// @brief FixedChannel 在共享控制段中持久化的固定布局摘要。
struct FixedLayout {
    std::uint64_t payload_size = 0;
    std::uint64_t ring_storage_size = 0;
    std::uint64_t capacity_slots = 0;
    std::uint32_t producer_count = 0;
    std::uint32_t consumer_count = 0;
    FixedTopology topology{};
};

/**
 * @brief 固定通道具名共享内存段句柄。
 * @details 由 FixedChannel 内部使用：create() 建立控制段与 ring 数据段，connect()
 *          等待 ready 并校验布局。控制段使用普通 POSIX shm，数据段可位于普通 shm
 *          或 hugetlbfs。持久通道只在显式 unlink 时解除名称。
 */
class FixedSharedSegment {
public:
    FixedSharedSegment();
    FixedSharedSegment(FixedSharedSegment&&) noexcept;
    FixedSharedSegment& operator=(FixedSharedSegment&&) noexcept;
    FixedSharedSegment(const FixedSharedSegment&) = delete;
    FixedSharedSegment& operator=(const FixedSharedSegment&) = delete;
    ~FixedSharedSegment();

    static Result<FixedSharedSegment> open(std::string_view name, std::optional<HugePage> create,
                                           SchemaDescriptor schema, FixedLayout layout,
                                           ShmBridgeSlot slot, ShmOptions options,
                                           bool open_existing) noexcept;
    static Result<void> unlink(std::string_view name, SchemaDescriptor schema,
                               FixedLayout layout) noexcept;
    bool newly_created() const noexcept;
    ShmBridgeSlot bridge_slot() const noexcept;
    Result<std::shared_ptr<void>> endpoint_owner(std::shared_ptr<void> owner, std::size_t index,
                                                 bool publisher) const noexcept;

    /// @return ring 数据段内的固定存储视图；空句柄返回空 span。
    std::span<std::byte> ring_storage() const noexcept;

    /// @brief 在 ring 自身完成初始化后发布控制段 ready。
    void publish_ready() noexcept;
    bool alive() const noexcept;
    bool ready() const noexcept;

private:
    struct State;
    explicit FixedSharedSegment(std::shared_ptr<State> state) noexcept;

    std::shared_ptr<State> state_;
};

}  // namespace detail

template <class Ring, detail::WireSchema Schema>
class FixedPublisher;

template <class Ring, detail::WireSchema Schema>
class FixedSubscriber;

/**
 * @brief 一次固定长度零拷贝预留句柄。
 * @tparam Ring 底层固定槽环类型。
 * @details 须在原发布端或移动后的发布端 commit()，成功后立即释放映射引用。
 *          发布端一次只能持有一份待提交预留，不得放弃或覆盖未提交预留。
 */
template <class Ring>
class FixedPublishClaim {
public:
    FixedPublishClaim(FixedPublishClaim&&) noexcept = default;
    FixedPublishClaim& operator=(FixedPublishClaim&&) noexcept = default;
    FixedPublishClaim(const FixedPublishClaim&) = delete;
    FixedPublishClaim& operator=(const FixedPublishClaim&) = delete;
    ~FixedPublishClaim() noexcept = default;

    /**
     * @brief 返回指向共享 ring 中、长度恰为 Schema::message_type 大小的写入区。
     * @return 可写字节视图；空或已提交句柄返回空 span。
     */
    std::span<std::byte> payload() noexcept {
        return owner_ ? payload_ : std::span<std::byte>{};
    }

private:
    FixedPublishClaim(std::shared_ptr<void> owner, std::uint64_t publisher_id,
                      std::span<std::byte> payload) noexcept
        : owner_(std::move(owner)), payload_(payload), publisher_id_(publisher_id) {}

    std::shared_ptr<void> owner_;
    std::span<std::byte> payload_;
    std::uint64_t publisher_id_;

    template <class, detail::WireSchema>
    friend class FixedPublisher;
};

/**
 * @brief 绑定固定 producer index 的 schema-only 发布端。
 * @details send() 复制一次对象表示；try_claim()/commit() 提供零拷贝路径。端点不可
 *          拷贝，避免同一 producer slot 被同一进程内的两个句柄同时声明未完成 claim。
 */
template <class Ring, detail::WireSchema Schema>
class FixedPublisher {
public:
    using T = typename Schema::message_type;

    FixedPublisher(FixedPublisher&&) noexcept = default;
    FixedPublisher& operator=(FixedPublisher&&) noexcept = default;
    FixedPublisher(const FixedPublisher&) = delete;
    FixedPublisher& operator=(const FixedPublisher&) = delete;
    ~FixedPublisher() noexcept = default;

    /**
     * @brief 复制发布一条固定 Schema 类型的消息。
     * @param value 待发送的消息对象（仅接受严格匹配的 Schema::message_type，防止隐式截断）。
     * @return 成功返回空结果，背压或端点无效时返回错误码。
     */
    template <class U>
    requires std::same_as<std::remove_cvref_t<U>, T>
    Result<void> send(U&& value) noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        auto pushed = producer_.try_push(detail::as_bytes(value));
        if (!pushed) {
            return salias::detail::unexpected(detail::map_fixed_ring_error(pushed.error()));
        }
        return {};
    }

    /**
     * @brief 零拷贝预留并在回调中同步填入完整的 T 对象表示后立即提交。
     * @tparam Writer 满足 noexcept void(std::span<std::byte>) 的写入器。
     * @param write 预留成功后调用的写入器；背压时不调用。
     * @return 成功返回空结果，失败返回错误码。
     * @note 视图仅在回调期间有效，同一端点不可重入或在回调中销毁。
     */
    template <class Writer>
    requires requires(Writer& write) {
        { write(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
    }
    [[nodiscard]] Result<void> try_publish(Writer&& write) noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        if constexpr (std::is_pointer_v<std::remove_reference_t<Writer>>) {
            if (!write) return salias::detail::unexpected(Error::BadConfig);
        }
        auto payload = producer_.try_claim();
        if (!payload) return salias::detail::unexpected(detail::map_fixed_ring_error(payload.error()));
        write(std::move(*payload));
        auto result = producer_.commit();
        if (!result) return salias::detail::unexpected(detail::map_fixed_ring_error(result.error()));
        return {};
    }

    /**
     * @brief 零拷贝预留一条固定大小的共享 ring 写入区。
     * @return 成功返回预留句柄，背压或端点无效时返回错误码。
     */
    Result<FixedPublishClaim<Ring>> try_claim() noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        auto claimed = producer_.try_claim();
        if (!claimed) {
            return salias::detail::unexpected(detail::map_fixed_ring_error(claimed.error()));
        }
        return FixedPublishClaim<Ring>(owner_, publisher_id_, *claimed);
    }

    /**
     * @brief 提交由当前 producer 申请的预留句柄。
     * @param claim 待提交的预留句柄，提交后失效。
     * @return 成功返回空结果，归属不匹配或无效时返回 Error::BadConfig。
     */
    Result<void> commit(FixedPublishClaim<Ring>&& claim) noexcept {
        if (!owner_ || claim.owner_ != owner_ || claim.publisher_id_ != publisher_id_) {
            return salias::detail::unexpected(Error::BadConfig);
        }
        auto committed = producer_.commit();
        if (!committed) {
            return salias::detail::unexpected(detail::map_fixed_ring_error(committed.error()));
        }
        claim.payload_ = {};
        claim.owner_.reset();
        return {};
    }

    /// @brief 检查所属通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept {
        return owner_ != nullptr && segment_ != nullptr && segment_->alive();
    }

private:
    template <class> friend class detail::both::FixedIngressEngine;
    bool ready() const noexcept {
        return owner_ != nullptr && segment_ != nullptr && segment_->ready();
    }
    FixedPublisher(std::shared_ptr<void> owner, const detail::FixedSharedSegment* segment,
                   std::uint64_t publisher_id, typename Ring::Producer producer) noexcept
        : producer_(std::move(producer)),
          owner_(std::move(owner)),
          segment_(segment),
          publisher_id_(publisher_id) {}

    typename Ring::Producer producer_;
    std::shared_ptr<void> owner_;
    const detail::FixedSharedSegment* segment_ = nullptr;
    std::uint64_t publisher_id_;

    template <FixedTopology, detail::WireSchema, std::size_t, std::size_t, std::size_t, Transport>
    friend class FixedChannel;
};

/**
 * @brief 绑定固定 consumer index 的 schema-only 订阅端。
 * @details 只返回本地值，不暴露可越界借用的共享 span。单条接收会立即推进该 consumer
 *          的独立 cursor；poll() 在批次末尾统一刷新，减少跨进程 cache line 往返。
 *          fanout 背压由最慢 consumer 决定。
 */
template <class Ring, detail::WireSchema Schema>
class FixedSubscriber {
public:
    using T = typename Schema::message_type;

    FixedSubscriber(FixedSubscriber&&) noexcept = default;
    FixedSubscriber& operator=(FixedSubscriber&&) noexcept = default;
    FixedSubscriber(const FixedSubscriber&) = delete;
    FixedSubscriber& operator=(const FixedSubscriber&) = delete;
    ~FixedSubscriber() noexcept = default;

    /**
     * @brief 非阻塞复制接收一条消息并立即释放槽位。
     * @return 本地拥有的 T；当前无可读消息时返回空 optional；端点无效时返回错误码。
     */
    Result<std::optional<T>> try_recv_copy() noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        auto read = consumer_.try_read();
        if (!read) {
            if (read.error() == ring::FastRingError::Empty) {
                return std::optional<T>{};
            }
            return salias::detail::unexpected(detail::map_fixed_ring_error(read.error()));
        }
        const T value = detail::copy_from_bytes<T>(*read);
        auto released = consumer_.release();
        if (!released) {
            return salias::detail::unexpected(detail::map_fixed_ring_error(released.error()));
        }
        return std::optional<T>{value};
    }

    /**
     * @brief 批量轮询消息并按块归还槽位。
     * @tparam Chunk 每处理多少条消息刷新一次释放游标（默认 32）。
     * @tparam MaxMessages 本次调用最多交付的消息条数（默认等于 Chunk）。
     * @tparam Handler 满足 noexcept void(const T&) 的消息回调。
     * @param handler 消息处理回调。
     * @return 本次实际交付的消息条数；空轮询或空回调返回 0。
     */
    template <std::uint32_t Chunk = 32, std::uint32_t MaxMessages = Chunk, class Handler>
    requires(Chunk > 0 && MaxMessages > 0 && requires(Handler& handle, const T& value) {
        { handle(value) } noexcept;
    })
    std::size_t poll(Handler&& handler) noexcept {
        if (!owner_) return 0;
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }
        std::uint32_t received = 0;
        while (received < MaxMessages) {
            const auto end = received + std::min(Chunk, MaxMessages - received);
            const auto start = received;
            while (received < end) {
                auto read = consumer_.try_read();
                if (!read) break;
                const T value = detail::copy_from_bytes<T>(*read);
                // 回调返回前保持未释放状态，避免嵌套读取推进同一游标。
                handler(value);
                if (!consumer_.release(false)) break;
                ++received;
            }
            if (received != start) static_cast<void>(consumer_.flush_release());
            if (received < end) break;
        }
        return received;
    }

    /// @brief 检查所属通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept {
        return owner_ != nullptr && segment_ != nullptr && segment_->alive();
    }

private:
    template <class> friend class detail::both::FixedEgressEngine;
    bool ready() const noexcept {
        return owner_ != nullptr && segment_ != nullptr && segment_->ready();
    }
    FixedSubscriber(std::shared_ptr<void> owner, const detail::FixedSharedSegment* segment,
                    typename Ring::Consumer consumer) noexcept
        : owner_(std::move(owner)), segment_(segment), consumer_(std::move(consumer)) {}

    std::shared_ptr<void> owner_;
    const detail::FixedSharedSegment* segment_ = nullptr;
    // 只有一个活动读端持有这份游标。owner_ 保护映射，并标识移出的端点。
    typename Ring::Consumer consumer_;

    template <FixedTopology, detail::WireSchema, std::size_t, std::size_t, std::size_t, Transport>
    friend class FixedChannel;
};

/**
 * @brief 具名、固定 schema、固定参与者的可靠 IPC 快速通道。
 * @tparam Topology SPSC、MPSC、SPMC 或 MPMC。
 * @tparam Schema 固定布局、平凡可复制的 wire schema。
 * @tparam CapacitySlotCount 每个 producer lane 的固定 slot 数，必须为 2 的幂。
 * @tparam ProducerCount producer 数量；SPSC/SPMC 必须为 1。
 * @tparam ConsumerCount consumer 数量；SPSC/MPSC 必须为 1。
 */
template <FixedTopology Topology, detail::WireSchema Schema, std::size_t CapacitySlotCount,
          std::size_t ProducerCount =
              (Topology == FixedTopology::Spsc || Topology == FixedTopology::Spmc ? 1 : 2),
          std::size_t ConsumerCount =
              (Topology == FixedTopology::Spsc || Topology == FixedTopology::Mpsc ? 1 : 2),
          Transport Backend = Transport::Ipc>
class FixedChannel;

template <FixedTopology Topology, detail::WireSchema Schema, std::size_t CapacitySlotCount,
          std::size_t ProducerCount, std::size_t ConsumerCount>
class FixedChannel<Topology, Schema, CapacitySlotCount, ProducerCount, ConsumerCount,
                   Transport::Ipc> {
    static_assert(Topology != FixedTopology::Spsc || (ProducerCount == 1 && ConsumerCount == 1),
                  "Fixed Spsc topology requires one producer and one consumer");
    static_assert(Topology != FixedTopology::Mpsc || ConsumerCount == 1,
                  "Fixed Mpsc topology requires one consumer");
    static_assert(Topology != FixedTopology::Spmc || ProducerCount == 1,
                  "Fixed Spmc topology requires one producer");

public:
    using SchemaType = Schema;
    using T = typename Schema::message_type;
    using Ring = std::conditional_t<
        Topology == FixedTopology::Spsc, ring::FastSpscRing<sizeof(T), CapacitySlotCount>,
        std::conditional_t<
            Topology == FixedTopology::Mpsc,
            ring::FastMpscRing<sizeof(T), CapacitySlotCount, ProducerCount>,
            std::conditional_t<
                Topology == FixedTopology::Spmc,
                ring::FastSpmcRing<sizeof(T), CapacitySlotCount, ConsumerCount>,
                ring::FastMpmcRing<sizeof(T), CapacitySlotCount, ProducerCount, ConsumerCount>>>>;
    using Publisher = FixedPublisher<Ring, Schema>;
    using Subscriber = FixedSubscriber<Ring, Schema>;

    FixedChannel(FixedChannel&&) noexcept = default;
    FixedChannel& operator=(FixedChannel&&) noexcept = default;
    FixedChannel(const FixedChannel&) = default;
    FixedChannel& operator=(const FixedChannel&) = default;
    ~FixedChannel() noexcept = default;

    /**
     * @brief 创建固定布局的具名 IPC 通道。
     * @param name 通道名称（1 至 128 字节的字母、数字或 `-_.`）。
     * @param huge 大页策略，默认使用系统普通页。
     * @param options 共享内存权限、冲突处理与生命周期选项。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> create(std::string_view name, HugePage huge = HugePage::None,
                                       ShmOptions options = {}) noexcept {
        return open(name, huge, detail::ShmBridgeSlot::None, options, false);
    }

    /**
     * @brief 创建或挂载配置与布局一致的已有固定通道。
     * @param name 通道名称。
     * @param huge 大页策略。
     * @param options 共享内存选项。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> open_or_create(std::string_view name, HugePage huge = HugePage::None,
                                               ShmOptions options = {}) noexcept {
        return open(name, huge, detail::ShmBridgeSlot::None, options, true);
    }

    /**
     * @brief 退役并移除同模式、同 Schema、同布局的持久固定通道。
     * @param name 待移除的通道名称。
     * @return 成功返回空结果，失败返回错误码。
     */
    static Result<void> unlink(std::string_view name) noexcept {
        return detail::FixedSharedSegment::unlink(name, detail::schema_descriptor<Schema>(), layout());
    }

    /**
     * @brief 连接已有具名固定通道并校验协议版本、Schema 与完整布局。
     * @param name 通道名称。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<FixedChannel> connect(std::string_view name) noexcept {
        return open(name, std::nullopt, detail::ShmBridgeSlot::None, {}, false);
    }

private:
    template <FixedTopology, detail::WireSchema, std::size_t, std::size_t, std::size_t, Transport>
    friend class FixedChannel;

    static Result<FixedChannel> open(std::string_view name, std::optional<HugePage> huge,
                                     detail::ShmBridgeSlot slot, ShmOptions options,
                                     bool open_existing) noexcept {
#if defined(__cpp_exceptions)
        try {
#endif
            auto segment = detail::FixedSharedSegment::open(
                name, huge, detail::schema_descriptor<Schema>(), layout(), slot, options, open_existing);
            if (!segment) {
                return salias::detail::unexpected(segment.error());
            }
            auto ring = segment->newly_created() ? Ring::create(segment->ring_storage())
                                                 : Ring::attach(segment->ring_storage());
            if (!ring) {
                return salias::detail::unexpected(detail::map_fixed_ring_error(ring.error()));
            }
            auto state = std::make_shared<State>(std::move(*segment), std::move(*ring));
            if (slot == detail::ShmBridgeSlot::None) state->segment.publish_ready();
            return FixedChannel(std::move(state));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return salias::detail::unexpected(Error::OutOfMemory);
        } catch (...) {
            return salias::detail::unexpected(Error::PlatformFail);
        }
#endif
    }

public:
    /**
     * @brief 打开单生产者拓扑下唯一的独占发布端。
     * @return 成功返回发布端句柄，槽位已被占用或通道无效时返回错误码。
     */
    [[nodiscard]] Result<Publisher> publisher() noexcept requires(ProducerCount == 1) {
        return open_publisher(0);
    }

    /**
     * @brief 按索引打开多生产者拓扑下的独占发布端。
     * @param index 从 0 开始的生产者槽位索引（须小于 ProducerCount）。
     * @return 成功返回发布端句柄，越界或槽位已被占用时返回错误码。
     */
    [[nodiscard]] Result<Publisher> publisher(std::size_t index) noexcept requires(ProducerCount > 1) {
        return open_publisher(index);
    }

    /**
     * @brief 打开单消费者拓扑下唯一的独占订阅端。
     * @return 成功返回订阅端句柄，槽位已被占用或通道无效时返回错误码。
     */
    [[nodiscard]] Result<Subscriber> subscriber() noexcept requires(ConsumerCount == 1) {
        return open_subscriber(0);
    }

    /**
     * @brief 按索引打开多消费者拓扑下的独占订阅端。
     * @param index 从 0 开始的消费者槽位索引（须小于 ConsumerCount）。
     * @return 成功返回订阅端句柄，越界或槽位已被占用时返回错误码。
     */
    [[nodiscard]] Result<Subscriber> subscriber(std::size_t index) noexcept requires(ConsumerCount > 1) {
        return open_subscriber(index);
    }

    /// @brief 返回单条消息负载字节数。
    static constexpr std::size_t payload_size() noexcept { return sizeof(T); }
    /// @brief 返回每个 producer lane 的固定槽位数。
    static constexpr std::size_t capacity_slots() noexcept { return CapacitySlotCount; }
    /// @brief 返回编译期固定的生产者数量。
    static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
    /// @brief 返回编译期固定的消费者数量。
    static constexpr std::size_t consumer_count() noexcept { return ConsumerCount; }
    /// @brief 检查通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept { return state_ != nullptr && state_->segment.alive(); }

private:
    Result<Publisher> open_publisher(std::size_t index, bool bridge = false) noexcept {
        if (index >= ProducerCount || !state_) return salias::detail::unexpected(Error::BadConfig);
        if (!bridge && index == 0 && state_->segment.bridge_slot() == detail::ShmBridgeSlot::Ingress) {
            return salias::detail::unexpected(Error::NoPublisherSlots);
        }
        // 先独占索引再恢复发布进度。尚未提交的 claim 同样保活索引和映射。
        auto owner = state_->segment.endpoint_owner(state_, index, true);
        if (!owner) return salias::detail::unexpected(owner.error());
        const auto id = state_->next_publisher_id.fetch_add(1, std::memory_order_relaxed);
        if constexpr (Topology == FixedTopology::Spsc || Topology == FixedTopology::Spmc) {
            return Publisher(std::move(*owner), &state_->segment, id, state_->ring.producer());
        } else {
            auto producer = state_->ring.producer(index);
            if (!producer) return salias::detail::unexpected(detail::map_fixed_ring_error(producer.error()));
            return Publisher(std::move(*owner), &state_->segment, id, std::move(*producer));
        }
    }

    Result<Subscriber> open_subscriber(std::size_t index, bool bridge = false) noexcept {
        if (index >= ConsumerCount || !state_) return salias::detail::unexpected(Error::BadConfig);
        if (!bridge && index == ConsumerCount - 1 && state_->segment.bridge_slot() == detail::ShmBridgeSlot::Egress) {
            return salias::detail::unexpected(Error::NoSubscriberSlots);
        }
        auto owner = state_->segment.endpoint_owner(state_, index, false);
        if (!owner) return salias::detail::unexpected(owner.error());
        if constexpr (Topology == FixedTopology::Spsc || Topology == FixedTopology::Mpsc) {
            return Subscriber(std::move(*owner), &state_->segment, state_->ring.consumer());
        } else {
            auto consumer = state_->ring.consumer(index);
            if (!consumer) return salias::detail::unexpected(detail::map_fixed_ring_error(consumer.error()));
            return Subscriber(std::move(*owner), &state_->segment, std::move(*consumer));
        }
    }

    struct State {
        State(detail::FixedSharedSegment created_segment, Ring created_ring)
            : segment(std::move(created_segment)), ring(std::move(created_ring)) {}

        detail::FixedSharedSegment segment;
        Ring ring;
        std::atomic<std::uint64_t> next_publisher_id{0};
    };

    static constexpr detail::FixedLayout layout() noexcept {
        return {
            .payload_size = sizeof(T),
            .ring_storage_size = Ring::required_storage_size(),
            .capacity_slots = CapacitySlotCount,
            .producer_count = static_cast<std::uint32_t>(ProducerCount),
            .consumer_count = static_cast<std::uint32_t>(ConsumerCount),
            .topology = Topology,
        };
    }

    explicit FixedChannel(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

    std::shared_ptr<State> state_;
};

}  // namespace salias

#if !defined(SALIAS_DETAIL_UDP_CHANNEL_IN_PROGRESS)
#include "salias/detail/udp/udp_channel.hpp"
#if !defined(SALIAS_DETAIL_BOTH_BRIDGE_IN_PROGRESS)
#include "salias/detail/both/both_channel.hpp"
#endif
#endif
