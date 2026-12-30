/**
 * @file include/salias/latest_channel.hpp
 * @brief 支持覆盖旧值（Latest-Value / Drop-Old）语义的同机具名 IPC 通道。
 * @details LatestChannel 提供无背压阻塞的覆盖写入与独立读者追踪：
 *          发布者永不被慢读者阻塞，订阅者可检测丢旧（Lagged）并跳转至最新可读位置。
 */
#pragma once

#include <array>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "salias/config.hpp"
#include "salias/detail/ipc/var_latest_mpmc_ring.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"

namespace salias {
enum class LatestTopology : std::uint8_t { Spsc, Mpsc, Spmc, Mpmc };
enum class OpenMode : std::uint8_t { ReadOnly, ReadWrite };

namespace detail {
Error map_fixed_ring_error(ring::FastRingError error) noexcept;

struct LatestLayout {
    SchemaDescriptor schema;
    LatestTopology topology;
    std::size_t capacity;
    std::size_t producers;
    std::size_t storage_size;
};

// 具名控制段和每个映射由端点共同保活。只读连接只能取只读视图。
class LatestSharedSegment {
public:
    struct WriterLease {
        std::uint64_t token = 0;
        bool takeover = false;
    };
    static Result<std::shared_ptr<LatestSharedSegment>> open(std::string_view name,
                                                             LatestLayout layout, OpenMode mode,
                                                             std::optional<HugePage> create,
                                                             ShmOptions options = {},
                                                             bool open_existing = false) noexcept;
    static Result<void> unlink(std::string_view name, LatestLayout layout) noexcept;
    ~LatestSharedSegment();
    LatestSharedSegment(const LatestSharedSegment&) = delete;
    LatestSharedSegment& operator=(const LatestSharedSegment&) = delete;
    std::span<const std::byte> storage() const noexcept;
    std::span<std::byte> writable_storage() const noexcept;
    std::span<const std::span<const std::byte>> data() const noexcept;
    std::span<const std::span<std::byte>> writable_data() const noexcept;
    void publish_ready() noexcept;
    bool newly_created() const noexcept;
    bool ready() const noexcept;
    bool alive() const noexcept;
    Result<WriterLease> acquire(std::size_t lane) noexcept;
    std::uint64_t activate(std::size_t lane, std::uint64_t claiming_token) noexcept;
    void release(std::size_t lane, std::uint64_t token, bool retry = false) noexcept;

private:
    LatestSharedSegment();
    struct State;
    std::unique_ptr<State> state_;
};

template <class Ring>
struct LatestWriter {
    std::shared_ptr<LatestSharedSegment> segment;
    std::size_t lane;
    std::uint64_t token;
    typename Ring::Producer producer;

    LatestWriter(std::shared_ptr<LatestSharedSegment> owner, std::size_t index, std::uint64_t held,
                 typename Ring::Producer writer) noexcept
        : segment(std::move(owner)), lane(index), token(held), producer(std::move(writer)) {}
    ~LatestWriter() { segment->release(lane, token, false); }
};

template <class Schema>
struct LatestFormat {
    using T = typename Schema::message_type;
    static constexpr auto schema = schema_descriptor<Schema>();
    template <std::size_t Capacity, std::size_t Producers, bool Single>
    using Ring = std::conditional_t<Single, ring::LatestSpmcRing<sizeof(T), Capacity>,
                                    ring::LatestMpmcRing<sizeof(T), Capacity, Producers>>;
};

template <>
struct LatestFormat<RawPayloadSchema> {
    using T = std::span<const std::byte>;
    static constexpr auto schema = kRawPayloadSchema;
    template <std::size_t Capacity, std::size_t Producers, bool Single>
    using Ring = std::conditional_t<Single, ring::VarLatestSpmcRing<Capacity>,
                                    ring::VarLatestMpmcRing<Capacity, Producers>>;
};

template <class Schema,
          bool Heap = (!std::same_as<Schema, RawPayloadSchema> &&
                       sizeof(typename LatestFormat<Schema>::T) >
                           ring::latest_detail::kInlineScratchLimit)>
struct LatestRxScratch {};

template <class Schema>
struct LatestRxScratch<Schema, true> {
    using T = typename LatestFormat<Schema>::T;
    struct Deleter {
        void operator()(std::byte* ptr) const noexcept {
            ::operator delete[](ptr, std::align_val_t{alignof(T)});
        }
    };
    std::unique_ptr<std::byte[], Deleter> data{
        static_cast<std::byte*>(::operator new[](sizeof(T), std::align_val_t{alignof(T)}))};
    std::span<std::byte> view() noexcept { return {data.get(), sizeof(T)}; }
};

}  // namespace detail

template <LatestTopology Topology, class Schema, std::size_t Capacity,
          std::size_t ProducerCount =
              (Topology == LatestTopology::Spsc || Topology == LatestTopology::Spmc ? 1 : 2),
          Transport Backend = Transport::Ipc>
class LatestChannel;

template <class Ring, class Schema>
class LatestPublisher;

/**
 * @brief LatestChannel 的发布预留句柄。
 * @tparam Ring 底层 Latest 环类型。
 * @details 预留区仅属于写端，commit() 后才原子发布到可覆盖共享槽；析构未提交句柄自动取消本地预留。
 */
template <class Ring>
class LatestPublishClaim {
public:
    LatestPublishClaim(LatestPublishClaim&&) noexcept = default;
    LatestPublishClaim& operator=(LatestPublishClaim&& other) noexcept {
        if (this != &other) {
            if (owner_) owner_->producer.cancel();
            owner_ = std::move(other.owner_);
            bytes_ = other.bytes_;
        }
        return *this;
    }
    ~LatestPublishClaim() {
        if (owner_) owner_->producer.cancel();
    }

    /// @brief 返回写端本地预留写入区；空或已提交句柄返回空 span。
    std::span<std::byte> payload() noexcept { return owner_ ? bytes_ : std::span<std::byte>{}; }

private:
    LatestPublishClaim(std::shared_ptr<detail::LatestWriter<Ring>> owner, std::span<std::byte> bytes)
        : owner_(std::move(owner)), bytes_(bytes) {}
    std::shared_ptr<detail::LatestWriter<Ring>> owner_;
    std::span<std::byte> bytes_;
    template <class, class>
    friend class LatestPublisher;
};

/**
 * @brief LatestChannel 的发布端句柄，覆盖式写入最新消息且不受慢读者背压。
 * @tparam Ring 底层 Latest 环类型。
 * @tparam Schema 固定 WireSchema 或 RawPayloadSchema。
 */
template <class Ring, class Schema>
class LatestPublisher {
    static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;
    using WriterState = detail::LatestWriter<Ring>;

public:
    using T = typename detail::LatestFormat<Schema>::T;
    using Claim = LatestPublishClaim<Ring>;
    LatestPublisher(LatestPublisher&&) noexcept = default;
    LatestPublisher& operator=(LatestPublisher&&) noexcept = default;

    /**
     * @brief 发布一条固定 Schema 类型的消息，必要时覆盖最旧槽位。
     * @param value 待发布的消息对象。
     * @return 成功返回空结果，端点无效或写入失败时返回错误码。
     */
    template <class U>
    requires(!kRaw && std::same_as<std::remove_cvref_t<U>, T>)
    Result<void> send(U&& value) noexcept {
        return push(detail::as_bytes(value));
    }

    /**
     * @brief 发布一条原始字节消息，必要时覆盖最旧数据。
     * @param bytes 待发布的字节视图。
     * @return 成功返回空结果，消息过大或端点无效时返回错误码。
     */
    Result<void> send(std::span<const std::byte> bytes) noexcept
        requires kRaw
    {
        return push(bytes);
    }

    /**
     * @brief 预留一条固定 Schema 大小的写端缓冲区。
     * @return 成功返回预留句柄，失败返回错误码。
     */
    Result<Claim> try_claim() noexcept
        requires(!kRaw)
    {
        return reserve();
    }

    /**
     * @brief 预留指定长度的原始字节写端缓冲区。
     * @param size 期望负载字节数。
     * @return 成功返回预留句柄，超过容量或端点无效时返回错误码。
     */
    Result<Claim> try_claim(std::size_t size) noexcept
        requires kRaw
    {
        return reserve(size);
    }

    /**
     * @brief 提交此前预留的句柄并使其对订阅者可见。
     * @param claim 待提交的预留句柄。
     * @return 成功返回空结果，归属不匹配或提交失败时返回错误码。
     */
    Result<void> commit(Claim&& claim) noexcept {
        if (!state_ || claim.owner_ != state_) return salias::detail::unexpected(Error::BadConfig);
        claim.owner_.reset();
        auto result = state_->producer.commit();
        if (!result) return salias::detail::unexpected(detail::map_fixed_ring_error(result.error()));
        return {};
    }

    /**
     * @brief 预留固定 Schema 缓冲区、同步调用写入器并立即提交。
     * @tparam Writer 满足 noexcept void(std::span<std::byte>) 的写入器。
     * @param writer 写入回调。
     * @return 成功返回空结果，失败返回错误码。
     */
    template <class Writer>
    requires(!kRaw &&
             requires(Writer& writer) {
                 { writer(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
             })
    Result<void> try_publish(Writer&& writer) noexcept {
        return publish(writer);
    }

    /**
     * @brief 预留指定字节缓冲区、同步调用写入器并立即提交。
     * @tparam Writer 满足 noexcept void(std::span<std::byte>) 的写入器。
     * @param size 期望负载字节数。
     * @param writer 写入回调。
     * @return 成功返回空结果，失败返回错误码。
     */
    template <class Writer>
    requires(kRaw &&
             requires(Writer& writer) {
                 { writer(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
             })
    Result<void> try_publish(std::size_t size, Writer&& writer) noexcept {
        return publish(writer, size);
    }

    /// @brief 检查所属通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept {
        return state_ != nullptr && state_->segment != nullptr && state_->segment->alive();
    }

private:
    explicit LatestPublisher(std::shared_ptr<WriterState> state) : state_(std::move(state)) {}
    Result<void> push(std::span<const std::byte> bytes) noexcept {
        if (!state_) return salias::detail::unexpected(Error::BadConfig);
        auto result = state_->producer.try_push(bytes);
        if (!result) return salias::detail::unexpected(detail::map_fixed_ring_error(result.error()));
        return {};
    }
    template <class... Size>
    Result<Claim> reserve(Size... size) noexcept {
        if (!state_) return salias::detail::unexpected(Error::BadConfig);
        auto result = state_->producer.try_claim(size...);
        if (!result) return salias::detail::unexpected(detail::map_fixed_ring_error(result.error()));
        return Claim(state_, *result);
    }
    template <class Writer, class... Size>
    Result<void> publish(Writer& writer, Size... size) noexcept {
        if constexpr (std::is_pointer_v<std::remove_reference_t<Writer>>) {
            if (!writer) return salias::detail::unexpected(Error::BadConfig);
        }
        auto claim = reserve(size...);
        if (!claim) return salias::detail::unexpected(claim.error());
        writer(claim->payload());
        return commit(std::move(*claim));
    }
    std::shared_ptr<WriterState> state_;
    template <LatestTopology, class, std::size_t, std::size_t, Transport>
    friend class LatestChannel;
};

/**
 * @brief LatestChannel 的独立订阅端句柄，维护本地读游标与丢旧统计。
 * @tparam Ring 底层 Latest 环类型。
 * @tparam Schema 固定 WireSchema 或 RawPayloadSchema。
 */
template <class Ring, class Schema>
class LatestSubscriber {
    static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;
    static constexpr bool kHeapScratch =
        !kRaw && sizeof(typename detail::LatestFormat<Schema>::T) >
                     ring::latest_detail::kInlineScratchLimit;

public:
    using T = typename detail::LatestFormat<Schema>::T;
    LatestSubscriber(LatestSubscriber&&) noexcept = default;
    LatestSubscriber& operator=(LatestSubscriber&&) noexcept = default;

    /**
     * @brief 非阻塞复制接收一条固定 Schema 消息。
     * @return 本地拥有的 T；无新消息返回空 optional；发生丢旧返回 Error::Lagged。
     */
    Result<std::optional<T>> try_recv_copy() noexcept
        requires(!kRaw)
    {
        if constexpr (kHeapScratch) {
            if (!owner_ || !scratch_.data) return salias::detail::unexpected(Error::BadConfig);
            auto bytes = scratch_.view();
            auto read = copy(bytes);
            if (!read) return salias::detail::unexpected(read.error());
            if (!*read) return std::optional<T>{};
            std::memmove(bytes.data(), bytes.data(), sizeof(T));
            return Result<std::optional<T>>{std::in_place, std::in_place,
                *std::launder(reinterpret_cast<const T*>(bytes.data()))};
        } else {
            alignas(T) std::byte bytes[sizeof(T)];
            auto read = copy(bytes);
            if (!read) return salias::detail::unexpected(read.error());
            if (!*read) return std::optional<T>{};
            std::memmove(bytes, bytes, sizeof(T));
            return Result<std::optional<T>>{std::in_place, std::in_place,
                *std::launder(reinterpret_cast<const T*>(bytes))};
        }
    }

    /**
     * @brief 非阻塞复制接收一条原始字节消息到调用方提供的缓冲区。
     * @param dest 接收缓冲区。
     * @return 成功返回正文长度（含零长度）；无新消息返回空 optional；
     *         缓冲区不足时返回错误且游标停留在当前帧。
     */
    Result<std::optional<std::size_t>> try_recv_copy(std::span<std::byte> dest) noexcept
        requires kRaw
    {
        return copy(dest);
    }

    /**
     * @brief 批量轮询固定 Schema 消息并回调投递（自动越过丢旧窗口）。
     * @tparam MaxMessages 单次最多投递条数（默认 32）。
     * @tparam Handler 满足 noexcept void(const T&) 的消息回调。
     * @param handler 消息处理回调。
     * @return 本次实际投递的消息条数。
     */
    template <std::size_t MaxMessages = 32, class Handler>
    requires(!kRaw && MaxMessages > 0 &&
             requires(Handler& handle, const T& value) {
                 { handle(value) } noexcept;
             })
    std::size_t poll(Handler&& handler) noexcept {
        if constexpr (kHeapScratch) {
            if (!owner_ || !scratch_.data) return 0;
            return drain<MaxMessages>(scratch_.view(), handler);
        } else {
            alignas(T) std::byte bytes[sizeof(T)];
            return drain<MaxMessages>(bytes, handler);
        }
    }

    /**
     * @brief 批量轮询原始字节消息并复用 dest 缓冲区回调投递。
     * @tparam MaxMessages 单次最多投递条数（默认 32）。
     * @tparam Handler 满足 noexcept void(std::span<const std::byte>) 的消息回调。
     * @param dest 复用的接收暂存缓冲区。
     * @param handler 消息处理回调。
     * @return 本次实际投递的消息条数。
     */
    template <std::size_t MaxMessages = 32, class Handler>
    requires(kRaw && MaxMessages > 0 &&
             requires(Handler& handle, const T& bytes) {
                 { handle(bytes) } noexcept;
             })
    std::size_t poll(std::span<std::byte> dest, Handler&& handler) noexcept {
        return drain<MaxMessages>(dest, handler);
    }

    /**
     * @brief 显式报告接收错误的原始字节批量轮询。
     * @tparam MaxMessages 单次最多投递条数（默认 32）。
     * @tparam Handler 满足 noexcept void(std::span<const std::byte>) 的消息回调。
     * @param dest 复用的接收暂存缓冲区。
     * @param handler 消息处理回调。
     * @return 已投递条数；首条即遇到短缓冲等错误时返回错误码。
     * @note 若本批已成功投递部分消息，优先返回已投递条数。
     */
    template <std::size_t MaxMessages = 32, class Handler>
    requires(kRaw && MaxMessages > 0 &&
             requires(Handler& handle, const T& bytes) {
                 { handle(bytes) } noexcept;
             })
    Result<std::size_t> try_poll(std::span<std::byte> dest, Handler&& handler) noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return salias::detail::unexpected(Error::BadConfig);
        }
        return drain_checked<MaxMessages>(dest, handler);
    }

    /// @brief 返回全部 lane 累计观测到的丢旧消息总数。
    std::uint64_t lagged_messages() const noexcept {
        return owner_ ? consumer_.lagged_messages() : 0;
    }

    /// @brief 返回通过 skip_to_latest() 主动跳过的消息总数。
    std::uint64_t skipped_messages() const noexcept {
        return owner_ ? consumer_.skipped_messages() : 0;
    }

    /**
     * @brief 将所有 lane 的读游标直接推进至最新已提交位置。
     * @return 本次跳过的消息条数；端点无效时返回 Error::BadConfig。
     */
    Result<std::uint64_t> skip_to_latest() noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        return consumer_.skip_to_latest();
    }

    /**
     * @brief 将指定生产者 lane 的读游标直接推进至最新已提交位置。
     * @param index 生产者 lane 索引。
     * @return 本次跳过的消息条数；越界或端点无效时返回 Error::BadConfig。
     */
    Result<std::uint64_t> skip_to_latest(std::size_t index) noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        if constexpr (requires { consumer_.skip_to_latest(index); }) {
            auto result = consumer_.skip_to_latest(index);
            if (!result) return salias::detail::unexpected(Error::BadConfig);
            return *result;
        } else {
            if (index != 0) return salias::detail::unexpected(Error::BadConfig);
            return consumer_.skip_to_latest();
        }
    }

    /**
     * @brief 返回指定生产者 lane 累计观测到的丢旧消息数。
     * @param index 生产者 lane 索引。
     * @return 丢旧消息数；越界或端点无效时返回 Error::BadConfig。
     */
    Result<std::uint64_t> lagged_messages(std::size_t index) const noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        if constexpr (requires { consumer_.lagged_messages(index); }) {
            auto result = consumer_.lagged_messages(index);
            if (!result) return salias::detail::unexpected(Error::BadConfig);
            return *result;
        } else {
            if (index != 0) return salias::detail::unexpected(Error::BadConfig);
            return consumer_.lagged_messages();
        }
    }

    /// @brief 检查所属通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept { return owner_ != nullptr && owner_->alive(); }

private:
    LatestSubscriber(std::shared_ptr<detail::LatestSharedSegment> owner,
                     typename Ring::Consumer consumer)
        : owner_(std::move(owner)), consumer_(std::move(consumer)), scratch_{} {}
    Result<std::optional<std::size_t>> copy(std::span<std::byte> dest) noexcept {
        if (!owner_) return salias::detail::unexpected(Error::BadConfig);
        auto read = consumer_.try_read_copy(dest);
        if (read) return std::optional<std::size_t>{*read};
        if (read.error() == ring::FastRingError::Empty) return std::optional<std::size_t>{};
        return salias::detail::unexpected(detail::map_fixed_ring_error(read.error()));
    }
    template <std::size_t Limit, class Handler>
    Result<std::size_t> drain_checked(std::span<std::byte> dest, Handler& handler) noexcept {
        std::size_t received = 0;
        std::size_t retries = 2 * Ring::producer_count();
        while (received < Limit) {
            auto read = consumer_.try_read_copy(dest);
            if (!read) {
                if (read.error() == ring::FastRingError::Empty) break;
                if (read.error() == ring::FastRingError::Lagged) {
                    if (!retries) break;
                    --retries;
                    continue;
                }
                if (received > 0) return received;
                return salias::detail::unexpected(detail::map_fixed_ring_error(read.error()));
            }
            if constexpr (kRaw) {
                const std::span<const std::byte> bytes = dest.first(*read);
                handler(bytes);
            } else {
                std::memmove(dest.data(), dest.data(), sizeof(T));
                handler(*std::launder(reinterpret_cast<const T*>(dest.data())));
            }
            ++received;
        }
        return received;
    }
    template <std::size_t Limit, class Handler>
    std::size_t drain(std::span<std::byte> dest, Handler& handler) noexcept {
        if (!owner_) return 0;
        if constexpr (std::is_pointer_v<std::remove_reference_t<Handler>>) {
            if (!handler) return 0;
        }
        std::size_t received = 0;
        std::size_t retries = 2 * Ring::producer_count();
        while (received < Limit) {
            auto read = consumer_.try_read_copy(dest);
            if (!read) {
                if (read.error() != ring::FastRingError::Lagged || !retries) break;
                --retries;
                continue;
            }
            if constexpr (kRaw) {
                const std::span<const std::byte> bytes = dest.first(*read);
                handler(bytes);
            } else {
                std::memmove(dest.data(), dest.data(), sizeof(T));
                handler(*std::launder(reinterpret_cast<const T*>(dest.data())));
            }
            ++received;
        }
        return received;
    }
    std::shared_ptr<detail::LatestSharedSegment> owner_;
    typename Ring::Consumer consumer_;
    [[no_unique_address]] detail::LatestRxScratch<Schema> scratch_;
    template <LatestTopology, class, std::size_t, std::size_t, Transport>
    friend class LatestChannel;
};

/**
 * @brief 具名 Latest（覆盖旧值）同机 IPC 通道。
 * @tparam Topology SPSC、MPSC、SPMC 或 MPMC。
 * @tparam Schema WireSchema 或 RawPayloadSchema。
 * @tparam Capacity 对 WireSchema 表示每 lane 槽数，对 RawPayloadSchema 表示每 lane 字节数。
 * @tparam ProducerCount 编译期固定的生产者数量。
 */
template <LatestTopology Topology, class Schema, std::size_t Capacity, std::size_t ProducerCount>
class LatestChannel<Topology, Schema, Capacity, ProducerCount, Transport::Ipc> {
    static constexpr bool kSingle =
        Topology == LatestTopology::Spsc || Topology == LatestTopology::Spmc;
    static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;
    static_assert(kSingle || Topology == LatestTopology::Mpsc || Topology == LatestTopology::Mpmc);
    static_assert(ProducerCount > 0 && ProducerCount <= UINT32_MAX &&
                  (!kSingle || ProducerCount == 1));
    static_assert(kRaw || detail::WireSchema<Schema>);
    using Format = detail::LatestFormat<Schema>;
    using Segment = detail::LatestSharedSegment;

public:
    using T = typename Format::T;
    using SchemaType = Schema;
    using Ring = typename Format::template Ring<Capacity, ProducerCount, kSingle>;
    using Publisher = LatestPublisher<Ring, Schema>;
    using Subscriber = LatestSubscriber<Ring, Schema>;

    /**
     * @brief 创建读写映射的具名 Latest 通道。
     * @param name 通道名称。
     * @param huge 大页策略，默认使用系统普通页。
     * @param options 共享内存选项。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<LatestChannel> create(std::string_view name, HugePage huge = HugePage::None,
                                        ShmOptions options = {}) noexcept {
        return open(name, OpenMode::ReadWrite, huge, options, false);
    }

    /**
     * @brief 创建或按原布局读写挂载已有 Latest 通道，保留各写者的已提交窗口。
     * @param name 通道名称。
     * @param huge 大页策略。
     * @param options 共享内存选项。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<LatestChannel> open_or_create(std::string_view name, HugePage huge = HugePage::None,
                                                ShmOptions options = {}) noexcept {
        return open(name, OpenMode::ReadWrite, huge, options, true);
    }

    /**
     * @brief 退役并移除同模式、同 Schema、同布局的持久 Latest 通道。
     * @param name 待移除的通道名称。
     * @return 成功返回空结果，失败返回错误码。
     */
    static Result<void> unlink(std::string_view name) noexcept {
        return Segment::unlink(name, layout());
    }

    /**
     * @brief 连接已有具名 Latest 通道。
     * @param name 通道名称。
     * @param mode 打开模式，默认只读；跨进程发布须显式选择 OpenMode::ReadWrite。
     * @return 成功返回通道句柄，失败返回错误码。
     */
    static Result<LatestChannel> connect(std::string_view name,
                                         OpenMode mode = OpenMode::ReadOnly) noexcept {
        return open(name, mode, std::nullopt, {}, false);
    }

    /// @brief 返回编译期每 lane 容量（槽数或字节数）。
    static constexpr std::size_t capacity() noexcept { return Capacity; }
    /// @brief 返回编译期生产者数量。
    static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
    /// @brief 检查通道当前是否存活就绪。
    [[nodiscard]] bool alive() const noexcept { return segment_ != nullptr && segment_->alive(); }

    /**
     * @brief 打开单生产者拓扑下唯一的独占发布端。
     * @return 成功返回发布端句柄，失败返回错误码。
     */
    Result<Publisher> publisher() noexcept
        requires kSingle
    {
        return open_publisher(0);
    }

    /**
     * @brief 按索引打开多生产者拓扑下的独占发布端。
     * @param index 从 0 开始的生产者槽位索引。
     * @return 成功返回发布端句柄，越界或已被占用时返回错误码。
     */
    Result<Publisher> publisher(std::size_t index) noexcept
        requires(!kSingle)
    {
        return open_publisher(index);
    }

    /**
     * @brief 打开独立订阅端，从各 lane 的当前已提交尾开始消费。
     * @return 成功返回订阅端句柄，通道未就绪或分配失败时返回错误码。
     */
    Result<Subscriber> subscriber() const noexcept {
        if (!segment_) return salias::detail::unexpected(Error::BadConfig);
        if (!segment_->ready()) return salias::detail::unexpected(Error::SessionLost);
#if defined(__cpp_exceptions)
        try {
#endif
            return Subscriber(segment_, ring_.consumer());
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return salias::detail::unexpected(Error::OutOfMemory);
        } catch (...) {
            return salias::detail::unexpected(Error::PlatformFail);
        }
#endif
    }

private:
    LatestChannel(std::shared_ptr<Segment> segment, Ring ring) noexcept
        : segment_(std::move(segment)), ring_(std::move(ring)) {}
    static constexpr detail::LatestLayout layout() noexcept {
        return {Format::schema, Topology, Capacity, ProducerCount, Ring::required_storage_size()};
    }
    static Result<LatestChannel> open(std::string_view name, OpenMode mode,
                                      std::optional<HugePage> huge, ShmOptions options,
                                      bool open_existing) noexcept {
#if defined(__cpp_exceptions)
        try {
#endif
            auto segment = Segment::open(name, layout(), mode, huge, options, open_existing);
            if (!segment) return salias::detail::unexpected(segment.error());
            const bool initialize = (*segment)->newly_created();
            auto attach = [&](auto storage, auto... data) {
                if constexpr (std::is_const_v<typename decltype(storage)::element_type>) {
                    return Ring::attach(storage, data...);
                } else {
                    return initialize ? Ring::create(storage, data...) : Ring::attach_writable(storage, data...);
                }
            };
            auto bind = [&](auto storage, auto data) {
                if constexpr (!kRaw)
                  return attach(storage);
                else if constexpr (kSingle)
                  return attach(storage, data.front());
                else
                  return attach(storage, data);
            };
            auto ring = mode == OpenMode::ReadOnly
                            ? bind((*segment)->storage(), (*segment)->data())
                            : bind((*segment)->writable_storage(), (*segment)->writable_data());
            if (!ring) return salias::detail::unexpected(detail::map_fixed_ring_error(ring.error()));
            if (initialize) (*segment)->publish_ready();
            return LatestChannel(std::move(*segment), std::move(*ring));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            return salias::detail::unexpected(Error::OutOfMemory);
        } catch (...) {
            return salias::detail::unexpected(Error::PlatformFail);
        }
#endif
    }
    Result<Publisher> open_publisher(std::size_t index) noexcept {
        if (!segment_ || index >= ProducerCount) return salias::detail::unexpected(Error::BadConfig);
        auto lease = segment_->acquire(index);
        if (!lease) return salias::detail::unexpected(lease.error());
#if defined(__cpp_exceptions)
        try {
#endif
            auto producer = [&] {
                if constexpr (kSingle)
                  return ring_.open_producer(lease->takeover);
                else
                  return ring_.open_producer(index, lease->takeover);
            }();
            if (!producer) {
                segment_->release(index, lease->token, lease->takeover);
                return salias::detail::unexpected(detail::map_fixed_ring_error(producer.error()));
            }
            auto writer = std::make_shared<detail::LatestWriter<Ring>>(segment_, index, lease->token,
                                                                       std::move(*producer));
            writer->token = segment_->activate(index, lease->token);
            return Publisher(std::move(writer));
#if defined(__cpp_exceptions)
        } catch (const std::bad_alloc&) {
            segment_->release(index, lease->token, lease->takeover);
            return salias::detail::unexpected(Error::OutOfMemory);
        } catch (...) {
            segment_->release(index, lease->token, lease->takeover);
            return salias::detail::unexpected(Error::PlatformFail);
        }
#endif
    }
    std::shared_ptr<Segment> segment_;
    Ring ring_;
};
}  // namespace salias
