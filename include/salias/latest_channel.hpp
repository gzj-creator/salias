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

// 预留区只属于写端，commit 才会原子复制到可覆盖的共享槽。放弃预留只取消本地操作。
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
  std::span<std::byte> payload() noexcept { return owner_ ? bytes_ : std::span<std::byte>{}; }

 private:
  LatestPublishClaim(std::shared_ptr<detail::LatestWriter<Ring>> owner, std::span<std::byte> bytes)
      : owner_(std::move(owner)), bytes_(bytes) {}
  std::shared_ptr<detail::LatestWriter<Ring>> owner_;
  std::span<std::byte> bytes_;
  template <class, class>
  friend class LatestPublisher;
};

template <class Ring, class Schema>
class LatestPublisher {
  static constexpr bool kRaw = std::same_as<Schema, RawPayloadSchema>;
  using WriterState = detail::LatestWriter<Ring>;

 public:
  using T = typename detail::LatestFormat<Schema>::T;
  using Claim = LatestPublishClaim<Ring>;
  LatestPublisher(LatestPublisher&&) noexcept = default;
  LatestPublisher& operator=(LatestPublisher&&) noexcept = default;

  template <class U>
    requires(!kRaw && std::same_as<std::remove_cvref_t<U>, T>)
  Result<void> send(U&& value) noexcept {
    return push(detail::as_bytes(value));
  }
  Result<void> send(std::span<const std::byte> bytes) noexcept
    requires kRaw
  {
    return push(bytes);
  }

  Result<Claim> try_claim() noexcept
    requires(!kRaw)
  {
    return reserve();
  }
  Result<Claim> try_claim(std::size_t size) noexcept
    requires kRaw
  {
    return reserve(size);
  }
  Result<void> commit(Claim&& claim) noexcept {
    if (!state_ || claim.owner_ != state_) return salias::detail::unexpected(Error::BadConfig);
    claim.owner_.reset();
    auto result = state_->producer.commit();
    if (!result) return salias::detail::unexpected(detail::map_fixed_ring_error(result.error()));
    return {};
  }

  template <class Writer>
    requires(!kRaw &&
             requires(Writer& writer) {
               { writer(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
             })
  Result<void> try_publish(Writer&& writer) noexcept {
    return publish(writer);
  }
  template <class Writer>
    requires(kRaw &&
             requires(Writer& writer) {
               { writer(std::span<std::byte>{}) } noexcept -> std::same_as<void>;
             })
  Result<void> try_publish(std::size_t size, Writer&& writer) noexcept {
    return publish(writer, size);
  }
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
  // 成功时返回正文长度（含零长度）。缓冲区不足时游标停留在当前帧。
  Result<std::optional<std::size_t>> try_recv_copy(std::span<std::byte> dest) noexcept
    requires kRaw
  {
    return copy(dest);
  }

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
  template <std::size_t MaxMessages = 32, class Handler>
    requires(kRaw && MaxMessages > 0 &&
             requires(Handler& handle, const T& bytes) {
               { handle(bytes) } noexcept;
             })
  std::size_t poll(std::span<std::byte> dest, Handler&& handler) noexcept {
    return drain<MaxMessages>(dest, handler);
  }
  // 显式报告短缓冲等接收错误；若本批已成功投递部分消息，先返回已投递条数。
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

  std::uint64_t lagged_messages() const noexcept {
    return owner_ ? consumer_.lagged_messages() : 0;
  }
  std::uint64_t skipped_messages() const noexcept {
    return owner_ ? consumer_.skipped_messages() : 0;
  }
  Result<std::uint64_t> skip_to_latest() noexcept {
    if (!owner_) return salias::detail::unexpected(Error::BadConfig);
    return consumer_.skip_to_latest();
  }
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

// Capacity 对 WireSchema 表示每 lane 槽数，对 RawPayloadSchema 表示每 lane 字节数。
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

  /// 创建读写映射。每个发布者独占一个从 0 开始的索引。
  static Result<LatestChannel> create(std::string_view name, HugePage huge = HugePage::None,
                                      ShmOptions options = {}) noexcept {
    return open(name, OpenMode::ReadWrite, huge, options, false);
  }
  /// 创建或按原布局读写挂载，保留各写者的已提交窗口。
  static Result<LatestChannel> open_or_create(std::string_view name, HugePage huge = HugePage::None,
                                              ShmOptions options = {}) noexcept {
    return open(name, OpenMode::ReadWrite, huge, options, true);
  }
  static Result<void> unlink(std::string_view name) noexcept {
    return Segment::unlink(name, layout());
  }
  /// 默认只读。跨进程发布须显式选择 ReadWrite。
  static Result<LatestChannel> connect(std::string_view name,
                                       OpenMode mode = OpenMode::ReadOnly) noexcept {
    return open(name, mode, std::nullopt, {}, false);
  }
  static constexpr std::size_t capacity() noexcept { return Capacity; }
  static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
  [[nodiscard]] bool alive() const noexcept { return segment_ != nullptr && segment_->alive(); }
  Result<Publisher> publisher() noexcept
    requires kSingle
  {
    return open_publisher(0);
  }
  Result<Publisher> publisher(std::size_t index) noexcept
    requires(!kSingle)
  {
    return open_publisher(index);
  }
  /// 独立读者从各 lane 的已提交尾开始，进度和计数全部在本地。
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
