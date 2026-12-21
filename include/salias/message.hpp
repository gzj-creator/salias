/**
 * @file src/salias/include/salias/message.hpp
 * @brief 消息借用视图与类型化通道的 Schema。
 * @details 位于 L7 公共外观层，salias::Message 的定义位于 salias/detail/channel/message.hpp。
 *          Message 是已接收消息的零拷贝借用视图，其 payload 指针指向所属 Channel
 *          的 ring 内存；该内存在消费者 release 或被覆盖前保持有效。进程间共享，
 *          线程安全语义由上层协议（MPSC/MPMC）保证。
 */
#pragma once

#include <array>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "salias/detail/common/channel_message.hpp"

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {

/// 变长字节通道的默认类型标记。
struct RawPayloadSchema final {};

namespace detail {

/// @brief 识别 std::span，避免把进程内指针/长度描述符误当成跨进程消息发送。
template <class T>
struct IsSpan : std::false_type {};

template <class Element, std::size_t Extent>
struct IsSpan<std::span<Element, Extent>> : std::true_type {};

template <class T>
struct IsStringView : std::false_type {};

template <class Character, class Traits>
struct IsStringView<std::basic_string_view<Character, Traits>> : std::true_type {};

/**
 * @brief 约束可直接按对象表示传输的固定大小消息类型。
 * @details 该约束只验证顶层类型；结构体成员不得包含进程内指针，布局兼容性仍由应用协议保证。
 *          对象 padding 也会按原样传输；不适用于需要字段级序列化或跨不可信边界的场景。
 */
template <class T>
concept WireMessage =
    std::is_object_v<T> && std::is_same_v<T, std::remove_cv_t<T>> &&
    std::is_trivially_copyable_v<T> && std::is_trivially_copy_constructible_v<T> &&
    !std::is_array_v<T> && !std::is_pointer_v<T> && !std::is_member_pointer_v<T> &&
    !IsSpan<T>::value && !IsStringView<T>::value;

/**
 * @brief Application-declared, fixed-message wire schema for a typed Channel.
 * @details The schema ID and version must be stable across processes. Bump the version whenever
 *          the field layout or meaning changes, including same-size layout changes.
 */
template <class Schema>
concept WireSchema = requires {
  typename Schema::message_type;
  requires WireMessage<typename Schema::message_type>;
  { Schema::schema_id } -> std::convertible_to<std::uint64_t>;
  requires std::is_integral_v<std::remove_cv_t<decltype(Schema::schema_id)>>;
  { Schema::version } -> std::convertible_to<std::uint32_t>;
  requires std::is_integral_v<std::remove_cv_t<decltype(Schema::version)>>;
};

struct SchemaDescriptor {
  std::uint64_t schema_id = 0;
  std::uint32_t version = 0;
  std::uint32_t payload_size = 0;
  bool typed = false;
};

template <WireSchema Schema>
consteval SchemaDescriptor schema_descriptor() {
  using T = typename Schema::message_type;
  static_assert(Schema::schema_id != 0, "schema_id zero is reserved for raw channels");
  static_assert(Schema::version != 0, "wire schema version must be explicit and non-zero");
  static_assert(std::in_range<std::uint64_t>(Schema::schema_id), "schema_id must fit in uint64_t");
  static_assert(std::in_range<std::uint32_t>(Schema::version),
                "wire schema version must fit in uint32_t");
  static_assert(sizeof(T) <= std::numeric_limits<std::uint32_t>::max(),
                "wire message exceeds the supported frame payload size");
  return {.schema_id = static_cast<std::uint64_t>(Schema::schema_id),
          .version = static_cast<std::uint32_t>(Schema::version),
          .payload_size = static_cast<std::uint32_t>(sizeof(T)),
          .typed = true};
}

inline constexpr SchemaDescriptor kRawPayloadSchema{};

template <class Schema>
struct ChannelTypes { using T = typename Schema::message_type; };
template <>
struct ChannelTypes<RawPayloadSchema> {};

template <class Schema>
consteval SchemaDescriptor channel_schema() {
  if constexpr (std::same_as<Schema, RawPayloadSchema>) return kRawPayloadSchema;
  else return schema_descriptor<Schema>();
}

/// @brief 获取一个固定类型值的只读字节视图，不分配内存。
template <WireMessage T>
std::span<const std::byte> as_bytes(const T& value) noexcept {
  return std::as_bytes(std::span<const T>{std::addressof(value), 1});
}

/**
 * @brief 从共享内存 payload 的对象表示构造本地值。
 * @note 调用方必须保证 payload 来自与 T 兼容的协议；非法对象表示不属于支持范围。
 */
template <WireMessage T>
T copy_from_bytes(std::span<const std::byte> bytes) noexcept {
  // memcpy overwrites every byte before bit_cast; avoid zero-initializing large payloads.
  std::array<std::byte, sizeof(T)> object_bytes;
  std::memcpy(object_bytes.data(), bytes.data(), sizeof(T));
  return std::bit_cast<T>(object_bytes);
}

}  // namespace detail

/**
 * @brief 用显式 schema ID 和版本绑定固定布局消息类型。
 * @tparam T 平凡可复制、可作为对象表示跨进程传输的消息类型。
 * @tparam SchemaId 应用管理的非零稳定 schema ID。
 * @tparam SchemaVersion 应用管理的非零显式布局/语义版本。
 * @details 该模板只消除重复的样板声明，不改变 wire 布局、连接校验或运行时成本。
 *          字段布局或语义变化时仍须由应用显式递增版本。
 */
template <detail::WireMessage T, std::uint64_t SchemaId, std::uint32_t SchemaVersion>
struct Schema final {
  static_assert(SchemaId != 0, "schema ID zero is reserved for raw channels");
  static_assert(SchemaVersion != 0, "wire schema version must be explicit and non-zero");

  using message_type = T;
  static constexpr std::uint64_t schema_id = SchemaId;
  static constexpr std::uint32_t version = SchemaVersion;
};

}  // namespace salias
