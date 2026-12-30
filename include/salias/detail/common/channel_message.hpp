/**
 * @file src/salias/include/salias/detail/channel/message.hpp
 * @brief 定义通道层的消息与发布申领类型：salias::Message、channel::Claim、channel::BatchClaim。
 * @details 这些类型原先位于已删除的 L3 层的 consumer 与 producer 头文件中。
 *          L3 删除后由本头文件承接，字段、顺序与默认值与原定义逐一相同，布局由
 *          tests/api/layout_contract_test.cpp 的编译期断言固定。
 *          本头文件不依赖 core/ring 下的任何头文件，只依赖标准库与 salias/detail/channel/error.hpp。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include "salias/detail/common/expected.hpp"
#include <span>

#include "salias/detail/common/channel_error.hpp"

namespace salias {

/**
 * @brief 消费端从 ring 读出的一条帧的只读视图。
 * @details payload 指向 ring 内部内存，不归本结构所有。调用方必须在推进消费位置
 *          或生产者写入新帧之前使用完 payload，否则数据可能被覆盖。
 *          position 为本帧起始字节偏移，next_position 为下一帧起始偏移（含帧对齐）。
 *          meta 携带帧头元数据（generation 与标志位）。
 *          所有字段为值类型，可安全拷贝。
 */
struct Message {
    std::span<const std::byte> payload;         ///< 帧负载只读视图（指向 ring 内部内存）
    std::uint64_t position = 0;                 ///< 本帧在 ring 中的起始字节偏移
    std::uint64_t next_position = 0;            ///< 下一帧的起始字节偏移（含帧对齐）
    std::uint32_t meta = 0;                     ///< 帧头元数据（generation、标志位）
    std::uint64_t sequence = 0;                 ///< 帧序列号（由上层填充，通道层透传）
    std::uint32_t producer_id = 0;              ///< 生产者标识（多生产场景下区分来源）
    std::uint64_t expires_at_monotonic_ns = 0;  ///< 0 表示无 TTL，否则为 CLOCK_MONOTONIC 截止值
};

namespace channel {

/**
 * @brief 一次 claim 的结果，描述预留的可写 payload 区域。
 * @details payload 指向 ring 内部内存，commit 前归当前生产者独占。
 *          start_pos 为帧起始字节偏移，payload_len 为负载字节数（不含帧头），
 *          meta 为预计算的帧头元数据。本结构不拥有内存，仅持有视图。
 */
struct Claim {
    std::span<std::byte> payload;               ///< 预留的可写负载区域（指向 ring 内存）
    std::uint64_t start_pos = 0;                ///< 帧起始字节偏移
    std::uint32_t payload_len = 0;              ///< 负载字节数（不含帧头）
    std::uint32_t meta = 0;                     ///< 预计算的帧头元数据（generation、标志位）
    std::uint64_t sequence = 0;                 ///< 帧序列号（由上层填充，通道层透传）
    std::uint32_t producer_id = 0;              ///< 生产者标识
    std::uint64_t expires_at_monotonic_ns = 0;  ///< 0 表示无 TTL
};

/**
 * @brief 一次批量 claim 的结果，描述连续预留的多帧区域。
 * @details region 为 ring 中连续可写的内存区，承载 frame_count 个等长帧，
 *          每帧长度为 frame_len（帧头、负载与对齐填充之和）。start_pos 为首帧起始偏移；
 *          payload_len 为单帧原始负载长度，不含对齐填充；base_sequence 为首帧序列号，
 *          后续帧依次递增。所有帧共用同一个 has_expiry 与 expires_at_monotonic_ns。
 *          生命周期与所有权同 Claim：commit 前独占，本结构不持有内存。
 */
struct BatchClaim {
    std::span<std::byte> region;                ///< 批量预留的连续可写区（含全部帧的帧头与负载）
    std::uint64_t start_pos = 0;                ///< 首帧起始字节偏移
    std::uint32_t frame_len = 0;                ///< 单帧长度（帧头 + 负载 + 对齐，定长）
    std::uint32_t frame_count = 0;              ///< 帧数量
    std::uint32_t payload_len = 0;              ///< 单帧原始负载字节数，不含帧头或对齐填充
    std::uint64_t base_sequence = 0;            ///< 首帧序列号，后续帧依次 +1
    std::uint32_t producer_id = 0;              ///< 生产者标识
    bool has_expiry = false;                    ///< 是否每帧附带单调时钟截止值
    std::uint64_t expires_at_monotonic_ns = 0;  ///< 本批所有帧共用的截止值
};

/// Claim 操作的结果：成功返回 Claim，失败返回 PublishError。
using ClaimResult = salias::detail::Expected<Claim, PublishError>;

}  // namespace channel

}  // namespace salias
