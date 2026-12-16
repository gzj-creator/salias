/**
 * @file src/salias/include/salias/config.hpp
 * @brief salias 公共 API 的通道配置与协议/大页枚举。
 * @details 位于 L7 公共外观层，定义用户创建 IPC 通道所需的全部可调参数。
 *          Config 由 Channel::create() 消费，并据此初始化 L0 平台层（mmap/memfd_create、
 *          huge page 选择）、L1 ring（capacity 决定环形缓冲几何）、L3 flow（num_producers/
 *          num_consumers 决定 per-producer 双模引擎布局与流控窗口）。通道一经创建，配置即
 *          持久化于共享内存命名控制块，连接者据此校验版本一致性。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {

/**
 * @brief 通道传输协议模式枚举。
 * @details FIFO/Ordered 模式按投递顺序与消费者拓扑组合；Mpmc 模式将每条消息广播给各订阅者，
 *          不是由多个订阅者竞争消费。LatestMpmc 保留每个 producer ring 的最新有界窗口，
 *          默认订阅者可跳过旧数据，也可单独选 Reliable 策略。
 *          - FIFO：生产者侧按 claim 顺序提交，适合日志类场景。
 *          - Ordered：进一步保证跨生产者的全局有序，适合事件溯源。
 *          模式一经创建不可变更。
 */
enum class Mode {
  FifoMpsc = 0,
  FifoMpmc = 1,
  OrderedMpsc = 2,
  OrderedMpmc = 3,
  LatestMpmc = 4,
};

/**
 * @brief 单个订阅者的交付策略。
 * @details Reliable 保留背压语义；DropOldest 仅适用于 LatestMpmc，允许该订阅者跳过
 *          已离开保留窗口的数据。Reliable 订阅者仍会阻止生产者覆盖其未读消息。
 */
enum class SubscriptionPolicy : std::uint32_t { Reliable = 0, DropOldest = 1 };

/**
 * @brief None 使用系统普通页，显式大页使用 Linux hugetlbfs，无法满足时创建失败。
 */
enum class HugePage { None, Size2MB, Size1GB };

/// 可靠通道由创建者选择发布协议，连接方从共享控制段读取。
enum class Profile : std::uint8_t {
  Throughput,  ///< 按已提交尾位置成批读取，默认使用整个环。
  LowLatency,  ///< 直接读取下一帧的原子帧头，保留一个空帧头阻止误读。
};

/// 创建具名通道所需的参数。排序和订阅拓扑只由 Channel 的 Mode 决定。
struct Config {
  std::string name;                  ///< 通道名称，作为共享内存命名控制块的键，必须非空。
  std::size_t capacity = 1u << 20;   ///< 可靠通道每环字节数，须为 2 的幂且按系统页对齐。Latest 使用模板容量。
  std::uint32_t num_producers = 1;   ///< 生产者数量，用于预分配 per-producer 提交槽位。
  std::uint32_t num_consumers = 1;   ///< 消费者数量；MPMC fanout 模式下决定扇出订阅索引数。
  HugePage huge = HugePage::None;    ///< 大页策略；显式大页要求 capacity 同时为所选大页大小的整数倍。
  // 每个环的在途字节数，包含帧头、可选 TTL 和对齐。0 使用协议默认值。
  // LowLatency 默认 min(8192, capacity - 8)，显式窗口须留出 8 字节的停止标记。
  std::size_t publication_window = 0;
  // 每个 producer ring 的消息数窗口，0 表示不限制。可靠模式按最慢订阅者进度背压；
  // LatestMpmc 将其作为最大保留帧数，DropOldest 满窗淘汰最旧帧，Reliable 仍可触发背压。
  // 可与 publication_window 同时使用；LatestMpmc 不支持非零 publication_window。
  std::size_t publication_window_messages = 0;
  Profile profile = Profile::Throughput;  ///< LatestMpmc 使用自己的保留策略，仅接受默认值。
};

}  // namespace salias
