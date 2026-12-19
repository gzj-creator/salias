/**
 * @file tools/disasm_check/probe_tu.cpp
 * @brief 反汇编对比的探针编译单元：落地只在用户编译单元实例化的冻结函数（设计 D2）。
 * @details channel.cpp 只显式实例化通用通道的类本身；公开头文件中的成员模板、schema-bound
 *          外观、FixedChannel 端点与 Fast*Ring 的 Producer/Consumer 只在用户编译单元实例化
 *          （附录 A4、A5）。本文件把它们显式实例化为逐函数的符号，供
 *          tools/disasm_check/disasm_compare.py 与 v6.2.0 基线逐函数比较（需求 20.2）。
 *          它也是 bench/fast_ring_compare.cpp 与 bench/fixed_channel_poll_compare.cpp 在开发机上的
 *          替代编译单元（需求 9.10），模板实参取自这两个 bench。
 *
 *          - 同一份源码分别配 v6.2.0 基线树与当前树的 include 路径编译。端点探针使用公开 API
 *            与 salias::ring，序列窗口校验探针使用两侧各自的内部头。
 *          - 显式实例化类模板会实例化它已定义的全部成员函数，包括 load_slowest、
 *            publish_consumed 等私有成员；显式实例化不做访问检查，私有成员模板 copy_received
 *            也可以直接实例化。成员模板不随类实例化，逐个显式实例化。
 *          - 显式实例化得不到独立符号的冻结函数用名字固定的 extern "C" noinline 包装函数落地：
 *            非模板 inline 函数 fast_ring_detail::atomic_at，以及 Fixed* 端点在类内 = default
 *            的移动构造、移动赋值与析构（编译器只在 odr-use 时生成它们，类的显式实例化不生成）。
 *          - 编译方式：取 channel.cpp 的编译命令，去掉 -flto 等 IPO 选项，加
 *            -ffunction-sections -c -o <obj>。本文件只编译成目标文件，不链接、不运行。
 */
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#if __has_include("salias/detail/ipc/fast_mpmc_ring.hpp")
#include "salias/detail/ipc/fast_mpmc_ring.hpp"
#include "salias/detail/ipc/fast_mpsc_ring.hpp"
#include "salias/detail/common/ring_layout.hpp"
#include "salias/detail/ipc/fast_spmc_ring.hpp"
#include "salias/detail/ipc/fast_spsc_ring.hpp"
#include "salias/config.hpp"
#include "salias/detail/common/poll_buffer.hpp"
#else
#include "salias/detail/ring/fast_mpmc_ring.hpp"
#include "salias/detail/ring/fast_mpsc_ring.hpp"
#include "salias/detail/ring/fast_ring_layout.hpp"
#include "salias/detail/ring/fast_spmc_ring.hpp"
#include "salias/detail/ring/fast_spsc_ring.hpp"
#include "salias/config.hpp"
#include "salias/detail/poll_buffer.hpp"
#endif
#include "salias/error.hpp"
#include "salias/fixed_channel.hpp"
#include "salias/message.hpp"
#include "salias/publisher.hpp"
#include "salias/subscriber.hpp"

#if __has_include("ipc/hybrid_detail.hpp")
#include "ipc/hybrid_detail.hpp"
#else
#include "core/channel/hybrid_detail.hpp"
#endif
static_assert(sizeof(salias::channel::BatchClaim) > 0);

// Mach-O 目标文件中 __text 起点的临时标号 ltmp0 与第一个函数同址，objdump -d 只显示 ltmp0。
// 让这个空函数占据起点，避免某个冻结函数在反汇编里以 ltmp0 出现。
extern "C" [[gnu::noinline]] void disasm_probe_text_begin() noexcept {}

namespace disasm_probe {

/// 与 bench/fixed_channel_poll_compare.cpp 的 Message 布局相同的 64 B 消息。
struct alignas(64) Payload64 {
  std::uint64_t sequence = 0;
  std::uint32_t producer = 0;
  std::uint32_t reserved = 0;
  std::uint64_t origin_ns = 0;
  std::array<std::uint8_t, 40> body{};
};
static_assert(sizeof(Payload64) == 64);

/// schema ID 与版本取自 bench/fixed_channel_poll_compare.cpp 的 MessageSchema。
struct Payload64Schema {
  using message_type = Payload64;
  static constexpr std::uint64_t schema_id = 0x4649584544504F4Cull;
  static constexpr std::uint32_t version = 1;
};

/// Subscriber<M>::poll<Handler> 的处理器，形状同 bench/hotpath_ab.cpp 的 poll 回调。
struct RawPollHandler {
  std::uint64_t* expected;
  bool* failed;

  void operator()(const salias::Message& message) const noexcept {
    std::uint64_t sequence = 0;
    std::memcpy(&sequence, message.payload.data(), sizeof(sequence));
    if (sequence != *expected) {
      *failed = true;
    }
    ++*expected;
  }
};

/// FixedSubscriber::poll<Handler> 的处理器，形状同 bench/fixed_channel_poll_compare.cpp。
struct FixedPollHandler {
  std::uint64_t* received;
  bool* valid;

  void operator()(const Payload64& message) const noexcept {
    if (!*valid || message.sequence != *received) {
      *valid = false;
      return;
    }
    ++*received;
  }
};

// bench/fast_ring_compare.cpp 的 dispatch<PayloadSize>() 按以下公式选 slot 数：
// Spsc/Spmc 用 kCapacity，Mpsc/Mpmc 用 kSmallCapacity；payload 为 64 或 256。
inline constexpr std::size_t kMiB = 1u << 20;
template <std::size_t PayloadSize>
inline constexpr std::size_t kCapacity = std::bit_ceil(kMiB / PayloadSize);
template <std::size_t PayloadSize>
inline constexpr std::size_t kSmallCapacity = std::bit_ceil(kMiB / 4 / PayloadSize);
static_assert(kCapacity<64> == 16384 && kSmallCapacity<64> == 4096);
static_assert(kCapacity<256> == 4096 && kSmallCapacity<256> == 1024);

// bench/fixed_channel_poll_compare.cpp 用 Spsc、kCapacity = 4096；其余三种拓扑用同一 schema、
// 同一 slot 数与 FixedChannel 的默认参与者数（Mpsc 2P1C、Spmc 1P2C、Mpmc 2P2C）。
inline constexpr std::size_t kFixedCapacity = 4096;
using FixedSpsc =
    salias::FixedChannel<salias::FixedTopology::Spsc, Payload64Schema, kFixedCapacity>;
using FixedMpsc =
    salias::FixedChannel<salias::FixedTopology::Mpsc, Payload64Schema, kFixedCapacity>;
using FixedSpmc =
    salias::FixedChannel<salias::FixedTopology::Spmc, Payload64Schema, kFixedCapacity>;
using FixedMpmc =
    salias::FixedChannel<salias::FixedTopology::Mpmc, Payload64Schema, kFixedCapacity>;

// 下方 Fast*Ring 实例化清单覆盖 FixedChannel 选用的 ring。
static_assert(std::is_same_v<FixedSpsc::Ring, salias::ring::FastSpscRing<64, 4096>>);
static_assert(std::is_same_v<FixedMpsc::Ring, salias::ring::FastMpscRing<64, 4096, 2>>);
static_assert(std::is_same_v<FixedSpmc::Ring, salias::ring::FastSpmcRing<64, 4096, 2>>);
static_assert(std::is_same_v<FixedMpmc::Ring, salias::ring::FastMpmcRing<64, 4096, 2, 2>>);

// FastMpscRing、FastMpmcRing 的 Producer 是 lane 的 Producer（别名不能用于显式实例化），
// 所以显式实例化 lane 的 Producer。别名目标若改变，这里编译失败，覆盖不会悄悄丢失。
static_assert(std::is_same_v<salias::ring::FastMpscRing<64, 4096, 2>::Producer,
                             salias::ring::FastSpscRing<64, 4096>::Producer>);
static_assert(std::is_same_v<salias::ring::FastMpscRing<256, 1024, 2>::Producer,
                             salias::ring::FastSpscRing<256, 1024>::Producer>);
static_assert(std::is_same_v<salias::ring::FastMpmcRing<64, 4096, 2, 2>::Producer,
                             salias::ring::FastSpmcRing<64, 4096, 2>::Producer>);
static_assert(std::is_same_v<salias::ring::FastMpmcRing<256, 1024, 2, 2>::Producer,
                             salias::ring::FastSpmcRing<256, 1024, 2>::Producer>);

}  // namespace disasm_probe

// ---------------------------------------------------------------------------------------------
// 附录 A5：四种 Fast*Ring 的 Producer 与 Consumer（含私有成员函数）。
// ---------------------------------------------------------------------------------------------

// payload 64。Spsc：FastSpscRing<64, 16384>。
template class salias::ring::FastSpscRing<64, 16384>::Producer;
template class salias::ring::FastSpscRing<64, 16384>::Consumer;
// Mpsc：FastMpscRing<64, 4096, 2>，Producer 来自 lane FastSpscRing<64, 4096>。
// FixedChannel Spsc 使用 FastSpscRing<64, 4096> 本身，所以它的 Consumer 也要实例化。
template class salias::ring::FastSpscRing<64, 4096>::Producer;
template class salias::ring::FastSpscRing<64, 4096>::Consumer;
template class salias::ring::FastMpscRing<64, 4096, 2>::Consumer;
// Spmc：FastSpmcRing<64, 16384, 2>。
template class salias::ring::FastSpmcRing<64, 16384, 2>::Producer;
template class salias::ring::FastSpmcRing<64, 16384, 2>::Consumer;
// Mpmc：FastMpmcRing<64, 4096, 2, 2>，Producer 来自 lane FastSpmcRing<64, 4096, 2>。
// FixedChannel Spmc 使用 FastSpmcRing<64, 4096, 2> 本身，所以它的 Consumer 也要实例化。
template class salias::ring::FastSpmcRing<64, 4096, 2>::Producer;
template class salias::ring::FastSpmcRing<64, 4096, 2>::Consumer;
template class salias::ring::FastMpmcRing<64, 4096, 2, 2>::Consumer;

// payload 256。Spsc：FastSpscRing<256, 4096>。
template class salias::ring::FastSpscRing<256, 4096>::Producer;
template class salias::ring::FastSpscRing<256, 4096>::Consumer;
// Mpsc：FastMpscRing<256, 1024, 2>，Producer 来自 lane FastSpscRing<256, 1024>。
template class salias::ring::FastSpscRing<256, 1024>::Producer;
template class salias::ring::FastMpscRing<256, 1024, 2>::Consumer;
// Spmc：FastSpmcRing<256, 4096, 2>。
template class salias::ring::FastSpmcRing<256, 4096, 2>::Producer;
template class salias::ring::FastSpmcRing<256, 4096, 2>::Consumer;
// Mpmc：FastMpmcRing<256, 1024, 2, 2>，Producer 来自 lane FastSpmcRing<256, 1024, 2>。
template class salias::ring::FastSpmcRing<256, 1024, 2>::Producer;
template class salias::ring::FastMpmcRing<256, 1024, 2, 2>::Consumer;

// ---------------------------------------------------------------------------------------------
// 附录 A4 fixed_channel.hpp：四种拓扑的 FixedPublishClaim、FixedPublisher、FixedSubscriber。
// ---------------------------------------------------------------------------------------------

// 宏体使用反斜杠续行，续行行尾不得追加 // 注释。
#define DISASM_PROBE_FIXED_TOPOLOGY(channel)                                                   \
  template class salias::FixedPublishClaim<disasm_probe::channel::Ring>;                      \
  template class salias::FixedPublisher<disasm_probe::channel::Ring,                           \
                                        disasm_probe::Payload64Schema>;                        \
  template class salias::FixedSubscriber<disasm_probe::channel::Ring,                          \
                                         disasm_probe::Payload64Schema>;                       \
  template std::size_t                                                                         \
  salias::FixedSubscriber<disasm_probe::channel::Ring, disasm_probe::Payload64Schema>::poll<  \
      32, 64, disasm_probe::FixedPollHandler>(disasm_probe::FixedPollHandler&&) noexcept

DISASM_PROBE_FIXED_TOPOLOGY(FixedSpsc);
DISASM_PROBE_FIXED_TOPOLOGY(FixedMpsc);
DISASM_PROBE_FIXED_TOPOLOGY(FixedSpmc);
DISASM_PROBE_FIXED_TOPOLOGY(FixedMpmc);

#undef DISASM_PROBE_FIXED_TOPOLOGY

// ---------------------------------------------------------------------------------------------
// 附录 A4 publisher.hpp、subscriber.hpp：六种模式的成员模板与 schema-bound 外观。
// raw Publisher/Subscriber/PublishClaim 类本身由 channel.cpp 显式实例化，这里不重复。
// ---------------------------------------------------------------------------------------------

// 宏体使用反斜杠续行，续行行尾不得追加 // 注释。
#define DISASM_PROBE_CHANNEL_MODE(mode)                                                        \
  template salias::Result<void> salias::Publisher<salias::Mode::mode>::send<                   \
      disasm_probe::Payload64>(const disasm_probe::Payload64&) noexcept;                      \
  template salias::Result<void> salias::Publisher<salias::Mode::mode>::send_for<               \
      disasm_probe::Payload64>(const disasm_probe::Payload64&, std::chrono::nanoseconds)       \
      noexcept;                                                                                \
  template salias::Result<std::optional<disasm_probe::Payload64>>                              \
  salias::Subscriber<salias::Mode::mode>::try_recv_copy<disasm_probe::Payload64>() noexcept;   \
  template salias::Result<disasm_probe::Payload64>                                             \
  salias::Subscriber<salias::Mode::mode>::recv_copy<disasm_probe::Payload64>() noexcept;       \
  template salias::Result<disasm_probe::Payload64>                                             \
  salias::Subscriber<salias::Mode::mode>::copy_received<disasm_probe::Payload64>(              \
      const salias::Message&) noexcept;                                                        \
  template std::size_t salias::Subscriber<salias::Mode::mode>::poll<                           \
      32, 64, disasm_probe::RawPollHandler>(disasm_probe::RawPollHandler&&) noexcept;  \
  template class salias::PublishClaim<salias::Mode::mode, disasm_probe::Payload64Schema>;     \
  template class salias::Publisher<salias::Mode::mode, disasm_probe::Payload64Schema>;        \
  template salias::Result<void>                                                                \
  salias::Publisher<salias::Mode::mode, disasm_probe::Payload64Schema>::send<                  \
      const disasm_probe::Payload64&>(const disasm_probe::Payload64&) noexcept;               \
  template salias::Result<void>                                                                \
  salias::Publisher<salias::Mode::mode, disasm_probe::Payload64Schema>::send_for<              \
      const disasm_probe::Payload64&>(const disasm_probe::Payload64&,                         \
                                      std::chrono::nanoseconds) noexcept;                      \
  template class salias::Subscriber<salias::Mode::mode, disasm_probe::Payload64Schema>

DISASM_PROBE_CHANNEL_MODE(FifoMpsc);
DISASM_PROBE_CHANNEL_MODE(FifoMpmc);
DISASM_PROBE_CHANNEL_MODE(OrderedMpsc);
DISASM_PROBE_CHANNEL_MODE(OrderedMpmc);
DISASM_PROBE_CHANNEL_MODE(FifoSpsc);
DISASM_PROBE_CHANNEL_MODE(FifoSpmc);

#undef DISASM_PROBE_CHANNEL_MODE

// ---------------------------------------------------------------------------------------------
// 附录 A4 message.hpp 与 detail/poll_buffer.hpp。
// ---------------------------------------------------------------------------------------------

template std::span<const std::byte> salias::detail::as_bytes<disasm_probe::Payload64>(
    const disasm_probe::Payload64&) noexcept;
template disasm_probe::Payload64 salias::detail::copy_from_bytes<disasm_probe::Payload64>(
    std::span<const std::byte>) noexcept;
// 默认吞吐轮询使用 32 个描述符。
template class salias::detail::PollMessageBuffer<32>;

// ---------------------------------------------------------------------------------------------
// 包装函数：显式实例化得不到独立符号的冻结函数。函数名固定，不随类型改名变化。
// ---------------------------------------------------------------------------------------------

extern "C" {

// 附录 A2。独立比较序列窗口校验的生成代码，建表与连接调用方的指令另见综合差异报告。
[[gnu::noinline]] bool disasm_probe_sequence_low_window_fits(
    std::uint32_t num_producers, std::size_t capacity) noexcept {
  return salias::channel::hybrid_detail::sequence_low_window_fits(num_producers, capacity);
}

// 附录 A5 fast_ring_detail::atomic_at 是非模板 inline 函数，落地它在 Producer/Consumer 中的
// 两种用法。

/// acquire 读：try_read、try_claim 刷新游标与 load_slowest 的用法。
[[gnu::noinline]] std::uint64_t disasm_probe_fast_ring_atomic_at_load_acquire(
    std::byte* base, std::size_t offset) noexcept {
  return salias::ring::fast_ring_detail::atomic_at(base, offset).load(std::memory_order_acquire);
}

/// release 写：commit 与 publish_consumed 的用法。
[[gnu::noinline]] void disasm_probe_fast_ring_atomic_at_store_release(
    std::byte* base, std::size_t offset, std::uint64_t value) noexcept {
  salias::ring::fast_ring_detail::atomic_at(base, offset).store(value, std::memory_order_release);
}

// 附录 A4 的 FixedPublishClaim、FixedPublisher、FixedSubscriber 在类内 = default 的移动构造、
// 移动赋值与析构。每个包装函数只 odr-use 一个成员，生成的代码即该成员的函数体。
// 宏体使用反斜杠续行，续行行尾不得追加 // 注释。
#define DISASM_PROBE_DEFAULTED_MEMBERS(name, type)                                             \
  [[gnu::noinline]] void disasm_probe_##name##_move_construct(void* storage,                  \
                                                               type* source) noexcept {        \
    ::new (storage) type(std::move(*source));                                                  \
  }                                                                                            \
  [[gnu::noinline]] void disasm_probe_##name##_move_assign(type* target,                      \
                                                            type* source) noexcept {           \
    *target = std::move(*source);                                                              \
  }                                                                                            \
  [[gnu::noinline]] void disasm_probe_##name##_destroy(type* target) noexcept {                \
    std::destroy_at(target);                                                                   \
  }

#define DISASM_PROBE_FIXED_DEFAULTED_MEMBERS(topology, channel)                                \
  DISASM_PROBE_DEFAULTED_MEMBERS(fixed_##topology##_publish_claim,                             \
                                 salias::FixedPublishClaim<disasm_probe::channel::Ring>)       \
  DISASM_PROBE_DEFAULTED_MEMBERS(fixed_##topology##_publisher,                                 \
                                 disasm_probe::channel::Publisher)                             \
  DISASM_PROBE_DEFAULTED_MEMBERS(fixed_##topology##_subscriber,                                \
                                 disasm_probe::channel::Subscriber)

DISASM_PROBE_FIXED_DEFAULTED_MEMBERS(spsc, FixedSpsc)
DISASM_PROBE_FIXED_DEFAULTED_MEMBERS(mpsc, FixedMpsc)
DISASM_PROBE_FIXED_DEFAULTED_MEMBERS(spmc, FixedSpmc)
DISASM_PROBE_FIXED_DEFAULTED_MEMBERS(mpmc, FixedMpmc)

#undef DISASM_PROBE_FIXED_DEFAULTED_MEMBERS
#undef DISASM_PROBE_DEFAULTED_MEMBERS

}  // extern "C"
