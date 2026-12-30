/**
 * @file src/salias/src/channel.cpp
 * @brief L7 公共 API 层：具名跨进程 channel 的实现，桥接共享内存 ring 与端点。
 * @details 本文件位于分层架构最上层 L7 salias 公共 API，向下依赖 L5 channel
 *（SharedHybridMpscChannel）、L1 ring（MagicRing）与 L0 平台层
 *（mmap/shm_open/hugetlbfs）。核心职责是把 per-producer 的共享环形缓冲封装为
 * 可跨进程发现的具名 channel：首个进程以 create() 创建控制段与 ring 段并发布
 * ready 标志，后续进程以 connect() 等待 ready 后挂载。
 * 关键不变式：控制段（NamedControl）固定 16 KiB，所有热点计数器按 cache line
 * 对齐并填充，避免跨进程 false sharing；ready 字段以 acquire/release 内存序
 * 实现发布-订阅同步。
 */

#include "salias/channel.hpp"

#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "ipc/shared_hybrid_mpsc.hpp"
#include "common/platform/monotonic_clock.hpp"
#include "ipc/asymmetric_fence.hpp"
#include "common/ring/magic_ring.hpp"
#include "ipc/shm_lifecycle.hpp"

namespace salias {
/// @brief salias 顶层命名空间，聚合公共 API（channel/publisher/subscriber）及其实现细节。

namespace {
/// @brief 匿名命名空间，仅本翻译单元可见的具名通道辅助类型与函数。

inline constexpr std::uint32_t kNamedMagic = 0x53414C43u;  // ASCII "SALC"，校验控制段归属。
inline constexpr std::uint32_t kNamedVersion = 18;  // 含创建者身份与发布槽令牌协议版本，connect 须严格匹配。
inline constexpr std::size_t kControlSize = 16u * 1024u;  // 控制段固定 16 KiB。
inline constexpr std::size_t kCacheLineGuard = 128;  // 双 cache line 填充宽度，规避伪共享。
inline constexpr std::size_t kMaxProducers = 16;  // 单 channel 最大 producer 数。
inline constexpr std::size_t kMaxLocalConsumers = 8;
inline constexpr std::size_t kConsumerSlots = kMaxLocalConsumers + 1;  // 出站桥独占最后一个启用的槽。
// 非法端点哨兵值，用于标记未分配或无效的 producer/consumer id。
inline constexpr std::uint32_t kInvalidEndpoint = std::numeric_limits<std::uint32_t>::max();
using shm_detail::process_start_token;
using shm_detail::is_registered_process_alive;

/// @brief 具名 ring 的后端存储类型。
/// @details PosixShm 使用 shm_open 共享内存；Hugetlbfs 使用挂载在 hugetlbfs 的普通文件，
/// 后者走 huge page 以降低 TLB miss，适合大容量低延迟场景。
enum class NamedRingBackend { PosixShm, Hugetlbfs };

/// @brief 具名 ring 的后端与 huge page 规格。
/// @details 在 create/connect 之间以 flags 编码透传，保证两端选用一致的后端。
struct NamedRingSpec {
    NamedRingBackend backend = NamedRingBackend::PosixShm;  ///< 共享内存后端。
    HugePage huge = HugePage::None;  ///< huge page 规格（None 表示普通页）。
};

/// @brief 单个 consumer sequence 的共享槽，64 字节对齐并填充至整条 cache line。
/// @details 一个 consumer 对应一个此槽，存放该 consumer 已消费到的 sequence；
/// 填充确保不同 consumer 的 sequence 落在不同 cache line，避免跨进程 false sharing。
struct alignas(64) NamedPositionSlot {
    std::uint64_t value = 0;                      ///< consumer 当前的消费 position/sequence。
    std::byte pad[64 - sizeof(std::uint64_t)]{};  ///< 填充至 64 字节。
};

/// @brief 一个订阅者注册槽，记录进程身份以区分存活与已退出的消费者。
struct alignas(64) NamedConsumerSlot {
    std::uint64_t state = 0;  ///< 注册代际与阶段，原子发布。
    std::uint32_t pid = 0;    ///< 注册该订阅者的进程 ID。
    std::uint64_t process_start = 0;  ///< 进程启动标识，用于识别 PID 复用。
    std::uint64_t notification_ticket = 0;  ///< Adaptive one-shot registration token。
    std::byte pad[64 - (3 * sizeof(std::uint64_t) + 2 * sizeof(std::uint32_t))]{};
};

/// @brief 某 producer 视角下一个 consumer 的游标（position + sequence），64 字节对齐。
/// @details position 指消费到的字节位置，sequence 指消费到的序列号；二者打包进同一
/// cache line 以保证读取一致性，填充避免相邻 consumer 游标伪共享。
struct alignas(64) NamedConsumerCursorSlot {
    std::uint64_t position = 0;  ///< consumer 在该 producer ring 内的消费位置（字节偏移）。
    std::uint64_t sequence = 0;          ///< consumer 已消费到的序列号。
    std::uint64_t message_sequence = 0;  ///< consumer 已消费消息数(per producer)。
    std::uint64_t generation = 0;        ///< 游标所属的订阅代际。
};

/// @brief 单个 producer 的共享状态槽，双 cache line 对齐。
/// @details 存放该 producer 对外可见的发布 position 与本地序列号；尾部内嵌每个 consumer 的
/// 游标数组，使流控判断（能否继续 publish）所需的全部信息集中在同一 producer 槽内，
/// 减少跨 cache line 访问。填充宽度 kCacheLineGuard=128 隔离头部热字段与尾部 consumer 数组。
struct alignas(kCacheLineGuard) NamedProducerSlot {
    std::uint64_t visible_producer_pos = 0;  ///< 已对外可见（已发布）的 position。
    std::uint64_t local_sequence = 0;  ///< 本地已 claim 的序列号（可能尚未发布）。
    std::uint64_t reservation_position = 0;  ///< 当前 producer 已预留到的写尾。
    std::uint64_t reservation_sequence = 0;  ///< reservation_position 对应的下一序列号。
    std::uint64_t reservation_message_sequence = 0;  ///< producer 已预留消息数。
    alignas(64) channel::hybrid_detail::ReservationLog reservations{};  ///< 持久通道预留快照。

    alignas(kCacheLineGuard) shm_detail::WriterSlot owner{};  ///< 带代次的原子发布槽所有权令牌与启动标识。
    std::uint32_t claim_active = 0;       ///< claim 正在更新 reservation 时置位。
    std::uint32_t recovery_required = 0;  ///< 无法安全移交发布槽时置位。
    std::byte coordination_pad[kCacheLineGuard - (sizeof(shm_detail::WriterSlot) +
                                                  2 * sizeof(std::uint32_t))]{};
    std::array<NamedConsumerCursorSlot, kConsumerSlots> consumers{};  ///< 各 consumer 游标。
};

/// @brief 控制段布局，固定 16 KiB，跨进程共享，存放 channel 元数据与全部 producer/consumer 游标。
/// @details 所有计数器按 cache line 对齐：global_sequence、producer_slots 等热字段各自独占一条
/// cache line，避免多核并发读写引发 false sharing。ready 字段配合 acquire/release 内存序，
/// 作为创建端发布、连接端等待的同步点。不变式：magic/version 由创建端写入且此后不变；
/// ready 从新建共享段的零值变为 kReady，移除名称前改为 kRetired。
struct alignas(kCacheLineGuard) NamedControl {
    std::uint32_t magic = 0;     ///< 魔数 "SALC"，校验控制段归属。
    std::uint32_t version = 0;   ///< 布局版本号，connect 端必须严格匹配。
    std::uint32_t mode = 0;      ///< channel 模式（Mode 枚举值），决定 ordering/fanout。
    std::uint32_t flags = 0;     ///< 后端/huge page 编码标志位。
    std::uint64_t capacity = 0;  ///< 单 ring 字节容量（2 的幂且页对齐）。
    std::uint64_t fixed_payload_size = 0;  ///< 0 表示变长 payload；非零时接收路径使用定长帧。
    std::uint32_t ready;  ///< 就绪标志：创建端置 1（release），连接端等 1（acquire）。
    std::uint32_t wait_word = 0;           ///< 等待策略唤醒字（wait strategy 回填）。
    std::uint32_t notification_enabled = 0;  ///< Adaptive 通知 sticky 开关。
    std::uint64_t publication_window = 0;  ///< 发布流控窗口。
    std::uint32_t num_local_consumers = 0;  ///< 业务订阅槽数。
    std::uint64_t publication_window_messages = 0;  ///< 每 producer ring 的消息数窗口。
    std::uint64_t registration_gate = 0;            ///< 注册订阅者时暂时阻止新 claim。
    std::uint64_t registration_gate_process_start = 0;  ///< gate 所有者进程启动标识。
    std::uint64_t schema_id = 0;                        ///< 应用声明的稳定 wire schema ID。
    std::uint32_t schema_version = 0;       ///< 应用显式递增的 wire schema 版本。
    std::uint32_t schema_flags = 0;         ///< bit 0 表示绑定了固定消息 schema。
    std::uint8_t claim_fence_protocol = 0;  ///< claim 屏障协议（0=seq_cst，1=membarrier）。
    Profile profile = Profile::Throughput;
    std::uint8_t bridge_slot = 0;  ///< 重开时区分纯 IPC、入站桥和出站桥。
    std::byte header_pad0[5]{};             ///< 对齐 registration_gate_generation 至偏移 112。
    std::uint64_t registration_gate_generation = 0;  ///< 跨进程单调递增的注册门世代号。
    std::byte header_pad[shm_detail::kIdentityOffset - 120]{};  ///< 对齐至统一身份偏移 128。
    shm_detail::Identity identity{};  ///< 创建者身份、实例 ID、命名空间与后端摘要。
    std::byte pad[2 * kCacheLineGuard - (shm_detail::kIdentityOffset + sizeof(shm_detail::Identity))]{};

    alignas(kCacheLineGuard) std::uint64_t global_sequence = 0;  ///< 持久多写者全序的低 16 位选择各环快照。
    alignas(kCacheLineGuard) std::uint32_t producer_slots = 0;  ///< 预留对齐字段（v18 由每槽 WriterSlot 表达）。
    alignas(kCacheLineGuard) std::uint32_t num_producers = 0;  ///< 预设 producer 总数。
    alignas(kCacheLineGuard) std::uint32_t num_consumers = 0;  ///< 启用的订阅槽总数，含出站桥。
    alignas(kCacheLineGuard) std::array<NamedConsumerSlot, kConsumerSlots> consumers{};
    // 各 consumer 的消费 sequence 槽。
    alignas(kCacheLineGuard) std::array<NamedPositionSlot, kConsumerSlots> consumer_sequences{};
    // 各 producer 的共享状态槽（含其 consumer 游标）。
    alignas(kCacheLineGuard) std::array<NamedProducerSlot, kMaxProducers> producers{};
};

// 布局断言：确保 cache line 填充正确，槽大小符合预期，控制段不超过 16 KiB。
static_assert(sizeof(NamedPositionSlot) == 64);
static_assert(sizeof(NamedConsumerSlot) == 64);
static_assert(sizeof(NamedConsumerCursorSlot) == 64);
static_assert(sizeof(NamedControl) == kControlSize);

static_assert(alignof(NamedPositionSlot) == 64);
static_assert(offsetof(NamedPositionSlot, value) == 0);
static_assert(offsetof(NamedPositionSlot, pad) == 8);

static_assert(alignof(NamedConsumerSlot) == 64);
static_assert(offsetof(NamedConsumerSlot, state) == 0);
static_assert(offsetof(NamedConsumerSlot, pid) == 8);
static_assert(offsetof(NamedConsumerSlot, process_start) == 16);
static_assert(offsetof(NamedConsumerSlot, notification_ticket) == 24);
static_assert(offsetof(NamedConsumerSlot, pad) == 32);

static_assert(alignof(NamedConsumerCursorSlot) == 64);
static_assert(offsetof(NamedConsumerCursorSlot, position) == 0);
static_assert(offsetof(NamedConsumerCursorSlot, sequence) == 8);
static_assert(offsetof(NamedConsumerCursorSlot, message_sequence) == 16);
static_assert(offsetof(NamedConsumerCursorSlot, generation) == 24);

static_assert(sizeof(NamedProducerSlot) == 896);
static_assert(alignof(NamedProducerSlot) == 128);
static_assert(offsetof(NamedProducerSlot, visible_producer_pos) == 0);
static_assert(offsetof(NamedProducerSlot, local_sequence) == 8);
static_assert(offsetof(NamedProducerSlot, reservation_position) == 16);
static_assert(offsetof(NamedProducerSlot, reservation_sequence) == 24);
static_assert(offsetof(NamedProducerSlot, reservation_message_sequence) == 32);
static_assert(offsetof(NamedProducerSlot, reservations) == 64);
static_assert(kMaxProducers == channel::hybrid_detail::ReservationLog::kLanes);
static_assert(offsetof(NamedProducerSlot, owner) == 128);
static_assert(offsetof(NamedProducerSlot, claim_active) == 144);
static_assert(offsetof(NamedProducerSlot, recovery_required) == 148);
static_assert(offsetof(NamedProducerSlot, coordination_pad) == 152);
static_assert(offsetof(NamedProducerSlot, consumers) == 256);

static_assert(alignof(NamedControl) == 128);
static_assert(offsetof(NamedControl, magic) == 0);
static_assert(offsetof(NamedControl, version) == 4);
static_assert(offsetof(NamedControl, mode) == 8);
static_assert(offsetof(NamedControl, flags) == 12);
static_assert(offsetof(NamedControl, capacity) == 16);
static_assert(offsetof(NamedControl, fixed_payload_size) == 24);
static_assert(offsetof(NamedControl, ready) == 32);
static_assert(offsetof(NamedControl, wait_word) == 36);
static_assert(offsetof(NamedControl, notification_enabled) == 40);
static_assert(offsetof(NamedControl, publication_window) == 48);
static_assert(offsetof(NamedControl, num_local_consumers) == 56);
static_assert(offsetof(NamedControl, publication_window_messages) == 64);
static_assert(offsetof(NamedControl, registration_gate) == 72);
static_assert(offsetof(NamedControl, registration_gate_process_start) == 80);
static_assert(offsetof(NamedControl, schema_id) == 88);
static_assert(offsetof(NamedControl, schema_version) == 96);
static_assert(offsetof(NamedControl, schema_flags) == 100);
static_assert(offsetof(NamedControl, claim_fence_protocol) == 104);
static_assert(offsetof(NamedControl, profile) == 105);
static_assert(offsetof(NamedControl, bridge_slot) == 106);
static_assert(offsetof(NamedControl, registration_gate_generation) == 112);
static_assert(offsetof(NamedControl, identity) == shm_detail::kIdentityOffset);
static_assert(offsetof(NamedControl, global_sequence) == 256);
static_assert(offsetof(NamedControl, producer_slots) == 384);
static_assert(offsetof(NamedControl, num_producers) == 512);
static_assert(offsetof(NamedControl, num_consumers) == 640);
static_assert(offsetof(NamedControl, consumers) == 768);
static_assert(offsetof(NamedControl, consumer_sequences) == 1408);
static_assert(offsetof(NamedControl, producers) == 2048);

static_assert(kNamedMagic == 0x53414C43u);
static_assert(kNamedVersion == 18);
static_assert(kControlSize == 16'384);
static_assert(kMaxProducers == 16);
static_assert(kMaxLocalConsumers == 8);
static_assert(kConsumerSlots == 9);

constexpr shm_detail::Layout reliable_layout() noexcept {
    return {
        .family = shm_detail::Family::Reliable,
        .magic = kNamedMagic,
        .version = kNamedVersion,
        .magic_size = sizeof(std::uint32_t),
        .version_offset = offsetof(NamedControl, version),
        .flags_offset = offsetof(NamedControl, flags),
        .ready_offset = offsetof(NamedControl, ready),
        .wait_word_offset = offsetof(NamedControl, wait_word),
        .min_length = kControlSize,
        .length = kControlSize,
    };
}

template <Mode M>
inline constexpr bool kSingleProducer = M == Mode::FifoSpsc || M == Mode::FifoSpmc;

template <Mode M>
inline constexpr channel::Order kOrdering =
    M == Mode::OrderedMpsc || M == Mode::OrderedMpmc ? channel::Order::Ordered : channel::Order::Fifo;

template <Mode M>
inline constexpr bool kFanout =
    M == Mode::FifoSpmc || M == Mode::FifoMpmc || M == Mode::OrderedMpmc;

// 协议由创建者选定，连接者校验有效窗口后复用它。低延迟环始终保留一个空帧头。
bool valid_profile(Profile profile) noexcept {
    return profile == Profile::Throughput || profile == Profile::LowLatency;
}

bool is_valid_publication_window(std::uint64_t window, std::uint64_t capacity,
                                 Profile profile) noexcept {
    if (!valid_profile(profile) || capacity < frame::kHeaderSize) return false;
    const auto available = profile == Profile::LowLatency ? capacity - frame::kHeaderSize : capacity;
    return window >= frame::kHeaderSize && window <= available;
}

bool valid_frame_budget(std::size_t capacity, std::uint64_t window, Profile profile,
                        std::uint32_t payload_size) noexcept {
    return is_valid_publication_window(window, capacity, profile) &&
           frame::frame_len(payload_size) <= window;
}

/// @brief 校验 ring 容量合法性：非 0、2 的幂、不超过 size_t 一半、且对齐到系统页大小。
/// @param capacity 待校验容量（字节）。
/// @return 合法返回 true。
/// @note 容量上限取 size_t/2，确保序列号环绕运算不会溢出；页对齐保证 mmap 映射无残余。
bool is_valid_ring_capacity(std::uint64_t capacity) noexcept {
    if (capacity == 0 || capacity > std::numeric_limits<std::size_t>::max()) {
        return false;
    }
    const auto size = static_cast<std::size_t>(capacity);
    if (!std::has_single_bit(size) || size > std::numeric_limits<std::size_t>::max() / 2) {
        return false;
    }
    const long page_size = ::sysconf(_SC_PAGESIZE);
    return page_size > 0 && size % static_cast<std::size_t>(page_size) == 0;
}

/// @brief 将公共 API 层的 HugePage 枚举转换为平台层 platform::HugePage 枚举。
/// @param huge 公共层 huge page 规格。
/// @return 平台层对应值。
platform::HugePage to_platform_huge_page(HugePage huge) noexcept {
    switch (huge) {
        case HugePage::None:
            return platform::HugePage::None;
        case HugePage::Size2MB:
            return platform::HugePage::Size2MB;
        case HugePage::Size1GB:
            return platform::HugePage::Size1GB;
    }
    return platform::HugePage::None;
}

/// @brief 校验容量是否对齐到指定 huge page 大小；非 huge page（None）时恒为合法。
/// @param capacity 容量（字节）。
/// @param huge huge page 规格。
/// @return 容量整除页大小返回 true。
bool is_valid_huge_capacity(std::size_t capacity, HugePage huge) noexcept {
    const std::size_t page_size = shm_detail::huge_page_size(huge);
    return huge == HugePage::None || (page_size != 0 && capacity % page_size == 0);
}

/// @brief 依据 HugePage 规格正向构造 NamedRingSpec，用于 create 端。
NamedRingSpec named_ring_spec_for(HugePage huge) noexcept {
    return huge == HugePage::None
               ? NamedRingSpec{}
    : NamedRingSpec{.backend = NamedRingBackend::Hugetlbfs, .huge = huge};
}

/// @brief 反向解码控制段 flags 为 NamedRingSpec，用于 connect 端重建后端信息。
/// @param flags 控制段 flags 字段。
/// @retval std::nullopt flags 含未知位或 huge 编码非法。
/// @retval NamedRingSpec 解析成功。
/// @note 拒绝任何未知位，保证未来扩展时旧端点不会误用新标志。
std::optional<NamedRingSpec> named_ring_spec_from_flags(std::uint32_t flags) noexcept {
    const auto huge = shm_detail::decode_huge_flags(
        flags & ~(shm_detail::kPersistentFlag | shm_detail::kRecoverableFlag));
    if (!huge) return std::nullopt;
    return named_ring_spec_for(*huge);
}

/// @brief 将 通道层错误映射为公共 API 层 Error。
Error map_publish_error(channel::PublishError error) noexcept {
    switch (error) {
        case channel::PublishError::Ok:
            return Error::Ok;
        case channel::PublishError::BackPressured:
            return Error::BackPressured;
        case channel::PublishError::MessageTooLarge:
            return Error::MessageTooLarge;
        case channel::PublishError::BadConfig:
            return Error::BadConfig;
    }
    return Error::BadConfig;
}

Result<std::uint64_t> expiry_deadline(std::chrono::nanoseconds ttl) noexcept {
    if (ttl.count() < 0) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    const auto now = platform::monotonic_now_ns();
    if (!now) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
    const auto duration = static_cast<std::uint64_t>(ttl.count());
    if (duration > std::numeric_limits<std::uint64_t>::max() - *now) {
        return std::numeric_limits<std::uint64_t>::max();
    }
    return *now + duration;
}

/// @brief 将平台层错误映射为公共 API 层 Error：尺寸非法→BadConfig，其余→PlatformFail。
Error map_platform_error(platform::PlatformError error) noexcept {
    return error == platform::PlatformError::InvalidSize ? Error::BadConfig : Error::PlatformFail;
}

/// @brief 以共享内存映射 fd 并构造 MagicRing；映射后立即关闭 fd（映射保持有效）。
/// @param fd 已打开的文件描述符。
/// @param capacity ring 容量。
/// @param huge huge page 规格。
/// @retval MagicRing 构造成功。
/// @retval Error 映射或 ring 创建失败。
/// @note fd 在本函数内必定被关闭，调用者无需再管。
Result<ring::MagicRing> map_ring_from_fd(int fd, std::size_t capacity, HugePage huge) noexcept {
    auto mapped = platform::Mapping::map_shared_fd(
        fd, platform::MapOptions{.size = capacity, .huge = to_platform_huge_page(huge)});
    shm_detail::close_if_open(fd);
    if (!mapped) {
        return salias::detail::unexpected(map_platform_error(mapped.error()));
    }
    auto ring = ring::MagicRing::create(std::move(mapped).value());
    if (!ring) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
    return std::move(ring).value();
}

/// @brief 按 Mode 选定底层 SharedHybridMpscChannel 的 ordering 类型的别名。
template <Mode M>
using SharedChannel =
    channel::SharedHybridMpscChannel<kOrdering<M>, wait::AdaptiveFutex, kSingleProducer<M>,
                                     M == Mode::FifoSpsc>;

/// @brief 从控制段提取 channel 级共享状态（全局序列号、consumer sequences 等）。
/// @param control 控制段引用。
/// @param segment 生命周期管理器指针（用于在阻塞空等时低频复查创建者存活）。
/// @return 填充好的 SharedControl，字段指针指向控制段内对应槽位。
template <Mode M>
typename SharedChannel<M>::SharedControl make_shared_control(
    NamedControl& control, const shm_detail::NamedSegment* segment) {
    typename SharedChannel<M>::SharedControl shared{};
    shared.global_seq = &control.global_sequence;
    shared.wait_word = &control.wait_word;
    shared.notification_enabled = &control.notification_enabled;
    shared.registration_gate = &control.registration_gate;
    shared.claim_fence_protocol =
        control.claim_fence_protocol ==
                static_cast<std::uint8_t>(platform::fence::ClaimFenceProtocol::kMembarrier)
            ? platform::fence::ClaimFenceProtocol::kMembarrier
            : platform::fence::ClaimFenceProtocol::kSeqCst;
    shared.num_producers = &control.num_producers;
    shared.num_consumers = &control.num_consumers;
    shared.pid_namespace = control.identity.pid_namespace;
    shared.is_process_alive_in_ns = is_registered_process_alive;
    shared.ready_word = &control.ready;
    if (segment->identity().persistent()) {
        shared.gate_process_start = &control.registration_gate_process_start;
    } else {
        shared.creator_context = segment;
        shared.is_creator_alive = [](const void* ctx) noexcept {
            return static_cast<const shm_detail::NamedSegment*>(ctx)->creator_alive();
        };
    }
    shared.publication_window = control.publication_window;
    shared.fixed_size = static_cast<std::uint32_t>(control.fixed_payload_size);
    shared.publish_in_header = control.profile == Profile::LowLatency;
    shared.publication_window_messages = control.publication_window_messages;
    if constexpr (kOrdering<M> == channel::Order::Ordered) {
        shared.consumer_sequences.reserve(control.num_consumers);
        for (std::uint32_t consumer_id = 0; consumer_id < control.num_consumers; ++consumer_id) {
            shared.consumer_sequences.push_back(&control.consumer_sequences[consumer_id].value);
        }
    }
    return shared;
}

/// @brief 从控制段提取每个 producer 的共享状态（可见 position、本地序列号、其 consumer 游标）。
/// @param control 控制段引用。
/// @return 每个 producer 一个 ProducerSharedState，内部指针指向控制段对应槽位。
template <Mode M>
std::vector<typename SharedChannel<M>::ProducerSharedState> make_producer_states(
    NamedControl& control) {
    std::vector<typename SharedChannel<M>::ProducerSharedState> states;
    states.reserve(control.num_producers);
    for (std::uint32_t producer_id = 0; producer_id < control.num_producers; ++producer_id) {
        typename SharedChannel<M>::ProducerSharedState state{};
        state.visible_producer_pos = &control.producers[producer_id].visible_producer_pos;
        state.local_sequence = &control.producers[producer_id].local_sequence;
        state.reservation_position = &control.producers[producer_id].reservation_position;
        state.reservation_sequence = &control.producers[producer_id].reservation_sequence;
        state.reservation_message_sequence =
            &control.producers[producer_id].reservation_message_sequence;
        state.claim_active = &control.producers[producer_id].claim_active;
        state.owner = &control.producers[producer_id].owner;
        state.recovery_required = &control.producers[producer_id].recovery_required;
        if (control.identity.persistent()) state.reservations = &control.producers[producer_id].reservations;
        if constexpr (M != Mode::FifoSpsc) state.consumers.resize(control.num_consumers);
        for (std::uint32_t consumer_id = 0; consumer_id < control.num_consumers; ++consumer_id) {
            auto& cursor = control.producers[producer_id].consumers[consumer_id];
            auto& slot = control.consumers[consumer_id];
            state.consumers[consumer_id] = {
                .position = &cursor.position,
                .sequence = &cursor.sequence,
                .message_sequence = &cursor.message_sequence,
                .process_id = &slot.pid,
                .process_start = &slot.process_start,
                .registration_state = &slot.state,
                .notification_ticket = &slot.notification_ticket,
                .cursor_generation = &cursor.generation,
            };
        }
        states.push_back(std::move(state));
    }
    return states;
}

/// @brief 具名 channel 的运行时状态：持有控制段映射、底层 channel 与共享段名称，负责清理。
/// @details NamedSegment 管理控制段及所有数据段的生命周期。
/// @tparam M channel 模式。
template <Mode M>
class NamedChannelState {
public:
    class ConsumerRegistration {
    public:
        ConsumerRegistration() noexcept = default;
        ConsumerRegistration(NamedChannelState* owner, std::uint32_t consumer_id,
                             std::uint64_t token) noexcept
            : owner_(owner), consumer_id_(consumer_id), token_(token) {}

        ConsumerRegistration(ConsumerRegistration&& other) noexcept
            : owner_(std::exchange(other.owner_, nullptr)),
              consumer_id_(other.consumer_id_),
              token_(std::exchange(other.token_, 0)) {}

        ConsumerRegistration& operator=(ConsumerRegistration&& other) noexcept {
            if (this != &other) {
                reset();
                owner_ = std::exchange(other.owner_, nullptr);
                consumer_id_ = other.consumer_id_;
                token_ = std::exchange(other.token_, 0);
            }
            return *this;
        }

        ConsumerRegistration(const ConsumerRegistration&) = delete;
        ConsumerRegistration& operator=(const ConsumerRegistration&) = delete;
        ~ConsumerRegistration() noexcept { reset(); }

        std::uint32_t consumer_id() const noexcept { return consumer_id_; }
        std::uint64_t token() const noexcept { return token_; }

    private:
        void reset() noexcept {
            if (owner_ != nullptr) {
                if (channel::consumer_registration::process_id(token_) ==
                    static_cast<std::uint32_t>(::getpid())) {
                    owner_->release_consumer(consumer_id_, token_);
                }
                owner_ = nullptr;
                token_ = 0;
            }
        }

        NamedChannelState* owner_ = nullptr;
        std::uint32_t consumer_id_ = 0;
        std::uint64_t token_ = 0;
    };

    struct ProducerLease {
        std::uint32_t id = kInvalidEndpoint;
        std::uint64_t token = 0;
    };

    NamedChannelState(std::unique_ptr<shm_detail::NamedSegment> segment,
                      SharedChannel<M> channel) noexcept
        : segment_(std::move(segment)), channel_(std::move(channel)) {}

    NamedChannelState(NamedChannelState&& other) noexcept = default;
    NamedChannelState& operator=(NamedChannelState&& other) noexcept = default;
    NamedChannelState(const NamedChannelState&) = delete;
    NamedChannelState& operator=(const NamedChannelState&) = delete;
    ~NamedChannelState() noexcept = default;

    /// @brief 获取指定 producer 的发送端句柄。
    auto tx(std::uint32_t producer_id) noexcept { return channel_.tx(producer_id); }
    /// @brief 获取指定 registration 对应的接收端句柄。
    auto rx(std::uint32_t consumer_id, std::uint64_t token) {
        return channel_.rx(consumer_id, token);
    }

    /// @brief 统计注册槽位中仍由原进程持有的订阅者数量。
    std::uint32_t connected_consumer_count() noexcept {
        NamedControl* control = control_ptr();
        if (control == nullptr) {
            return 0;
        }
        std::uint32_t connected = 0;
        for (std::uint32_t consumer_id = 0; consumer_id < control->num_local_consumers; ++consumer_id) {
            auto& slot = control->consumers[consumer_id];
            const auto state = std::atomic_ref<std::uint64_t>(slot.state).load(std::memory_order_acquire);
            if ((state & channel::consumer_registration::kPhaseMask) !=
                channel::consumer_registration::kActive) {
                continue;
            }
            const auto pid = std::atomic_ref<std::uint32_t>(slot.pid).load(std::memory_order_relaxed);
            const auto start_token =
                std::atomic_ref<std::uint64_t>(slot.process_start).load(std::memory_order_relaxed);
            if (is_registered_process_alive(pid, start_token, control->identity.pid_namespace)) {
                ++connected;
            }
        }
        return connected;
    }

    std::size_t capacity() const noexcept {
        const NamedControl* control = control_ptr();
        return control == nullptr ? 0 : static_cast<std::size_t>(control->capacity);
    }

    Profile profile() const noexcept { return control_ptr()->profile; }

    std::size_t publication_window() const noexcept {
        return static_cast<std::size_t>(control_ptr()->publication_window);
    }

    void publish_ready() noexcept { segment_->publish_ready(); }
    bool alive() const noexcept { return segment_ != nullptr && segment_->alive(); }
    bool ready() const noexcept { return segment_ != nullptr && segment_->ready(); }

    // Only an Ordered stream with multiple lanes can block a healthy writer
    // behind a dead peer. Probe on sustained stalls, outside the delivery loop.
    void bind_recovery(typename SharedChannel<M>::Rx& rx) noexcept {
        if constexpr (kOrdering<M> == channel::Order::Ordered) {
            if (segment_->identity().persistent() && channel_.order_word()) {
                rx.on_ordered_stall(this, [](void* context) noexcept {
                  static_cast<NamedChannelState*>(context)->try_unblock_ordered();
                });
            }
        }
    }

    /// FIFO 逐槽分配。Ordered 先确认所有环没有全序缺口，再分配发布槽。
    Result<ProducerLease> acquire_producer() noexcept {
        if (!ready()) return salias::detail::unexpected(Error::SessionLost);
        NamedControl* control = control_ptr();
        if (control == nullptr) {
            return salias::detail::unexpected(Error::BadConfig);
        }
        const std::uint64_t pid_ns = control->identity.pid_namespace;
        const std::uint64_t self_ns = shm_detail::current_pid_namespace();
        if (self_ns == 0 || pid_ns == 0 || pid_ns != self_ns) {
            return salias::detail::unexpected(Error::RecoveryRequired);
        }

        constexpr bool ordered = kOrdering<M> == channel::Order::Ordered;
        if (control->identity.persistent()) return acquire_after_barrier(*control);
        bool needs_cold_scan = false;
        bool saw_recovery = false;
        for (std::uint32_t id = 0; id < control->num_producers; ++id) {
            auto& producer = control->producers[id];
            if (std::atomic_ref(producer.recovery_required).load(std::memory_order_acquire) != 0) {
                if constexpr (ordered) return salias::detail::unexpected(Error::RecoveryRequired);
                saw_recovery = true;
                continue;
            }
            if constexpr (!ordered) {
                if (auto active = producer.owner.try_acquire_clean(pid_ns)) {
                    return ProducerLease{.id = id, .token = *active};
                }
            }
            if (producer.owner.needs_recovery_scan(pid_ns)) needs_cold_scan = true;
        }

        if (needs_cold_scan) return acquire_after_barrier(*control);
        if constexpr (ordered) return acquire_clean_slot(*control);
        return salias::detail::unexpected(saw_recovery ? Error::RecoveryRequired
                                                       : Error::NoPublisherSlots);
    }

    void release_producer(std::uint32_t id, std::uint64_t token) noexcept {
        NamedControl* control = control_ptr();
        if (control != nullptr && id < control->num_producers) {
            control->producers[id].owner.release(token, false);
        }
    }

    void mark_producer_recovery_required(std::uint32_t id) noexcept {
        NamedControl* control = control_ptr();
        if (control != nullptr && id < control->num_producers) {
            std::atomic_ref(control->producers[id].recovery_required)
                .store(1, std::memory_order_release);
        }
    }

    Result<ConsumerRegistration> acquire_consumer(bool egress) noexcept {
        if (!ready()) return salias::detail::unexpected(Error::SessionLost);
        NamedControl* control = control_ptr();
        if (control == nullptr) {
            return salias::detail::unexpected(Error::BadConfig);
        }
        const std::uint64_t pid_ns = control->identity.pid_namespace;
        const std::uint64_t self_ns = shm_detail::current_pid_namespace();
        if (self_ns == 0 || pid_ns == 0 || pid_ns != self_ns) {
            return salias::detail::unexpected(Error::RecoveryRequired);
        }
        auto gate = acquire_registration_gate(*control);
        if (!gate) {
            return salias::detail::unexpected(gate.error());
        }
        RegistrationGateGuard gate_guard(control, *gate);
        if (!enter_registration_barrier(*control)) {
            return salias::detail::unexpected(Error::PlatformFail);
        }
        wait_for_claims();

        // The selector is stable under the gate, even if an earlier writer was
        // interrupted in the middle of a claim or another takeover.
        const bool persistent = control->identity.persistent();
        auto* order = channel_.order_word();
        std::array<channel::hybrid_detail::ReservationLog::Cursor, kMaxProducers> cursors;
        std::uint64_t total = 0;
        if (persistent) {
            if (!channel_.recover_abandoned()) return salias::detail::unexpected(Error::RecoveryRequired);
            for (std::uint32_t i = 0; i < control->num_producers; ++i) {
                cursors[i] = control->producers[i].reservations.read(order, i);
                total += cursors[i].messages;
            }
        }

        const auto pid = static_cast<std::uint32_t>(::getpid());
        const auto start = process_start_token(pid);
        const bool use_bridge_slot = egress && control->num_consumers > control->num_local_consumers;
        const auto first = use_bridge_slot ? control->num_local_consumers : 0u;
        const auto limit = use_bridge_slot ? control->num_consumers : control->num_local_consumers;
        for (std::uint32_t consumer_id = first; consumer_id < limit; ++consumer_id) {
            auto& slot = control->consumers[consumer_id];
            auto state = std::atomic_ref<std::uint64_t>(slot.state);
            std::uint64_t observed = state.load(std::memory_order_acquire);
            const auto phase = observed & channel::consumer_registration::kPhaseMask;
            if (phase != channel::consumer_registration::kFree) {
                const auto owner_pid = channel::consumer_registration::process_id(observed);
                const auto owner_start =
                    std::atomic_ref<std::uint64_t>(slot.process_start).load(std::memory_order_relaxed);
                if (is_registered_process_alive(owner_pid, owner_start, pid_ns)) {
                    continue;
                }
                const auto generation = channel::consumer_registration::generation(observed);
                const auto reclaiming = channel::consumer_registration::make_token(
                    generation, owner_pid, channel::consumer_registration::kReclaiming);
                if (!state.compare_exchange_strong(observed, reclaiming, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                    continue;
                }
                std::atomic_ref<std::uint64_t>(slot.notification_ticket)
                    .store(0, std::memory_order_seq_cst);
                clear_consumer_cursors(*control, consumer_id, generation);
                state.store(channel::consumer_registration::make_token(
                                generation, 0, channel::consumer_registration::kFree),
                            std::memory_order_release);
                std::atomic_ref<std::uint32_t>(slot.pid).store(0, std::memory_order_relaxed);
                std::atomic_ref<std::uint64_t>(slot.process_start).store(0, std::memory_order_relaxed);
                observed = state.load(std::memory_order_acquire);
            }

            const auto generation = (channel::consumer_registration::generation(observed) + 1) &
                                    channel::consumer_registration::kGenerationMask;
            const auto initializing = channel::consumer_registration::make_token(
                generation, pid, channel::consumer_registration::kInitializing);
            // 在持有全局 registration_gate 锁的前提下，先写入进程启动标识再将槽位状态从 kFree 切换为 kInitializing，
            // 彻底消除初始化窗口遭遇 SIGKILL + PID 复用时 process_start == 0 的泄漏盲区。
            std::atomic_ref<std::uint32_t>(slot.pid).store(pid, std::memory_order_relaxed);
            std::atomic_ref<std::uint64_t>(slot.process_start).store(start, std::memory_order_release);
            if (!state.compare_exchange_strong(observed, initializing, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
                continue;
            }
            std::atomic_ref<std::uint64_t>(slot.notification_ticket)
                .store(0, std::memory_order_seq_cst);
            const auto ordered_sequence = [&] {
                if constexpr (kOrdering<M> == channel::Order::Ordered) {
                    if (persistent) return total;
                    return std::atomic_ref<std::uint64_t>(control->global_sequence)
                        .load(std::memory_order_acquire);
                }
                return std::uint64_t{0};
            }();
            for (std::uint32_t producer_id = 0; producer_id < control->num_producers; ++producer_id) {
                auto& producer = control->producers[producer_id];
                auto& cursor = producer.consumers[consumer_id];
                const auto cursor_generation = std::atomic_ref<std::uint64_t>(cursor.generation);
                cursor_generation.store(generation, std::memory_order_relaxed);
                const auto position = persistent ? cursors[producer_id].position
                    : std::atomic_ref(producer.reservation_position).load(std::memory_order_acquire);
                const auto messages = persistent ? cursors[producer_id].messages
                    : std::atomic_ref(producer.reservation_message_sequence).load(std::memory_order_relaxed);
                auto sequence = ordered_sequence;
                if constexpr (kOrdering<M> == channel::Order::Fifo) {
                    sequence = persistent ? messages
                        : std::atomic_ref(producer.reservation_sequence).load(std::memory_order_relaxed);
                }
                std::atomic_ref<std::uint64_t>(cursor.position)
                    .store(position, std::memory_order_relaxed);
                std::atomic_ref<std::uint64_t>(cursor.sequence)
                    .store(sequence, std::memory_order_relaxed);
                std::atomic_ref(cursor.message_sequence).store(messages, std::memory_order_relaxed);
            }
            if constexpr (kOrdering<M> == channel::Order::Ordered) {
                std::atomic_ref<std::uint64_t>(control->consumer_sequences[consumer_id].value)
                    .store(ordered_sequence, std::memory_order_relaxed);
            }
            const auto active = channel::consumer_registration::make_token(
                generation, pid, channel::consumer_registration::kActive);
            state.store(active, std::memory_order_release);
            return ConsumerRegistration(this, consumer_id, active);
        }
        return salias::detail::unexpected(Error::NoSubscriberSlots);
    }

private:
    class RegistrationGateGuard {
    public:
        RegistrationGateGuard(NamedControl* control, std::uint64_t token) noexcept
            : control_(control), token_(token) {}
        RegistrationGateGuard(const RegistrationGateGuard&) = delete;
        RegistrationGateGuard& operator=(const RegistrationGateGuard&) = delete;
        ~RegistrationGateGuard() noexcept {
            if (control_ != nullptr) {
                auto expected = token_;
                static_cast<void>(std::atomic_ref<std::uint64_t>(control_->registration_gate)
                                      .compare_exchange_strong(expected, 0, std::memory_order_release,
                                                               std::memory_order_relaxed));
            }
        }

    private:
        NamedControl* control_;
        std::uint64_t token_;
    };

    static Result<std::uint64_t> acquire_registration_gate(NamedControl& control,
                                                           bool try_once = false) noexcept {
        auto shared_gen = std::atomic_ref<std::uint64_t>(control.registration_gate_generation);
        std::uint64_t gen = (shared_gen.fetch_add(1, std::memory_order_relaxed) + 1u) &
                            channel::consumer_registration::kGenerationMask;
        if (gen == 0) {
            gen = (shared_gen.fetch_add(1, std::memory_order_relaxed) + 1u) &
                  channel::consumer_registration::kGenerationMask;
            if (gen == 0) gen = 1;
        }
        const auto pid = static_cast<std::uint32_t>(::getpid());
        const auto pid_ns = control.identity.pid_namespace;
        const auto preparing = channel::consumer_registration::make_token(
            gen, pid, channel::consumer_registration::kPreparing);
        const auto active = channel::consumer_registration::make_token(
            gen, pid, channel::consumer_registration::kActive);
        auto gate = std::atomic_ref<std::uint64_t>(control.registration_gate);
        auto start_ref = std::atomic_ref<std::uint64_t>(control.registration_gate_process_start);
        for (;;) {
            std::uint64_t expected = 0;
            if (gate.compare_exchange_weak(expected, preparing, std::memory_order_seq_cst,
                                           std::memory_order_acquire)) {
                start_ref.store(process_start_token(pid), std::memory_order_release);
                gate.store(active, std::memory_order_seq_cst);
                return active;
            }

            if (channel::consumer_registration::retry_abandoned_gate(gate, start_ref, expected, pid_ns))
              continue;
            if (try_once) return salias::detail::unexpected(Error::BackPressured);
            std::this_thread::yield();
        }
    }

    /**
     * @brief 在写下 registration_gate 之后、读取 claim_active 之前建立跨进程完整屏障。
     * @param control 控制段引用。
     * @return true 表示可以安全读取 claim_active；false 表示必须 fail closed。
     * @note 通道协议为 kSeqCst 时无需额外屏障：发布端的两次 seq_cst store 已各自是完整屏障，
     *       本端随后读取 claim_active 与写 gate 之间由 seq_cst 序保证。协议为 kMembarrier 时，
     *       发布端只留编译器屏障，必须由本端用 membarrier 补上另一半，否则 Dekker 握手失效。
     */
    static bool enter_registration_barrier(NamedControl& control) noexcept {
        if (control.claim_fence_protocol !=
            static_cast<std::uint8_t>(platform::fence::ClaimFenceProtocol::kMembarrier)) {
            return true;
        }
        return platform::fence::heavy_fence();
    }

    void wait_for_claims() const noexcept {
        while (!channel_.try_quiesce_claims()) std::this_thread::yield();
    }

    void try_unblock_ordered() noexcept {
        if (!ready()) return;
        auto& control = *control_ptr();
        for (std::uint32_t i = 0; i < control.num_producers; ++i) {
            if (!control.producers[i].owner.needs_recovery_scan(control.identity.pid_namespace)) continue;
            auto gate = acquire_registration_gate(control, true);
            if (!gate) return;
            RegistrationGateGuard guard(&control, *gate);
            if (enter_registration_barrier(control) && channel_.try_quiesce_claims()) {
                (void)channel_.recover_abandoned();
            }
            return;
        }
    }

    static Result<ProducerLease> acquire_clean_slot(NamedControl& control) noexcept {
        for (std::uint32_t id = 0; id < control.num_producers; ++id) {
            auto& owner = control.producers[id].owner;
            if (auto active = owner.try_acquire_clean(control.identity.pid_namespace)) {
                return ProducerLease{.id = id, .token = *active};
            }
        }
        return salias::detail::unexpected(Error::NoPublisherSlots);
    }

    static bool can_resume_producer(NamedProducerSlot& producer) noexcept {
        if (std::atomic_ref(producer.recovery_required).load(std::memory_order_acquire)) return false;
        if (std::atomic_ref(producer.claim_active).load(std::memory_order_acquire)) return false;
        const auto reserved =
            std::atomic_ref(producer.reservation_position).load(std::memory_order_acquire);
        const auto visible =
            std::atomic_ref(producer.visible_producer_pos).load(std::memory_order_acquire);
        if (reserved != visible) return false;
        if constexpr (kOrdering<M> == channel::Order::Fifo) {
            const auto local = std::atomic_ref(producer.local_sequence).load(std::memory_order_acquire);
            return local == std::atomic_ref(producer.reservation_sequence).load(std::memory_order_acquire);
        }
        return true;
    }

    Result<ProducerLease> acquire_after_barrier(NamedControl& control) noexcept {
        auto gate = acquire_registration_gate(control);
        if (!gate) return salias::detail::unexpected(gate.error());
        RegistrationGateGuard gate_guard(&control, *gate);
        if (!enter_registration_barrier(control)) {
            return salias::detail::unexpected(Error::PlatformFail);
        }
        wait_for_claims();

        if (control.identity.persistent()) {
            if (!channel_.recover_abandoned()) return salias::detail::unexpected(Error::RecoveryRequired);
            return acquire_clean_slot(control);
        }
        constexpr bool ordered = kOrdering<M> == channel::Order::Ordered;
        const auto pid_ns = control.identity.pid_namespace;
        bool saw_recovery = false;
        for (std::uint32_t id = 0; id < control.num_producers; ++id) {
            auto& producer = control.producers[id];
            auto recovery = std::atomic_ref(producer.recovery_required);
            if (recovery.load(std::memory_order_acquire)) {
                if constexpr (ordered) return salias::detail::unexpected(Error::RecoveryRequired);
                saw_recovery = true;
                continue;
            }
            if constexpr (ordered) {
                if (!producer.owner.needs_recovery_scan(pid_ns)) continue;
            }
            auto claimed = producer.owner.acquire(pid_ns);
            if (!claimed) {
                if (claimed.error() == Error::NoPublisherSlots) continue;
                if constexpr (ordered) return salias::detail::unexpected(claimed.error());
                saw_recovery = true;
                continue;
            }
            if (claimed->takeover && !can_resume_producer(producer)) {
                recovery.store(1, std::memory_order_release);
                producer.owner.release(claimed->token, true);
                if constexpr (ordered) return salias::detail::unexpected(Error::RecoveryRequired);
                saw_recovery = true;
                continue;
            }
            if constexpr (!ordered) {
                return ProducerLease{.id = id, .token = producer.owner.activate(claimed->token)};
            }
            // 已验证的空闲槽可以归还，后面的死亡写者仍可能留下未提交预留。
            producer.owner.release(claimed->token);
        }
        if constexpr (ordered) return acquire_clean_slot(control);
        return salias::detail::unexpected(saw_recovery ? Error::RecoveryRequired
                                                       : Error::NoPublisherSlots);
    }

    static void clear_consumer_cursors(NamedControl& control, std::uint32_t consumer_id,
                                       std::uint64_t generation) noexcept {
        for (std::uint32_t producer_id = 0; producer_id < control.num_producers; ++producer_id) {
            auto& cursor = control.producers[producer_id].consumers[consumer_id];
            std::atomic_ref<std::uint64_t>(cursor.position).store(0, std::memory_order_relaxed);
            std::atomic_ref<std::uint64_t>(cursor.sequence).store(0, std::memory_order_relaxed);
            std::atomic_ref<std::uint64_t>(cursor.message_sequence).store(0, std::memory_order_relaxed);
            std::atomic_ref<std::uint64_t>(cursor.generation)
                .store(generation, std::memory_order_relaxed);
        }
        std::atomic_ref<std::uint64_t>(control.consumer_sequences[consumer_id].value)
            .store(0, std::memory_order_relaxed);
    }

    void release_consumer(std::uint32_t consumer_id, std::uint64_t token) noexcept {
        NamedControl* control = control_ptr();
        if (control == nullptr || consumer_id >= control->num_consumers ||
            (token & channel::consumer_registration::kPhaseMask) !=
                channel::consumer_registration::kActive) {
            return;
        }
        auto gate = acquire_registration_gate(*control);
        if (!gate) {
            return;
        }
        RegistrationGateGuard gate_guard(control, *gate);
        if (!enter_registration_barrier(*control)) {
            // fail closed：没有屏障就不能读 claim_active，也不能继续清理该槽位，
            // 保持注册原样（消费者继续有效）比在缺失屏障时读写游标安全。
            return;
        }
        wait_for_claims();

        auto& slot = control->consumers[consumer_id];
        auto state = std::atomic_ref<std::uint64_t>(slot.state);
        const auto releasing = channel::consumer_registration::make_token(
            channel::consumer_registration::generation(token),
            channel::consumer_registration::process_id(token),
            channel::consumer_registration::kReleasing);
        auto expected = token;
        if (!state.compare_exchange_strong(expected, releasing, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
            return;
        }
        auto ticket = token;
        static_cast<void>(std::atomic_ref<std::uint64_t>(slot.notification_ticket)
                              .compare_exchange_strong(ticket, 0, std::memory_order_seq_cst,
                                                       std::memory_order_relaxed));
        const auto generation = channel::consumer_registration::generation(token);
        clear_consumer_cursors(*control, consumer_id, generation);
        // 先将状态切换回 kFree 再清理 process_start，确保 kReleasing 期间若遭遇 SIGKILL + PID 复用仍可精确识别旧启动令牌。
        state.store(channel::consumer_registration::make_token(generation, 0,
                                                               channel::consumer_registration::kFree),
                    std::memory_order_release);
        std::atomic_ref<std::uint32_t>(slot.pid).store(0, std::memory_order_relaxed);
        std::atomic_ref<std::uint64_t>(slot.process_start).store(0, std::memory_order_relaxed);
    }

    NamedControl* control_ptr() noexcept {
        return segment_ == nullptr ? nullptr : reinterpret_cast<NamedControl*>(segment_->base());
    }
    const NamedControl* control_ptr() const noexcept {
        return segment_ == nullptr ? nullptr : reinterpret_cast<const NamedControl*>(segment_->base());
    }

    // segment_ 必须先于 channel_ 声明，确保析构时先销毁引用控制段的 channel_ 再解除映射。
    std::unique_ptr<shm_detail::NamedSegment> segment_;
    SharedChannel<M> channel_;
};

template <Mode M>
Error check_protocol(const NamedControl& control, detail::SchemaDescriptor schema) noexcept {
    if (control.fixed_payload_size != schema.payload_size || control.schema_id != schema.schema_id ||
        control.schema_version != schema.version || control.schema_flags != (schema.typed ? 1u : 0u)) {
        return Error::SchemaMismatch;
    }
    if (control.mode != static_cast<std::uint32_t>(M) ||
        control.num_producers != control.identity.lanes) {
        return Error::BadConfig;
    }
    return Error::Ok;
}

/// 连接和原段重开共用协议校验。重开时还需匹配创建配置与桥接方向。
template <Mode M>
Result<NamedChannelState<M>> attach_named_state(std::unique_ptr<shm_detail::NamedSegment> segment,
                                                detail::SchemaDescriptor schema,
                                                const Config* config = nullptr,
                                                detail::ShmBridgeSlot bridge = detail::ShmBridgeSlot::None) {
    const bool egress = bridge == detail::ShmBridgeSlot::Egress;
    auto* control = reinterpret_cast<NamedControl*>(segment->base());
    const auto error = check_protocol<M>(*control, schema);
    if (error != Error::Ok) return salias::detail::unexpected(error);
    if (config && (control->capacity != config->capacity ||
                   control->num_producers != config->num_producers ||
                   control->num_local_consumers != config->num_consumers ||
                   control->num_consumers != config->num_consumers + (egress ? 1u : 0u) ||
                   control->bridge_slot != static_cast<std::uint8_t>(bridge) ||
                   control->profile != config->profile ||
                   control->publication_window != detail::ipc_publication_window(*config) ||
                   control->publication_window_messages != config->publication_window_messages)) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    const std::uint32_t sequence_domains =
        kOrdering<M> == channel::Order::Ordered ? control->num_producers : 1;

    // 未知协议值必须显式拒绝：否则本端可能不发 heavy fence，却与依赖它的发布端通信。
    if (control->claim_fence_protocol >
        static_cast<std::uint8_t>(platform::fence::ClaimFenceProtocol::kMembarrier)) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    if (!is_valid_ring_capacity(control->capacity) || control->num_producers == 0 ||
        control->num_producers > kMaxProducers || (kSingleProducer<M> && control->num_producers != 1) ||
        control->num_local_consumers == 0 || control->num_local_consumers > kMaxLocalConsumers ||
        (!kFanout<M> && control->num_local_consumers != 1) ||
        control->num_consumers < control->num_local_consumers ||
        control->num_consumers > control->num_local_consumers + 1u ||
        !valid_frame_budget(control->capacity, control->publication_window,
                            control->profile, schema.payload_size) ||
        !channel::hybrid_detail::sequence_low_window_fits(
            sequence_domains, control->publication_window)) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    const auto ring_spec = named_ring_spec_from_flags(control->flags);
    if (!ring_spec || control->flags != segment->identity().flags ||
        !is_valid_huge_capacity(control->capacity, ring_spec->huge)) {
        return salias::detail::unexpected(Error::BadConfig);
    }

    std::vector<ring::MagicRing> rings;
    rings.reserve(control->num_producers);
    for (std::uint32_t producer_id = 0; producer_id < control->num_producers; ++producer_id) {
        auto fd = segment->open_data_fd(producer_id, control->capacity);
        if (!fd) {
            return salias::detail::unexpected(fd.error());
        }
        auto ring = map_ring_from_fd(*fd, control->capacity, ring_spec->huge);
        if (!ring) {
            return salias::detail::unexpected(ring.error());
        }
        rings.push_back(std::move(ring).value());
    }

    // 同名重建必须先退役旧控制段。禁止旧控制段与新映射混用。
    if (!segment->ready()) {
        return salias::detail::unexpected(Error::NotFound);
    }
    if (!segment->creator_alive()) {
        return salias::detail::unexpected(Error::SessionLost);
    }
    SharedChannel<M> channel(std::move(rings), make_producer_states<M>(*control),
                             make_shared_control<M>(*control, segment.get()));
    return NamedChannelState<M>(std::move(segment), std::move(channel));
}

/// @brief 创建者建立具名 channel：校验配置→建控制段与各 producer ring→写元数据→发布 ready。
template <Mode M>
Result<NamedChannelState<M>> create_named_state(const Config& config,
                                                detail::SchemaDescriptor schema, bool open_existing,
                                                detail::ShmBridgeSlot bridge) {
    const bool egress = bridge == detail::ShmBridgeSlot::Egress;
    const auto capacity = config.capacity;
    const auto window = detail::ipc_publication_window(config);
    // Ordered 共用全局序号，其他环可同时领先。FIFO 仅需对比本环的序号。
    const std::uint32_t sequence_domains =
        kOrdering<M> == channel::Order::Ordered ? config.num_producers : 1;
    if (!shm_detail::valid_name(config.name) || !shm_detail::valid_shm_options(config.shm_options) ||
        !is_valid_ring_capacity(capacity) || config.num_producers == 0 ||
        config.num_producers > kMaxProducers || config.num_consumers == 0 ||
        config.num_consumers > kMaxLocalConsumers || (!kFanout<M> && config.num_consumers != 1) ||
        (kSingleProducer<M> && config.num_producers != 1) ||
        !valid_frame_budget(capacity, window, config.profile, schema.payload_size) ||
        !channel::hybrid_detail::sequence_low_window_fits(
            sequence_domains, window)) {
        return salias::detail::unexpected(Error::BadConfig);
    }

#if !defined(__linux__)
    if (config.huge != HugePage::None) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
#endif

    auto segment = shm_detail::NamedSegment::create(
        config.name, reliable_layout(), config.shm_options, config.huge, config.num_producers, false,
        open_existing);
    if (!segment) {
        return salias::detail::unexpected(segment.error());
    }

    if (!(*segment)->newly_created()) {
        return attach_named_state<M>(std::move(*segment), schema, &config, bridge);
    }

    try {
        std::vector<ring::MagicRing> rings;
        rings.reserve(config.num_producers);
        // 逐个创建 per-producer ring；任一失败由 segment 析构自动回滚本次独占创建的段。
        for (std::uint32_t producer_id = 0; producer_id < config.num_producers; ++producer_id) {
            auto fd = (*segment)->create_data_fd(producer_id, capacity);
            if (!fd) {
                return salias::detail::unexpected(fd.error());
            }
            auto ring = map_ring_from_fd(*fd, capacity, config.huge);
            if (!ring) {
                return salias::detail::unexpected(ring.error());
            }
            rings.push_back(std::move(ring).value());
        }

        // NamedSegment::create 已写入 magic、version、identity 并发布 kStageInitializing，
        // 其余字节已由系统零填充，此处直接写入通道元数据而不覆盖正在轮询的 ready 与 identity。
        auto* control = reinterpret_cast<NamedControl*>((*segment)->base());
        control->mode = static_cast<std::uint32_t>(M);
        control->flags = (*segment)->identity().flags;
        control->capacity = capacity;
        control->fixed_payload_size = schema.payload_size;
        control->schema_id = schema.schema_id;
        control->schema_version = schema.version;
        control->schema_flags = schema.typed ? 1u : 0u;
        control->num_producers = config.num_producers;
        control->num_local_consumers = config.num_consumers;
        control->num_consumers = config.num_consumers + (egress ? 1u : 0u);
        control->bridge_slot = static_cast<std::uint8_t>(bridge);
        control->profile = config.profile;
        control->publication_window = window;
        if (config.profile == Profile::LowLatency) {
            for (auto& ring : rings) channel::hybrid_detail::initialize_stop(ring, 0);
        }
        control->publication_window_messages = config.publication_window_messages;
        // claim 屏障协议在 ready=1 之前写入，此后不可变。
        control->claim_fence_protocol =
            static_cast<std::uint8_t>(platform::fence::select_channel_protocol());

        SharedChannel<M> channel(std::move(rings), make_producer_states<M>(*control),
                                 make_shared_control<M>(*control, segment->get()));
        return NamedChannelState<M>(std::move(*segment), std::move(channel));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    }
}

/// @brief channel 模式特征，统一 create/connect 的入口分发。
/// @details 将具名状态工厂以静态方法暴露，供 Channel<M> 转发。
template <Mode M>
struct ChannelTraits {
    using State = NamedChannelState<M>;  ///< 该模式对应的具名状态类型。
    /// @brief 创建具名 channel。
    static Result<State> create(const Config& config, detail::SchemaDescriptor schema, bool open_existing,
                                detail::ShmBridgeSlot bridge) {
        return create_named_state<M>(config, schema, open_existing, bridge);
    }
    /// @brief 连接已存在的具名 channel。
    static Result<State> connect(std::string_view name, detail::SchemaDescriptor schema) {
        auto segment = shm_detail::NamedSegment::connect(name, reliable_layout());
        if (!segment) return salias::detail::unexpected(segment.error());
        return attach_named_state<M>(std::move(*segment), schema);
    }
};

}  // namespace

/// @brief 持有具名状态的共享包装，通过 shared_ptr 在端点间共享 channel 生命周期。
/// @tparam M channel 模式。
template <Mode M>
struct ChannelState {
    using State = typename ChannelTraits<M>::State;  ///< 具名状态类型。
    explicit ChannelState(State state) noexcept : channel(std::move(state)) {}
    State channel;  ///< 实际的具名状态。
};

/// @brief publisher 端点：绑定 channel 状态与某 producer 的发送句柄。
/// @details 未取得发布槽的临时端点在工厂内销毁。
/// @tparam M channel 模式。
template <Mode M>
struct PublisherEndpoint {
    using Tx = decltype(std::declval<typename ChannelState<M>::State&>().tx(0));  ///< 发送句柄类型。

    // make_shared 已分配完端点内存再取槽，构造剩余步骤均不抛异常。
    explicit PublisherEndpoint(std::shared_ptr<ChannelState<M>> owner) noexcept
        : state(std::move(owner)),
          lease(state->channel.acquire_producer()),
          producer_id(lease ? lease->id : kInvalidEndpoint),
          owner_token(lease ? lease->token : 0),
          pid(::getpid()),
          tx(state->channel.tx(producer_id)) {}

    ~PublisherEndpoint() noexcept {
        // 只有完整提交的最后一个副本能移交槽位。fork 子进程不得归还父进程的槽。
        if (producer_id != kInvalidEndpoint && pid == ::getpid()) {
            if (tx.all_committed()) {
                state->channel.release_producer(producer_id, owner_token);
            } else {
                state->channel.mark_producer_recovery_required(producer_id);
            }
        }
    }

    std::shared_ptr<ChannelState<M>> state;
    Result<typename ChannelState<M>::State::ProducerLease> lease;
    std::uint32_t producer_id;
    std::uint64_t owner_token;
    pid_t pid;
    Tx tx;
};

template <Mode M>
struct SubscriberEndpoint {
    using Rx =
        decltype(std::declval<typename ChannelState<M>::State&>().rx(0, 0));  ///< 接收句柄类型。

    /// @brief 构造端点并立即获取接收句柄。
    /// @param state_value channel 状态（共享所有权）。
    /// @param consumer_id 已分配的 consumer id。
    SubscriberEndpoint(std::shared_ptr<ChannelState<M>> state_value,
                       typename ChannelState<M>::State::ConsumerRegistration registration)
        : state(std::move(state_value)),
          registration(std::move(registration)),
          rx(state->channel.rx(this->registration.consumer_id(), this->registration.token())) {
        state->channel.bind_recovery(rx);
        if (state->channel.profile() == Profile::LowLatency) {
            for (std::size_t i = 0; i < rx.poll_lanes(); ++i) rx.bind_poll_lane(i, lanes[i]);
        }
    }

    std::shared_ptr<ChannelState<M>> state;  ///< channel 状态，保活。
    typename ChannelState<M>::State::ConsumerRegistration registration;  ///< 注册槽 RAII 所有权。
    std::array<typename Subscriber<M>::PollLane, kSingleProducer<M> ? 1 : kMaxProducers> lanes;
    Rx rx;                                                               ///< 接收句柄。
};

std::size_t detail::ipc_publication_window(const Config& config) noexcept {
    constexpr std::size_t kLowLatencyWindow = 256 * 1024;
    if (config.publication_window != 0) return config.publication_window;
    if (config.profile == Profile::Throughput) return config.capacity;
    if (config.capacity <= frame::kHeaderSize) return 0;
    return std::min(config.capacity - frame::kHeaderSize, kLowLatencyWindow);
}

/// @brief 构造 channel，接管共享状态。
template <Mode M>
Channel<M, RawPayloadSchema>::Channel(std::shared_ptr<ChannelState<M>> state) noexcept
    : state_(std::move(state)) {}

/// @brief 静态工厂：创建具名 channel。
/// @param config 配置。
/// @retval Channel 创建成功。
/// @retval Error 配置非法或平台创建失败。
/// @note 公共入口校验后再委托 ChannelTraits 创建具名状态。
template <Mode M>
Result<Channel<M>> Channel<M, RawPayloadSchema>::create(const Config& config) noexcept {
    return create_with_schema(config, detail::kRawPayloadSchema);
}

template <Mode M>
Result<Channel<M>> Channel<M, RawPayloadSchema>::open_or_create(const Config& config) noexcept {
    return create_with_schema(config, detail::kRawPayloadSchema, true);
}

template <Mode M>
Result<void> Channel<M, RawPayloadSchema>::unlink(std::string_view name) noexcept {
    return unlink_with_schema(name, detail::kRawPayloadSchema);
}

template <Mode M>
Result<void> Channel<M, RawPayloadSchema>::unlink_with_schema(
    std::string_view name, detail::SchemaDescriptor schema) noexcept {
    try {
        return shm_detail::NamedSegment::unlink(name, reliable_layout(), [schema](const std::byte* base) {
          return check_protocol<M>(*reinterpret_cast<const NamedControl*>(base), schema);
        });
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

template <Mode M>
Result<Channel<M>> Channel<M, RawPayloadSchema>::create_with_schema(
    const Config& config, detail::SchemaDescriptor schema, bool open_existing,
    detail::ShmBridgeSlot bridge) noexcept {
    try {
        if (!is_valid_huge_capacity(config.capacity, config.huge)) return salias::detail::unexpected(Error::BadConfig);
        auto named = ChannelTraits<M>::create(config, schema, open_existing, bridge);
        if (!named) {
            return salias::detail::unexpected(named.error());
        }
        auto state = std::make_shared<ChannelState<M>>(std::move(*named));
        if (bridge == detail::ShmBridgeSlot::None) state->channel.publish_ready();
        return Channel(std::move(state));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

template <Mode M>
void Channel<M, RawPayloadSchema>::publish_ready() noexcept {
    state_->channel.publish_ready();
}

/// @brief 静态工厂：连接已存在的具名 channel。
/// @param name channel 名称。
/// @retval Channel 连接成功。
/// @retval Error 未找到、版本不匹配或配置非法。
template <Mode M>
Result<Channel<M>> Channel<M, RawPayloadSchema>::connect(std::string_view name) noexcept {
    return connect_with_schema(name, detail::kRawPayloadSchema);
}

template <Mode M>
Result<Channel<M>> Channel<M, RawPayloadSchema>::connect_with_schema(
    std::string_view name, detail::SchemaDescriptor schema) noexcept {
    try {
        auto named = ChannelTraits<M>::connect(name, schema);
        if (!named) {
            return salias::detail::unexpected(named.error());
        }
        return Channel(std::make_shared<ChannelState<M>>(std::move(*named)));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

/// @brief 分配一个 producer 并返回其 Publisher。
/// @return 发布槽独占失败和内存分配失败均在取得端点时报告。
template <Mode M>
Result<Publisher<M>> Channel<M, RawPayloadSchema>::publisher() noexcept {
    if (!state_) return salias::detail::unexpected(Error::BadConfig);
    try {
        auto endpoint = std::make_shared<PublisherEndpoint<M>>(state_);
        if (endpoint->producer_id == kInvalidEndpoint) {
            return salias::detail::unexpected(endpoint->lease ? Error::NoPublisherSlots
                                                              : endpoint->lease.error());
        }
        return Publisher<M>(std::move(endpoint));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    }
}

/// @brief 查询共享控制块中进程仍存活的订阅注册数量。
template <Mode M>
std::uint32_t Channel<M, RawPayloadSchema>::connected_consumer_count() const noexcept {
    return state_ == nullptr ? 0 : state_->channel.connected_consumer_count();
}

template <Mode M>
std::size_t Channel<M, RawPayloadSchema>::capacity() const noexcept {
    return state_ == nullptr ? 0 : state_->channel.capacity();
}

template <Mode M>
Profile Channel<M, RawPayloadSchema>::profile() const noexcept {
    return state_ ? state_->channel.profile() : Profile::Throughput;
}

template <Mode M>
std::size_t Channel<M, RawPayloadSchema>::publication_window() const noexcept {
    return state_ ? state_->channel.publication_window() : 0;
}

template <Mode M>
bool Channel<M, RawPayloadSchema>::alive() const noexcept {
    return state_ != nullptr && state_->channel.alive();
}

template <Mode M>
Result<Subscriber<M>> Channel<M, RawPayloadSchema>::subscriber() noexcept {
    return open_subscriber(false);
}

template <Mode M>
Result<Subscriber<M>> Channel<M, RawPayloadSchema>::open_subscriber(bool egress) noexcept {
    if (state_ == nullptr) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    try {
        auto registration = state_->channel.acquire_consumer(egress);
        if (!registration) {
            return salias::detail::unexpected(registration.error());
        }
        return Subscriber<M>(
            std::make_shared<SubscriberEndpoint<M>>(state_, std::move(registration).value()));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    }
}

/// @brief 构造 Publisher，接管端点。
template <Mode M>
Publisher<M, RawPayloadSchema>::Publisher(std::shared_ptr<PublisherEndpoint<M>> endpoint) noexcept
    : endpoint_(std::move(endpoint)) {}

/// @brief 构造一个未提交的 claim，只记录发布端身份与 claim 句柄。
/// @param owner 申请该 claim 的发布端；仅作身份令牌，不参与生命周期管理。
/// @param claim 底层 通道层返回的 claim（含 payload 区域与 producer id）。
template <Mode M>
PublishClaim<M, RawPayloadSchema>::PublishClaim(const PublisherEndpoint<M>* owner,
                                                channel::Claim claim) noexcept
    : owner_(owner), claim_(claim), committed_(false) {}

/// @brief 移动构造；源对象置为已提交空状态，确保其析构不再 commit。
template <Mode M>
PublishClaim<M, RawPayloadSchema>::PublishClaim(PublishClaim&& other) noexcept
    : owner_(other.owner_), claim_(other.claim_), committed_(other.committed_) {
    other.owner_ = nullptr;
    other.claim_ = {};
    other.committed_ = true;
}

/// @brief 移动赋值；自赋值保护，源对象置为已提交空状态。
template <Mode M>
PublishClaim<M>& PublishClaim<M, RawPayloadSchema>::operator=(PublishClaim&& other) noexcept {
    if (this != &other) {
        // 目标对象仍持有未提交预留时，覆盖它会丢失 ring 内的位置信息；调试构建直接拒绝。
        assert(committed_ && "PublishClaim move assignment overwrites an uncommitted claim");
        owner_ = other.owner_;
        claim_ = other.claim_;
        committed_ = other.committed_;
        other.owner_ = nullptr;
        other.claim_ = {};
        other.committed_ = true;
    }
    return *this;
}

/// @brief 析构时检查未提交 reservation；Release 构建不保留该检查。
template <Mode M>
PublishClaim<M, RawPayloadSchema>::~PublishClaim() noexcept {
    assert(committed_ && "PublishClaim destroyed without publisher.commit()");
}

/// @brief 返回可写的 payload 区域供调用方填充帧体。
/// @return payload 字节视图。
template <Mode M>
std::span<std::byte> PublishClaim<M, RawPayloadSchema>::payload() noexcept {
    return claim_.payload;
}

/// @brief 提交由当前 Publisher 申请的 claim，将帧对外可见。
/// @note 只比较发布端身份，不解引用 claim 中保存的指针；提交使用当前 Publisher 的端点。
template <Mode M>
Result<void> Publisher<M, RawPayloadSchema>::commit(
    PublishClaim<M, RawPayloadSchema>&& claim) noexcept {
    if (claim.committed_ || !endpoint_ || claim.owner_ != endpoint_.get()) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    endpoint_->tx.commit(claim.claim_);
    claim.mark_committed();
    return {};
}

/// @brief 尝试申请指定长度的 payload 区域，返回调用方填充的 claim。
/// @param payload_len payload 字节数。
/// @retval PublishClaim 申请成功（需调用方填充后 commit）。
/// @retval Error::MessageTooLarge 超出 uint32 上限。
/// @retval Error::BadConfig 端点无效。
/// @retval Error 转发自 通道层（背压等）。
template <Mode M>
Result<PublishClaim<M>> Publisher<M, RawPayloadSchema>::try_claim(
    std::size_t payload_len) noexcept {
    if (endpoint_ == nullptr || payload_len > std::numeric_limits<std::uint32_t>::max()) {
        return salias::detail::unexpected(payload_len > std::numeric_limits<std::uint32_t>::max()
                                   ? Error::MessageTooLarge
                                   : Error::BadConfig);
    }
    auto claim = endpoint_->tx.claim(static_cast<std::uint32_t>(payload_len));
    if (!claim) {
        return salias::detail::unexpected(map_publish_error(claim.error()));
    }
    return PublishClaim<M>(endpoint_.get(), claim.value());
}

template <Mode M>
Result<PublishClaim<M>> Publisher<M, RawPayloadSchema>::try_claim_for(
    std::size_t payload_len, std::chrono::nanoseconds ttl) noexcept {
    if (endpoint_ == nullptr || payload_len > std::numeric_limits<std::uint32_t>::max()) {
        return salias::detail::unexpected(payload_len > std::numeric_limits<std::uint32_t>::max()
                                   ? Error::MessageTooLarge
                                   : Error::BadConfig);
    }
    auto deadline = expiry_deadline(ttl);
    if (!deadline) {
        return salias::detail::unexpected(deadline.error());
    }
    auto claim = endpoint_->tx.claim(static_cast<std::uint32_t>(payload_len), *deadline, true);
    if (!claim) {
        return salias::detail::unexpected(map_publish_error(claim.error()));
    }
    return PublishClaim<M>(endpoint_.get(), claim.value());
}

/// @brief 单帧发布，复制 payload 后立即提交。
/// @param payload 待发布数据。
/// @return 成功返回空结果，背压返回 BackPressured。
/// @retval Error 端点无效或 通道层错误。
template <Mode M>
Result<void> Publisher<M, RawPayloadSchema>::send(std::span<const std::byte> payload) noexcept {
    if (endpoint_ == nullptr) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    auto result = endpoint_->tx.send(payload);
    if (!result) {
        return salias::detail::unexpected(map_publish_error(result.error()));
    }
    return {};
}

template <Mode M>
Result<void> Publisher<M, RawPayloadSchema>::send_for(std::span<const std::byte> payload,
                                                       std::chrono::nanoseconds ttl) noexcept {
    if (endpoint_ == nullptr) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    if (payload.size() > std::numeric_limits<std::uint32_t>::max()) {
        return salias::detail::unexpected(Error::MessageTooLarge);
    }
    auto deadline = expiry_deadline(ttl);
    if (!deadline) {
        return salias::detail::unexpected(deadline.error());
    }
    auto result = endpoint_->tx.send(payload, *deadline, true);
    if (!result) {
        return salias::detail::unexpected(map_publish_error(result.error()));
    }
    return {};
}

template <Mode M>
Result<std::size_t> Publisher<M, RawPayloadSchema>::send_batch(
    std::span<const std::span<const std::byte>> payloads) noexcept {
    return send_batch_impl(payloads, std::nullopt);
}

template <Mode M>
Result<std::size_t> Publisher<M, RawPayloadSchema>::send_batch_for(
    std::span<const std::span<const std::byte>> payloads, std::chrono::nanoseconds ttl) noexcept {
    auto deadline = expiry_deadline(ttl);
    if (!deadline) return salias::detail::unexpected(deadline.error());
    return send_batch_impl(payloads, *deadline);
}

template <Mode M>
bool Publisher<M, RawPayloadSchema>::alive() const noexcept {
    return endpoint_ != nullptr && endpoint_->state != nullptr && endpoint_->state->channel.alive();
}

template <Mode M>
bool Publisher<M, RawPayloadSchema>::ready() const noexcept {
    return endpoint_ != nullptr && endpoint_->state != nullptr && endpoint_->state->channel.ready();
}

// 两种批次都在申请前检查长度。整个批次只读取一次时钟，重试剩余消息由调用方决定。
template <Mode M>
Result<std::size_t> Publisher<M, RawPayloadSchema>::send_batch_impl(
    std::span<const std::span<const std::byte>> payloads,
    std::optional<std::uint64_t> deadline) noexcept {
    if (!endpoint_) return salias::detail::unexpected(Error::BadConfig);
    if (payloads.empty()) return 0;

    const auto size = payloads.front().size();
    bool uniform = true;
    for (const auto payload : payloads) {
        if (!std::in_range<std::uint32_t>(payload.size())) return salias::detail::unexpected(Error::MessageTooLarge);
        uniform = uniform && payload.size() == size;
    }

    auto& tx = endpoint_->tx;
    if (!uniform) {
        std::size_t published = 0;
        for (const auto payload : payloads) {
            auto result = tx.send(payload, deadline.value_or(0), deadline.has_value());
            if (!result) {
                if (published == 0) return salias::detail::unexpected(map_publish_error(result.error()));
                break;
            }
            ++published;
        }
        return published;
    }

    return send_uniform_batch(payloads, deadline);
}

// 调用方已验证非空、等长且长度可用 uint32_t 表示。
template <Mode M>
Result<std::size_t> Publisher<M, RawPayloadSchema>::send_uniform_batch(
    std::span<const std::span<const std::byte>> payloads,
    std::optional<std::uint64_t> deadline) noexcept {
    auto& tx = endpoint_->tx;
    const auto size = payloads.front().size();
    const auto limit = std::min<std::size_t>(payloads.size(), std::numeric_limits<std::uint32_t>::max());
    auto batch = tx.claim_batch(static_cast<std::uint32_t>(size), static_cast<std::uint32_t>(limit),
                                deadline.value_or(0), deadline.has_value());
    if (!batch) return salias::detail::unexpected(map_publish_error(batch.error()));
    const auto header = frame::kHeaderSize + (deadline ? sizeof(std::uint64_t) : 0);
    if (size != 0) {
        for (std::size_t i = 0; i < batch->frame_count; ++i) {
            auto* body = batch->region.data() + i * batch->frame_len + header;
            std::memcpy(body, payloads[i].data(), size);
        }
    }
    tx.commit_batch(*batch);
    return batch->frame_count;
}

/// @brief 构造 Subscriber，接管端点。
template <Mode M>
Subscriber<M, RawPayloadSchema>::Subscriber(
    std::shared_ptr<SubscriberEndpoint<M>> endpoint) noexcept
    : endpoint_(std::move(endpoint)) {
    if (endpoint_->state->channel.profile() == Profile::LowLatency) {
        lanes_ = {endpoint_->lanes.data(), endpoint_->rx.poll_lanes()};
        registration_ = endpoint_->rx.registration_word();
        token_ = endpoint_->registration.token();
    }
}

/// @brief 非阻塞尝试接收一条消息。
/// @retval Message 收到消息。
/// @retval std::nullopt 无消息或端点无效。
template <Mode M>
std::optional<Message> Subscriber<M, RawPayloadSchema>::try_recv() noexcept {
    return endpoint_ == nullptr ? std::nullopt : endpoint_->rx.try_recv();
}

template <Mode M>
Result<std::optional<Message>> Subscriber<M, RawPayloadSchema>::receive_checked() noexcept {
    if (endpoint_ == nullptr) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    auto received = endpoint_->rx.try_recv_checked();
    if (!received) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    return *received;
}

template <Mode M>
Result<std::optional<Message>> Subscriber<M, RawPayloadSchema>::try_recv_checked_fixed(
    std::uint32_t payload_size) noexcept {
    if (endpoint_ == nullptr) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    auto received = endpoint_->rx.template try_recv_checked_payload<true>(payload_size);
    if (!received) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    return *received;
}

template <Mode M>
std::uint64_t Subscriber<M, RawPayloadSchema>::expired_messages() const noexcept {
    return endpoint_ == nullptr ? 0 : endpoint_->rx.expired_messages();
}

/// @brief 批量接收消息到输出数组，但不刷新消费进度（需配合 flush_batch 提交进度）。
/// @param out 输出消息数组。
/// @param cap 数组容量。
/// @return 实际接收条数；端点无效或参数非法返回 0。
/// @note 与 flush_batch 配合可实现"读取-处理-确认"语义，处理失败时不推进进度。
template <Mode M>
std::size_t Subscriber<M, RawPayloadSchema>::fetch_batch(Message* out, std::uint32_t cap) noexcept {
    if (endpoint_ == nullptr || out == nullptr || cap == 0) {
        return 0;
    }
    return endpoint_->rx.try_recv_run(out, cap);
}

/// @brief 仅推进借用消息的本地游标，由桥接批末统一归还。
template <Mode M>
void Subscriber<M, RawPayloadSchema>::consume(const Message& message) noexcept {
    endpoint_->rx.consume(message);
}

template <Mode M>
void Subscriber<M, RawPayloadSchema>::flush_batch() noexcept {
    if (endpoint_ != nullptr) {
        endpoint_->rx.flush_progress();
    }
}

template <Mode M>
Message Subscriber<M, RawPayloadSchema>::recv() noexcept {
    if (endpoint_ == nullptr) {
        return {};
    }
    return endpoint_->rx.recv();
}

template <Mode M>
Result<Message> Subscriber<M, RawPayloadSchema>::recv_result() noexcept {
    if (endpoint_ == nullptr) {
        return detail::unexpected(Error::BadConfig);
    }
    Error exit_error = Error::Ok;
    auto message = endpoint_->rx.template recv_payload<false>(0, nullptr, &exit_error);
    if (message.next_position != message.position) {
        return message;
    }
    return detail::unexpected(exit_error == Error::Ok ? Error::BadConfig : exit_error);
}

template <Mode M>
Result<Message> Subscriber<M, RawPayloadSchema>::recv_until_error(
    const std::atomic<Error>& error) noexcept {
    if (!endpoint_) return detail::unexpected(Error::BadConfig);
    Error exit_error = Error::Ok;
    auto message = endpoint_->rx.template recv_payload<false>(0, &error, &exit_error);
    if (message.next_position != message.position) return message;
    if (exit_error != Error::Ok) return detail::unexpected(exit_error);
    const auto reason = error.load(std::memory_order_acquire);
    return detail::unexpected(reason == Error::Ok ? Error::BadConfig : reason);
}

template <Mode M>
Message Subscriber<M, RawPayloadSchema>::recv_fixed(std::uint32_t payload_size) noexcept {
    if (endpoint_ == nullptr) {
        return {};
    }
    return endpoint_->rx.template recv_payload<true>(payload_size);
}

template <Mode M>
Result<Message> Subscriber<M, RawPayloadSchema>::recv_fixed_result(
    std::uint32_t payload_size) noexcept {
    if (endpoint_ == nullptr) {
        return detail::unexpected(Error::BadConfig);
    }
    Error exit_error = Error::Ok;
    auto message = endpoint_->rx.template recv_payload<true>(payload_size, nullptr, &exit_error);
    if (message.next_position != message.position) {
        return message;
    }
    return detail::unexpected(exit_error == Error::Ok ? Error::BadConfig : exit_error);
}

template <Mode M>
bool Subscriber<M, RawPayloadSchema>::alive() const noexcept {
    return endpoint_ != nullptr && endpoint_->state != nullptr && endpoint_->state->channel.alive();
}

template <Mode M>
bool Subscriber<M, RawPayloadSchema>::ready() const noexcept {
    return endpoint_ != nullptr && endpoint_->state != nullptr && endpoint_->state->channel.ready();
}

template <Mode M>
bool Subscriber<M, RawPayloadSchema>::has_readable_message() const noexcept {
    return ready() && endpoint_->rx.has_readable_message();
}

template <Mode M>
bool Subscriber<M, RawPayloadSchema>::valid() const noexcept {
    return endpoint_ != nullptr;
}

/// @brief 归还 try_recv 或 recv 返回的借用视图。
/// @param message 待释放的消息。
template <Mode M>
void Subscriber<M, RawPayloadSchema>::release(const Message& message) noexcept {
    if (endpoint_ != nullptr) {
        endpoint_->rx.release(message);
    }
}

// 显式实例化六种 channel 模式的全部模板类，使头文件中的声明在本翻译单元落地为符号。
// 注意：宏体使用反斜杠续行，此处不得在续行行尾追加 // 注释。
#define SALIAS_INSTANTIATE_MODE(mode)      \
template class Channel<Mode::mode>;      \
template class Publisher<Mode::mode>;    \
template class PublishClaim<Mode::mode>; \
template class Subscriber<Mode::mode>

SALIAS_INSTANTIATE_MODE(FifoSpsc);
SALIAS_INSTANTIATE_MODE(FifoSpmc);
SALIAS_INSTANTIATE_MODE(FifoMpsc);     // 多生产者单消费者，FIFO 顺序。
SALIAS_INSTANTIATE_MODE(FifoMpmc);     // 多生产者多消费者广播，FIFO 顺序。
SALIAS_INSTANTIATE_MODE(OrderedMpsc);  // 多生产者单消费者，按序列号有序。
SALIAS_INSTANTIATE_MODE(OrderedMpmc);  // 多生产者多消费者广播，按序列号有序。

#undef SALIAS_INSTANTIATE_MODE

}  // namespace salias
