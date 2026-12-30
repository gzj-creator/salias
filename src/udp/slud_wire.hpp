/**
 * @file src/udp/slud_wire.hpp
 * @brief SLUD v2 24 字节紧凑小端线速网络协议头、控制帧负载与硬件加速 CRC32C。
 * @details 严格遵循设计文档 §4.1：
 *          - 24 字节 8B 对齐 Little-Endian 报文头（x86_64/ARM64 原生免 byteswap）；
 *          - 完整覆盖 HELLO / READY / DATA / SM / NAK / GAP / RESET；
 *          - 支持 MPSC/MPMC producer_id与可选硬件 CRC32C。
 */
#pragma once

#if defined(__aarch64__) && (defined(__ARM_FEATURE_CRC32) || defined(__linux__))
#if defined(__GNUC__) && !defined(__clang__) && !defined(__ARM_FEATURE_CRC32)
#pragma GCC push_options
#pragma GCC target("+crc")
#include <arm_acle.h>
#pragma GCC pop_options
#else
#include <arm_acle.h>
#endif
#if !defined(__ARM_FEATURE_CRC32)
#include <sys/auxv.h>
#include <asm/hwcap.h>
#endif
#elif defined(__x86_64__)
#include <immintrin.h>
#endif

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#include "salias/error.hpp"

namespace salias::udp {

static_assert(std::endian::native == std::endian::little,
              "SLUD v2 assumes little-endian host architecture");

inline constexpr std::uint16_t kSludMagic = 0x5553u;  // 'S', 'U'
inline constexpr std::uint8_t kSludVersion = 2u;
inline constexpr std::size_t kSludHeaderBytes = 24u;
inline constexpr std::size_t kSludCrcBytes = 4u;
inline constexpr std::size_t kMaxSludDatagramBytes = 9216u;  // 支持 9000B Jumbo Frame
inline constexpr std::size_t kMinSludDatagramBytes = 96u;

inline constexpr std::size_t data_bytes(std::size_t mtu, bool crc, std::size_t unit) noexcept {
    const auto overhead = kSludHeaderBytes + (crc ? kSludCrcBytes : 0u);
    if (mtu <= overhead || unit == 0) return 0;
    return (mtu - overhead) / unit * unit;
}

enum class PacketKind : std::uint8_t {
    Hello = 1,
    Ready = 2,
    Data = 3,
    Sm = 4,
    Nak = 5,
    Gap = 6,
    Reset = 7,
};

enum SludFlags : std::uint8_t {
    kFlagNone = 0,
    kFlagAutoMtu = 1u << 1,      ///< 自动探测的 HELLO 允许 READY 返回更小的包长上限
    kFlagFixedSlots = 1u << 0,   ///< 载荷为定长紧密 K * sizeof(T)
    kFlagEndOfBatch = 1u << 2,   ///< 当前批次尾包（或 PTO 尾位置探测包）
    kFlagRetransmit = 1u << 3,   ///< NAK 触发的选择性重传包（不参与 RTT 采样）
    kFlagCrc32c = 1u << 4,       ///< 报文末尾附加 4 字节小端 CRC32C
    kFlagFrameCapacity = 1u << 6,  ///< HELLO 追加最大整帧字节数，READY 回显校验结果
};

inline constexpr std::uint8_t make_ver_kind(PacketKind kind) noexcept {
    return static_cast<std::uint8_t>((kSludVersion << 4u) | (static_cast<std::uint8_t>(kind) & 0x0Fu));
}

inline constexpr std::uint8_t unpack_version(std::uint8_t ver_kind) noexcept {
    return static_cast<std::uint8_t>(ver_kind >> 4u);
}

inline constexpr PacketKind unpack_kind(std::uint8_t ver_kind) noexcept {
    return static_cast<PacketKind>(ver_kind & 0x0Fu);
}

struct alignas(8) SludHeader {
    std::uint16_t magic = kSludMagic;
    std::uint8_t ver_kind = 0;
    std::uint8_t flags = 0;
    std::uint16_t producer_id = 0;
    std::uint16_t payload_bytes = 0;
    std::uint32_t channel_id = 0;
    std::uint32_t session_epoch = 0;
    std::uint64_t stream_pos = 0;
};
static_assert(sizeof(SludHeader) == kSludHeaderBytes);
static_assert(alignof(SludHeader) == 8);

struct alignas(8) HelloBody {
    std::uint64_t schema_id = 0;
    std::uint32_t schema_version = 0;
    std::uint32_t schema_payload_size = 0;
    std::uint32_t has_schema = 0;
    std::uint32_t wire_family_mode = 0;  ///< bit16=1 表示 FixedChannel，低 8 位为 Mode/FixedTopology
    std::uint64_t ring_capacity = 0;     ///< Var: ring_bytes; Fixed: capacity_slots
    std::uint16_t mtu_bytes = 1472;
    std::uint16_t num_producers = 1;
    std::uint32_t send_ts_us = 0;        ///< 发送时刻微秒低 32 位（用于握手实测 RTT）
};
static_assert(sizeof(HelloBody) == 40);

struct CapacityHello {
    HelloBody base{};
    std::uint64_t required_frame_bytes = 0;
};
static_assert(sizeof(CapacityHello) == 48);

struct alignas(8) ReadyBody {
    std::uint64_t consumed_pos = 0;
    std::uint64_t window_capacity = 0;
    std::uint32_t subscriber_token = 0;
    std::uint32_t echo_ts_us = 0;
};
static_assert(sizeof(ReadyBody) == 24);

struct MtuReady {
    ReadyBody base{};
    std::uint16_t mtu_bytes = 0;
    std::uint16_t reserved[3]{};
};
static_assert(sizeof(MtuReady) == 32);

struct alignas(8) SmBody {
    std::uint64_t consumed_pos = 0;
    std::uint64_t reserved_position = 0;  // SLUD v2 保留原字段宽度与偏移。
    std::uint64_t window_capacity = 0;
    std::uint32_t subscriber_token = 0;
    std::uint32_t reserved_flags = 0;
};
static_assert(sizeof(SmBody) == 32);

inline constexpr std::uint32_t kNakFlagNeedHello = 1u << 31u;

struct alignas(8) NakBody {
    std::uint64_t missing_pos = 0;
    std::uint32_t missing_len = 0;
    std::uint32_t token_and_flags = 0;  ///< bit31=kNakFlagNeedHello，低 31 位=subscriber_token
    std::uint64_t reserved = 0;  // v2 按首个缺口请求重传。
};
static_assert(sizeof(NakBody) == 24);

struct alignas(8) GapBody {
    std::uint64_t new_stream_pos = 0;
    std::uint64_t reserved = 0;
};
static_assert(sizeof(GapBody) == 16);

struct alignas(8) ResetBody {
    std::uint32_t error_code = static_cast<std::uint32_t>(Error::SessionLost);
    std::uint32_t target_subscriber_token = 0;  ///< 0 表示广播级重置；非 0 表示仅针对指定慢订阅者驱逐
};
static_assert(sizeof(ResetBody) == 8);

// ───────────────────────────── 硬件加速 CRC32C ─────────────────────────────

namespace crc_detail {

constexpr std::array<std::uint32_t, 256> make_crc32c_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t crc = i;
        for (int b = 0; b < 8; ++b) {
            crc = (crc >> 1u) ^ ((crc & 1u) ? 0x82F6'3B78u : 0u);
        }
        table[i] = crc;
    }
    return table;
}

inline constexpr auto kCrc32cTable = make_crc32c_table();

inline std::uint32_t update_sw(std::uint32_t crc, const std::uint8_t* p, std::size_t len) noexcept {
    for (std::size_t i = 0; i < len; ++i) {
        crc = (crc >> 8u) ^ kCrc32cTable[(crc ^ p[i]) & 0xFFu];
    }
    return crc;
}

#if defined(__aarch64__) && (defined(__ARM_FEATURE_CRC32) || defined(__linux__))
#if !defined(__ARM_FEATURE_CRC32)
__attribute__((target("+crc")))
#endif
inline std::uint32_t update_hw(std::uint32_t crc_inv, const std::uint8_t* p,
                               std::size_t len) noexcept {
    while (len >= 8) {
        std::uint64_t w = 0;
        std::memcpy(&w, p, sizeof(w));
        crc_inv = __crc32cd(crc_inv, w);
        p += 8;
        len -= 8;
    }
    while (len > 0) {
        crc_inv = __crc32cb(crc_inv, *p++);
        --len;
    }
    return crc_inv;
}
#elif defined(__x86_64__)
__attribute__((target("sse4.2")))
inline std::uint32_t update_hw(std::uint32_t crc_inv, const std::uint8_t* p,
                               std::size_t len) noexcept {
    std::uint64_t crc64 = crc_inv;
    while (len >= 8) {
        std::uint64_t w = 0;
        std::memcpy(&w, p, sizeof(w));
        crc64 = _mm_crc32_u64(crc64, w);
        p += 8;
        len -= 8;
    }
    crc_inv = static_cast<std::uint32_t>(crc64);
    while (len > 0) {
        crc_inv = _mm_crc32_u8(crc_inv, *p++);
        --len;
    }
    return crc_inv;
}
#endif

}  // namespace crc_detail

inline std::uint32_t crc32c_update(std::uint32_t crc_inv,
                                   std::span<const std::byte> bytes) noexcept {
    const auto* p = reinterpret_cast<const std::uint8_t*>(bytes.data());
#if (defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)) || (defined(__x86_64__) && defined(__SSE4_2__))
    return crc_detail::update_hw(crc_inv, p, bytes.size());
#elif defined(__x86_64__)
    if (__builtin_cpu_supports("sse4.2")) return crc_detail::update_hw(crc_inv, p, bytes.size());
#elif defined(__aarch64__) && defined(__linux__)
    static const bool available = (::getauxval(AT_HWCAP) & HWCAP_CRC32) != 0;
    if (available) return crc_detail::update_hw(crc_inv, p, bytes.size());
#endif
    return crc_detail::update_sw(crc_inv, p, bytes.size());
}

inline std::uint32_t compute_packet_crc32c(const SludHeader& hdr,
                                           std::span<const std::byte> s1,
                                           std::span<const std::byte> s2 = {}) noexcept {
    std::uint32_t c = 0xFFFF'FFFFu;
    c = crc32c_update(
        c, std::span<const std::byte>(reinterpret_cast<const std::byte*>(&hdr), sizeof(hdr)));
    if (!s1.empty()) c = crc32c_update(c, s1);
    if (!s2.empty()) c = crc32c_update(c, s2);
    return ~c;
}

}  // namespace salias::udp
