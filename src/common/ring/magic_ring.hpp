/** @file src/core/ring/magic_ring.hpp
 * @brief 双映射 magic ring 环形缓冲句柄：基于 L0 连续双映射实现无环绕访问。
 * @details 本文件位于 L1 ring 环形缓冲层，是 salias 无锁 IPC 的地址连续性基础。
 *  L0 平台层（core/platform/mapping.hpp）通过 mmap/memfd_create 将同一份
 *  shared memory 以同一 memfd 映射到两段相邻虚拟地址 [base, base+2*cap)，使
 *  得任何长度不超过 cap 的访问在跨越逻辑容量边界时仍保持地址连续——即
 *  “magic ring”技巧。L1 在此之上只提供按 sequence 低位掩码索引的连续
 *  span（只读/可写），不建模位置所有权、发布顺序或内存序；这些由 channel 层
 *  （生产/消费 position 与流控）负责。容量必须为 2 的幂，以支持 O(1) 位掩码
 *  环绕。线程/进程模型：多个 producer/consumer 经由各自上层协议共享同一映射，
 *  本类的成员函数本身不引入同步，调用者必须自行保证写入区间不重叠。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include "salias/detail/common/expected.hpp"
#include <span>
#include <utility>

#include "common/platform/mapping.hpp"
#include "common/ring/error.hpp"

namespace salias::ring {
/// L1 ring 环形缓冲命名空间；提供基于双映射的 magic ring 及原子单元访问原语。

/**
 * @brief 双映射 magic ring 句柄，独占持有一份 L0 Mapping。
 * @details MagicRing 接管一份已校验（2 的幂、非零）的 Mapping，记其单段逻辑
 *  容量。由于底层是双映射，任意 pos 经 (pos & mask) 映射后，长度不超过
 *  cap_ 的访问在物理上地址连续，无需拆分处理环绕。所有权模型：独占映射，
 *  可移动不可拷贝（RAII）。线程安全：成员函数本身不同步；写入区间所有权由
 *  上层协议（channel）保证。不变式：容量为 0 或 2 的幂；
 *  cap_ == 0 时 base_ 可为 nullptr（空句柄）。
 */
class MagicRing {
public:
    /// 创建结果类型：成功返回 MagicRing，失败返回 RingError。
    using CreateResult = salias::detail::Expected<MagicRing, RingError>;

    /**
     * @brief 接管有效的 L0 双映射并校验其容量合法性。
     * @details 映射长度作为逻辑容量；第二段虚拟地址用于跨尾连续访问。校验指针
     *  非空、长度非零且为 2 的幂，任一不满足则返回对应 RingError。
     * @param mapping 已由 L0 成功创建的双映射；所有权转移到返回的 ring。
     * @retval MagicRing 校验通过的 ring 句柄。
     * @retval RingError 校验失败原因（ZeroLen / NotPowerOfTwo）。
     */
    // 接管有效的 L0 双映射；映射长度作为逻辑容量，第二段虚拟地址用于跨尾连续访问。
    static CreateResult create(platform::Mapping mapping) noexcept;

    MagicRing() noexcept = default;
    MagicRing(MagicRing&&) noexcept = default;
    MagicRing& operator=(MagicRing&&) noexcept = default;
    MagicRing(const MagicRing&) = delete;
    MagicRing& operator=(const MagicRing&) = delete;

    /// 移动后只有新所有者能访问映射。容量为逻辑字节数，不含镜像。
    std::size_t capacity() const noexcept { return mapping_.len(); }
    std::size_t mask() const noexcept { return capacity() == 0 ? 0 : capacity() - 1; }
    bool fits(std::size_t len) const noexcept { return len <= capacity(); }

    /// 最多取一整环。首地址始终在第一段，越过末尾的部分由第二段提供。
    /// 返回的视图借用映射，空间的所有权与跨线程同步由调用者保证。
    std::span<const std::byte> slice(std::uint64_t pos, std::size_t len) const noexcept {
        return slice_bytes(pos, len);
    }

    /// 可写视图与 slice 使用同一边界检查，不得与并发读写范围重叠。
    std::span<std::byte> slice_mut(std::uint64_t pos, std::size_t len) noexcept {
        return slice_bytes(pos, len);
    }

private:
    explicit MagicRing(platform::Mapping mapping) noexcept : mapping_(std::move(mapping)) {}

    std::span<std::byte> slice_bytes(std::uint64_t pos, std::size_t len) const noexcept {
        if (!mapping_.as_ptr() || !fits(len)) return {};
        return {mapping_.as_ptr() + (pos & (capacity() - 1)), len};
    }

    platform::Mapping mapping_;
};

}  // namespace salias::ring
