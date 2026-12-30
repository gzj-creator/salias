/** @file src/core/ring/magic_ring.cpp
 * @brief MagicRing 双映射环形缓冲的实现。
 * @details 本文件位于 L1 ring 环形缓冲层，实现 magic_ring.hpp 中声明的工厂方法与
 *  slice 访问器。核心思路：L0 平台层已将同一份 shared memory 经 mmap/memfd_create
 *  双映射到相邻虚拟地址区间，使得任意长度不超过容量的访问在跨越逻辑容量边界时
 *  仍地址连续。本文件负责校验容量（2 的幂、非零）并据此构造 ring，提供基于
 *  sequence 低位掩码 (pos & mask) 的连续 span 切片；位置所有权、发布顺序与内存序
 *  由上层 channel 协议保证，本层只做地址连续性保证。线程/进程模型：
 *  多 producer/consumer 共享同一映射，成员函数不同步，写入区间不重叠由上层保证。
 */
#include "common/ring/magic_ring.hpp"

#include <bit>
#include <utility>

namespace salias::ring {
/// L1 ring 环形缓冲命名空间；magic ring 双映射访问的实现。

/**
 * @brief 校验双映射并将其转换为持有映射的 ring。
 * @details 依次检查指针非空/长度非零（否则 ZeroLen）、容量为 2 的幂（否则
 *  NotPowerOfTwo）。校验通过后，记录起始指针与逻辑容量，并把 Mapping 所有权
 *  移交给构造出的 MagicRing。
 * @param mapping 已由 L0 成功创建的双映射。@return 校验通过的 ring 或错误码。
 */
// 校验双映射并将其转换为持有映射的 ring。
MagicRing::CreateResult MagicRing::create(platform::Mapping mapping) noexcept {
    if (mapping.as_ptr() == nullptr || mapping.len() == 0) {
        return salias::detail::unexpected(RingError::ZeroLen);
    }
    if (!std::has_single_bit(mapping.len())) {
        return salias::detail::unexpected(RingError::NotPowerOfTwo);
    }

    return MagicRing(std::move(mapping));
}

}  // namespace salias::ring
