/**
 * @file src/salias/include/salias/detail/ring/fast_ring_layout.hpp
 * @brief Fast Ring 共享布局的公共原子访问、对齐与尺寸工具。
 * @details 控制器和游标按 128 B cache line 隔离，payload slot 固定步长，避免
 *          producer 与 consumer 反复修改同一 cache line。
 */
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>

namespace salias::ring::fast_ring_detail {

inline constexpr std::size_t kCacheLine = 128;
inline constexpr std::size_t kIdentityOffset = 0;
inline constexpr std::size_t kIdentityReadyOffset = 32;

constexpr std::size_t align_up(std::size_t value, std::size_t alignment) noexcept {
    return (value + alignment - 1) & ~(alignment - 1);
}

inline std::atomic_ref<std::uint64_t> atomic_at(std::byte* base, std::size_t offset) noexcept {
    return std::atomic_ref<std::uint64_t>(*reinterpret_cast<std::uint64_t*>(base + offset));
}

// Only the exclusive writer calls this when opening a fixed lane. Between the
// slowest acknowledged position and one capacity beyond it, committed slot
// sequences form a prefix. A claim interrupted before its release-store is
// invisible. Recover the prefix once without adding a shared tail to commit().
template <class Layout, std::size_t Capacity>
std::uint64_t committed_tail(std::byte* storage, std::uint64_t consumed) noexcept {
    auto committed = [&](std::size_t n) {
        const auto position = consumed + n;
        return atomic_at(storage, Layout::slot_offset(position)).load(std::memory_order_acquire) ==
               position + 1;
    };
    if (!committed(0)) return consumed;
    std::size_t first = 1;
    std::size_t last = Capacity;
    while (first < last) {
        const auto mid = first + (last - first) / 2;
        if (committed(mid)) first = mid + 1;
        else last = mid;
    }
    return consumed + first;
}

inline bool storage_aligned(std::span<std::byte> storage) noexcept {
    return storage.data() != nullptr &&
           reinterpret_cast<std::uintptr_t>(storage.data()) % kCacheLine == 0;
}

}  // namespace salias::ring::fast_ring_detail
