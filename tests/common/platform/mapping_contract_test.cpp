#include <cstddef>
#include <cstdio>

#include "common/platform/mapping.hpp"

// 单独链接，仅用编译期常量调用 create。与变长映射用例一起链接时，
// GCC 可能无法将容量常量传播到双映射自检，因而漏掉 Release + LTO 回归。
int main() {
    constexpr std::size_t capacity = 1u << 20;
    auto mapping = salias::platform::Mapping::create({.size = capacity});
    if (!mapping) {
        std::fprintf(stderr, "Mapping::create(1 MiB) failed with error %d\n",
                     static_cast<int>(mapping.error()));
        return 1;
    }
    const volatile auto* bytes = mapping->as_ptr();
    if (bytes[0] != std::byte{} || bytes[capacity] != std::byte{}) {
        std::fprintf(stderr, "Mapping::create left the test byte in the ring\n");
        return 2;
    }
}
