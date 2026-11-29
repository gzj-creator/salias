// 布局契约（需求 1.9、5.3、12.1）：固化 salias::Message 与 PublishClaim<Mode::FifoMpsc>
// 的类型属性、sizeof、alignof 与字段偏移。数值取自 v6.2.0 基线编译结果，W4 改名后必须保持不变。
// 本文件只含编译期断言，不定义 main：test/CMakeLists.txt 中 salias_api_tests 链接 gtest_main，
// 若此处再定义 main 会替换 gtest 的入口并让同一二进制中的其他用例不再运行。
#include <cstddef>
#include <type_traits>

#include "salias/salias.hpp"

static_assert(std::is_aggregate_v<salias::Message>);
static_assert(std::is_standard_layout_v<salias::Message>);
static_assert(std::is_trivially_copyable_v<salias::Message>);
static_assert(std::is_trivially_copy_constructible_v<salias::Message>);
static_assert(std::is_trivially_destructible_v<salias::Message>);

static_assert(sizeof(salias::Message) == 64);
static_assert(alignof(salias::Message) == 8);
static_assert(offsetof(salias::Message, payload) == 0);
static_assert(offsetof(salias::Message, position) == 16);
static_assert(offsetof(salias::Message, next_position) == 24);
static_assert(offsetof(salias::Message, meta) == 32);
static_assert(offsetof(salias::Message, sequence) == 40);
static_assert(offsetof(salias::Message, producer_id) == 48);
static_assert(offsetof(salias::Message, expires_at_monotonic_ns) == 56);

static_assert(sizeof(salias::PublishClaim<salias::Mode::FifoMpsc>) == 72);
static_assert(alignof(salias::PublishClaim<salias::Mode::FifoMpsc>) == 8);
