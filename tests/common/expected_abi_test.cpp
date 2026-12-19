#include "salias/error.hpp"
#include "salias/salias.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <expected>
#include <memory>
#include <span>
#include <type_traits>

namespace {

TEST(ExpectedAbiTest, TrivialTypesKeepTrivialCopyabilityAndCompactRegisterSize) {
  using VoidRes = salias::Result<void>;
  using IntRes = salias::Result<std::uint64_t>;
  using SpanRes = salias::Result<std::span<std::byte>>;
  using RingVoidRes = salias::detail::Expected<void, salias::ring::FastRingError>;
  using ByteVoidRes = salias::detail::Expected<void, std::uint8_t>;

  static_assert(std::is_trivially_copyable_v<VoidRes>);
  static_assert(std::is_trivially_copyable_v<IntRes>);
  static_assert(std::is_trivially_copyable_v<SpanRes>);
  static_assert(std::is_trivially_copyable_v<RingVoidRes>);
  static_assert(std::is_trivially_copyable_v<ByteVoidRes>);
  static_assert(sizeof(ByteVoidRes) == 2);
  static_assert(sizeof(RingVoidRes) == 8);
  static_assert(sizeof(VoidRes) == 8);
  static_assert(sizeof(IntRes) == 16);

  constexpr VoidRes ok_void{};
  static_assert(ok_void.has_value());
  constexpr VoidRes err_void = salias::unexpected(salias::Error::BackPressured);
  static_assert(!err_void.has_value() && err_void.error() == salias::Error::BackPressured);

  constexpr IntRes ok_int{42};
  static_assert(ok_int && *ok_int == 42);
  EXPECT_EQ(ok_int.value(), 42u);
  EXPECT_EQ(err_void.error(), salias::Error::BackPressured);
}

TEST(ExpectedAbiTest, MoveOnlyAndStdUnexpectedInterop) {
  using PtrRes = salias::Result<std::unique_ptr<int>>;
  static_assert(!std::is_copy_constructible_v<PtrRes>);
  static_assert(std::is_nothrow_move_constructible_v<PtrRes>);

  PtrRes p = std::make_unique<int>(99);
  ASSERT_TRUE(p.has_value());
  EXPECT_EQ(**p, 99);

  PtrRes moved = std::move(p);
  ASSERT_TRUE(moved);
  EXPECT_EQ(*moved.value(), 99);

  // Seamless interop with C++23 std::unexpected when <expected> is present
  moved = std::unexpected(salias::Error::NotFound);
  EXPECT_FALSE(moved);
  EXPECT_EQ(moved.error(), salias::Error::NotFound);
  EXPECT_THROW((void)moved.value(), salias::BadExpectedAccess<salias::Error>);

  // Seamless interop with pure C++20 salias::unexpected
  moved = salias::unexpected(salias::Error::BadConfig);
  EXPECT_FALSE(moved);
  EXPECT_EQ(moved.error(), salias::Error::BadConfig);
}

}  // namespace
