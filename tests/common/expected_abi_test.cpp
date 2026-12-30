#include "salias/error.hpp"
#include "salias/salias.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <expected>
#include <memory>
#include <span>
#include <type_traits>

namespace {

template <class A, class B>
concept HasEquality = requires(const A& a, const B& b) { a == b; };
static_assert(!HasEquality<salias::Result<int>, salias::Result<void>>);
static_assert(HasEquality<salias::Result<int>, salias::Result<long>>);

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

TEST(ExpectedAbiTest, BooleanConversionPreservesErrorsAndConvertsThePayload) {
    salias::Result<int> failed = salias::unexpected(salias::Error::NotFound);
    const salias::Result<int> zero = 0;
    const salias::Result<bool> error(failed);
    ASSERT_FALSE(error.has_value());
    EXPECT_EQ(error.error(), salias::Error::NotFound);
    EXPECT_FALSE(salias::Result<bool>(zero).value());
    EXPECT_TRUE(salias::Result<bool>(salias::Result<int>{7}).value());
    EXPECT_FALSE(salias::Result<bool>(std::move(failed)).has_value());
}

TEST(ExpectedAbiTest, CrossStateAssignmentPreservesSharedOwnership) {
    using E = salias::detail::Expected<std::shared_ptr<int>, std::shared_ptr<int>>;
    auto err_ptr = std::make_shared<int>(7);
    auto val_ptr = std::make_shared<int>(42);
    {
        E state = salias::unexpected(err_ptr);
        ASSERT_FALSE(state);
        EXPECT_EQ(state.error(), err_ptr);
        EXPECT_EQ(err_ptr.use_count(), 2);

        const E value_state(val_ptr);
        state = value_state;
        ASSERT_TRUE(state);
        EXPECT_EQ(*state, val_ptr);
        EXPECT_EQ(err_ptr.use_count(), 1);
        EXPECT_EQ(val_ptr.use_count(), 3);

        state = salias::unexpected(err_ptr);
        ASSERT_FALSE(state);
        EXPECT_EQ(state.error(), err_ptr);
        EXPECT_EQ(err_ptr.use_count(), 2);
        EXPECT_EQ(val_ptr.use_count(), 2);

        state = E(val_ptr);
        ASSERT_TRUE(state);
        EXPECT_EQ(*state, val_ptr);
    }
    EXPECT_EQ(err_ptr.use_count(), 1);
    EXPECT_EQ(val_ptr.use_count(), 1);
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
#if defined(__cpp_exceptions)
    EXPECT_THROW((void)moved.value(), salias::BadExpectedAccess<salias::Error>);
#else
    EXPECT_DEATH((void)moved.value(), "");
#endif

    // Seamless interop with pure C++20 salias::unexpected
    moved = salias::unexpected(salias::Error::BadConfig);
    EXPECT_FALSE(moved);
    EXPECT_EQ(moved.error(), salias::Error::BadConfig);
}

struct MoveOnlyTrivial {
    int value = 0;
    MoveOnlyTrivial() = default;
    explicit MoveOnlyTrivial(int v) noexcept : value(v) {}
    MoveOnlyTrivial(const MoveOnlyTrivial&) = delete;
    MoveOnlyTrivial& operator=(const MoveOnlyTrivial&) = delete;
    MoveOnlyTrivial(MoveOnlyTrivial&&) noexcept = default;
    MoveOnlyTrivial& operator=(MoveOnlyTrivial&&) noexcept = default;
    ~MoveOnlyTrivial() = default;
};

struct CustomCopyTrivialMove {
    int value = 0;
    bool copied = false;
    CustomCopyTrivialMove() = default;
    explicit CustomCopyTrivialMove(int v) noexcept : value(v) {}
    CustomCopyTrivialMove(const CustomCopyTrivialMove& other) noexcept
        : value(other.value), copied(true) {}
    CustomCopyTrivialMove& operator=(const CustomCopyTrivialMove& other) noexcept {
        value = other.value;
        copied = true;
        return *this;
    }
    CustomCopyTrivialMove(CustomCopyTrivialMove&&) noexcept = default;
    CustomCopyTrivialMove& operator=(CustomCopyTrivialMove&&) noexcept = default;
    ~CustomCopyTrivialMove() = default;
};

TEST(ExpectedAbiTest, TriviallyMovableNonTriviallyCopyableTypesPreserveMoveSemantics) {
    using MoveOnlyVal = salias::detail::Expected<MoveOnlyTrivial, salias::Error>;
    using MoveOnlyVoidErr = salias::detail::Expected<void, MoveOnlyTrivial>;
    using CustomCopyVal = salias::detail::Expected<CustomCopyTrivialMove, salias::Error>;

    static_assert(std::is_trivially_move_constructible_v<MoveOnlyVal>);
    static_assert(std::is_trivially_move_assignable_v<MoveOnlyVal>);
    static_assert(!std::is_copy_constructible_v<MoveOnlyVal>);
    static_assert(std::is_trivially_move_constructible_v<MoveOnlyVoidErr>);
    static_assert(std::is_trivially_move_assignable_v<MoveOnlyVoidErr>);
    static_assert(std::is_trivially_move_constructible_v<CustomCopyVal>);
    static_assert(std::is_trivially_move_assignable_v<CustomCopyVal>);

    MoveOnlyVal a(MoveOnlyTrivial{77});
    MoveOnlyVal b(std::move(a));
    ASSERT_TRUE(b);
    EXPECT_EQ(b->value, 77);
    MoveOnlyVal c = salias::unexpected(salias::Error::NotFound);
    c = std::move(b);
    ASSERT_TRUE(c);
    EXPECT_EQ(c->value, 77);

    MoveOnlyVoidErr e1(salias::unexpected(MoveOnlyTrivial{88}));
    MoveOnlyVoidErr e2(std::move(e1));
    ASSERT_FALSE(e2);
    EXPECT_EQ(e2.error().value, 88);

    CustomCopyVal cc1(CustomCopyTrivialMove{12});
    CustomCopyVal cc2(std::move(cc1));
    ASSERT_TRUE(cc2);
    EXPECT_EQ(cc2->value, 12);
    EXPECT_FALSE(cc2->copied);
}

}  // namespace
