#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstring>
#include <thread>
#include <vector>

#include "common/ring/magic_ring.hpp"
#include "salias/detail/ipc/var_latest_mpmc_ring.hpp"

namespace {
using namespace salias::ring;
using namespace std::chrono_literals;
using Value = std::array<std::byte, 13>;
using Fixed = LatestSpmcRing<sizeof(Value), 4>;

TEST(LatestRing, ValidatesLayoutAndReadOnlyAttach) {
    static_assert(Fixed::required_storage_size() == 256 + 4 * 64);
    alignas(128) std::array<std::byte, Fixed::required_storage_size() + 1> storage{};
    EXPECT_EQ(Fixed::create(std::span(storage).subspan(1)).error(), FastRingError::UnalignedStorage);
    EXPECT_EQ(Fixed::create(std::span(storage).first(100)).error(), FastRingError::StorageTooSmall);
    EXPECT_EQ(Fixed::attach(storage).error(), FastRingError::IncompatibleLayout);
    auto ring = Fixed::create(storage).value();
    EXPECT_EQ(Fixed::create(storage).error(), FastRingError::AlreadyInitialized);
    using Other = LatestSpmcRing<12, 4>;
    EXPECT_EQ(Other::attach(storage).error(), FastRingError::IncompatibleLayout);
    auto reader = Fixed::attach(std::as_const(storage)).value();
    auto sub = reader.consumer();
    Value value{};
    EXPECT_EQ(reader.producer().try_push(value).error(), FastRingError::InvalidArgument);
    EXPECT_EQ(sub.try_read_copy(value).error(), FastRingError::Empty);
    auto pub = ring.producer();
    auto claim = pub.try_claim().value();
    std::ranges::fill(claim, std::byte{0xf1});
    EXPECT_EQ(pub.try_push(value).error(), FastRingError::ClaimOutstanding);
    EXPECT_EQ(sub.try_read_copy(value).error(), FastRingError::Empty);
    ASSERT_TRUE(pub.commit());
    EXPECT_EQ(pub.commit().error(), FastRingError::NoOutstandingClaim);
    EXPECT_EQ(sub.try_read_copy(value).value(), value.size());
    EXPECT_TRUE(std::ranges::equal(value, claim));
    storage[0] ^= std::byte{1};
    EXPECT_EQ(Fixed::attach(storage).error(), FastRingError::BadMagic);
}

TEST(LatestRing, RepeatedWrapAndExplicitSkipKeepNewestUnread) {
    alignas(128) std::array<std::byte, Fixed::required_storage_size()> storage{};
    auto ring = Fixed::create(storage).value();
    auto pub = ring.producer();
    auto sub = ring.consumer();
    auto seek = ring.consumer();
    Value value{};
    for (int i = 1; i <= 99; ++i) {
        value.fill(static_cast<std::byte>(i));
        ASSERT_TRUE(pub.try_push(value));
    }
    EXPECT_EQ(sub.try_read_copy(value).error(), FastRingError::Lagged);
    EXPECT_EQ(sub.lagged_messages(), 98u);
    EXPECT_EQ(seek.skip_to_latest(), 98u);
    EXPECT_EQ(seek.lagged_messages(), 95u);
    EXPECT_EQ(seek.skipped_messages(), 3u);
    EXPECT_EQ(seek.skip_to_latest(), 0u);
    for (auto* cursor : {&seek, &sub}) {
        value.fill(std::byte{});
        ASSERT_TRUE(cursor->try_read_copy(value));
        EXPECT_EQ(value.back(), std::byte{99});
        EXPECT_EQ(cursor->try_read_copy(value).error(), FastRingError::Empty);
    }
}

TEST(LatestRing, IndependentLanesRoundRobinAndHandoff) {
    using Ring = LatestMpmcRing<13, 4, 3>;
    alignas(128) std::array<std::byte, Ring::required_storage_size()> storage{};
    auto ring = Ring::create(storage).value();
    auto sub = Ring::attach(storage)->consumer();
    Value value{};
    ASSERT_FALSE(ring.producer(3));
    ASSERT_FALSE(sub.skip_to_latest(3));
    for (unsigned i = 0; i < 3; ++i) {
        for (unsigned j = 0; j < 3; ++j) {
            value.fill(static_cast<std::byte>(i + 3 * j));
            ASSERT_TRUE(ring.producer(i)->try_push(value));
        }
    }
    EXPECT_EQ(sub.skip_to_latest(1).value(), 2u);
    for (auto expected : {0, 7, 2, 3, 5, 6, 8}) {
        ASSERT_TRUE(sub.try_read_copy(value));
        EXPECT_EQ(value.front(), static_cast<std::byte>(expected));
    }
    EXPECT_EQ(sub.try_read_copy(value).error(), FastRingError::Empty);
    EXPECT_EQ(sub.skipped_messages(), 2u);
}

TEST(LatestRing, FailedMultiLaneInitializationCanBeRetried) {
    using Ring = VarLatestMpmcRing<16384, 2>;
    alignas(128) std::array<std::byte, Ring::required_storage_size()> storage{};
    auto first = salias::platform::Mapping::create({.size = 16384}).value();
    auto second = salias::platform::Mapping::create({.size = 16384}).value();
    std::array<std::span<std::byte>, 2> data{{{first.as_ptr(), 32768}, {second.as_ptr(), 16384}}};
    EXPECT_EQ(Ring::create(storage, data).error(), FastRingError::InvalidArgument);
    data[1] = {second.as_ptr(), 32768};
    EXPECT_TRUE(Ring::create(storage, data));
}

// 共享映射内高频覆盖。逐字校验序号，并核对成功接收与跳过的消息之和。
template <class Ring>
void stress(Ring& ring, bool variable) {
    constexpr std::uint64_t count = 150000;
    constexpr unsigned readers = 4;
    std::barrier ready(readers + 1);
    std::atomic<unsigned> invalid = 0;
    std::atomic<bool> finished = false;
    std::vector<std::thread> workers;
    for (unsigned i = 0; i < readers; ++i) {
        workers.emplace_back([&, sub = ring.consumer()]() mutable {
          std::array<std::uint64_t, 32> body;
          std::uint64_t previous = 0;
          std::uint64_t received = 0;
          ready.arrive_and_wait();
          const auto deadline = std::chrono::steady_clock::now() + 30s;
          while (previous < count) {
            auto result = sub.try_read_copy(std::as_writable_bytes(std::span(body)));
            if (!result) {
              if (result.error() != FastRingError::Lagged && result.error() != FastRingError::Empty) {
                ++invalid;
                break;
                    }
              if (finished.load() && std::chrono::steady_clock::now() > deadline) break;
              continue;
                }
            const auto words = variable ? 1 + body[0] % body.size() : body.size();
            if (body[0] <= previous || body[0] > count || *result != words * sizeof(body[0])) {
              ++invalid;
              break;
                }
            for (std::size_t j = 1; j < words; ++j) {
              if (body[j] != body[0]) ++invalid;
                }
            previous = body[0];
            ++received;
            }
          if (previous != count || received + sub.lagged_messages() != count) ++invalid;
        });
    }
    auto pub = ring.producer();
    ready.arrive_and_wait();
    for (std::uint64_t i = 1; i <= count; ++i) {
        std::array<std::uint64_t, 32> body;
        body.fill(i);
        const auto words = variable ? 1 + i % body.size() : body.size();
        if (!pub.try_push(std::as_bytes(std::span(body).first(words)))) ++invalid;
    }
    finished.store(true);
    for (auto& worker : workers) worker.join();
    EXPECT_EQ(invalid.load(), 0u);
}

TEST(LatestRing, ConcurrentFixedWrapNeverTears) {
    using Ring = LatestSpmcRing<256, 4>;
    alignas(128) std::array<std::byte, Ring::required_storage_size()> storage{};
    auto ring = Ring::create(storage).value();
    stress(ring, false);
}

TEST(LatestRing, ConcurrentVariableWrapNeverTears) {
    using Ring = VarLatestSpmcRing<16384>;
    auto mapping = salias::platform::Mapping::create({.size = 16384}).value();
    auto data = MagicRing::create(std::move(mapping)).value();
    alignas(128) std::array<std::byte, Ring::required_storage_size()> storage{};
    auto ring = Ring::create(storage, {data.slice_mut(0, 16384).data(), 32768}).value();
    stress(ring, true);
}

TEST(LatestRing, UncommittedArenaOverwriteRecoversWithoutFalseEmpty) {
    using Ring = VarLatestSpmcRing<256>;
    alignas(128) std::array<std::byte, 512> raw_data{};
    alignas(128) std::array<std::byte, Ring::required_storage_size()> control{};
    auto ring = Ring::create(control, raw_data).value();
    auto pub = ring.producer();
    auto sub = ring.consumer();

    std::array<std::byte, 48> payload{};
    for (int i = 0; i < 4; ++i) {
        payload.fill(static_cast<std::byte>(i + 1));
        ASSERT_TRUE(pub.try_push(payload));
    }
    // 模拟写端已推进 reserve_end 覆盖第 0 帧，但尚未提交第 4 帧（如抢占或写端异常中断）。
    fast_ring_detail::atomic_at(control.data(), 128).store(304, std::memory_order_release);

    std::array<std::byte, 64> out{};
    auto first = sub.try_read_copy(out);
    ASSERT_FALSE(first);
    EXPECT_EQ(first.error(), FastRingError::Lagged);
    EXPECT_EQ(sub.lagged_messages(), 3u);

    auto recovered = sub.try_read_copy(out);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(*recovered, 48u);
    EXPECT_EQ(out.front(), std::byte{4});
    EXPECT_EQ(sub.try_read_copy(out).error(), FastRingError::Empty);
}

TEST(LatestRing, MultiLaneLagImmediatelyReadsRecoveredLaneBeforeRotating) {
    using Ring = LatestMpmcRing<8, 2, 2>;
    alignas(128) std::array<std::byte, Ring::required_storage_size()> storage{};
    auto ring = Ring::create(storage).value();
    auto p0 = ring.producer(0).value();
    auto p1 = ring.producer(1).value();
    auto sub = ring.consumer();

    for (std::uint64_t i = 1; i <= 5; ++i) {
        ASSERT_TRUE(p0.try_push(std::as_bytes(std::span{&i, 1})));
    }
    const std::uint64_t lane1_val = 99;
    ASSERT_TRUE(p1.try_push(std::as_bytes(std::span{&lane1_val, 1})));

    std::uint64_t out = 0;
    EXPECT_EQ(sub.try_read_copy(std::as_writable_bytes(std::span{&out, 1})).error(),
              FastRingError::Lagged);
    // 紧接着的重试必须先取走 lane 0 刚恢复出的最新帧 5，随后再轮转到 lane 1 取走 99。
    ASSERT_TRUE(sub.try_read_copy(std::as_writable_bytes(std::span{&out, 1})));
    EXPECT_EQ(out, 5u);
    ASSERT_TRUE(sub.try_read_copy(std::as_writable_bytes(std::span{&out, 1})));
    EXPECT_EQ(out, 99u);
}
}  // namespace
