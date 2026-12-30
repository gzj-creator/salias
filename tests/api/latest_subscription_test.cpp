#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "salias/salias.hpp"

namespace {
using salias::Error;
using salias::LatestChannel;
using salias::LatestTopology;
using salias::RawPayloadSchema;
constexpr std::size_t kCapacity = 16384;
using Raw = LatestChannel<LatestTopology::Spmc, RawPayloadSchema, kCapacity>;
using Multi = LatestChannel<LatestTopology::Mpmc, RawPayloadSchema, kCapacity, 3>;
std::string channel_name() {
    static unsigned id = 0;
    return "latest-raw-" + std::to_string(::getpid()) + "-" + std::to_string(++id);
}

TEST(LatestSubscription, EmptyFrameShortBufferAndOwnedCopyAcrossWrap) {
    const auto name = channel_name();
    auto channel = Raw::create(name).value();
    auto sub = Raw::connect(name)->subscriber().value();
    auto pub = channel.publisher().value();
    std::array<std::byte, 27> buffer{};
    EXPECT_FALSE(sub.try_recv_copy(buffer).value());
    ASSERT_TRUE(pub.send({}));
    EXPECT_EQ(sub.try_recv_copy({}).value(), 0u);
    auto claim = pub.try_claim(buffer.size()).value();
    EXPECT_FALSE(sub.try_recv_copy(buffer).value());
    std::ranges::fill(claim.payload(), std::byte{0xa5});
    ASSERT_TRUE(pub.commit(std::move(claim)));
    EXPECT_EQ(sub.try_recv_copy(std::span(buffer).first(26)).error(), Error::PayloadSizeMismatch);
    EXPECT_EQ(sub.try_recv_copy(buffer).value(), buffer.size());
    for (unsigned i = 0; i < 5000; ++i) {
        const auto size = i % 67;
        ASSERT_TRUE(pub.try_publish(size, [&](std::span<std::byte> bytes) noexcept {
          std::ranges::fill(bytes, static_cast<std::byte>(i));
        }));
        std::array<std::byte, 66> out;
        ASSERT_EQ(sub.try_recv_copy(out).value(), size);
        ASSERT_TRUE(std::ranges::all_of(std::span(out).first(size),
                                        [&](std::byte b) { return b == static_cast<std::byte>(i); }));
    }
    EXPECT_EQ(sub.lagged_messages(), 0u);
    EXPECT_TRUE(std::ranges::all_of(buffer, [](std::byte b) { return b == std::byte{0xa5}; }));
}

TEST(LatestSubscription, ArenaWrapKeepsNewestUnreadAndSeparatesLossFromSeek) {
    auto channel = Raw::create(channel_name()).value();
    auto publisher = channel.publisher().value();
    auto checked = channel.subscriber().value();
    auto poller = channel.subscriber().value();
    auto seek = channel.subscriber().value();
    std::array<std::byte, 8> bytes{};
    // 2100 帧共 16800 字节；按 1024B 分块前哨推进至 17544，前 145 帧被淘汰，后 1955 帧仍在窗口内。
    for (std::uint64_t i = 0; i < 2100; ++i)
      ASSERT_TRUE(publisher.send(std::bit_cast<decltype(bytes)>(i)));
    EXPECT_EQ(checked.try_recv_copy(bytes).error(), Error::Lagged);
    EXPECT_EQ(checked.lagged_messages(), 2099u);
    EXPECT_EQ(checked.try_recv_copy(bytes).value(), bytes.size());
    EXPECT_EQ(std::bit_cast<std::uint64_t>(bytes), 2099u);
    EXPECT_EQ(seek.skip_to_latest().value(), 2099u);
    EXPECT_EQ(seek.lagged_messages(), 145u);
    EXPECT_EQ(seek.skipped_messages(), 1954u);
    EXPECT_EQ(seek.skip_to_latest().value(), 0u);
    EXPECT_EQ(seek.try_recv_copy(bytes).value(), bytes.size());
    EXPECT_EQ(std::bit_cast<std::uint64_t>(bytes), 2099u);
    std::uint64_t delivered = 0;
    const auto visit = [&](std::span<const std::byte> body) noexcept {
        EXPECT_EQ(body.data(), bytes.data());
        EXPECT_EQ(body.size(), 8u);
        EXPECT_EQ(std::bit_cast<std::uint64_t>(bytes), 2099u);
        ++delivered;
    };
    EXPECT_EQ(poller.poll<8>(bytes, visit), 1u);
    EXPECT_EQ(poller.poll<8>(bytes, visit), 0u);
    EXPECT_EQ(poller.lagged_messages(), 2099u);
    EXPECT_EQ(delivered, 1u);
}

TEST(LatestSubscription, TryPollSurfacesShortBufferAfterFittingPrefix) {
    auto channel = Multi::create(channel_name()).value();
    auto pub0 = channel.publisher(0).value();
    auto pub1 = channel.publisher(1).value();
    auto sub = channel.subscriber().value();
    std::array<std::byte, 16> small{};
    small.fill(std::byte{0x11});
    std::array<std::byte, 128> large{};
    large.fill(std::byte{0x22});
    ASSERT_TRUE(pub0.send(small));
    ASSERT_TRUE(pub1.send(large));

    std::array<std::byte, 32> scratch{};
    std::size_t seen = 0;
    // 首轮先交付 lane 0 的 16B 帧，遇到 lane 1 的 128B 短缓冲时保留该帧并返回已交付条数 1。
    auto first = sub.try_poll(scratch, [&](std::span<const std::byte> body) noexcept {
      EXPECT_EQ(body.size(), 16u);
      ++seen;
    });
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(*first, 1u);
    EXPECT_EQ(seen, 1u);

    // 下一轮在 lane 1 队首直接报告 PayloadSizeMismatch，扩容后即可正常消费。
    auto second = sub.try_poll(scratch, [&](std::span<const std::byte>) noexcept { ++seen; });
    ASSERT_FALSE(second.has_value());
    EXPECT_EQ(second.error(), Error::PayloadSizeMismatch);

    std::array<std::byte, 128> bigger{};
    auto third = sub.try_poll(bigger, [&](std::span<const std::byte> body) noexcept {
      EXPECT_EQ(body.size(), 128u);
      ++seen;
    });
    ASSERT_TRUE(third.has_value());
    EXPECT_EQ(*third, 1u);
    EXPECT_EQ(seen, 2u);
}

TEST(LatestSubscription, MaximumFrameAndAbandonedClaimDoNotChangePublishedTail) {
    using Stream = LatestChannel<LatestTopology::Spsc, RawPayloadSchema, kCapacity>;
    auto channel = Stream::create(channel_name()).value();
    auto pub = channel.publisher().value();
    auto reader = channel.subscriber().value();
    constexpr auto max = Stream::Ring::max_payload_size();
    std::vector<std::byte> bytes(max + 1, std::byte{42});
    EXPECT_EQ(pub.send(bytes).error(), Error::MessageTooLarge);
    EXPECT_EQ(pub.try_claim(SIZE_MAX).error(), Error::MessageTooLarge);
    bytes.pop_back();
    EXPECT_TRUE(pub.try_claim(16));
    ASSERT_TRUE(pub.send(bytes));
    auto claim = pub.try_claim(max).value();
    EXPECT_FALSE(pub.send({}));
    EXPECT_EQ(reader.skip_to_latest().value(), 0u);
    std::vector<std::byte> out(max);
    ASSERT_EQ(reader.try_recv_copy(out).value(), max);
    EXPECT_EQ(out, bytes);
    ASSERT_TRUE(pub.commit(std::move(claim)));
    ASSERT_TRUE(pub.send(bytes));
    EXPECT_EQ(reader.try_recv_copy(out).error(), Error::Lagged);
    EXPECT_EQ(reader.lagged_messages(), 1u);
    ASSERT_EQ(reader.try_recv_copy(out).value(), max);
    EXPECT_EQ(out, bytes);
}

TEST(LatestSubscription, PerLaneSeekAndReadWriteReconnect) {
    const auto key = channel_name();
    auto channel = Multi::create(key).value();
    auto peer = Multi::connect(key).value();
    auto sub = peer.subscriber().value();
    auto remote = Multi::connect(key, salias::OpenMode::ReadWrite).value();
    EXPECT_EQ(peer.publisher(0).error(), Error::BadConfig);
    for (unsigned i = 0; i < 3; ++i) {
        auto pub = remote.publisher(i).value();
        for (unsigned j = 0; j < 4; ++j) {
            ASSERT_TRUE(pub.send(std::array{static_cast<std::byte>(i * 4 + j)}));
        }
    }
    EXPECT_EQ(sub.skip_to_latest(1).value(), 3u);
    EXPECT_EQ(sub.skip_to_latest(3).error(), Error::BadConfig);
    std::array<std::byte, 1> dest;
    for (auto expected : {0, 7, 8}) {
        ASSERT_EQ(sub.try_recv_copy(dest).value(), 1u);
        EXPECT_EQ(dest.front(), static_cast<std::byte>(expected));
    }
    EXPECT_EQ(sub.skip_to_latest().value(), 4u);
    EXPECT_EQ(sub.skipped_messages(), 7u);
    for (auto expected : {3, 11}) {
        ASSERT_EQ(sub.try_recv_copy(dest).value(), 1u);
        EXPECT_EQ(dest.front(), static_cast<std::byte>(expected));
    }
    EXPECT_FALSE(sub.try_recv_copy(dest).value());
}

TEST(LatestSubscription, CrossProcessVariableWrapAndSeek) {
    using Stream = LatestChannel<LatestTopology::Mpsc, RawPayloadSchema, kCapacity>;
    const auto key = channel_name();
    auto channel = Stream::create(key).value();
    auto sub = Stream::connect(key)->subscriber().value();
    const auto child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        auto remote = Stream::connect(key, salias::OpenMode::ReadWrite).value();
        {
            auto pub = remote.publisher(1).value();
            std::array<std::byte, 111> value{};
            for (unsigned i = 0; i < 20000; ++i) {
                value.fill(static_cast<std::byte>(i));
                if (!pub.send(std::span(value).first(1 + i % value.size()))) _exit(1);
            }
        }
        _exit(0);
    }
    int status;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    EXPECT_EQ(sub.skip_to_latest(1).value(), 19999u);
    EXPECT_GT(sub.lagged_messages(1).value(), 0u);
    EXPECT_EQ(sub.lagged_messages() + sub.skipped_messages(), 19999u);
    std::array<std::byte, 111> dest;
    ASSERT_EQ(sub.try_recv_copy(dest).value(), 1 + 19999 % dest.size());
    EXPECT_EQ(dest.front(), static_cast<std::byte>(19999));
    ASSERT_TRUE(channel.publisher(1)->send({}));
    EXPECT_EQ(sub.try_recv_copy(dest).value(), 0u);
}
}  // namespace
