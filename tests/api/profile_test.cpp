#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "salias/salias.hpp"

namespace {
using Fifo = salias::Channel<salias::Mode::FifoMpsc>;
using Ordered = salias::Channel<salias::Mode::OrderedMpsc>;
using Profile = salias::Profile;

struct Payload {
    std::uint32_t producer = 0;
    std::uint32_t sequence = 0;
};

salias::Config config_for(std::string_view suffix, Profile profile = Profile::Throughput) {
    return {.name = "profile-" + std::to_string(::getpid()) + "-" + std::string(suffix),
        .capacity = 16384, .profile = profile};
}

std::array<std::byte, sizeof(Payload)> encode(Payload payload) {
    return std::bit_cast<std::array<std::byte, sizeof(Payload)>>(payload);
}

Payload decode(std::span<const std::byte> bytes) {
    Payload payload{};
    if (bytes.size() == sizeof(payload)) std::memcpy(&payload, bytes.data(), sizeof(payload));
    return payload;
}

template <std::uint32_t Chunk, std::uint32_t MaxMessages = Chunk>
concept CanPoll = requires(salias::Subscriber<salias::Mode::FifoMpsc>& sub) {
    sub.poll<Chunk, MaxMessages>([](const salias::Message&) noexcept {});
};

static_assert(CanPoll<1> && CanPoll<8, 64> && CanPoll<64, 8>);
static_assert(!CanPoll<0> && !CanPoll<0, 1> && !CanPoll<1, 0>);

template <class Handler>
concept CanPollHandler = requires(salias::Subscriber<salias::Mode::FifoMpsc>& sub, Handler handler) {
    sub.poll(handler);
};

static_assert(CanPollHandler<void (*)(const salias::Message&) noexcept>);
static_assert(!CanPollHandler<void (*)(const salias::Message&)>);
static_assert(!CanPollHandler<decltype(&salias::Message::sequence)>);

TEST(ProfileTest, PollWithoutLimitUsesChunkAsTotalAcrossRings) {
    auto config = config_for("implicit-limit");
    config.num_producers = 2;
    auto channel = Fifo::create(config).value();
    auto a = channel.publisher().value();
    auto b = channel.publisher().value();
    auto sub = channel.subscriber().value();
    ASSERT_TRUE(a.send(encode({0, 0})));
    for (unsigned i = 0; i < 82; ++i) {
        ASSERT_TRUE(b.send(encode({1, i})));
    }
    unsigned seen = 0;
    auto check = [&](const salias::Message& msg) noexcept {
        EXPECT_EQ(msg.producer_id, seen == 0 ? 0u : 1u);
        EXPECT_EQ(msg.sequence, seen == 0 ? 0u : seen - 1);
        ++seen;
    };
    EXPECT_EQ(sub.poll<8>(check), 8u);
    EXPECT_EQ(sub.poll<8>(check), 8u);
    EXPECT_EQ(sub.poll(check), 32u);
    EXPECT_EQ(sub.poll(check), 32u);
    EXPECT_EQ(sub.poll<1>(check), 1u);
    EXPECT_EQ(sub.poll<8>(check), 2u);
    EXPECT_EQ(sub.poll(check), 0u);
    EXPECT_EQ(seen, 83u);
}

TEST(ProfileTest, SubscribersCanUseDifferentChunksAndShareTheSameOrderedStream) {
    auto config = config_for("chunk-fanout");
    config.num_producers = 2;
    config.num_consumers = 2;
    auto channel = salias::Channel<salias::Mode::OrderedMpmc>::create(config).value();
    std::array pubs{channel.publisher().value(), channel.publisher().value()};
    auto a = channel.subscriber().value();
    auto b = channel.subscriber().value();
    std::uint32_t first = 0;
    std::uint32_t second = 0;
    auto check = [](const salias::Message& msg, std::uint32_t& next) noexcept {
        EXPECT_EQ(msg.sequence, next);
        EXPECT_EQ(msg.producer_id, next % 2);
        EXPECT_EQ(decode(msg.payload).sequence, next);
        ++next;
    };
    auto read_first = [&](const salias::Message& msg) noexcept { check(msg, first); };
    for (std::uint32_t round = 0; round < 8; ++round) {
        for (std::uint32_t i = 0; i < 131; ++i) {
            const auto seq = round * 131 + i;
            ASSERT_TRUE(pubs[seq % 2].send(encode({seq % 2, seq})));
        }
        ASSERT_EQ((a.poll<64, 129>(read_first)), 129u);
        ASSERT_EQ((b.poll<1, 131>([&](const salias::Message& msg) noexcept {
          check(msg, second);
        })), 131u);
        ASSERT_EQ((a.poll<32, 64>(read_first)), 2u);
        ASSERT_EQ(first, second);
    }
}

TEST(ProfileTest, PollChunkIsIndependentOfCallLimitAndFlushesAfterCallbacks) {
    auto channel = Fifo::create(config_for("explicit-chunk")).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    for (unsigned i = 0; i < 8; ++i) {
        auto claim = pub.try_claim(2040);  // 8 帧填满 16 KiB 环。
        ASSERT_TRUE(claim);
        claim->payload()[0] = static_cast<std::byte>(i);
        ASSERT_TRUE(pub.commit(std::move(*claim)));
    }
    unsigned seen = 0;
    auto check = [&](const salias::Message& msg) noexcept {
        EXPECT_EQ(msg.sequence, seen);
        EXPECT_EQ(msg.payload[0], static_cast<std::byte>(seen));
        if (seen < 3) {
            EXPECT_FALSE(pub.try_claim(2040));
        } else if (seen == 3) {
            auto claim = pub.try_claim(2040);
            ASSERT_TRUE(claim);
            claim->payload()[0] = std::byte{8};
            ASSERT_TRUE(pub.commit(std::move(*claim)));
        }
        ++seen;
    };
    void (*null_handler)(const salias::Message&) noexcept = nullptr;
    EXPECT_EQ((sub.poll<3, 5>(null_handler)), 0u);
    EXPECT_EQ((sub.poll<3, 5>(check)), 5u);
    EXPECT_EQ((sub.poll<1, 2>(check)), 2u);
    EXPECT_EQ((sub.poll<8, 1>(check)), 1u);
    EXPECT_EQ((sub.poll<8, 12>(check)), 1u);
    EXPECT_EQ(sub.poll<12>(check), 0u);
    EXPECT_EQ(seen, 9u);
}

TEST(ProfileTest, VariableLengthsSurviveBatchPaddingAndDoubleMapping) {
    auto channel = Fifo::create(config_for("payload-wrap")).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();

    // 在环尾前 16 字节开始，第一条消息的正文跨越双映射边界。
    auto padding = pub.try_claim(16360);
    ASSERT_TRUE(padding);
    ASSERT_TRUE(pub.commit(std::move(*padding)));
    ASSERT_EQ(sub.poll<1>([](const salias::Message&) noexcept {}), 1u);
    std::array<std::byte, 13> data;
    data.fill(std::byte{0xa5});
    const std::array<std::span<const std::byte>, 3> batch{data, data, data};
    ASSERT_EQ(pub.send_batch(batch).value(), batch.size());
    ASSERT_TRUE(pub.send({}));
    ASSERT_TRUE(pub.send(std::span(data).first(1)));
    unsigned seen = 0;
    const std::array<std::size_t, 5> sizes{13, 13, 13, 0, 1};
    std::uint64_t position = 16368;
    EXPECT_EQ((sub.poll<4, 9>([&](const salias::Message& msg) noexcept {
      ASSERT_LT(seen, sizes.size());
      EXPECT_EQ(msg.sequence, seen + 1);
      EXPECT_EQ(msg.position, position);
      EXPECT_EQ(msg.payload.size(), sizes[seen]);
      for (const auto b : msg.payload) {
        EXPECT_EQ(b, std::byte{0xa5});
        }
      position += 8 + ((sizes[seen] + 7) & ~std::size_t{7});
      EXPECT_EQ(msg.next_position, position);
      ++seen;
    })), sizes.size());
    EXPECT_EQ(seen, sizes.size());
    EXPECT_FALSE(sub.try_recv());
}

TEST(ProfileTest, OrderedChunkStopsAtUncommittedSequenceAndResumesAcrossRings) {
    auto config = config_for("ordered-chunk");
    config.num_producers = 2;
    auto channel = Ordered::create(config).value();
    auto a = channel.publisher().value();
    auto b = channel.publisher().value();
    auto sub = channel.subscriber().value();
    ASSERT_TRUE(a.send(encode({0, 0})));
    ASSERT_TRUE(b.send(encode({1, 1})));
    auto gap = a.try_claim(sizeof(Payload));
    ASSERT_TRUE(gap);
    const Payload payload{0, 2};
    std::memcpy(gap->payload().data(), &payload, sizeof(payload));
    ASSERT_TRUE(b.send(encode({1, 3})));
    std::uint32_t seen = 0;
    auto check = [&](const salias::Message& msg) noexcept {
        EXPECT_EQ(msg.sequence, seen);
        EXPECT_EQ(msg.producer_id, seen % 2);
        EXPECT_EQ(decode(msg.payload).sequence, seen++);
    };
    EXPECT_EQ((sub.poll<8, 64>(check)), 2u);
    EXPECT_EQ(sub.poll<1>(check), 0u);
    ASSERT_TRUE(a.commit(std::move(*gap)));
    EXPECT_EQ(sub.poll<1>(check), 1u);
    EXPECT_EQ((sub.poll<8, 64>(check)), 1u);
    EXPECT_EQ(seen, 4u);
}

template <salias::Mode M, salias::Profile P = salias::Profile::Throughput>
void check_publisher_handoff() {
    using Channel = salias::Channel<M>;
    auto config = config_for("handoff", P);
    auto channel = Channel::create(config).value();
    auto peer = Channel::connect(config.name).value();  // 在首个发布者之前连接。
    auto sub = channel.subscriber().value();
    {
        auto pub = channel.publisher().value();
        auto claim = pub.try_claim(sizeof(Payload));
        ASSERT_TRUE(claim);
        const Payload first{0, 0};
        std::memcpy(claim->payload().data(), &first, sizeof(first));
        auto rejected = peer.publisher();
        ASSERT_FALSE(rejected);
        EXPECT_EQ(rejected.error(), salias::Error::NoPublisherSlots);
        ASSERT_TRUE(pub.commit(std::move(*claim)));
    }
    for (std::uint32_t i = 1; i <= 64; ++i) {
        auto pub = (i % 2 ? peer : channel).publisher().value();
        auto copy = pub;
        auto rejected = peer.publisher();
        ASSERT_FALSE(rejected);
        EXPECT_EQ(rejected.error(), salias::Error::NoPublisherSlots);
        const auto a = encode({0, 2 * i - 1});
        const auto b = encode({0, 2 * i});
        const std::array<std::span<const std::byte>, 2> batch{a, b};
        ASSERT_EQ(copy.send_batch(batch).value(), 2u);
    }
    std::uint32_t seen = 0;
    EXPECT_EQ((sub.template poll<8, 200>([&](const salias::Message& msg) noexcept {
      EXPECT_EQ(msg.sequence, seen);
      EXPECT_EQ(decode(msg.payload).sequence, seen++);
    })), 129u);
    EXPECT_EQ(seen, 129u);
}

TEST(ProfileTest, FifoPublisherHandoffPreservesSequenceOnPreconnectedChannel) {
    check_publisher_handoff<salias::Mode::FifoMpsc>();
    check_publisher_handoff<salias::Mode::FifoMpsc, Profile::LowLatency>();
}

TEST(ProfileTest, OrderedPublisherHandoffPreservesSequenceOnPreconnectedChannel) {
    check_publisher_handoff<salias::Mode::OrderedMpsc>();
    check_publisher_handoff<salias::Mode::OrderedMpsc, Profile::LowLatency>();
}
TEST(ProfileTest, InvalidPagePolicyNeverCreatesAnIncompatibleRing) {
    auto cfg = config_for("invalid-page-policy", Profile::LowLatency);
    cfg.huge = static_cast<salias::HugePage>(99);
    auto low = Fifo::create(cfg);
    ASSERT_FALSE(low);
    EXPECT_EQ(low.error(), salias::Error::BadConfig);
    cfg.profile = Profile::Throughput;
    auto throughput = Fifo::create(cfg);
    ASSERT_FALSE(throughput);
    EXPECT_EQ(throughput.error(), salias::Error::BadConfig);
    cfg.huge = salias::HugePage::None;
    ASSERT_TRUE(Fifo::create(cfg));
}

template <salias::Profile P>
void check_fanout_refresh() {
    auto cfg = config_for("fanout-refresh", P);
    cfg.num_consumers = 6;
    cfg.num_producers = 2;
    cfg.publication_window = 1024;
    auto channel = salias::Channel<salias::Mode::FifoMpmc>::create(cfg).value();
    std::array publishers{channel.publisher().value(), channel.publisher().value()};
    std::array readers{channel.subscriber().value(), channel.subscriber().value(), channel.subscriber().value(),
        channel.subscriber().value(), channel.subscriber().value(), channel.subscriber().value()};
    // 两环各发满一个窗口。五个读者先追平，第六个读者仍保留整个窗口。
    for (unsigned round = 0; round < 12; ++round) {
        for (unsigned p = 0; p < publishers.size(); ++p) {
            for (unsigned i = 0; i < 64; ++i) {
                ASSERT_TRUE(publishers[p].send(encode({p, 64 * round + i})));
            }
        }
        for (auto& reader : readers) {
            for (auto& pub : publishers) {
                const auto blocked = pub.send({});
                ASSERT_FALSE(blocked);
                EXPECT_EQ(blocked.error(), salias::Error::BackPressured);
            }
            std::array<unsigned, 2> expected{64 * round, 64 * round};
            auto visit = [&](const salias::Message& msg) noexcept {
                ASSERT_LT(msg.producer_id, publishers.size());
                ASSERT_EQ(msg.payload.size(), sizeof(Payload));
                const auto data = decode(msg.payload);
                ASSERT_EQ(msg.producer_id, data.producer);
                EXPECT_EQ(msg.sequence, data.sequence);
                EXPECT_EQ(data.sequence, expected[data.producer]++);
            };
            ASSERT_EQ(reader.template poll<1>(visit), 1u);
            ASSERT_EQ((reader.template poll<7, 100>(visit)), 100u);
            ASSERT_EQ(reader.template poll<32>(visit), 27u);
            EXPECT_EQ(reader.poll(visit), 0u);
            EXPECT_EQ(expected[0], 64 * (round + 1));
            EXPECT_EQ(expected[1], 64 * (round + 1));
        }
    }
}

TEST(ProfileTest, SixReadersRejoinThePublishedTailWithoutSkippingPartialBatches) {
    check_fanout_refresh<salias::Profile::Throughput>();
    check_fanout_refresh<salias::Profile::LowLatency>();
}

TEST(ProfileTest, MovedFromChannelRejectsEndpointsWithoutTakingSlots) {
    auto original = Fifo::create(config_for("move-channel", Profile::LowLatency)).value();
    auto owner = std::move(original);
    EXPECT_EQ(original.publication_window(), 0u);
    EXPECT_EQ(original.publisher().error(), salias::Error::BadConfig);
    EXPECT_EQ(original.subscriber().error(), salias::Error::BadConfig);
    EXPECT_TRUE(owner.publisher());
    EXPECT_TRUE(owner.subscriber());
}

template <salias::Profile P>
void check_ordered_chunk_progress() {
    auto cfg = config_for("ordered-progress", P);
    cfg.num_producers = 2;
    cfg.publication_window = 16;
    auto channel = Ordered::create(cfg).value();
    auto first = channel.publisher().value();
    auto second = channel.publisher().value();
    auto sub = channel.subscriber().value();
    const auto bytes = encode({0, 7});
    ASSERT_TRUE(first.send(bytes));
    ASSERT_TRUE(second.send(bytes));
    // 第一环恰好用完，第二环的回调仍属于同一块。
    unsigned seen = 0;
    auto check = [&](const salias::Message& message) noexcept {
        EXPECT_EQ(message.sequence, seen++);
        for (auto* pub : {&first, &second}) {
            auto extra = pub->send(bytes);
            ASSERT_FALSE(extra);
            EXPECT_EQ(extra.error(), salias::Error::BackPressured);
        }
    };
    EXPECT_EQ(sub.template poll<2>(check), 2u);
    EXPECT_EQ(seen, 2u);
    ASSERT_TRUE(first.send(bytes));
    ASSERT_TRUE(second.send(bytes));
    // 下一个跨环块即使未达到上限，也要在返回前确认。
    EXPECT_EQ(sub.template poll<7>(check), 2u);
    EXPECT_EQ(seen, 4u);
    EXPECT_TRUE(first.send(bytes));
    EXPECT_TRUE(second.send(bytes));
}

TEST(ProfileTest, OrderedPollHoldsAllRingsUntilTheLastCallbackInTheChunk) {
    check_ordered_chunk_progress<salias::Profile::LowLatency>();
    check_ordered_chunk_progress<salias::Profile::Throughput>();
}

template <class Writer>
concept CanPublish = requires(salias::Publisher<salias::Mode::FifoMpsc>& pub, Writer writer) {
    { pub.try_publish(1, writer) } noexcept -> std::same_as<salias::Result<void>>;
};

static_assert(CanPublish<void (*)(std::span<std::byte>) noexcept>);
static_assert(!CanPublish<void (*)(std::span<std::byte>)>);
static_assert(!CanPublish<bool (*)(std::span<std::byte>) noexcept>);
static_assert(!CanPublish<void (*)(int) noexcept>);

template <class Channel, Profile P>
void check_immediate_publish() {
    auto cfg = config_for("immediate", P);
    cfg.publication_window = 32;
    auto owner = Channel::create(cfg).value();
    auto pub = owner.publisher().value();
    auto peer = Channel::connect(cfg.name).value();
    auto sub = peer.subscriber().value();
    unsigned calls = 0;
    auto write = [&](std::span<std::byte> bytes) noexcept {
        ++calls;
        EXPECT_FALSE(sub.try_recv());
        ASSERT_EQ(bytes.size(), 1u);
        bytes[0] = std::byte{0x73};
        EXPECT_FALSE(sub.try_recv());
    };
    void (*empty)(std::span<std::byte>) noexcept = nullptr;
    EXPECT_EQ(pub.try_publish(1, empty).error(), salias::Error::BadConfig);
    EXPECT_EQ(peer.publisher().error(), salias::Error::NoPublisherSlots);
    EXPECT_EQ(pub.try_publish(25, write).error(), salias::Error::MessageTooLarge);
    EXPECT_EQ(pub.try_publish(std::numeric_limits<std::size_t>::max(), write).error(),
              salias::Error::MessageTooLarge);
    EXPECT_EQ(calls, 0u);
    auto gap = pub.try_claim(8);
    ASSERT_TRUE(gap);
    ASSERT_TRUE(pub.try_publish(1, write));
    EXPECT_FALSE(sub.try_recv());
    EXPECT_EQ(pub.try_publish(1, write).error(), salias::Error::BackPressured);
    ASSERT_EQ(calls, 1u);
    ASSERT_TRUE(pub.commit(std::move(*gap)));
    std::uint64_t seen = 0;
    EXPECT_EQ(sub.poll([&](const salias::Message& msg) noexcept {
      EXPECT_EQ(msg.sequence, seen++);
      if (msg.sequence == 1) {
        ASSERT_EQ(msg.payload.size(), 1u);
        EXPECT_EQ(msg.payload[0], std::byte{0x73});
        }
    }), 2u);
    for (unsigned i = 0; i < 512; ++i) {
        ASSERT_TRUE(pub.try_publish(1, write));
        auto msg = sub.try_recv();
        ASSERT_TRUE(msg);
        ASSERT_EQ(msg->payload.size(), 1u);
        EXPECT_EQ(msg->payload[0], std::byte{0x73});
        EXPECT_EQ(msg->sequence, seen++);
        sub.release(*msg);
    }
    auto zero = [&calls](std::span<std::byte> payload) noexcept {
        EXPECT_TRUE(payload.empty());
        ++calls;
    };
    ASSERT_TRUE(pub.try_publish(0, zero));
    auto msg = sub.try_recv();
    ASSERT_TRUE(msg);
    EXPECT_TRUE(msg->payload.empty());
    EXPECT_EQ(msg->sequence, seen);
    sub.release(*msg);
    EXPECT_EQ(calls, 514u);
}

TEST(ProfileTest, ImmediatePublishOnlyCallsWriterOnSuccessAndHonorsCommitGaps) {
    check_immediate_publish<Fifo, Profile::Throughput>();
    check_immediate_publish<Fifo, Profile::LowLatency>();
    check_immediate_publish<Ordered, Profile::Throughput>();
    check_immediate_publish<Ordered, Profile::LowLatency>();
}

TEST(ProfileTest, ConnectUsesCreatorProfileAndDefaultChunk) {
    auto cfg = config_for("profiles", Profile::LowLatency);
    cfg.capacity = 1u << 20;
    {
        auto owner = Fifo::create(cfg).value();
        auto peer = Fifo::connect(cfg.name).value();
        EXPECT_EQ(owner.publication_window(), 256u * 1024);
        EXPECT_EQ(peer.publication_window(), owner.publication_window());
        EXPECT_EQ(peer.profile(), Profile::LowLatency);
        auto pub = owner.publisher().value();
        auto sub = peer.subscriber().value();
        EXPECT_EQ(peer.publisher().error(), salias::Error::NoPublisherSlots);
        EXPECT_EQ(owner.subscriber().error(), salias::Error::NoSubscriberSlots);
        for (std::uint32_t i = 0; i < 41; ++i) {
            ASSERT_TRUE(pub.send(encode({0, i})));
        }
        std::uint32_t seen = 0;
        auto check = [&](const salias::Message& msg) noexcept {
            EXPECT_EQ(msg.sequence, seen);
            EXPECT_EQ(decode(msg.payload).sequence, seen++);
        };
        EXPECT_EQ(sub.poll(check), 8u);
        EXPECT_EQ(sub.poll(check), 8u);
        EXPECT_EQ((sub.poll<3, 20>(check)), 20u);
        EXPECT_EQ((sub.poll<32, 1>(check)), 1u);
        EXPECT_EQ(sub.poll(check), 4u);
        EXPECT_EQ(seen, 41u);
    }
    cfg.profile = Profile::Throughput;
    auto owner = Fifo::create(cfg).value();
    EXPECT_EQ(owner.publication_window(), cfg.capacity);
    EXPECT_EQ(Fifo::connect(cfg.name)->profile(), Profile::Throughput);
}

template <salias::Profile P>
void check_window() {
    using Channel = Fifo;
    auto cfg = config_for("window", P);
    cfg.publication_window = 7;
    EXPECT_EQ(Channel::create(cfg).error(), salias::Error::BadConfig);
    cfg.publication_window = cfg.capacity + 1;
    EXPECT_EQ(Channel::create(cfg).error(), salias::Error::BadConfig);
    cfg.publication_window = 48;
    auto owner = Channel::create(cfg).value();
    auto connected = Channel::connect(cfg.name).value();
    EXPECT_EQ(connected.publication_window(), 48u);
    auto pub = connected.publisher().value();
    auto sub = owner.subscriber().value();
    const std::array<std::byte, 41> large{};
    const std::array<std::span<const std::byte>, 2> oversized{large, large};
    auto too_big = pub.try_claim(large.size());
    ASSERT_FALSE(too_big);
    EXPECT_EQ(too_big.error(), salias::Error::MessageTooLarge);
    EXPECT_EQ(pub.send(large).error(), salias::Error::MessageTooLarge);
    EXPECT_EQ(pub.send_batch(oversized).error(), salias::Error::MessageTooLarge);
    const auto bytes = encode({0, 42});
    const std::array<std::span<const std::byte>, 4> batch{bytes, bytes, bytes, bytes};
    ASSERT_EQ(pub.send_batch(batch).value(), 3u);
    EXPECT_EQ(pub.send_batch(batch).error(), salias::Error::BackPressured);
    std::uint32_t seen = 0;
    auto check = [&](const salias::Message& message) noexcept {
        EXPECT_EQ(message.sequence, seen);
        EXPECT_EQ(decode(message.payload).sequence, 42u);
        if (seen < 2) {
            EXPECT_EQ(pub.send(bytes).error(), salias::Error::BackPressured);
        } else if (seen == 2) {
            EXPECT_TRUE(pub.send(bytes));
        }
        ++seen;
    };
    EXPECT_EQ((sub.template poll<2, 3>(check)), 3u);
    EXPECT_EQ(sub.poll(check), 1u);
    EXPECT_EQ(seen, 4u);
    auto fits = pub.try_claim(40);
    ASSERT_TRUE(fits);
    ASSERT_TRUE(pub.commit(std::move(*fits)));
    EXPECT_EQ(pub.send({}).error(), salias::Error::BackPressured);
    auto held = sub.try_recv();
    ASSERT_TRUE(held);
    EXPECT_EQ(held->payload.size(), 40u);
    EXPECT_EQ(pub.send({}).error(), salias::Error::BackPressured);
    sub.release(*held);
    EXPECT_TRUE(pub.send({}));
}

TEST(ProfileTest, WindowCountsHeadersPaddingAndUnreleasedViews) {
    check_window<salias::Profile::LowLatency>();
    check_window<salias::Profile::Throughput>();
}

TEST(ProfileTest, LowLatencyReservesOneStopHeaderAndNeverReadsStalePayloadAsAFrame) {
    auto cfg = config_for("low-wrap", Profile::LowLatency);
    cfg.publication_window = cfg.capacity;
    auto invalid = Fifo::create(cfg);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), salias::Error::BadConfig);
    cfg.publication_window = 0;
    auto channel = Fifo::create(cfg).value();
    EXPECT_EQ(channel.publication_window(), 16376u);
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    std::uint64_t seq = 0;
    for (int round = 0; round < 128; ++round) {
        // 让下一轮的末端正好落在旧 payload 内，伪造与期望序号完全相同的旧帧头。
        auto big = pub.try_claim(16368);
        ASSERT_TRUE(big);
        const auto fake = (static_cast<std::uint32_t>(seq + 2) << 8) | 0x0bu;
        const std::array<std::uint32_t, 2> header{0, fake};
        std::memcpy(big->payload().data(), header.data(), sizeof(header));
        EXPECT_FALSE(sub.try_recv());
        ASSERT_TRUE(pub.commit(std::move(*big)));
        auto first = sub.try_recv();
        ASSERT_TRUE(first);
        EXPECT_EQ(first->sequence, seq++);
        EXPECT_EQ(first->payload.size(), 16368u);
        EXPECT_EQ(pub.try_claim(0).error(), salias::Error::BackPressured);
        sub.release(*first);
        ASSERT_TRUE(pub.send(encode({0, 7})));
        EXPECT_EQ(sub.poll([&](const salias::Message& msg) noexcept {
          EXPECT_EQ(msg.sequence, seq++);
          ASSERT_EQ(msg.payload.size(), sizeof(Payload));
          EXPECT_EQ(decode(msg.payload).sequence, 7u);
        }), 1u);
        EXPECT_FALSE(sub.try_recv());
    }
    ASSERT_TRUE(pub.send({}));
    auto empty = sub.try_recv();
    ASSERT_TRUE(empty);
    EXPECT_TRUE(empty->payload.empty());
    EXPECT_EQ(empty->sequence, seq);
    sub.release(*empty);
    EXPECT_FALSE(sub.try_recv());
}

template <class Channel>
void check_commit_gaps() {
    auto channel = Channel::create(config_for("commit-gaps", Profile::LowLatency)).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    const auto data = encode({0, 19});
    const std::array<std::span<const std::byte>, 2> batch{data, data};
    for (std::uint64_t base = 0; base < 4096; base += 8) {
        auto a = pub.try_claim(0);
        auto b = pub.try_claim(0);
        ASSERT_TRUE(a && b);
        ASSERT_EQ(pub.send_batch(batch).value(), 2u);
        auto c = pub.try_claim(0);
        auto d = pub.try_claim(0);
        ASSERT_TRUE(c && d);
        ASSERT_EQ(pub.send_batch(batch).value(), 2u);
        ASSERT_TRUE(pub.commit(std::move(*d)));
        ASSERT_TRUE(pub.commit(std::move(*b)));
        EXPECT_FALSE(sub.try_recv());
        auto check = [seq = base](const salias::Message& m) mutable noexcept {
            EXPECT_EQ(m.sequence, seq);
            if (seq % 4 < 2) {
                EXPECT_TRUE(m.payload.empty());
            } else {
                ASSERT_EQ(m.payload.size(), sizeof(Payload));
                EXPECT_EQ(decode(m.payload).sequence, 19u);
            }
            ++seq;
        };
        EXPECT_EQ(sub.poll(check), 0u);
        ASSERT_TRUE(pub.commit(std::move(*a)));
        EXPECT_EQ((sub.template poll<3, 10>(check)), 4u);
        EXPECT_FALSE(sub.try_recv());
        ASSERT_TRUE(pub.commit(std::move(*c)));
        EXPECT_EQ(sub.poll(check), 4u);
        EXPECT_FALSE(sub.try_recv());
    }
}

TEST(ProfileTest, LowLatencyPublishesOnlyContiguousClaimsIncludingPendingBatches) {
    check_commit_gaps<Fifo>();
    check_commit_gaps<Ordered>();
}
template <salias::Mode M, salias::Profile P = salias::Profile::Throughput>
void check_concurrent_batches() {
    constexpr std::uint32_t kProducers = 3;
    constexpr std::uint32_t kMessages = 20000;
    auto config = config_for("concurrent-batches", P);
    config.num_producers = kProducers;
    config.num_consumers = 2;
    auto created = salias::Channel<M>::create(config);
    ASSERT_TRUE(created);
    auto channel = std::move(*created);
    std::array publishers{channel.publisher().value(), channel.publisher().value(), channel.publisher().value()};
    std::array subscribers{channel.subscriber().value(), channel.subscriber().value()};
    std::atomic<bool> stop{false};
    std::atomic<bool> failed{false};
    std::vector<std::jthread> threads;
    for (std::uint32_t p = 0; p < kProducers; ++p) {
        threads.emplace_back([&, p](std::stop_token token) {
          for (std::uint32_t seq = 0; seq < kMessages;) {
            if (token.stop_requested() || stop.load(std::memory_order_relaxed)) {
              return;
                }
            auto result = publishers[p].try_publish(sizeof(Payload), [=](std::span<std::byte> out) noexcept {
              const Payload data{p, seq};
              std::memcpy(out.data(), &data, sizeof(data));
                });
            if (result) {
              ++seq;
                } else if (result.error() != salias::Error::BackPressured) {
              failed.store(true, std::memory_order_relaxed);
              return;
                } else {
              std::this_thread::yield();
                }
            }
        });
    }
    std::array<std::uint64_t, 2> received{};
    std::array<std::array<std::uint32_t, kProducers>, 2> expected{};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while ((received[0] != kProducers * kMessages ||
            received[1] != kProducers * kMessages) &&
           !failed.load(std::memory_order_relaxed) &&
           std::chrono::steady_clock::now() < deadline) {
        for (std::size_t c = 0; c < subscribers.size(); ++c) {
            auto check = [&, c](const salias::Message& message) noexcept {
                const auto payload = decode(message.payload);
                if constexpr (M == salias::Mode::OrderedMpmc) {
                    if (message.sequence != received[c]) {
                        failed.store(true, std::memory_order_relaxed);
                    }
                } else {
                    if (message.sequence != payload.sequence) {
                        failed.store(true, std::memory_order_relaxed);
                    }
                }
                if (message.producer_id >= kProducers ||
                    payload.producer != message.producer_id ||
                    payload.sequence != expected[c][message.producer_id]++) {
                    failed.store(true, std::memory_order_relaxed);
                }
                ++received[c];
            };
            if (c == 0) {
                subscribers[c].template poll<17>(check);
            } else {
                subscribers[c].template poll<31>(check);
            }
        }
    }
    stop.store(true, std::memory_order_relaxed);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_FALSE(failed.load(std::memory_order_relaxed));
    for (std::size_t c = 0; c < subscribers.size(); ++c) {
        EXPECT_EQ(received[c], kProducers * kMessages);
        for (const auto count : expected[c]) {
            EXPECT_EQ(count, kMessages);
        }
        EXPECT_FALSE(subscribers[c].try_recv());
    }
}


TEST(ProfileTest, ConcurrentWrapAndBackpressureWithLowLatencyFanout) {
    check_concurrent_batches<salias::Mode::FifoMpmc, Profile::LowLatency>();
    check_concurrent_batches<salias::Mode::OrderedMpmc, Profile::LowLatency>();
}

TEST(ProfileTest, TypedLowLatencyPreservesSchemaAndMessageWindow) {
    using Typed = salias::Channel<salias::Mode::FifoMpsc, salias::Schema<Payload, 53, 1>>;
    auto config = config_for("typed", Profile::LowLatency);
    config.publication_window_messages = 1;
    auto owner = Typed::create(config).value();
    auto peer = Typed::connect(config.name).value();
    ASSERT_EQ(peer.profile(), Profile::LowLatency);
    EXPECT_EQ(peer.publication_window(), 16376u);
    EXPECT_EQ(Fifo::connect(config.name).error(), salias::Error::SchemaMismatch);
    auto pub = peer.publisher().value();
    auto sub = owner.subscriber().value();
    ASSERT_TRUE(pub.send_for(Payload{0, 1}, std::chrono::nanoseconds{0}));
    EXPECT_EQ(pub.send(Payload{}).error(), salias::Error::BackPressured);
    EXPECT_FALSE(sub.try_recv_copy().value());
    EXPECT_EQ(sub.expired_messages(), 1u);
    ASSERT_TRUE(pub.send(Payload{0, 2}));
    ASSERT_EQ(sub.try_recv_copy().value().value().sequence, 2u);
    config.profile = static_cast<Profile>(42);
    EXPECT_EQ(Fifo::create(config).error(), salias::Error::BadConfig);
}

TEST(ProfileTest, LateJoinWaitsForContiguousPrefixIncludingTtlAndBatch) {
    auto cfg = config_for("late", Profile::LowLatency);
    auto channel = Fifo::create(cfg).value();
    auto pub = channel.publisher().value();
    auto old = pub.try_claim(8).value();
    auto reader = channel.subscriber().value();
    auto later = pub.try_claim(8).value();
    std::ranges::fill(later.payload(), std::byte{17});
    ASSERT_TRUE(pub.commit(std::move(later)));
    const auto bytes = encode({0, 1});
    const std::array<std::span<const std::byte>, 2> batch{bytes, bytes};
    ASSERT_EQ(pub.send_batch_for(batch, std::chrono::nanoseconds{0}).value(), 2u);
    ASSERT_TRUE(pub.send(bytes));
    EXPECT_FALSE(reader.try_recv());
    EXPECT_EQ(reader.poll([](const salias::Message&) noexcept {}), 0u);
    ASSERT_TRUE(pub.commit(std::move(old)));
    auto first = reader.try_recv();
    ASSERT_TRUE(first);
    EXPECT_EQ(first->sequence, 1u);
    EXPECT_EQ(first->payload[0], std::byte{17});
    reader.release(*first);
    ASSERT_EQ(reader.poll([](const salias::Message& msg) noexcept {
      EXPECT_EQ(msg.sequence, 4u);
    }), 1u);
    EXPECT_EQ(reader.expired_messages(), 2u);
}

TEST(ProfileTest, OutOfOrderReservationsCannotLapTheUnpublishedPrefix) {
    for (auto profile : {Profile::Throughput, Profile::LowLatency}) {
        auto cfg = config_for("no-lap", profile);
        cfg.publication_window = 32;
        auto channel = Fifo::create(cfg).value();
        auto pub = channel.publisher().value();
        auto first = pub.try_claim(8).value();
        auto second = pub.try_claim(8).value();
        auto sub = channel.subscriber().value();
        EXPECT_EQ(pub.send({}).error(), salias::Error::BackPressured);
        ASSERT_TRUE(pub.commit(std::move(second)));
        ASSERT_TRUE(pub.commit(std::move(first)));
        ASSERT_TRUE(pub.send({}));
        auto next = sub.try_recv();
        ASSERT_TRUE(next);
        EXPECT_EQ(next->sequence, 2u);
        sub.release(*next);
    }
}


template <class Sub>
concept HasRuntimePoll = requires(Sub& sub) {
    sub.poll(8u, [](const auto&) noexcept {});
};
using PayloadSchema = salias::Schema<Payload, 502, 1>;
using Stream = salias::Channel<salias::Mode::FifoMpsc, PayloadSchema>;
template <class C>
concept HasTrySubscriber = requires(C& channel) { channel.try_subscriber(); };
static_assert(!HasTrySubscriber<Stream> && !HasTrySubscriber<Fifo>);
static_assert(std::same_as<decltype(std::declval<Fifo&>().publisher()),
                           salias::Result<salias::Publisher<salias::Mode::FifoMpsc>>>);
static_assert(std::same_as<decltype(std::declval<Fifo&>().subscriber()),
                           salias::Result<salias::Subscriber<salias::Mode::FifoMpsc>>>);
static_assert(std::same_as<decltype(std::declval<salias::Publisher<salias::Mode::FifoMpsc>&>()
                                        .send({})), salias::Result<void>>);
static_assert(!HasRuntimePoll<salias::Subscriber<salias::Mode::FifoMpsc>>);
static_assert(!HasRuntimePoll<salias::Subscriber<salias::Mode::FifoMpsc, PayloadSchema>>);

TEST(ProfileTest, TypedCallbackUsesOneSchemaForPublishAndPoll) {
    using Typed = salias::Channel<salias::Mode::FifoMpsc, PayloadSchema>;
    auto channel = Typed::create(config_for("typed-callback", Profile::LowLatency)).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    for (unsigned i = 0; i < 9; ++i) {
        ASSERT_TRUE(pub.try_publish([i](std::span<std::byte> out) noexcept {
          ASSERT_EQ(out.size(), sizeof(Payload));
          const auto bytes = encode({7, i});
          std::ranges::copy(bytes, out.begin());
        }));
    }
    unsigned seen = 0;
    auto check = [&](const Payload& message) noexcept {
        EXPECT_EQ(message.producer, 7u);
        EXPECT_EQ(message.sequence, seen++);
    };
    EXPECT_EQ(sub.poll(check), 8u);
    EXPECT_EQ((sub.poll<2, 4>(check)), 1u);
    EXPECT_EQ(seen, 9u);
}

TEST(ProfileTest, LowLatencyLateJoinOverAnUncommittedFrameCannotReadOldBody) {
    auto channel = Fifo::create(config_for("late-wrap", Profile::LowLatency)).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    {
        auto large = pub.try_claim(16368).value();
        std::memset(large.payload().data(), 0xff, large.payload().size());
        const std::array<std::uint32_t, 2> fake{0, (2u << 8) | 11u};
        std::memcpy(large.payload().data(), fake.data(), sizeof(fake));
        ASSERT_TRUE(pub.commit(std::move(large)));
        ASSERT_EQ(sub.poll<1>([](const auto&) noexcept {}), 1u);
    }
    auto gap = pub.try_claim(8).value();
    sub = {};
    auto new_reader = channel.subscriber().value();
    EXPECT_FALSE(new_reader.try_recv());
    EXPECT_EQ(new_reader.poll([](const auto&) noexcept {}), 0u);
    ASSERT_TRUE(pub.send({}));
    EXPECT_FALSE(new_reader.try_recv());
    ASSERT_TRUE(pub.commit(std::move(gap)));
    auto last = new_reader.try_recv();
    ASSERT_TRUE(last);
    EXPECT_EQ(last->sequence, 2u);
    new_reader.release(*last);
    EXPECT_FALSE(new_reader.try_recv());
}

TEST(ProfileTest, SendCopiesBytesAndKeepsEmptyRangesEmpty) {
    auto channel = Fifo::create(config_for("send-bytes")).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    const std::array<std::byte, 0> empty{};
    const std::vector<std::byte> bytes{std::byte{5}, std::byte{9}};
    ASSERT_TRUE(pub.send(empty));
    ASSERT_TRUE(pub.send(bytes));
    ASSERT_TRUE(pub.send_for(std::span(bytes), std::chrono::seconds{2}));
    const std::array<std::span<const std::byte>, 3> batch{bytes, empty, bytes};
    ASSERT_EQ(pub.send_batch(batch).value(), 3u);
    ASSERT_EQ(pub.send_batch_for(batch, std::chrono::seconds{2}).value(), 3u);
    constexpr std::array<std::size_t, 9> lengths{0, 2, 2, 2, 0, 2, 2, 0, 2};
    std::size_t i = 0;
    EXPECT_EQ(sub.poll([&](const salias::Message& m) noexcept {
      ASSERT_LT(i, lengths.size());
      ASSERT_EQ(m.payload.size(), lengths[i++]);
      if (!m.payload.empty()) { EXPECT_TRUE(std::ranges::equal(m.payload, bytes)); }
    }), lengths.size());
}

TEST(ProfileTest, TypedChannelMustBeAbleToCarryOneWholeMessage) {
    auto config = config_for("schema-budget");
    for (auto profile : {Profile::Throughput, Profile::LowLatency}) {
        config.profile = profile;
        config.publication_window = 15;
        auto too_small = Stream::create(config);
        ASSERT_FALSE(too_small);
        EXPECT_EQ(too_small.error(), salias::Error::BadConfig);
        config.publication_window = 16;
        auto channel = Stream::create(config);
        ASSERT_TRUE(channel);
        auto pub = channel->publisher().value();
        auto sub = channel->subscriber().value();
        EXPECT_EQ(pub.send_for(Payload{}, std::chrono::seconds{1}).error(),
                  salias::Error::MessageTooLarge);
        ASSERT_TRUE(pub.send(Payload{3, 4}));
        EXPECT_EQ(sub.try_recv_copy().value().value().sequence, 4u);
    }
}

// 即使一批恰好读到可见尾，也必须先归还整块，且不能把低延迟帧头作为普通尾部。
TEST(ProfileTest, PollAtTailReleasesEveryRingAndResumesAfterMultiFrameBursts) {
    for (auto profile : {Profile::Throughput, Profile::LowLatency}) {
        auto cfg = config_for("burst-at-tail", profile);
        cfg.capacity = 16384;
        cfg.publication_window = 4096;
        cfg.num_producers = 2;
        cfg.num_consumers = 3;
        auto channel = salias::Channel<salias::Mode::FifoMpmc>::create(cfg).value();
        std::array writers{channel.publisher().value(), channel.publisher().value()};
        std::array readers{channel.subscriber().value(), channel.subscriber().value(),
            channel.subscriber().value()};
        std::array<std::byte, 248> body{};
        std::array<std::span<const std::byte>, 16> batch;
        batch.fill(body);
        for (unsigned round = 0; round < 8; ++round) {
            for (auto& writer : writers) ASSERT_EQ(writer.send_batch(batch).value(), 16u);
            for (auto& reader : readers) {
                std::array<unsigned, 2> next{16 * round, 16 * round};
                auto receive = [&](const salias::Message& msg) noexcept {
                    ASSERT_LT(msg.producer_id, next.size());
                    EXPECT_EQ(msg.sequence, next[msg.producer_id]++);
                    EXPECT_EQ(msg.payload.size(), body.size());
                };
                EXPECT_EQ((reader.poll<16, 32>(receive)), 32u);
                EXPECT_EQ(next[0], 16 * (round + 1));
                EXPECT_EQ(next[1], 16 * (round + 1));
                EXPECT_EQ(reader.poll(receive), 0u);
            }
        }
    }
}
TEST(ProfileTest, SingleProducerModesValidateCountsAndReuseTheCursorAcrossCopies) {
    using One = salias::Channel<salias::Mode::FifoSpsc>;
    using Many = salias::Channel<salias::Mode::FifoSpmc>;
    for (const auto profile : {Profile::Throughput, Profile::LowLatency}) {
        auto cfg = config_for("single-producer", profile);
        cfg.num_producers = 2;
        EXPECT_EQ(One::create(cfg).error(), salias::Error::BadConfig);
        EXPECT_EQ(Many::create(cfg).error(), salias::Error::BadConfig);
        cfg.num_producers = 1;
        cfg.num_consumers = 2;
        EXPECT_EQ(One::create(cfg).error(), salias::Error::BadConfig);
        cfg.publication_window_messages = 1;
        {
            auto channel = Many::create(cfg).value();
            EXPECT_EQ(One::connect(cfg.name).error(), salias::Error::BadConfig);
            auto pub = channel.publisher().value();
            auto first = channel.subscriber().value();
            auto second = channel.subscriber().value();
            auto copy = first;
            ASSERT_TRUE(pub.send(encode({0, 42})));
            auto check = [](const salias::Message& msg) noexcept {
                EXPECT_EQ(decode(msg.payload).sequence, 42u);
            };
            EXPECT_EQ(first.poll(check), 1u);
            EXPECT_EQ(copy.poll(check), 0u);
            EXPECT_EQ(pub.send({}).error(), salias::Error::BackPressured);
            EXPECT_EQ(second.poll(check), 1u);
            ASSERT_TRUE(pub.send(encode({0, 42})));
            EXPECT_EQ(copy.poll(check), 1u);
            EXPECT_EQ(first.poll(check), 0u);
        }
        cfg.num_consumers = 1;
        auto single = One::create(cfg).value();
        auto pub = single.publisher().value();
        auto sub = single.subscriber().value();
        auto copy = sub;
        for (unsigned i = 0; i < 3000; ++i) {
            EXPECT_EQ(copy.poll([](auto&) noexcept {}), 0u);
            ASSERT_TRUE(pub.send(encode({0, i})));
            EXPECT_EQ(pub.send({}).error(), salias::Error::BackPressured);
            auto& reader = (i & 1) ? sub : copy;
            ASSERT_EQ(reader.poll([&](const salias::Message& msg) noexcept {
              EXPECT_EQ(decode(msg.payload).sequence, i);
            }), 1u);
        }
    }
}

}  // namespace
