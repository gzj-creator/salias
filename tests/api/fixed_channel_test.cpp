/**
 * @file tests/api/fixed_channel_test.cpp
 * @brief 固定 schema 具名 Fast Ring 快速通道的拓扑、生命周期和跨进程测试。
 */
#include "ipc/shm_lifecycle.hpp"
#include "salias/fixed_channel.hpp"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sched.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>

namespace {

struct alignas(64) Payload {
    std::uint32_t producer = 0;
    std::uint32_t sequence = 0;
    std::array<std::byte, 56> body{};

    bool operator==(const Payload&) const = default;
};

static_assert(sizeof(Payload) == 64);

struct PayloadSchema {
    using message_type = Payload;
    static constexpr std::uint64_t schema_id = 0x53414C4941534649ull;
    static constexpr std::uint32_t version = 1;
};

struct OtherSchema {
    using message_type = Payload;
    static constexpr std::uint64_t schema_id = 0x53414C4941534658ull;
    static constexpr std::uint32_t version = 1;
};

struct VersionTwoSchema {
    using message_type = Payload;
    static constexpr std::uint64_t schema_id = PayloadSchema::schema_id;
    static constexpr std::uint32_t version = 2;
};

Payload make_payload(std::uint32_t producer, std::uint32_t sequence) {
    Payload payload{.producer = producer, .sequence = sequence};
    for (std::size_t index = 0; index < payload.body.size(); ++index) {
        payload.body[index] = static_cast<std::byte>((sequence + producer * 31 + index) & 0xFFu);
    }
    return payload;
}

std::string unique_name(std::string_view suffix) {
    static std::atomic<std::uint64_t> counter{0};
    return "fixed-test-" + std::to_string(::getpid()) + "-" + std::to_string(counter.fetch_add(1)) +
           "-" + std::string(suffix);
}

template <
    salias::FixedTopology Topology, class Schema, std::size_t Capacity,
    std::size_t Producers =
        (Topology == salias::FixedTopology::Spsc || Topology == salias::FixedTopology::Spmc ? 1
                                                                                            : 2),
    std::size_t Consumers =
        (Topology == salias::FixedTopology::Spsc || Topology == salias::FixedTopology::Mpsc ? 1
                                                                                            : 2)>
using Fixed = salias::FixedChannel<Topology, Schema, Capacity, Producers, Consumers>;

TEST(FixedChannelTest, CreateUsesExpectedControlAndRingShmNames) {
    const std::string name = unique_name("shm-names");
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;
    const auto created = Channel::create(name);
    ASSERT_TRUE(created);

    std::uint64_t hash = 14695981039346656037ull;
    for (const unsigned char character : name) {
        hash ^= character;
        hash *= 1099511628211ull;
    }
    constexpr char hex_digits[] = "0123456789abcdef";
#if defined(__APPLE__)
    std::string base = "/salias-f-";
#else
    std::string base = "/salias-fixed-";
#endif
    for (int shift = 60; shift >= 0; shift -= 4) {
        base.push_back(hex_digits[(hash >> shift) & 0x0fu]);
    }
    const std::string control_path = base + "-c";
    const int fd = ::shm_open(control_path.c_str(), O_RDONLY, 0);
    ASSERT_GE(fd, 0) << control_path;
    auto* ptr = static_cast<std::byte*>(::mmap(nullptr, 256, PROT_READ, MAP_SHARED, fd, 0));
    EXPECT_EQ(::close(fd), 0);
    ASSERT_NE(ptr, MAP_FAILED);
    salias::shm_detail::Identity id{};
    std::memcpy(&id, ptr + salias::shm_detail::kIdentityOffset, sizeof(id));
    EXPECT_EQ(::munmap(ptr, 256), 0);
    ASSERT_NE(id.instance, 0u);
    const std::string ring_path =
        salias::shm_detail::data_shm_name_for(salias::shm_detail::Family::Fixed, id.instance, 0);
    const int ring_fd = ::shm_open(ring_path.c_str(), O_RDONLY, 0);
    ASSERT_GE(ring_fd, 0) << ring_path;
    EXPECT_EQ(::close(ring_fd), 0);
}

TEST(FixedChannelTest, SpscNamedCreateConnectSchemaAndClaimPaths) {
    const std::string name = unique_name("spsc");
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;

    auto created = Channel::create(name);
    ASSERT_TRUE(created) << static_cast<int>(created.error());
    auto duplicate = Channel::create(name);
    ASSERT_FALSE(duplicate);
    EXPECT_EQ(duplicate.error(), salias::Error::AlreadyExists);

    auto connected = Channel::connect(name);
    ASSERT_TRUE(connected) << static_cast<int>(connected.error());
    auto wrong_schema = Fixed<salias::FixedTopology::Spsc, OtherSchema, 8>::connect(name);
    ASSERT_FALSE(wrong_schema);
    EXPECT_EQ(wrong_schema.error(), salias::Error::SchemaMismatch);
    auto wrong_version = Fixed<salias::FixedTopology::Spsc, VersionTwoSchema, 8>::connect(name);
    ASSERT_FALSE(wrong_version);
    EXPECT_EQ(wrong_version.error(), salias::Error::SchemaMismatch);
    auto wrong_layout = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 16>::connect(name);
    ASSERT_FALSE(wrong_layout);
    EXPECT_EQ(wrong_layout.error(), salias::Error::BadConfig);

    auto publisher = created->publisher();
    auto subscriber = connected->subscriber();
    ASSERT_TRUE(publisher);
    ASSERT_TRUE(subscriber);

    for (std::uint32_t sequence = 0; sequence < Channel::capacity_slots(); ++sequence) {
        EXPECT_TRUE(publisher->send(make_payload(0, sequence)));
    }
    EXPECT_EQ(publisher->send(make_payload(0, 8)).error(), salias::Error::BackPressured);

    for (std::uint32_t sequence = 0; sequence < Channel::capacity_slots(); ++sequence) {
        auto received = subscriber->try_recv_copy();
        ASSERT_TRUE(received);
        ASSERT_TRUE(*received);
        EXPECT_EQ(**received, make_payload(0, sequence));
    }
    EXPECT_FALSE(subscriber->try_recv_copy().value());

    auto claim = publisher->try_claim();
    ASSERT_TRUE(claim);
    const Payload expected = make_payload(0, 99);
    std::memcpy(claim->payload().data(), &expected, sizeof(expected));
    ASSERT_TRUE(publisher->commit(std::move(*claim)));
    auto received = subscriber->try_recv_copy();
    ASSERT_TRUE(received);
    ASSERT_TRUE(*received);
    EXPECT_EQ(**received, expected);
}

template <class Sub>
concept HasRuntimePoll = requires(Sub& sub) {
    sub.poll(8u, [](const Payload&) noexcept {});
};

TEST(FixedChannelTest, FixedAndTypedChannelsShareCallbackAndChunkSyntax) {
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;
    static_assert(!HasRuntimePoll<Channel::Subscriber>);
    auto channel = Channel::create(unique_name("callback")).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    std::uint32_t writes = 0;
    auto write = [&](std::span<std::byte> data) noexcept {
        const auto payload = make_payload(0, writes++);
        ASSERT_EQ(data.size(), sizeof(payload));
        std::memcpy(data.data(), &payload, sizeof(payload));
    };
    for (unsigned i = 0; i < 8; ++i) ASSERT_TRUE(pub.try_publish(write));
    EXPECT_EQ(pub.try_publish(write).error(), salias::Error::BackPressured);
    EXPECT_EQ(writes, 8u);
    std::uint32_t received = 0;
    auto read = [&](const Payload& msg) noexcept {
        EXPECT_EQ(msg, make_payload(0, received++));
        if (received == 2) { EXPECT_FALSE(pub.try_publish(write)); }
        if (received == 3) { EXPECT_TRUE(pub.try_publish(write)); }
    };
    EXPECT_EQ((sub.poll<2, 5>(read)), 5u);
    EXPECT_EQ(sub.poll(read), 4u);
    EXPECT_EQ(received, 9u);
    EXPECT_EQ(writes, 9u);
}

TEST(FixedChannelTest, CommittedOrMovedClaimCannotCommitAnotherReservation) {
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;
    auto channel = Channel::create(unique_name("claim-identity")).value();
    auto pub = channel.publisher().value();
    auto first = pub.try_claim().value();
    auto moved = std::move(first);
    EXPECT_TRUE(first.payload().empty());
    ASSERT_TRUE(pub.commit(std::move(moved)));
    auto second = pub.try_claim().value();
    EXPECT_EQ(pub.commit(std::move(moved)).error(), salias::Error::BadConfig);
    ASSERT_TRUE(pub.commit(std::move(second)));
    EXPECT_EQ(Channel::create(unique_name("bad-page"), static_cast<salias::HugePage>(99)).error(),
              salias::Error::BadConfig);
}

TEST(FixedChannelTest, PollFlushesConsumerCursorAtBatchBoundary) {
    const std::string name = unique_name("poll-batch");
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;

    auto creator = Channel::create(name);
    ASSERT_TRUE(creator);
    auto publisher = creator->publisher();
    auto subscriber = creator->subscriber();
    ASSERT_TRUE(publisher);
    ASSERT_TRUE(subscriber);

    for (std::uint32_t sequence = 0; sequence < Channel::capacity_slots(); ++sequence) {
        ASSERT_TRUE(publisher->send(make_payload(0, sequence)));
    }
    EXPECT_EQ(publisher->send(make_payload(0, 8)).error(), salias::Error::BackPressured);

    std::array<std::uint32_t, 4> first_batch{};
    std::size_t first_count = 0;
    const std::size_t first_received = subscriber->poll<4>([&](const Payload& payload) noexcept {
      if (first_count >= first_batch.size()) {
        return;
        }
      first_batch[first_count++] = payload.sequence;
    });
    ASSERT_EQ(first_received, 4u);
    ASSERT_EQ(first_count, 4u);
    for (std::uint32_t sequence = 0; sequence < first_received; ++sequence) {
        EXPECT_EQ(first_batch[sequence], sequence);
    }

    // The batch-end flush must return the first four slots to the producer.
    for (std::uint32_t sequence = 8; sequence < 12; ++sequence) {
        ASSERT_TRUE(publisher->send(make_payload(0, sequence)));
    }
    EXPECT_EQ(publisher->send(make_payload(0, 12)).error(), salias::Error::BackPressured);

    std::array<std::uint32_t, 8> second_batch{};
    std::size_t second_count = 0;
    const std::size_t second_received = subscriber->poll<8>([&](const Payload& payload) noexcept {
      if (second_count >= second_batch.size()) {
        return;
        }
      second_batch[second_count++] = payload.sequence;
    });
    ASSERT_EQ(second_received, 8u);
    ASSERT_EQ(second_count, 8u);
    for (std::uint32_t sequence = 0; sequence < second_received; ++sequence) {
        EXPECT_EQ(second_batch[sequence], sequence + 4);
    }

    // A later poll observes the second batch-end flush and frees another slot.
    EXPECT_TRUE(publisher->send(make_payload(0, 12)));
    std::uint32_t last_sequence = 0;
    ASSERT_EQ(subscriber->poll<1>([&](const Payload& payload) noexcept { last_sequence = payload.sequence; }),
              1u);
    EXPECT_EQ(last_sequence, 12u);
    EXPECT_EQ(subscriber->poll<1>([](const Payload&) noexcept {}), 0u);
}

TEST(FixedChannelTest, PollFlushesDirtyLanesAndFanoutCursors) {
    using Mpsc = Fixed<salias::FixedTopology::Mpsc, PayloadSchema, 4, 2, 1>;
    auto mpsc = Mpsc::create(unique_name("poll-mpsc"));
    ASSERT_TRUE(mpsc);
    auto mpsc_first = mpsc->publisher(0);
    auto mpsc_second = mpsc->publisher(1);
    EXPECT_EQ(mpsc->publisher(2).error(), salias::Error::BadConfig);
    auto mpsc_consumer = mpsc->subscriber();
    ASSERT_TRUE(mpsc_first);
    ASSERT_TRUE(mpsc_second);
    ASSERT_TRUE(mpsc_consumer);

    for (std::uint32_t sequence = 0; sequence < Mpsc::capacity_slots(); ++sequence) {
        ASSERT_TRUE(mpsc_first->send(make_payload(0, sequence)));
        ASSERT_TRUE(mpsc_second->send(make_payload(1, sequence)));
    }
    std::array<Payload, 2 * Mpsc::capacity_slots()> mpsc_received{};
    std::size_t mpsc_count = 0;
    ASSERT_EQ(mpsc_consumer->poll<mpsc_received.size()>(
                                  [&](const Payload& payload) noexcept {
                                    if (mpsc_count < mpsc_received.size()) {
                                      mpsc_received[mpsc_count++] = payload;
        }
    }),
              mpsc_received.size());
    std::array<std::uint32_t, 2> expected{};
    for (std::size_t index = 0; index < mpsc_count; ++index) {
        const auto producer = mpsc_received[index].producer;
        ASSERT_LT(producer, expected.size());
        EXPECT_EQ(mpsc_received[index], make_payload(producer, expected[producer]++));
    }
    EXPECT_EQ(expected, (std::array<std::uint32_t, 2>{4, 4}));
    EXPECT_TRUE(mpsc_first->send(make_payload(0, 4)));
    EXPECT_TRUE(mpsc_second->send(make_payload(1, 4)));

    using Spmc = Fixed<salias::FixedTopology::Spmc, PayloadSchema, 4, 1, 2>;
    auto spmc = Spmc::create(unique_name("poll-spmc"));
    ASSERT_TRUE(spmc);
    EXPECT_EQ(spmc->subscriber(2).error(), salias::Error::BadConfig);
    auto spmc_publisher = spmc->publisher();
    auto spmc_first = spmc->subscriber(0);
    auto spmc_second = spmc->subscriber(1);
    ASSERT_TRUE(spmc_publisher);
    ASSERT_TRUE(spmc_first);
    ASSERT_TRUE(spmc_second);
    for (std::uint32_t sequence = 0; sequence < Spmc::capacity_slots(); ++sequence) {
        ASSERT_TRUE(spmc_publisher->send(make_payload(0, sequence)));
    }
    ASSERT_EQ(spmc_first->poll<4>([](const Payload&) noexcept {}), 4u);
    EXPECT_EQ(spmc_publisher->send(make_payload(0, 4)).error(), salias::Error::BackPressured);
    ASSERT_EQ(spmc_second->poll<4>([](const Payload&) noexcept {}), 4u);
    EXPECT_TRUE(spmc_publisher->send(make_payload(0, 4)));

    using Mpmc = Fixed<salias::FixedTopology::Mpmc, PayloadSchema, 4, 2, 2>;
    auto mpmc = Mpmc::create(unique_name("poll-mpmc"));
    ASSERT_TRUE(mpmc);
    auto mpmc_first = mpmc->publisher(0);
    auto mpmc_second = mpmc->publisher(1);
    auto mpmc_left = mpmc->subscriber(0);
    auto mpmc_right = mpmc->subscriber(1);
    ASSERT_TRUE(mpmc_first);
    ASSERT_TRUE(mpmc_second);
    ASSERT_TRUE(mpmc_left);
    ASSERT_TRUE(mpmc_right);
    for (std::uint32_t sequence = 0; sequence < Mpmc::capacity_slots(); ++sequence) {
        ASSERT_TRUE(mpmc_first->send(make_payload(0, sequence)));
        ASSERT_TRUE(mpmc_second->send(make_payload(1, sequence)));
    }
    ASSERT_EQ(mpmc_left->poll<8>([](const Payload&) noexcept {}), 8u);
    EXPECT_EQ(mpmc_first->send(make_payload(0, 4)).error(), salias::Error::BackPressured);
    EXPECT_EQ(mpmc_second->send(make_payload(1, 4)).error(), salias::Error::BackPressured);
    ASSERT_EQ(mpmc_right->poll<8>([](const Payload&) noexcept {}), 8u);
    EXPECT_TRUE(mpmc_first->send(make_payload(0, 4)));
    EXPECT_TRUE(mpmc_second->send(make_payload(1, 4)));
}

TEST(FixedChannelTest, SpmcFanoutUsesSlowestConsumerForBackpressure) {
    const std::string name = unique_name("spmc");
    using Channel = Fixed<salias::FixedTopology::Spmc, PayloadSchema, 4>;

    auto created = Channel::create(name);
    ASSERT_TRUE(created);
    auto publisher = created->publisher();
    auto first = created->subscriber(0);
    auto second = created->subscriber(1);
    ASSERT_TRUE(publisher);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);

    for (std::uint32_t sequence = 0; sequence < Channel::capacity_slots(); ++sequence) {
        ASSERT_TRUE(publisher->send(make_payload(0, sequence)));
    }
    EXPECT_EQ(publisher->send(make_payload(0, 4)).error(), salias::Error::BackPressured);

    for (std::uint32_t sequence = 0; sequence < Channel::capacity_slots(); ++sequence) {
        auto received = first->try_recv_copy();
        ASSERT_TRUE(received);
        ASSERT_TRUE(*received);
        EXPECT_EQ(**received, make_payload(0, sequence));
    }
    EXPECT_EQ(publisher->send(make_payload(0, 4)).error(), salias::Error::BackPressured);

    for (std::uint32_t sequence = 0; sequence < Channel::capacity_slots(); ++sequence) {
        auto received = second->try_recv_copy();
        ASSERT_TRUE(received);
        ASSERT_TRUE(*received);
        EXPECT_EQ(**received, make_payload(0, sequence));
    }
    EXPECT_TRUE(publisher->send(make_payload(0, 4)));
    EXPECT_TRUE(first->try_recv_copy().value());
    EXPECT_TRUE(second->try_recv_copy().value());
}

TEST(FixedChannelTest, MpscAndMpmcPreservePerProducerOrder) {
    const std::string mpsc_name = unique_name("mpsc");
    using Mpsc = Fixed<salias::FixedTopology::Mpsc, PayloadSchema, 8, 2, 1>;
    auto mpsc = Mpsc::create(mpsc_name);
    ASSERT_TRUE(mpsc);
    auto first = mpsc->publisher(0);
    auto second = mpsc->publisher(1);
    auto consumer = mpsc->subscriber();
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    ASSERT_TRUE(consumer);

    for (std::uint32_t sequence = 0; sequence < Mpsc::capacity_slots(); ++sequence) {
        ASSERT_TRUE(first->send(make_payload(0, sequence)));
        ASSERT_TRUE(second->send(make_payload(1, sequence)));
    }
    std::array<std::uint32_t, Mpsc::producer_count()> expected{};
    for (std::size_t index = 0; index < 2 * Mpsc::capacity_slots(); ++index) {
        auto received = consumer->try_recv_copy();
        ASSERT_TRUE(received);
        ASSERT_TRUE(*received);
        ASSERT_LT((*received)->producer, Mpsc::producer_count());
        EXPECT_EQ((*received)->sequence, expected[(*received)->producer]);
        EXPECT_EQ(**received, make_payload((*received)->producer, (*received)->sequence));
        ++expected[(*received)->producer];
    }

    const std::string mpmc_name = unique_name("mpmc");
    using Mpmc = Fixed<salias::FixedTopology::Mpmc, PayloadSchema, 8, 2, 2>;
    auto mpmc = Mpmc::create(mpmc_name);
    ASSERT_TRUE(mpmc);
    auto mpmc_first = mpmc->publisher(0);
    auto mpmc_second = mpmc->publisher(1);
    auto left = mpmc->subscriber(0);
    auto right = mpmc->subscriber(1);
    ASSERT_TRUE(mpmc_first);
    ASSERT_TRUE(mpmc_second);
    ASSERT_TRUE(left);
    ASSERT_TRUE(right);

    for (std::uint32_t sequence = 0; sequence < Mpmc::capacity_slots(); ++sequence) {
        ASSERT_TRUE(mpmc_first->send(make_payload(0, sequence)));
        ASSERT_TRUE(mpmc_second->send(make_payload(1, sequence)));
    }
    expected.fill(0);
    for (std::size_t index = 0; index < 2 * Mpmc::capacity_slots(); ++index) {
        auto received = left->try_recv_copy();
        ASSERT_TRUE(received);
        ASSERT_TRUE(*received);
        ASSERT_LT((*received)->producer, Mpmc::producer_count());
        EXPECT_EQ((*received)->sequence, expected[(*received)->producer]);
        ++expected[(*received)->producer];
    }
    expected.fill(0);
    for (std::size_t index = 0; index < 2 * Mpmc::capacity_slots(); ++index) {
        auto received = right->try_recv_copy();
        ASSERT_TRUE(received);
        ASSERT_TRUE(*received);
        ASSERT_LT((*received)->producer, Mpmc::producer_count());
        EXPECT_EQ((*received)->sequence, expected[(*received)->producer]);
        ++expected[(*received)->producer];
    }
}

TEST(FixedChannelTest, CrossProcessConnectPublishesEveryFixedPayload) {
    constexpr std::uint32_t kMessages = 20'000;
    const std::string name = unique_name("cross-process");
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 64>;

    auto created = Channel::create(name);
    ASSERT_TRUE(created);
    auto subscriber = created->subscriber();
    ASSERT_TRUE(subscriber);

    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        ::alarm(15);
        auto connected = Channel::connect(name);
        if (!connected) {
            ::_exit(10);
        }
        auto publisher = connected->publisher();
        if (!publisher) {
            ::_exit(11);
        }
        for (std::uint32_t sequence = 0; sequence < kMessages; ++sequence) {
            for (;;) {
                auto sent = publisher->send(make_payload(7, sequence));
                if (sent) {
                    break;
                }
                if (sent.error() != salias::Error::BackPressured) {
                    ::_exit(12);
                }
                ::sched_yield();
            }
        }
        ::_exit(0);
    }

    for (std::uint32_t sequence = 0; sequence < kMessages; ++sequence) {
        for (;;) {
            auto received = subscriber->try_recv_copy();
            ASSERT_TRUE(received);
            if (*received) {
                EXPECT_EQ(**received, make_payload(7, sequence));
                break;
            }
            ::sched_yield();
        }
    }

    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST(FixedChannelTest, InvalidNamesAreRejectedWithoutCreatingSegments) {
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;
    for (const std::string_view name :
         {std::string_view{}, std::string_view{"bad/name"}, std::string_view{"bad name"}}) {
        auto created = Channel::create(name);
        ASSERT_FALSE(created);
        EXPECT_EQ(created.error(), salias::Error::BadConfig);
    }
}

TEST(FixedChannelTest, CreatorDestructionReleasesBothNamedSegments) {
    const std::string name = unique_name("lifecycle");
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;
    {
        auto created = Channel::create(name);
        ASSERT_TRUE(created);
        auto publisher = created->publisher();
        auto subscriber = created->subscriber();
        ASSERT_TRUE(publisher);
        ASSERT_TRUE(subscriber);
        ASSERT_TRUE(publisher->send(make_payload(1, 1)));
        EXPECT_TRUE(subscriber->try_recv_copy().value());
    }

    auto recreated = Channel::create(name);
    ASSERT_TRUE(recreated) << static_cast<int>(recreated.error());
}

}  // namespace

TEST(FixedChannelTest, ChildDestructionLeavesParentNamesIntact) {
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 8>;
    const auto name = unique_name("fork-owner");
    auto owner = Channel::create(name);
    ASSERT_TRUE(owner);
    auto child = ::fork();
    ASSERT_NE(child, -1);
    if (child == 0) {
        owner = std::unexpected(salias::Error::BadConfig);
        ::_exit(0);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    auto peer = Channel::connect(name);
    ASSERT_TRUE(peer);
    auto pub = peer->publisher().value();
    auto sub = owner->subscriber().value();
    ASSERT_TRUE(pub.send(make_payload(0, 11)));
    ASSERT_EQ(sub.try_recv_copy().value().value(), make_payload(0, 11));
}

TEST(FixedChannelTest, OneParticipantOmitsItsIndexEvenOnMultiLaneRings) {
    auto check = []<class C>() {
        auto channel = C::create(unique_name("single-index")).value();
        auto pub = channel.publisher().value();
        auto sub = channel.subscriber().value();
        ASSERT_TRUE(pub.send(make_payload(0, 7)));
        EXPECT_EQ(sub.try_recv_copy().value().value(), make_payload(0, 7));
    };
    check.template operator()<Fixed<salias::FixedTopology::Mpsc, PayloadSchema, 8, 1, 1>>();
    check.template operator()<Fixed<salias::FixedTopology::Spmc, PayloadSchema, 8, 1, 1>>();
    check.template operator()<Fixed<salias::FixedTopology::Mpmc, PayloadSchema, 8, 1, 1>>();
}

TEST(FixedChannelTest, MovedReaderKeepsPendingMessagesAfterChannelDestruction) {
    using Channel = Fixed<salias::FixedTopology::Mpmc, PayloadSchema, 8>;
    auto channel = Channel::create(unique_name("reader-lifetime"));
    ASSERT_TRUE(channel);
    auto sub = channel->subscriber(0).value();
    {
        auto pub = channel->publisher(1).value();
        ASSERT_TRUE(pub.send(make_payload(1, 0)));
        EXPECT_EQ(sub.poll([](const Payload&) noexcept {}), 1u);
        ASSERT_TRUE(pub.send(make_payload(1, 1)));
    }
    auto moved = std::move(sub);
    EXPECT_EQ(sub.poll([](const Payload&) noexcept {}), 0u);
    EXPECT_EQ(sub.try_recv_copy().error(), salias::Error::BadConfig);
    channel = std::unexpected(salias::Error::BadConfig);
    const auto received = moved.try_recv_copy();
    ASSERT_TRUE(received && *received);
    EXPECT_EQ(**received, make_payload(1, 1));
    EXPECT_EQ(moved.poll([](const Payload&) noexcept {}), 0u);
}

TEST(FixedChannelTest, SubmittedClaimDropsItsMappingAndFollowsPublisherMoves) {
    using Channel = Fixed<salias::FixedTopology::Mpsc, PayloadSchema, 8>;
    const auto name = unique_name("fixed-claim-move");
    auto prepare = [&]() {
        auto channel = Channel::create(name).value();
        auto reader = channel.subscriber().value();
        auto first = channel.publisher(0).value();
        auto second = channel.publisher(1).value();
        auto claim = first.try_claim().value();
        auto other = second.try_claim().value();
        const auto body = make_payload(0, 99);
        const auto second_body = make_payload(1, 88);
        std::memcpy(claim.payload().data(), &body, sizeof(body));
        std::memcpy(other.payload().data(), &second_body, sizeof(second_body));
        auto moved = std::move(first);
        EXPECT_EQ(first.commit(std::move(claim)).error(), salias::Error::BadConfig);
        EXPECT_EQ(second.commit(std::move(claim)).error(), salias::Error::BadConfig);
        EXPECT_FALSE(reader.try_recv_copy().value());
        EXPECT_TRUE(moved.commit(std::move(claim)));
        EXPECT_TRUE(claim.payload().empty());
        EXPECT_TRUE(second.commit(std::move(other)));
        EXPECT_EQ(reader.try_recv_copy().value().value(), body);
        EXPECT_EQ(reader.try_recv_copy().value().value(), second_body);
        return claim;
    };
    auto spent = prepare();
    EXPECT_TRUE(spent.payload().empty());
    // 已经提交的句柄可能仍由调用者保存，不应延长具名通道的占用期。
    EXPECT_TRUE(Channel::create(name));
}

TEST(FixedChannelTest, PollKeepsTheCurrentSlotUntilTheCallbackReturns) {
    using Channel = Fixed<salias::FixedTopology::Spsc, PayloadSchema, 2>;
    auto channel = Channel::create(unique_name("poll-boundary")).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    ASSERT_TRUE(pub.send(make_payload(0, 0)));
    ASSERT_TRUE(pub.send(make_payload(0, 1)));
    auto check = [&](const Payload& value) noexcept {
        EXPECT_EQ(value, make_payload(0, 0));
        // 不允许在回调内再次消费同一端点，否则可能提前归还整个块。
        auto nested = sub.try_recv_copy();
        ASSERT_FALSE(nested);
        EXPECT_EQ(nested.error(), salias::Error::BadConfig);
        EXPECT_EQ(sub.poll([](const Payload&) noexcept {}), 0u);
        auto full = pub.send(make_payload(0, 2));
        ASSERT_FALSE(full);
        EXPECT_EQ(full.error(), salias::Error::BackPressured);
    };
    EXPECT_EQ(sub.poll<1>(check), 1u);
    ASSERT_TRUE(pub.send(make_payload(0, 2)));
    EXPECT_EQ(sub.try_recv_copy().value().value(), make_payload(0, 1));
    EXPECT_EQ(sub.try_recv_copy().value().value(), make_payload(0, 2));
}
