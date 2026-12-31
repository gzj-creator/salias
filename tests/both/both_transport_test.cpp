#include "salias/salias.hpp"
#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"

#include <gtest/gtest.h>

#include <poll.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct Order24 {
    std::uint64_t seq = 0;
    std::uint64_t price = 0;
    std::uint32_t qty = 0;
    std::uint32_t side = 0;
};
using Order24Schema = salias::Schema<Order24, 0x424F54483234ULL, 1>;

std::string unique_shm_name(const char* prefix) {
    static std::atomic<std::uint64_t> counter{0};
    return std::string(prefix) + "-" + std::to_string(static_cast<unsigned long>(::getpid())) + "-" +
           std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
}

using RawBoth =
    salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Both>;
using RawUdp =
    salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Udp>;

// UDP 环会按平台页大小向上取整。
const auto kWindow = std::max<std::size_t>(16384, ::getpagesize());

template <class Bridge>
salias::Result<bool> drive_handshake(Bridge& bridge) {
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    do {
        (void)bridge.progress();
        auto status = bridge.bridge_status();
        if (!status || *status) return status;
        std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

template <salias::Mode M>
void check_local_reader() {
    using Both = salias::Channel<M, salias::RawPayloadSchema, salias::Transport::Both>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-local-slot");
    cfg.shm.publication_window_messages = 1;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.udp.channel_id = 2040;
    auto rx = RawUdp::create(cfg.udp).value();
    auto remote = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    auto ch = Both::create(cfg).value();
    auto ipc = salias::Channel<M>::connect(cfg.shm.name).value();
    auto pub = ipc.publisher().value();
    auto local = ch.subscriber().value();
    auto extra = ipc.subscriber();
    ASSERT_FALSE(extra);
    EXPECT_EQ(extra.error(), salias::Error::NoSubscriberSlots);
    ASSERT_TRUE(remote.wait_ready(1s));
    ASSERT_TRUE(pub.send(42));
    ASSERT_TRUE(drive_handshake(ch).value());
    EXPECT_FALSE(pub.send(43));
    EXPECT_EQ(local.template try_recv_copy<int>().value(), 42);
    ASSERT_TRUE(pub.send(43));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    std::optional<int> received;
    while (!received && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
        received = remote.try_recv_copy<int>().value();
    }
    EXPECT_EQ(received, 42);
}

TEST(BothTransportTest, TypedTtlSurvivesBothDirections) {
    using Both = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
    using Udp = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    salias::BothConfig cfg;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.udp.channel_id = 2060;
    cfg.shm.name = unique_shm_name("typed-ttl-out");
    auto rx = Udp::create(cfg.udp).value();
    auto remote = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    auto out = Both::create(cfg).value();
    auto pub = out.publisher().value();
    ASSERT_TRUE(remote.wait_ready(1s));
    ASSERT_TRUE(drive_handshake(out).value());
    ASSERT_TRUE(pub.send_for(Order24{.seq = 1}, 40ms));
    auto claim = pub.try_claim_for(40ms).value();
    const Order24 claimed{.seq = 3};
    std::memcpy(claim.payload().data(), &claimed, sizeof(claimed));
    ASSERT_TRUE(pub.commit(std::move(claim)));
    ASSERT_TRUE(out.progress());
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (remote.next_timeout() != 0ns && std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(remote.progress());
    }
    ASSERT_EQ(remote.next_timeout(), 0ns);
    cfg.udp.peer = {};
    cfg.shm.name = unique_shm_name("typed-ttl-in");
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    auto in = Both::create(cfg).value();
    auto local = in.subscriber().value();
    cfg.udp.peer = in.local_endpoint();
    auto writer = Udp::connect(cfg.udp).value().publisher().value();
    ASSERT_TRUE(drive_handshake(in).value());
    ASSERT_TRUE(writer.wait_ready(1s));
    ASSERT_TRUE(writer.send_for(Order24{.seq = 2}, 40ms));
    ASSERT_TRUE(writer.progress());
    const auto ingress_deadline = std::chrono::steady_clock::now() + 1s;
    while (!in.forwarded_messages() && std::chrono::steady_clock::now() < ingress_deadline) {
        (void)in.progress();
    }
    ASSERT_EQ(in.forwarded_messages(), 1u);
    std::this_thread::sleep_for(60ms);
    EXPECT_FALSE(remote.try_recv_copy().value());
    EXPECT_FALSE(local.try_recv_copy().value());
    EXPECT_EQ(remote.expired_messages(), 2u);
    EXPECT_EQ(local.expired_messages(), 1u);
}

TEST(BothTransportTest, StrictTypedBudgetIncludesDeadlineForBuiltInAndAttachedBridges) {
    using Both = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
    using Ipc = salias::Channel<salias::Mode::FifoSpsc, Order24Schema>;
    salias::BothConfig cfg;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.udp.channel_id = 2061;
    cfg.shm.name = unique_shm_name("typed-budget");
    cfg.shm.publication_window = sizeof(Order24) + 8;
    for (auto dir : {salias::BridgeDirection::LocalToRemote, salias::BridgeDirection::RemoteToLocal}) {
        cfg.direction = dir;
        auto ch = Both::create(cfg);
        ASSERT_FALSE(ch);
        EXPECT_EQ(ch.error(), salias::Error::BadConfig);
    }
    auto ipc = Ipc::create(cfg.shm).value();
    salias::BridgeConfig bridge_cfg{};
    bridge_cfg.udp = cfg.udp;
    bridge_cfg.drive_mode = cfg.drive_mode;
    bridge_cfg.direction = salias::BridgeDirection::LocalToRemote;
    EXPECT_FALSE((salias::ChannelBridge::attach<salias::Mode::FifoSpsc, Order24Schema>(
        cfg.shm.name, bridge_cfg)));
    bridge_cfg.direction = salias::BridgeDirection::RemoteToLocal;
    EXPECT_FALSE((salias::ChannelBridge::attach<salias::Mode::FifoSpsc, Order24Schema>(
        cfg.shm.name, bridge_cfg)));
}

TEST(BothTransportTest, DedicatedStopReleasesSocketAndShmWriterWhileReaderSurvives) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("reader-survives");
    cfg.udp.channel_id = 2062;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    auto reader = [&] {
        auto ch = RawBoth::create(cfg).value();
        cfg.udp.local = ch.local_endpoint();
        return ch.subscriber().value();
    }();
    auto stopped = reader.recv_copy<int>();
    ASSERT_FALSE(stopped);
    EXPECT_EQ(stopped.error(), salias::Error::SessionLost);
    EXPECT_TRUE(salias::udp::UdpSocket::open_unicast(cfg.udp.local));
    auto ipc = salias::Channel<salias::Mode::FifoSpsc>::connect(cfg.shm.name).value();
    EXPECT_TRUE(ipc.publisher());
}

TEST(BothTransportTest, BufferedFramesRequestImmediateProgressUntilShmBackpressure) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("buffered-timeout");
    cfg.udp.channel_id = 2063;
    cfg.shm.publication_window_messages = 64;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto ch = RawBoth::create(cfg).value();
    auto sub = ch.subscriber().value();
    cfg.udp.peer = ch.local_endpoint();
    auto pub = RawUdp::connect(cfg.udp).value().publisher().value();
    ASSERT_TRUE(drive_handshake(ch).value());
    ASSERT_TRUE(pub.wait_ready(1s));
    for (int i = 0; i < 128; ++i) ASSERT_TRUE(pub.send(i));
    ASSERT_TRUE(pub.progress());
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (!ch.forwarded_messages() && std::chrono::steady_clock::now() < deadline) (void)ch.progress();
    ASSERT_EQ(ch.forwarded_messages(), 64u);
    EXPECT_EQ(ch.next_timeout(), 0ns);
    EXPECT_FALSE(ch.progress());
    EXPECT_GT(ch.next_timeout(), 0ns);
    EXPECT_EQ(sub.poll<64>([](const salias::Message&) noexcept {}), 64u);
    ASSERT_TRUE(ch.progress());
    EXPECT_EQ(ch.forwarded_messages(), 128u);
}

TEST(BothTransportTest, MultipleEgressHostsKeepLaneIdsAndReportTerminalRestart) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("two-host-in");
    cfg.udp.channel_id = 2064;
    cfg.udp.num_producers = 2;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto in = RawBoth::create(cfg).value();
    auto sub = in.subscriber().value();
    cfg.direction = salias::BridgeDirection::LocalToRemote;
    cfg.udp.peer = in.local_endpoint();
    auto host = [&](std::uint16_t lane) {
        cfg.shm.name = unique_shm_name("two-host-out");
        cfg.udp.producer_id = lane;
        return RawBoth::create(cfg).value();
    };
    auto a = host(0);
    auto b = host(1);
    ASSERT_TRUE(a.publisher().value().send(1u));
    ASSERT_TRUE(b.publisher().value().send(2u));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    unsigned mask = 0;
    while (mask != 3 && std::chrono::steady_clock::now() < deadline) {
        (void)a.progress();
        (void)b.progress();
        if (auto value = sub.try_recv_copy<unsigned>().value()) mask |= *value;
    }
    ASSERT_EQ(mask, 3u);
    auto new_a = host(0);
    auto new_b = host(1);
    const auto limit = std::chrono::steady_clock::now() + 1s;
    while (in.bridge_status() && std::chrono::steady_clock::now() < limit) {
        (void)new_a.progress();
        (void)new_b.progress();
        (void)in.progress();
    }
    auto status = in.bridge_status();
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::SessionLost);
    auto stopped = sub.recv_copy<int>();
    ASSERT_FALSE(stopped);
    EXPECT_EQ(stopped.error(), salias::Error::SessionLost);
}

TEST(BothTransportTest, SingleReaderModesKeepTheirLocalSlot) {
    check_local_reader<salias::Mode::FifoSpsc>();
    check_local_reader<salias::Mode::FifoMpsc>();
    check_local_reader<salias::Mode::OrderedMpsc>();
}

TEST(BothTransportTest, ConcurrentInlineReadersShareOneIngress) {
    using Fan = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Both>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("inline-fan");
    cfg.shm.num_consumers = 2;
    cfg.udp.channel_id = 2050;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto ch = Fan::create(cfg).value();
    auto first = ch.subscriber().value();
    auto second = ch.subscriber().value();
    cfg.udp.peer = ch.local_endpoint();
    auto pub = RawUdp::connect(cfg.udp).value().publisher().value();
    constexpr int count = 128;
    for (int i = 0; i < count; ++i) ASSERT_TRUE(pub.send(i));
    ASSERT_TRUE(pub.progress());
    std::barrier start(2);
    auto receive = [&](auto& sub) {
        int received = 0;
        start.arrive_and_wait();
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (received < count && std::chrono::steady_clock::now() < deadline) {
            (void)sub.next_timeout();
            sub.poll([&](const salias::Message& msg) noexcept {
              EXPECT_EQ(salias::detail::copy_from_bytes<int>(msg.payload), received);
              ++received;
            });
        }
        EXPECT_EQ(received, count);
    };
    std::jthread reader([&] { receive(first); });
    receive(second);
    reader.join();
    EXPECT_EQ(ch.forwarded_messages(), static_cast<std::uint64_t>(count));
}

TEST(BothTransportTest, DedicatedFailureEndsBlockingReceives) {
    using Typed = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
    using Out = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("dedicated-error");
    cfg.udp.channel_id = 2051;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    auto ch = RawBoth::create(cfg).value();
    auto sub = ch.subscriber().value();
    cfg.udp.peer = ch.local_endpoint();
    std::jthread reject([&] {
      std::this_thread::sleep_for(5ms);
      auto pub = Out::connect(cfg.udp).value().publisher().value();
      (void)pub.wait_ready(1s);
    });
    auto result = sub.recv_copy<int>();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), salias::Error::SchemaMismatch);
    EXPECT_TRUE(sub.recv().payload.empty());
    EXPECT_FALSE(sub.progress());
    reject.join();

    cfg.udp.peer = {};
    cfg.shm.name = unique_shm_name("dedicated-typed-error");
    auto typed = Typed::create(cfg).value();
    auto reader = typed.subscriber().value();
    cfg.udp.peer = typed.local_endpoint();
    auto pub = RawUdp::connect(cfg.udp).value().publisher().value();
    auto failed = reader.recv_copy();
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), salias::Error::SchemaMismatch);
}

TEST(BothTransportTest, EgressIsAdditionalToAllLocalReaderSlots) {
    using Fan = salias::Channel<salias::Mode::OrderedMpmc, salias::RawPayloadSchema,
                                salias::Transport::Both>;
    using Local = salias::Channel<salias::Mode::OrderedMpmc>;
    for (unsigned count : {2u, 8u}) {
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("all-local");
        cfg.shm.capacity = 64u << 10;
        cfg.shm.num_producers = 16;
        cfg.shm.num_consumers = count;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        cfg.udp.channel_id = 2052;
        auto rx = RawUdp::create(cfg.udp).value();
        auto remote = rx.subscriber().value();
        cfg.udp.peer = rx.local_endpoint();
        auto ch = Fan::create(cfg).value();
        auto ipc = Local::connect(cfg.shm.name).value();
        EXPECT_EQ(ch.connected_consumer_count(), 0u);
        auto local = ch.subscriber().value();
        std::vector<salias::Subscriber<salias::Mode::OrderedMpmc>> others;
        for (unsigned i = 1; i < count; ++i) others.push_back(ipc.subscriber().value());
        EXPECT_EQ(ipc.connected_consumer_count(), count);
        EXPECT_EQ(ch.connected_consumer_count(), count);
        EXPECT_FALSE(ch.subscriber());
        ASSERT_TRUE(remote.wait_ready(1s));
        // 覆盖控制段末尾的第 16 个发布者与第 9 个读游标。
        std::vector<salias::Publisher<salias::Mode::OrderedMpmc>> writers;
        for (unsigned i = 0; i < cfg.shm.num_producers; ++i) {
            writers.push_back(ipc.publisher().value());
        }
        ASSERT_TRUE(writers.back().send(55));
        ASSERT_TRUE(drive_handshake(ch).value());
        EXPECT_EQ(ch.forwarded_messages(), 1u);
        EXPECT_EQ(local.try_recv_copy<int>().value(), 55);
        for (auto& reader : others) EXPECT_EQ(reader.try_recv_copy<int>().value(), 55);
    }
}

TEST(BothTransportTest, FixedEgressUsesConfiguredProducerId) {
    using Host = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                      salias::Transport::Both>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("fixed-host-in");
    cfg.udp.channel_id = 2065;
    cfg.udp.num_producers = 2;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto in = Host::create(cfg).value();
    auto sub = in.subscriber().value();
    cfg.udp.peer = in.local_endpoint();
    cfg.direction = salias::BridgeDirection::LocalToRemote;
    cfg.shm.name = unique_shm_name("fixed-host-a");
    auto a = Host::create(cfg).value();
    cfg.shm.name = unique_shm_name("fixed-host-b");
    cfg.udp.producer_id = 1;
    auto b = Host::create(cfg).value();
    ASSERT_TRUE(a.publisher().value().send(Order24{.seq = 1}));
    ASSERT_TRUE(b.publisher().value().send(Order24{.seq = 2}));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    std::uint64_t mask = 0;
    while (mask != 3 && std::chrono::steady_clock::now() < deadline) {
        (void)a.progress();
        (void)b.progress();
        (void)in.progress();
        if (auto value = sub.try_recv_copy().value()) mask |= value->seq;
    }
    EXPECT_EQ(mask, 3u);
}

TEST(BothTransportTest, InlineEgressTimeoutSeesExternalShmWritesAndBatchRemainder) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("inline-egress");
    cfg.udp.channel_id = 2078;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto remote = RawUdp::create(cfg.udp).value().subscriber().value();
    cfg.udp.peer = remote.local_endpoint();
    auto ch = RawBoth::create(cfg).value();
    auto ipc = salias::Channel<salias::Mode::FifoSpsc>::connect(cfg.shm.name).value();
    auto pub = ipc.publisher().value();
    ASSERT_TRUE(remote.wait_ready(1s));
    ASSERT_TRUE(drive_handshake(ch).value());
    EXPECT_GT(ch.next_timeout(), 0ns);
    for (int i = 0; i < 65; ++i) ASSERT_TRUE(pub.send(i));
    EXPECT_EQ(ch.next_timeout(), 0ns);
    ASSERT_TRUE(ch.progress());
    ASSERT_EQ(ch.forwarded_messages(), 64u);
    EXPECT_EQ(ch.next_timeout(), 0ns);
    ASSERT_TRUE(ch.progress());
    EXPECT_EQ(ch.forwarded_messages(), 65u);
}

TEST(BothTransportTest, FixedEgressRetriesFullWindowWithinFiftyMicroseconds) {
    using Both = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                      salias::Transport::Both>;
    using Remote = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                        salias::Transport::Udp>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("fixed-egress-full");
    cfg.udp.channel_id = 2066;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto sub = Remote::create(cfg.udp).value().subscriber().value();
    cfg.udp.peer = sub.local_endpoint();
    auto ch = Both::create(cfg).value();
    auto pub = ch.publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(drive_handshake(ch).value());
    for (unsigned i = 0; i < 8; ++i) ASSERT_TRUE(pub.send(Order24{.seq = i}));
    EXPECT_EQ(ch.next_timeout(), 0ns);
    EXPECT_EQ(ch.next_timeout(), 0ns);
    ASSERT_TRUE(ch.progress());
    ASSERT_TRUE(pub.send(Order24{.seq = 8}));
    EXPECT_FALSE(ch.progress());
    EXPECT_EQ(ch.forwarded_messages(), 8u);
    EXPECT_GT(ch.next_timeout(), 0ns);
    EXPECT_LE(ch.next_timeout(), 50us);
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    unsigned received = 0;
    while (received < 9 && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
        if (auto msg = sub.try_recv_copy().value()) EXPECT_EQ(msg->seq, received++);
    }
    EXPECT_EQ(received, 9u);
    EXPECT_EQ(ch.dropped_remote_messages(), 0u);
}

TEST(BothTransportTest, StrictIngressDrainsFirstBatchBeforeReportingRestart) {
    using FixedIn = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                         salias::Transport::Both>;
    using FixedOut = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                          salias::Transport::Udp>;
    auto check = []<class In, class Out>() {
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("first-batch-restart");
        cfg.udp.channel_id = 2093;
        cfg.direction = salias::BridgeDirection::RemoteToLocal;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        auto in = In::create(cfg).value();
        auto sub = in.subscriber().value();
        cfg.udp.peer = in.local_endpoint();
        auto first = Out::connect(cfg.udp).value().publisher().value();
        ASSERT_TRUE(first.send(Order24{.seq = 4242}));
        ASSERT_TRUE(first.progress());
        // 首次驱动入站桥前就让旧会话的数据和新会话的 HELLO 同时排队。
        auto restarted = Out::connect(cfg.udp).value().publisher().value();
        ASSERT_TRUE(restarted.progress());
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (in.bridge_status() && std::chrono::steady_clock::now() < deadline) {
            (void)in.progress();
        }
        ASSERT_FALSE(in.bridge_status());
        EXPECT_EQ(in.bridge_status().error(), salias::Error::SessionLost);
        ASSERT_EQ(in.forwarded_messages(), 1u);
        if constexpr (std::same_as<In, RawBoth>) {
            EXPECT_EQ(sub.template recv_copy<Order24>().value().seq, 4242u);
            EXPECT_EQ(sub.template recv_copy<Order24>().error(), salias::Error::SessionLost);
        } else {
            auto tail = sub.try_recv_copy().value();
            ASSERT_TRUE(tail);
            EXPECT_EQ(tail->seq, 4242u);
            EXPECT_FALSE(sub.try_recv_copy().value());
        }
    };
    check.operator()<RawBoth, RawUdp>();
    check.operator()<FixedIn, FixedOut>();
}

TEST(BothTransportTest, FixedIngressDrainsBothLanesAndRetriesFullShm) {
    using In = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                    salias::Transport::Both>;
    using Out = salias::FixedChannel<salias::FixedTopology::Mpsc, Order24Schema, 8, 2, 1,
                                     salias::Transport::Udp>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("fixed-lanes");
    cfg.udp.channel_id = 2053;
    cfg.udp.num_producers = 2;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto ch = In::create(cfg).value();
    auto sub = ch.subscriber().value();
    cfg.udp.peer = ch.local_endpoint();
    auto tx = Out::connect(cfg.udp).value();
    auto first = tx.publisher(0).value();
    auto second = tx.publisher(1).value();
    for (unsigned i = 0; i < 8; ++i) {
        ASSERT_TRUE(first.send(Order24{.seq = i}));
        ASSERT_TRUE(second.send(Order24{.seq = i, .side = 1}));
    }
    ASSERT_TRUE(first.progress());
    ASSERT_TRUE(second.progress());
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (ch.forwarded_messages() < 8 && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
    }
    EXPECT_FALSE(ch.progress());
    std::array<unsigned, 2> counts{};
    while (counts[0] + counts[1] < 16 && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
        auto msg = sub.try_recv_copy().value();
        if (!msg) continue;
        ASSERT_LT(msg->side, counts.size());
        EXPECT_EQ(msg->seq, counts[msg->side]++);
    }
    EXPECT_EQ(counts[0], 8u);
    EXPECT_EQ(counts[1], 8u);
    EXPECT_EQ(ch.dropped_remote_messages(), 0u);
}

TEST(BothTransportTest, FixedReservedIndicesAreSharedWithIpc) {
    using Both = salias::FixedChannel<salias::FixedTopology::Mpmc, Order24Schema, 64, 2, 2,
                                      salias::Transport::Both>;
    using Ipc = salias::FixedChannel<salias::FixedTopology::Mpmc, Order24Schema, 64, 2, 2>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-index");
    cfg.udp.channel_id = 2041;
    cfg.drive_mode = salias::BothDriveMode::ExternalBridge;
    auto unsupported = Both::create(cfg);
    ASSERT_FALSE(unsupported);
    EXPECT_EQ(unsupported.error(), salias::Error::BadConfig);
    cfg.drive_mode = salias::BothDriveMode::Inline;
    for (auto dir : {salias::BridgeDirection::LocalToRemote, salias::BridgeDirection::RemoteToLocal}) {
        cfg.direction = dir;
        auto ch = Both::create(cfg).value();
        auto ipc = Ipc::connect(cfg.shm.name).value();
        if (dir == salias::BridgeDirection::RemoteToLocal) {
            auto ch_slot = ch.publisher(0);
            ASSERT_FALSE(ch_slot);
            EXPECT_EQ(ch_slot.error(), salias::Error::NoPublisherSlots);
            auto ipc_slot = ipc.publisher(0);
            ASSERT_FALSE(ipc_slot);
            EXPECT_EQ(ipc_slot.error(), salias::Error::NoPublisherSlots);
            EXPECT_TRUE(ipc.publisher(1));
        } else {
            auto ch_slot = ch.subscriber(1);
            ASSERT_FALSE(ch_slot);
            EXPECT_EQ(ch_slot.error(), salias::Error::NoSubscriberSlots);
            auto ipc_slot = ipc.subscriber(1);
            ASSERT_FALSE(ipc_slot);
            EXPECT_EQ(ipc_slot.error(), salias::Error::NoSubscriberSlots);
            EXPECT_TRUE(ipc.subscriber(0));
        }
    }
}

TEST(BothTransportTest, ScopedIpcAndIngressRejectConflictingReopens) {
    using Ipc = salias::Channel<salias::Mode::FifoSpsc>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("scoped-ingress");
    cfg.udp.channel_id = 2043;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    const auto conflict = salias::unexpected(salias::Error::BadConfig);
    {
        auto ipc = Ipc::create(cfg.shm).value();
        EXPECT_EQ(RawBoth::open_or_create(cfg), conflict);
        EXPECT_TRUE(Ipc::open_or_create(cfg.shm));
        EXPECT_TRUE(ipc.publisher());
    }
    {
        auto ingress = RawBoth::create(cfg);
        ASSERT_TRUE(ingress);
        EXPECT_EQ(Ipc::open_or_create(cfg.shm), conflict);
        EXPECT_TRUE(Ipc::connect(cfg.shm.name).value().subscriber());
    }
}

TEST(BothTransportTest, PersistentBridgeReopensWithOriginalLocalSubscriber) {
    using Both = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
    using Ipc = salias::Channel<salias::Mode::FifoSpsc, Order24Schema>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-persistent");
    cfg.shm.shm_options.lifetime = salias::ShmLifetime::Persistent;
    cfg.drive_mode = salias::BothDriveMode::ExternalBridge;
    ASSERT_TRUE(Both::create(cfg));
    auto sub = Ipc::connect(cfg.shm.name).value().subscriber().value();
    for (std::uint64_t seq = 1; seq <= 3; ++seq) {
        auto ch = Both::open_or_create(cfg).value();
        EXPECT_EQ(ch.connected_consumer_count(), 1u);
        auto pub = ch.publisher().value();
        ASSERT_TRUE(pub.send(Order24{seq}));
        EXPECT_EQ(sub.try_recv_copy().value().value().seq, seq);
    }
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    EXPECT_EQ(Both::open_or_create(cfg).error(), salias::Error::BadConfig);
    ASSERT_TRUE(Both::unlink(cfg.shm.name));
    EXPECT_FALSE(sub.alive());
}

TEST(BothTransportTest, PersistentFixedBridgeOwnsReservedIndexUntilShutdown) {
    using Both = salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 8, 1, 2,
                                      salias::Transport::Both>;
    using Ipc = salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 8, 1, 2>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("fixed-persistent");
    cfg.shm.shm_options.lifetime = salias::ShmLifetime::Persistent;
    cfg.udp.channel_id = 2041;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    ASSERT_TRUE(Both::create(cfg));
    auto ipc = Ipc::connect(cfg.shm.name).value();
    auto sub = ipc.subscriber(0).value();
    EXPECT_EQ(ipc.subscriber(1).error(), salias::Error::NoSubscriberSlots);
    for (std::uint64_t seq = 0; seq < 2; ++seq) {
        auto ch = Both::open_or_create(cfg).value();
        EXPECT_EQ(Both::open_or_create(cfg).error(), salias::Error::NoSubscriberSlots);
        ASSERT_TRUE(ch.publisher().value().send(Order24{seq}));
        EXPECT_EQ(sub.try_recv_copy().value().value().seq, seq);
    }
    ASSERT_TRUE(Both::unlink(cfg.shm.name));
    EXPECT_FALSE(ipc.alive());
}

TEST(BothTransportTest, FailedPersistenceStartupRollsBackOnlyNewSharedMemory) {
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                      salias::Transport::Both>;
    auto check = []<class Both>() {
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("both-start-fail");
        cfg.shm.shm_options.lifetime = salias::ShmLifetime::Persistent;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        cfg.direction = salias::BridgeDirection::RemoteToLocal;
        cfg.udp.num_producers = 0;
        ASSERT_FALSE(Both::open_or_create(cfg));
        cfg.udp.num_producers = 1;
        cfg.udp.channel_id = 2042;
        ASSERT_TRUE(Both::create(cfg));
        cfg.udp.num_producers = 0;
        ASSERT_FALSE(Both::open_or_create(cfg));
        cfg.udp.num_producers = 1;
        EXPECT_EQ(Both::create(cfg).error(), salias::Error::AlreadyExists);
        ASSERT_TRUE(Both::open_or_create(cfg));
        ASSERT_TRUE(Both::unlink(cfg.shm.name));
    };
    check.template operator()<RawBoth>();
    check.template operator()<Fixed>();
}

TEST(BothTransportTest, BlockingInlineIngressDrivesItsOwnBridge) {
    // 子进程超时由 SIGALRM 终止，防止回归后阻塞整个测试套件。
    const auto pid = ::fork();
    ASSERT_GE(pid, 0);
    if (!pid) {
        ::alarm(3);
        const auto exercise = [] {
            salias::BothConfig cfg;
            cfg.shm.name = unique_shm_name("blocking-inline");
            cfg.drive_mode = salias::BothDriveMode::Inline;
            cfg.direction = salias::BridgeDirection::RemoteToLocal;
            cfg.udp.channel_id = 2042;
            auto ch = RawBoth::create(cfg).value();
            auto sub = ch.subscriber().value();
            cfg.udp.peer = ch.local_endpoint();
            auto pub = RawUdp::connect(cfg.udp).value().publisher().value();
            if (!pub.send(41) || !pub.progress() || sub.recv_copy<int>().value() != 41) return 1;
            if (!pub.send(42) || !pub.progress()) return 2;
            auto msg = sub.recv();
            if (msg.payload.size() != sizeof(int) || salias::detail::copy_from_bytes<int>(msg.payload) != 42)
              return 3;
            sub.release(msg);
            cfg.shm.name = unique_shm_name("blocking-typed");
            cfg.udp.peer = {};
            using In = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
            using Out = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
            auto typed = In::create(cfg).value();
            auto reader = typed.subscriber().value();
            cfg.udp.peer = typed.local_endpoint();
            auto writer = Out::connect(cfg.udp).value().publisher().value();
            if (!writer.send(Order24{.seq = 43}) || !writer.progress()) return 4;
            if (reader.recv_copy().value().seq != 43) return 5;
            return 0;
        };
        _exit(exercise());
    }
    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST(BothTransportTest, StrictEgressValidatesPublishedFrameBudgetBeforeReadingShm) {
    for (bool limit_window : {false, true}) {
        SCOPED_TRACE(limit_window);
        salias::BothConfig cfg;
        cfg.udp.channel_id = 2020;
        cfg.udp.ring_bytes = kWindow;
        cfg.udp.enable_crc32c = true;
        auto rx = RawUdp::create(cfg.udp).value();
        auto sub = rx.subscriber().value();
        cfg.shm.name = unique_shm_name("both-peer-window");
        cfg.shm.capacity = 4 * kWindow;
        cfg.shm.publication_window = limit_window ? kWindow : 0;
        cfg.udp.ring_bytes = 4 * kWindow;
        cfg.udp.peer = rx.local_endpoint();
        cfg.drive_mode = salias::BothDriveMode::Inline;
        auto ch = RawBoth::create(cfg).value();
        auto pub = ch.publisher().value();
        auto large = pub.send(std::vector<std::byte>(std::max<std::size_t>(20000, kWindow + 1)));
        ASSERT_TRUE(pub.send(43));
        EXPECT_FALSE(ch.progress());
        EXPECT_EQ(ch.forwarded_messages(), 0u);
        auto handshake = sub.wait_ready(1s);
        auto status = drive_handshake(ch);
        if (!limit_window) {
            ASSERT_TRUE(large);
            ASSERT_FALSE(handshake);
            EXPECT_EQ(handshake.error(), salias::Error::BadConfig);
            ASSERT_FALSE(status);
            EXPECT_EQ(status.error(), salias::Error::BadConfig);
            EXPECT_FALSE(ch.progress());
            EXPECT_FALSE(ch.bridge_status());
            EXPECT_EQ(ch.forwarded_messages(), 0u);
        } else {
            ASSERT_FALSE(large);
            EXPECT_EQ(large.error(), salias::Error::MessageTooLarge);
            ASSERT_TRUE(handshake);
            ASSERT_TRUE(status);
            EXPECT_TRUE(*status);
            const auto deadline = std::chrono::steady_clock::now() + 1s;
            std::optional<int> got;
            while (!got && std::chrono::steady_clock::now() < deadline) {
                (void)ch.progress();
                got = sub.try_recv_copy<int>().value();
            }
            EXPECT_EQ(got, 43);
            EXPECT_EQ(ch.forwarded_messages(), 1u);
        }
        EXPECT_EQ(ch.dropped_remote_messages(), 0u);
    }
}

TEST(BothTransportTest, DedicatedAndExternalBridgesExposeStartupErrors) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-mtu-mismatch");
    cfg.udp.channel_id = 2021;
    cfg.udp.mtu_bytes = 512;
    auto rx = RawUdp::create(cfg.udp).value();
    auto sub = rx.subscriber().value();
    cfg.udp.mtu_bytes = 1024;
    cfg.udp.peer = rx.local_endpoint();
    auto ch = RawBoth::create(cfg).value();
    EXPECT_EQ(ch.effective_mtu_bytes(), 1024u);
    auto reject = sub.wait_ready(1s);
    ASSERT_FALSE(reject);
    EXPECT_EQ(reject.error(), salias::Error::BadConfig);
    auto status = drive_handshake(ch);
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::BadConfig);

    cfg.shm.name = unique_shm_name("both-attach-timeout");
    cfg.drive_mode = salias::BothDriveMode::ExternalBridge;
    auto owner = RawBoth::create(cfg).value();
    EXPECT_FALSE(owner.bridge_status());
    cfg.udp.handshake_timeout = 5ms;
    salias::BridgeConfig bridge_cfg{};
    bridge_cfg.udp = cfg.udp;
    bridge_cfg.direction = salias::BridgeDirection::LocalToRemote;
    bridge_cfg.drive_mode = salias::BothDriveMode::Inline;
    auto bridge =
        salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(cfg.shm.name, bridge_cfg).value();
    EXPECT_FALSE(bridge.bridge_status().value());
    EXPECT_LE(bridge.next_timeout(), 5ms);
    std::this_thread::sleep_for(10ms);
    EXPECT_FALSE(bridge.progress());
    auto timed_out = bridge.bridge_status();
    ASSERT_FALSE(timed_out);
    EXPECT_EQ(timed_out.error(), salias::Error::TimedOut);
}

TEST(BothTransportTest, StrictMultiUnicastRequiresEveryConfiguredReceiver) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-all-peers");
    cfg.udp.channel_id = 2022;
    cfg.udp.ring_bytes = 4 * kWindow;
    auto compatible = RawUdp::create(cfg.udp).value();
    auto first = compatible.subscriber().value();
    auto small = cfg.udp;
    small.ring_bytes = kWindow;
    auto incompatible = RawUdp::create(small).value();
    auto second = incompatible.subscriber().value();
    cfg.udp.fanout = salias::UdpFanout::MultiUnicast;
    cfg.udp.unicast_peers = {compatible.local_endpoint(), incompatible.local_endpoint()};
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto ch = RawBoth::create(cfg).value();
    auto pub = ch.publisher().value();
    ASSERT_TRUE(pub.send(43));
    ASSERT_TRUE(first.wait_ready(1s));
    EXPECT_FALSE(ch.progress());
    EXPECT_FALSE(ch.bridge_status().value());
    EXPECT_EQ(ch.forwarded_messages(), 0u);
    auto reject = second.wait_ready(1s);
    ASSERT_FALSE(reject);
    EXPECT_EQ(reject.error(), salias::Error::BadConfig);
    auto status = drive_handshake(ch);
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::BadConfig);
    EXPECT_EQ(ch.forwarded_messages(), 0u);
}

TEST(BothTransportTest, StrictHandshakeExpiresBeforeProcessingLateReady) {
    for (auto fanout : {salias::UdpFanout::Unicast, salias::UdpFanout::MultiUnicast}) {
        SCOPED_TRACE(static_cast<int>(fanout));
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("both-late-ready");
        cfg.drive_mode = salias::BothDriveMode::Inline;
        cfg.udp.channel_id = 2025;
        cfg.udp.handshake_timeout = 5ms;
        auto rx = RawUdp::create(cfg.udp).value();
        auto sub = rx.subscriber().value();
        cfg.udp.fanout = fanout;
        cfg.udp.peer = rx.local_endpoint();
        auto ch = RawBoth::create(cfg).value();
        ASSERT_TRUE(ch.publisher().value().send(43));
        std::this_thread::sleep_for(20ms);
        ASSERT_TRUE(sub.wait_ready(1s));
        pollfd control{ch.native_handle(), POLLIN, 0};
        ASSERT_EQ(::poll(&control, 1, 1000), 1);
        ASSERT_TRUE(control.revents & POLLIN);
        for (int i = 0; i < 2; ++i) {
            EXPECT_FALSE(ch.progress());
            auto status = ch.bridge_status();
            ASSERT_FALSE(status);
            EXPECT_EQ(status.error(), salias::Error::TimedOut);
        }
        EXPECT_EQ(ch.forwarded_messages(), 0u);
        EXPECT_FALSE(sub.try_recv());
    }
}

TEST(BothTransportTest, LocalPrioritySkipsOversizedFrameBeforeSmallReceiverReplies) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-local-small");
    cfg.shm.capacity = 4 * kWindow;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.backpressure = salias::BothBackpressurePolicy::LocalPriority;
    cfg.udp.channel_id = 2026;
    cfg.udp.ring_bytes = kWindow;
    auto rx = RawUdp::create(cfg.udp).value();
    auto sub = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    cfg.udp.ring_bytes = 4 * kWindow;
    auto ch = RawBoth::create(cfg).value();
    auto pub = ch.publisher().value();
    ASSERT_TRUE(pub.send(std::vector<std::byte>(std::max<std::size_t>(20000, kWindow + 1))));
    ASSERT_TRUE(pub.send(43));
    ASSERT_TRUE(ch.progress());
    EXPECT_EQ(ch.dropped_remote_messages(), 1u);
    EXPECT_EQ(ch.forwarded_messages(), 1u);
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(drive_handshake(ch).value());
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    std::optional<int> received;
    while (!received && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
        received = sub.try_recv_copy<int>().value();
    }
    EXPECT_EQ(received, 43);
}

TEST(BothTransportTest, LocalPriorityDrainsShmAfterRemoteMtuRejection) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-local-mtu");
    cfg.shm.publication_window_messages = 1;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.backpressure = salias::BothBackpressurePolicy::LocalPriority;
    cfg.udp.channel_id = 2024;
    cfg.udp.mtu_bytes = 512;
    auto rx = RawUdp::create(cfg.udp).value();
    auto sub = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    cfg.udp.mtu_bytes = 1024;
    auto ch = RawBoth::create(cfg).value();
    auto pub = ch.publisher().value();
    auto reject = sub.wait_ready(1s);
    ASSERT_FALSE(reject);
    EXPECT_EQ(reject.error(), salias::Error::BadConfig);
    auto status = drive_handshake(ch);
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::BadConfig);
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(pub.send(i));
        ASSERT_TRUE(ch.progress());
    }
    EXPECT_EQ(ch.forwarded_messages(), 0u);
    EXPECT_EQ(ch.dropped_remote_messages(), 4u);
}

TEST(BothTransportTest, StrictHandshakeIgnoresEarlySmAndRequiresCapacityEcho) {
    using namespace salias::udp;
    for (bool echo : {false, true}) {
        SCOPED_TRACE(echo);
        auto peer = UdpSocket::open_unicast({"127.0.0.1", 0}).value();
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("both-wire");
        cfg.shm.publication_window = kWindow;
        cfg.udp.channel_id = 2023;
        cfg.udp.peer = peer.local_endpoint();
        cfg.udp.mtu_bytes = 512;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        auto ch = RawBoth::create(cfg).value();
        auto pub = ch.publisher().value();
        ASSERT_TRUE(pub.send(43));

        std::array<std::byte, 96> buffer{};
        IncomingDatagram packet{.buffer = buffer.data(), .capacity = buffer.size()};
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (std::chrono::steady_clock::now() < deadline) {
            if (peer.recv_batch(std::span(&packet, 1)).value()) break;
            (void)ch.progress();
        }
        ASSERT_EQ(packet.size, sizeof(SludHeader) + sizeof(CapacityHello));
        SludHeader header{};
        CapacityHello hello{};
        std::memcpy(&header, buffer.data(), sizeof(header));
        std::memcpy(&hello, buffer.data() + sizeof(header), sizeof(hello));
        ASSERT_EQ(unpack_kind(header.ver_kind), PacketKind::Hello);
        EXPECT_TRUE(header.flags & kFlagFrameCapacity);
        EXPECT_EQ(hello.required_frame_bytes, kWindow);
        EXPECT_EQ(hello.base.mtu_bytes, ch.effective_mtu_bytes());
        auto reply = [&](PacketKind kind, auto body) {
            header.ver_kind = make_ver_kind(kind);
            header.payload_bytes = sizeof(body);
            OutgoingDatagram out{};
            out.peer = &packet.sender;
            out.iov[0] = {&header, sizeof(header)};
            out.iov[1] = {&body, sizeof(body)};
            out.iov_count = 2;
            ASSERT_TRUE(peer.send_one(out).value());
        };
        header.flags = 0;
        SmBody sm{.window_capacity = kWindow, .subscriber_token = 7};
        reply(PacketKind::Sm, sm);
        ReadyBody ready{.window_capacity = kWindow, .subscriber_token = 7};
        header.session_epoch ^= 1;
        reply(PacketKind::Ready, ready);
        header.session_epoch ^= 1;
        EXPECT_FALSE(ch.progress());
        EXPECT_FALSE(ch.bridge_status().value());
        header.flags = echo ? kFlagFrameCapacity : kFlagNone;
        reply(PacketKind::Ready, ready);
        reply(PacketKind::Ready, ready);
        auto status = drive_handshake(ch);
        if (!echo) {
            ASSERT_FALSE(status);
            EXPECT_EQ(status.error(), salias::Error::VersionMismatch);
            EXPECT_EQ(ch.forwarded_messages(), 0u);
            continue;
        }
        ASSERT_TRUE(status.value());
        EXPECT_EQ(ch.forwarded_messages(), 1u);
        header.flags = 0;
        sm.window_capacity = kWindow / 2;
        reply(PacketKind::Sm, sm);
        while (ch.bridge_status() && std::chrono::steady_clock::now() < deadline) {
            (void)ch.progress();
        }
        auto failed = ch.bridge_status();
        ASSERT_FALSE(failed);
        EXPECT_EQ(failed.error(), salias::Error::BadConfig);
    }
}

TEST(BothTransportTest, OversizedFrameDoesNotBlockFollowingMessage) {
    for (auto policy : {salias::BothBackpressurePolicy::StrictReliable,
                        salias::BothBackpressurePolicy::LocalPriority}) {
        SCOPED_TRACE(static_cast<int>(policy));
        salias::BothConfig cfg;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        cfg.backpressure = policy;
        cfg.shm.name = unique_shm_name("both-oversize");
        cfg.shm.capacity = 4 * kWindow;
        cfg.udp.channel_id = 2010;
        auto rx = RawUdp::create(cfg.udp).value();
        auto sub = rx.subscriber().value();
        cfg.udp.peer = rx.local_endpoint();
        cfg.udp.ring_bytes = kWindow;
        auto ch = RawBoth::create(cfg).value();
        auto pub = ch.publisher().value();
        const std::vector<std::byte> large(std::max<std::size_t>(20000, kWindow + 1));
        const auto sent = pub.send(large);
        ASSERT_TRUE(pub.send(43));

        const auto deadline = std::chrono::steady_clock::now() + 1s;
        std::optional<int> received;
        while (!received && std::chrono::steady_clock::now() < deadline) {
            (void)ch.progress();
            auto got = sub.try_recv_copy<int>();
            ASSERT_TRUE(got);
            received = *got;
        }
        EXPECT_EQ(received, 43);
        EXPECT_EQ(ch.forwarded_messages(), 1u);
        if (policy == salias::BothBackpressurePolicy::StrictReliable) {
            ASSERT_FALSE(sent);
            EXPECT_EQ(sent.error(), salias::Error::MessageTooLarge);
            EXPECT_EQ(ch.dropped_remote_messages(), 0u);
        } else {
            EXPECT_TRUE(sent);
            EXPECT_EQ(ch.dropped_remote_messages(), 1u);
        }
    }
}

TEST(BothTransportTest, StrictWindowCoversIpcWritersClaimsTtlAndBatchPrefix) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-window");
    cfg.shm.capacity = 4 * kWindow;
    cfg.udp.channel_id = 2011;
    cfg.udp.ring_bytes = kWindow;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto rx = RawUdp::create(cfg.udp).value();
    auto sub = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    auto ch = RawBoth::create(cfg).value();
    EXPECT_EQ(ch.capacity(), cfg.shm.capacity);
    EXPECT_EQ(ch.publication_window(), kWindow);
    auto ipc = salias::Channel<salias::Mode::FifoSpsc>::connect(cfg.shm.name).value();
    EXPECT_EQ(ipc.publication_window(), ch.publication_window());
    auto pub = ipc.publisher().value();
    const std::vector<std::byte> large(kWindow - 7);
    const auto bytes = std::span<const std::byte>{large};
    auto claim = pub.try_claim(large.size());
    if (claim) {
        (void)pub.commit(std::move(*claim));
        FAIL() << "oversized claim was accepted";
    }
    EXPECT_EQ(claim.error(), salias::Error::MessageTooLarge);
    auto ttl = pub.send_for(bytes.first(kWindow - 15), 1s);
    ASSERT_FALSE(ttl);
    EXPECT_EQ(ttl.error(), salias::Error::MessageTooLarge);
    const std::array batch{bytes.first(kWindow - 8), bytes};
    ASSERT_EQ(pub.send_batch(batch).value(), 1u);
    EXPECT_FALSE(ch.progress());
    EXPECT_FALSE(ch.bridge_status().value());
    EXPECT_EQ(ch.forwarded_messages(), 0u);
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(drive_handshake(ch).value());
    EXPECT_EQ(ch.forwarded_messages(), 1u);
    EXPECT_TRUE(pub.send_for(bytes.first(kWindow - 16), 1s));
}

TEST(BothTransportTest, StrictBridgeChecksExplicitAndExternalPublicationWindows) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-explicit");
    cfg.shm.capacity = 4 * kWindow;
    cfg.shm.publication_window = 2 * kWindow;
    cfg.udp.channel_id = 2012;
    cfg.udp.ring_bytes = kWindow;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto invalid = RawBoth::create(cfg);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), salias::Error::BadConfig);

    cfg.drive_mode = salias::BothDriveMode::ExternalBridge;
    auto ch = RawBoth::create(cfg).value();
    EXPECT_EQ(ch.publication_window(), cfg.shm.publication_window);
    salias::BridgeConfig bridge_cfg{};
    bridge_cfg.udp = cfg.udp;
    bridge_cfg.direction = salias::BridgeDirection::LocalToRemote;
    bridge_cfg.drive_mode = salias::BothDriveMode::Inline;
    auto attach = salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(cfg.shm.name, bridge_cfg);
    ASSERT_FALSE(attach);
    EXPECT_EQ(attach.error(), salias::Error::BadConfig);
    bridge_cfg.udp.ring_bytes = cfg.shm.publication_window;
    EXPECT_TRUE(salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(cfg.shm.name, bridge_cfg));
}

TEST(BothTransportTest, StrictFullWindowRetriesInOrderAfterReceiverReleases) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-retry");
    cfg.shm.profile = salias::Profile::LowLatency;
    cfg.udp.channel_id = 2013;
    cfg.udp.ring_bytes = kWindow;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    auto rx = RawUdp::create(cfg.udp).value();
    auto sub = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    auto ch = RawBoth::create(cfg).value();
    auto pub = ch.publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    const std::vector<std::byte> full(kWindow - 8, std::byte{0x5a});
    ASSERT_TRUE(pub.send(full));
    ASSERT_TRUE(drive_handshake(ch).value());
    ASSERT_TRUE(pub.send(43));
    EXPECT_FALSE(ch.progress());
    EXPECT_EQ(ch.forwarded_messages(), 1u);

    const auto deadline = std::chrono::steady_clock::now() + 2s;
    std::size_t received = 0;
    while (received < 2 && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
        auto msg = sub.try_recv();
        if (!msg) continue;
        if (received == 0) {
            EXPECT_TRUE(std::ranges::equal(msg->payload, full));
        } else {
            int value{};
            ASSERT_EQ(msg->payload.size(), sizeof(value));
            std::memcpy(&value, msg->payload.data(), sizeof(value));
            EXPECT_EQ(value, 43);
        }
        sub.release(*msg);
        ++received;
    }
    EXPECT_EQ(received, 2u);
    EXPECT_EQ(ch.forwarded_messages(), 2u);
    EXPECT_EQ(ch.dropped_remote_messages(), 0u);
}

TEST(BothTransportTest, RawIngressChecksDestinationWindowBeforeAcceptingTraffic) {
    salias::BothConfig cfg;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    cfg.shm.name = unique_shm_name("both-ingress");
    cfg.shm.publication_window = kWindow;
    cfg.udp.channel_id = 2016;
    cfg.udp.ring_bytes = 2 * kWindow;
    cfg.backpressure = salias::BothBackpressurePolicy::LocalPriority;
    {
        auto ch = RawBoth::create(cfg).value();
        auto sub = ch.subscriber().value();
        auto tx = cfg.udp;
        tx.peer = ch.local_endpoint();
        auto sender = RawUdp::connect(tx).value();
        auto pub = sender.publisher().value();
        ASSERT_TRUE(drive_handshake(ch).value());
        ASSERT_TRUE(pub.wait_ready(1s));
        ASSERT_TRUE(pub.send(std::vector<std::byte>(kWindow)));
        ASSERT_TRUE(pub.send(43));
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        std::optional<int> received;
        while (!received && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress());
            received = sub.try_recv_copy<int>().value();
        }
        EXPECT_EQ(received, 43);
        EXPECT_EQ(ch.dropped_remote_messages(), 1u);
    }

    cfg.backpressure = salias::BothBackpressurePolicy::StrictReliable;
    auto invalid = RawBoth::create(cfg);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), salias::Error::BadConfig);
    cfg.drive_mode = salias::BothDriveMode::ExternalBridge;
    auto ch = RawBoth::create(cfg).value();
    salias::BridgeConfig bridge_cfg{};
    bridge_cfg.udp = cfg.udp;
    bridge_cfg.direction = salias::BridgeDirection::RemoteToLocal;
    bridge_cfg.drive_mode = salias::BothDriveMode::Inline;
    auto attach = salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(cfg.shm.name, bridge_cfg);
    ASSERT_FALSE(attach);
    EXPECT_EQ(attach.error(), salias::Error::BadConfig);
    bridge_cfg.udp.ring_bytes = kWindow;
    EXPECT_TRUE(salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(cfg.shm.name, bridge_cfg));
}

TEST(BothTransportTest, RawIngressAccountsForPartialBatchesAndMixedLengths) {
    for (const auto policy : {salias::BothBackpressurePolicy::StrictReliable,
                              salias::BothBackpressurePolicy::LocalPriority}) {
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("partial-ingress");
        cfg.shm.publication_window_messages = 3;
        cfg.udp.channel_id = 2054;
        cfg.direction = salias::BridgeDirection::RemoteToLocal;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        cfg.backpressure = policy;
        auto ch = RawBoth::create(cfg).value();
        auto local = salias::Channel<salias::Mode::FifoSpsc>::connect(cfg.shm.name).value();
        auto sub = local.subscriber().value();
        cfg.udp.peer = ch.local_endpoint();
        auto pub = RawUdp::connect(cfg.udp).value().publisher().value();
        ASSERT_TRUE(drive_handshake(ch).value());
        ASSERT_TRUE(pub.wait_ready(1s));
        for (int i = 0; i < 7; ++i) ASSERT_TRUE(pub.send(i));
        ASSERT_TRUE(pub.send_for(7, 1s));
        ASSERT_TRUE(pub.send(std::uint64_t{8}));
        ASSERT_TRUE(pub.progress());
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        const bool strict = policy == salias::BothBackpressurePolicy::StrictReliable;
        while (ch.forwarded_messages() + ch.dropped_remote_messages() < (strict ? 3u : 9u) &&
               std::chrono::steady_clock::now() < deadline) {
            (void)ch.progress();
        }
        ASSERT_EQ(ch.forwarded_messages(), 3u);
        EXPECT_EQ(ch.dropped_remote_messages(), strict ? 0u : 6u);
        for (int i = 0; i < 3; ++i) EXPECT_EQ(sub.try_recv_copy<int>().value(), i);
        if (strict) {
            ASSERT_TRUE(ch.progress());
            EXPECT_EQ(ch.forwarded_messages(), 6u);
            for (int i = 3; i < 6; ++i) EXPECT_EQ(sub.try_recv_copy<int>().value(), i);
            ASSERT_TRUE(ch.progress());
            EXPECT_EQ(sub.try_recv_copy<int>().value(), 6);
            EXPECT_EQ(sub.try_recv_copy<int>().value(), 7);
            EXPECT_EQ(sub.try_recv_copy<std::uint64_t>().value(), 8u);
            EXPECT_EQ(ch.forwarded_messages(), 9u);
        }
        EXPECT_FALSE(sub.try_recv());
        EXPECT_TRUE(ch.bridge_status().value());
    }
}

TEST(BothTransportTest, IngressSkipsExpiredPendingFrameAndResumes) {
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-expiry");
    cfg.shm.publication_window_messages = 1;
    cfg.udp.channel_id = 2014;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.direction = salias::BridgeDirection::RemoteToLocal;
    auto ch = RawBoth::create(cfg).value();
    auto sub = ch.subscriber().value();
    cfg.udp.peer = ch.local_endpoint();
    auto tx = RawUdp::connect(cfg.udp).value();
    auto pub = tx.publisher().value();
    pub.set_auto_flush(false);
    ASSERT_TRUE(pub.send(1));
    ASSERT_TRUE(pub.send_for(2, 5ms));
    ASSERT_TRUE(pub.send(3));
    ASSERT_TRUE(pub.progress());
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (!ch.forwarded_messages() && std::chrono::steady_clock::now() < deadline) {
        (void)ch.progress();
    }
    ASSERT_EQ(ch.forwarded_messages(), 1u);
    std::this_thread::sleep_for(15ms);
    EXPECT_EQ(sub.try_recv_copy<int>().value(), 1);
    EXPECT_EQ(sub.try_recv_copy<int>().value(), 3);
    EXPECT_EQ(ch.forwarded_messages(), 2u);
    EXPECT_EQ(ch.dropped_remote_messages(), 0u);
}

TEST(BothTransportTest, DedicatedBridgeSupportsCopyConstructibleImmutableMessages) {
    struct Immutable {
        const int value;
    };
    using Schema = salias::Schema<Immutable, 2015, 1>;
    using Both = salias::Channel<salias::Mode::FifoSpsc, Schema, salias::Transport::Both>;
    using Remote = salias::Channel<salias::Mode::FifoSpsc, Schema, salias::Transport::Udp>;
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("both-immutable");
    cfg.udp.channel_id = 2015;
    auto rx = Remote::create(cfg.udp).value();
    auto sub = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    auto ch = Both::create(cfg).value();
    auto pub = ch.publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.send(Immutable{42}));
    EXPECT_FALSE(ch.progress());
    EXPECT_EQ(ch.next_timeout(), 0ns);
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        auto got = sub.try_recv_copy().value();
        if (!got) continue;
        EXPECT_EQ(got->value, 42);
        return;
    }
    FAIL() << "dedicated bridge did not deliver";
}

TEST(BothTransportTest, CrossProcessLocalIpcAndRemoteUdpReceiveSimultaneouslyForChannel) {
    using BothChan =
        salias::Channel<salias::Mode::FifoSpmc, Order24Schema, salias::Transport::Both>;
    using LocalIpcChan =
        salias::Channel<salias::Mode::FifoSpmc, Order24Schema, salias::Transport::Ipc>;
    using RemoteUdpChan =
        salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;

    // 1. 远端 UDP 订阅者先就绪
    salias::UdpConfig rx_cfg;
    rx_cfg.channel_id = 2001;
    rx_cfg.local = {"127.0.0.1", 0};
    auto remote_ch = RemoteUdpChan::create(rx_cfg).value();
    auto remote_sub = remote_ch.subscriber().value();

    // 2. 主机 A 创建 Both 通道（DedicatedThread 后台 I/O 泵线程 + 本机具名 SHM）
    const std::string shm_name = unique_shm_name("salias-both-ch");
    salias::BothConfig both_cfg;
    both_cfg.shm.name = shm_name;
    both_cfg.shm.capacity = 256u << 10;
    both_cfg.shm.num_consumers = 2;
    both_cfg.udp.channel_id = 2001;
    both_cfg.udp.local = {"127.0.0.1", 0};
    both_cfg.udp.peer = remote_ch.local_endpoint();
    both_cfg.drive_mode = salias::BothDriveMode::DedicatedThread;
    both_cfg.io_wait = salias::IoWaitPolicy::AdaptiveSpin;
    both_cfg.backpressure = salias::BothBackpressurePolicy::StrictReliable;

    auto both_ch = BothChan::create(both_cfg).value();
    auto pub = both_ch.publisher().value();

    constexpr std::uint64_t kCount = 1000;

    // 3. fork 独立子进程，使用纯 Transport::Ipc::connect(shm_name) 零感知挂载同一 SHM！
    int ready_pipe[2]{-1, -1};
    ASSERT_EQ(::pipe(ready_pipe), 0);
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);

    if (pid == 0) {
        ::close(ready_pipe[0]);
        auto local_ch = LocalIpcChan::connect(shm_name);
        if (!local_ch) _exit(10);
        auto local_sub = local_ch->subscriber();
        if (!local_sub) _exit(11);
        const char ok = '1';
        (void)::write(ready_pipe[1], &ok, 1);
        ::close(ready_pipe[1]);

        std::uint64_t got = 0;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (got < kCount && std::chrono::steady_clock::now() < deadline) {
            local_sub->poll<32>([&](const Order24& o) noexcept {
              if (o.seq != got || o.price != 1000 + got) _exit(12);
              ++got;
            });
            if (got < kCount) std::this_thread::sleep_for(50us);
        }
        _exit(got == kCount ? 0 : 13);
    }

    ::close(ready_pipe[1]);
    char ready_byte = 0;
    ASSERT_EQ(::read(ready_pipe[0], &ready_byte, 1), 1);
    ::close(ready_pipe[0]);

    // 4. 主进程以纯本机 SHM 零系统调用热路径发布 kCount 条消息，同时远端 UDP 订阅者实时收取
    std::uint64_t remote_got = 0;
    std::uint64_t sent = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while ((sent < kCount || remote_got < kCount) && std::chrono::steady_clock::now() < deadline) {
        if (sent < kCount) {
            if (pub.send(Order24{sent, 1000 + sent, 10, 1})) {
                ++sent;
            }
        }
        remote_sub.poll<32>([&](const Order24& o) noexcept {
          EXPECT_EQ(o.seq, remote_got);
          EXPECT_EQ(o.price, 1000 + remote_got);
          ++remote_got;
        });
        if (sent == kCount && remote_got < kCount) {
            std::this_thread::sleep_for(50us);
        }
    }

    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
    EXPECT_EQ(sent, kCount);
    EXPECT_EQ(remote_got, kCount);
    EXPECT_EQ(both_ch.forwarded_messages(), kCount);
}

TEST(BothTransportTest, CrossProcessLocalIpcAndRemoteUdpReceiveSimultaneouslyForFixedChannel) {
    using BothFixed = salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 1024, 1, 2,
                                           salias::Transport::Both>;
    using LocalFixedIpc = salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 1024, 1, 2,
                                               salias::Transport::Ipc>;
    using RemoteFixedUdp = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 1024, 1,
                                                1, salias::Transport::Udp>;

    salias::UdpConfig rx_cfg;
    rx_cfg.channel_id = 2002;
    rx_cfg.local = {"127.0.0.1", 0};
    auto remote_ch = RemoteFixedUdp::create(rx_cfg).value();
    auto remote_sub = remote_ch.subscriber().value();

    const std::string shm_name = unique_shm_name("salias-both-fx");
    salias::BothConfig both_cfg;
    both_cfg.shm.name = shm_name;
    both_cfg.udp.channel_id = 2002;
    both_cfg.udp.local = {"127.0.0.1", 0};
    both_cfg.udp.peer = remote_ch.local_endpoint();
    both_cfg.drive_mode = salias::BothDriveMode::DedicatedThread;
    both_cfg.io_wait = salias::IoWaitPolicy::BusySpin;

    auto both_ch = BothFixed::create(both_cfg).value();
    auto pub = both_ch.publisher().value();

    constexpr std::uint64_t kCount = 1500;
    int ready_pipe[2]{-1, -1};
    ASSERT_EQ(::pipe(ready_pipe), 0);
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);

    if (pid == 0) {
        ::close(ready_pipe[0]);
        auto local_ch = LocalFixedIpc::connect(shm_name);
        if (!local_ch) _exit(20);
        auto reserved = local_ch->subscriber(1);
        if (reserved || reserved.error() != salias::Error::NoSubscriberSlots) _exit(24);
        auto local_sub = local_ch->subscriber(0);  // slot 0 归本机进程，slot 1 由 Egress Bridge 占用
        if (!local_sub) _exit(21);
        const char ok = '1';
        (void)::write(ready_pipe[1], &ok, 1);
        ::close(ready_pipe[1]);

        std::uint64_t got = 0;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (got < kCount && std::chrono::steady_clock::now() < deadline) {
            local_sub->poll<64>([&](const Order24& o) noexcept {
              if (o.seq != got || o.price != 5000 + got) _exit(22);
              ++got;
            });
            if (got < kCount) std::this_thread::sleep_for(50us);
        }
        _exit(got == kCount ? 0 : 23);
    }

    ::close(ready_pipe[1]);
    char ready_byte = 0;
    ASSERT_EQ(::read(ready_pipe[0], &ready_byte, 1), 1);
    ::close(ready_pipe[0]);

    std::uint64_t sent = 0;
    std::uint64_t remote_got = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while ((sent < kCount || remote_got < kCount) && std::chrono::steady_clock::now() < deadline) {
        if (sent < kCount) {
            if (pub.send(Order24{sent, 5000 + sent, 20, 2})) {
                ++sent;
            }
        }
        remote_sub.poll<64>([&](const Order24& o) noexcept {
          EXPECT_EQ(o.seq, remote_got);
          EXPECT_EQ(o.price, 5000 + remote_got);
          ++remote_got;
        });
        if (sent == kCount && remote_got < kCount) {
            std::this_thread::sleep_for(50us);
        }
    }

    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
    EXPECT_EQ(sent, kCount);
    EXPECT_EQ(remote_got, kCount);
}

TEST(BothTransportTest, InlineAndExternalBridgeHostAToHostBIngressEndToEnd) {
    // 场景 A：Inline 协作式驱动（零后台线程，适合单核或外部协程事件循环挂接 native_handle()）
    {
        using BothChan =
            salias::Channel<salias::Mode::FifoSpmc, Order24Schema, salias::Transport::Both>;
        using BothIngress =
            salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
        using LocalIpcSub =
            salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Ipc>;

        const std::string host_b_shm = unique_shm_name("salias-inline-b");
        salias::BothConfig ingress_cfg;
        ingress_cfg.shm.name = host_b_shm;
        ingress_cfg.udp.channel_id = 2003;
        ingress_cfg.udp.local = {"127.0.0.1", 0};
        ingress_cfg.drive_mode = salias::BothDriveMode::Inline;
        ingress_cfg.direction = salias::BridgeDirection::RemoteToLocal;
        auto host_b = BothIngress::create(ingress_cfg).value();
        EXPECT_GE(host_b.native_handle(), 0);

        // 本机 B 侧的纯 IPC 消费者直接 attach 主机 B 的 SHM
        auto host_b_local_ch = LocalIpcSub::connect(host_b_shm).value();
        auto host_b_local_sub = host_b_local_ch.subscriber().value();

        const std::string host_a_shm = unique_shm_name("salias-inline-a");
        salias::BothConfig egress_cfg;
        egress_cfg.shm.name = host_a_shm;
        egress_cfg.shm.num_consumers = 2;
        egress_cfg.udp.channel_id = 2003;
        egress_cfg.udp.local = {"127.0.0.1", 0};
        egress_cfg.udp.peer = host_b.local_endpoint();
        egress_cfg.drive_mode = salias::BothDriveMode::Inline;
        egress_cfg.direction = salias::BridgeDirection::LocalToRemote;
        auto host_a = BothChan::create(egress_cfg).value();
        auto pub_a = host_a.publisher().value();
        auto local_sub_a = host_a.subscriber().value();
        EXPECT_GE(pub_a.native_handle(), 0);

        for (std::uint64_t i = 0; i < 64; ++i) {
            ASSERT_TRUE(pub_a.send(Order24{i, 9000 + i, 5, 0}).has_value());
        }

        std::uint64_t a_local_got = 0;
        std::uint64_t b_local_got = 0;
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while ((a_local_got < 64 || b_local_got < 64) && std::chrono::steady_clock::now() < deadline) {
            (void)pub_a.progress();
            (void)host_b.progress();
            local_sub_a.poll<32>([&](const Order24& o) noexcept {
              EXPECT_EQ(o.seq, a_local_got++);
            });
            host_b_local_sub.poll<32>([&](const Order24& o) noexcept {
              EXPECT_EQ(o.seq, b_local_got++);
            });
            if (b_local_got < 64) std::this_thread::sleep_for(50us);
        }
        EXPECT_EQ(a_local_got, 64u);
        EXPECT_EQ(b_local_got, 64u);
    }

    // 场景 B：ExternalBridge（业务进程纯 SHM，独立 ChannelBridge 进程级旁路挂载）
    {
        using IpcFanout = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                          salias::Transport::Ipc>;

        const std::string shm_a = unique_shm_name("salias-ext-a");
        const std::string shm_b = unique_shm_name("salias-ext-b");

        auto ch_a = IpcFanout::create({.name = shm_a, .num_consumers = 2}).value();
        auto ch_b = IpcFanout::create({.name = shm_b, .num_consumers = 2}).value();
        auto pub_a = ch_a.publisher().value();
        auto sub_b1 = ch_b.subscriber().value();
        auto sub_b2 = ch_b.subscriber().value();

        salias::BridgeConfig in_cfg{};
        in_cfg.udp = {.channel_id = 2004, .local = {"127.0.0.1", 0}};
        in_cfg.direction = salias::BridgeDirection::RemoteToLocal;
        auto ingress_bridge =
            salias::ChannelBridge::attach<salias::Mode::FifoSpmc>(shm_b, in_cfg).value();

        salias::BridgeConfig out_cfg{};
        out_cfg.udp = {
            .channel_id = 2004, .local = {"127.0.0.1", 0}, .peer = ingress_bridge.local_endpoint()};
        out_cfg.direction = salias::BridgeDirection::LocalToRemote;
        auto egress_bridge =
            salias::ChannelBridge::attach<salias::Mode::FifoSpmc>(shm_a, out_cfg).value();

        // 验证 TTL 跨时钟域过滤（0ns 立即过期不占网络带宽，5s 长期有效送达两端）
        ASSERT_TRUE(pub_a.send_for(std::uint64_t{999}, 0ns).has_value());
        for (std::uint64_t i = 0; i < 100; ++i) {
            ASSERT_TRUE(pub_a.send_for(i, 5s).has_value());
        }

        std::uint64_t got1 = 0;
        std::uint64_t got2 = 0;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while ((got1 < 100 || got2 < 100) && std::chrono::steady_clock::now() < deadline) {
            sub_b1.poll<32>([&](const salias::Message& m) noexcept {
              std::uint64_t v = 0;
              std::memcpy(&v, m.payload.data(), sizeof(v));
              EXPECT_EQ(v, got1++);
            });
            sub_b2.poll<32>([&](const salias::Message& m) noexcept {
              std::uint64_t v = 0;
              std::memcpy(&v, m.payload.data(), sizeof(v));
              EXPECT_EQ(v, got2++);
            });
            if (got1 < 100 || got2 < 100) std::this_thread::sleep_for(50us);
        }
        EXPECT_EQ(got1, 100u);
        EXPECT_EQ(got2, 100u);
        EXPECT_EQ(egress_bridge.forwarded_messages(), 100u);
        EXPECT_EQ(ingress_bridge.forwarded_messages(), 100u);
    }
}

TEST(BothTransportTest, LocalPriorityNeverStallsLocalShmWhenRemotePeerIsDead) {
    using BothChan = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                     salias::Transport::Both>;
    using LocalIpc = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                     salias::Transport::Ipc>;

    const std::string shm_name = unique_shm_name("salias-local-prio");
    salias::BothConfig cfg;
    cfg.shm.name = shm_name;
    cfg.shm.capacity = 64u << 10;  // 64 KiB 小环，快速打满验证零阻塞
    cfg.shm.num_consumers = 2;
    cfg.udp.channel_id = 2005;
    cfg.udp.local = {"127.0.0.1", 0};
    cfg.udp.peer = {"127.0.0.1", 19};  // 无响应丢弃端口（无 SM 回传）
    cfg.udp.ring_bytes = 64u << 10;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.backpressure = salias::BothBackpressurePolicy::LocalPriority;

    auto ch = BothChan::create(cfg).value();
    auto pub = ch.publisher().value();
    auto local_ch = LocalIpc::connect(shm_name).value();
    auto local_sub = local_ch.subscriber().value();

    // 写入 512 * 512B = 256 KiB（4 倍于 64 KiB SHM 环与 64 KiB UDP 环），本机永不返回 BackPressured！
    std::array<std::byte, 512> payload{};
    std::uint64_t local_received = 0;
    for (std::uint64_t i = 0; i < 512; ++i) {
        std::memcpy(payload.data(), &i, sizeof(i));
        ASSERT_TRUE(pub.send(payload).has_value());
        (void)ch.progress();
        local_sub.poll<16>([&](const salias::Message& m) noexcept {
          std::uint64_t seq = 0;
          std::memcpy(&seq, m.payload.data(), sizeof(seq));
          EXPECT_EQ(seq, local_received++);
        });
    }
    EXPECT_EQ(local_received, 512u);
    EXPECT_GT(ch.dropped_remote_messages(), 0u);
}

TEST(BothTransportTest, ExternalBridgeAttachRejectsExternalBridgeDriveModeAndMultiProducerIngressLatchesReady) {
    // 1) BUG-15a: ChannelBridge::attach 拒绝 BothDriveMode::ExternalBridge，且不占用 SHM 槽位
    {
        const std::string shm_name = unique_shm_name("attach-reject-mode");
        salias::Config shm_cfg{.name = shm_name, .capacity = kWindow, .num_consumers = 1};
        auto ipc = salias::Channel<salias::Mode::FifoSpsc>::create(shm_cfg).value();
        salias::BridgeConfig bcfg{};
        bcfg.udp = {.channel_id = 2090};
        bcfg.drive_mode = salias::BothDriveMode::ExternalBridge;

        bcfg.direction = salias::BridgeDirection::LocalToRemote;
        auto bad_egress = salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(shm_name, bcfg);
        ASSERT_FALSE(bad_egress.has_value());
        EXPECT_EQ(bad_egress.error(), salias::Error::BadConfig);

        bcfg.direction = salias::BridgeDirection::RemoteToLocal;
        auto bad_ingress = salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(shm_name, bcfg);
        ASSERT_FALSE(bad_ingress.has_value());
        EXPECT_EQ(bad_ingress.error(), salias::Error::BadConfig);

        // 非法方向枚举值也应被拒绝且不占用槽位
        bcfg.drive_mode = salias::BothDriveMode::Inline;
        bcfg.direction = static_cast<salias::BridgeDirection>(99);
        auto bad_dir = salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(shm_name, bcfg);
        ASSERT_FALSE(bad_dir.has_value());
        EXPECT_EQ(bad_dir.error(), salias::Error::BadConfig);

        // 确认失败调用未泄漏或霸占唯一的本地订阅/发布槽
        EXPECT_TRUE(ipc.subscriber().has_value());
        EXPECT_TRUE(ipc.publisher().has_value());
    }

    // 2) BUG-06 + BUG-07 + BUG-12: 多生产者 StrictReliable Ingress 在 Producer 0 发完数据并重启/断开、
    //    而 Producer 1 尚未上线时：bridge_status() 单调保持 true 不回退为 false，且尾帧完整刷入 SHM 并被阻塞接收读出
    {
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("multi-prod-latch-drain");
        cfg.udp.channel_id = 2091;
        cfg.udp.num_producers = 2;
        cfg.direction = salias::BridgeDirection::RemoteToLocal;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        auto in = RawBoth::create(cfg).value();
        auto sub = in.subscriber().value();

        using MpscUdp =
            salias::Channel<salias::Mode::FifoMpsc, salias::RawPayloadSchema, salias::Transport::Udp>;
        salias::UdpConfig tx_cfg = cfg.udp;
        tx_cfg.peer = in.local_endpoint();
        tx_cfg.producer_id = 0;
        auto first_tx = MpscUdp::connect(tx_cfg).value();
        auto p0 = first_tx.publisher(0).value();

        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (!p0.wait_ready(0ms) && std::chrono::steady_clock::now() < deadline) {
            (void)in.progress();
            (void)p0.progress();
            std::this_thread::sleep_for(50us);
        }
        ASSERT_TRUE(p0.wait_ready(0ms));
        ASSERT_TRUE(in.bridge_status().has_value());
        EXPECT_TRUE(in.bridge_status().value());

        ASSERT_TRUE(p0.send(9001).has_value());
        ASSERT_TRUE(p0.send(9002).has_value());
        ASSERT_TRUE(p0.progress().has_value());

        // Producer 0 在新端口重启发送新 epoch HELLO，使 lane 0 失活，而 lane 1 从未连接
        auto restarted_tx = MpscUdp::connect(tx_cfg).value();
        auto p0_new = restarted_tx.publisher(0).value();
        (void)p0_new.progress();
        std::this_thread::sleep_for(5ms);

        (void)in.progress();
        // bridge_status 绝不可从已就绪的 true 倒退回 false
        ASSERT_TRUE(in.bridge_status().has_value());
        EXPECT_TRUE(in.bridge_status().value());

        auto got1 = sub.recv_copy<int>();
        ASSERT_TRUE(got1.has_value());
        EXPECT_EQ(*got1, 9001);
        auto got2 = sub.recv_copy<int>();
        ASSERT_TRUE(got2.has_value());
        EXPECT_EQ(*got2, 9002);
    }

    // 3) BUG-06 + BUG-12: 单生产者 Inline Ingress 同时收到尾帧与会话重置时，recv_copy() 必先交付尾帧再返回 SessionLost
    {
        salias::BothConfig cfg;
        cfg.shm.name = unique_shm_name("single-prod-tail-drain");
        cfg.udp.channel_id = 2092;
        cfg.direction = salias::BridgeDirection::RemoteToLocal;
        cfg.drive_mode = salias::BothDriveMode::Inline;
        auto in = RawBoth::create(cfg).value();
        auto sub = in.subscriber().value();

        salias::UdpConfig tx_cfg = cfg.udp;
        tx_cfg.peer = in.local_endpoint();
        auto tx1 = RawUdp::connect(tx_cfg).value();
        auto p1 = tx1.publisher().value();
        ASSERT_TRUE(drive_handshake(in).value());
        ASSERT_TRUE(p1.wait_ready(1s));

        ASSERT_TRUE(p1.send(4242).has_value());
        ASSERT_TRUE(p1.progress().has_value());

        auto tx2 = RawUdp::connect(tx_cfg).value();
        auto p2 = tx2.publisher().value();
        (void)p2.progress();
        std::this_thread::sleep_for(5ms);

        // 另一线程模拟并发 progress() 已排空尾帧并把桥置为 SessionLost，验证阻塞 recv_copy 仍先读出 SHM 中的尾帧
        while (in.bridge_status().has_value()) {
            (void)p2.progress();
            (void)in.progress();
            std::this_thread::sleep_for(50us);
        }
        EXPECT_EQ(in.bridge_status().error(), salias::Error::SessionLost);

        auto tail = sub.recv_copy<int>();
        ASSERT_TRUE(tail.has_value());
        EXPECT_EQ(*tail, 4242);

        auto after = sub.recv_copy<int>();
        ASSERT_FALSE(after.has_value());
        EXPECT_EQ(after.error(), salias::Error::SessionLost);
    }
}

TEST(BothTransportTest, LowLatencyEqual4MiBShmAndUdpRingAutoAlignsStopHeaderAndSupportsReopen) {
    constexpr std::size_t kFourMiB = 4u << 20;

    // 1) Ingress 同配 4 MiB + Profile::LowLatency 绝不静默翻倍 shm.capacity，明确返回 BadConfig
    {
        salias::BothConfig bad_cfg{};
        bad_cfg.shm.name = unique_shm_name("both-ll-4m-reject");
        bad_cfg.shm.capacity = kFourMiB;
        bad_cfg.shm.profile = salias::Profile::LowLatency;
        bad_cfg.udp.channel_id = 2190;
        bad_cfg.udp.ring_bytes = kFourMiB;
        bad_cfg.direction = salias::BridgeDirection::RemoteToLocal;
        bad_cfg.drive_mode = salias::BothDriveMode::Inline;
        auto rejected = RawBoth::create(bad_cfg);
        ASSERT_FALSE(rejected.has_value());
        EXPECT_EQ(rejected.error(), salias::Error::BadConfig);
    }

    // 2) 显式配置 shm.capacity = 8 MiB + publication_window = 4 MiB 时成功，且与纯 IPC open_or_create 一致
    {
        salias::BothConfig in_cfg{};
        in_cfg.shm.name = unique_shm_name("both-ll-4m-in");
        in_cfg.shm.capacity = 2u * kFourMiB;
        in_cfg.shm.publication_window = kFourMiB;
        in_cfg.shm.profile = salias::Profile::LowLatency;
        in_cfg.shm.shm_options.lifetime = salias::ShmLifetime::Persistent;
        in_cfg.udp.channel_id = 2190;
        in_cfg.udp.ring_bytes = kFourMiB;
        in_cfg.direction = salias::BridgeDirection::RemoteToLocal;
        in_cfg.drive_mode = salias::BothDriveMode::Inline;

        {
            auto in_ch = RawBoth::open_or_create(in_cfg);
            ASSERT_TRUE(in_ch.has_value()) << "error=" << static_cast<int>(in_ch.error());
            EXPECT_EQ(in_ch->publication_window(), kFourMiB);
            EXPECT_EQ(in_ch->capacity(), 2u * kFourMiB);
            EXPECT_EQ(in_ch->profile(), salias::Profile::LowLatency);

            auto local_ipc = salias::Channel<salias::Mode::FifoSpsc>::connect(in_cfg.shm.name);
            ASSERT_TRUE(local_ipc.has_value());
            EXPECT_EQ(local_ipc->capacity(), 2u * kFourMiB);
            EXPECT_EQ(local_ipc->publication_window(), kFourMiB);
            auto local_sub = local_ipc->subscriber().value();

            salias::UdpConfig tx_cfg = in_cfg.udp;
            tx_cfg.peer = in_ch->local_endpoint();
            auto remote_tx = RawUdp::connect(tx_cfg).value();
            auto remote_pub = remote_tx.publisher().value();

            ASSERT_TRUE(drive_handshake(*in_ch).value());
            ASSERT_TRUE(remote_pub.wait_ready(1s));
            ASSERT_TRUE(remote_pub.send(20261230).has_value());
            ASSERT_TRUE(remote_pub.progress().has_value());

            std::optional<int> got;
            const auto dl = std::chrono::steady_clock::now() + 1s;
            while (!got && std::chrono::steady_clock::now() < dl) {
                (void)in_ch->progress();
                got = local_sub.try_recv_copy<int>().value();
            }
            EXPECT_EQ(got, 20261230);
        }

        {
            auto reopened = RawBoth::open_or_create(in_cfg);
            ASSERT_TRUE(reopened.has_value()) << "reopen error=" << static_cast<int>(reopened.error());
            EXPECT_EQ(reopened->publication_window(), kFourMiB);
            EXPECT_EQ(reopened->capacity(), 2u * kFourMiB);
        }
        ASSERT_TRUE(RawBoth::unlink(in_cfg.shm.name).has_value());
    }

    // 3) Egress 显式 publication_window == capacity == 4 MiB + LowLatency 同样拒绝（缺少 8B 停止头）
    {
        salias::BothConfig eg_cfg{};
        eg_cfg.shm.name = unique_shm_name("both-ll-4m-eg");
        eg_cfg.shm.capacity = kFourMiB;
        eg_cfg.shm.publication_window = kFourMiB;
        eg_cfg.shm.profile = salias::Profile::LowLatency;
        eg_cfg.udp.channel_id = 2191;
        eg_cfg.udp.ring_bytes = kFourMiB;
        eg_cfg.direction = salias::BridgeDirection::LocalToRemote;
        eg_cfg.drive_mode = salias::BothDriveMode::Inline;

        auto eg_ch = RawBoth::create(eg_cfg);
        ASSERT_FALSE(eg_ch.has_value());
        EXPECT_EQ(eg_ch.error(), salias::Error::BadConfig);
    }
}

TEST(BothTransportTest, SpinBudgetMicroBurstsAndSharedSocketDemuxAcrossBridges) {
    // 两个独立 Both Ingress 通道共享同一个本地 UDP 端口，且配置 spin_budget_us = 1500 微秒驻留自旋
    salias::BothConfig in1_cfg{};
    in1_cfg.shm.name = unique_shm_name("both-mux-spin-1");
    in1_cfg.shm.profile = salias::Profile::LowLatency;
    in1_cfg.udp.channel_id = 2195;
    in1_cfg.udp.local = {"127.0.0.1", 0};
    in1_cfg.udp.ring_bytes = 256u << 10;
    in1_cfg.udp.share_socket = true;
    in1_cfg.direction = salias::BridgeDirection::RemoteToLocal;
    in1_cfg.drive_mode = salias::BothDriveMode::DedicatedThread;
    in1_cfg.io_wait = salias::IoWaitPolicy::AdaptiveSpin;
    in1_cfg.spin_budget_us = 1500;
    in1_cfg.idle_sleep_us = 50;
    in1_cfg.bridge_batch_size = 32;
    in1_cfg.ingress_lane_batch = 8;

    auto in1 = RawBoth::create(in1_cfg).value();
    const auto shared_ep = in1.local_endpoint();
    ASSERT_NE(shared_ep.port, 0u);

    salias::BothConfig in2_cfg = in1_cfg;
    in2_cfg.shm.name = unique_shm_name("both-mux-spin-2");
    in2_cfg.udp.channel_id = 2196;
    in2_cfg.udp.local = shared_ep;
    auto in2 = RawBoth::create(in2_cfg).value();
    EXPECT_EQ(in2.local_endpoint(), shared_ep);

    auto sub1 = in1.subscriber().value();
    auto sub2 = in2.subscriber().value();

    salias::BothConfig eg1_cfg{};
    eg1_cfg.shm.name = unique_shm_name("both-mux-eg-1");
    eg1_cfg.shm.profile = salias::Profile::LowLatency;
    eg1_cfg.udp.channel_id = 2195;
    eg1_cfg.udp.peer = shared_ep;
    eg1_cfg.udp.share_socket = true;
    eg1_cfg.spin_budget_us = 1500;
    auto eg1 = RawBoth::create(eg1_cfg).value();

    salias::BothConfig eg2_cfg = eg1_cfg;
    eg2_cfg.shm.name = unique_shm_name("both-mux-eg-2");
    eg2_cfg.udp.channel_id = 2196;
    eg2_cfg.udp.local = eg1.local_endpoint();
    auto eg2 = RawBoth::create(eg2_cfg).value();
    EXPECT_EQ(eg2.local_endpoint(), eg1.local_endpoint());

    ASSERT_TRUE(drive_handshake(eg1).value());
    ASSERT_TRUE(drive_handshake(eg2).value());

    auto pub1 = eg1.publisher().value();
    auto pub2 = eg2.publisher().value();

    // 模拟 400 µs 间隔微突发（处于 1500 µs 用户态自旋预算内）
    for (int i = 1; i <= 10; ++i) {
        ASSERT_TRUE(pub1.send(1000 + i).has_value());
        ASSERT_TRUE(pub2.send(2000 + i).has_value());
        EXPECT_EQ(sub1.recv_copy<int>().value(), 1000 + i);
        EXPECT_EQ(sub2.recv_copy<int>().value(), 2000 + i);
        std::this_thread::sleep_for(400us);
    }
}

}  // namespace
