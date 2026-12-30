#include "salias/salias.hpp"
#include "udp/udp_socket.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct Msg16 {
    std::uint32_t producer = 0;
    std::uint32_t seq = 0;
    std::uint64_t payload = 0;
};
static_assert(sizeof(Msg16) == 16);

using Msg16Schema = salias::Schema<Msg16, 0x4D504D433136ULL, 1>;

std::uint16_t pick_unused_port_pair(std::uint16_t count) {
    for (int attempt = 0; attempt < 64; ++attempt) {
        int probe = ::socket(AF_INET, SOCK_DGRAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        (void)::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        addr.sin_port = 0;
        if (::bind(probe, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
            ::close(probe);
            continue;
        }
        sockaddr_in actual{};
        socklen_t len = sizeof(actual);
        (void)::getsockname(probe, reinterpret_cast<sockaddr*>(&actual), &len);
        const std::uint16_t base = ntohs(actual.sin_port);
        ::close(probe);
        if (static_cast<std::uint32_t>(base) + count > 65000u) continue;

        // 确认连续 count 个端口均空闲
        std::vector<int> fds;
        bool all_ok = true;
        for (std::uint16_t i = 0; i < count; ++i) {
            int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
            sockaddr_in a{};
            a.sin_family = AF_INET;
            (void)::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
            a.sin_port = htons(static_cast<std::uint16_t>(base + i));
            if (::bind(fd, reinterpret_cast<const sockaddr*>(&a), sizeof(a)) != 0) {
                ::close(fd);
                all_ok = false;
                break;
            }
            fds.push_back(fd);
        }
        for (int fd : fds) ::close(fd);
        if (all_ok) return base;
    }
    return 49152;
}

std::string unique_shm_name(const char* tag) {
    static std::atomic<std::uint32_t> seq{1};
    return std::string("salias-p4-") + tag + "-" + std::to_string(::getpid()) + "-" +
           std::to_string(seq.fetch_add(1, std::memory_order_relaxed));
}

template <class Channel>
void check_bad_producer_isolation() {
    salias::UdpConfig cfg{.channel_id = 4002, .num_producers = 2, .mtu_bytes = 512};
    auto rx = Channel::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto first = Channel::connect(cfg).value().publisher(0).value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(first.wait_ready(1s));
    auto check_delivery = [&](std::uint32_t seq) {
        ASSERT_TRUE(first.send(Msg16{.seq = seq}));
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        do {
            ASSERT_TRUE(first.progress());
            auto got = sub.try_recv_copy();
            ASSERT_TRUE(got);
            if (*got) {
                EXPECT_EQ((*got)->seq, seq);
                return;
            }
        } while (std::chrono::steady_clock::now() < deadline);
        FAIL() << "Missing message " << seq;
    };
    check_delivery(42);

    cfg.mtu_bytes = 1024;
    auto second = Channel::connect(cfg).value().publisher(1).value();
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    do {
        ASSERT_TRUE(sub.progress());
        if (!second.progress()) break;
    } while (std::chrono::steady_clock::now() < deadline);
    auto rejected = second.progress();
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), salias::Error::BadConfig);
    check_delivery(43);
}

TEST(UdpMpscMpmcTest, MulticastPrebindingRespectsDirectionAndWriterIndex) {
    using Raw = salias::Channel<salias::Mode::FifoMpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Mpmc, Msg16Schema, 64, 2, 2,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 4050, .num_producers = 2, .num_consumers = 2};
    cfg.fanout = salias::UdpFanout::Multicast;
    cfg.multicast_interface = "127.0.0.1";
    const auto base = pick_unused_port_pair(2);
    cfg.peer = {"239.255.14.33", base};
    cfg.control_local = {"127.0.0.1", static_cast<std::uint16_t>(base + 1)};
    auto port = [](int fd) {
        sockaddr_in addr{};
        socklen_t length = sizeof(addr);
        EXPECT_EQ(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &length), 0);
        return ntohs(addr.sin_port);
    };
    auto check = [&]<class Channel>() {
        {
            auto channel = Channel::connect(cfg).value();
            auto second = channel.publisher(1).value();
            auto first = channel.publisher(0).value();
            EXPECT_EQ(port(first.native_handle()), cfg.control_local.port);
            EXPECT_NE(port(second.native_handle()), cfg.control_local.port);
        }
        {
            auto channel = Channel::connect(cfg).value();
            auto reader = channel.subscriber(0).value();
            EXPECT_EQ(port(reader.native_handle()), cfg.peer.port);
            auto writer = channel.publisher(0).value();
            EXPECT_EQ(port(writer.native_handle()), cfg.control_local.port);
            ASSERT_TRUE(reader.wait_ready(1s));
        }
        auto channel = Channel::create(cfg).value();
        auto writer = channel.publisher(0).value();
        EXPECT_EQ(port(writer.native_handle()), cfg.control_local.port);
        auto reader = channel.subscriber(0).value();
        EXPECT_EQ(port(reader.native_handle()), cfg.peer.port);
    };
    check.template operator()<Raw>();
    check.template operator()<Fixed>();
    cfg.local = cfg.control_local;
    cfg.control_local = {"", 0};
    auto channel = Raw::create(cfg).value();
    auto writer = channel.publisher(0).value();
    EXPECT_EQ(port(writer.native_handle()), cfg.local.port);
    EXPECT_EQ(channel.local_endpoint().port, cfg.local.port);
    EXPECT_EQ(writer.local_endpoint(), channel.local_endpoint());
    auto reader = channel.subscriber(0).value();
    EXPECT_EQ(port(reader.native_handle()), cfg.peer.port);
}

TEST(UdpMpscMpmcTest, DefaultPublisherUsesConfiguredSourceAndShiftedPeer) {
    using Channel = salias::Channel<salias::Mode::FifoMpsc, Msg16Schema, salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 4052, .producer_id = 1, .num_producers = 2};
    cfg.port_sharding = true;
    cfg.num_rx_queues = 2;
    cfg.local.port = pick_unused_port_pair(3);
    auto rx = Channel::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    cfg.local.port += 2;
    auto tx = Channel::connect(cfg).value();
    auto pub = tx.publisher().value();
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(pub.native_handle(), reinterpret_cast<sockaddr*>(&addr), &len), 0);
    EXPECT_EQ(ntohs(addr.sin_port), cfg.local.port);
    EXPECT_EQ(tx.local_endpoint().port, cfg.local.port);
    EXPECT_EQ(pub.local_endpoint(), tx.local_endpoint());
    EXPECT_EQ(sub.local_endpoint(), rx.local_endpoint());
    ASSERT_EQ(::getpeername(pub.native_handle(), reinterpret_cast<sockaddr*>(&addr), &len), 0);
    EXPECT_EQ(ntohs(addr.sin_port), static_cast<std::uint16_t>(cfg.peer.port + 1));
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
}

TEST(UdpMpscMpmcTest, NonzeroShardSignalsAndClearsReadiness) {
    using Channel = salias::Channel<salias::Mode::FifoMpsc, Msg16Schema, salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 4051, .num_producers = 2, .mtu_bytes = 512};
    cfg.port_sharding = true;
    cfg.num_rx_queues = 2;
    cfg.local.port = pick_unused_port_pair(2);
    auto rx = Channel::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    cfg.local.port = 0;
    auto tx = Channel::connect(cfg).value();
    auto pub = tx.publisher(1).value();
    pollfd event{sub.native_handle(), POLLIN, 0};
    ASSERT_EQ(::poll(&event, 1, 1000), 1);
    ASSERT_TRUE(event.revents & POLLIN);
    ASSERT_TRUE(sub.progress());
    // wait_ready 会再发一个 HELLO。直接处理首个 READY，确保下一次通知来自 DATA。
    pollfd ready{pub.native_handle(), POLLIN, 0};
    ASSERT_EQ(::poll(&ready, 1, 1000), 1);
    ASSERT_TRUE(pub.progress());
    ASSERT_EQ(tx.connected_consumer_count(), 1u);
    EXPECT_EQ(::poll(&event, 1, 0), 0);
    ASSERT_TRUE(pub.send(Msg16{.seq = 89}));
    ASSERT_TRUE(pub.progress());
    ASSERT_EQ(::poll(&event, 1, 1000), 1);
    auto got = sub.try_recv_copy().value();
    ASSERT_TRUE(got);
    EXPECT_EQ(got->seq, 89u);
    EXPECT_EQ(::poll(&event, 1, 0), 0);

    // 只有截断包时完整报文数为零，聚合句柄也必须复位。
    const std::array<std::byte, 4096> oversized{};
    ASSERT_EQ(::send(pub.native_handle(), oversized.data(), oversized.size(), 0),
              static_cast<ssize_t>(oversized.size()));
    ASSERT_EQ(::poll(&event, 1, 1000), 1);
    ASSERT_TRUE(sub.progress());
    EXPECT_EQ(::poll(&event, 1, 0), 0);
}

TEST(UdpMpscMpmcTest, ANewLaneDoesNotClearAnotherLanesConsumers) {
    using Channel = salias::Channel<salias::Mode::FifoMpmc, Msg16Schema, salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 4019, .num_producers = 2, .num_consumers = 2};
    cfg.fanout = salias::UdpFanout::Multicast;
    cfg.multicast_interface = "127.0.0.1";
    cfg.peer = {"239.255.10.37", pick_unused_port_pair(1)};
    auto rx = Channel::create(cfg).value();
    auto sub = rx.subscriber().value();
    auto tx = Channel::connect(cfg).value();
    {
        auto first = tx.publisher(0).value();
        ASSERT_TRUE(sub.wait_ready(1s));
        ASSERT_TRUE(first.wait_ready(1s));
        ASSERT_EQ(tx.connected_consumer_count(), 1u);
        auto second = tx.publisher(1).value();
        EXPECT_EQ(tx.connected_consumer_count(), 1u);
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (!second.wait_ready(0ms) && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(sub.progress());
        }
        ASSERT_TRUE(second.wait_ready(100ms));
        EXPECT_EQ(tx.connected_consumer_count(), 1u);
    }
    EXPECT_EQ(tx.connected_consumer_count(), 0u);
}

TEST(UdpMpscMpmcTest, RejectedProducerDoesNotBlockHealthyLane) {
    check_bad_producer_isolation<
        salias::Channel<salias::Mode::FifoMpsc, Msg16Schema, salias::Transport::Udp>>();
    check_bad_producer_isolation<
        salias::FixedChannel<salias::FixedTopology::Mpsc, Msg16Schema, 64, 2, 1,
                             salias::Transport::Udp>>();
}

TEST(UdpMpscMpmcTest, MultiThreadedMpscVarAndFixedIndependentSockets) {
    constexpr std::size_t kProducers = 4;
    constexpr std::uint32_t kPerProdVar = 300;

    // 1. 变长 Channel<FifoMpsc, Udp>：4 写线程（每线程独立 Connected UDP Socket）-> 1 读线程
    {
        using MpscChan =
            salias::Channel<salias::Mode::FifoMpsc, Msg16Schema, salias::Transport::Udp>;
        salias::UdpConfig rx_cfg{};
        rx_cfg.channel_id = 4001;
        rx_cfg.num_producers = kProducers;
        rx_cfg.num_consumers = 1;
        rx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        rx_cfg.ring_bytes = 64u << 10;

        auto rx_ch = MpscChan::create(rx_cfg);
        ASSERT_TRUE(rx_ch.has_value());
        auto sub = rx_ch->subscriber();
        ASSERT_TRUE(sub.has_value());

        salias::UdpConfig tx_cfg{};
        tx_cfg.channel_id = 4001;
        tx_cfg.num_producers = kProducers;
        tx_cfg.num_consumers = 1;
        tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        tx_cfg.peer = rx_ch->local_endpoint();
        tx_cfg.ring_bytes = 64u << 10;

        auto tx_ch = MpscChan::connect(tx_cfg);
        ASSERT_TRUE(tx_ch.has_value());

        std::vector<salias::Publisher<salias::Mode::FifoMpsc, Msg16Schema, salias::Transport::Udp>>
            pubs;
        std::set<int> fds;
        for (std::size_t p = 0; p < kProducers; ++p) {
            auto pub = tx_ch->publisher(p);
            ASSERT_TRUE(pub.has_value());
            fds.insert(pub->native_handle());
            pubs.push_back(std::move(*pub));
        }
        // 关键验证：每个生产者独占独立 socket fd，零用户态锁与内核 sk_lock 争用！
        EXPECT_EQ(fds.size(), kProducers);

        std::atomic<bool> done_rx{false};
        std::vector<std::jthread> writers;
        for (std::size_t p = 0; p < kProducers; ++p) {
            writers.emplace_back([&, p]() {
              std::uint32_t sent = 0;
              const auto deadline = std::chrono::steady_clock::now() + 6s;
              while (sent < kPerProdVar && std::chrono::steady_clock::now() < deadline) {
                Msg16 m{.producer = static_cast<std::uint32_t>(p),
                        .seq = sent,
                        .payload = (static_cast<std::uint64_t>(p) << 32u) | sent};
                if (pubs[p].send(m)) {
                  ++sent;
                    } else {
                  (void)pubs[p].progress();
                  std::this_thread::sleep_for(50us);
                    }
                }
              // 持续推进直到接收端完成消费（响应尾包 PTO / 重传）
              while (!done_rx.load(std::memory_order_acquire) &&
                     std::chrono::steady_clock::now() < deadline) {
                (void)pubs[p].progress();
                std::this_thread::sleep_for(100us);
                }
            });
        }

        std::array<std::uint32_t, kProducers> expected{0, 0, 0, 0};
        std::size_t total = 0;
        bool order_ok = true;
        const auto deadline = std::chrono::steady_clock::now() + 6s;
        while (total < kProducers * kPerProdVar && std::chrono::steady_clock::now() < deadline) {
            const std::size_t n = sub->poll([&](const Msg16& m) noexcept {
              if (m.producer >= kProducers || m.seq != expected[m.producer] ||
                  m.payload != ((static_cast<std::uint64_t>(m.producer) << 32u) | m.seq)) {
                order_ok = false;
                return;
                }
              ++expected[m.producer];
              ++total;
            });
            if (n == 0) std::this_thread::sleep_for(50us);
        }
        done_rx.store(true, std::memory_order_release);
        writers.clear();

        EXPECT_TRUE(order_ok);
        EXPECT_EQ(total, kProducers * kPerProdVar);
        for (std::size_t p = 0; p < kProducers; ++p) {
            EXPECT_EQ(expected[p], kPerProdVar);
        }
    }

    // 2. 定长 FixedChannel<Mpsc, Udp>：4 写线程 -> 1 读线程
    {
        constexpr std::uint32_t kPerProdFixed = 400;
        using FixedMpsc =
            salias::FixedChannel<salias::FixedTopology::Mpsc, Msg16Schema, 256, kProducers, 1,
                                 salias::Transport::Udp>;
        salias::UdpConfig rx_cfg{};
        rx_cfg.channel_id = 4002;
        rx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        auto rx_ch = FixedMpsc::create(rx_cfg);
        ASSERT_TRUE(rx_ch.has_value());
        auto sub = rx_ch->subscriber();
        ASSERT_TRUE(sub.has_value());

        salias::UdpConfig tx_cfg{};
        tx_cfg.channel_id = 4002;
        tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        tx_cfg.peer = rx_ch->local_endpoint();
        auto tx_ch = FixedMpsc::connect(tx_cfg);
        ASSERT_TRUE(tx_ch.has_value());

        std::vector<typename FixedMpsc::Publisher> pubs;
        std::set<int> fds;
        for (std::size_t p = 0; p < kProducers; ++p) {
            auto pub = tx_ch->publisher(p);
            ASSERT_TRUE(pub.has_value());
            fds.insert(pub->native_handle());
            pubs.push_back(std::move(*pub));
        }
        EXPECT_EQ(fds.size(), kProducers);

        std::atomic<bool> done_rx{false};
        std::vector<std::jthread> writers;
        for (std::size_t p = 0; p < kProducers; ++p) {
            writers.emplace_back([&, p]() {
              std::uint32_t sent = 0;
              const auto deadline = std::chrono::steady_clock::now() + 6s;
              while (sent < kPerProdFixed && std::chrono::steady_clock::now() < deadline) {
                Msg16 m{.producer = static_cast<std::uint32_t>(p),
                        .seq = sent,
                        .payload = 0xABC00000ull + (p * 10000u) + sent};
                if (pubs[p].send(m)) {
                  ++sent;
                    } else {
                  (void)pubs[p].progress();
                  std::this_thread::sleep_for(50us);
                    }
                }
              while (!done_rx.load(std::memory_order_acquire) &&
                     std::chrono::steady_clock::now() < deadline) {
                (void)pubs[p].progress();
                std::this_thread::sleep_for(100us);
                }
            });
        }

        std::array<std::uint32_t, kProducers> expected{0, 0, 0, 0};
        std::size_t total = 0;
        bool order_ok = true;
        const auto deadline = std::chrono::steady_clock::now() + 6s;
        while (total < kProducers * kPerProdFixed && std::chrono::steady_clock::now() < deadline) {
            const std::size_t n = sub->poll([&](const Msg16& m) noexcept {
              if (m.producer >= kProducers || m.seq != expected[m.producer]) {
                order_ok = false;
                return;
                }
              ++expected[m.producer];
              ++total;
            });
            if (n == 0) std::this_thread::sleep_for(50us);
        }
        done_rx.store(true, std::memory_order_release);
        writers.clear();

        EXPECT_TRUE(order_ok);
        EXPECT_EQ(total, kProducers * kPerProdFixed);
    }
}

TEST(UdpMpscMpmcTest, MultiThreadedMpmcMulticastAndMultiUnicast) {
    constexpr std::size_t kP = 2;
    constexpr std::size_t kC = 3;
    constexpr std::uint32_t kPerP = 250;

    // 1. Multicast MPMC：2 写线程 × 3 组播订阅者（Channel<FifoMpmc, Udp>）
    {
        const std::uint16_t mport = pick_unused_port_pair(1);
        salias::UdpConfig rx_cfg{};
        rx_cfg.channel_id = 4010;
        rx_cfg.num_producers = kP;
        rx_cfg.num_consumers = kC;
        rx_cfg.fanout = salias::UdpFanout::Multicast;
        rx_cfg.local = salias::EndpointAddress{"0.0.0.0", mport};
        rx_cfg.peer = salias::EndpointAddress{"239.255.14.10", mport};
        rx_cfg.multicast_interface = "127.0.0.1";
        rx_cfg.ring_bytes = 64u << 10;

        using MpmcChan =
            salias::Channel<salias::Mode::FifoMpmc, Msg16Schema, salias::Transport::Udp>;
        auto rx_ch = MpmcChan::create(rx_cfg);
        ASSERT_TRUE(rx_ch.has_value());
        std::vector<salias::Subscriber<salias::Mode::FifoMpmc, Msg16Schema, salias::Transport::Udp>>
            subs;
        for (std::size_t c = 0; c < kC; ++c) {
            auto s = rx_ch->subscriber();
            ASSERT_TRUE(s.has_value());
            subs.push_back(std::move(*s));
        }

        salias::UdpConfig tx_cfg = rx_cfg;
        tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        auto tx_ch = MpmcChan::connect(tx_cfg);
        ASSERT_TRUE(tx_ch.has_value());
        auto pub0 = tx_ch->publisher(0);
        auto pub1 = tx_ch->publisher(1);
        ASSERT_TRUE(pub0 && pub1);

        // 握手确保 3 个订阅者与 2 个生产者均完成就绪
        auto deadline = std::chrono::steady_clock::now() + 3s;
        std::array<bool, kC> sub_ready{false, false, false};
        while ((!sub_ready[0] || !sub_ready[1] || !sub_ready[2]) &&
               std::chrono::steady_clock::now() < deadline) {
            (void)pub0->progress();
            (void)pub1->progress();
            for (std::size_t c = 0; c < kC; ++c) {
                if (!sub_ready[c] && subs[c].wait_ready(2ms).has_value()) sub_ready[c] = true;
            }
        }
        ASSERT_TRUE(sub_ready[0] && sub_ready[1] && sub_ready[2]);

        std::atomic<bool> done{false};
        auto writer_fn = [&](auto& pub, std::uint32_t pid) {
            std::uint32_t sent = 0;
            const auto dl = std::chrono::steady_clock::now() + 6s;
            while (sent < kPerP && std::chrono::steady_clock::now() < dl) {
                Msg16 m{.producer = pid, .seq = sent, .payload = 1000u * pid + sent};
                if (pub.send(m)) {
                    ++sent;
                } else {
                    (void)pub.progress();
                    std::this_thread::sleep_for(50us);
                }
            }
            while (!done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
                (void)pub.progress();
                std::this_thread::sleep_for(100us);
            }
        };

        std::jthread t0([&]() { writer_fn(*pub0, 0u); });
        std::jthread t1([&]() { writer_fn(*pub1, 1u); });

        std::array<std::array<std::uint32_t, kP>, kC> exp{};
        std::array<std::size_t, kC> totals{0, 0, 0};
        bool ok = true;
        deadline = std::chrono::steady_clock::now() + 6s;
        while ((totals[0] < kP * kPerP || totals[1] < kP * kPerP || totals[2] < kP * kPerP) &&
               std::chrono::steady_clock::now() < deadline) {
            for (std::size_t c = 0; c < kC; ++c) {
                (void)subs[c].poll([&](const Msg16& m) noexcept {
                  if (m.producer >= kP || m.seq != exp[c][m.producer]) {
                    ok = false;
                    return;
                    }
                  ++exp[c][m.producer];
                  ++totals[c];
                });
            }
            std::this_thread::sleep_for(50us);
        }
        done.store(true, std::memory_order_release);
        t0.join();
        t1.join();

        EXPECT_TRUE(ok);
        for (std::size_t c = 0; c < kC; ++c) {
            EXPECT_EQ(totals[c], kP * kPerP);
        }
    }

    // 2. MultiUnicast MPMC：2 写线程 × 3 单播订阅者（FixedChannel<Mpmc, Udp>）
    {
        using FixedMpmc =
            salias::FixedChannel<salias::FixedTopology::Mpmc, Msg16Schema, 256, kP, kC,
                                 salias::Transport::Udp>;
        using FixedRxSingle =
            salias::FixedChannel<salias::FixedTopology::Mpsc, Msg16Schema, 256, kP, 1,
                                 salias::Transport::Udp>;
        std::vector<FixedRxSingle> rx_chs;
        std::vector<typename FixedRxSingle::Subscriber> subs;
        std::vector<salias::EndpointAddress> peers;
        for (std::size_t c = 0; c < kC; ++c) {
            salias::UdpConfig rcfg{};
            rcfg.channel_id = 4011;
            rcfg.fanout = salias::UdpFanout::MultiUnicast;
            rcfg.local = salias::EndpointAddress{"127.0.0.1", 0};
            auto ch = FixedRxSingle::create(rcfg);
            ASSERT_TRUE(ch.has_value());
            auto s = ch->subscriber();
            ASSERT_TRUE(s.has_value());
            peers.push_back(ch->local_endpoint());
            rx_chs.push_back(std::move(*ch));
            subs.push_back(std::move(*s));
        }

        salias::UdpConfig tx_cfg{};
        tx_cfg.channel_id = 4011;
        tx_cfg.fanout = salias::UdpFanout::MultiUnicast;
        tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        tx_cfg.unicast_peers = peers;
        auto tx_ch = FixedMpmc::connect(tx_cfg);
        ASSERT_TRUE(tx_ch.has_value());
        auto pub0 = tx_ch->publisher(0);
        auto pub1 = tx_ch->publisher(1);
        ASSERT_TRUE(pub0 && pub1);

        std::atomic<bool> done{false};
        auto writer_fn = [&](auto& pub, std::uint32_t pid) {
            std::uint32_t sent = 0;
            const auto dl = std::chrono::steady_clock::now() + 6s;
            while (sent < kPerP && std::chrono::steady_clock::now() < dl) {
                Msg16 m{.producer = pid, .seq = sent, .payload = 2000u * pid + sent};
                if (pub.send(m)) {
                    ++sent;
                } else {
                    (void)pub.progress();
                    std::this_thread::sleep_for(50us);
                }
            }
            while (!done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
                (void)pub.progress();
                std::this_thread::sleep_for(100us);
            }
        };
        std::jthread t0([&]() { writer_fn(*pub0, 0u); });
        std::jthread t1([&]() { writer_fn(*pub1, 1u); });

        std::array<std::array<std::uint32_t, kP>, kC> exp{};
        std::array<std::size_t, kC> totals{0, 0, 0};
        bool ok = true;
        const auto deadline = std::chrono::steady_clock::now() + 6s;
        while ((totals[0] < kP * kPerP || totals[1] < kP * kPerP || totals[2] < kP * kPerP) &&
               std::chrono::steady_clock::now() < deadline) {
            for (std::size_t c = 0; c < kC; ++c) {
                (void)subs[c].poll([&](const Msg16& m) noexcept {
                  if (m.producer >= kP || m.seq != exp[c][m.producer]) {
                    ok = false;
                    return;
                    }
                  ++exp[c][m.producer];
                  ++totals[c];
                });
            }
            std::this_thread::sleep_for(50us);
        }
        done.store(true, std::memory_order_release);
        t0.join();
        t1.join();

        EXPECT_TRUE(ok);
        for (std::size_t c = 0; c < kC; ++c) {
            EXPECT_EQ(totals[c], kP * kPerP);
        }
    }
}

TEST(UdpMpscMpmcTest, PortShardingRssMultiQueueMpmc) {
    // 4 生产者 × 2 组播订阅者，开启 port_sharding = true, num_rx_queues = 2：
    // producer 0,2 -> base_port+0；producer 1,3 -> base_port+1
    constexpr std::size_t kP = 4;
    constexpr std::size_t kC = 2;
    constexpr std::uint32_t kPerP = 200;
    const std::uint16_t base_port = pick_unused_port_pair(2);

    salias::UdpConfig rx_cfg{};
    rx_cfg.channel_id = 4020;
    rx_cfg.num_producers = kP;
    rx_cfg.num_consumers = kC;
    rx_cfg.fanout = salias::UdpFanout::Multicast;
    rx_cfg.local = salias::EndpointAddress{"0.0.0.0", base_port};
    rx_cfg.peer = salias::EndpointAddress{"239.255.14.20", base_port};
    rx_cfg.multicast_interface = "127.0.0.1";
    rx_cfg.port_sharding = true;
    rx_cfg.num_rx_queues = 2;
    rx_cfg.enable_crc32c = true;
    rx_cfg.ring_bytes = 64u << 10;

    using MpmcChan =
        salias::Channel<salias::Mode::FifoMpmc, Msg16Schema, salias::Transport::Udp>;
    auto rx_ch = MpmcChan::create(rx_cfg);
    ASSERT_TRUE(rx_ch.has_value());
    auto s0 = rx_ch->subscriber();
    auto s1 = rx_ch->subscriber();
    ASSERT_TRUE(s0 && s1);

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    auto tx_ch = MpmcChan::connect(tx_cfg);
    ASSERT_TRUE(tx_ch.has_value());

    std::vector<salias::Publisher<salias::Mode::FifoMpmc, Msg16Schema, salias::Transport::Udp>> pubs;
    for (std::size_t p = 0; p < kP; ++p) {
        auto pub = tx_ch->publisher(p);
        ASSERT_TRUE(pub.has_value());
        pubs.push_back(std::move(*pub));
    }

    std::atomic<bool> done{false};
    std::vector<std::jthread> writers;
    for (std::size_t p = 0; p < kP; ++p) {
        writers.emplace_back([&, p]() {
          std::uint32_t sent = 0;
          const auto dl = std::chrono::steady_clock::now() + 6s;
          while (sent < kPerP && std::chrono::steady_clock::now() < dl) {
            Msg16 m{.producer = static_cast<std::uint32_t>(p),
                    .seq = sent,
                    .payload = 0x55000000ull + p * 1000u + sent};
            if (pubs[p].send(m)) {
              ++sent;
                } else {
              (void)pubs[p].progress();
              std::this_thread::sleep_for(50us);
                }
            }
          while (!done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
            (void)pubs[p].progress();
            std::this_thread::sleep_for(100us);
            }
        });
    }

    std::array<std::array<std::uint32_t, kP>, kC> exp{};
    std::array<std::size_t, kC> totals{0, 0};
    bool ok = true;
    const auto deadline = std::chrono::steady_clock::now() + 6s;
    while ((totals[0] < kP * kPerP || totals[1] < kP * kPerP) &&
           std::chrono::steady_clock::now() < deadline) {
        auto drain = [&](auto& sub, std::size_t ci) {
            (void)sub.poll([&](const Msg16& m) noexcept {
              if (m.producer >= kP || m.seq != exp[ci][m.producer]) {
                ok = false;
                return;
                }
              ++exp[ci][m.producer];
              ++totals[ci];
            });
        };
        drain(*s0, 0);
        drain(*s1, 1);
        std::this_thread::sleep_for(50us);
    }
    done.store(true, std::memory_order_release);
    writers.clear();

    EXPECT_TRUE(ok);
    EXPECT_EQ(totals[0], kP * kPerP);
    EXPECT_EQ(totals[1], kP * kPerP);
}

TEST(UdpMpscMpmcTest, BothModeMultiProducerOrderedMpmcHostTrunkingPreservesGlobalOrder) {
    // Host A：2 个并发生产者写入 OrderedMpmc Both 通道 ->
    //   1) 本机纯 Transport::Ipc::connect(shm_name) 消费者读取严格全局序；
    //   2) Host A 后台单干线 Egress 将 2 写者合并为单条高密度 UDP 干线发往 Host B；
    // 断言：本机 SHM 序列与远端 UDP 序列的 (producer, seq) 全局顺序 100% 逐条一致！
    constexpr std::uint32_t kPerP = 300;
    constexpr std::size_t kTotal = 2 * kPerP;

    using RemoteRx =
        salias::Channel<salias::Mode::FifoSpsc, Msg16Schema, salias::Transport::Udp>;
    salias::UdpConfig rcfg{};
    rcfg.channel_id = 4030;
    rcfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    auto remote_ch = RemoteRx::create(rcfg);
    ASSERT_TRUE(remote_ch.has_value());
    auto remote_sub = remote_ch->subscriber();
    ASSERT_TRUE(remote_sub.has_value());

    const std::string shm_name = unique_shm_name("ord-trunk");
    using BothOrdered =
        salias::Channel<salias::Mode::OrderedMpmc, Msg16Schema, salias::Transport::Both>;
    salias::BothConfig bcfg{};
    bcfg.shm.name = shm_name;
    bcfg.shm.capacity = 256u << 10;
    bcfg.shm.num_producers = 2;
    bcfg.shm.num_consumers = 1;  // 本机 Ipc 使用一个槽，出站桥另有专用槽。
    bcfg.udp.channel_id = 4030;
    bcfg.udp.local = salias::EndpointAddress{"127.0.0.1", 0};
    bcfg.udp.peer = remote_ch->local_endpoint();
    bcfg.drive_mode = salias::BothDriveMode::DedicatedThread;

    auto both_ch = BothOrdered::create(bcfg);
    ASSERT_TRUE(both_ch.has_value());
    auto pub0 = both_ch->publisher();
    auto pub1 = both_ch->publisher();
    ASSERT_TRUE(pub0 && pub1);

    using PureIpc =
        salias::Channel<salias::Mode::OrderedMpmc, Msg16Schema, salias::Transport::Ipc>;
    auto local_ipc = PureIpc::connect(shm_name);
    ASSERT_TRUE(local_ipc.has_value());
    auto local_sub = local_ipc->subscriber();
    ASSERT_TRUE(local_sub.has_value());

    // 等待远端干线握手就绪
    ASSERT_TRUE(remote_sub->wait_ready(2s).has_value());

    auto write_fn = [&](auto& pub, std::uint32_t pid) {
        for (std::uint32_t s = 0; s < kPerP; ++s) {
            Msg16 m{.producer = pid, .seq = s, .payload = (static_cast<std::uint64_t>(pid) << 32u) | s};
            while (!pub.send(m)) {
                std::this_thread::sleep_for(50us);
            }
        }
    };
    std::jthread w0([&]() { write_fn(*pub0, 0u); });
    std::jthread w1([&]() { write_fn(*pub1, 1u); });

    std::vector<std::uint64_t> local_order;
    std::vector<std::uint64_t> remote_order;
    local_order.reserve(kTotal);
    remote_order.reserve(kTotal);

    const auto deadline = std::chrono::steady_clock::now() + 6s;
    while ((local_order.size() < kTotal || remote_order.size() < kTotal) &&
           std::chrono::steady_clock::now() < deadline) {
        while (auto v = local_sub->try_recv_copy()) {
            if (!v->has_value()) break;
            local_order.push_back((*v)->payload);
        }
        while (auto v = remote_sub->try_recv_copy()) {
            if (!v->has_value()) break;
            remote_order.push_back((*v)->payload);
        }
        std::this_thread::sleep_for(50us);
    }
    w0.join();
    w1.join();

    ASSERT_EQ(local_order.size(), kTotal);
    ASSERT_EQ(remote_order.size(), kTotal);
    // 核心断言：OrderedMpmc 本机 SHM 消费者与远端 UDP 干线消费者看到完全一致的全局确定性顺序！
    EXPECT_EQ(local_order, remote_order);
    EXPECT_EQ(both_ch->forwarded_messages(), kTotal);

    // 同理验证 FixedChannel<Mpmc, Both> 2 写者主机汇聚干线
    using RemoteFixedRx =
        salias::FixedChannel<salias::FixedTopology::Spsc, Msg16Schema, 256, 1, 1,
                             salias::Transport::Udp>;
    salias::UdpConfig frcfg{};
    frcfg.channel_id = 4031;
    frcfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    auto rf_ch = RemoteFixedRx::create(frcfg);
    ASSERT_TRUE(rf_ch.has_value());
    auto rf_sub = rf_ch->subscriber();
    ASSERT_TRUE(rf_sub.has_value());

    const std::string fshm = unique_shm_name("fixed-trunk");
    using BothFixedMpmc =
        salias::FixedChannel<salias::FixedTopology::Mpmc, Msg16Schema, 256, 2, 2,
                             salias::Transport::Both>;
    salias::BothConfig fbcfg{};
    fbcfg.shm.name = fshm;
    fbcfg.udp.channel_id = 4031;
    fbcfg.udp.local = salias::EndpointAddress{"127.0.0.1", 0};
    fbcfg.udp.peer = rf_ch->local_endpoint();
    fbcfg.drive_mode = salias::BothDriveMode::DedicatedThread;

    auto fb_ch = BothFixedMpmc::create(fbcfg);
    ASSERT_TRUE(fb_ch.has_value());
    auto fp0 = fb_ch->publisher(0);
    auto fp1 = fb_ch->publisher(1);
    ASSERT_TRUE(fp0 && fp1);

    using PureFixedIpc =
        salias::FixedChannel<salias::FixedTopology::Mpmc, Msg16Schema, 256, 2, 2,
                             salias::Transport::Ipc>;
    auto flocal = PureFixedIpc::connect(fshm);
    ASSERT_TRUE(flocal.has_value());
    auto flocal_sub = flocal->subscriber(0);
    ASSERT_TRUE(flocal_sub.has_value());
    ASSERT_TRUE(rf_sub->wait_ready(2s).has_value());

    std::jthread fw0([&]() { write_fn(*fp0, 0u); });
    std::jthread fw1([&]() { write_fn(*fp1, 1u); });

    std::array<std::uint32_t, 2> local_exp{0, 0};
    std::array<std::uint32_t, 2> remote_exp{0, 0};
    std::size_t lcnt = 0;
    std::size_t rcnt = 0;
    bool fok = true;
    const auto dl2 = std::chrono::steady_clock::now() + 6s;
    while ((lcnt < kTotal || rcnt < kTotal) && std::chrono::steady_clock::now() < dl2) {
        (void)flocal_sub->poll([&](const Msg16& m) noexcept {
          if (m.producer >= 2 || m.seq != local_exp[m.producer]) fok = false;
          else ++local_exp[m.producer];
          ++lcnt;
        });
        (void)rf_sub->poll([&](const Msg16& m) noexcept {
          if (m.producer >= 2 || m.seq != remote_exp[m.producer]) fok = false;
          else ++remote_exp[m.producer];
          ++rcnt;
        });
        std::this_thread::sleep_for(50us);
    }
    fw0.join();
    fw1.join();

    EXPECT_TRUE(fok);
    EXPECT_EQ(lcnt, kTotal);
    EXPECT_EQ(rcnt, kTotal);
    EXPECT_EQ(fb_ch->forwarded_messages(), kTotal);
}

TEST(UdpMpscMpmcTest, AsymmetricCrcIsolatesBadProducerAndEphemeralPortShardingPrebindsAllQueues) {
    using Chan = salias::Channel<salias::Mode::FifoMpsc, Msg16Schema, salias::Transport::Udp>;

    // 1) BUG-08: MPSC 多生产者开启 CRC32C 时，未开启 CRC 的生产者立即收到 RESET(BadConfig)，不拖累健康生产者
    {
        salias::UdpConfig rx_cfg{
            .channel_id = 4090,
            .num_producers = 2,
            .enable_crc32c = true,
        };
        auto rx = Chan::create(rx_cfg).value();
        auto sub = rx.subscriber().value();

        salias::UdpConfig good_tx = rx_cfg;
        good_tx.peer = rx.local_endpoint();
        auto p0 = Chan::connect(good_tx).value().publisher(0).value();
        ASSERT_TRUE(sub.wait_ready(1s));
        ASSERT_TRUE(p0.wait_ready(1s));

        salias::UdpConfig bad_tx = good_tx;
        bad_tx.enable_crc32c = false;
        auto p1 = Chan::connect(bad_tx).value().publisher(1).value();

        salias::Error p1_err = salias::Error::Ok;
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (p1_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(sub.progress().has_value());
            if (auto r = p1.progress(); !r) p1_err = r.error();
            std::this_thread::sleep_for(100us);
        }
        EXPECT_EQ(p1_err, salias::Error::BadConfig);

        // 健康生产者 p0 继续正常收发
        ASSERT_TRUE(p0.send(Msg16{.producer = 0, .seq = 77, .payload = 777}).has_value());
        ASSERT_TRUE(p0.progress().has_value());
        std::optional<Msg16> got;
        while (!got && std::chrono::steady_clock::now() < deadline) {
            (void)p0.progress();
            got = sub.try_recv_copy().value();
        }
        ASSERT_TRUE(got.has_value());
        EXPECT_EQ(got->seq, 77u);
    }

    // 2) BUG-15e.2: local.port == 0 配合 port_sharding = true, num_rx_queues = 4 在 create 阶段原子预绑全部连续队列
    {
        salias::UdpConfig cfg{
            .channel_id = 4091,
            .num_producers = 4,
            .port_sharding = true,
            .num_rx_queues = 4,
        };
        cfg.local = {"127.0.0.1", 0};
        auto rx = Chan::create(cfg);
        ASSERT_TRUE(rx.has_value());
        EXPECT_NE(rx->local_endpoint().port, 0u);
        EXPECT_LE(static_cast<std::uint32_t>(rx->local_endpoint().port) + 3u, 65535u);
        auto sub = rx->subscriber();
        ASSERT_TRUE(sub.has_value());
    }
}

TEST(UdpMpscMpmcTest, UnconnectedBroadcastSendFailureDoesNotLatchSendErrnoOnSharedSocket) {
    // BUG-09: 未开启 SO_BROADCAST 的未连接套接字向广播目标 255.255.255.255 发送返回 EACCES，
    // 不得永久锁存 send_errno_ 杀死后续健康对端通信。
    auto rx_sock = salias::udp::UdpSocket::open_unicast({"127.0.0.1", 0}).value();
    auto tx_sock = salias::udp::UdpSocket::open_unicast({"127.0.0.1", 0}).value();
    const auto good_peer = salias::udp::parse_ipv4_endpoint(rx_sock.local_endpoint()).value();
    const auto bcast_peer = salias::udp::parse_ipv4_endpoint({"255.255.255.255", 9999}).value();

    std::array<std::byte, 8> payload{std::byte{0x42}};
    salias::udp::OutgoingDatagram bad{};
    bad.peer = &bcast_peer;
    bad.iov[0] = {payload.data(), payload.size()};
    bad.iov_count = 1;
    auto r_bad = tx_sock.send_one(bad);
    ASSERT_TRUE(r_bad.has_value());
    EXPECT_EQ(tx_sock.send_errno(), 0);

    salias::udp::OutgoingDatagram good{};
    good.peer = &good_peer;
    good.iov[0] = {payload.data(), payload.size()};
    good.iov_count = 1;
    std::array<salias::udp::OutgoingDatagram, 2> batch{bad, good};
    auto r_batch = tx_sock.send_batch(batch);
    ASSERT_TRUE(r_batch.has_value());
    EXPECT_EQ(*r_batch, 2u);
    EXPECT_EQ(tx_sock.send_errno(), 0);

    std::array<std::byte, 64> recv_buf{};
    salias::udp::IncomingDatagram in{.buffer = recv_buf.data(), .capacity = recv_buf.size()};
    const auto deadline = std::chrono::steady_clock::now() + 500ms;
    std::size_t got = 0;
    while (got == 0 && std::chrono::steady_clock::now() < deadline) {
        got = rx_sock.recv_batch(std::span(&in, 1)).value();
    }
    EXPECT_EQ(got, 1u);
}

}  // namespace
