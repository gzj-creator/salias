#include "salias/salias.hpp"
#include "udp/udp_spmc_engine.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct Tick24 {
    std::uint64_t seq = 0;
    std::uint64_t px = 0;
    std::uint32_t qty = 0;
    std::uint32_t venue = 0;
};
static_assert(sizeof(Tick24) == 24);

using Tick24Schema = salias::Schema<Tick24, 0x53504D433234ULL, 1>;

// 统计 + 可选丢包代理：用于精确测量 MultiUnicast 单点定向重传（验证健康节点收到 0 个 RETRANSMIT 包）
class CountingUdpProxy {
public:
    CountingUdpProxy(salias::EndpointAddress real_rx, std::uint32_t drop_every_nth_data)
        : drop_every_(drop_every_nth_data) {
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        const int flags = ::fcntl(fd_, F_GETFL, 0);
        (void)::fcntl(fd_, F_SETFL, flags | O_NONBLOCK);

        sockaddr_in bind_addr{};
        bind_addr.sin_family = AF_INET;
        (void)::inet_pton(AF_INET, "127.0.0.1", &bind_addr.sin_addr);
        bind_addr.sin_port = 0;
        (void)::bind(fd_, reinterpret_cast<const sockaddr*>(&bind_addr), sizeof(bind_addr));

        sockaddr_in actual{};
        socklen_t len = sizeof(actual);
        (void)::getsockname(fd_, reinterpret_cast<sockaddr*>(&actual), &len);
        proxy_ep_ = salias::EndpointAddress{"127.0.0.1", ntohs(actual.sin_port)};

        rx_addr_.sin_family = AF_INET;
        (void)::inet_pton(AF_INET, real_rx.address.c_str(), &rx_addr_.sin_addr);
        rx_addr_.sin_port = htons(real_rx.port);

        worker_ = std::jthread([this](std::stop_token st) { run(st); });
    }

    ~CountingUdpProxy() {
        worker_.request_stop();
        if (worker_.joinable()) worker_.join();
        if (fd_ >= 0) ::close(fd_);
    }

    [[nodiscard]] salias::EndpointAddress endpoint() const noexcept { return proxy_ep_; }
    [[nodiscard]] std::uint32_t dropped_packets() const noexcept {
        return dropped_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint32_t retransmit_packets() const noexcept {
        return retransmits_.load(std::memory_order_relaxed);
    }

private:
    void run(std::stop_token st) {
        std::array<std::uint8_t, 9216> buf{};
        std::uint32_t data_seen = 0;

        while (!st.stop_requested()) {
            sockaddr_in sender{};
            socklen_t slen = sizeof(sender);
            const ssize_t n = ::recvfrom(fd_, buf.data(), buf.size(), 0,
                                         reinterpret_cast<sockaddr*>(&sender), &slen);
            if (n < 0) {
                std::this_thread::sleep_for(50us);
                continue;
            }

            if (sender.sin_port == rx_addr_.sin_port) {
                if (tx_known_) {
                    (void)::sendto(fd_, buf.data(), static_cast<std::size_t>(n), 0,
                                   reinterpret_cast<const sockaddr*>(&tx_addr_), sizeof(tx_addr_));
                }
                continue;
            }

            tx_addr_ = sender;
            tx_known_ = true;

            if (n >= 24) {
                const std::uint8_t kind = buf[2] & 0x0Fu;
                const std::uint8_t flags = buf[3];
                const std::uint16_t payload_len =
                    static_cast<std::uint16_t>(buf[6]) | (static_cast<std::uint16_t>(buf[7]) << 8u);
                if (kind == 3 && payload_len > 0) {
                    if ((flags & (1u << 3u)) != 0) {
                        retransmits_.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        ++data_seen;
                        if (drop_every_ > 0 && (data_seen % drop_every_) == 0) {
                            dropped_.fetch_add(1, std::memory_order_relaxed);
                            continue;
                        }
                    }
                }
            }

            (void)::sendto(fd_, buf.data(), static_cast<std::size_t>(n), 0,
                           reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));
        }
    }

    int fd_ = -1;
    std::uint32_t drop_every_ = 0;
    salias::EndpointAddress proxy_ep_{};
    sockaddr_in rx_addr_{};
    sockaddr_in tx_addr_{};
    bool tx_known_ = false;
    std::atomic<std::uint32_t> dropped_{0};
    std::atomic<std::uint32_t> retransmits_{0};
    std::jthread worker_;
};

std::uint16_t pick_unused_port() {
    const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    (void)::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    addr.sin_port = 0;
    (void)::bind(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr));
    sockaddr_in actual{};
    socklen_t len = sizeof(actual);
    (void)::getsockname(fd, reinterpret_cast<sockaddr*>(&actual), &len);
    const std::uint16_t port = ntohs(actual.sin_port);
    ::close(fd);
    return port;
}

std::string unique_shm_name(const char* tag) {
    static std::atomic<std::uint32_t> seq{1};
    return std::string("salias-p3-") + tag + "-" + std::to_string(::getpid()) + "-" +
           std::to_string(seq.fetch_add(1, std::memory_order_relaxed));
}

TEST(UdpRingsUnitTest, LateReadyCannotReviveEvictedPreRegistration) {
    using namespace salias::udp;
    static_assert(subscriber_token(0x8000'0000u) != 0);
    static_assert(subscriber_token(0xffff'ffffu) == 0x7fff'ffffu);
    using Status = RemoteConsumerTable::UpsertStatus;
    RemoteConsumerTable table(2);
    const auto ep = parse_ipv4_endpoint({"127.0.0.1", 9090}).value();
    table.pre_register_peer(ep);
    EXPECT_EQ(table.evict_slow_consumers(1, 16, 2, {}), 0u);
    ASSERT_EQ(table.evict_slow_consumers(4, 16, 2, {}), 1u);
    EXPECT_EQ(table.upsert(42, ep, 0, 4096, 16, 5), Status::AlreadyEvicted);
    EXPECT_EQ(table.upsert(42, ep, 0, 4096, 16, 5, false), Status::AlreadyEvicted);
    EXPECT_TRUE(table.is_evicted(42, ep));
    EXPECT_EQ(table.active_count(), 0u);
}

TEST(UdpSpmcTest, LateReadyAfterPreHandshakeEvictionLeavesOnlyHealthyPeer) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 3047, .num_consumers = 2,
        .fanout = salias::UdpFanout::MultiUnicast, .ring_bytes = 16384,
        .slow_consumer_timeout = 50ms};
    auto fast = Raw::create(cfg).value().subscriber(0).value();
    auto slow = Raw::create(cfg).value().subscriber(1).value();
    cfg.unicast_peers = {fast.local_endpoint(), slow.local_endpoint()};
    auto tx = Raw::connect(cfg).value();
    auto pub = tx.publisher().value();
    ASSERT_TRUE(fast.wait_ready(1s));
    ASSERT_TRUE(pub.progress());
    ASSERT_FALSE(pub.wait_ready(0ms));
    ASSERT_EQ(tx.connected_consumer_count(), 2u);
    const std::vector<std::byte> payload(4088);
    ASSERT_TRUE(pub.send(payload));
    ASSERT_TRUE(pub.progress());
    const auto limit = std::chrono::steady_clock::now() + 1s;
    while (tx.connected_consumer_count() == 2 && std::chrono::steady_clock::now() < limit) {
        if (auto msg = fast.try_recv()) fast.release(*msg);
        ASSERT_TRUE(pub.progress());
        std::this_thread::sleep_for(100us);
    }
    ASSERT_EQ(tx.connected_consumer_count(), 1u);
    // 现在才让慢端处理积压的 HELLO 和 RESET，确认其 READY 不会重新占用窗口。
    auto status = slow.progress();
    while (status && std::chrono::steady_clock::now() < limit) status = slow.progress();
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::SessionLost);
    ASSERT_TRUE(pub.progress());
    EXPECT_EQ(tx.connected_consumer_count(), 1u);
    EXPECT_TRUE(pub.wait_ready(0ms));
}

TEST(UdpSpmcTest, NonzeroReaderUsesAdvertisedPortAndReopenCannotDuplicatePeer) {
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 64, 1, 2,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 3044, .fanout = salias::UdpFanout::MultiUnicast};
    auto rx = Fixed::create(cfg).value();
    cfg.unicast_peers = {rx.local_endpoint()};
    auto tx = Fixed::connect(cfg).value();
    auto pub = tx.publisher().value();
    {
        auto sub = rx.subscriber(1).value();
        EXPECT_EQ(sub.local_endpoint(), rx.local_endpoint());
        ASSERT_TRUE(sub.wait_ready(1s));
        ASSERT_TRUE(pub.wait_ready(1s));
        ASSERT_TRUE(pub.send(Tick24{.seq = 1}));
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        std::optional<Tick24> msg;
        while (!msg && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress());
            msg = sub.try_recv_copy().value();
        }
        ASSERT_TRUE(msg);
        EXPECT_EQ(msg->seq, 1u);
    }
    auto next = rx.subscriber(1).value();
    ASSERT_TRUE(pub.wait_ready(1s));
    ASSERT_TRUE(next.wait_ready(1s));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (pub.progress() && std::chrono::steady_clock::now() < deadline) (void)next.progress();
    auto error = pub.progress();
    ASSERT_FALSE(error);
    EXPECT_EQ(error.error(), salias::Error::SessionLost);
    EXPECT_EQ(tx.connected_consumer_count(), 0u);
}

TEST(UdpSpmcTest, RejectsUntrackedAndDuplicateTargets) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 3045, .fanout = salias::UdpFanout::MultiUnicast};
    cfg.unicast_peers = {{"127.0.0.1", 12345}, {"127.0.0.1", 12346}};
    EXPECT_FALSE(Raw::connect(cfg));
    cfg.num_consumers = 2;
    EXPECT_TRUE(Raw::connect(cfg));
    cfg.unicast_peers.back() = cfg.unicast_peers.front();
    EXPECT_FALSE(Raw::connect(cfg));
    cfg.unicast_peers.clear();
    cfg.num_consumers = 65;
    EXPECT_FALSE(Raw::connect(cfg));
}

TEST(UdpSpmcTest, ReservedPeerRetriesHandshakeAndSurvivesDelayedReadyAndNak) {
    using namespace salias::udp;
    salias::UdpConfig cfg{.channel_id = 3097, .num_consumers = 1,
        .fanout = salias::UdpFanout::MultiUnicast, .mtu_bytes = 512};
    auto remote = UdpSocket::open_unicast({}).value();
    const std::array peers{parse_ipv4_endpoint(remote.local_endpoint()).value()};
    std::array<std::byte, 8192> storage{};
    salias::detail::udp::UdpVarTxRing ring({}, storage.data(), 4096);
    std::atomic<std::uint32_t> members{0};
    UdpSpmcTxCore core(cfg, salias::detail::kRawPayloadSchema, 6, false, 1, 4096,
                       UdpSocket::open_unicast({}).value(), {}, peers, 0, &members, 0);
    core.bind_var_ring(&ring);
    core.send_initial_hello();
    RecvBatchArena arena(512);
    auto packets = arena.prepare();
    auto wait_readable = [](int fd) {
        pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
        (void)::poll(&pfd, 1, 200);
    };
    wait_readable(remote.native_handle());
    ASSERT_EQ(remote.recv_batch(packets).value(), 1u);
    SludHeader hello{};
    std::memcpy(&hello, packets[0].buffer, sizeof(hello));
    ASSERT_EQ(unpack_kind(hello.ver_kind), PacketKind::Hello);
    const auto target = packets[0].sender;
    auto send_control = [&](PacketKind kind, const auto& body) {
        PreparedPacket pkt{};
        pkt.header = hello;
        pkt.header.ver_kind = make_ver_kind(kind);
        pkt.header.payload_bytes = sizeof(body);
        pkt.slice1 = std::as_bytes(std::span(&body, 1));
        OutgoingDatagram out{.peer = &target};
        fill_outgoing_iov(out, pkt);
        ASSERT_TRUE(remote.send_one(out).value());
        wait_readable(core.native_handle());
        ASSERT_TRUE(core.step(false));
    };
    auto check_replies = [&](bool expect_hello) {
        if (expect_hello) wait_readable(remote.native_handle());
        const auto n = remote.recv_batch(packets).value();
        bool saw_hello = false;
        for (std::size_t i = 0; i < n; ++i) {
            SludHeader h{};
            std::memcpy(&h, packets[i].buffer, sizeof(h));
            EXPECT_NE(unpack_kind(h.ver_kind), PacketKind::Reset);
            if (unpack_kind(h.ver_kind) == PacketKind::Hello) saw_hello = true;
        }
        EXPECT_EQ(saw_hello, expect_hello);
    };

    // 唯一的静态槽已经预留。分别模拟 HELLO 丢失及 READY 丢失后先收到 SM。
    ASSERT_TRUE(ring.try_push(std::array<std::byte, 8>{}));
    ASSERT_TRUE(core.step(true));
    ASSERT_EQ(ring.sent_cursor(), 16u);
    wait_readable(remote.native_handle());
    ASSERT_GT(remote.recv_batch(packets).value(), 0u);
    send_control(PacketKind::Nak, NakBody{.token_and_flags = kNakFlagNeedHello | 42u});
    check_replies(true);
    const SmBody sm{.consumed_pos = 16, .window_capacity = 4096, .subscriber_token = 42};
    send_control(PacketKind::Sm, sm);
    check_replies(true);
    EXPECT_FALSE(core.is_peer_ready());
    EXPECT_EQ(ring.acked_head(), 0u);

    const ReadyBody ready{.window_capacity = 4096, .subscriber_token = 42};
    send_control(PacketKind::Ready, ready);
    ASSERT_TRUE(core.is_peer_ready());
    send_control(PacketKind::Sm, sm);
    ASSERT_EQ(ring.acked_head(), 16u);
    // 重复的 READY 和此前请求补包的 NAK 晚于 SM 到达。
    send_control(PacketKind::Ready, ready);
    send_control(PacketKind::Nak, NakBody{.missing_len = 16, .token_and_flags = 42});
    check_replies(false);
    EXPECT_TRUE(core.is_peer_ready());
    EXPECT_EQ(members.load(), 1u);
    EXPECT_EQ(ring.acked_head(), 16u);
    ASSERT_TRUE(ring.try_push(std::array<std::byte, 8>{}));
    ASSERT_TRUE(core.step(true));
    EXPECT_EQ(ring.sent_cursor(), 32u);
}

TEST(UdpSpmcTest, LastEvictionDuringPartialSendUsesFrameBoundary) {
    using namespace salias::udp;
    using namespace salias::detail::udp;
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 3046, .num_consumers = 2,
        .fanout = salias::UdpFanout::Multicast, .ring_bytes = 16384,
        .mtu_bytes = 512, .slow_consumer_timeout = 20ms};
    cfg.peer = {"239.255.10.31", pick_unused_port()};
    cfg.multicast_interface = "127.0.0.1";
    auto rx = Raw::create(cfg).value();
    auto first = rx.subscriber(0).value();
    auto socket = UdpSocket::open_multicast_tx(cfg.local, cfg.multicast_interface, 1, true).value();
    const auto group = parse_ipv4_endpoint(cfg.peer).value();
    std::array<std::byte, 32768> storage{};
    UdpVarTxRing ring({}, storage.data(), 16384);
    std::atomic<std::uint32_t> members{0};
    UdpSpmcTxCore core(cfg, salias::detail::kRawPayloadSchema, 6, false, 1, 16384,
                       std::move(socket), group, {}, 0, &members, 0);
    core.bind_var_ring(&ring);
    core.send_initial_hello();
    ASSERT_TRUE(first.wait_ready(1s));
    ASSERT_TRUE(core.wait_ready(1s));
    ASSERT_TRUE(ring.try_push(std::vector<std::byte>(1200, std::byte{0x7f})));
    ring.advance_sent(core.max_payload_bytes());  // 模拟内核只接收第一个分片。
    ASSERT_TRUE(core.step(false));
    std::this_thread::sleep_for(30ms);
    ASSERT_TRUE(core.step(false));
    ASSERT_EQ(members.load(), 0u);
    ASSERT_EQ(ring.acked_head(), ring.committed_tail());
    ASSERT_EQ(ring.sent_cursor(), ring.committed_tail());
    auto late = rx.subscriber(1).value();
    core.send_initial_hello();
    ASSERT_TRUE(late.wait_ready(1s));
    ASSERT_TRUE(core.wait_ready(1s));
    const int value = 42;
    ASSERT_TRUE(ring.try_push(salias::detail::as_bytes(value)));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(core.step(true));
        if (auto got = late.try_recv_copy<int>().value()) {
            EXPECT_EQ(*got, value);
            return;
        }
    }
    FAIL() << "late member could not decode the first complete frame";
}

TEST(UdpRingsUnitTest, EvictedMembersDoNotUseActiveSlots) {
    using Table = salias::udp::RemoteConsumerTable;
    using Status = Table::UpsertStatus;
    Table table(2);
    const auto ep = salias::udp::parse_ipv4_endpoint({"127.0.0.1", 9090}).value();
    ASSERT_EQ(table.upsert(1, ep, 16, 4096, 16, 1), Status::Added);
    for (std::uint32_t token = 2; token < 160; ++token) {
        ASSERT_EQ(table.upsert(token, ep, 0, 4096, 16, 1), Status::Added);
        ASSERT_TRUE(table.full());
        ASSERT_EQ(table.evict_slow_consumers(4, 16, 2, {}), 1u);
        EXPECT_EQ(table.upsert(token, ep, 0, 4096, 16, 5), Status::AlreadyEvicted);
        EXPECT_EQ(table.ready_count(), 1u);
        EXPECT_EQ(table.min_consumed_pos(), 16u);
    }
}

TEST(UdpSpmcTest, MulticastPublisherReportsItsBoundSocket) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 64, 1, 2,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg;
    cfg.channel_id = 3041;
    cfg.fanout = salias::UdpFanout::Multicast;
    cfg.multicast_interface = "127.0.0.1";
    cfg.peer = {"239.255.10.27", pick_unused_port()};
    cfg.local = {"0.0.0.0", 0};
    auto check = [](auto ch, const salias::EndpointAddress& expected) {
        const auto endpoint = ch.local_endpoint();
        auto pub = ch.publisher().value();
        sockaddr_in actual{};
        socklen_t length = sizeof(actual);
        ASSERT_EQ(::getsockname(pub.native_handle(), reinterpret_cast<sockaddr*>(&actual), &length), 0);
        EXPECT_EQ(endpoint, ch.local_endpoint());
        EXPECT_EQ(pub.local_endpoint(), endpoint);
        EXPECT_EQ(endpoint.address, expected.address);
        EXPECT_EQ(endpoint.address, ::inet_ntoa(actual.sin_addr));
        EXPECT_EQ(endpoint.port, ntohs(actual.sin_port));
        EXPECT_NE(endpoint.port, 0u);
        if (expected.port) {
            EXPECT_EQ(endpoint.port, expected.port);
        }
    };
    check(Raw::connect(cfg).value(), cfg.local);
    check(Fixed::connect(cfg).value(), cfg.local);
    cfg.control_local = {"127.0.0.1", pick_unused_port()};
    check(Raw::connect(cfg).value(), cfg.control_local);
    check(Fixed::connect(cfg).value(), cfg.control_local);
}

TEST(UdpSpmcTest, MulticastDiscoversNewSubscriberWhileIdle) {
    using Channel = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                    salias::Transport::Udp>;
    salias::UdpConfig cfg;
    cfg.channel_id = 3042;
    cfg.num_consumers = 3;
    cfg.fanout = salias::UdpFanout::Multicast;
    cfg.multicast_interface = "127.0.0.1";
    cfg.peer = {"239.255.10.28", pick_unused_port()};
    cfg.enable_crc32c = true;
    auto rx = Channel::create(cfg).value();
    auto first = rx.subscriber().value();
    auto tx = Channel::connect(cfg).value();
    auto pub = tx.publisher().value();
    ASSERT_TRUE(first.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    auto await_member = [&](auto& sub, std::uint32_t count) {
        const auto deadline = std::chrono::steady_clock::now() + 250ms;
        while (tx.connected_consumer_count() < count && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress());
            ASSERT_TRUE(first.progress());
            ASSERT_TRUE(sub.progress());
            std::this_thread::sleep_for(200us);
        }
        ASSERT_EQ(tx.connected_consumer_count(), count);
        ASSERT_TRUE(sub.wait_ready(0ms));
    };
    // 尚未发过 DATA，不存在尾包探测或 NAK 触发的 HELLO。
    auto second = rx.subscriber().value();
    ASSERT_NO_FATAL_FAILURE(await_member(second, 2));
    auto receive = [&](auto& sub) {
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        do {
            (void)pub.progress();
            if (auto msg = sub.template try_recv_copy<int>().value()) return *msg;
        } while (std::chrono::steady_clock::now() < deadline);
        return -1;
    };
    ASSERT_TRUE(pub.send(42));
    ASSERT_EQ(receive(first), 42);
    ASSERT_EQ(receive(second), 42);

    auto third = rx.subscriber().value();
    ASSERT_NO_FATAL_FAILURE(await_member(third, 3));
    ASSERT_TRUE(pub.send(43));
    EXPECT_EQ(receive(first), 43);
    EXPECT_EQ(receive(second), 43);
    EXPECT_EQ(receive(third), 43);
}

TEST(UdpSpmcTest, PartialMultiUnicastHandshakeKeepsConservativeWindow) {
    using Channel = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                    salias::Transport::Udp>;
    const auto window = std::max<std::size_t>(16384, ::getpagesize());
    salias::UdpConfig cfg{.channel_id = 3043, .ring_bytes = 4 * window};
    cfg.mtu_bytes = 1200;
    auto large = Channel::create(cfg).value();
    auto first = large.subscriber().value();
    cfg.ring_bytes = window;
    cfg.mtu_bytes = 512;
    auto small = Channel::create(cfg).value();
    auto second = small.subscriber().value();
    cfg.ring_bytes = 4 * window;
    cfg.num_consumers = 2;
    cfg.fanout = salias::UdpFanout::MultiUnicast;
    cfg.mtu_bytes = 0;
    cfg.unicast_peers = {large.local_endpoint(), small.local_endpoint()};
    auto pub = Channel::connect(cfg).value().publisher().value();
    ASSERT_TRUE(first.wait_ready(1s));
    EXPECT_FALSE(pub.wait_ready(5ms));
    const std::vector<std::byte> payload(window);
    auto pending = pub.send(payload);
    ASSERT_FALSE(pending);
    EXPECT_EQ(pending.error(), salias::Error::BackPressured);
    ASSERT_TRUE(second.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    EXPECT_EQ(pub.effective_mtu_bytes(), 512u);
    auto rejected = pub.send(payload);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), salias::Error::MessageTooLarge);
    ASSERT_TRUE(pub.send(std::span(payload).first(window - 8)));
}

TEST(UdpSpmcTest, StrictMulticastRejectsSmallReceiverAndKeepsCompatibleMember) {
    using Rx = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Both = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                  salias::Transport::Both>;
    const auto port = pick_unused_port();
    salias::BothConfig cfg;
    cfg.shm.name = unique_shm_name("mcast-admission");
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.udp.channel_id = 3040;
    cfg.udp.fanout = salias::UdpFanout::Multicast;
    cfg.udp.multicast_interface = "127.0.0.1";
    cfg.udp.peer = {"239.255.10.26", port};
    cfg.udp.local = {"0.0.0.0", port};
    cfg.udp.ring_bytes = 256u << 10;
    auto healthy = Rx::create(cfg.udp).value().subscriber().value();
    auto small_cfg = cfg.udp;
    small_cfg.ring_bytes = 16u << 10;
    auto small = Rx::create(small_cfg).value().subscriber().value();
    cfg.udp.local = {"127.0.0.1", 0};
    auto ch = Both::create(cfg).value();
    auto pub = ch.publisher().value();
    ASSERT_TRUE(healthy.wait_ready(1s));
    ASSERT_TRUE(pub.send(101));
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    auto receive = [&] {
        while (std::chrono::steady_clock::now() < deadline) {
            (void)ch.progress();
            auto got = healthy.try_recv_copy<int>().value();
            if (got) return *got;
            std::this_thread::yield();
        }
        return -1;
    };
    ASSERT_EQ(receive(), 101);
    auto rejected = small.wait_ready(1s);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), salias::Error::BadConfig);
    ASSERT_TRUE(pub.send(102));
    EXPECT_EQ(receive(), 102);
    EXPECT_TRUE(ch.bridge_status().value());
    EXPECT_EQ(ch.forwarded_messages(), 2u);
}

TEST(UdpSpmcTest, MulticastVarAndFixedFanoutWithJumboMtu) {
    // 1. 变长 Channel<FifoSpmc, Udp>：1 写 -> 3 组播订阅者 + 8972B Jumbo Frame + CRC32C
    const std::uint16_t mcast_port = pick_unused_port();
    const salias::EndpointAddress mcast_group{"239.255.10.21", mcast_port};

    salias::UdpConfig rx_cfg{};
    rx_cfg.channel_id = 3001;
    rx_cfg.num_consumers = 3;
    rx_cfg.fanout = salias::UdpFanout::Multicast;
    rx_cfg.local = salias::EndpointAddress{"0.0.0.0", mcast_port};
    rx_cfg.peer = mcast_group;
    rx_cfg.multicast_interface = "127.0.0.1";
    rx_cfg.ring_bytes = 256u << 10;
    rx_cfg.mtu_bytes = 8972;
    rx_cfg.enable_crc32c = true;

    auto rx_ch =
        salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema, salias::Transport::Udp>::
            create(rx_cfg);
    ASSERT_TRUE(rx_ch.has_value());

    std::vector<salias::Subscriber<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                   salias::Transport::Udp>>
        subs;
    for (std::size_t i = 0; i < 3; ++i) {
        auto s = rx_ch->subscriber();
        ASSERT_TRUE(s.has_value());
        subs.push_back(std::move(*s));
    }

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    tx_cfg.multicast_loop = true;
    auto tx_ch =
        salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema, salias::Transport::Udp>::
            connect(tx_cfg);
    ASSERT_TRUE(tx_ch.has_value());
    auto pub = tx_ch->publisher();
    ASSERT_TRUE(pub.has_value());

    // 握手：确保 3 个组播订阅者均就绪并被 RemoteConsumerTable 追踪
    auto deadline = std::chrono::steady_clock::now() + 3s;
    while (tx_ch->connected_consumer_count() < 3u && std::chrono::steady_clock::now() < deadline) {
        (void)pub->progress();
        for (auto& s : subs) {
            (void)s.try_recv();
        }
        std::this_thread::sleep_for(200us);
    }
    ASSERT_EQ(tx_ch->connected_consumer_count(), 3u);

    constexpr std::size_t kCount = 240;
    std::array<std::size_t, 3> got_counts{0, 0, 0};
    std::size_t sent = 0;
    deadline = std::chrono::steady_clock::now() + 5s;

    while ((got_counts[0] < kCount || got_counts[1] < kCount || got_counts[2] < kCount) &&
           std::chrono::steady_clock::now() < deadline) {
        while (sent < kCount) {
            // 交替发送 64B 小帧与 6000B Jumbo 大帧
            const std::size_t sz = ((sent % 10u) == 0u) ? 6000u : 64u;
            std::vector<std::byte> payload(sz, static_cast<std::byte>(sent & 0xFFu));
            std::uint64_t tag = sent;
            std::memcpy(payload.data(), &tag, sizeof(tag));
            if (!pub->send(payload)) break;
            ++sent;
        }
        (void)pub->progress();

        for (std::size_t c = 0; c < 3; ++c) {
            while (auto msg = subs[c].try_recv()) {
                std::uint64_t tag = 0;
                ASSERT_GE(msg->payload.size(), sizeof(tag));
                std::memcpy(&tag, msg->payload.data(), sizeof(tag));
                ASSERT_EQ(tag, got_counts[c]);
                const std::size_t expected_sz = ((got_counts[c] % 10u) == 0u) ? 6000u : 64u;
                ASSERT_EQ(msg->payload.size(), expected_sz);
                subs[c].release(*msg);
                ++got_counts[c];
            }
        }
    }

    EXPECT_EQ(sent, kCount);
    EXPECT_EQ(got_counts[0], kCount);
    EXPECT_EQ(got_counts[1], kCount);
    EXPECT_EQ(got_counts[2], kCount);

    // 2. 定长 FixedChannel<Spmc, Udp>：1 写 -> 3 组播订阅者
    const std::uint16_t fport = pick_unused_port();
    salias::UdpConfig frx_cfg{};
    frx_cfg.channel_id = 3002;
    frx_cfg.fanout = salias::UdpFanout::Multicast;
    frx_cfg.local = salias::EndpointAddress{"0.0.0.0", fport};
    frx_cfg.peer = salias::EndpointAddress{"239.255.10.22", fport};
    frx_cfg.multicast_interface = "127.0.0.1";
    frx_cfg.enable_crc32c = true;

    using FixedSpmc =
        salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 256, 1, 3,
                             salias::Transport::Udp>;
    auto frx_ch = FixedSpmc::create(frx_cfg);
    ASSERT_TRUE(frx_ch.has_value());
    auto fsub0 = frx_ch->subscriber(0);
    auto fsub1 = frx_ch->subscriber(1);
    auto fsub2 = frx_ch->subscriber(2);
    ASSERT_TRUE(fsub0 && fsub1 && fsub2);

    salias::UdpConfig ftx_cfg = frx_cfg;
    ftx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    auto ftx_ch = FixedSpmc::connect(ftx_cfg);
    ASSERT_TRUE(ftx_ch.has_value());
    auto fpub = ftx_ch->publisher();
    ASSERT_TRUE(fpub.has_value());

    deadline = std::chrono::steady_clock::now() + 3s;
    while (ftx_ch->connected_consumer_count() < 3u && std::chrono::steady_clock::now() < deadline) {
        (void)fpub->progress();
        (void)fsub0->poll([](const Tick24&) noexcept {});
        (void)fsub1->poll([](const Tick24&) noexcept {});
        (void)fsub2->poll([](const Tick24&) noexcept {});
        std::this_thread::sleep_for(200us);
    }
    ASSERT_EQ(ftx_ch->connected_consumer_count(), 3u);

    constexpr std::uint64_t kFixedN = 400;
    std::uint64_t fsent = 0;
    std::array<std::uint64_t, 3> fgot{0, 0, 0};
    bool fixed_match = true;
    deadline = std::chrono::steady_clock::now() + 5s;
    while ((fgot[0] < kFixedN || fgot[1] < kFixedN || fgot[2] < kFixedN) &&
           std::chrono::steady_clock::now() < deadline) {
        while (fsent < kFixedN) {
            Tick24 t{.seq = fsent, .px = 10000 + fsent, .qty = 10, .venue = 7};
            if (!fpub->send(t)) break;
            ++fsent;
        }
        (void)fpub->progress();
        auto drain = [&](auto& sub, std::uint64_t& cnt) {
            (void)sub.poll([&](const Tick24& t) noexcept {
              if (t.seq != cnt || t.px != 10000 + cnt) fixed_match = false;
              ++cnt;
            });
        };
        drain(*fsub0, fgot[0]);
        drain(*fsub1, fgot[1]);
        drain(*fsub2, fgot[2]);
    }
    EXPECT_TRUE(fixed_match);
    EXPECT_EQ(fgot[0], kFixedN);
    EXPECT_EQ(fgot[1], kFixedN);
    EXPECT_EQ(fgot[2], kFixedN);
}

TEST(UdpSpmcTest, MultiUnicastSharedIovecAndTargetedSinglePeerRepair) {
    using SpmcChan =
        salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema, salias::Transport::Udp>;

    std::vector<SpmcChan> rx_chs;
    std::vector<salias::Subscriber<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                   salias::Transport::Udp>>
        subs;
    for (int i = 0; i < 3; ++i) {
        salias::UdpConfig cfg{};
        cfg.channel_id = 3010;
        cfg.num_consumers = 1;
        cfg.fanout = salias::UdpFanout::MultiUnicast;
        cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        cfg.ring_bytes = 64u << 10;
        cfg.nak_delay = 50us;
        auto ch = SpmcChan::create(cfg);
        ASSERT_TRUE(ch.has_value());
        auto sub = ch->subscriber();
        ASSERT_TRUE(sub.has_value());
        rx_chs.push_back(std::move(*ch));
        subs.push_back(std::move(*sub));
    }

    // 仅对订阅者 #1 注入 1/5 丢包，订阅者 #0 与 #2 保持无丢包计数代理
    CountingUdpProxy proxy0(rx_chs[0].local_endpoint(), 0);
    CountingUdpProxy proxy1(rx_chs[1].local_endpoint(), 5);
    CountingUdpProxy proxy2(rx_chs[2].local_endpoint(), 0);

    salias::UdpConfig tx_cfg{};
    tx_cfg.channel_id = 3010;
    tx_cfg.num_consumers = 3;
    tx_cfg.fanout = salias::UdpFanout::MultiUnicast;
    tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    tx_cfg.unicast_peers = {proxy0.endpoint(), proxy1.endpoint(), proxy2.endpoint()};
    tx_cfg.ring_bytes = 64u << 10;
    tx_cfg.mtu_bytes = 512;  // 故意减小 MTU 产生足够多数据包触发丢包与定向补包

    auto tx_ch = SpmcChan::connect(tx_cfg);
    ASSERT_TRUE(tx_ch.has_value());
    auto pub = tx_ch->publisher();
    ASSERT_TRUE(pub.has_value());
    pub->set_auto_flush(false);

    auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        (void)pub->progress();
        for (auto& s : subs) (void)s.try_recv();
        if (tx_ch->connected_consumer_count() == 3u) {
            // 等待所有 3 个预注册对端完成 READY
            if (pub->wait_ready(10ms).has_value()) break;
        }
    }
    ASSERT_EQ(tx_ch->connected_consumer_count(), 3u);

    constexpr std::size_t kCount = 240;
    std::size_t sent = 0;
    std::array<std::size_t, 3> got{0, 0, 0};
    deadline = std::chrono::steady_clock::now() + 8s;

    while ((got[0] < kCount || got[1] < kCount || got[2] < kCount) &&
           std::chrono::steady_clock::now() < deadline) {
        if (sent < kCount) {
            std::array<std::byte, 128> buf{};
            std::uint64_t seq = sent;
            std::memcpy(buf.data(), &seq, sizeof(seq));
            if (pub->send(buf)) ++sent;
        }
        (void)pub->progress();

        for (std::size_t c = 0; c < 3; ++c) {
            while (auto msg = subs[c].try_recv()) {
                std::uint64_t seq = 0;
                std::memcpy(&seq, msg->payload.data(), sizeof(seq));
                ASSERT_EQ(seq, got[c]);
                subs[c].release(*msg);
                ++got[c];
            }
        }
    }

    EXPECT_EQ(got[0], kCount);
    EXPECT_EQ(got[1], kCount);
    EXPECT_EQ(got[2], kCount);
    // 核心断言：仅订阅者 #1 丢包并收到定向单播补包，健康节点 #0 与 #2 收到 0 个重传包！
    EXPECT_GE(proxy1.dropped_packets(), 3u);
    EXPECT_GE(proxy1.retransmit_packets(), 3u);
    EXPECT_EQ(proxy0.retransmit_packets(), 0u);
    EXPECT_EQ(proxy2.retransmit_packets(), 0u);
}

TEST(UdpSpmcTest, SlowConsumerTimeoutCircuitBreakerEviction) {
    using SpmcChan =
        salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema, salias::Transport::Udp>;

    std::vector<SpmcChan> rx_chs;
    std::vector<salias::Subscriber<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                   salias::Transport::Udp>>
        subs;
    for (int i = 0; i < 3; ++i) {
        salias::UdpConfig cfg{};
        cfg.channel_id = 3020;
        cfg.num_consumers = 1;
        cfg.fanout = salias::UdpFanout::MultiUnicast;
        cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        cfg.ring_bytes = 16u << 10;
        auto ch = SpmcChan::create(cfg);
        ASSERT_TRUE(ch.has_value());
        auto sub = ch->subscriber();
        ASSERT_TRUE(sub.has_value());
        rx_chs.push_back(std::move(*ch));
        subs.push_back(std::move(*sub));
    }

    salias::UdpConfig tx_cfg{};
    tx_cfg.channel_id = 3020;
    tx_cfg.num_consumers = 3;
    tx_cfg.fanout = salias::UdpFanout::MultiUnicast;
    tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    tx_cfg.unicast_peers = {rx_chs[0].local_endpoint(), rx_chs[1].local_endpoint(),
        rx_chs[2].local_endpoint()};
    tx_cfg.ring_bytes = 16u << 10;
    tx_cfg.slow_consumer_timeout = 80ms;

    auto tx_ch = SpmcChan::connect(tx_cfg);
    ASSERT_TRUE(tx_ch.has_value());
    auto pub = tx_ch->publisher();
    ASSERT_TRUE(pub.has_value());

    // 完成全部 3 个订阅者握手并正常交付前 16 条消息
    constexpr std::size_t kWarmup = 16;
    std::size_t sent = 0;
    std::array<std::size_t, 3> got{0, 0, 0};
    auto deadline = std::chrono::steady_clock::now() + 3s;
    while ((got[0] < kWarmup || got[1] < kWarmup || got[2] < kWarmup) &&
           std::chrono::steady_clock::now() < deadline) {
        while (sent < kWarmup) {
            std::array<std::byte, 256> buf{};
            std::uint64_t seq = sent;
            std::memcpy(buf.data(), &seq, sizeof(seq));
            if (!pub->send(buf)) break;
            ++sent;
        }
        (void)pub->progress();
        for (std::size_t c = 0; c < 3; ++c) {
            while (auto m = subs[c].try_recv()) {
                subs[c].release(*m);
                ++got[c];
            }
        }
    }
    ASSERT_EQ(got[0], kWarmup);
    ASSERT_EQ(got[1], kWarmup);
    ASSERT_EQ(got[2], kWarmup);
    ASSERT_EQ(tx_ch->connected_consumer_count(), 3u);

    // 暂停订阅者 #2（模拟远端卡死），持续灌入远超 16KiB 环容量的 300 条 256B 消息（~76 KiB）
    constexpr std::size_t kTotal = 320;
    deadline = std::chrono::steady_clock::now() + 5s;
    while ((got[0] < kTotal || got[1] < kTotal) && std::chrono::steady_clock::now() < deadline) {
        while (sent < kTotal) {
            std::array<std::byte, 256> buf{};
            std::uint64_t seq = sent;
            std::memcpy(buf.data(), &seq, sizeof(seq));
            if (!pub->send(buf)) break;
            ++sent;
        }
        (void)pub->progress();
        for (std::size_t c = 0; c < 2; ++c) {
            while (auto m = subs[c].try_recv()) {
                std::uint64_t seq = 0;
                std::memcpy(&seq, m->payload.data(), sizeof(seq));
                ASSERT_EQ(seq, got[c]);
                subs[c].release(*m);
                ++got[c];
            }
        }
        std::this_thread::sleep_for(200us);
    }

    EXPECT_EQ(sent, kTotal);
    EXPECT_EQ(got[0], kTotal);
    EXPECT_EQ(got[1], kTotal);
    EXPECT_EQ(tx_ch->connected_consumer_count(), 2u);

    // 被驱逐的订阅者 #2 恢复轮询时应精确观测到 Error::SessionLost
    bool saw_session_lost = false;
    deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        auto p = subs[2].progress();
        if (!p && p.error() == salias::Error::SessionLost) {
            saw_session_lost = true;
            break;
        }
        if (auto m = subs[2].try_recv()) {
            subs[2].release(*m);
        }
        (void)pub->progress();
        std::this_thread::sleep_for(500us);
    }
    EXPECT_TRUE(saw_session_lost);
}

TEST(UdpSpmcTest, MulticastTargetedTokenEvictionPreservesHealthyPeers) {
    const std::uint16_t mcast_port = pick_unused_port();
    salias::UdpConfig rx_cfg{};
    rx_cfg.channel_id = 3025;
    rx_cfg.num_consumers = 3;
    rx_cfg.fanout = salias::UdpFanout::Multicast;
    rx_cfg.local = salias::EndpointAddress{"0.0.0.0", mcast_port};
    rx_cfg.peer = salias::EndpointAddress{"239.255.10.25", mcast_port};
    rx_cfg.multicast_interface = "127.0.0.1";
    rx_cfg.ring_bytes = 16u << 10;

    using SpmcChan =
        salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema, salias::Transport::Udp>;
    auto rx_ch = SpmcChan::create(rx_cfg);
    ASSERT_TRUE(rx_ch.has_value());
    auto s0 = rx_ch->subscriber();
    auto s1 = rx_ch->subscriber();
    auto s2 = rx_ch->subscriber();
    ASSERT_TRUE(s0 && s1 && s2);

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    tx_cfg.slow_consumer_timeout = 80ms;
    auto tx_ch = SpmcChan::connect(tx_cfg);
    ASSERT_TRUE(tx_ch.has_value());
    auto pub = tx_ch->publisher();
    ASSERT_TRUE(pub.has_value());

    auto deadline = std::chrono::steady_clock::now() + 3s;
    while (tx_ch->connected_consumer_count() < 3u && std::chrono::steady_clock::now() < deadline) {
        (void)pub->progress();
        (void)s0->try_recv();
        (void)s1->try_recv();
        (void)s2->try_recv();
        std::this_thread::sleep_for(200us);
    }
    ASSERT_EQ(tx_ch->connected_consumer_count(), 3u);

    // s2 停滞不消费，s0 与 s1 正常消费跨多圈；验证组播定向 RESET 仅命中 s2，绝不误伤同机 SO_REUSEPORT 的 s0/s1！
    constexpr std::size_t kTotal = 260;
    std::size_t sent = 0;
    std::size_t g0 = 0;
    std::size_t g1 = 0;
    deadline = std::chrono::steady_clock::now() + 5s;
    while ((g0 < kTotal || g1 < kTotal) && std::chrono::steady_clock::now() < deadline) {
        while (sent < kTotal) {
            std::array<std::byte, 256> buf{};
            std::uint64_t seq = sent;
            std::memcpy(buf.data(), &seq, sizeof(seq));
            if (!pub->send(buf)) break;
            ++sent;
        }
        (void)pub->progress();
        while (auto m = s0->try_recv()) {
            std::uint64_t seq = 0;
            std::memcpy(&seq, m->payload.data(), sizeof(seq));
            ASSERT_EQ(seq, g0);
            s0->release(*m);
            ++g0;
        }
        while (auto m = s1->try_recv()) {
            std::uint64_t seq = 0;
            std::memcpy(&seq, m->payload.data(), sizeof(seq));
            ASSERT_EQ(seq, g1);
            s1->release(*m);
            ++g1;
        }
        std::this_thread::sleep_for(200us);
    }

    EXPECT_EQ(g0, kTotal);
    EXPECT_EQ(g1, kTotal);
    EXPECT_EQ(tx_ch->connected_consumer_count(), 2u);

    bool s2_evicted = false;
    deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        auto p = s2->progress();
        if (!p && p.error() == salias::Error::SessionLost) {
            s2_evicted = true;
            break;
        }
        if (auto m = s2->try_recv()) s2->release(*m);
        (void)pub->progress();
        std::this_thread::sleep_for(500us);
    }
    EXPECT_TRUE(s2_evicted);
}

TEST(UdpSpmcTest, BothModeCursorFoldingLocalShmPlusThreeRemoteSubscribers) {
    // 验证 Both 模式游标折叠：1 个 SHM Egress 游标同时服务 3 个远端 MultiUnicast 订阅者 + 1 个本机纯 Ipc 订阅者
    using UdpFixedRx =
        salias::FixedChannel<salias::FixedTopology::Spsc, Tick24Schema, 256, 1, 1,
                             salias::Transport::Udp>;
    std::vector<UdpFixedRx> remote_chs;
    std::vector<typename UdpFixedRx::Subscriber> remote_subs;
    std::vector<salias::EndpointAddress> peers;

    for (int i = 0; i < 3; ++i) {
        salias::UdpConfig rcfg{};
        rcfg.channel_id = 3030;
        rcfg.fanout = salias::UdpFanout::MultiUnicast;
        rcfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        auto ch = UdpFixedRx::create(rcfg);
        ASSERT_TRUE(ch.has_value());
        auto sub = ch->subscriber();
        ASSERT_TRUE(sub.has_value());
        peers.push_back(ch->local_endpoint());
        remote_chs.push_back(std::move(*ch));
        remote_subs.push_back(std::move(*sub));
    }

    const std::string shm_name = unique_shm_name("fold");
    // ConsumerCount = 2：槽 0 留给本机纯 Ipc::connect，槽 1 折叠全部 3 个远端 UDP 订阅者！
    using BothFixed =
        salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 256, 1, 2,
                             salias::Transport::Both>;
    salias::BothConfig bcfg{};
    bcfg.shm.name = shm_name;
    bcfg.udp.channel_id = 3030;
    bcfg.udp.fanout = salias::UdpFanout::MultiUnicast;
    bcfg.udp.num_consumers = 3;
    bcfg.udp.local = salias::EndpointAddress{"127.0.0.1", 0};
    bcfg.udp.unicast_peers = peers;
    bcfg.drive_mode = salias::BothDriveMode::DedicatedThread;

    auto both_ch = BothFixed::create(bcfg);
    ASSERT_TRUE(both_ch.has_value());
    auto pub = both_ch->publisher();
    ASSERT_TRUE(pub.has_value());

    // 本机纯 Transport::Ipc::connect 零感知挂载同一具名 SHM
    using PureIpc =
        salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 256, 1, 2,
                             salias::Transport::Ipc>;
    auto local_ipc = PureIpc::connect(shm_name);
    ASSERT_TRUE(local_ipc.has_value());
    auto local_sub = local_ipc->subscriber(0);
    ASSERT_TRUE(local_sub.has_value());

    // 等待 3 个远端订阅者完成握手
    auto deadline = std::chrono::steady_clock::now() + 3s;
    std::array<bool, 3> r_ready{false, false, false};
    while ((!r_ready[0] || !r_ready[1] || !r_ready[2]) &&
           std::chrono::steady_clock::now() < deadline) {
        for (std::size_t i = 0; i < 3; ++i) {
            if (!r_ready[i] && remote_subs[i].wait_ready(5ms).has_value()) r_ready[i] = true;
        }
    }
    ASSERT_TRUE(r_ready[0] && r_ready[1] && r_ready[2]);

    constexpr std::uint64_t kCount = 250;
    std::uint64_t sent = 0;
    std::uint64_t local_got = 0;
    std::array<std::uint64_t, 3> remote_got{0, 0, 0};

    bool fold_match = true;
    deadline = std::chrono::steady_clock::now() + 5s;
    while ((local_got < kCount || remote_got[0] < kCount || remote_got[1] < kCount ||
            remote_got[2] < kCount) &&
           std::chrono::steady_clock::now() < deadline) {
        while (sent < kCount) {
            Tick24 t{.seq = sent, .px = 50000 + sent, .qty = 3, .venue = 9};
            if (!pub->send(t)) break;
            ++sent;
        }
        (void)local_sub->poll([&](const Tick24& t) noexcept {
          if (t.seq != local_got) fold_match = false;
          ++local_got;
        });
        for (std::size_t i = 0; i < 3; ++i) {
            (void)remote_subs[i].poll([&](const Tick24& t) noexcept {
              if (t.seq != remote_got[i]) fold_match = false;
              ++remote_got[i];
            });
        }
    }

    EXPECT_TRUE(fold_match);

    EXPECT_EQ(local_got, kCount);
    EXPECT_EQ(remote_got[0], kCount);
    EXPECT_EQ(remote_got[1], kCount);
    EXPECT_EQ(remote_got[2], kCount);
    EXPECT_EQ(both_ch->forwarded_messages(), kCount);
}

TEST(UdpSpmcTest, AdvancingMinimumAckDoesNotPostponeTailProbe) {
    using namespace salias::udp;
    salias::UdpConfig cfg{.channel_id = 3094, .num_consumers = 2,
        .fanout = salias::UdpFanout::MultiUnicast, .mtu_bytes = 512,
        .slow_consumer_timeout = 1s};
    auto fast = UdpSocket::open_unicast({}).value();
    auto behind = UdpSocket::open_unicast({}).value();
    const std::array peers{parse_ipv4_endpoint(fast.local_endpoint()).value(),
        parse_ipv4_endpoint(behind.local_endpoint()).value()};
    std::array<std::byte, 8192> storage{};
    salias::detail::udp::UdpVarTxRing ring({}, storage.data(), 4096);
    UdpSpmcTxCore core(cfg, salias::detail::kRawPayloadSchema, 6, false, 1, 4096,
                       UdpSocket::open_unicast({}).value(), {}, peers, 0, nullptr, 0);
    core.bind_var_ring(&ring);
    const std::array<std::byte, 8> payload{};
    ASSERT_TRUE(ring.try_push(payload));
    const auto first_end = ring.committed_tail();
    ASSERT_TRUE(ring.try_push(payload));
    ASSERT_TRUE(core.step(true));
    ASSERT_EQ(ring.sent_cursor(), ring.committed_tail());

    // 等待首次探测到期，模拟落后端刚确认第一帧。同一步的新数据会刷新空闲 PTO。
    std::this_thread::sleep_for(5ms);
    ring.advance_acked(first_end);
    ASSERT_TRUE(ring.try_push(payload));
    ASSERT_TRUE(core.step(true));
    std::array<std::byte, 512> buffer{};
    IncomingDatagram packet{.buffer = buffer.data(), .capacity = buffer.size()};
    const auto deadline = std::chrono::steady_clock::now() + 100ms;
    while (std::chrono::steady_clock::now() < deadline) {
        if (!fast.recv_batch(std::span(&packet, 1)).value()) continue;
        if (packet.size != sizeof(SludHeader)) continue;
        SludHeader header{};
        std::memcpy(&header, buffer.data(), sizeof(header));
        if (unpack_kind(header.ver_kind) != PacketKind::Data) continue;
        EXPECT_EQ(header.stream_pos, ring.committed_tail());
        return;
    }
    FAIL() << "fast subscriber did not receive the scheduled tail probe";
}

TEST(UdpSpmcTest, SteadyLowRateTrafficDoesNotFalselyEvictHealthySubscriber) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{
        .channel_id = 3093,
        .num_consumers = 2,
        .fanout = salias::UdpFanout::MultiUnicast,
        .ring_bytes = 1u << 20,  // sm_threshold = 256 KiB
        .slow_consumer_timeout = 30ms,
    };
    auto sub = Raw::create(cfg).value().subscriber().value();
    cfg.unicast_peers = {sub.local_endpoint()};
    auto tx = Raw::connect(cfg).value();
    auto pub = tx.publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));

    // Send 1 small 64B message every 200us for ~100ms (> 3x slow_consumer_timeout, total << 256 KiB).
    const std::array<std::byte, 64> payload{};
    std::uint64_t received = 0;
    const auto end = std::chrono::steady_clock::now() + 100ms;
    while (std::chrono::steady_clock::now() < end) {
        ASSERT_TRUE(pub.send(payload));
        ASSERT_TRUE(pub.progress());
        while (auto msg = sub.try_recv()) {
            sub.release(*msg);
            ++received;
        }
        ASSERT_TRUE(sub.progress());
        std::this_thread::sleep_for(200us);
    }
    EXPECT_EQ(tx.connected_consumer_count(), 1u);
    EXPECT_GT(received, 0u);
    EXPECT_TRUE(pub.progress());
    EXPECT_TRUE(sub.progress());
}

TEST(UdpRingsUnitTest, SkipToGapRefusesOverwriteDuringActiveZeroCopyBorrowAndNakCooldownSuppressesSubGaps) {
    using namespace salias::detail::udp;
    std::array<std::byte, 256> storage{};
    UdpVarTxRing tx({}, storage.data(), 128);
    ASSERT_TRUE(tx.try_push(std::array{std::byte{0x5A}}));

    std::array<std::byte, 256> rx_storage{};
    UdpVarRxRing rx({}, rx_storage.data(), 128);
    ASSERT_TRUE(rx.ingest_bytes(0, tx.slice(0, tx.unsent_bytes()), 100));
    auto msg = rx.try_read(100);
    ASSERT_TRUE(msg.has_value());
    EXPECT_EQ(msg->payload[0], std::byte{0x5A});
    // 零拷贝借用未释放期间拒绝 skip_to_gap 强推 consumed_head_。
    EXPECT_FALSE(rx.skip_to_gap(64, 101));
    EXPECT_EQ(rx.consumed_head(), 0u);
    rx.release_message(*msg);
    EXPECT_TRUE(rx.skip_to_gap(64, 102));

    UdpFixedRxRing<16, 8> fixed_rx;
    std::array<std::byte, 16> slot_bytes{};
    slot_bytes[0] = std::byte{0x7B};
    ASSERT_TRUE(fixed_rx.ingest_slots(0, slot_bytes));
    ASSERT_NE(fixed_rx.peek_slot(), nullptr);
    EXPECT_FALSE(fixed_rx.skip_to_gap(4));
    fixed_rx.release_slot();
    EXPECT_TRUE(fixed_rx.skip_to_gap(4));

    // NakController：nak_delay == 0 下首包触发 NAK 后，冷却期内已被覆盖的剩余子缺口不再平方级重发。
    salias::udp::NakController nak(12345);
    nak.update_gap(0, 6400, 1'000'000, /*base_delay_ns=*/0, /*randomize=*/false);
    ASSERT_TRUE(nak.should_fire(1'000'000, 400'000, false));
    for (std::uint64_t off = 100; off < 6400; off += 100) {
        nak.update_gap(off, static_cast<std::uint32_t>(6400 - off), 1'000'000 + off, 0, false);
        EXPECT_FALSE(nak.should_fire(1'000'000 + off, 400'000, false));
    }
    // 冷却到期后仍缺失的子区间正常重发一次。
    EXPECT_TRUE(nak.should_fire(1'500'000, 400'000, false));

    // 13a: 预注册对端在 0-RTT 发送后、超时前完成 READY(consumed_pos=0) 握手时必须重置 stall_since_ns_。
    salias::udp::RemoteConsumerTable table(2, false);
    const auto ep = salias::udp::parse_ipv4_endpoint({"127.0.0.1", 9191}).value();
    table.pre_register_peer(ep);
    EXPECT_EQ(table.evict_slow_consumers(100, /*sent_pos=*/64, /*timeout_ns=*/100, {}), 0u);
    ASSERT_EQ(table.upsert(77, ep, /*consumed_pos=*/0, 4096, /*sent_pos=*/64, /*now_ns=*/180, true),
              salias::udp::RemoteConsumerTable::UpsertStatus::Ok);
    EXPECT_EQ(table.evict_slow_consumers(220, /*sent_pos=*/64, /*timeout_ns=*/100, {}), 0u);
    EXPECT_EQ(table.evict_slow_consumers(290, /*sent_pos=*/64, /*timeout_ns=*/100, {}), 1u);
}

TEST(UdpSpmcTest, OpenMulticastSurvivesEarlyIncompatibleResetRejectsFullSlotAndSmallLateJoiner) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using WrongTyped =
        salias::Channel<salias::Mode::FifoSpmc, Tick24Schema, salias::Transport::Udp>;

    // 1) 13d + BUG-04: 开放组播启动期（ready_count == 0）遇到不兼容旁路订阅者回 RESET 不会杀死发布端；
    //    且当 num_consumers 已满时，超额订阅者立即收到 Error::NoSubscriberSlots。
    {
        const std::uint16_t port = pick_unused_port();
        salias::UdpConfig cfg{
            .channel_id = 3094,
            .num_consumers = 1,
            .fanout = salias::UdpFanout::Multicast,
            .local = {"0.0.0.0", port},
            .peer = {"239.255.10.41", port},
            .multicast_interface = "127.0.0.1",
            .ring_bytes = 64u << 10,
        };
        auto wrong_sub = WrongTyped::create(cfg).value().subscriber().value();
        auto tx_cfg = cfg;
        tx_cfg.local = {"127.0.0.1", 0};
        auto tx = Raw::connect(tx_cfg).value();
        auto pub = tx.publisher().value();

        // 先让不兼容订阅者在 ready_count == 0 时拒绝握手并向发布端发回 RESET
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        salias::Error wrong_err = salias::Error::Ok;
        while (wrong_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress().has_value());
            if (auto s = wrong_sub.progress(); !s) wrong_err = s.error();
            std::this_thread::sleep_for(100us);
        }
        EXPECT_EQ(wrong_err, salias::Error::SchemaMismatch);
        ASSERT_TRUE(pub.progress().has_value());

        // 正常订阅者 sub0 随后接入并占用唯一槽位
        auto rx0 = Raw::create(cfg).value();
        auto sub0 = rx0.subscriber().value();
        while (!pub.wait_ready(0ms) && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress().has_value());
            ASSERT_TRUE(sub0.progress().has_value());
            std::this_thread::sleep_for(100us);
        }
        ASSERT_TRUE(pub.wait_ready(0ms).has_value());

        // 超额订阅者 sub1 加入时立即收到 Error::NoSubscriberSlots，且不影响 pub -> sub0 正常投递
        auto rx1 = Raw::create(cfg).value();
        auto sub1 = rx1.subscriber().value();
        salias::Error full_err = salias::Error::Ok;
        while (full_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.send(1234).has_value());
            ASSERT_TRUE(pub.progress().has_value());
            (void)sub0.try_recv_copy<int>();
            if (auto r = sub1.try_recv_copy<int>(); !r) full_err = r.error();
            std::this_thread::sleep_for(200us);
        }
        EXPECT_EQ(full_err, salias::Error::NoSubscriberSlots);
    }

    // 2) 新成员的窗口须容纳在途完整帧，包括已经预留、尚未提交的帧。
    for (bool during_claim : {false, true}) {
        SCOPED_TRACE(during_claim);
        const std::uint16_t port = pick_unused_port();
        salias::UdpConfig large_cfg{
            .channel_id = 3095,
            .num_consumers = 2,
            .fanout = salias::UdpFanout::Multicast,
            .local = {"0.0.0.0", port},
            .peer = {"239.255.10.42", port},
            .multicast_interface = "127.0.0.1",
            .ring_bytes = 64u << 10,
        };
        auto rx0 = Raw::create(large_cfg).value();
        auto sub0 = rx0.subscriber().value();
        auto small_cfg = large_cfg;
        small_cfg.ring_bytes = 16u << 10;
        auto rx1 = Raw::create(small_cfg).value();
        auto sub1 = rx1.subscriber().value();

        auto tx_cfg = large_cfg;
        tx_cfg.local = {"127.0.0.1", 0};
        auto tx = Raw::connect(tx_cfg).value();
        auto pub = tx.publisher().value();
        // sub0 先完成双向握手，此时组播 HELLO(start_pos=0) 已落入 sub1 套接字，但 pub 尚未处理 sub1 的 READY(16 KiB)
        ASSERT_TRUE(sub0.wait_ready(1s));
        ASSERT_TRUE(pub.wait_ready(1s));
        ASSERT_TRUE(sub1.wait_ready(1s));

        const std::vector<std::byte> big_frame(24u << 10, std::byte{0x42});
        if (during_claim) {
            auto claim = pub.try_claim(big_frame.size()).value();
            std::memcpy(claim.payload().data(), big_frame.data(), big_frame.size());
            EXPECT_TRUE(pub.progress());
            EXPECT_EQ(tx.connected_consumer_count(), 1u);
            ASSERT_TRUE(pub.commit(std::move(claim)));
        } else {
            ASSERT_TRUE(pub.send(big_frame).has_value());
        }
        ASSERT_TRUE(pub.progress().has_value());

        const auto deadline = std::chrono::steady_clock::now() + 1s;
        salias::Error sub1_err = salias::Error::Ok;
        std::optional<salias::Message> sub0_msg;
        while ((!sub0_msg || sub1_err == salias::Error::Ok) &&
               std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress().has_value());
            if (!sub0_msg) {
                sub0_msg = sub0.try_recv();
            }
            if (sub1_err == salias::Error::Ok) {
                if (auto s = sub1.progress(); !s) sub1_err = s.error();
            }
            std::this_thread::sleep_for(200us);
        }
        ASSERT_TRUE(sub0_msg.has_value());
        EXPECT_EQ(sub0_msg->payload.size(), big_frame.size());
        sub0.release(*sub0_msg);
        EXPECT_TRUE(sub1_err == salias::Error::MessageTooLarge ||
                    sub1_err == salias::Error::BadConfig);
        EXPECT_EQ(tx.connected_consumer_count(), 1u);
    }
}

#if defined(__linux__)
TEST(UdpSpmcTest, MulticastRxIsolatesDistinctGroupsSharingSamePort) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    const std::uint16_t shared_port = pick_unused_port();
    // 故意使用相同的端口与相同的 channel_id，仅靠不同组播 IP 验证 IP_MULTICAST_ALL=0 内核隔离。
    salias::UdpConfig cfg_a{
        .channel_id = 3096,
        .num_consumers = 1,
        .fanout = salias::UdpFanout::Multicast,
        .local = {"0.0.0.0", shared_port},
        .peer = {"239.255.10.43", shared_port},
        .multicast_interface = "127.0.0.1",
    };
    salias::UdpConfig cfg_b = cfg_a;
    cfg_b.peer = {"239.255.10.44", shared_port};

    auto sub_a = Raw::create(cfg_a).value().subscriber().value();
    auto sub_b = Raw::create(cfg_b).value().subscriber().value();

    auto tx_a_cfg = cfg_a;
    tx_a_cfg.local = {"127.0.0.1", 0};
    auto pub_a = Raw::connect(tx_a_cfg).value().publisher().value();
    ASSERT_TRUE(sub_a.wait_ready(1s));
    ASSERT_TRUE(pub_a.wait_ready(1s));
    ASSERT_TRUE(pub_a.send(0xAA11).has_value());
    ASSERT_TRUE(pub_a.progress().has_value());

    const auto deadline = std::chrono::steady_clock::now() + 1s;
    std::optional<int> got_a;
    while (!got_a && std::chrono::steady_clock::now() < deadline) {
        (void)pub_a.progress();
        (void)sub_b.progress();
        got_a = sub_a.try_recv_copy<int>().value();
    }
    ASSERT_EQ(got_a, 0xAA11);
    EXPECT_FALSE(sub_b.try_recv().has_value());
}
#endif

TEST(UdpSpmcTest, MultiUnicastSharedIovBatchesLargeFanoutAndTargetedBatchRetransmit) {
    EXPECT_GE(salias::udp::platform_max_mmsg_vlen(), 16u);

    constexpr std::size_t kPeers = 8;
    constexpr std::size_t kMessages = 640;
    constexpr std::size_t kPayloadBytes = 168;

    using RawSpmc = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                    salias::Transport::Udp>;
    using RawSpsc = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                    salias::Transport::Udp>;

    std::vector<RawSpsc> rx_chs;
    std::vector<salias::Subscriber<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                   salias::Transport::Udp>>
        subs;
    rx_chs.reserve(kPeers);
    subs.reserve(kPeers);

    salias::UdpConfig rx_base{
        .channel_id = 3190,
        .local = {"127.0.0.1", 0},
        .ring_bytes = 512u << 10,
        .enable_crc32c = true,
        .nak_delay = 20us,
    };
    for (std::size_t i = 0; i < kPeers; ++i) {
        auto ch = RawSpsc::create(rx_base).value();
        subs.push_back(ch.subscriber().value());
        rx_chs.push_back(std::move(ch));
    }

    // Peer 0 置于周期丢包代理后（触发多包 NAK 批量定向补包），Peer 1 置于零丢包统计代理后（验证健康节点 0 重传污染）
    CountingUdpProxy lossy_proxy(rx_chs[0].local_endpoint(), /*drop_every_nth_data=*/6);
    CountingUdpProxy healthy_proxy(rx_chs[1].local_endpoint(), /*drop_every_nth_data=*/0);

    std::vector<salias::EndpointAddress> peers;
    peers.push_back(lossy_proxy.endpoint());
    peers.push_back(healthy_proxy.endpoint());
    for (std::size_t i = 2; i < kPeers; ++i) {
        peers.push_back(rx_chs[i].local_endpoint());
    }

    salias::UdpConfig tx_cfg = rx_base;
    tx_cfg.num_consumers = static_cast<std::uint16_t>(kPeers);
    tx_cfg.fanout = salias::UdpFanout::MultiUnicast;
    tx_cfg.unicast_peers = peers;
    tx_cfg.profile = salias::Profile::Throughput;
    // 故意将 max_mmsg_vlen 设为 24（小于 batch * kPeers），同时覆盖跨分段共享 iovec sendmmsg 切分路径
    tx_cfg.tuning.max_mmsg_vlen = 24;
    tx_cfg.tuning.coalesce_batch_packets = 8;

    auto tx_ch = RawSpmc::connect(tx_cfg).value();
    auto pub = tx_ch.publisher().value();

    const auto hs_dl = std::chrono::steady_clock::now() + 2s;
    while (!pub.wait_ready(0ms) && std::chrono::steady_clock::now() < hs_dl) {
        (void)pub.progress();
        for (auto& s : subs) (void)s.progress();
        std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(pub.wait_ready(0ms));

    std::array<std::size_t, kPeers> got_counts{};
    std::vector<std::byte> buf(kPayloadBytes);

    auto poll_all = [&]() {
        for (std::size_t p = 0; p < kPeers; ++p) {
            subs[p].poll<64>([&, p](const salias::Message& msg) noexcept {
              ASSERT_EQ(msg.payload.size(), kPayloadBytes);
              std::uint64_t seq = 0;
              std::memcpy(&seq, msg.payload.data(), sizeof(seq));
              EXPECT_EQ(seq, got_counts[p]);
              EXPECT_EQ(msg.payload.back(), static_cast<std::byte>((seq * 13u) & 0xFFu));
              ++got_counts[p];
            });
        }
    };

    for (std::size_t i = 0; i < kMessages; ++i) {
        const std::uint64_t seq = i;
        std::memcpy(buf.data(), &seq, sizeof(seq));
        std::fill(buf.begin() + sizeof(seq), buf.end(), static_cast<std::byte>((seq * 13u) & 0xFFu));
        while (!pub.send(buf)) {
            (void)pub.progress();
            poll_all();
        }
        if ((i & 31u) == 31u) poll_all();
    }
    ASSERT_TRUE(pub.progress());

    const auto dl = std::chrono::steady_clock::now() + 3s;
    while (std::ranges::any_of(got_counts, [](std::size_t c) { return c < kMessages; }) &&
           std::chrono::steady_clock::now() < dl) {
        (void)pub.progress();
        poll_all();
        std::this_thread::sleep_for(50us);
    }

    for (std::size_t p = 0; p < kPeers; ++p) {
        EXPECT_EQ(got_counts[p], kMessages) << "peer index " << p;
    }
    EXPECT_GT(lossy_proxy.dropped_packets(), 0u);
    EXPECT_GT(lossy_proxy.retransmit_packets(), 0u);
    EXPECT_EQ(healthy_proxy.retransmit_packets(), 0u);
}

TEST(UdpRingsUnitTest, RequiredEndpointDoesNotAliasDynamicPeerReusingEvictedSlot) {
    using namespace salias::udp;
    using Status = RemoteConsumerTable::UpsertStatus;
    RemoteConsumerTable table(3);
    const auto ep_a = parse_ipv4_endpoint({"127.0.0.1", 9101}).value();
    const auto ep_b = parse_ipv4_endpoint({"127.0.0.1", 9102}).value();
    const auto ep_c = parse_ipv4_endpoint({"127.0.0.1", 9103}).value();
    table.pre_register_peer(ep_a);
    table.pre_register_peer(ep_b);
    ASSERT_TRUE(table.required_endpoint(ep_a));
    ASSERT_TRUE(table.required_endpoint(ep_b));
    ASSERT_FALSE(table.required_endpoint(ep_c));

    // Connect B, keep A stalled and evict A (slot 0 becomes Free).
    ASSERT_EQ(table.upsert(20, ep_b, 16, 4096, 16, 1), Status::Ok);
    ASSERT_EQ(table.evict_slow_consumers(1, 16, 2, {}), 0u);
    ASSERT_EQ(table.evict_slow_consumers(5, 16, 2, {}), 1u);

    // Dynamic peer C reuses slot 0; it must NOT become a required_endpoint.
    ASSERT_EQ(table.upsert(30, ep_c, 16, 4096, 16, 6), Status::Added);
    EXPECT_FALSE(table.required_endpoint(ep_c));
    EXPECT_TRUE(table.required_endpoint(ep_a));
    EXPECT_TRUE(table.required_endpoint(ep_b));
}

TEST(UdpSpmcTest, RejectsUnicastWithMultipleConsumers) {
    using Raw = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 64, 1, 2,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 3091, .num_consumers = 2, .fanout = salias::UdpFanout::Unicast};
    auto var_res = Raw::connect(cfg);
    ASSERT_FALSE(var_res);
    EXPECT_EQ(var_res.error(), salias::Error::BadConfig);
    auto fixed_res = Fixed::connect(cfg);
    ASSERT_FALSE(fixed_res);
    EXPECT_EQ(fixed_res.error(), salias::Error::BadConfig);
}

TEST(UdpSpmcTest, MovedFromUdpSubscriberExpiredMessagesIsSafe) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 3092};
    auto sub1 = Raw::create(cfg).value().subscriber().value();
    auto sub2 = std::move(sub1);
    sub2 = {};
    EXPECT_EQ(sub1.expired_messages(), 0u);
}

TEST(UdpRingsUnitTest, DecodeResetErrorRejectsHolesAndOutOfRangeValues) {
    using namespace salias::udp;
    EXPECT_EQ(decode_reset_error(0u), salias::Error::SessionLost);
    EXPECT_EQ(decode_reset_error(10u), salias::Error::SessionLost);
    EXPECT_EQ(decode_reset_error(11u), salias::Error::SessionLost);
    EXPECT_EQ(decode_reset_error(999u), salias::Error::SessionLost);
    EXPECT_EQ(decode_reset_error(static_cast<std::uint32_t>(salias::Error::BadConfig)),
              salias::Error::BadConfig);
    EXPECT_EQ(decode_reset_error(static_cast<std::uint32_t>(salias::Error::RecoveryRequired)),
              salias::Error::RecoveryRequired);
}

TEST(UdpRingsUnitTest, PreRegisterPeerBoundsRequiredEndpointsAfterEvictions) {
    using namespace salias::udp;
    RemoteConsumerTable table(RemoteConsumerTable::kMaxRemoteConsumers);
    for (std::uint16_t i = 0; i < RemoteConsumerTable::kMaxRemoteConsumers; ++i) {
        table.pre_register_peer(
            parse_ipv4_endpoint({"127.0.0.1", static_cast<std::uint16_t>(12000u + i)}).value());
    }
    EXPECT_EQ(table.pre_registered_count(), RemoteConsumerTable::kMaxRemoteConsumers);

    // Evict all stalled peers so active slots become free, then try pre-registering a new peer.
    ASSERT_EQ(table.evict_slow_consumers(1, 16, 2, {}), 0u);
    ASSERT_EQ(table.evict_slow_consumers(5, 16, 2, {}), RemoteConsumerTable::kMaxRemoteConsumers);
    const auto extra = parse_ipv4_endpoint({"127.0.0.1", 13000}).value();
    table.pre_register_peer(extra);
    EXPECT_FALSE(table.required_endpoint(extra));
    EXPECT_EQ(table.pre_registered_count(), RemoteConsumerTable::kMaxRemoteConsumers);
}

TEST(UdpRingsUnitTest, UnconnectedWildcardTargetLocksConcretePeerAfterReady) {
    using namespace salias::udp;
    DatagramSink sink;
    const auto wildcard = parse_ipv4_endpoint({"0.0.0.0", 19201}).value();
    const auto concrete = parse_ipv4_endpoint({"127.0.0.1", 19201}).value();
    const auto impostor = parse_ipv4_endpoint({"127.0.0.2", 19201}).value();
    sink.configure_single(wildcard, /*socket_connected=*/false);
    EXPECT_EQ(sink.primary_target(), wildcard);

    sink.add_or_update_peer(concrete);
    EXPECT_EQ(sink.primary_target(), concrete);

    // 锁定具体对端后不再被其他来源覆盖。
    sink.add_or_update_peer(impostor);
    EXPECT_EQ(sink.primary_target(), concrete);
}

TEST(UdpRingsUnitTest, UnconnectedWildcardTargetLocksSenderAndRejectsOtherIpReset) {
    using namespace salias::udp;
    salias::UdpConfig cfg{};
    cfg.channel_id = 1299;
    cfg.local = {"127.0.0.1", 0};
    cfg.mtu_bytes = 512;

    auto rx_sock = UdpSocket::open_unicast({"127.0.0.1", 0}).value();
    const auto rx_ep = parse_ipv4_endpoint(rx_sock.local_endpoint()).value();
    const auto wildcard_ep = parse_ipv4_endpoint({"0.0.0.0", rx_sock.local_endpoint().port}).value();

    struct TestSingleStreamTxCore : UdpSingleStreamTxCore {
        using UdpSingleStreamTxCore::UdpSingleStreamTxCore;
        std::uint32_t epoch() const noexcept { return session_epoch_; }
    };

    std::array<std::byte, 8192> storage{};
    salias::detail::udp::UdpVarTxRing ring({}, storage.data(), 4096);
    std::atomic<std::uint32_t> members{0};
    TestSingleStreamTxCore core(cfg, salias::detail::kRawPayloadSchema, 0, false, 1, 4096,
                                UdpSocket::open_unicast({"127.0.0.1", 0}).value(), wildcard_ep, 0,
                                &members, 0);
    core.bind_var_ring(&ring);

    // 未连接状态下，通配目标 0.0.0.0:rx_port 放行来自 127.0.0.1:rx_port 的 READY，并锁定真实对端。
    const ReadyBody rb{.window_capacity = 4096, .subscriber_token = 77};
    SludHeader ready_hdr{};
    ready_hdr.magic = kSludMagic;
    ready_hdr.ver_kind = make_ver_kind(PacketKind::Ready);
    ready_hdr.channel_id = cfg.channel_id;
    ready_hdr.session_epoch = core.epoch();
    ready_hdr.payload_bytes = sizeof(rb);
    std::array<std::byte, sizeof(ready_hdr) + sizeof(rb)> ready_buf{};
    std::memcpy(ready_buf.data(), &ready_hdr, sizeof(ready_hdr));
    std::memcpy(ready_buf.data() + sizeof(ready_hdr), &rb, sizeof(rb));
    IncomingDatagram ready_dgram{
        .buffer = ready_buf.data(),
        .size = ready_buf.size(),
        .sender = rx_ep,
    };
    core.process_control_datagram(ready_hdr, ready_dgram, 1);
    ASSERT_TRUE(core.is_peer_ready());

    // 锁定 127.0.0.1:rx_port 后，其他 IP 同端口伪造的 RESET（即使 epoch == 0）必须被忽略。
    const ResetBody reset_body{.error_code = static_cast<std::uint32_t>(salias::Error::BadConfig),
        .target_subscriber_token = 0};
    SludHeader reset_hdr{};
    reset_hdr.magic = kSludMagic;
    reset_hdr.ver_kind = make_ver_kind(PacketKind::Reset);
    reset_hdr.channel_id = cfg.channel_id;
    reset_hdr.session_epoch = 0;
    reset_hdr.payload_bytes = sizeof(reset_body);
    std::array<std::byte, sizeof(reset_hdr) + sizeof(reset_body)> reset_buf{};
    std::memcpy(reset_buf.data(), &reset_hdr, sizeof(reset_hdr));
    std::memcpy(reset_buf.data() + sizeof(reset_hdr), &reset_body, sizeof(reset_body));
    IncomingDatagram spoofed_dgram{
        .buffer = reset_buf.data(),
        .size = reset_buf.size(),
        .sender = parse_ipv4_endpoint({"127.0.0.2", rx_sock.local_endpoint().port}).value(),
    };
    core.process_control_datagram(reset_hdr, spoofed_dgram, 2);
    EXPECT_EQ(core.sticky_error(), salias::Error::Ok);

    // 后续数据帧应实际送达已锁定的 127.0.0.1:rx_port。
    ASSERT_TRUE(ring.try_push(std::array<std::byte, 8>{}));
    ASSERT_TRUE(core.step(true));
    RecvBatchArena arena(512);
    auto packets = arena.prepare();
    const auto dl = std::chrono::steady_clock::now() + 1s;
    std::size_t received = 0;
    while (received == 0 && std::chrono::steady_clock::now() < dl) {
        received = rx_sock.recv_batch(packets).value();
        if (received == 0) std::this_thread::sleep_for(1ms);
    }
    EXPECT_GT(received, 0u);
}

TEST(UdpSpmcTest, StrictMultiUnicastEvictingRequiredPeerTriggersSessionLost) {
    using namespace salias::udp;
    salias::UdpConfig cfg{};
    cfg.channel_id = 3095;
    cfg.num_consumers = 2;
    cfg.fanout = salias::UdpFanout::MultiUnicast;
    cfg.mtu_bytes = 512;
    cfg.slow_consumer_timeout = 30ms;

    auto healthy = UdpSocket::open_unicast({"127.0.0.1", 0}).value();
    auto slow = UdpSocket::open_unicast({"127.0.0.1", 0}).value();
    const std::array peers{parse_ipv4_endpoint(healthy.local_endpoint()).value(),
        parse_ipv4_endpoint(slow.local_endpoint()).value()};

    std::array<std::byte, 8192> storage{};
    salias::detail::udp::UdpVarTxRing ring({}, storage.data(), 4096);
    std::atomic<std::uint32_t> members{0};
    // required_units > 0 开启 strict 准入（Both StrictReliable 语义）
    UdpSpmcTxCore core(cfg, salias::detail::kRawPayloadSchema, 6, false, 1, 4096,
                       UdpSocket::open_unicast({"127.0.0.1", 0}).value(), {}, peers, 0, &members, 64);
    core.bind_var_ring(&ring);
    core.send_initial_hello();

    RecvBatchArena arena(512);
    auto packets = arena.prepare();
    auto wait_readable = [](int fd) {
        pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
        (void)::poll(&pfd, 1, 200);
    };
    wait_readable(healthy.native_handle());
    ASSERT_GE(healthy.recv_batch(packets).value(), 1u);
    SludHeader hello{};
    std::memcpy(&hello, packets[0].buffer, sizeof(hello));
    ASSERT_EQ(unpack_kind(hello.ver_kind), PacketKind::Hello);
    const auto tx_ep = packets[0].sender;

    auto send_control = [&](UdpSocket& sock, PacketKind kind, const auto& body,
                            std::uint8_t flags = 0) {
        PreparedPacket pkt{};
        pkt.header = hello;
        pkt.header.ver_kind = make_ver_kind(kind);
        pkt.header.flags = flags;
        pkt.header.payload_bytes = sizeof(body);
        pkt.slice1 = std::as_bytes(std::span(&body, 1));
        OutgoingDatagram out{.peer = &tx_ep};
        fill_outgoing_iov(out, pkt);
        ASSERT_TRUE(sock.send_one(out).value());
        wait_readable(core.native_handle());
        ASSERT_TRUE(core.step(false));
    };

    send_control(healthy, PacketKind::Ready,
                 ReadyBody{.window_capacity = 4096, .subscriber_token = 11}, kFlagFrameCapacity);
    send_control(slow, PacketKind::Ready,
                 ReadyBody{.window_capacity = 4096, .subscriber_token = 22}, kFlagFrameCapacity);
    ASSERT_TRUE(core.is_peer_ready());

    // 发送一帧：healthy 及时确认，slow 停滞超过 slow_consumer_timeout 被驱逐，strict 模式应报 SessionLost。
    ASSERT_TRUE(ring.try_push(std::array<std::byte, 8>{}));
    ASSERT_TRUE(core.step(true));
    send_control(healthy, PacketKind::Sm,
                 SmBody{.consumed_pos = ring.sent_cursor(), .window_capacity = 4096, .subscriber_token = 11});
    std::this_thread::sleep_for(45ms);
    auto res = core.step(true);
    ASSERT_FALSE(res);
    EXPECT_EQ(res.error(), salias::Error::SessionLost);
}

}  // namespace
