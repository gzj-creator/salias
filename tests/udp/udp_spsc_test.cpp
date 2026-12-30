#include "salias/salias.hpp"
#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <net/if.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#if defined(__APPLE__)
#include <sys/sockio.h>
#endif
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <optional>
#include <thread>
#include <type_traits>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct Order24 {
    std::uint64_t seq = 0;
    std::uint64_t price = 0;
    std::uint32_t qty = 0;
    std::uint32_t side = 0;
};
static_assert(sizeof(Order24) == 24);

using Order24Schema = salias::Schema<Order24, 0x5544503234ULL, 1>;
using WrongOrderSchema = salias::Schema<Order24, 0x5544503234ULL, 2>;

TEST(UdpSpscChannelTest, ExplicitPeerStillDetectsRestartOnNewPort) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1062};
    cfg.peer = salias::udp::UdpSocket::open_unicast({}).value().local_endpoint();
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.local = cfg.peer;
    cfg.peer = rx.local_endpoint();
    auto original = Raw::connect(cfg).value().publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(original.wait_ready(1s));
    cfg.local.port = 0;
    auto restarted = Raw::connect(cfg).value().publisher().value();
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (sub.progress() && std::chrono::steady_clock::now() < deadline) {
        (void)restarted.progress();
    }
    auto status = sub.progress();
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::SessionLost);
}

TEST(UdpSpscChannelTest, WildcardSenderAdvertisesSelectedRoute) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1066};
    auto rx = Raw::create(cfg).value();
    cfg.peer = rx.local_endpoint();
    cfg.local = {"0.0.0.0", 0};
    auto tx = Raw::connect(cfg).value();
    const auto advertised = tx.local_endpoint();
    auto pub = tx.publisher().value();
    EXPECT_EQ(advertised.address, "127.0.0.1");
    EXPECT_EQ(pub.local_endpoint(), advertised);
}

TEST(UdpSpscChannelTest, WildcardReceiverEndpointAcceptsLoopbackReply) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1067, .local = {"0.0.0.0", 0}, .mtu_bytes = 512};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    cfg.local = {"127.0.0.1", 0};
    auto pub = Raw::connect(cfg).value().publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    ASSERT_TRUE(pub.send(42));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    std::optional<int> received;
    while (!received && std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(pub.progress());
        received = sub.try_recv_copy<int>().value();
    }
    EXPECT_EQ(received, 42);
}

TEST(UdpSpscChannelTest, ReopeningFixedSubscriberEndsPreviousSession) {
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 8, 1, 1,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1063};
    auto rx = Fixed::create(cfg).value();
    cfg.peer = rx.local_endpoint();
    auto pub = Fixed::connect(cfg).value().publisher().value();
    {
        auto sub = rx.subscriber().value();
        ASSERT_TRUE(sub.wait_ready(1s));
        ASSERT_TRUE(pub.wait_ready(1s));
        for (unsigned i = 0; i < 8; ++i) ASSERT_TRUE(pub.send(Order24{.seq = i}));
        ASSERT_TRUE(pub.progress());
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        unsigned received = 0;
        while (received < 8 && std::chrono::steady_clock::now() < deadline) {
            sub.poll([&](const Order24&) noexcept { ++received; });
            ASSERT_TRUE(pub.progress());
        }
        ASSERT_EQ(received, 8u);
    }
    auto sub = rx.subscriber().value();
    ASSERT_TRUE(pub.send(Order24{.seq = 8}));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (pub.progress() && std::chrono::steady_clock::now() < deadline) (void)sub.progress();
    auto status = pub.progress();
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::SessionLost);
    EXPECT_FALSE(pub.is_ready());
    const auto reset_deadline = std::chrono::steady_clock::now() + 1s;
    while (sub.progress() && std::chrono::steady_clock::now() < reset_deadline) {}
    auto reset = sub.progress();
    ASSERT_FALSE(reset);
    EXPECT_EQ(reset.error(), salias::Error::SessionLost);
}

TEST(UdpSpscChannelTest, AutoMtuHonorsSmallerReceiverAndQueueTimeCountsAgainstTtl) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1064, .mtu_bytes = 512, .enable_crc32c = true};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    cfg.mtu_bytes = 0;
    auto pub = Raw::connect(cfg).value().publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    EXPECT_EQ(pub.effective_mtu_bytes(), 512u);
    ASSERT_TRUE(pub.send_for(1, 5ms));
    std::this_thread::sleep_for(15ms);
    const std::vector<std::byte> body(2048, std::byte{42});
    ASSERT_TRUE(pub.send(body));
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(pub.progress());
        if (auto msg = sub.try_recv()) {
            EXPECT_TRUE(std::ranges::equal(msg->payload, body));
            EXPECT_EQ(sub.expired_messages(), 1u);
            sub.release(*msg);
            return;
        }
    }
    FAIL() << "missing fragmented message";
}

TEST(UdpSpscChannelTest, FirstBackpressuredBatchFlushesPriorTail) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1065, .ring_bytes = 16384};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto pub = Raw::connect(cfg).value().publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    ASSERT_TRUE(pub.send(42));
    const std::vector<std::byte> body(rx.capacity() - 8);
    const std::array<std::span<const std::byte>, 1> batch{body};
    auto sent = pub.send_batch(batch);
    ASSERT_FALSE(sent);
    EXPECT_EQ(sent.error(), salias::Error::BackPressured);
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        if (auto first = sub.try_recv_copy<int>().value()) {
            EXPECT_EQ(*first, 42);
            return;
        }
    }
    FAIL() << "previous tail was never flushed";
}

TEST(UdpRingsUnitTest, PaddingIsSkippedAndPartialFlushPreservesUnsentDeadlines) {
    using namespace salias::detail::udp;
    std::array<std::byte, 256> bytes{};
    UdpVarTxRing tx({}, bytes.data(), 128);
    ASSERT_TRUE(tx.try_push({}, 1100));
    ASSERT_TRUE(tx.try_push({}, 1100));
    tx.prepare_expiries(32, 1040);
    tx.finish_expiries(24, 32, 1040);
    tx.prepare_expiries(32, 1120);
    tx.finish_expiries(32, 32, 1120);
    std::uint64_t first, second;
    std::memcpy(&first, bytes.data() + 8, sizeof(first));
    std::memcpy(&second, bytes.data() + 24, sizeof(second));
    EXPECT_EQ(first, 60u);
    EXPECT_EQ(second, 0u);

    UdpVarRxRing rx({}, bytes.data(), 128);
    struct Frame { VarHeader header; std::uint64_t value; };
    const Frame frames[] = {{{8, kVarFlagPadding | kVarFlagCommitted}, 999},
        {{8, kVarStandardFlags}, 42}};
    ASSERT_TRUE(rx.ingest_bytes(0, std::as_bytes(std::span(frames)), 1));
    std::array<std::span<const std::byte>, 2> batch{};
    EXPECT_EQ(rx.peek_plain_batch(batch), 0u);
    auto msg = rx.try_read();
    ASSERT_TRUE(msg);
    EXPECT_EQ(salias::detail::copy_from_bytes<std::uint64_t>(msg->payload), 42u);
    EXPECT_EQ(msg->sequence, 0u);
}

TEST(UdpSpscChannelTest, NewHelloFromChangedSourcePortEndsOldSession) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1050};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto first = Raw::connect(cfg).value();
    auto original = first.publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(original.wait_ready(1s));
    // 保留原 socket，确保重启会话取得另一个临时源端口。
    auto second = Raw::connect(cfg).value();
    ASSERT_NE(first.local_endpoint().port, second.local_endpoint().port);
    auto restarted = second.publisher().value();
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (sub.progress() && std::chrono::steady_clock::now() < deadline) {
        (void)restarted.progress();
    }
    auto status = sub.progress();
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), salias::Error::SessionLost);
    auto reset = restarted.wait_ready(1s);
    ASSERT_FALSE(reset);
    EXPECT_EQ(reset.error(), salias::Error::SessionLost);
}

TEST(UdpSpscChannelTest, EndpointCopiesSharePolicyAndReleaseTheirSlots) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1051};
    auto tx = Raw::connect(cfg).value();
    {
        auto original = tx.publisher().value();
        auto copy = original;
        copy.set_auto_flush(true);
        EXPECT_TRUE(original.auto_flush());
        original = {};
        EXPECT_FALSE(tx.publisher());
        EXPECT_GT(copy.next_timeout(), 0ns);
        ASSERT_TRUE(copy.progress());
        EXPECT_GT(copy.next_timeout(), 0ns);
    }
    EXPECT_TRUE(tx.publisher());
    auto check_reopen = [&]<class Channel>() {
        auto rx = Channel::create(cfg).value();
        auto out = cfg;
        out.peer = rx.local_endpoint();
        auto sender = Channel::connect(out).value();
        for (int i = 0; i < 2; ++i) {
            auto sub = rx.subscriber().value();
            auto pub = sender.publisher().value();
            ASSERT_TRUE(sub.wait_ready(1s));
            ASSERT_TRUE(pub.wait_ready(1s));
        }
    };
    check_reopen.template operator()<Raw>();
    check_reopen.template operator()<Fixed>();
}

TEST(UdpSpscChannelTest, DuplexReopenKeepsTheAdvertisedPort) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    auto port = [](int fd) {
        sockaddr_in address{};
        socklen_t length = sizeof(address);
        EXPECT_EQ(::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length), 0);
        return ntohs(address.sin_port);
    };
    auto check = [&]<class Channel>() {
        auto ch = Channel::create({.channel_id = 1060}).value();
        const auto primary = ch.local_endpoint().port;
        auto reopen = [&](auto open_first, auto open_second) {
            auto first = open_first();
            ASSERT_EQ(port(first->native_handle()), primary);
            auto other = open_second();
            ASSERT_NE(port(other->native_handle()), primary);
            for (int i = 0; i < 2; ++i) {
                first.reset();
                first = open_first();
                EXPECT_EQ(port(first->native_handle()), primary);
                other.reset();
                other = open_second();
                EXPECT_NE(port(other->native_handle()), primary);
            }
        };
        auto reader = [&] { return std::optional{ch.subscriber().value()}; };
        auto writer = [&] { return std::optional{ch.publisher().value()}; };
        reopen(reader, writer);
        reopen(writer, reader);
    };
    check.template operator()<Raw>();
    check.template operator()<Fixed>();
}

TEST(UdpSpscChannelTest, BroadcastResetRequiresAnEstablishedSession) {
    using namespace salias::udp;
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1061, .mtu_bytes = 512};
    auto ch = Raw::create(cfg).value();
    auto sub = ch.subscriber().value();
    auto peer = UdpSocket::open_unicast({}).value();
    const auto dest = parse_ipv4_endpoint(ch.local_endpoint()).value();
    SludHeader header{};
    header.channel_id = cfg.channel_id;
    header.session_epoch = 123;
    auto send = [&](PacketKind kind, auto body) {
        header.ver_kind = make_ver_kind(kind);
        header.payload_bytes = sizeof(body);
        OutgoingDatagram packet{};
        packet.peer = &dest;
        packet.iov[0] = {&header, sizeof(header)};
        packet.iov[1] = {&body, sizeof(body)};
        packet.iov_count = 2;
        ASSERT_TRUE(peer.send_one(packet).value());
        pollfd event{sub.native_handle(), POLLIN, 0};
        ASSERT_EQ(::poll(&event, 1, 1000), 1);
    };
    send(PacketKind::Reset, ResetBody{});
    ASSERT_TRUE(sub.progress());
    send(PacketKind::Hello, HelloBody{.ring_capacity = cfg.ring_bytes, .mtu_bytes = cfg.mtu_bytes});
    ASSERT_TRUE(sub.wait_ready(1s));
    header.stream_pos = 48;
    send(PacketKind::Data, std::uint64_t{});
    ASSERT_TRUE(sub.progress());
    EXPECT_LT(sub.next_timeout(), 10ms);
    send(PacketKind::Gap, GapBody{});
    ASSERT_TRUE(sub.progress());
    EXPECT_LT(sub.next_timeout(), 10ms);
    send(PacketKind::Gap, GapBody{.new_stream_pos = 16});
    ASSERT_TRUE(sub.progress());
    EXPECT_LT(sub.next_timeout(), 10ms);
    send(PacketKind::Reset, ResetBody{});
    auto result = sub.progress();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), salias::Error::SessionLost);
}

TEST(UdpSpscChannelTest, PollGroupCanRetryAfterInvalidShard) {
    using namespace salias::udp;
    auto primary = UdpSocket::open_unicast({}).value();
    UdpSocket invalid;
    RxPollGroup group;
    ASSERT_TRUE(group.open(primary, {}));
    EXPECT_FALSE(group.open(primary, std::span(&invalid, 1)));
    EXPECT_EQ(group.native_handle(), -1);
    EXPECT_TRUE(group.open(primary, {}));
    EXPECT_GE(group.native_handle(), 0);
}

TEST(UdpSpscChannelTest, PollGroupReportsFirstAndLastOf64Sockets) {
    using namespace salias::udp;
    auto primary = UdpSocket::open_unicast({}).value();
    std::vector<UdpSocket> others;
    others.reserve(63);
    for (int i = 0; i < 63; ++i) others.push_back(UdpSocket::open_unicast({}).value());
    RxPollGroup group;
    ASSERT_TRUE(group.open(primary, others));
    EXPECT_EQ(group.ready_mask().value(), 0u);
    auto sender = UdpSocket::open_unicast({}).value();
    std::byte data{};
    OutgoingDatagram packet{};
    packet.iov[0] = {&data, sizeof(data)};
    packet.iov_count = 1;
    for (auto* target : {&primary, &others.back()}) {
        const auto ep = parse_ipv4_endpoint(target->local_endpoint()).value();
        packet.peer = &ep;
        ASSERT_TRUE(sender.send_one(packet).value());
    }
    constexpr auto expected = (std::uint64_t{1} << 63) | 1u;
    const auto limit = std::chrono::steady_clock::now() + 1s;
    while (group.ready_mask().value() != expected && std::chrono::steady_clock::now() < limit) {}
    EXPECT_EQ(group.ready_mask().value(), expected);
}

TEST(UdpSpscChannelTest, BatchReceiveAfterSendAndMoveUsesCurrentBuffers) {
    using namespace salias::udp;
    auto socket = UdpSocket::open_unicast({}).value();
    const auto dest = parse_ipv4_endpoint(socket.local_endpoint()).value();
    std::array<std::byte, 2> sent{std::byte{42}, std::byte{43}};
    OutgoingDatagram out{};
    out.peer = &dest;
    out.iov[0] = {sent.data(), 1};
    out.iov[1] = {sent.data() + 1, 1};
    out.iov_count = 2;
    ASSERT_EQ(socket.send_batch(std::span(&out, 1)).value(), 1u);
    auto moved = std::move(socket);
    std::array<std::byte, 2> received{};
    IncomingDatagram packet{.buffer = received.data(), .capacity = received.size()};
    pollfd event{moved.native_handle(), POLLIN, 0};
    ASSERT_EQ(::poll(&event, 1, 1000), 1);
    ASSERT_EQ(moved.recv_batch(std::span(&packet, 1)).value(), 1u);
    EXPECT_EQ(received, sent);
    socket = std::move(moved);
    ASSERT_EQ(socket.send_batch(std::span(&out, 1)).value(), 1u);
    ASSERT_EQ(::poll(&event, 1, 1000), 1);
    received.fill(std::byte{});
    ASSERT_EQ(socket.recv_batch(std::span(&packet, 1)).value(), 1u);
    EXPECT_EQ(received, sent);
}

TEST(UdpSpscChannelTest, VeryLongTimeoutWaitsForDelayedHello) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1052};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    std::jthread delayed([&] {
      std::this_thread::sleep_for(10ms);
      auto pub = Raw::connect(cfg).value().publisher().value();
      (void)pub.wait_ready(1s);
    });
    EXPECT_TRUE(sub.wait_ready(std::chrono::milliseconds{18'446'744'073'710LL}));
}

TEST(UdpSpscChannelTest, StartupMtuUsesLoopbackAndHonorsExplicitLimit) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1012};
    auto receiver = Raw::create(cfg).value();
    auto sub = receiver.subscriber().value();
    ifreq request{};
#if defined(__APPLE__)
    std::strcpy(request.ifr_name, "lo0");
#else
    std::strcpy(request.ifr_name, "lo");
#endif
    ASSERT_EQ(::ioctl(sub.native_handle(), SIOCGIFMTU, &request), 0);
    const auto budget = std::min(request.ifr_mtu - 28, 9216);
    EXPECT_EQ(sub.effective_mtu_bytes(), budget);
    cfg.peer = receiver.local_endpoint();
    auto pub = Raw::connect(cfg).value().publisher().value();
    EXPECT_EQ(pub.effective_mtu_bytes(), budget);
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    cfg.mtu_bytes = 512;
    EXPECT_EQ(pub.effective_mtu_bytes(), budget);
    cfg.peer = {};
    auto fixed_rx = Fixed::create(cfg).value();
    auto fixed_sub = fixed_rx.subscriber().value();
    cfg.peer = fixed_rx.local_endpoint();
    auto fixed_pub = Fixed::connect(cfg).value().publisher().value();
    EXPECT_EQ(fixed_sub.effective_mtu_bytes(), 512u);
    EXPECT_EQ(fixed_pub.effective_mtu_bytes(), 512u);
    ASSERT_TRUE(fixed_sub.wait_ready(1s));
    ASSERT_TRUE(fixed_pub.wait_ready(1s));
    cfg.mtu_bytes = 95;
    auto too_small = Raw::create(cfg);
    ASSERT_FALSE(too_small);
    EXPECT_EQ(too_small.error(), salias::Error::BadConfig);
    cfg.mtu_bytes = 9217;
    auto too_large = Fixed::connect(cfg);
    ASSERT_FALSE(too_large);
    EXPECT_EQ(too_large.error(), salias::Error::BadConfig);
}

TEST(UdpSpscChannelTest, DatagramCapacityAccountsForAlignmentCrcAndWholeSlots) {
    using salias::udp::data_bytes;
    EXPECT_EQ(data_bytes(1252, false, 8), 1224u);
    EXPECT_EQ(data_bytes(1472, false, 8), 1448u);
    EXPECT_EQ(data_bytes(1472, true, 8), 1440u);
    EXPECT_EQ(data_bytes(8972, false, 8), 8944u);
    EXPECT_EQ(data_bytes(8972, true, 24), 372u * 24);
    using Schema = salias::Schema<std::array<std::byte, 100>, 1013, 1>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1013, .mtu_bytes = 128, .enable_crc32c = true};
    auto rx = Fixed::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto pub = Fixed::connect(cfg).value().publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    ASSERT_TRUE(pub.send(Schema::message_type{}));
    cfg.mtu_bytes = 127;
    auto invalid = Fixed::connect(cfg);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), salias::Error::BadConfig);
}

// 用户态可编程丢包/乱序/篡改/重放 UDP 代理，用于确定性验证 SLUD v2 Selective Repeat 与 PTO 尾包恢复
class LossyUdpProxy {
public:
    struct Rule {
        bool drop_first_hello = false;
        std::uint32_t drop_every_nth_data = 0;
        std::uint32_t reorder_every_nth_data = 0;
        bool drop_specific_data_idx = false;
        std::uint32_t target_drop_data_idx = 0;
        bool corrupt_first_data = false;
    };

    LossyUdpProxy(salias::EndpointAddress real_rx, Rule rule) : rule_(rule) {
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

    ~LossyUdpProxy() {
        worker_.request_stop();
        if (worker_.joinable()) worker_.join();
        if (fd_ >= 0) ::close(fd_);
    }

    [[nodiscard]] salias::EndpointAddress endpoint() const noexcept { return proxy_ep_; }
    [[nodiscard]] std::uint32_t dropped_packets() const noexcept {
        return dropped_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint32_t reordered_packets() const noexcept {
        return reordered_.load(std::memory_order_relaxed);
    }

private:
    void run(std::stop_token st) {
        std::vector<std::uint8_t> delayed_pkt;
        std::array<std::uint8_t, 9216> buf{};
        std::uint32_t data_seen = 0;
        bool hello_dropped = false;
        bool corrupted_once = false;

        while (!st.stop_requested()) {
            sockaddr_in sender{};
            socklen_t slen = sizeof(sender);
            const ssize_t n = ::recvfrom(fd_, buf.data(), buf.size(), 0,
                                         reinterpret_cast<sockaddr*>(&sender), &slen);
            if (n < 0) {
                std::this_thread::sleep_for(50us);
                continue;
            }

            const bool from_rx = (sender.sin_port == rx_addr_.sin_port);
            if (from_rx) {
                // 控制包（READY / SM / NAK / RESET）原样回传给真实 TX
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
                const std::uint16_t payload_len =
                    static_cast<std::uint16_t>(buf[6]) | (static_cast<std::uint16_t>(buf[7]) << 8u);
                if (kind == 1 && rule_.drop_first_hello && !hello_dropped) {
                    hello_dropped = true;
                    dropped_.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                if (kind == 3 && payload_len > 0) {
                    ++data_seen;
                    if (rule_.corrupt_first_data && !corrupted_once) {
                        corrupted_once = true;
                        buf[24] ^= 0xFFu;
                    }
                    if (rule_.drop_specific_data_idx && data_seen == rule_.target_drop_data_idx) {
                        dropped_.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (rule_.drop_every_nth_data > 0 && (data_seen % rule_.drop_every_nth_data) == 0) {
                        dropped_.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (rule_.reorder_every_nth_data > 0 && delayed_pkt.empty() &&
                        (data_seen % rule_.reorder_every_nth_data) == 0) {
                        delayed_pkt.assign(buf.begin(), buf.begin() + n);
                        continue;
                    }
                }
            }

            (void)::sendto(fd_, buf.data(), static_cast<std::size_t>(n), 0,
                           reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));

            if (!delayed_pkt.empty()) {
                // 先让后一个包到达（制造真实乱序），随即放出被暂存的前一个包，并额外重放一次验证幂等去重
                (void)::sendto(fd_, delayed_pkt.data(), delayed_pkt.size(), 0,
                               reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));
                (void)::sendto(fd_, delayed_pkt.data(), delayed_pkt.size(), 0,
                               reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));
                delayed_pkt.clear();
                reordered_.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    int fd_ = -1;
    Rule rule_{};
    salias::EndpointAddress proxy_ep_{};
    sockaddr_in rx_addr_{};
    sockaddr_in tx_addr_{};
    bool tx_known_ = false;
    std::atomic<std::uint32_t> dropped_{0};
    std::atomic<std::uint32_t> reordered_{0};
    std::jthread worker_;
};

TEST(UdpRingsUnitTest, MissingRangeCrossesBitmapWordsAndRingEnd) {
    salias::detail::udp::SlotSackBitmap<256> bits;
    for (std::uint64_t start = 0; start < 256; ++start) {
        for (std::uint32_t gap = 1; gap < 256; ++gap) {
            bits.reset();
            bits.mark_and_advance(start, start + gap, 1);
            ASSERT_EQ(bits.first_missing_count(start), gap);
        }
    }
    salias::detail::udp::SlotSackBitmap<8> small;
    small.mark_and_advance(6, 9, 1);
    EXPECT_EQ(small.first_missing_count(6), 3u);
}

TEST(UdpRingsUnitTest, Crc32cMatchesKnownVectorAndSoftware) {
    const char data[] = "123456789";
    const auto bytes = std::as_bytes(std::span(data, 9));
    auto crc = salias::udp::crc32c_update(~0u, bytes.first(5));
    crc = salias::udp::crc32c_update(crc, bytes.subspan(5));
    EXPECT_EQ(~crc, 0xe3069283u);
    EXPECT_EQ(crc, salias::udp::crc_detail::update_sw(
                       ~0u, reinterpret_cast<const std::uint8_t*>(data), 9));
}

TEST(UdpSpscChannelTest, TruncatedDatagramCannotHideNextPacket) {
    using namespace salias::udp;
    auto rx = UdpSocket::open_unicast({}).value();
    auto tx = UdpSocket::open_unicast({}).value();
    const auto peer = parse_ipv4_endpoint(rx.local_endpoint()).value();
    std::array<std::byte, 32> bytes{};
    OutgoingDatagram out{};
    out.peer = &peer;
    out.iov_count = 1;
    out.iov[0] = {bytes.data(), bytes.size()};
    ASSERT_TRUE(tx.send_one(out).value());
    out.iov[0].iov_len = 4;
    ASSERT_TRUE(tx.send_one(out).value());
    std::array<IncomingDatagram, 2> packets{};
    std::array<std::byte, 16> storage{};
    packets[0].buffer = storage.data();
    packets[1].buffer = storage.data() + 8;
    packets[0].capacity = packets[1].capacity = 8;
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto count = rx.recv_batch(packets).value();
        if (!count) continue;
        ASSERT_EQ(count, 1u);
        EXPECT_EQ(packets[0].size, 4u);
        return;
    }
    FAIL() << "valid datagram missing";
}

TEST(UdpSpscChannelTest, ProfileSetsInitialFlushPolicy) {
    using Var = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    for (auto profile : {salias::Profile::Throughput, salias::Profile::LowLatency}) {
        salias::UdpConfig cfg{.channel_id = 1033, .profile = profile};
        auto rx = Var::create(cfg).value();
        cfg.peer = rx.local_endpoint();
        auto var = Var::connect(cfg).value().publisher().value();
        auto fixed = Fixed::connect(cfg).value().publisher().value();
        EXPECT_EQ(var.auto_flush(), profile == salias::Profile::LowLatency);
        EXPECT_EQ(fixed.auto_flush(), var.auto_flush());
        var.set_auto_flush(!var.auto_flush());
        EXPECT_NE(fixed.auto_flush(), var.auto_flush());
    }
}

TEST(UdpSpscChannelTest, ExpiredWindowReturnsCreditWithoutTailProbe) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    for (int method = 0; method < 3; ++method) {
        salias::UdpConfig cfg{.channel_id = 1034, .ring_bytes = 16384, .mtu_bytes = 1472};
        auto rx = Raw::create(cfg).value();
        auto sub = rx.subscriber().value();
        cfg.peer = rx.local_endpoint();
        auto tx = Raw::connect(cfg).value();
        auto pub = tx.publisher().value();
        ASSERT_TRUE(sub.wait_ready(1s));
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (!tx.connected_consumer_count() && std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(pub.progress());
        }
        ASSERT_EQ(tx.connected_consumer_count(), 1u);
        ASSERT_TRUE(pub.send_for(std::vector<std::byte>(rx.capacity() - 16), 0ns));
        // 只驱动接收端，跳过最后一帧后应主动发 SM。
        while (!sub.expired_messages() && std::chrono::steady_clock::now() < deadline) {
            if (method == 0) {
                EXPECT_FALSE(sub.try_recv());
            } else if (method == 1) {
                EXPECT_FALSE(sub.try_recv_copy<int>().value());
            } else {
                EXPECT_EQ(sub.poll([](const salias::Message&) noexcept {}), 0u);
            }
        }
        ASSERT_EQ(sub.expired_messages(), 1u);
        // 发布端满窗重试会收控制报文，期间不再驱动接收端，PTO 无法帮忙。
        bool accepted = false;
        while (!accepted && std::chrono::steady_clock::now() < deadline) {
            auto next = pub.send(42);
            if (!next) { ASSERT_EQ(next.error(), salias::Error::BackPressured); }
            accepted = next.has_value();
        }
        EXPECT_TRUE(accepted);
    }
}

TEST(UdpRingsUnitTest, GapMakesAlreadyBufferedFrameReadableWithoutMoreData) {
    using namespace salias::detail::udp;
    std::array<std::byte, 128> tx_storage{}, rx_storage{};
    UdpVarTxRing tx({}, tx_storage.data(), 64);
    UdpVarRxRing rx({}, rx_storage.data(), 64);
    const std::array payload{std::byte{43}};
    ASSERT_TRUE(tx.try_push(payload, 100));
    ASSERT_TRUE(rx.ingest_bytes(16, tx.slice(0, tx.unsent_bytes()), 1000));
    EXPECT_FALSE(rx.try_read(1000));
    rx.skip_to_gap(16, 1010);
    auto msg = rx.try_read(1011);
    ASSERT_TRUE(msg);
    EXPECT_EQ(msg->expires_at_monotonic_ns, 1110u);
    EXPECT_TRUE(std::ranges::equal(msg->payload, payload));
}

TEST(UdpRingsUnitTest, SackBitmapAndByteIntervalsCoalesceOutOfOrderSlices) {
    salias::detail::udp::SlotSackBitmap<128> bitmap;
    EXPECT_EQ(bitmap.mark_and_advance(0, 2, 3), 0u);  // [2, 5) 乱序先到
    EXPECT_EQ(bitmap.first_missing_count(0), 2u);     // 缺失 [0, 2)
    EXPECT_EQ(bitmap.first_missing_count(1), 1u);
    EXPECT_EQ(bitmap.mark_and_advance(0, 0, 2), 5u);  // 补齐 [0, 2) 后一次性跳到 5！
    EXPECT_FALSE(bitmap.has_out_of_order());

    salias::detail::udp::ByteSackIntervals intervals;
    EXPECT_EQ(intervals.mark_and_advance(0, 1440, 64), 0u);
    EXPECT_EQ(intervals.mark_and_advance(0, 1504, 128), 0u);
    EXPECT_EQ(intervals.first_missing_bytes(0), 1440u);
    EXPECT_EQ(intervals.mark_and_advance(0, 0, 1440), 1632u);
    EXPECT_FALSE(intervals.has_out_of_order());
}

// 先销毁所有发送端 Channel 句柄，再让存活的发布端处理 READY 和后续数据。
template <class Channel>
void check_publisher_lifetime(salias::UdpFanout fanout) {
    salias::UdpConfig cfg{.channel_id = 1010, .fanout = fanout};
    auto rx = Channel::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto pub = [&] {
        auto tx = Channel::connect(cfg).value();
        auto first = tx.publisher().value();
        if constexpr (std::is_copy_constructible_v<decltype(first)>) {
            return decltype(first)(first);
        } else {
            return first;
        }
    }();

    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.progress());
    ASSERT_TRUE(pub.wait_ready(1s));
    ASSERT_TRUE(pub.send(Order24{42, 1001, 3, 1}));
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(pub.progress());
        auto got = sub.try_recv_copy();
        ASSERT_TRUE(got);
        if (!*got) continue;
        EXPECT_EQ((*got)->seq, 42u);
        EXPECT_EQ((*got)->price, 1001u);
        return;
    }
    FAIL() << "publisher did not deliver after channel destruction";
}

TEST(UdpSpscChannelTest, PublisherOutlivesChannel) {
    using Var = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    for (auto fanout : {salias::UdpFanout::Unicast, salias::UdpFanout::MultiUnicast}) {
        SCOPED_TRACE(static_cast<int>(fanout));
        check_publisher_lifetime<Var>(fanout);
        check_publisher_lifetime<Fixed>(fanout);
    }
}

TEST(UdpSpscChannelTest, UnknownWindowDefersLargeFramesAndKeepsSmallFramesFlowing) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    const auto window = std::max<std::size_t>(16384, ::getpagesize());
    salias::UdpConfig cfg{.channel_id = 1014, .ring_bytes = window};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    cfg.ring_bytes = 4 * window;
    auto pub = Raw::connect(cfg).value().publisher().value();
    const std::vector<std::byte> large(std::max<std::size_t>(20000, window + 1));
    auto sent = pub.send(large);
    ASSERT_FALSE(sent);
    EXPECT_EQ(sent.error(), salias::Error::BackPressured);
    const std::array<std::span<const std::byte>, 1> batch{large};
    auto batched = pub.send_batch(batch);
    ASSERT_FALSE(batched);
    EXPECT_EQ(batched.error(), salias::Error::BackPressured);
    ASSERT_TRUE(pub.send(43));
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));
    auto receive = [&] {
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        do {
            (void)pub.progress();
            if (auto msg = sub.try_recv_copy<int>().value()) return *msg;
        } while (std::chrono::steady_clock::now() < deadline);
        return -1;
    };
    EXPECT_EQ(receive(), 43);
    auto rejected = pub.send(large);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), salias::Error::MessageTooLarge);
    auto ttl = pub.try_claim_for(window - 8, 1s);
    ASSERT_FALSE(ttl);
    EXPECT_EQ(ttl.error(), salias::Error::MessageTooLarge);
    ASSERT_TRUE(pub.send(44));
    EXPECT_EQ(receive(), 44);
}

TEST(UdpSpscChannelTest, BufferedFrameExpiresWithoutAnotherDatagram) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                               salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1011};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto tx = Raw::connect(cfg).value();
    auto pub = tx.publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));

    // 三帧合包，读到首帧即可确认带 TTL 的帧也已进入接收环。
    pub.set_auto_flush(false);
    ASSERT_TRUE(pub.send(1));
    ASSERT_TRUE(pub.send_for(2, 5ms));
    ASSERT_TRUE(pub.send(3));
    ASSERT_TRUE(pub.progress());
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    std::optional<int> first;
    while (!first && std::chrono::steady_clock::now() < deadline) {
        first = sub.try_recv_copy<int>().value();
    }
    ASSERT_EQ(first, 1);
    std::this_thread::sleep_for(15ms);
    EXPECT_EQ(sub.try_recv_copy<int>().value(), 3);
    EXPECT_EQ(sub.expired_messages(), 1u);
}

TEST(UdpSpscChannelTest, VariableLengthCoalescingLargeFragmentsWrapAndSparseSm) {
    using UdpChan = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                    salias::Transport::Udp>;

    salias::UdpConfig rx_cfg;
    rx_cfg.channel_id = 1001;
    rx_cfg.local = {"127.0.0.1", 0};
    rx_cfg.ring_bytes = 256u << 10;  // 256 KiB 环，迫使传输 > 1 MiB 数据时多次跨环回绕与触发稀疏 SM
    auto rx_ch = UdpChan::create(rx_cfg);
    ASSERT_TRUE(rx_ch.has_value());
    auto sub = rx_ch->subscriber();
    ASSERT_TRUE(sub.has_value());
    EXPECT_GE(sub->native_handle(), 0);

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = rx_ch->local_endpoint();
    auto tx_ch = UdpChan::connect(tx_cfg);
    ASSERT_TRUE(tx_ch.has_value());
    auto pub = tx_ch->publisher();
    ASSERT_TRUE(pub.has_value());
    EXPECT_GE(pub->native_handle(), 0);

    // 1) 发送 4000 条 64B 小消息（共 > 256KiB 环容量，验证帧合并 + 1/4 窗口稀疏 SM 自动解锁滑窗）
    constexpr std::size_t kSmallCount = 4000;
    std::size_t sent = 0;
    std::size_t recvd = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;

    while (recvd < kSmallCount && std::chrono::steady_clock::now() < deadline) {
        // 批量提交 32 条消息触发单包多帧合并
        pub->set_auto_flush(false);
        for (int b = 0; b < 32 && sent < kSmallCount; ++b) {
            auto res = pub->try_publish(64, [&](std::span<std::byte> dst) noexcept {
              std::memset(dst.data(), 0xAB, dst.size());
              std::memcpy(dst.data(), &sent, sizeof(sent));
            });
            if (!res) {
                ASSERT_EQ(res.error(), salias::Error::BackPressured);
                break;
            }
            ++sent;
        }
        ASSERT_TRUE(pub->progress().has_value());

        (void)sub->poll<64, 256>([&](const salias::Message& msg) noexcept {
          EXPECT_EQ(msg.payload.size(), 64u);
          std::size_t seq = 0;
          std::memcpy(&seq, msg.payload.data(), sizeof(seq));
          EXPECT_EQ(seq, recvd);
          ++recvd;
        });
    }
    ASSERT_EQ(sent, kSmallCount);
    ASSERT_EQ(recvd, kSmallCount);

    // 2) 发送 128 KiB 超大消息（自动切分为 ~90 个 MTU 切片并跨双映射环回绕重组）
    std::vector<std::byte> big(128u * 1024u);
    for (std::size_t i = 0; i < big.size(); ++i) {
        big[i] = static_cast<std::byte>((i * 131u) & 0xFFu);
    }
    pub->set_auto_flush(true);
    ASSERT_TRUE(pub->send(big).has_value());

    bool got_big = false;
    while (!got_big && std::chrono::steady_clock::now() < deadline) {
        (void)pub->progress();
        sub->poll([&](const salias::Message& msg) noexcept {
          ASSERT_EQ(msg.payload.size(), big.size());
          EXPECT_EQ(std::memcmp(msg.payload.data(), big.data(), big.size()), 0);
          got_big = true;
        });
    }
    EXPECT_TRUE(got_big);
}

TEST(UdpSpscChannelTest, SelectiveRepeatRecoversHelloDropOutOfOrderAndTailLoss) {
    using TypedChan = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;

    salias::UdpConfig rx_cfg;
    rx_cfg.channel_id = 1002;
    rx_cfg.local = {"127.0.0.1", 0};
    rx_cfg.nak_delay = 0us;
    rx_cfg.enable_crc32c = true;
    auto rx_ch = TypedChan::create(rx_cfg).value();
    auto sub = rx_ch.subscriber().value();

    // 代理注入：丢弃首包 HELLO + 每 5 个数据包丢 1 个 + 每 3 个数据包乱序并重放 + 丢弃最后一个尾包！
    LossyUdpProxy::Rule rule{};
    rule.drop_first_hello = true;
    rule.drop_every_nth_data = 5;
    rule.reorder_every_nth_data = 3;
    LossyUdpProxy proxy(rx_ch.local_endpoint(), rule);

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = proxy.endpoint();
    auto tx_ch = TypedChan::connect(tx_cfg).value();
    auto pub = tx_ch.publisher().value();

    constexpr std::uint64_t kTotal = 300;
    std::uint64_t sent = 0;
    std::uint64_t expected_seq = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;

    while (expected_seq < kTotal && std::chrono::steady_clock::now() < deadline) {
        if (sent < kTotal) {
            if (pub.send(Order24{sent, 10000 + sent, 10, 1})) {
                ++sent;
            }
        }
        (void)pub.progress();
        sub.poll<32>([&](const Order24& ord) noexcept {
          EXPECT_EQ(ord.seq, expected_seq);
          EXPECT_EQ(ord.price, 10000 + expected_seq);
          ++expected_seq;
        });
        if (expected_seq < kTotal) {
            std::this_thread::sleep_for(50us);
        }
    }

    EXPECT_EQ(expected_seq, kTotal);
    EXPECT_GT(proxy.dropped_packets(), 0u);
    EXPECT_GT(proxy.reordered_packets(), 0u);
}

TEST(UdpSpscChannelTest, FixedChannelDense24ByteSlotsAndInPlaceZeroCopyPoll) {
    using FixedUdp = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 1024, 1, 1,
                                          salias::Transport::Udp>;

    salias::UdpConfig rx_cfg;
    rx_cfg.channel_id = 1003;
    rx_cfg.local = {"127.0.0.1", 0};
    rx_cfg.nak_delay = 0us;
    auto rx_ch = FixedUdp::create(rx_cfg).value();
    auto sub = rx_ch.subscriber().value();

    // 同时注入第 1 个包（尾包）丢失，专门测试单包突发尾包 PTO 探测与恢复！
    LossyUdpProxy::Rule rule{};
    rule.drop_specific_data_idx = true;
    rule.target_drop_data_idx = 1;
    rule.reorder_every_nth_data = 4;
    LossyUdpProxy proxy(rx_ch.local_endpoint(), rule);

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = proxy.endpoint();
    auto tx_ch = FixedUdp::connect(tx_cfg).value();
    auto pub = tx_ch.publisher().value();

    constexpr std::uint64_t kMessages = 2500;
    std::uint64_t sent = 0;
    std::uint64_t received = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;

    while (received < kMessages && std::chrono::steady_clock::now() < deadline) {
        pub.set_auto_flush(false);
        for (int i = 0; i < 60 && sent < kMessages; ++i) {
            auto claim = pub.try_claim();
            if (!claim) break;
            const Order24 v{sent, 50000 + sent, 100, static_cast<std::uint32_t>(sent & 1u)};
            std::memcpy(claim->payload().data(), &v, sizeof(v));
            ASSERT_TRUE(pub.commit(std::move(*claim)).has_value());
            ++sent;
        }
        ASSERT_TRUE(pub.progress().has_value());

        sub.poll<64, 256>([&](const Order24& v) noexcept {
          // 验证原位对齐零拷贝交付引用本身按 alignof(Order24) 严格对齐
          EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&v) % alignof(Order24), 0u);
          EXPECT_EQ(v.seq, received);
          EXPECT_EQ(v.price, 50000 + received);
          ++received;
        });
        if (received < kMessages && sent == kMessages) {
            std::this_thread::sleep_for(50us);
        }
    }

    EXPECT_EQ(sent, kMessages);
    EXPECT_EQ(received, kMessages);
    EXPECT_GE(proxy.dropped_packets(), 1u);
}

TEST(UdpSpscChannelTest, TtlExpirationSchemaMismatchAndCrc32cCorruptionDetection) {
    // 1) 相对 TTL 跨端到期过滤
    {
        using RawUdp = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                       salias::Transport::Udp>;
        salias::UdpConfig rx_cfg{.channel_id = 1004, .local = {"127.0.0.1", 0}};
        auto rx_ch = RawUdp::create(rx_cfg).value();
        auto sub = rx_ch.subscriber().value();

        salias::UdpConfig tx_cfg = rx_cfg;
        tx_cfg.peer = rx_ch.local_endpoint();
        auto tx_ch = RawUdp::connect(tx_cfg).value();
        auto pub = tx_ch.publisher().value();

        ASSERT_TRUE(pub.send_for(std::uint64_t{111}, 0ns).has_value());   // 立即过期
        ASSERT_TRUE(pub.send_for(std::uint64_t{222}, 5s).has_value());    // 长期有效

        std::optional<std::uint64_t> got;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (!got && std::chrono::steady_clock::now() < deadline) {
            (void)pub.progress();
            auto r = sub.try_recv_copy<std::uint64_t>();
            ASSERT_TRUE(r.has_value());
            got = *r;
            if (!got) std::this_thread::sleep_for(50us);
        }
        ASSERT_TRUE(got.has_value());
        EXPECT_EQ(*got, 222u);
        EXPECT_EQ(sub.expired_messages(), 1u);
    }

    // 2) SchemaMismatch 握手期快速拒绝并回传 RESET
    {
        using GoodChan =
            salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
        using BadChan =
            salias::Channel<salias::Mode::FifoSpsc, WrongOrderSchema, salias::Transport::Udp>;

        salias::UdpConfig rx_cfg{.channel_id = 1005, .local = {"127.0.0.1", 0}};
        auto rx_ch = GoodChan::create(rx_cfg).value();
        auto sub = rx_ch.subscriber().value();

        salias::UdpConfig tx_cfg = rx_cfg;
        tx_cfg.peer = rx_ch.local_endpoint();
        auto tx_ch = BadChan::connect(tx_cfg).value();
        auto pub = tx_ch.publisher().value();

        salias::Error rx_err = salias::Error::Ok;
        salias::Error tx_err = salias::Error::Ok;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while ((rx_err == salias::Error::Ok || tx_err == salias::Error::Ok) &&
               std::chrono::steady_clock::now() < deadline) {
            if (auto p = pub.progress(); !p) tx_err = p.error();
            if (auto s = sub.try_recv_copy(); !s) rx_err = s.error();
            std::this_thread::sleep_for(50us);
        }
        EXPECT_EQ(rx_err, salias::Error::SchemaMismatch);
        EXPECT_EQ(tx_err, salias::Error::SchemaMismatch);
    }

    // 3) CRC32C 字节篡改检测
    {
        using TypedChan =
            salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
        salias::UdpConfig rx_cfg{
            .channel_id = 1006, .local = {"127.0.0.1", 0}, .enable_crc32c = true};
        auto rx_ch = TypedChan::create(rx_cfg).value();
        auto sub = rx_ch.subscriber().value();

        LossyUdpProxy::Rule rule{};
        rule.corrupt_first_data = true;
        LossyUdpProxy proxy(rx_ch.local_endpoint(), rule);

        salias::UdpConfig tx_cfg = rx_cfg;
        tx_cfg.peer = proxy.endpoint();
        auto tx_ch = TypedChan::connect(tx_cfg).value();
        auto pub = tx_ch.publisher().value();

        ASSERT_TRUE(pub.send(Order24{1, 100, 1, 0}).has_value());
        salias::Error rx_err = salias::Error::Ok;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (rx_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
            (void)pub.progress();
            auto r = sub.try_recv_copy();
            if (!r) rx_err = r.error();
            std::this_thread::sleep_for(50us);
        }
        EXPECT_EQ(rx_err, salias::Error::ChecksumMismatch);
    }
}

TEST(UdpSpscChannelTest, MovedFromSubscriberAndPublisherDoNotDangle) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Typed = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1080};

    salias::Subscriber<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Udp>
        moved_from_sub;
    salias::Publisher<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Udp>
        moved_from_pub;
    {
        auto rx = Raw::create(cfg).value();
        auto sub1 = rx.subscriber().value();
        auto tx_cfg = cfg;
        tx_cfg.peer = rx.local_endpoint();
        auto tx = Raw::connect(tx_cfg).value();
        auto pub1 = tx.publisher().value();

        auto sub2 = std::move(sub1);
        moved_from_sub = std::move(sub2);
        auto sub3 = std::move(moved_from_sub);
        auto pub2 = std::move(pub1);
        moved_from_pub = std::move(pub2);
        auto pub3 = std::move(moved_from_pub);
        (void)sub3;
        (void)pub3;
    }
    // UdpVarRxImpl / UdpVarTxImpl 均已析构释放，对 moved-from 对象调用观测接口不得触发 UAF。
    EXPECT_EQ(moved_from_sub.expired_messages(), 0u);
    EXPECT_FALSE(moved_from_sub.try_recv().has_value());
    EXPECT_EQ(moved_from_sub.poll([](const salias::Message&) noexcept {}), 0u);
    EXPECT_FALSE(moved_from_sub.progress().has_value());
    EXPECT_FALSE(moved_from_pub.auto_flush());
    moved_from_pub.set_auto_flush(true);
    EXPECT_FALSE(moved_from_pub.progress().has_value());

    salias::Subscriber<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>
        moved_from_typed;
    {
        auto rx = Typed::create(cfg).value();
        moved_from_typed = rx.subscriber().value();
        auto live = std::move(moved_from_typed);
        (void)live;
    }
    EXPECT_EQ(moved_from_typed.expired_messages(), 0u);
}

TEST(UdpSpscChannelTest, TrailingExpiredFrameWhileBorrowingReclaimsWindowOnRelease) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1081, .ring_bytes = 16384};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    cfg.peer = rx.local_endpoint();
    auto pub = Raw::connect(cfg).value().publisher().value();
    ASSERT_TRUE(sub.wait_ready(1s));
    ASSERT_TRUE(pub.wait_ready(1s));

    const std::vector<std::byte> m1_body(64, std::byte{0x11});
    const std::vector<std::byte> m2_expired(rx.capacity() - 128, std::byte{0x22});
    ASSERT_TRUE(pub.send(m1_body));
    ASSERT_TRUE(pub.send_for(m2_expired, 2ms));
    ASSERT_TRUE(pub.progress());

    const auto deadline = std::chrono::steady_clock::now() + 1s;
    // 先在接收端借用首帧 m1 并确保 m2 已入环转换为本机绝对截止时间，再等待 m2 的 2ms TTL 到期。
    std::optional<salias::Message> borrowed;
    while (!borrowed && std::chrono::steady_clock::now() < deadline) {
        (void)pub.progress();
        borrowed = sub.try_recv();
    }
    ASSERT_TRUE(borrowed.has_value());
    EXPECT_EQ(borrowed->payload.size(), m1_body.size());
    for (int i = 0; i < 4; ++i) {
        (void)pub.progress();
        ASSERT_TRUE(sub.progress());
    }
    std::this_thread::sleep_for(15ms);

    // 在释放 m1 前再次 try_recv() 扫描并跳过占满剩余窗口的尾部过期大帧 m2。
    while (sub.expired_messages() == 0 && std::chrono::steady_clock::now() < deadline) {
        (void)pub.progress();
        EXPECT_FALSE(sub.try_recv().has_value());
        std::this_thread::sleep_for(200us);
    }
    EXPECT_EQ(sub.expired_messages(), 1u);

    // 释放 m1 必须一并回收尾部已跳过过期帧区间并触发稀疏 SM 更新发送端窗口。
    sub.release(*borrowed);

    const std::vector<std::byte> m3_large(rx.capacity() / 2, std::byte{0x33});
    bool sent_m3 = false;
    while (!sent_m3 && std::chrono::steady_clock::now() < deadline) {
        (void)pub.progress();
        if (pub.send(m3_large)) {
            sent_m3 = true;
            break;
        }
        std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(sent_m3);
    ASSERT_TRUE(pub.progress());

    std::optional<salias::Message> got_m3;
    while (!got_m3 && std::chrono::steady_clock::now() < deadline) {
        (void)pub.progress();
        got_m3 = sub.try_recv();
    }
    ASSERT_TRUE(got_m3.has_value());
    EXPECT_EQ(got_m3->payload.size(), m3_large.size());
    sub.release(*got_m3);
}

TEST(UdpSpscChannelTest, OversizedCorruptedVarHeaderFailsSessionInsteadOfStalling) {
    using namespace salias::udp;
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig cfg{.channel_id = 1082, .ring_bytes = 16384, .mtu_bytes = 512};
    auto rx = Raw::create(cfg).value();
    auto sub = rx.subscriber().value();
    auto peer = UdpSocket::open_unicast({}).value();
    const auto dest = parse_ipv4_endpoint(rx.local_endpoint()).value();

    SludHeader header{};
    header.channel_id = cfg.channel_id;
    header.session_epoch = 777;
    auto send_pkt = [&](PacketKind kind, std::uint64_t pos, auto body) {
        header.ver_kind = make_ver_kind(kind);
        header.stream_pos = pos;
        header.payload_bytes = sizeof(body);
        OutgoingDatagram out{};
        out.peer = &dest;
        out.iov[0] = {&header, sizeof(header)};
        out.iov[1] = {&body, sizeof(body)};
        out.iov_count = 2;
        ASSERT_TRUE(peer.send_one(out).value());
    };

    send_pkt(PacketKind::Hello, 0,
             HelloBody{.ring_capacity = rx.capacity(), .mtu_bytes = cfg.mtu_bytes});
    ASSERT_TRUE(sub.wait_ready(1s));

    // 注入 VarHeader.len 超过接收环总容量的畸形帧头，必须立即报错并向对端发送 RESET。
    struct BadFrame {
        salias::detail::udp::VarHeader hdr;
        std::uint64_t body;
    } bad{{static_cast<std::uint32_t>(rx.capacity() * 2), salias::detail::udp::kVarStandardFlags},
        0};
    send_pkt(PacketKind::Data, 0, bad);

    const auto deadline = std::chrono::steady_clock::now() + 1s;
    salias::Error rx_err = salias::Error::Ok;
    while (rx_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
        auto st = sub.try_recv_copy<std::uint64_t>();
        if (!st) rx_err = st.error();
        std::this_thread::sleep_for(50us);
    }
    EXPECT_EQ(rx_err, salias::Error::MessageTooLarge);
}

TEST(UdpSpscChannelTest, TailFramesDrainBeforeReportingSessionReset) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    // 1) 变长通道：同一套接字队列同时积压 DATA 与新会话 HELLO（触发 SessionLost），尾帧仍可完整读出
    {
        salias::UdpConfig cfg{.channel_id = 1083};
        auto rx = Raw::create(cfg).value();
        auto sub = rx.subscriber().value();
        cfg.peer = rx.local_endpoint();
        auto first = Raw::connect(cfg).value();
        auto pub = first.publisher().value();
        ASSERT_TRUE(sub.wait_ready(1s));
        ASSERT_TRUE(pub.wait_ready(1s));

        ASSERT_TRUE(pub.send(777));
        ASSERT_TRUE(pub.send(888));
        ASSERT_TRUE(pub.progress());

        auto second = Raw::connect(cfg).value();
        auto restarted = second.publisher().value();
        (void)restarted.progress();
        std::this_thread::sleep_for(5ms);

        auto v1 = sub.try_recv_copy<int>();
        ASSERT_TRUE(v1.has_value() && v1->has_value());
        EXPECT_EQ(**v1, 777);
        auto v2 = sub.try_recv_copy<int>();
        ASSERT_TRUE(v2.has_value() && v2->has_value());
        EXPECT_EQ(**v2, 888);

        const auto deadline = std::chrono::steady_clock::now() + 1s;
        salias::Error term = salias::Error::Ok;
        while (term == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
            (void)restarted.progress();
            auto v3 = sub.try_recv_copy<int>();
            if (!v3) term = v3.error();
            std::this_thread::sleep_for(50us);
        }
        EXPECT_EQ(term, salias::Error::SessionLost);
    }

    // 2) 定长通道：同样先排空已入环槽位再暴露 SessionLost
    {
        salias::UdpConfig cfg{.channel_id = 1084};
        auto rx = Fixed::create(cfg).value();
        auto sub = rx.subscriber().value();
        cfg.peer = rx.local_endpoint();
        auto first = Fixed::connect(cfg).value();
        auto pub = first.publisher().value();
        ASSERT_TRUE(sub.wait_ready(1s));
        ASSERT_TRUE(pub.wait_ready(1s));

        ASSERT_TRUE(pub.send(Order24{.seq = 91}));
        ASSERT_TRUE(pub.progress());

        auto second = Fixed::connect(cfg).value();
        auto restarted = second.publisher().value();
        (void)restarted.progress();
        std::this_thread::sleep_for(5ms);

        auto got = sub.try_recv_copy();
        ASSERT_TRUE(got.has_value() && got->has_value());
        EXPECT_EQ((*got)->seq, 91u);
    }
}

TEST(UdpSpscChannelTest, AsymmetricCrcConfigFailsHandshakeOnBothDirectionsAndSecondClaimIsBadConfig) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 64, 1, 1,
                                       salias::Transport::Udp>;
    for (bool tx_crc : {true, false}) {
        salias::UdpConfig rx_cfg{.channel_id = static_cast<std::uint32_t>(tx_crc ? 1085 : 1086),
            .enable_crc32c = !tx_crc};
        auto rx = Raw::create(rx_cfg).value();
        auto sub = rx.subscriber().value();
        salias::UdpConfig tx_cfg = rx_cfg;
        tx_cfg.peer = rx.local_endpoint();
        tx_cfg.enable_crc32c = tx_crc;
        auto tx = Raw::connect(tx_cfg).value();
        auto pub = tx.publisher().value();

        salias::Error rx_err = salias::Error::Ok;
        salias::Error tx_err = salias::Error::Ok;
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while ((rx_err == salias::Error::Ok || tx_err == salias::Error::Ok) &&
               std::chrono::steady_clock::now() < deadline) {
            if (tx_err == salias::Error::Ok) {
                if (auto p = pub.progress(); !p) tx_err = p.error();
            }
            if (rx_err == salias::Error::Ok) {
                if (auto s = sub.progress(); !s) rx_err = s.error();
            }
            std::this_thread::sleep_for(100us);
        }
        EXPECT_EQ(rx_err, salias::Error::BadConfig);
        EXPECT_EQ(tx_err, salias::Error::BadConfig);
    }

    // Fixed vs Var 家族不匹配必须保留精确的 VersionMismatch，而非被后续 BadConfig 覆盖
    {
        salias::UdpConfig cfg{.channel_id = 1087};
        auto rx = Raw::create(cfg).value();
        auto sub = rx.subscriber().value();
        cfg.peer = rx.local_endpoint();
        auto pub = Fixed::connect(cfg).value().publisher().value();
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        salias::Error rx_err = salias::Error::Ok;
        while (rx_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
            (void)pub.progress();
            if (auto s = sub.progress(); !s) rx_err = s.error();
            std::this_thread::sleep_for(100us);
        }
        EXPECT_EQ(rx_err, salias::Error::VersionMismatch);
    }

    // 持有未提交 PublishClaim 时二次 try_claim 必须返回 BadConfig 而非 BackPressured
    {
        salias::UdpConfig cfg{.channel_id = 1088};
        auto tx = Raw::connect(cfg).value();
        auto pub = tx.publisher().value();
        auto c1 = pub.try_claim(16);
        ASSERT_TRUE(c1.has_value());
        auto c2 = pub.try_claim(16);
        ASSERT_FALSE(c2.has_value());
        EXPECT_EQ(c2.error(), salias::Error::BadConfig);
        ASSERT_TRUE(pub.commit(std::move(*c1)).has_value());
    }
}

class PacketSizeSpyProxy {
public:
    explicit PacketSizeSpyProxy(salias::EndpointAddress real_rx) {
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

    ~PacketSizeSpyProxy() {
        worker_.request_stop();
        if (worker_.joinable()) worker_.join();
        if (fd_ >= 0) ::close(fd_);
    }

    [[nodiscard]] salias::EndpointAddress endpoint() const noexcept { return proxy_ep_; }
    [[nodiscard]] std::uint32_t data_packets() const noexcept {
        return data_packets_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint32_t runt_split_packets() const noexcept {
        return runt_split_packets_.load(std::memory_order_relaxed);
    }

private:
    void run(std::stop_token st) {
        std::array<std::uint8_t, 9216> buf{};
        while (!st.stop_requested()) {
            sockaddr_in sender{};
            socklen_t slen = sizeof(sender);
            const ssize_t n = ::recvfrom(fd_, buf.data(), buf.size(), 0,
                                         reinterpret_cast<sockaddr*>(&sender), &slen);
            if (n < 0) {
                std::this_thread::sleep_for(25us);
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
                const std::uint16_t payload_len =
                    static_cast<std::uint16_t>(buf[6]) | (static_cast<std::uint16_t>(buf[7]) << 8u);
                if (kind == 3 && payload_len > 0) {
                    data_packets_.fetch_add(1u, std::memory_order_relaxed);
                    // 168B 消息整帧长度为 8 + 168 = 176B；任何非 176B 整数倍的数据包即意味着小帧被跨包劈裂
                    if ((payload_len % 176u) != 0u) {
                        runt_split_packets_.fetch_add(1u, std::memory_order_relaxed);
                    }
                }
            }
            (void)::sendto(fd_, buf.data(), static_cast<std::size_t>(n), 0,
                           reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));
        }
    }

    int fd_ = -1;
    salias::EndpointAddress proxy_ep_{};
    sockaddr_in rx_addr_{};
    sockaddr_in tx_addr_{};
    bool tx_known_ = false;
    std::atomic<std::uint32_t> data_packets_{0};
    std::atomic<std::uint32_t> runt_split_packets_{0};
    std::jthread worker_;
};

TEST(UdpSpscChannelTest, ThroughputAutoCoalescesWhole168ByteFramesWithoutRuntSplits) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    constexpr std::size_t kCount = 400;
    constexpr std::size_t kPayloadBytes = 168;  // 8 + 168 = 176B/帧，1472B MTU(1448B 数据区)每包精确装 8 帧 = 1408B

    salias::UdpConfig rcfg{
        .channel_id = 1190,
        .local = {"127.0.0.1", 0},
        .ring_bytes = 512u << 10,
        .mtu_bytes = 1472,
        .profile = salias::Profile::Throughput,
    };
    auto rx = Raw::create(rcfg).value();
    auto sub = rx.subscriber().value();
    PacketSizeSpyProxy spy(rx.local_endpoint());

    salias::UdpConfig tcfg = rcfg;
    tcfg.peer = spy.endpoint();
    tcfg.tuning.coalesce_batch_packets = 16;
    auto tx = Raw::connect(tcfg).value();
    auto pub = tx.publisher().value();

    const auto hs_dl = std::chrono::steady_clock::now() + 1s;
    while (!pub.wait_ready(0ms) && std::chrono::steady_clock::now() < hs_dl) {
        (void)pub.progress();
        (void)sub.progress();
        std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(pub.wait_ready(1s));

    std::vector<std::byte> payload(kPayloadBytes);
    for (std::size_t i = 0; i < kCount; ++i) {
        const std::uint64_t seq = i;
        std::memcpy(payload.data(), &seq, sizeof(seq));
        ASSERT_TRUE(pub.send(payload).has_value());
    }
    ASSERT_TRUE(pub.progress().has_value());

    std::size_t got = 0;
    const auto dl = std::chrono::steady_clock::now() + 2s;
    while (got < kCount && std::chrono::steady_clock::now() < dl) {
        (void)pub.progress();
        sub.poll<64>([&](const salias::Message& m) noexcept {
          ASSERT_EQ(m.payload.size(), kPayloadBytes);
          std::uint64_t seq = 0;
          std::memcpy(&seq, m.payload.data(), sizeof(seq));
          EXPECT_EQ(seq, got);
          ++got;
        });
        if (got < kCount) std::this_thread::sleep_for(50us);
    }
    ASSERT_EQ(got, kCount);
    // 400 条 176B 整帧在 8 帧/包下理想仅需 50 个 UDP 数据包（远低于逐条发包的 400 包），且零跨包劈裂碎帧
    EXPECT_EQ(spy.runt_split_packets(), 0u);
    EXPECT_LE(spy.data_packets(), 55u);
    EXPECT_GE(spy.data_packets(), 50u);
}

TEST(UdpSpscChannelTest, VarTxRingWraparoundBeforeTtlWithCrc32cDeliversIntactPayloads) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig rcfg{
        .channel_id = 1191,
        .local = {"127.0.0.1", 0},
        .ring_bytes = 4096,
        .mtu_bytes = 1472,
        .profile = salias::Profile::LowLatency,
        .enable_crc32c = true,
    };
    auto rx = Raw::create(rcfg).value();
    auto sub = rx.subscriber().value();

    salias::UdpConfig tcfg = rcfg;
    tcfg.peer = rx.local_endpoint();
    auto tx = Raw::connect(tcfg).value();
    auto pub = tx.publisher().value();

    const auto hs_dl = std::chrono::steady_clock::now() + 1s;
    while (!pub.wait_ready(0ms) && std::chrono::steady_clock::now() < hs_dl) {
        (void)pub.progress();
        (void)sub.progress();
        std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(pub.wait_ready(1s));

    // 先发送超过 3 倍 ring_bytes 的无 TTL 消息，且净荷刻意填充命中 kVarFlagHasExpiry (0x10) 的字节模式，
    // 迫使环形缓冲区多次回绕覆盖物理偏移 0。
    const std::size_t wrap_target_bytes = rx.capacity() * 3u + 1024u;
    constexpr std::size_t kPayloadLen = 120;
    std::vector<std::byte> filler(kPayloadLen, std::byte{0x1F});
    std::size_t sent_bytes = 0;
    std::size_t plain_count = 0;
    while (sent_bytes < wrap_target_bytes) {
        const std::uint64_t seq = plain_count;
        std::memcpy(filler.data(), &seq, sizeof(seq));
        while (!pub.send(filler)) {
            (void)pub.progress();
            (void)sub.poll<32>([](const salias::Message&) noexcept {});
        }
        (void)pub.progress();
        while (sub.poll<32>([](const salias::Message&) noexcept {}) > 0) {}
        sent_bytes += kPayloadLen + 8u;
        ++plain_count;
    }
    // 排空所有无 TTL 消息，确保对端确认推进
    const auto drain_dl = std::chrono::steady_clock::now() + 1s;
    while (std::chrono::steady_clock::now() < drain_dl) {
        (void)pub.progress();
        if (sub.poll<32>([](const salias::Message&) noexcept {}) == 0) {
            std::this_thread::sleep_for(200us);
            if (sub.poll<32>([](const salias::Message&) noexcept {}) == 0) break;
        }
    }

    // 回绕后发送带 TTL 的消息与紧随其后的普通消息（带 0x1F 填充），校验零篡改且 TTL 正确生效
    std::vector<std::byte> ttl_payload(kPayloadLen, std::byte{0x5A});
    constexpr std::uint64_t kTtlMagic = 0xCAFEBABE'12345678ULL;
    std::memcpy(ttl_payload.data(), &kTtlMagic, sizeof(kTtlMagic));

    std::vector<std::byte> after_payload(kPayloadLen, std::byte{0x1F});
    constexpr std::uint64_t kAfterMagic = 0xDEADBEEF'87654321ULL;
    std::memcpy(after_payload.data(), &kAfterMagic, sizeof(kAfterMagic));

    ASSERT_TRUE(pub.send_for(ttl_payload, 5s).has_value());
    ASSERT_TRUE(pub.send(after_payload).has_value());
    ASSERT_TRUE(pub.progress().has_value());

    std::vector<std::vector<std::byte>> received;
    const auto recv_dl = std::chrono::steady_clock::now() + 1s;
    while (received.size() < 2u && std::chrono::steady_clock::now() < recv_dl) {
        (void)pub.progress();
        sub.poll<16>([&](const salias::Message& msg) noexcept {
          received.emplace_back(msg.payload.begin(), msg.payload.end());
        });
        if (received.size() < 2u) std::this_thread::sleep_for(50us);
    }
    ASSERT_EQ(received.size(), 2u);
    EXPECT_EQ(received[0], ttl_payload);
    EXPECT_EQ(received[1], after_payload);
}

TEST(UdpSpscChannelTest, FixedPublisherSetAutoFlushSynchronizesUnderlyingEngine) {
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 1024, 1, 1,
                                       salias::Transport::Udp>;
    salias::UdpConfig rcfg{
        .channel_id = 1192,
        .local = {"127.0.0.1", 0},
        .profile = salias::Profile::Throughput,
    };
    auto rx = Fixed::create(rcfg).value();
    auto sub = rx.subscriber().value();

    salias::UdpConfig tcfg = rcfg;
    tcfg.peer = rx.local_endpoint();
    auto tx = Fixed::connect(tcfg).value();
    auto pub = tx.publisher().value();

    const auto hs_dl = std::chrono::steady_clock::now() + 1s;
    while (!pub.wait_ready(0ms) && std::chrono::steady_clock::now() < hs_dl) {
        (void)pub.progress();
        (void)sub.progress();
        std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(pub.wait_ready(1s));

    // Throughput 下动态切换 set_auto_flush(true)，单条不满 MTU 的消息无需调用 progress() 即可发出
    pub.set_auto_flush(true);
    EXPECT_TRUE(pub.auto_flush());
    ASSERT_TRUE(pub.send(Order24{.seq = 77, .price = 770, .qty = 7, .side = 1}).has_value());

    std::optional<Order24> got;
    const auto dl = std::chrono::steady_clock::now() + 1s;
    while (!got && std::chrono::steady_clock::now() < dl) {
        got = sub.try_recv_copy().value();
        if (!got) std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->seq, 77u);
    EXPECT_EQ(got->price, 770u);
}

TEST(UdpSpscChannelTest, OverlongIpv4AddressRejectedWithoutSilentTruncation) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    salias::UdpConfig bad_local{.channel_id = 1193, .local = {"192.168.100.1000", 0}};
    auto r1 = Raw::create(bad_local);
    ASSERT_FALSE(r1.has_value());
    EXPECT_EQ(r1.error(), salias::Error::BadConfig);

    salias::UdpConfig bad_ctrl{
        .channel_id = 1194,
        .fanout = salias::UdpFanout::Multicast,
        .local = {"0.0.0.0", 0},
        .peer = {"239.255.11.94", 19194},
        .control_local = {"192.168.100.1000", 0},
    };
    auto r2 = Raw::connect(bad_ctrl);
    ASSERT_FALSE(r2.has_value());
    EXPECT_EQ(r2.error(), salias::Error::BadConfig);
}

TEST(UdpSpscChannelTest, RxResetWithInvalidErrorCodeMapsToSessionLost) {
    using Raw = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                salias::Transport::Udp>;
    using namespace salias::udp;
    for (std::uint32_t bad_code : {0u, 10u, 11u, 999u}) {
        salias::UdpConfig cfg{.channel_id = static_cast<std::uint32_t>(1195u + bad_code),
            .local = {"127.0.0.1", 0},
            .mtu_bytes = 512};
        auto rx = Raw::create(cfg).value();
        auto sub = rx.subscriber().value();
        auto fake_tx = UdpSocket::open_unicast({"127.0.0.1", 0}).value();
        const auto rx_ep = parse_ipv4_endpoint(rx.local_endpoint()).value();

        auto send_packet = [&](const SludHeader& hdr, const void* body, std::size_t body_len) {
            OutgoingDatagram out{};
            out.peer = &rx_ep;
            out.iov[0] = iovec{.iov_base = const_cast<SludHeader*>(&hdr), .iov_len = sizeof(hdr)};
            out.iov[1] = iovec{.iov_base = const_cast<void*>(body), .iov_len = body_len};
            out.iov_count = 2;
            return fake_tx.send_one(out).value();
        };

        HelloBody hello{};
        hello.wire_family_mode = 0;  // Var SPSC
        hello.ring_capacity = 4096;
        hello.mtu_bytes = 512;
        hello.num_producers = 1;
        SludHeader hh{};
        hh.magic = kSludMagic;
        hh.ver_kind = make_ver_kind(PacketKind::Hello);
        hh.channel_id = cfg.channel_id;
        hh.session_epoch = 1;
        hh.payload_bytes = sizeof(hello);
        ASSERT_TRUE(send_packet(hh, &hello, sizeof(hello)));
        ASSERT_TRUE(sub.wait_ready(1s));

        ResetBody rb{.error_code = bad_code, .target_subscriber_token = 0};
        SludHeader rh{};
        rh.magic = kSludMagic;
        rh.ver_kind = make_ver_kind(PacketKind::Reset);
        rh.channel_id = cfg.channel_id;
        rh.session_epoch = 1;
        rh.payload_bytes = sizeof(rb);
        ASSERT_TRUE(send_packet(rh, &rb, sizeof(rb)));

        const auto deadline = std::chrono::steady_clock::now() + 1s;
        salias::Error observed = salias::Error::Ok;
        while (std::chrono::steady_clock::now() < deadline) {
            auto res = sub.try_recv_copy<int>();
            if (!res) {
                observed = res.error();
                break;
            }
            std::this_thread::sleep_for(1ms);
        }
        EXPECT_EQ(observed, salias::Error::SessionLost) << "bad_code=" << bad_code;
    }
}

TEST(UdpSpscChannelTest, MulticastRxPreservesNonLoopbackLocalBindAsMembershipInterface) {
    using namespace salias::udp;
    // TEST-NET-1 非本机单播地址作为 local_bind 且未显式提供 multicast_if 时，
    // 应将其传给 IP_ADD_MEMBERSHIP 并由内核报错，而非静默退回 INADDR_ANY。
    auto res = UdpSocket::open_multicast_rx_tuned({"192.0.2.1", 0}, {"239.255.11.95", 19195}, "", {});
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), salias::Error::PlatformFail);
}

}  // namespace
