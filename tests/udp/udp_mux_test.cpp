#include "salias/salias.hpp"
#include "udp/udp_socket.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct TopicMsg {
    std::uint32_t channel_id = 0;
    std::uint32_t seq = 0;
    std::uint64_t checksum = 0;
};
static_assert(sizeof(TopicMsg) == 16);
using TopicSchema = salias::Schema<TopicMsg, 0x5544504D555831ULL, 1>;

TEST(UdpSharedMuxTest, ConfigValidationAndDuplicateChannelIdRejection) {
    using RawUdp = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                   salias::Transport::Udp>;

    // 1) share_socket 与 Multicast / port_sharding / mux_capacity=0 互斥
    {
        salias::UdpConfig bad_mcast{};
        bad_mcast.channel_id = 4100;
        bad_mcast.fanout = salias::UdpFanout::Multicast;
        bad_mcast.peer = {"239.255.41.1", 19410};
        bad_mcast.share_socket = true;
        auto r = RawUdp::create(bad_mcast);
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), salias::Error::BadConfig);
    }
    {
        salias::UdpConfig bad_shard{};
        bad_shard.channel_id = 4101;
        bad_shard.share_socket = true;
        bad_shard.port_sharding = true;
        bad_shard.num_rx_queues = 2;
        auto r = RawUdp::create(bad_shard);
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), salias::Error::BadConfig);
    }
    {
        salias::UdpConfig bad_cap{};
        bad_cap.channel_id = 4102;
        bad_cap.share_socket = true;
        bad_cap.tuning.mux_capacity = 0;
        auto r = RawUdp::create(bad_cap);
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), salias::Error::BadConfig);
    }

    // 2) 同一共享本地端口重复注册相同 channel_id 的接收者必须返回 BadConfig
    {
        salias::UdpConfig cfg{};
        cfg.channel_id = 4105;
        cfg.local = {"127.0.0.1", 0};
        cfg.share_socket = true;
        auto ch1 = RawUdp::create(cfg).value();
        auto sub1 = ch1.subscriber().value();

        cfg.local = ch1.local_endpoint();
        auto ch2 = RawUdp::create(cfg).value();
        auto dup_sub = ch2.subscriber();
        ASSERT_FALSE(dup_sub.has_value());
        EXPECT_EQ(dup_sub.error(), salias::Error::BadConfig);
    }
}

TEST(UdpSharedMuxTest, ThirtyTwoStreamsShareSingleSocketWithVarFixedAndDuplexEndpoints) {
    constexpr std::size_t kStreams = 32;
    constexpr std::uint32_t kPerStreamMessages = 80;

    using VarChan = salias::Channel<salias::Mode::FifoSpsc, TopicSchema, salias::Transport::Udp>;
    using FixedChan = salias::FixedChannel<salias::FixedTopology::Spsc, TopicSchema, 256, 1, 1,
                                           salias::Transport::Udp>;

    salias::EndpointAddress shared_rx_ep{"127.0.0.1", 0};
    salias::EndpointAddress shared_tx_ep{"127.0.0.1", 0};

    {
        std::vector<VarChan> rx_channels;
        std::vector<salias::Subscriber<salias::Mode::FifoSpsc, TopicSchema, salias::Transport::Udp>>
            subs;
        rx_channels.reserve(kStreams);
        subs.reserve(kStreams);

        for (std::size_t s = 0; s < kStreams; ++s) {
            salias::UdpConfig rcfg{};
            rcfg.channel_id = static_cast<std::uint32_t>(4200 + s);
            rcfg.local = shared_rx_ep;
            rcfg.share_socket = true;
            rcfg.tuning.mux_capacity = 64;
            rcfg.enable_crc32c = (s % 2 == 0);
            auto ch = VarChan::create(rcfg).value();
            if (s == 0) {
                shared_rx_ep = ch.local_endpoint();
                ASSERT_NE(shared_rx_ep.port, 0u);
            } else {
                EXPECT_EQ(ch.local_endpoint(), shared_rx_ep);
            }
            auto sub = ch.subscriber().value();
            EXPECT_EQ(sub.local_endpoint(), shared_rx_ep);
            if (s > 0) {
                // 所有共享订阅者暴露同一个底层 mux socket fd，方便单 epoll/poll 统一监听
                EXPECT_EQ(sub.native_handle(), subs[0].native_handle());
            }
            subs.push_back(std::move(sub));
            rx_channels.push_back(std::move(ch));
        }

        // 在同一共享端口上同时挂载一个 FixedChannel RX（channel_id = 4299）以及一个反向 Duplex TX（channel_id = 4300）
        salias::UdpConfig fixed_rcfg{};
        fixed_rcfg.channel_id = 4299;
        fixed_rcfg.local = shared_rx_ep;
        fixed_rcfg.share_socket = true;
        auto fixed_rx_ch = FixedChan::create(fixed_rcfg).value();
        auto fixed_sub = fixed_rx_ch.subscriber().value();
        EXPECT_EQ(fixed_rx_ch.local_endpoint(), shared_rx_ep);

        // 对端也共享单个发送端口
        std::vector<VarChan> tx_channels;
        std::vector<salias::Publisher<salias::Mode::FifoSpsc, TopicSchema, salias::Transport::Udp>>
            pubs;
        tx_channels.reserve(kStreams);
        pubs.reserve(kStreams);

        for (std::size_t s = 0; s < kStreams; ++s) {
            salias::UdpConfig tcfg{};
            tcfg.channel_id = static_cast<std::uint32_t>(4200 + s);
            tcfg.local = shared_tx_ep;
            tcfg.peer = shared_rx_ep;
            tcfg.share_socket = true;
            tcfg.enable_crc32c = (s % 2 == 0);
            auto tch = VarChan::connect(tcfg).value();
            if (s == 0) {
                shared_tx_ep = tch.local_endpoint();
                ASSERT_NE(shared_tx_ep.port, 0u);
            } else {
                EXPECT_EQ(tch.local_endpoint(), shared_tx_ep);
            }
            pubs.push_back(tch.publisher().value());
            tx_channels.push_back(std::move(tch));
        }

        salias::UdpConfig fixed_tcfg{};
        fixed_tcfg.channel_id = 4299;
        fixed_tcfg.local = shared_tx_ep;
        fixed_tcfg.peer = shared_rx_ep;
        fixed_tcfg.share_socket = true;
        auto fixed_tx_ch = FixedChan::connect(fixed_tcfg).value();
        auto fixed_pub = fixed_tx_ch.publisher().value();

        // 反向全双工验证：从 shared_rx_ep 发往 shared_tx_ep（channel_id = 4300）
        salias::UdpConfig rev_rcfg{};
        rev_rcfg.channel_id = 4300;
        rev_rcfg.local = shared_tx_ep;
        rev_rcfg.share_socket = true;
        auto rev_rx_ch = VarChan::create(rev_rcfg).value();
        auto rev_sub = rev_rx_ch.subscriber().value();

        salias::UdpConfig rev_tcfg{};
        rev_tcfg.channel_id = 4300;
        rev_tcfg.local = shared_rx_ep;
        rev_tcfg.peer = shared_tx_ep;
        rev_tcfg.share_socket = true;
        auto rev_tx_ch = VarChan::connect(rev_tcfg).value();
        auto rev_pub = rev_tx_ch.publisher().value();

        std::array<std::uint32_t, kStreams> next_expected{};
        std::uint32_t fixed_expected = 0;
        std::uint32_t rev_expected = 0;

        auto poll_round = [&]() {
            for (std::size_t s = 0; s < kStreams; ++s) {
                const auto cid = static_cast<std::uint32_t>(4200 + s);
                subs[s].poll<32, 32, 16>([&, s, cid](const TopicMsg& m) noexcept {
                  EXPECT_EQ(m.channel_id, cid);
                  EXPECT_EQ(m.seq, next_expected[s]);
                  EXPECT_EQ(m.checksum, (static_cast<std::uint64_t>(cid) << 32u) ^ m.seq);
                  ++next_expected[s];
                });
            }
            fixed_sub.poll<32, 32, 16>([&](const TopicMsg& m) noexcept {
              EXPECT_EQ(m.channel_id, 4299u);
              EXPECT_EQ(m.seq, fixed_expected);
              ++fixed_expected;
            });
            rev_sub.poll<32>([&](const TopicMsg& m) noexcept {
              EXPECT_EQ(m.channel_id, 4300u);
              EXPECT_EQ(m.seq, rev_expected);
              ++rev_expected;
            });
        };

        for (std::uint32_t seq = 0; seq < kPerStreamMessages; ++seq) {
            for (std::size_t s = 0; s < kStreams; ++s) {
                const auto cid = static_cast<std::uint32_t>(4200 + s);
                const TopicMsg msg{
                    .channel_id = cid,
                    .seq = seq,
                    .checksum = (static_cast<std::uint64_t>(cid) << 32u) ^ seq,
                };
                while (!pubs[s].send(msg)) {
                    (void)pubs[s].progress();
                    poll_round();
                }
            }
            while (!fixed_pub.send(TopicMsg{.channel_id = 4299u, .seq = seq, .checksum = seq})) {
                (void)fixed_pub.progress();
                poll_round();
            }
            while (!rev_pub.send(TopicMsg{.channel_id = 4300u, .seq = seq, .checksum = seq})) {
                (void)rev_pub.progress();
                poll_round();
            }
            if ((seq & 7u) == 7u) {
                for (std::size_t s = 0; s < kStreams; ++s) (void)pubs[s].progress();
                (void)fixed_pub.progress();
                (void)rev_pub.progress();
                poll_round();
            }
        }

        for (std::size_t s = 0; s < kStreams; ++s) (void)pubs[s].progress();
        (void)fixed_pub.progress();
        (void)rev_pub.progress();

        const auto dl = std::chrono::steady_clock::now() + 3s;
        while ((std::ranges::any_of(next_expected,
                                    [](std::uint32_t c) { return c < kPerStreamMessages; }) ||
                fixed_expected < kPerStreamMessages || rev_expected < kPerStreamMessages) &&
               std::chrono::steady_clock::now() < dl) {
            for (std::size_t s = 0; s < kStreams; ++s) (void)pubs[s].progress();
            (void)fixed_pub.progress();
            (void)rev_pub.progress();
            poll_round();
            std::this_thread::sleep_for(50us);
        }

        for (std::size_t s = 0; s < kStreams; ++s) {
            EXPECT_EQ(next_expected[s], kPerStreamMessages) << "stream " << s;
        }
        EXPECT_EQ(fixed_expected, kPerStreamMessages);
        EXPECT_EQ(rev_expected, kPerStreamMessages);
    }

    // 所有挂载端点析构后，共享主 Socket 必须已被自动释放，原端口可重新独占绑定
    auto rebound = salias::udp::UdpSocket::open_unicast(shared_rx_ep);
    EXPECT_TRUE(rebound.has_value());
}

TEST(UdpSharedMuxTest, TombstoneChannelIdSurvivesRxTableGrowthAndFullBatchDoesNotStarvePeers) {
    using VarChan = salias::Channel<salias::Mode::FifoSpsc, TopicSchema, salias::Transport::Udp>;

    // 1) channel_id == 0xFFFF'FFFFu 在初始容量 16 下注册，再额外注册 12 个通道触发 grow_rx_table()
    salias::UdpConfig max_id_cfg{};
    max_id_cfg.channel_id = 0xFFFF'FFFFu;
    max_id_cfg.local = {"127.0.0.1", 0};
    max_id_cfg.share_socket = true;
    max_id_cfg.tuning.mux_capacity = 16;
    max_id_cfg.tuning.recv_batch_packets = 4;  // 刻意调小单批上限，验证满批不推进 poll_epoch_
    auto rx_max = VarChan::create(max_id_cfg).value();
    auto sub_max = rx_max.subscriber().value();
    const auto ep = rx_max.local_endpoint();

    std::vector<VarChan> extra_rxs;
    std::vector<salias::Subscriber<salias::Mode::FifoSpsc, TopicSchema, salias::Transport::Udp>>
        extra_subs;
    for (std::uint32_t i = 0; i < 12; ++i) {
        salias::UdpConfig c = max_id_cfg;
        c.channel_id = 5000u + i;
        c.local = ep;
        extra_rxs.push_back(VarChan::create(c).value());
        extra_subs.push_back(extra_rxs.back().subscriber().value());
    }

    salias::UdpConfig tx_max_cfg{};
    tx_max_cfg.channel_id = 0xFFFF'FFFFu;
    tx_max_cfg.peer = ep;
    tx_max_cfg.profile = salias::Profile::LowLatency;
    auto tx_max = VarChan::connect(tx_max_cfg).value();
    auto pub_max = tx_max.publisher().value();

    salias::UdpConfig tx_peer_cfg = tx_max_cfg;
    tx_peer_cfg.channel_id = 5000u;
    auto tx_peer = VarChan::connect(tx_peer_cfg).value();
    auto pub_peer = tx_peer.publisher().value();

    // 先由通道 5000 突发发 10 个独立包（超过 recv_batch_packets = 4），再由 0xFFFF'FFFFu 发 2 包
    for (std::uint32_t i = 0; i < 10; ++i) {
        ASSERT_TRUE(pub_peer.send(TopicMsg{.channel_id = 5000u, .seq = i, .checksum = i}).has_value());
    }
    for (std::uint32_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(
            pub_max.send(TopicMsg{.channel_id = 0xFFFF'FFFFu, .seq = i, .checksum = i}).has_value());
    }

    std::uint32_t got_peer = 0;
    std::uint32_t got_max = 0;
    const auto dl = std::chrono::steady_clock::now() + 2s;
    while ((got_peer < 10u || got_max < 2u) && std::chrono::steady_clock::now() < dl) {
        (void)pub_peer.progress();
        (void)pub_max.progress();
        extra_subs[0].poll<16>([&](const TopicMsg& m) noexcept {
          EXPECT_EQ(m.channel_id, 5000u);
          ++got_peer;
        });
        sub_max.poll<16>([&](const TopicMsg& m) noexcept {
          EXPECT_EQ(m.channel_id, 0xFFFF'FFFFu);
          ++got_max;
        });
        if (got_peer < 10u || got_max < 2u) std::this_thread::sleep_for(50us);
    }
    EXPECT_EQ(got_peer, 10u);
    EXPECT_EQ(got_max, 2u);
}

}  // namespace
