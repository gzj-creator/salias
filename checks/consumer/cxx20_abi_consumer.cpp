/**
 * @file checks/consumer/cxx20_abi_consumer.cpp
 * @brief C++20 独立头文件消费者：直接链接 C++23 编译的 libsalias.a 并验证全通道读写与 ABI 一致性。
 */
#include <salias/salias.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string>
#include <thread>
#include <type_traits>
#include <unistd.h>

#if __cplusplus > 202002L
#error "cxx20_abi_consumer.cpp must be compiled strictly under -std=c++20"
#endif

namespace {

struct Tick {
    std::uint64_t seq = 0;
    std::uint64_t price = 0;
};
using TickSchema = salias::Schema<Tick, 0xC20AB1ULL, 1>;

static_assert(std::is_trivially_copyable_v<salias::Result<void>>);
static_assert(std::is_trivially_copyable_v<salias::Result<std::size_t>>);
static_assert(sizeof(salias::Result<void>) == 8);

void require(bool ok, const char* msg) {
    if (!ok) {
        std::fprintf(stderr, "C++20 ABI consumer check failed: %s\n", msg);
        std::exit(1);
    }
}

salias::Result<int> test_pure_cxx20_unexpected(bool fail) noexcept {
    if (fail) return salias::unexpected(salias::Error::BadConfig);
    return 7;
}

}  // namespace

int main() {
    require(!test_pure_cxx20_unexpected(true).has_value(), "salias::unexpected error path");
    require(test_pure_cxx20_unexpected(false).value() == 7, "salias::Result value path");

    const std::string suffix = std::to_string(static_cast<unsigned long>(::getpid()));

    // 1. Reliable Channel (C++23 libsalias.a instantiation linked into C++20 TU)
    {
        salias::Config cfg;
        cfg.name = "salias-cxx20-abi-ch-" + suffix;
        auto ch = salias::Channel<salias::Mode::FifoSpsc, TickSchema>::create(cfg);
        require(ch.has_value(), "Channel::create");
        auto pub = ch->publisher();
        auto sub = ch->subscriber();
        require(pub.has_value() && sub.has_value(), "Channel endpoints");

        require(pub->send(Tick{101, 5000}).has_value(), "Channel::send");
        auto claim = pub->try_claim();
        require(claim.has_value(), "Channel::try_claim");
        const Tick t2{102, 5001};
        std::memcpy(claim->payload().data(), &t2, sizeof(t2));
        pub->commit(std::move(*claim));

        std::uint64_t sum = 0;
        const std::size_t n = sub->poll([&](const Tick& t) noexcept { sum += t.seq + t.price; });
        require(n == 2 && sum == (101 + 5000 + 102 + 5001), "Channel::poll");
    }

    // 2. FixedChannel
    {
        using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, TickSchema, 64>;
        auto ch = Fixed::create("salias-cxx20-abi-fx-" + suffix);
        require(ch.has_value(), "FixedChannel::create");
        auto pub = ch->publisher();
        auto sub = ch->subscriber();
        require(pub.has_value() && sub.has_value(), "FixedChannel endpoints");
        require(pub->send(Tick{7, 88}).has_value(), "FixedChannel::send");
        auto got = sub->try_recv_copy();
        require(got.has_value() && got->has_value() && (*got)->seq == 7 && (*got)->price == 88,
                "FixedChannel::try_recv_copy");
    }

    // 3. LatestChannel
    {
        using Latest = salias::LatestChannel<salias::LatestTopology::Spmc, TickSchema, 16>;
        auto ch = Latest::create("salias-cxx20-abi-lt-" + suffix);
        require(ch.has_value(), "LatestChannel::create");
        auto pub = ch->publisher();
        auto peer = Latest::connect("salias-cxx20-abi-lt-" + suffix);
        require(pub.has_value() && peer.has_value(), "LatestChannel connect");
        auto sub = peer->subscriber();
        require(sub.has_value(), "LatestChannel subscriber");
        require(pub->send(Tick{9, 999}).has_value(), "LatestChannel::send");
        auto got = sub->try_recv_copy();
        require(got.has_value() && got->has_value() && (*got)->seq == 9 && (*got)->price == 999,
                "LatestChannel::try_recv_copy");
    }

    // 4. Transport::Udp (FixedChannel + Channel linked from C++23 libsalias.a into strict C++20 TU)
    {
        using UdpFixed = salias::FixedChannel<salias::FixedTopology::Spsc, TickSchema, 64, 1, 1,
                                              salias::Transport::Udp>;
        salias::UdpConfig rx_cfg{};
        rx_cfg.channel_id = 9001;
        rx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        rx_cfg.enable_crc32c = true;
        auto rx_ch = UdpFixed::create(rx_cfg);
        require(rx_ch.has_value(), "Udp FixedChannel::create");
        auto sub = rx_ch->subscriber();
        require(sub.has_value(), "Udp FixedChannel::subscriber");

        salias::UdpConfig tx_cfg = rx_cfg;
        tx_cfg.peer = rx_ch->local_endpoint();
        auto tx_ch = UdpFixed::connect(tx_cfg);
        require(tx_ch.has_value(), "Udp FixedChannel::connect");
        auto pub = tx_ch->publisher();
        require(pub.has_value(), "Udp FixedChannel::publisher");

        const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds{2};
        std::uint64_t got_seq = 0;
        bool sent = false;
        while (got_seq == 0 && std::chrono::steady_clock::now() < dl) {
            if (!sent && pub->send(Tick{42, 777}).has_value()) sent = true;
            (void)pub->progress();
            (void)sub->poll([&](const Tick& t) noexcept {
              if (t.seq == 42 && t.price == 777) got_seq = t.seq;
            });
            if (got_seq == 0) std::this_thread::sleep_for(std::chrono::microseconds{100});
        }
        require(got_seq == 42, "Udp FixedChannel C++20 roundtrip");
    }

    // 5. Transport::Both (local Ipc + remote Udp in strict C++20 TU)
    {
        using RemoteUdp =
            salias::Channel<salias::Mode::FifoSpsc, TickSchema, salias::Transport::Udp>;
        using BothChan =
            salias::Channel<salias::Mode::FifoSpmc, TickSchema, salias::Transport::Both>;
        using LocalIpc =
            salias::Channel<salias::Mode::FifoSpmc, TickSchema, salias::Transport::Ipc>;

        salias::UdpConfig rcfg{};
        rcfg.channel_id = 9002;
        rcfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        auto rch = RemoteUdp::create(rcfg);
        require(rch.has_value(), "Both remote Udp create");
        auto rsub = rch->subscriber();
        require(rsub.has_value(), "Both remote Udp subscriber");

        const std::string shm_name = "salias-cxx20-both-" + suffix;
        salias::BothConfig bcfg{};
        bcfg.shm.name = shm_name;
        bcfg.shm.capacity = 64u << 10;
        bcfg.shm.num_consumers = 2;
        bcfg.udp.channel_id = 9002;
        bcfg.udp.local = salias::EndpointAddress{"127.0.0.1", 0};
        bcfg.udp.peer = rch->local_endpoint();
        bcfg.drive_mode = salias::BothDriveMode::DedicatedThread;

        auto bch = BothChan::create(bcfg);
        require(bch.has_value(), "Both Channel::create");
        auto pub = bch->publisher();
        require(pub.has_value(), "Both Channel::publisher");

        auto lch = LocalIpc::connect(shm_name);
        require(lch.has_value(), "Both local Ipc::connect");
        auto lsub = lch->subscriber();
        require(lsub.has_value(), "Both local Ipc::subscriber");

        require(rsub->wait_ready(std::chrono::milliseconds{2000}).has_value(), "Both remote wait_ready");
        require(pub->send(Tick{88, 1234}).has_value(), "Both send");

        bool got_local = false;
        bool got_remote = false;
        const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds{2};
        while ((!got_local || !got_remote) && std::chrono::steady_clock::now() < dl) {
            if (!got_local) {
                auto v = lsub->try_recv_copy();
                if (v && v->has_value() && (*v)->seq == 88 && (*v)->price == 1234) got_local = true;
            }
            if (!got_remote) {
                auto v = rsub->try_recv_copy();
                if (v && v->has_value() && (*v)->seq == 88 && (*v)->price == 1234) got_remote = true;
            }
            if (!got_local || !got_remote) std::this_thread::sleep_for(std::chrono::microseconds{100});
        }
        require(got_local && got_remote, "Both C++20 local+remote delivery");
    }

    // 6. Shared-Socket Demux + UdpTuningOptions + BothConfig LowLatency (strict C++20)
    {
        using UdpChan =
            salias::Channel<salias::Mode::FifoSpsc, TickSchema, salias::Transport::Udp>;
        salias::UdpConfig mux_rx1{};
        mux_rx1.channel_id = 9101;
        mux_rx1.local = salias::EndpointAddress{"127.0.0.1", 0};
        mux_rx1.share_socket = true;
        mux_rx1.tuning.mux_capacity = 32;
        auto rx1 = UdpChan::create(mux_rx1);
        require(rx1.has_value(), "Shared socket rx1 create");

        salias::UdpConfig mux_rx2 = mux_rx1;
        mux_rx2.channel_id = 9102;
        mux_rx2.local = rx1->local_endpoint();
        auto rx2 = UdpChan::create(mux_rx2);
        require(rx2.has_value(), "Shared socket rx2 create");
        require(rx1->local_endpoint() == rx2->local_endpoint(), "Shared socket bound port match");

        auto sub1 = rx1->subscriber();
        auto sub2 = rx2->subscriber();
        require(sub1.has_value() && sub2.has_value(), "Shared socket subscribers");

        salias::UdpConfig tx1_cfg{};
        tx1_cfg.channel_id = 9101;
        tx1_cfg.peer = rx1->local_endpoint();
        tx1_cfg.profile = salias::Profile::LowLatency;
        tx1_cfg.tuning.coalesce_batch_packets = 4;
        auto tx1 = UdpChan::connect(tx1_cfg);
        require(tx1.has_value(), "Shared socket Udp connect");
        auto pub1 = tx1->publisher();
        require(pub1.has_value(), "Shared socket Udp publisher");

        salias::UdpConfig tx2_cfg = tx1_cfg;
        tx2_cfg.channel_id = 9102;
        auto tx2 = UdpChan::connect(tx2_cfg);
        require(tx2.has_value(), "Shared socket Udp connect 2");
        auto pub2 = tx2->publisher();
        require(pub2.has_value(), "Shared socket Udp publisher 2");

        require(pub1->send(Tick{501, 10}).has_value(), "Shared socket Udp send 1");
        require(pub2->send(Tick{502, 20}).has_value(), "Shared socket Udp send 2");

        bool ok1 = false;
        bool ok2 = false;
        const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds{2};
        while ((!ok1 || !ok2) && std::chrono::steady_clock::now() < dl) {
            (void)pub1->progress();
            (void)pub2->progress();
            (void)sub1->poll<32, 32, 16>([&](const Tick& t) noexcept {
              if (t.seq == 501 && t.price == 10) ok1 = true;
            });
            (void)sub2->poll<32, 32, 16>([&](const Tick& t) noexcept {
              if (t.seq == 502 && t.price == 20) ok2 = true;
            });
            if (!ok1 || !ok2) std::this_thread::sleep_for(std::chrono::microseconds{50});
        }
        require(ok1 && ok2, "Shared socket C++20 delivery");

        using RawBoth =
            salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Both>;
        salias::BothConfig ll_cfg{};
        ll_cfg.shm.name = "salias-cxx20-both-ll4m-" + suffix;
        ll_cfg.shm.capacity = 8u << 20;
        ll_cfg.shm.publication_window = 4u << 20;
        ll_cfg.shm.profile = salias::Profile::LowLatency;
        ll_cfg.udp.channel_id = 9103;
        ll_cfg.udp.ring_bytes = 4u << 20;
        ll_cfg.direction = salias::BridgeDirection::RemoteToLocal;
        ll_cfg.drive_mode = salias::BothDriveMode::Inline;
        auto ll_ch = RawBoth::create(ll_cfg);
        require(ll_ch.has_value(), "BothConfig LowLatency explicit 8MiB/4MiB create");
        require(ll_ch->publication_window() == (4u << 20), "BothConfig LowLatency 4MiB window");

        salias::BridgeConfig ext_cfg{};
        ext_cfg.udp.channel_id = 9104;
        ext_cfg.direction = salias::BridgeDirection::LocalToRemote;
        ext_cfg.drive_mode = salias::BothDriveMode::ExternalBridge;
        auto bad_ext = salias::ChannelBridge::attach<salias::Mode::FifoSpsc>(ll_cfg.shm.name, ext_cfg);
        require(!bad_ext.has_value() && bad_ext.error() == salias::Error::BadConfig,
                "ChannelBridge rejects ExternalBridge drive_mode in C++20");
    }

    return 0;
}
