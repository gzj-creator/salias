#include "salias/salias.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>
#include <unistd.h>

namespace {

using namespace std::chrono_literals;

struct Trade24 {
    std::uint64_t seq = 0;
    std::uint64_t price = 0;
    std::uint32_t qty = 0;
    std::uint32_t side = 0;
};
using TradeSchema = salias::Schema<Trade24, 0x4558424F5448ULL, 1>;

}  // namespace

int main() {
    using RemoteChan =
        salias::Channel<salias::Mode::FifoSpsc, TradeSchema, salias::Transport::Udp>;
    using BothChan =
        salias::Channel<salias::Mode::FifoSpmc, TradeSchema, salias::Transport::Both>;
    using LocalIpcChan =
        salias::Channel<salias::Mode::FifoSpmc, TradeSchema, salias::Transport::Ipc>;

    // 1. 远端 UDP 订阅者
    salias::UdpConfig rx_cfg{};
    rx_cfg.channel_id = 7002;
    rx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    auto remote_ch = RemoteChan::create(rx_cfg);
    if (!remote_ch) return 1;
    auto remote_sub = remote_ch->subscriber();
    if (!remote_sub) return 1;

    // 2. 本机 Both 通道（本机具名 SHM + 后台 DedicatedThread 零拷贝 UDP Egress）
    const std::string shm_name = "salias-ex-both-" + std::to_string(::getpid());
    salias::BothConfig bcfg{};
    bcfg.shm.name = shm_name;
    bcfg.shm.capacity = 64u << 10;
    bcfg.shm.num_consumers = 2;
    bcfg.udp.channel_id = 7002;
    bcfg.udp.local = salias::EndpointAddress{"127.0.0.1", 0};
    bcfg.udp.peer = remote_ch->local_endpoint();
    bcfg.drive_mode = salias::BothDriveMode::DedicatedThread;

    auto both_ch = BothChan::create(bcfg);
    if (!both_ch) return 1;
    auto pub = both_ch->publisher();
    if (!pub) return 1;

    // 3. 本机零感知纯 Transport::Ipc::connect(shm_name) 订阅者
    auto local_ch = LocalIpcChan::connect(shm_name);
    if (!local_ch) return 1;
    auto local_sub = local_ch->subscriber();
    if (!local_sub) return 1;

    if (!remote_sub->wait_ready(2s)) return 1;

    constexpr std::uint64_t kCount = 128;
    std::uint64_t sent = 0;
    std::uint64_t local_got = 0;
    std::uint64_t remote_got = 0;
    const auto deadline = std::chrono::steady_clock::now() + 3s;

    while ((local_got < kCount || remote_got < kCount) &&
           std::chrono::steady_clock::now() < deadline) {
        while (sent < kCount) {
            if (!pub->send(Trade24{.seq = sent, .price = 20000 + sent, .qty = 5, .side = 1})) break;
            ++sent;
        }
        while (auto v = local_sub->try_recv_copy()) {
            if (!v->has_value()) break;
            if ((*v)->seq == local_got) ++local_got;
        }
        while (auto v = remote_sub->try_recv_copy()) {
            if (!v->has_value()) break;
            if ((*v)->seq == remote_got) ++remote_got;
        }
    }

    std::cout << "both_local_and_remote: local=" << local_got << " remote=" << remote_got
              << " forwarded=" << both_ch->forwarded_messages() << "\n";
    return (local_got == kCount && remote_got == kCount) ? 0 : 1;
}
