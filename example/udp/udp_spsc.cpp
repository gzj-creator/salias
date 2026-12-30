#include "salias/salias.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <thread>

namespace {

using namespace std::chrono_literals;

struct Quote24 {
    std::uint64_t seq = 0;
    std::uint64_t price = 0;
    std::uint32_t qty = 0;
    std::uint32_t venue = 0;
};
using QuoteSchema = salias::Schema<Quote24, 0x455855445032ULL, 1>;

}  // namespace

int main() {
    using UdpChan =
        salias::FixedChannel<salias::FixedTopology::Spsc, QuoteSchema, 256, 1, 1,
                             salias::Transport::Udp>;

    salias::UdpConfig rx_cfg{};
    rx_cfg.channel_id = 7001;
    rx_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
    rx_cfg.enable_crc32c = true;

    auto rx_ch = UdpChan::create(rx_cfg);
    if (!rx_ch) return 1;
    auto sub = rx_ch->subscriber();
    if (!sub) return 1;

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = rx_ch->local_endpoint();
    auto tx_ch = UdpChan::connect(tx_cfg);
    if (!tx_ch) return 1;
    auto pub = tx_ch->publisher();
    if (!pub) return 1;

    constexpr std::uint64_t kCount = 128;
    std::uint64_t sent = 0;
    std::uint64_t received = 0;
    const auto deadline = std::chrono::steady_clock::now() + 3s;

    while (received < kCount && std::chrono::steady_clock::now() < deadline) {
        while (sent < kCount) {
            if (!pub->send(Quote24{.seq = sent, .price = 10000 + sent, .qty = 10, .venue = 1})) break;
            ++sent;
        }
        (void)pub->progress();
        (void)sub->poll([&](const Quote24& q) noexcept {
          if (q.seq == received) ++received;
        });
    }

    std::cout << "udp_spsc: sent=" << sent << " received=" << received << "\n";
    return (received == kCount) ? 0 : 1;
}
