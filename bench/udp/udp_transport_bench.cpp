#include "salias/salias.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <optional>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct Order24 {
  std::uint64_t seq = 0;
  std::uint64_t ts_ns = 0;
  std::uint32_t producer = 0;
  std::uint32_t qty = 0;
};
static_assert(sizeof(Order24) == 24);
using Order24Schema = salias::Schema<Order24, 0x42454E434832ULL, 1>;

std::uint16_t pick_port() {
  int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  (void)::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
  a.sin_port = 0;
  (void)::bind(fd, reinterpret_cast<const sockaddr*>(&a), sizeof(a));
  sockaddr_in act{};
  socklen_t len = sizeof(act);
  (void)::getsockname(fd, reinterpret_cast<sockaddr*>(&act), &len);
  const std::uint16_t p = ntohs(act.sin_port);
  ::close(fd);
  return p;
}

double bench_fixed_spsc_throughput(std::uint64_t count) {
  using Chan =
      salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 4096, 1, 1,
                           salias::Transport::Udp>;
  salias::UdpConfig rcfg{};
  rcfg.channel_id = 8001;
  rcfg.local = {"127.0.0.1", 0};
  auto rch = Chan::create(rcfg).value();
  auto sub = rch.subscriber().value();

  salias::UdpConfig tcfg{};
  tcfg.channel_id = 8001;
  tcfg.local = {"127.0.0.1", 0};
  tcfg.peer = rch.local_endpoint();
  auto tch = Chan::connect(tcfg).value();
  auto pub = tch.publisher().value();
  pub.set_auto_flush(false);

  std::atomic<bool> ready{false};
  std::atomic<bool> done{false};
  std::jthread rx_th([&]() {
    (void)sub.wait_ready(2s);
    ready.store(true, std::memory_order_release);
    std::uint64_t got = 0;
    while (got < count) {
      got += sub.poll<64>([](const Order24&) noexcept {});
    }
    done.store(true, std::memory_order_release);
  });

  while (!ready.load(std::memory_order_acquire)) (void)pub.progress();

  const auto t0 = Clock::now();
  std::uint64_t sent = 0;
  while (sent < count) {
    for (int b = 0; b < 64 && sent < count; ++b) {
      if (!pub.send(Order24{.seq = sent, .ts_ns = 0, .producer = 0, .qty = 1})) break;
      ++sent;
    }
    (void)pub.progress();
  }
  while (!done.load(std::memory_order_acquire)) {
    (void)pub.progress();
  }
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  rx_th.join();
  return static_cast<double>(count) / sec;
}

void bench_spsc_ping_pong_latency(std::size_t samples) {
  using Chan =
      salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 256, 1, 1,
                           salias::Transport::Udp>;
  salias::UdpConfig a_rx_cfg{};
  a_rx_cfg.channel_id = 8002;
  a_rx_cfg.local = {"127.0.0.1", 0};
  a_rx_cfg.profile = salias::Profile::LowLatency;
  auto a_rx_ch = Chan::create(a_rx_cfg).value();
  auto a_sub = a_rx_ch.subscriber().value();

  salias::UdpConfig b_rx_cfg = a_rx_cfg;
  b_rx_cfg.channel_id = 8003;
  auto b_rx_ch = Chan::create(b_rx_cfg).value();
  auto b_sub = b_rx_ch.subscriber().value();

  salias::UdpConfig a_tx_cfg = b_rx_cfg;
  a_tx_cfg.peer = b_rx_ch.local_endpoint();
  auto a_tx_ch = Chan::connect(a_tx_cfg).value();
  auto a_pub = a_tx_ch.publisher().value();

  salias::UdpConfig b_tx_cfg = a_rx_cfg;
  b_tx_cfg.peer = a_rx_ch.local_endpoint();
  auto b_tx_ch = Chan::connect(b_tx_cfg).value();
  auto b_pub = b_tx_ch.publisher().value();

  std::atomic<bool> stop{false};
  std::jthread echo([&]() {
    while (!stop.load(std::memory_order_relaxed)) {
      (void)b_sub.poll<1>([&](const Order24& o) noexcept {
        while (!b_pub.send(o)) (void)b_pub.progress();
      });
      (void)b_pub.progress();
    }
  });

  // Warmup
  for (std::uint64_t i = 0; i < 200; ++i) {
    while (!a_pub.send(Order24{.seq = i})) (void)a_pub.progress();
    bool got = false;
    while (!got) {
      (void)a_pub.progress();
      got = (a_sub.poll<1>([](const Order24&) noexcept {}) > 0);
    }
  }

  std::vector<double> one_way_us;
  one_way_us.reserve(samples);
  for (std::size_t i = 0; i < samples; ++i) {
    const auto t0 = Clock::now();
    while (!a_pub.send(Order24{.seq = i})) (void)a_pub.progress();
    bool got = false;
    while (!got) {
      (void)a_pub.progress();
      got = (a_sub.poll<1>([](const Order24&) noexcept {}) > 0);
    }
    const double rtt_us = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
    one_way_us.push_back(rtt_us * 0.5);
  }
  stop.store(true, std::memory_order_relaxed);
  echo.join();

  std::sort(one_way_us.begin(), one_way_us.end());
  auto pct = [&](double p) {
    return one_way_us[std::min<std::size_t>(
        one_way_us.size() - 1u, static_cast<std::size_t>(p * static_cast<double>(one_way_us.size())))];
  };
  std::cout << std::fixed << std::setprecision(2)
            << "SPSC FixedChannel Ping-Pong One-Way Latency (us): P50=" << pct(0.50)
            << " P99=" << pct(0.99) << " P99.9=" << pct(0.999) << "\n";
}

double bench_spmc_fanout(salias::UdpFanout fanout, std::uint64_t count) {
  constexpr std::size_t kSubs = 3;
  using FixedSpmc =
      salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 2048, 1, kSubs,
                           salias::Transport::Udp>;
  using FixedSingle =
      salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 2048, 1, 1,
                           salias::Transport::Udp>;

  std::vector<FixedSingle> u_chs;
  std::vector<typename FixedSingle::Subscriber> u_subs;
  std::vector<salias::EndpointAddress> peers;

  const std::uint16_t mport = pick_port();
  salias::UdpConfig mcfg{};
  mcfg.channel_id = (fanout == salias::UdpFanout::Multicast) ? 8010u : 8011u;
  mcfg.fanout = fanout;
  mcfg.multicast_interface = "127.0.0.1";
  mcfg.local = (fanout == salias::UdpFanout::Multicast)
                   ? salias::EndpointAddress{"0.0.0.0", mport}
                   : salias::EndpointAddress{"127.0.0.1", 0};
  if (fanout == salias::UdpFanout::Multicast) {
    mcfg.peer = salias::EndpointAddress{"239.255.18.10", mport};
  }

  std::optional<FixedSpmc> m_rx_ch;
  std::vector<typename FixedSpmc::Subscriber> m_subs;
  if (fanout == salias::UdpFanout::Multicast) {
    m_rx_ch = FixedSpmc::create(mcfg).value();
    for (std::size_t i = 0; i < kSubs; ++i) {
      m_subs.push_back(m_rx_ch->subscriber(i).value());
    }
  } else {
    for (std::size_t i = 0; i < kSubs; ++i) {
      auto ch = FixedSingle::create(mcfg).value();
      peers.push_back(ch.local_endpoint());
      u_subs.push_back(ch.subscriber().value());
      u_chs.push_back(std::move(ch));
    }
  }

  salias::UdpConfig tcfg = mcfg;
  tcfg.local = {"127.0.0.1", 0};
  tcfg.unicast_peers = peers;
  auto tch = FixedSpmc::connect(tcfg).value();
  auto pub = tch.publisher().value();
  pub.set_auto_flush(false);

  std::atomic<std::uint32_t> ready_cnt{0};
  std::atomic<std::uint32_t> done_cnt{0};
  std::vector<std::jthread> readers;
  for (std::size_t i = 0; i < kSubs; ++i) {
    readers.emplace_back([&, i]() {
      if (fanout == salias::UdpFanout::Multicast) {
        (void)m_subs[i].wait_ready(2s);
      } else {
        (void)u_subs[i].wait_ready(2s);
      }
      ready_cnt.fetch_add(1, std::memory_order_release);
      std::uint64_t got = 0;
      while (got < count) {
        if (fanout == salias::UdpFanout::Multicast) {
          got += m_subs[i].poll<64>([](const Order24&) noexcept {});
        } else {
          got += u_subs[i].poll<64>([](const Order24&) noexcept {});
        }
      }
      done_cnt.fetch_add(1, std::memory_order_release);
    });
  }

  while (ready_cnt.load(std::memory_order_acquire) < kSubs ||
         tch.connected_consumer_count() < kSubs) {
    (void)pub.progress();
    std::this_thread::sleep_for(50us);
  }

  const auto t0 = Clock::now();
  std::uint64_t sent = 0;
  while (sent < count) {
    for (int b = 0; b < 64 && sent < count; ++b) {
      if (!pub.send(Order24{.seq = sent})) break;
      ++sent;
    }
    (void)pub.progress();
  }
  while (done_cnt.load(std::memory_order_acquire) < kSubs) {
    (void)pub.progress();
  }
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  readers.clear();
  return static_cast<double>(count) / sec;
}

double bench_mpsc_4_to_1(std::uint64_t per_prod) {
  constexpr std::size_t kP = 4;
  using Chan =
      salias::FixedChannel<salias::FixedTopology::Mpsc, Order24Schema, 2048, kP, 1,
                           salias::Transport::Udp>;
  salias::UdpConfig rcfg{};
  rcfg.channel_id = 8020;
  rcfg.local = {"127.0.0.1", 0};
  auto rch = Chan::create(rcfg).value();
  auto sub = rch.subscriber().value();

  salias::UdpConfig tcfg{};
  tcfg.channel_id = 8020;
  tcfg.local = {"127.0.0.1", 0};
  tcfg.peer = rch.local_endpoint();
  auto tch = Chan::connect(tcfg).value();
  std::vector<typename Chan::Publisher> pubs;
  for (std::size_t p = 0; p < kP; ++p) {
    auto pub = tch.publisher(p).value();
    pub.set_auto_flush(false);
    pubs.push_back(std::move(pub));
  }

  std::atomic<bool> done{false};
  const auto t0 = Clock::now();
  std::vector<std::jthread> writers;
  for (std::size_t p = 0; p < kP; ++p) {
    writers.emplace_back([&, p]() {
      std::uint64_t sent = 0;
      while (sent < per_prod) {
        for (int b = 0; b < 64 && sent < per_prod; ++b) {
          if (!pubs[p].send(Order24{.seq = sent, .producer = static_cast<std::uint32_t>(p)})) break;
          ++sent;
        }
        (void)pubs[p].progress();
      }
      while (!done.load(std::memory_order_acquire)) (void)pubs[p].progress();
    });
  }

  std::uint64_t got = 0;
  while (got < kP * per_prod) {
    got += sub.poll<64>([](const Order24&) noexcept {});
  }
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  done.store(true, std::memory_order_release);
  writers.clear();
  return static_cast<double>(kP * per_prod) / sec;
}

}  // namespace

int main() {
  std::cout << "=== salias Transport::Udp Loopback Benchmark (24B FixedChannel) ===\n";
  const double spsc_mps = bench_fixed_spsc_throughput(200'000) / 1e6;
  std::cout << std::fixed << std::setprecision(2)
            << "SPSC (1->1) Throughput:          " << spsc_mps << " M msg/s ("
            << (spsc_mps * 24.0) << " MiB/s payload)\n";

  bench_spsc_ping_pong_latency(2000);

  const double mcast_mps = bench_spmc_fanout(salias::UdpFanout::Multicast, 100'000) / 1e6;
  std::cout << "SPMC Multicast (1->3) Rate:      " << mcast_mps << " M msg/s ("
            << (mcast_mps * 3.0) << " M deliveries/s)\n";

  const double muni_mps = bench_spmc_fanout(salias::UdpFanout::MultiUnicast, 100'000) / 1e6;
  std::cout << "SPMC MultiUnicast (1->3) Rate:   " << muni_mps << " M msg/s ("
            << (muni_mps * 3.0) << " M deliveries/s)\n";

  const double mpsc_mps = bench_mpsc_4_to_1(50'000) / 1e6;
  std::cout << "MPSC (4->1, 4 sockets) Rate:     " << mpsc_mps << " M msg/s\n";
  return 0;
}
