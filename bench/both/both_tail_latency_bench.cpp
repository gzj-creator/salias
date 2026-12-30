#include "salias/salias.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct Tick24 {
    std::uint64_t seq = 0;
    std::uint64_t tx_ns = 0;
    std::uint32_t qty = 0;
    std::uint32_t side = 0;
};
using Tick24Schema = salias::Schema<Tick24, 0x424F54484C41ULL, 1>;

struct Stats {
    double p50_ns = 0;
    double p99_ns = 0;
    double p999_ns = 0;
};

Stats summarize(std::vector<std::uint64_t>& samples) {
    std::sort(samples.begin(), samples.end());
    auto pct = [&](double p) -> double {
        const std::size_t idx =
            std::min<std::size_t>(samples.size() - 1u,
                                  static_cast<std::size_t>(p * static_cast<double>(samples.size())));
        return static_cast<double>(samples[idx]);
    };
    return Stats{.p50_ns = pct(0.50), .p99_ns = pct(0.99), .p999_ns = pct(0.999)};
}

std::uint64_t now_ns() noexcept {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

Stats run_both_mode(salias::BothDriveMode drive_mode, std::size_t count) {
    using RemoteChan =
        salias::FixedChannel<salias::FixedTopology::Spsc, Tick24Schema, 1024, 1, 1,
                             salias::Transport::Udp>;
    using BothChan =
        salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 1024, 1, 2,
                             salias::Transport::Both>;
    using LocalIpc =
        salias::FixedChannel<salias::FixedTopology::Spmc, Tick24Schema, 1024, 1, 2,
                             salias::Transport::Ipc>;

    salias::UdpConfig rcfg{};
    rcfg.channel_id = (drive_mode == salias::BothDriveMode::DedicatedThread) ? 8101u : 8102u;
    rcfg.local = {"127.0.0.1", 0};
    auto rch = RemoteChan::create(rcfg).value();
    auto rsub = rch.subscriber().value();

    const std::string shm_name = "salias-bench-both-" + std::to_string(::getpid()) + "-" +
                                 std::to_string(static_cast<int>(drive_mode));
    salias::BothConfig bcfg{};
    bcfg.shm.name = shm_name;
    bcfg.udp.channel_id = rcfg.channel_id;
    bcfg.udp.local = {"127.0.0.1", 0};
    bcfg.udp.peer = rch.local_endpoint();
    bcfg.drive_mode = drive_mode;
    bcfg.io_wait = salias::IoWaitPolicy::BusySpin;

    auto bch = BothChan::create(bcfg).value();
    auto pub = bch.publisher().value();

    auto lch = LocalIpc::connect(shm_name).value();
    auto lsub = lch.subscriber(0).value();

    std::atomic<bool> stop_remote{false};
    std::jthread remote_rx([&]() {
      while (!stop_remote.load(std::memory_order_relaxed)) {
        (void)rsub.poll<64>([](const Tick24&) noexcept {});
        }
    });

    std::vector<std::uint64_t> local_latencies;
    local_latencies.reserve(count);
    std::atomic<bool> local_done{false};
    std::jthread local_rx([&]() {
      while (local_latencies.size() < count) {
        (void)lsub.poll<1>([&](const Tick24& t) noexcept {
          const std::uint64_t dt = now_ns() - t.tx_ns;
          if (local_latencies.size() < count) local_latencies.push_back(dt);
            });
        }
      local_done.store(true, std::memory_order_release);
    });

    // 预热
    for (std::size_t i = 0; i < 1000; ++i) {
        if (drive_mode == salias::BothDriveMode::Inline) (void)bch.progress();
    }

    for (std::size_t i = 0; i < count; ++i) {
        while (!pub.send(Tick24{.seq = i, .tx_ns = now_ns(), .qty = 1, .side = 0})) {
            if (drive_mode == salias::BothDriveMode::Inline) (void)bch.progress();
        }
        if (drive_mode == salias::BothDriveMode::Inline) {
            (void)bch.progress();
        }
        // 间隔 ~2us 模拟真实行情脉冲，避免队列积压掩盖单跳尾延迟
        const std::uint64_t next_t = now_ns() + 2000ull;
        while (now_ns() < next_t) {
        }
    }

    while (!local_done.load(std::memory_order_acquire)) {
        if (drive_mode == salias::BothDriveMode::Inline) (void)bch.progress();
    }
    stop_remote.store(true, std::memory_order_relaxed);
    local_rx.join();
    remote_rx.join();

    return summarize(local_latencies);
}

Stats run_pure_ipc(std::size_t count) {
    using LocalIpc =
        salias::FixedChannel<salias::FixedTopology::Spsc, Tick24Schema, 1024, 1, 1,
                             salias::Transport::Ipc>;
    const std::string shm_name = "salias-bench-pureipc-" + std::to_string(::getpid());
    auto ch = LocalIpc::create(shm_name).value();
    auto pub = ch.publisher().value();
    auto lsub = ch.subscriber().value();

    std::vector<std::uint64_t> local_latencies;
    local_latencies.reserve(count);
    std::atomic<bool> local_done{false};
    std::jthread local_rx([&]() {
      while (local_latencies.size() < count) {
        (void)lsub.poll<1>([&](const Tick24& t) noexcept {
          const std::uint64_t dt = now_ns() - t.tx_ns;
          if (local_latencies.size() < count) local_latencies.push_back(dt);
            });
        }
      local_done.store(true, std::memory_order_release);
    });

    for (std::size_t i = 0; i < count; ++i) {
        while (!pub.send(Tick24{.seq = i, .tx_ns = now_ns(), .qty = 1, .side = 0})) {
        }
        const std::uint64_t next_t = now_ns() + 2000ull;
        while (now_ns() < next_t) {
        }
    }

    while (!local_done.load(std::memory_order_acquire)) {
    }
    local_rx.join();
    return summarize(local_latencies);
}

}  // namespace

int main() {
    constexpr std::size_t kSamples = 5000;
    std::cout << "=== Transport::Both Local SHM Tail Latency Benchmark (N=" << kSamples << ") ===\n";
    const auto ipc_s = run_pure_ipc(kSamples);
    const auto ded_s = run_both_mode(salias::BothDriveMode::DedicatedThread, kSamples);
    const auto inl_s = run_both_mode(salias::BothDriveMode::Inline, kSamples);

    auto print = [](const char* label, const Stats& s) {
        std::cout << std::left << std::setw(28) << label << std::fixed << std::setprecision(0)
                  << "P50=" << std::setw(6) << s.p50_ns << " ns  "
                  << "P99=" << std::setw(7) << s.p99_ns << " ns  "
                  << "P99.9=" << std::setw(8) << s.p999_ns << " ns\n";
    };
    print("Pure Transport::Ipc:", ipc_s);
    print("Both (DedicatedThread):", ded_s);
    print("Both (Inline):", inl_s);
    return 0;
}
