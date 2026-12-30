// 同一发布负载下测量空轮询和广播到所有订阅者的端到端成本。
#include <unistd.h>

#include <algorithm>
#include <array>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "salias/salias.hpp"

namespace {
using Clock = std::chrono::steady_clock;
struct Tick {
    std::uint64_t sequence;
    std::uint64_t sent;
    std::array<std::byte, 48> data{};
};
using Schema = salias::Schema<Tick, 4201, 1>;
constexpr std::size_t kMessages = 16384;
constexpr std::size_t kSampleEvery = 16;
constexpr std::size_t kPolls = 1000000;

std::uint64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
        .count();
}

template <bool Raw, class Publisher>
void publish(Publisher& pub, const Tick& tick) {
    if constexpr (Raw) {
        pub.send(std::as_bytes(std::span{&tick, 1})).value();
    } else {
#if defined(SALIAS_BENCH_BASELINE)
        // v7 的订阅者借用可能临时阻塞回绕。只对可恢复背压重试。
        while (true) {
            const auto result = pub.send(tick);
            if (result) break;
            if (result.error() != salias::Error::BackPressured) std::abort();
            std::this_thread::yield();
        }
#else
        pub.send(tick).value();
#endif
    }
}

template <bool Raw, class Subscriber, class Handler>
std::size_t poll(Subscriber& sub, Handler&& receive) {
    if constexpr (Raw) {
        std::array<std::byte, sizeof(Tick)> storage;
        return sub.poll(storage, [&](std::span<const std::byte> bytes) noexcept {
          Tick tick;
          if (bytes.size() != sizeof(Tick)) std::abort();
          std::memcpy(&tick, bytes.data(), sizeof(tick));
          receive(tick);
        });
    } else {
        return sub.poll(receive);
    }
}

template <bool Raw, class Channel>
void measure(Channel& channel, const char* label, unsigned readers) {
    auto pub = channel.publisher().value();
    const double empty = [&] {
        auto idle = channel.subscriber().value();
        std::array<double, 7> costs;
        for (auto& cost : costs) {
            const auto start = now_ns();
            for (std::size_t i = 0; i < kPolls; ++i) {
                if (poll<Raw>(idle, [](const Tick&) noexcept { std::abort(); })) std::abort();
            }
            cost = double(now_ns() - start) / kPolls;
        }
        std::ranges::sort(costs);
        return costs[costs.size() / 2];
    }();
    std::vector<double> rates;
    std::vector<std::uint64_t> latency;
    // 每轮均能容纳整个 burst，慢读者也必须实际收到全部样本。
    for (unsigned round = 0; round < 6; ++round) {
        std::barrier ready(readers + 1);
        std::vector<std::uint64_t> finished(readers);
        std::vector<std::vector<std::uint64_t>> samples(readers);
        std::vector<std::thread> threads;
        for (unsigned index = 0; index < readers; ++index) {
            samples[index].reserve(kMessages / kSampleEvery);
            threads.emplace_back([&, index, sub = channel.subscriber().value()]() mutable {
              std::size_t next = 0;
              const auto deadline = Clock::now() + std::chrono::seconds(10);
              unsigned idle_polls = 0;
              ready.arrive_and_wait();
              while (next < kMessages) {
                const auto n = poll<Raw>(sub, [&](const Tick& tick) noexcept {
                  if (tick.sequence != next++) std::abort();
                  if (tick.sent) samples[index].push_back(now_ns() - tick.sent);
                    });
                if (!n && (++idle_polls % 4096 == 0) &&
                    (sub.lagged_messages() || Clock::now() > deadline)) {
                  std::abort();
                    }
                }
              finished[index] = now_ns();
            });
        }
        ready.arrive_and_wait();
        const auto begin = now_ns();
        for (std::size_t i = 0; i < kMessages; ++i) {
            publish<Raw>(pub, Tick{i, i % kSampleEvery == 0 ? now_ns() : 0});
        }
        for (auto& thread : threads) thread.join();
        const auto elapsed = std::ranges::max(finished) - begin;
        if (round == 0) continue;
        rates.push_back(1000.0 * kMessages / elapsed);
        for (auto& local : samples) latency.insert(latency.end(), local.begin(), local.end());
    }
    std::ranges::sort(rates);
    std::ranges::sort(latency);
    const double rate = rates[rates.size() / 2];
    std::printf(
        "%s readers=%u empty_ns=%.2f pub_Mps=%.2f deliveries_Mps=%.2f p50_ns=%llu p99_ns=%llu\n",
        label, readers, empty, rate, rate * readers,
        static_cast<unsigned long long>(latency[latency.size() / 2]),
        static_cast<unsigned long long>(latency[latency.size() * 99 / 100]));
}
}  // namespace

int main() {
    const auto name = "latest-bench-" + std::to_string(::getpid());
    for (unsigned readers : {1, 2, 4, 8}) {
#if defined(SALIAS_BENCH_BASELINE)
        using Baseline = SALIAS_BENCH_BASELINE<2 << 20, 90, Schema>;
        auto baseline = Baseline::create({.name = name, .num_consumers = readers}).value();
        measure<false>(baseline, "v7", readers);
#else
        using Fixed = salias::LatestChannel<salias::LatestTopology::Spmc, Schema, kMessages>;
        using Raw =
            salias::LatestChannel<salias::LatestTopology::Spmc, salias::RawPayloadSchema, 2 << 20>;
        auto fixed = Fixed::create(name).value();
        measure<false>(fixed, "fixed", readers);
        auto raw = Raw::create(name + "-raw").value();
        measure<true>(raw, "raw", readers);
#endif
    }
}
