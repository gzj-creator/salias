#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <source_location>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "common/frame/header.hpp"
#include "salias/salias.hpp"

namespace {
constexpr std::array<std::size_t, 24> lengths{0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,  11,
    12, 13, 14, 15, 16, 17, 31, 63, 64, 65, 799, 800};
constexpr std::size_t rounds = 40;
constexpr std::size_t batch_size = 4;

void require(bool condition, std::source_location location = std::source_location::current()) {
    if (!condition) {
        std::cerr << "batch length contract failed at line " << location.line() << '\n';
        std::exit(1);
    }
}

std::vector<std::byte> payload_for(std::size_t sequence) {
    const auto length = lengths[(sequence / batch_size) % lengths.size()];
    std::vector<std::byte> payload(length);
    for (std::size_t i = 0; i < length; ++i) {
        payload[i] = static_cast<std::byte>((sequence + i) % 251);
    }
    return payload;
}

template <salias::Mode M>
void publish_in_child(const std::string& name) {
    auto connected = salias::Channel<M>::connect(name);
    require(connected.has_value());
    auto publisher = connected->publisher().value();
    for (std::size_t group = 0; group < rounds * lengths.size(); ++group) {
        std::array<std::vector<std::byte>, batch_size> payloads;
        std::array<std::span<const std::byte>, batch_size> views;
        for (std::size_t index = 0; index < batch_size; ++index) {
            payloads[index] = payload_for(group * batch_size + index);
            views[index] = payloads[index];
        }
        std::size_t sent = 0;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (sent < batch_size) {
            const auto offered = publisher.send_batch(std::span{views}.subspan(sent));
            if (offered) {
                require(*offered > 0);
                sent += *offered;
            } else {
                require(offered.error() == salias::Error::BackPressured);
                require(std::chrono::steady_clock::now() < deadline);
                std::this_thread::yield();
            }
        }
    }
}

template <salias::Mode M>
void ipc_roundtrip(salias::Profile profile) {
    const std::string name =
        "batch-length-" + std::to_string(::getpid()) + "-" + std::to_string(static_cast<int>(M));
    {
        salias::Config config;
        config.name = name;
        config.capacity = 16384;
        config.profile = profile;
        constexpr bool fanout = M == salias::Mode::FifoSpmc || M == salias::Mode::FifoMpmc || M == salias::Mode::OrderedMpmc;
        config.num_consumers = fanout ? 2 : 1;
        auto owner = salias::Channel<M>::create(config);
        require(owner.has_value());
        std::vector<salias::Subscriber<M>> subscribers;
        for (std::size_t i = 0; i < (fanout ? 2u : 1u); ++i) {
            subscribers.push_back(owner->subscriber().value());
        }
        const auto child = ::fork();
        require(child >= 0);
        if (child == 0) {
            publish_in_child<M>(name);
            ::_exit(0);
        }
        std::vector<std::size_t> received(subscribers.size());
        bool valid = true;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
        const auto total = rounds * lengths.size() * batch_size;
        while (std::ranges::any_of(received, [=](auto count) { return count < total; }) &&
               std::chrono::steady_clock::now() < deadline) {
            for (std::size_t i = 0; i < subscribers.size(); ++i) {
                subscribers[i].template poll<7>([&](const salias::Message& message) noexcept {
                  const auto payload = payload_for(received[i]);
                  valid = valid && std::ranges::equal(message.payload, payload);
                  ++received[i];
                });
            }
            std::this_thread::yield();
        }
        int status = 0;
        require(::waitpid(child, &status, 0) == child);
        require(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        require(valid && std::ranges::all_of(received, [=](auto count) { return count == total; }));
    }
    const auto after_cleanup = salias::Channel<M>::connect(name);
    require(!after_cleanup && after_cleanup.error() == salias::Error::NotFound);
}
}  // namespace

int main() {
    for (auto profile : {salias::Profile::Throughput, salias::Profile::LowLatency}) {
        ipc_roundtrip<salias::Mode::FifoSpsc>(profile);
        ipc_roundtrip<salias::Mode::FifoSpmc>(profile);
        ipc_roundtrip<salias::Mode::FifoMpsc>(profile);
        ipc_roundtrip<salias::Mode::FifoMpmc>(profile);
        ipc_roundtrip<salias::Mode::OrderedMpsc>(profile);
        ipc_roundtrip<salias::Mode::OrderedMpmc>(profile);
    }
    std::cout << "Batch lengths, bytes, wraparound, IPC fanout and cleanup passed\n";
    return 0;
}
