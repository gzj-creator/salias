#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

#include "common/frame/codec.hpp"
#include "salias/salias.hpp"
#include "tools/final_bench/worker_common.hpp"
#include "tools/poll_options.hpp"
#include "tools/profile_options.hpp"

namespace {

template <class Channel>
int run(const salias::final_bench::Options& options) {
    using namespace salias::final_bench;
    salias::Config config;
    config.name = options.name;
    config.capacity = options.capacity;
    config.num_producers = options.producers;
    config.num_consumers = options.consumers;
    config.publication_window = options.publication_window;
    config.profile = salias::tools::parse_profile(options.profile);
    if (options.index >= options.consumers) return 20;

    auto channel_result = options.create ? Channel::create(config) : Channel::connect(options.name);
    if (!channel_result) return 20;
    auto channel = std::move(channel_result).value();
    if (channel.publication_window() < salias::frame::frame_len(kPayloadSize)) return 20;
    auto subscriber = channel.subscriber();
    if (!subscriber) return 20;
    const std::uint64_t expected = options.messages * options.producers;
    std::vector<std::uint64_t> next_sequence(options.producers, 0);
    std::uint64_t consumed = 0;
    std::uint64_t invalid = 0;
    auto check = [&](const salias::Message& message) noexcept {
        const std::uint64_t value = read_marker(message.payload);
        const std::uint32_t producer = static_cast<std::uint32_t>(value >> 48);
        const std::uint64_t sequence = value & ((1ull << 48) - 1);
        if (message.payload.size() != kPayloadSize || producer >= next_sequence.size() ||
            sequence != next_sequence[producer]) {
            ++invalid;
        } else {
            ++next_sequence[producer];
        }
        ++consumed;
    };
    std::uint64_t start_ns = 0;
    auto drain = [&]<std::uint32_t Chunk, std::uint32_t Limit>() {
        touch_file(options.coordination_dir /
                   ("subscriber-" + std::to_string(options.index) + ".ready"));
        wait_for_file(options.coordination_dir / "start");
        start_ns = monotonic_now_ns();
        while (consumed < expected) {
            if (subscriber->template poll<Chunk, Limit>(check) == 0) {
                std::this_thread::yield();
            }
        }
    };
    salias::tools::dispatch_poll(options.poll_limit, channel.profile() == salias::Profile::LowLatency ? 8 : 32, drain);
    const std::uint64_t end_ns = monotonic_now_ns();
    write_result(
        options.coordination_dir / ("subscriber-" + std::to_string(options.index) + ".result"),
        "role=subscriber index=", options.index, " start_ns=", start_ns, " end_ns=", end_ns,
        " profile=", options.profile, " window=", channel.publication_window(),
        " consumed=", consumed, " invalid=", invalid);
    return invalid == 0 ? 0 : 21;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        auto options = salias::final_bench::parse_options(argc, argv);
        salias::final_bench::pin_cpu(options.cpu);
        return salias::tools::dispatch_channel(options.mode, options.consumers,
                                               [&]<class Channel>() { return run<Channel>(options); });
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
