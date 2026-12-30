#include <unistd.h>

#include <cstdint>
#include <salias/salias.hpp>
#include <string>

namespace {

struct InstallFixedMessage {
    std::uint64_t sequence;
};

using InstallFixedSchema = salias::Schema<InstallFixedMessage, 0x494E5354414C4C31ull, 1>;

}  // namespace

int main() {
    using Channel = salias::Channel<salias::Mode::FifoMpsc>;
    for (auto profile : {salias::Profile::Throughput, salias::Profile::LowLatency}) {
        salias::Config cfg{.name = "consumer-" + std::to_string(::getpid()), .profile = profile};
        auto owner = Channel::create(cfg);
        auto peer = Channel::connect(cfg.name);
        if (!owner || !peer || peer->profile() != profile) return 1;
        auto pub = peer->publisher();
        auto sub = owner->subscriber();
        if (!pub || !sub) return 2;
        auto sent = pub->try_publish(1, [](std::span<std::byte> body) noexcept {
          body[0] = std::byte{42};
        });
        bool ok = false;
        auto count = sub->poll<2, 4>([&](const salias::Message& msg) noexcept {
          ok = msg.payload.size() == 1 && msg.payload[0] == std::byte{42};
        });
        if (!sent || count != 1 || !ok) return 2;
    }

    using FixedChannel = salias::FixedChannel<salias::FixedTopology::Spsc, InstallFixedSchema, 64>;
    auto channel = FixedChannel::create("install-consumer-fixed-" + std::to_string(::getpid()));
    if (!channel) {
        return 3;
    }
    auto publisher = channel->publisher();
    auto subscriber = channel->subscriber();
    if (!publisher || !subscriber) {
        return 4;
    }
    if (!publisher->send(InstallFixedMessage{.sequence = 42})) {
        return 5;
    }
    auto received = subscriber->try_recv_copy();
    if (!received || !*received || (**received).sequence != 42) {
        return 6;
    }

    using LatestChannel = salias::LatestChannel<salias::LatestTopology::Spmc, InstallFixedSchema, 4096>;
    salias::Config latest_config;
    latest_config.name = "install-consumer-latest-" + std::to_string(::getpid());
    auto latest = LatestChannel::create(latest_config.name);
    if (!latest || latest->capacity() != 4096) {
        return 7;
    }
    auto latest_publisher = latest->publisher();
    auto latest_subscriber = latest->subscriber();
    if (!latest_publisher || !latest_subscriber || !latest_publisher->send(InstallFixedMessage{.sequence = 43})) {
        return 8;
    }
    auto latest_received = latest_subscriber->try_recv_copy();
    if (!latest_received || !*latest_received || (**latest_received).sequence != 43) {
        return 9;
    }
    return 0;
}
