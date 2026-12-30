/** @file poll_storage_contract_test.cpp
 * @brief 小型独立契约测试，便于在受限内存下执行 ASan/UBSan。
 */
#include "salias/channel.hpp"
#include <unistd.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <string>

namespace {

void require(bool condition) noexcept {
    if (!condition) {
        std::fprintf(stderr, "poll storage contract failed\n");
        std::exit(1);
    }
}

template <salias::Mode Mode, class ChannelType>
void roundtrip() {
    salias::Config config;
    config.name = "poll-storage-" + std::to_string(::getpid()) + "-" +
                  std::to_string(static_cast<unsigned>(Mode));
    config.capacity = 16384;
    auto created = ChannelType::create(config);
    require(created.has_value());
    auto publisher = created->publisher().value();
    auto subscriber = created->subscriber().value();
    std::uint64_t expected = 0;
    const auto handler = [&](const salias::Message& message) noexcept {
        std::uint64_t received = 0;
        if (message.payload.size() == sizeof(received)) {
            std::memcpy(&received, message.payload.data(), sizeof(received));
        }
        if (message.payload.size() != sizeof(received) || received != expected ||
            message.sequence != expected || message.producer_id != 0 ||
            message.next_position <= message.position || message.expires_at_monotonic_ns != 0) {
            std::terminate();
        }
        ++expected;
    };
    // 每轮重新使用栈存储，跨过多次物理回绕，覆盖默认和显式批次。
    for (std::uint64_t round = 0; round < 64; ++round) {
        require(subscriber.template poll<32>(handler) == 0);
        for (std::uint64_t index = 0; index < 35; ++index) {
            const auto value = round * 35 + index;
            const auto bytes = std::as_bytes(std::span{&value, 1});
            require(publisher.send(bytes).has_value());
        }
        require(subscriber.template poll<1>(handler) == 1);
        require(subscriber.poll(handler) == 32);
        require(subscriber.template poll<32>(handler) == 2);
        require(subscriber.template poll<32>(handler) == 0);
        require(subscriber.poll(handler) == 0);
    }
    require(expected == 64 * 35);
}

}  // namespace

int main() {
    roundtrip<salias::Mode::FifoMpsc, salias::Channel<salias::Mode::FifoMpsc>>();
    roundtrip<salias::Mode::FifoMpmc, salias::Channel<salias::Mode::FifoMpmc>>();
    roundtrip<salias::Mode::OrderedMpsc, salias::Channel<salias::Mode::OrderedMpsc>>();
    roundtrip<salias::Mode::OrderedMpmc, salias::Channel<salias::Mode::OrderedMpmc>>();
    roundtrip<salias::Mode::FifoSpsc, salias::Channel<salias::Mode::FifoSpsc>>();
    roundtrip<salias::Mode::FifoSpmc, salias::Channel<salias::Mode::FifoSpmc>>();
}
