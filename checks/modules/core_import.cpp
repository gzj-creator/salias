#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iostream>
#include <span>
#include <string>
#include <source_location>
#include <stdexcept>
#include <utility>
#include <optional>
#include <string_view>
#include <ranges>
import salias;

int main() {
  try {
    salias::Config config;
    config.name = "salias-mcpp-core-" +
                  std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    config.capacity = 16384;
    config.shm_options = salias::ShmOptions{
        .permissions = salias::ShmPermissions::OwnerOnly,
        .on_existing = salias::OnExisting::Exclusive,
        .lifetime = salias::ShmLifetime::Persistent,
    };
    using Channel = salias::Channel<salias::Mode::FifoMpsc>;
    auto channel = Channel::open_or_create(config);
    if (!channel || !channel->alive()) {
      return 1;
    }
    auto publisher = channel->publisher();
    auto subscriber = channel->subscriber();
    if (!publisher || !subscriber) return 1;
    const std::array payload{std::byte{1}, std::byte{2}, std::byte{3}};
    const auto offered = publisher->send(payload);
    if (!offered) {
      return 2;
    }
    auto message = subscriber->try_recv();
    if (!message || !std::ranges::equal(message->payload, payload)) {
      return 3;
    }
    subscriber->release(*message);
    if (!Channel::unlink(config.name) || channel->alive()) return 5;
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 4;
  }
}
