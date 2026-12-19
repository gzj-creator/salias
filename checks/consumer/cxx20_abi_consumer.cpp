/**
 * @file checks/consumer/cxx20_abi_consumer.cpp
 * @brief C++20 独立头文件消费者：直接链接 C++23 编译的 libsalias.a 并验证全通道读写与 ABI 一致性。
 */
#include <salias/salias.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string>
#include <type_traits>
#include <unistd.h>

#if __cplusplus > 202002L
#error "cxx20_abi_consumer.cpp must be compiled strictly under -std=c++20"
#endif

namespace {

struct Tick {
  std::uint64_t seq = 0;
  std::uint64_t price = 0;
};
using TickSchema = salias::Schema<Tick, 0xC20AB1ULL, 1>;

static_assert(std::is_trivially_copyable_v<salias::Result<void>>);
static_assert(std::is_trivially_copyable_v<salias::Result<std::size_t>>);
static_assert(sizeof(salias::Result<void>) == 8);

void require(bool ok, const char* msg) {
  if (!ok) {
    std::fprintf(stderr, "C++20 ABI consumer check failed: %s\n", msg);
    std::exit(1);
  }
}

salias::Result<int> test_pure_cxx20_unexpected(bool fail) noexcept {
  if (fail) return salias::unexpected(salias::Error::BadConfig);
  return 7;
}

}  // namespace

int main() {
  require(!test_pure_cxx20_unexpected(true).has_value(), "salias::unexpected error path");
  require(test_pure_cxx20_unexpected(false).value() == 7, "salias::Result value path");

  const std::string suffix = std::to_string(static_cast<unsigned long>(::getpid()));

  // 1. Reliable Channel (C++23 libsalias.a instantiation linked into C++20 TU)
  {
    salias::Config cfg;
    cfg.name = "salias-cxx20-abi-ch-" + suffix;
    auto ch = salias::Channel<salias::Mode::FifoSpsc, TickSchema>::create(cfg);
    require(ch.has_value(), "Channel::create");
    auto pub = ch->publisher();
    auto sub = ch->subscriber();
    require(pub.has_value() && sub.has_value(), "Channel endpoints");

    require(pub->send(Tick{101, 5000}).has_value(), "Channel::send");
    auto claim = pub->try_claim();
    require(claim.has_value(), "Channel::try_claim");
    const Tick t2{102, 5001};
    std::memcpy(claim->payload().data(), &t2, sizeof(t2));
    pub->commit(std::move(*claim));

    std::uint64_t sum = 0;
    const std::size_t n = sub->poll([&](const Tick& t) noexcept { sum += t.seq + t.price; });
    require(n == 2 && sum == (101 + 5000 + 102 + 5001), "Channel::poll");
  }

  // 2. FixedChannel
  {
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, TickSchema, 64>;
    auto ch = Fixed::create("salias-cxx20-abi-fx-" + suffix);
    require(ch.has_value(), "FixedChannel::create");
    auto pub = ch->publisher();
    auto sub = ch->subscriber();
    require(pub.has_value() && sub.has_value(), "FixedChannel endpoints");
    require(pub->send(Tick{7, 88}).has_value(), "FixedChannel::send");
    auto got = sub->try_recv_copy();
    require(got.has_value() && got->has_value() && (*got)->seq == 7 && (*got)->price == 88,
            "FixedChannel::try_recv_copy");
  }

  // 3. LatestChannel
  {
    using Latest = salias::LatestChannel<salias::LatestTopology::Spmc, TickSchema, 16>;
    auto ch = Latest::create("salias-cxx20-abi-lt-" + suffix);
    require(ch.has_value(), "LatestChannel::create");
    auto pub = ch->publisher();
    auto peer = Latest::connect("salias-cxx20-abi-lt-" + suffix);
    require(pub.has_value() && peer.has_value(), "LatestChannel connect");
    auto sub = peer->subscriber();
    require(sub.has_value(), "LatestChannel subscriber");
    require(pub->send(Tick{9, 999}).has_value(), "LatestChannel::send");
    auto got = sub->try_recv_copy();
    require(got.has_value() && got->has_value() && (*got)->seq == 9 && (*got)->price == 999,
            "LatestChannel::try_recv_copy");
  }

  return 0;
}
