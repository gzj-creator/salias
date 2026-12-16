// 通用、类型化和 Latest 通道压力测试。预热一轮，按整轮时间计算每次操作的成本。
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <span>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

#include "salias/salias.hpp"

namespace {
using Clock = std::chrono::steady_clock;
constexpr std::uint32_t kMessages = 65536;  // 每个发布者的消息数
constexpr std::uint32_t kProducers = 4;

struct Payload {
  std::uint32_t producer;
  std::uint32_t sequence;
  std::array<std::byte, 56> padding{};
};
static_assert(sizeof(Payload) == 64);

bool matches(const salias::Message& message, std::uint32_t producer, std::uint32_t sequence) {
  if (message.payload.size() != sizeof(Payload)) return false;
  Payload body{};
  std::memcpy(&body, message.payload.data(), sizeof(body));
  return body.producer == producer && body.sequence == sequence;
}

void report(const std::string& name, int round, std::uint32_t count, Clock::duration elapsed) {
  if (round == 0) return;  // 预热
  const auto ns = std::chrono::duration<double, std::nano>(elapsed).count();
  std::cout << "RESULT case=" << name << " round=" << round << " messages=" << count
            << " ns_per_msg=" << ns / count << " mmsg_s=" << count * 1000.0 / ns << '\n';
}

bool roundtrip(const std::string& name, int round) {
  auto channel = salias::Channel<salias::Mode::FifoMpsc>::create({.name = name});
  if (!channel) return false;
  auto publisher = channel->publisher();
  auto subscriber = channel->subscriber();
  if (!publisher || !subscriber) return false;
  const auto start = Clock::now();
  for (std::uint32_t seq = 0; seq < kMessages; ++seq) {
    const Payload body{0, seq};
    if (!publisher->send(body)) return false;
    auto message = subscriber->try_recv();
    if (!message || !matches(*message, 0, seq)) return false;
    subscriber->release(*message);
  }
  report("fifo_roundtrip_64b", round, kMessages, Clock::now() - start);
  return true;
}

template <salias::Mode Mode>
bool four_producers(const std::string& name, int round) {
  auto channel = salias::Channel<Mode>::create({.name = name, .num_producers = kProducers});
  if (!channel) return false;
  auto subscriber = channel->subscriber();
  if (!subscriber) return false;

  // 先分配独立槽，再同步起跑。提前失败时 jthread 请求停止并等待退出，
  // 避免消费者停止后发布者一直等待背压解除。
  std::atomic<std::uint32_t> ready{0};
  std::atomic<bool> start{false}, failed{false};
  std::array<std::jthread, kProducers> workers;
  for (std::uint32_t id = 0; id < kProducers; ++id) {
    auto publisher = channel->publisher();
    if (!publisher) return false;
    workers[id] = std::jthread([&, id, pub = std::move(*publisher)](std::stop_token stop) mutable {
      ++ready;
      while (!start.load(std::memory_order_acquire)) {
        if (stop.stop_requested()) return;
        std::this_thread::yield();
      }
      for (std::uint32_t seq = 0; seq < kMessages;) {
        const Payload body{id, seq};
        const auto sent = pub.send(std::as_bytes(std::span{&body, 1}));
        if (sent) {
          ++seq;
        } else if (sent.error() != salias::Error::BackPressured) {
          failed.store(true);
          return;
        } else {
          if (stop.stop_requested()) return;
          std::this_thread::yield();
        }
      }
    });
  }
  while (ready.load() != kProducers) std::this_thread::yield();
  std::array<std::uint32_t, kProducers> next{};
  const auto begin = Clock::now();
  const auto deadline = begin + std::chrono::seconds(30);
  start.store(true, std::memory_order_release);
  for (std::uint32_t received = 0, empty = 0; received < kMessages * kProducers;) {
    auto message = subscriber->try_recv();
    if (!message) {
      if (failed.load() || (++empty % 4096 == 0 && Clock::now() > deadline)) return false;
      std::this_thread::yield();
      continue;
    }
    const auto id = message->producer_id;
    if (id >= kProducers || next[id] >= kMessages || !matches(*message, id, next[id]) ||
        (Mode == salias::Mode::OrderedMpsc && message->sequence != received)) {
      return false;
    }
    ++next[id];
    subscriber->release(*message);
    ++received;
  }
  const auto elapsed = Clock::now() - begin;
  for (auto& worker : workers) worker.join();
  report(Mode == salias::Mode::FifoMpsc ? "fifo_4p_64b" : "ordered_4p_64b", round,
         kMessages * kProducers, elapsed);
  return !failed.load();
}
// 以每次完整交付为单位。字节通道显式指定复制类型，类型化通道使用 schema。
template <std::size_t Size, bool Typed, bool Fanout = false>
bool copies(const std::string& name, int round) {
  using Body = std::array<std::uint64_t, Size / sizeof(std::uint64_t)>;
  using Schema = std::conditional_t<Typed, salias::Schema<Body, 0x535452450000ull + Size, 1>,
                                    salias::RawPayloadSchema>;
  constexpr auto mode = Fanout ? salias::Mode::FifoMpmc : salias::Mode::FifoMpsc;
  using Channel = salias::Channel<mode, Schema>;
  constexpr std::uint32_t readers = Fanout ? 2 : 1;
  auto channel = Channel::create({.name = name, .num_consumers = readers});
  if (!channel) return false;
  auto publisher = channel->publisher();
  std::array<salias::Subscriber<mode, Schema>, readers> subs;
  if (!publisher) return false;
  for (auto& sub : subs) {
    auto endpoint = channel->subscriber();
    if (!endpoint) return false;
    sub = std::move(*endpoint);
  }
  const auto start = Clock::now();
  Body body{};
  for (std::uint32_t i = 0; i < kMessages; ++i) {
    body.front() = i;
    body.back() = ~body.front();
    if (!publisher->send(body)) return false;
    for (auto& sub : subs) {
      const auto copy = [&] {
        if constexpr (Typed) return sub.try_recv_copy();
        else return sub.template try_recv_copy<Body>();
      }();
      if (!copy || !*copy || **copy != body) return false;
    }
  }
  const auto elapsed = Clock::now() - start;
  const std::string label = Fanout ? (Typed ? "typed_fanout_copy" : "fanout_copy") :
      std::string(Typed ? "typed_copy_" : "raw_copy_") + std::to_string(Size) + "b";
  report(label, round, kMessages, elapsed);
  return true;
}

bool ttl_and_registration(const std::string& name, int round) {
  auto channel = salias::Channel<salias::Mode::FifoMpmc>::create({.name = name});
  if (!channel) return false;
  auto pub = channel->publisher();
  if (!pub) return false;
  constexpr std::uint32_t count = 256;
  auto start = Clock::now();
  for (std::uint32_t i = 0; i < count; ++i) {
    auto sub = channel->subscriber();
    if (!sub || !pub->send(Payload{0, i})) return false;
    auto msg = sub->try_recv();
    if (!msg || !matches(*msg, 0, i)) return false;
    sub->release(*msg);
  }
  report("registration", round, count, Clock::now() - start);
  auto sub = channel->subscriber();
  if (!sub) return false;
  start = Clock::now();
  for (std::uint32_t i = 0; i < count; ++i) {
    if (!pub->send_for(Payload{0, i}, std::chrono::nanoseconds::zero()) || sub->try_recv() ||
        !pub->send(Payload{1, i})) return false;
    auto msg = sub->try_recv();
    if (!msg || !matches(*msg, 1, i)) return false;
    sub->release(*msg);
  }
  report("ttl_64b", round, count, Clock::now() - start);
  return sub->expired_messages() == count;
}

template <std::uint32_t Watermark = 90>
using Latest = salias::LatestMpmcChannel<1u << 16, Watermark>;

template <std::uint32_t Watermark>
bool latest_stream(const std::string& name, int round) {
  auto channel = Latest<Watermark>::create({.name = name, .num_consumers = 2});
  if (!channel) return false;
  auto pub = channel->publisher();
  auto sub = channel->subscriber();
  auto idle = channel->subscriber();
  if (!pub || !sub || !idle) return false;
  const std::string suffix = "_" + std::to_string(Watermark);
  auto start = Clock::now();
  for (std::uint32_t i = 0; i < kMessages; ++i) {
    if (!pub->send(Payload{0, i})) return false;
    auto msg = sub->try_recv();
    if (!msg || !matches(*msg, 0, i)) return false;
    sub->release(*msg);
  }
  report("latest_immediate" + suffix, round, kMessages, Clock::now() - start);

  start = Clock::now();
  for (std::uint32_t i = 0; i < kMessages; ++i) {
    if (!pub->send(Payload{1, i})) return false;
  }
  const auto elapsed = Clock::now() - start;
  const auto retained = channel->capacity() * Watermark / 100 / (8 + sizeof(Payload));
  std::uint32_t next = kMessages - retained;
  while (auto msg = sub->try_recv()) {
    if (!matches(*msg, 1, next++)) return false;
    sub->release(*msg);
  }
  if (next != kMessages || sub->lagged_messages() != kMessages - retained) return false;
  report("latest_idle" + suffix, round, kMessages, elapsed);

  // 一个读者停滞，另一个与发布者并发。利用序号区分允许的淘汰和重复、乱序。
  std::atomic<bool> failed = false;
  start = Clock::now();
  const auto deadline = start + std::chrono::seconds(15);
  std::jthread writer([&](std::stop_token stop) {
    for (std::uint32_t seq = 0; seq < kMessages && !stop.stop_requested();) {
      auto sent = pub->send(Payload{2, seq});
      if (sent) {
        ++seq;
      } else if (sent.error() == salias::Error::BackPressured) {
        std::this_thread::yield();
      } else {
        failed.store(true);
        return;
      }
    }
  });
  next = 0;
  std::uint32_t received = 0;
  while (next < kMessages) {
    auto msg = sub->try_recv();
    if (!msg) {
      if (failed.load() || Clock::now() >= deadline) return false;
      std::this_thread::yield();
      continue;
    }
    const auto seq = msg->sequence - 2 * kMessages;
    if (seq < next || seq >= kMessages || !matches(*msg, 2, seq)) return false;
    next = static_cast<std::uint32_t>(seq) + 1;
    ++received;
    sub->release(*msg);
  }
  writer.join();
  report("latest_concurrent" + suffix, round, kMessages, Clock::now() - start);
  return !failed.load() && received + sub->lagged_messages() == 2 * kMessages - retained;
}

bool latest_policies(const std::string& name, int round) {
  constexpr std::uint32_t window = 64;
  auto channel = Latest<>::create({.name = name, .num_consumers = 2,
                                   .publication_window_messages = window});
  if (!channel) return false;
  auto pub = channel->publisher();
  auto reader = channel->subscriber();
  if (!pub || !reader) return false;
  {
    auto reliable = channel->subscriber(salias::SubscriptionPolicy::Reliable);
    if (!reliable) return false;
    const auto start = Clock::now();
    for (std::uint32_t i = 0; i < kMessages; ++i) {
      if (!pub->send(Payload{0, i})) return false;
      auto msg = reliable->try_recv();
      if (!msg || !matches(*msg, 0, i)) return false;
      reliable->release(*msg);
    }
    report("latest_reliable", round, kMessages, Clock::now() - start);
  }
  auto start = Clock::now();
  for (std::uint32_t i = 0; i < kMessages; ++i) {
    if (!pub->send(Payload{1, i})) return false;
  }
  report("latest_message_window", round, kMessages, Clock::now() - start);
  auto lag = reader->try_recv_checked();
  if (lag || lag.error() != salias::Error::Lagged ||
      reader->lagged_messages() != 2 * kMessages - window) return false;
  start = Clock::now();
  for (std::uint32_t i = kMessages - window; i < kMessages; ++i) {
    auto msg = reader->try_recv_checked();
    if (!msg || !*msg || !matches(**msg, 1, i)) return false;
    reader->release(**msg);
  }
  report("latest_checked", round, window, Clock::now() - start);

  start = Clock::now();
  for (std::uint32_t i = 0; i < kMessages; i += window) {
    for (std::uint32_t j = 0; j < window; ++j) {
      if (!pub->send(Payload{2, i + j})) return false;
    }
    auto skipped = reader->skip_to_latest();
    if (!skipped || *skipped != window - 1) return false;
    auto msg = reader->try_recv();
    if (!msg || !matches(*msg, 2, i + window - 1)) return false;
    reader->release(*msg);
  }
  report("latest_seek", round, kMessages, Clock::now() - start);
  return reader->skipped_messages() == kMessages - kMessages / window;
}

}  // namespace

int main() {
  const auto name = "salias-stress-" + std::to_string(::getpid());
  for (int round = 0; round <= 3; ++round) {
    if (!roundtrip(name, round) || !four_producers<salias::Mode::FifoMpsc>(name, round) ||
        !four_producers<salias::Mode::OrderedMpsc>(name, round) ||
        !copies<64, false>(name, round) || !copies<64, true>(name, round) ||
        !copies<256, false>(name, round) || !copies<256, true>(name, round) ||
        !copies<1024, false>(name, round) || !copies<1024, true>(name, round) ||
        !copies<64, false, true>(name, round) || !copies<64, true, true>(name, round) ||
        !ttl_and_registration(name, round) || !latest_stream<50>(name, round) ||
        !latest_stream<90>(name, round) || !latest_policies(name, round)) {
      std::cerr << "Channel stress failed in round " << round << '\n';
      return 1;
    }
  }
}
