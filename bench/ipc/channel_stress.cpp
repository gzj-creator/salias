// 通用、类型化和 Latest 通道压力测试。预热一轮，按整轮时间计算每次操作的成本。
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <span>
#include <string>
#include <string_view>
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

enum class Workload { Single, Poll, BatchPoll };

template <salias::Mode Mode, std::uint32_t Producers = kProducers,
          Workload Delivery = Workload::Single>
bool concurrent_producers(const std::string& name, int round, bool persistent = false) {
    using Channel = salias::Channel<Mode>;
    auto channel = Channel::create({
        .name = name, .num_producers = Producers,
        .shm_options = {.lifetime = persistent ? salias::ShmLifetime::Persistent
                                               : salias::ShmLifetime::Scoped},
    });
    if (!channel) return false;
    struct Cleanup {
        const std::string& name;
        bool persistent;
        ~Cleanup() { if (persistent) (void)Channel::unlink(name); }
    } cleanup{name, persistent};
    auto subscriber = channel->subscriber();
    if (!subscriber) return false;

    // 先分配独立槽，再同步起跑。提前失败时 jthread 请求停止并等待退出，
    // 避免消费者停止后发布者一直等待背压解除。
    std::atomic<std::uint32_t> ready{0};
    std::atomic<bool> start{false}, failed{false};
    std::array<std::jthread, Producers> workers;
    for (std::uint32_t id = 0; id < Producers; ++id) {
        auto publisher = channel->publisher();
        if (!publisher) return false;
        workers[id] = std::jthread([&, id, pub = std::move(*publisher)](std::stop_token stop) mutable {
          constexpr std::uint32_t batch = Delivery == Workload::BatchPoll ? 8 : 1;
          std::array<Payload, batch> bodies{};
          std::array<std::span<const std::byte>, batch> views;
          for (std::uint32_t i = 0; i < batch; ++i) {
            bodies[i].producer = id;
            views[i] = std::as_bytes(std::span{&bodies[i], 1});
            }
          ++ready;
          while (!start.load(std::memory_order_acquire)) {
            if (stop.stop_requested()) return;
            std::this_thread::yield();
            }
          for (std::uint32_t seq = 0; seq < kMessages;) {
            salias::Error error;
            if constexpr (Delivery == Workload::BatchPoll) {
              const auto count = std::min(batch, kMessages - seq);
              for (std::uint32_t i = 0; i < count; ++i) bodies[i].sequence = seq + i;
              auto sent = pub.send_batch(std::span{views}.first(count));
              if (sent) {
                seq += static_cast<std::uint32_t>(*sent);
                continue;
                    }
              error = sent.error();
                } else {
              bodies[0].sequence = seq;
              auto sent = pub.send(views[0]);
              if (sent) {
                ++seq;
                continue;
                    }
              error = sent.error();
                }
            if (error != salias::Error::BackPressured) {
              failed.store(true);
              return;
                }
            if (stop.stop_requested()) return;
            std::this_thread::yield();
            }
        });
    }
    while (ready.load() != Producers) std::this_thread::yield();
    std::array<std::uint32_t, Producers> next{};
    std::uint32_t received = 0;
    const auto consume = [&](const salias::Message& message) noexcept {
        const auto id = message.producer_id;
        if (id >= Producers || next[id] >= kMessages || !matches(message, id, next[id]) ||
            (Mode == salias::Mode::OrderedMpsc && message.sequence != received)) {
            return false;
        }
        ++next[id];
        ++received;
        return true;
    };
    const auto begin = Clock::now();
    const auto deadline = begin + std::chrono::seconds(30);
    start.store(true, std::memory_order_release);
    std::uint32_t empty = 0;
    while (received < kMessages * Producers) {
        if constexpr (Delivery != Workload::Single) {
            bool valid = true;
            const auto n = subscriber->poll([&](const salias::Message& msg) noexcept {
              valid &= consume(msg);
            });
            if (!valid) return false;
            if (n > 0) continue;
        } else if (auto message = subscriber->try_recv()) {
            if (!consume(*message)) return false;
            subscriber->release(*message);
            continue;
        }
        if (failed.load() || (++empty % 4096 == 0 && Clock::now() > deadline)) return false;
        std::this_thread::yield();
    }
    const auto elapsed = Clock::now() - begin;
    for (auto& worker : workers) worker.join();
    std::string label = Mode == salias::Mode::FifoMpsc ? "fifo_" : "ordered_";
    label += std::to_string(Producers) + "p_64b";
    if constexpr (Delivery == Workload::BatchPoll) label += "_batch8";
    if constexpr (Delivery != Workload::Single) label += "_poll";
    if constexpr (Producers == 2) label += persistent ? "_persistent" : "_scoped";
    report(label, round, kMessages * Producers, elapsed);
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

template <std::size_t Slots>
bool latest_stream(const std::string& name, int round) {
    using Latest = salias::LatestChannel<salias::LatestTopology::Spmc,
                                         salias::Schema<Payload, 102, 1>, Slots>;
    auto channel = Latest::create(name);
    if (!channel) return false;
    auto pub = channel->publisher();
    auto sub = channel->subscriber();
    auto idle = channel->subscriber();
    if (!pub || !sub || !idle) return false;
    const std::string suffix = "_" + std::to_string(Slots);
    auto start = Clock::now();
    for (std::uint32_t i = 0; i < kMessages; ++i) {
        if (!pub->send(Payload{0, i})) return false;
        auto msg = sub->try_recv_copy();
        if (!msg || !*msg || (**msg).producer != 0 || (**msg).sequence != i) return false;
    }
    report("latest_immediate" + suffix, round, kMessages, Clock::now() - start);
    start = Clock::now();
    for (std::uint32_t i = 0; i < kMessages; ++i) {
        if (!pub->send(Payload{1, i})) return false;
    }
    const auto elapsed = Clock::now() - start;
    auto gap = sub->try_recv_copy();
    if (gap || gap.error() != salias::Error::Lagged || sub->lagged_messages() != kMessages - 1) {
        return false;
    }
    auto latest = sub->try_recv_copy();
    if (!latest || !*latest || (**latest).sequence != kMessages - 1) return false;
    report("latest_idle" + suffix, round, kMessages, elapsed);

    start = Clock::now();
    const auto deadline = start + std::chrono::seconds(15);
    std::atomic<bool> failed = false;
    std::jthread writer([&] {
      for (std::uint32_t i = 0; i < kMessages; ++i) {
        if (!pub->send(Payload{2, i})) {
          failed = true;
          return;
            }
        }
    });
    std::uint32_t next = 0;
    std::uint32_t received = 0;
    while (next < kMessages) {
        auto msg = sub->try_recv_copy();
        if (!msg || !*msg) {
            if ((!msg && msg.error() != salias::Error::Lagged) || failed || Clock::now() >= deadline) {
                return false;
            }
            continue;
        }
        const auto& body = **msg;
        if (body.producer != 2 || body.sequence < next || body.sequence >= kMessages) return false;
        next = body.sequence + 1;
        ++received;
    }
    writer.join();
    report("latest_concurrent" + suffix, round, kMessages, Clock::now() - start);
    return !failed && received + sub->lagged_messages() == 2 * kMessages - 1;
}

bool latest_raw(const std::string& name, int round) {
    using Raw = salias::LatestChannel<salias::LatestTopology::Spmc, salias::RawPayloadSchema, 65536>;
    auto channel = Raw::create(name).value();
    auto pub = channel.publisher().value();
    auto reader = channel.subscriber().value();
    std::array<std::byte, sizeof(Payload)> buffer;
    auto start = Clock::now();
    for (std::uint32_t i = 0; i < kMessages; ++i) {
        const Payload value{0, i};
        if (!pub.send(std::as_bytes(std::span{&value, 1}))) return false;
    }
    report("latest_raw_wrap", round, kMessages, Clock::now() - start);
    auto lag = reader.try_recv_copy(buffer);
    if (lag || lag.error() != salias::Error::Lagged || reader.lagged_messages() != kMessages - 1) {
        return false;
    }
    auto latest = reader.try_recv_copy(buffer);
    if (!latest || *latest != sizeof(Payload) ||
        std::bit_cast<Payload>(buffer).sequence != kMessages - 1) return false;

    // 追到最新位置只剩一条可读消息，单次读取可能短于时钟分辨率。另备一批再计时。
    constexpr unsigned window = 64;
    for (unsigned i = 0; i < window; ++i) {
        const Payload value{1, i};
        if (!pub.send(std::as_bytes(std::span{&value, 1}))) return false;
    }
    start = Clock::now();
    for (unsigned i = 0; i < window; ++i) {
        auto msg = reader.try_recv_copy(buffer);
        if (!msg || *msg != sizeof(Payload) || std::bit_cast<Payload>(buffer).sequence != i) {
            return false;
        }
    }
    report("latest_checked", round, window, Clock::now() - start);
    start = Clock::now();
    for (std::uint32_t i = 0; i < kMessages; i += window) {
        for (std::uint32_t j = 0; j < window; ++j) {
            const Payload value{2, i + j};
            if (!pub.send(std::as_bytes(std::span{&value, 1}))) return false;
        }
        auto skipped = reader.skip_to_latest();
        if (!skipped || *skipped != window - 1) return false;
        auto msg = reader.try_recv_copy(buffer);
        if (!msg || *msg != sizeof(Payload) || std::bit_cast<Payload>(buffer).sequence != i + window - 1) {
            return false;
        }
    }
    report("latest_seek", round, kMessages, Clock::now() - start);
    return reader.skipped_messages() == kMessages - kMessages / window;
}

// 同一可执行文件、相同的收发循环。建段、接管、分配端点、清理均在计时区间外。
template <class Channel>
bool lifetime_roundtrip(const std::string& name, std::string label, int round, bool persistent) {
    const salias::ShmOptions options{
        .lifetime = persistent ? salias::ShmLifetime::Persistent : salias::ShmLifetime::Scoped};
    auto ch = [&] {
        if constexpr (requires { Channel::open_or_create(salias::Config{}); }) {
            return Channel::open_or_create({.name = name, .shm_options = options});
        } else {
            return Channel::open_or_create(name, salias::HugePage::None, options);
        }
    }();
    if (!ch) return false;
    auto measure = [&] {
        auto pub = ch->publisher();
        auto sub = ch->subscriber();
        if (!pub || !sub) return false;
        constexpr auto count = 16 * kMessages;
        const auto begin = Clock::now();
        for (std::uint32_t seq = 0; seq < count; ++seq) {
            if (!pub->send(Payload{0, seq})) return false;
            auto msg = sub->try_recv_copy();
            if (!msg || !*msg || (**msg).sequence != seq) return false;
        }
        const auto elapsed = Clock::now() - begin;
        report(label + (persistent ? "_persistent" : "_scoped"), round, count, elapsed);
        return true;
    };
    const bool ok = measure();
    if (persistent && !Channel::unlink(name)) return false;
    return ok;
}

bool compare_lifetimes(const std::string& name) {
    using Schema = salias::Schema<Payload, 0x535452455353, 1>;
    using Reliable = salias::Channel<salias::Mode::FifoSpsc, Schema>;
    using Ordered = salias::Channel<salias::Mode::OrderedMpsc, Schema>;
    using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Schema, 1024>;
    using Latest = salias::LatestChannel<salias::LatestTopology::Spsc, Schema, 1024>;
    for (int round = 0; round <= 10; ++round) {
        for (bool persistent : {round % 2 == 0, round % 2 != 0}) {
            if (!lifetime_roundtrip<Reliable>(name, "fifo", round, persistent) ||
                !lifetime_roundtrip<Ordered>(name, "ordered", round, persistent) ||
                !concurrent_producers<salias::Mode::FifoMpsc, 2>(name, round, persistent) ||
                !concurrent_producers<salias::Mode::OrderedMpsc, 2>(name, round, persistent) ||
                !concurrent_producers<salias::Mode::FifoMpsc, 2, Workload::Poll>(name, round, persistent) ||
                !concurrent_producers<salias::Mode::OrderedMpsc, 2, Workload::Poll>(name, round, persistent) ||
                !concurrent_producers<salias::Mode::OrderedMpsc, 2, Workload::BatchPoll>(
                    name, round, persistent) ||
                !lifetime_roundtrip<Fixed>(name, "fixed", round, persistent) ||
                !lifetime_roundtrip<Latest>(name, "latest", round, persistent)) return false;
        }
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    const auto name = "salias-stress-" + std::to_string(::getpid());
    if (argc == 2 && std::string_view(argv[1]) == "--compare-lifetimes") {
        return compare_lifetimes(name) ? 0 : 1;
    }
    if (argc != 1) return 2;
    for (int round = 0; round <= 3; ++round) {
        if (!roundtrip(name, round) || !concurrent_producers<salias::Mode::FifoMpsc>(name, round) ||
            !concurrent_producers<salias::Mode::OrderedMpsc>(name, round) ||
            !copies<64, false>(name, round) || !copies<64, true>(name, round) ||
            !copies<256, false>(name, round) || !copies<256, true>(name, round) ||
            !copies<1024, false>(name, round) || !copies<1024, true>(name, round) ||
            !copies<64, false, true>(name, round) || !copies<64, true, true>(name, round) ||
            !ttl_and_registration(name, round) || !latest_stream<64>(name, round) ||
            !latest_stream<1024>(name, round) || !latest_raw(name, round)) {
            std::cerr << "Channel stress failed in round " << round << '\n';
            return 1;
        }
    }
}
