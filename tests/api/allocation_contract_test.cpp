#include <unistd.h>

#include <array>
#include <atomic>
#include <optional>
#include <span>
#include <utility>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include "salias/salias.hpp"
#include <string>

namespace {

std::atomic<bool> fail_next_allocation = false;
std::atomic<std::int64_t> allocations_before_failure = -1;
std::atomic<std::uint64_t> allocation_count = 0;

using Latest = salias::LatestChannel<salias::LatestTopology::Mpmc, salias::RawPayloadSchema, 16384>;
struct TypedPayload {
    std::uint64_t id = 0;
    std::uint32_t sequence = 0;
};

// 先留出缺口，交错提交足够多的区间，让发布者不能依赖小型预分配表。
bool allocation_free_commits(salias::Config config) {
    using Channel = salias::Channel<salias::Mode::OrderedMpsc>;
    using Claim = salias::PublishClaim<salias::Mode::OrderedMpsc>;
    auto channel = Channel::create(config).value();
    auto pub = channel.publisher().value();
    auto sub = channel.subscriber().value();
    const std::array<std::byte, 5> body{};
    const std::array<std::span<const std::byte>, 2> batch{body, body};
    const auto before = allocation_count.load(std::memory_order_relaxed);
    std::array<std::optional<Claim>, 128> claims;
    for (auto& claim : claims) {
        auto result = pub.try_claim(0);
        if (!result) {
            return false;
        }
        claim.emplace(std::move(*result));
        if (pub.send_batch(batch).value_or(0) != 2) {
            return false;
        }
    }
    for (std::size_t i = 1; i < claims.size(); i += 2) {
        if (!pub.commit(std::move(*claims[i]))) return false;
    }
    if (sub.try_recv()) {
        return false;
    }
    for (std::size_t i = 0; i < claims.size(); i += 2) {
        if (!pub.commit(std::move(*claims[i]))) return false;
    }
    std::size_t seen = 0;
    bool valid = true;
    sub.template poll<7, 512>([&](const salias::Message& msg) noexcept {
      valid = valid && msg.sequence == seen && msg.payload.size() == (seen % 3 ? body.size() : 0);
      ++seen;
    });
    return valid && seen == 3 * claims.size() && allocation_count.load(std::memory_order_relaxed) == before;
}

class FailureInjection {
public:
    explicit FailureInjection(std::int64_t budget) noexcept {
        allocations_before_failure.store(budget, std::memory_order_relaxed);
    }
    ~FailureInjection() { allocations_before_failure.store(-1, std::memory_order_relaxed); }
};

// Fail each allocation in turn, including vector construction inside the shared engine.
template <class Channel>
bool check_create_allocations(const auto& config) {
    static_assert(noexcept(Channel::create(config)));
    for (std::int64_t budget = 0; budget < 128; ++budget) {
        bool succeeded = false;
        {
            FailureInjection injection(budget);
            auto channel = Channel::create(config);
            succeeded = channel.has_value();
            if (!channel && channel.error() != salias::Error::OutOfMemory) {
                return false;
            }
        }
        {
            auto recreated = Channel::create(config);
            if (!recreated) {
                return false;
            }
        }
        if (succeeded) {
            return true;
        }
    }
    return false;
}

template <class Channel>
bool check_connect_allocations(const auto& config) {
    const std::string_view name = [&]() -> std::string_view {
        if constexpr (requires { config.name; }) return config.name;
        else return config;
    }();
    static_assert(noexcept(Channel::connect(name)));
    auto owner = Channel::create(config);
    if (!owner) {
        return false;
    }
    for (std::int64_t budget = 0; budget < 128; ++budget) {
        FailureInjection injection(budget);
        auto channel = Channel::connect(name);
        if (channel) {
            return true;
        }
        if (channel.error() != salias::Error::OutOfMemory) {
            return false;
        }
    }
    return false;
}

template <class Channel>
bool check_subscriber_allocations(const salias::Config& config) {
    for (std::int64_t budget = 0; budget < 32; ++budget) {
        auto channel = Channel::create(config);
        if (!channel) {
            return false;
        }
        {
            FailureInjection injection(budget);
            auto subscriber = channel->subscriber();
            if (subscriber) return !subscriber->try_recv();
            if (subscriber.error() != salias::Error::OutOfMemory) return false;
        }
        {
            auto retry = channel->subscriber();
            if (!retry || channel->connected_consumer_count() != 1) return false;
        }
        if (channel->connected_consumer_count() != 0) return false;
    }
    return false;
}

}  // namespace

void* operator new(std::size_t size) {
    allocation_count.fetch_add(1, std::memory_order_relaxed);
    if (fail_next_allocation.exchange(false, std::memory_order_relaxed)) {
        return std::allocator<std::uint64_t>{}.allocate(std::numeric_limits<std::size_t>::max());
    }
    if (allocations_before_failure.load(std::memory_order_relaxed) >= 0 &&
        allocations_before_failure.fetch_sub(1, std::memory_order_relaxed) == 0) {
        return std::allocator<std::uint64_t>{}.allocate(std::numeric_limits<std::size_t>::max());
    }
    if (void* memory = std::malloc(size)) {
        return memory;
    }
    return std::allocator<std::uint64_t>{}.allocate(std::numeric_limits<std::size_t>::max());
}

void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t) noexcept { std::free(memory); }

int main() {
    // 持久通道接管时可分配端点状态，收发、零拷贝提交和批量读取均不分配。
    {
        using Schema = salias::Schema<std::uint64_t, 423, 1>;
        using Reliable = salias::Channel<salias::Mode::FifoSpsc, Schema>;
        using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Schema, 8>;
        using Recent = salias::LatestChannel<salias::LatestTopology::Spsc, Schema, 8>;
        const auto name = "alloc-persistent-" + std::to_string(::getpid());
        constexpr salias::ShmOptions options{.lifetime = salias::ShmLifetime::Persistent};
        auto check = [&]<class Channel>(salias::Result<Channel> opened) {
            if (!opened) return false;
            auto pub = opened->publisher().value();
            auto sub = opened->subscriber().value();
            const auto before = allocation_count.load(std::memory_order_relaxed);
            std::uint64_t expected = 0;
            bool valid = true;
            for (std::uint64_t i = 0; i < 8192; i += 2) {
                if (!pub.send(i)) return false;
                auto claim = pub.try_claim();
                const auto next = i + 1;
                if (!claim) return false;
                std::memcpy(claim->payload().data(), &next, sizeof(next));
                if (!pub.commit(std::move(*claim))) return false;
                if (sub.poll([&](const std::uint64_t& v) noexcept { valid &= v == expected++; }) != 2) {
                    return false;
                }
            }
            const auto after = allocation_count.load(std::memory_order_relaxed);
            return Channel::unlink(name) && valid && before == after;
        };
        if (!check(Reliable::open_or_create({.name = name, .shm_options = options}))) return 40;
        if (!check(Fixed::open_or_create(name, salias::HugePage::None, options))) return 41;
        if (!check(Recent::open_or_create(name, salias::HugePage::None, options))) return 42;
    }

    // 固定端点直接持有本地游标，打开端点、预留、提交和接收都无需额外分配。
    {
        using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc,
                                            salias::Schema<std::uint64_t, 423, 1>, 8>;
        auto channel = Fixed::create("alloc-fixed-" + std::to_string(::getpid())).value();
        const auto before = allocation_count.load(std::memory_order_relaxed);
        auto pub = channel.publisher().value();
        auto result = channel.subscriber();
        if (!result || !pub.send(std::uint64_t{42})) return 23;
        auto sub = std::move(*result);
        if (result->try_recv_copy().error() != salias::Error::BadConfig) return 24;
        auto claim = pub.try_claim();
        if (!claim || claim->payload().size() != sizeof(std::uint64_t)) return 26;
        std::uint64_t next = 43;
        std::memcpy(claim->payload().data(), &next, sizeof(next));
        if (!pub.commit(std::move(*claim))) return 27;
        std::uint64_t received = 0;
        if (sub.poll([&](const std::uint64_t& v) noexcept { received += v; }) != 2 ||
            received != 85 || allocation_count.load(std::memory_order_relaxed) != before) return 25;
    }

    salias::Config create_failure_config;
    create_failure_config.name = std::string(100, 'a') + std::to_string(::getpid());

    fail_next_allocation.store(true, std::memory_order_relaxed);
    auto failed_create = salias::Channel<salias::Mode::FifoMpsc>::create(create_failure_config);
    fail_next_allocation.store(false, std::memory_order_relaxed);

    if (failed_create || failed_create.error() != salias::Error::OutOfMemory) {
        return 1;
    }

    static_assert(noexcept(Latest::create(create_failure_config.name)));
    fail_next_allocation.store(true, std::memory_order_relaxed);
    auto failed_latest = Latest::create(create_failure_config.name);
    fail_next_allocation.store(false, std::memory_order_relaxed);
    if (failed_latest || failed_latest.error() != salias::Error::OutOfMemory) {
        return 4;
    }

    {
        using UdpCh =
            salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Udp>;
        salias::UdpConfig udp_cfg{};
        udp_cfg.channel_id = 1;
        udp_cfg.local = salias::EndpointAddress{"127.0.0.1", 0};
        udp_cfg.peer = salias::EndpointAddress{"127.0.0.1", 59999};
        udp_cfg.share_socket = false;
        if (!check_create_allocations<UdpCh>(udp_cfg)) {
            return 44;
        }
        using BothCh =
            salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema, salias::Transport::Both>;
        salias::BothConfig both_cfg{};
        both_cfg.shm.name = "alloc-both-" + std::to_string(::getpid());
        both_cfg.shm.capacity = 1u << 20;
        both_cfg.udp = udp_cfg;
        both_cfg.drive_mode = salias::BothDriveMode::Inline;
        if (!check_create_allocations<BothCh>(both_cfg)) {
            return 45;
        }

        // SharedUdpMux 同端口收发双工热路径必须严格零堆分配
        {
            salias::UdpConfig rcfg1{};
            rcfg1.channel_id = 7701;
            rcfg1.local = salias::EndpointAddress{"127.0.0.1", 0};
            rcfg1.profile = salias::Profile::LowLatency;
            rcfg1.share_socket = true;
            auto rch1 = UdpCh::create(rcfg1);
            if (!rch1) return 46;
            const auto shared_ep = rch1->local_endpoint();
            auto sub1 = rch1->subscriber();
            if (!sub1) return 47;

            salias::UdpConfig tcfg1 = rcfg1;
            tcfg1.local = shared_ep;
            tcfg1.peer = shared_ep;
            auto tch1 = UdpCh::connect(tcfg1);
            if (!tch1) return 48;
            auto pub1 = tch1->publisher();
            if (!pub1) return 49;

            // 完成握手后再测稳态热路径零分配
            for (int i = 0; i < 100 && !pub1->wait_ready(std::chrono::milliseconds{0}); ++i) {
                (void)pub1->progress();
                (void)sub1->progress();
            }
            const std::array<std::byte, 32> body{};
            const auto before = allocation_count.load(std::memory_order_relaxed);
            std::size_t got = 0;
            for (int i = 0; i < 64; ++i) {
                if (!pub1->send(body)) return 50;
                (void)pub1->progress();
                got += sub1->poll<16>([](const salias::Message&) noexcept {});
            }
            for (int i = 0; i < 64 && got < 64; ++i) {
                (void)pub1->progress();
                got += sub1->poll<16>([](const salias::Message&) noexcept {});
            }
            const auto after = allocation_count.load(std::memory_order_relaxed);
            if (got != 64 || after != before) return 51;
        }
    }

    // 使用存活通道，保证 connect 会分配端点状态，即使字符串分配由系统库接管。
    const auto owner = salias::Channel<salias::Mode::FifoMpsc>::create(create_failure_config);
    auto latest_owner = Latest::create(create_failure_config.name);
    if (!owner || !latest_owner) return 28;
    const auto& connect_name = create_failure_config.name;
    {
        FailureInjection failure(0);
        auto publisher = latest_owner->publisher(0);
        if (publisher || publisher.error() != salias::Error::OutOfMemory) return 29;
    }
    {
        auto publisher = latest_owner->publisher(0);
        if (!publisher) return 30;
        std::array<std::byte, 64> sample{};
        FailureInjection failure(0);
        auto subscriber = latest_owner->subscriber();
        if (!subscriber || !publisher->send({}) || subscriber->try_recv_copy({}).value() != 0) return 31;
        auto claim = publisher->try_claim(sample.size());
        if (!claim || claim->payload().size() != sample.size() || !publisher->commit(std::move(*claim)))
          return 32;
        if (subscriber->try_recv_copy(sample).value() != sample.size()) return 33;
        auto published = publisher->try_publish(128, [](std::span<std::byte> buf) noexcept {
          buf.front() = std::byte{0x7f};
        });
        std::array<std::byte, 128> out{};
        if (!published || subscriber->try_recv_copy(out).value() != out.size() ||
            out.front() != std::byte{0x7f})
        return 34;
    }

    fail_next_allocation.store(true, std::memory_order_relaxed);
    auto failed_connect = salias::Channel<salias::Mode::FifoMpsc>::connect(connect_name);
    fail_next_allocation.store(false, std::memory_order_relaxed);

    if (failed_connect || failed_connect.error() != salias::Error::OutOfMemory) {
        return 3;
    }

    fail_next_allocation.store(true, std::memory_order_relaxed);
    auto failed_latest_connect = Latest::connect(connect_name);
    fail_next_allocation.store(false, std::memory_order_relaxed);
    if (failed_latest_connect || failed_latest_connect.error() != salias::Error::OutOfMemory) {
        return 6;
    }

    create_failure_config.capacity = 16384;
    create_failure_config.num_producers = 2;
    create_failure_config.name = "allocations-" + std::to_string(::getpid()) + std::string(64, 'c');
    if (!check_create_allocations<salias::Channel<salias::Mode::FifoMpsc>>(create_failure_config) ||
        !check_create_allocations<salias::Channel<salias::Mode::FifoMpmc>>(create_failure_config) ||
        !check_create_allocations<salias::Channel<salias::Mode::OrderedMpsc>>(
            create_failure_config) ||
        !check_create_allocations<salias::Channel<salias::Mode::OrderedMpmc>>(
            create_failure_config) ||
        !check_create_allocations<Latest>(create_failure_config.name)) {
        return 7;
    }
    if (!check_connect_allocations<salias::Channel<salias::Mode::FifoMpsc>>(create_failure_config) ||
        !check_connect_allocations<salias::Channel<salias::Mode::FifoMpmc>>(create_failure_config) ||
        !check_connect_allocations<salias::Channel<salias::Mode::OrderedMpsc>>(
            create_failure_config) ||
        !check_connect_allocations<salias::Channel<salias::Mode::OrderedMpmc>>(
            create_failure_config) ||
        !check_connect_allocations<Latest>(create_failure_config.name)) {
        return 9;
    }
    if (!check_subscriber_allocations<salias::Channel<salias::Mode::FifoMpsc>>(
            create_failure_config) ||
        !check_subscriber_allocations<salias::Channel<salias::Mode::FifoMpmc>>(
            create_failure_config) ||
        !check_subscriber_allocations<salias::Channel<salias::Mode::OrderedMpsc>>(
            create_failure_config) ||
        !check_subscriber_allocations<salias::Channel<salias::Mode::OrderedMpmc>>(
            create_failure_config)) {
        return 8;
    }

    salias::Config typed_config;
    typed_config.name = "allocations-typed-" + std::to_string(::getpid());
    typed_config.capacity = 16384;
    auto typed_channel = salias::Channel<salias::Mode::FifoMpsc>::create(typed_config);
    if (!typed_channel) {
        return 14;
    }
    auto typed_publisher = typed_channel->publisher().value();
    auto typed_subscriber = typed_channel->subscriber().value();
    allocation_count.store(0, std::memory_order_relaxed);
    for (std::uint32_t sequence = 0; sequence < 1000; ++sequence) {
        const TypedPayload typed_payload{.id = 3, .sequence = sequence};
        if (!typed_publisher.send(typed_payload)) {
            return 15;
        }
        auto typed_received = typed_subscriber.try_recv_copy<TypedPayload>();
        if (!typed_received || !*typed_received || (**typed_received).id != typed_payload.id ||
            (**typed_received).sequence != typed_payload.sequence) {
            return 16;
        }
    }
    if (allocation_count.load(std::memory_order_relaxed) != 0) {
        return 17;
    }

    for (auto profile : {salias::Profile::Throughput, salias::Profile::LowLatency}) {
        salias::Config cfg{.name = "allocations-order-" + std::to_string(::getpid()), .profile = profile};
        if (!allocation_free_commits(cfg)) return 18;
        {
            auto persistent = cfg;
            persistent.num_producers = 2;
            persistent.shm_options.lifetime = salias::ShmLifetime::Persistent;
            const bool valid = allocation_free_commits(persistent);
            if (!salias::Channel<salias::Mode::OrderedMpsc>::unlink(cfg.name) || !valid) return 43;
        }
        auto owner = salias::Channel<salias::Mode::FifoMpsc>::create(cfg).value();
        {
            FailureInjection failure(0);
            auto pub = owner.publisher();
            if (pub || pub.error() != salias::Error::OutOfMemory) return 19;
        }
        auto pub = owner.publisher().value();
        auto sub = owner.subscriber().value();
        auto ignore = [](const salias::Message&) noexcept {};
        const auto before = allocation_count.load(std::memory_order_relaxed);
        for (unsigned i = 0; i < 65536; ++i) {
            if (!pub.try_publish(1, [](std::span<std::byte> out) noexcept { out[0] = std::byte{42}; }) ||
                sub.poll(ignore) != 1 || sub.poll<8, 64>(ignore) != 0) return 21;
        }
        if (allocation_count.load(std::memory_order_relaxed) != before) return 22;
    }
}
