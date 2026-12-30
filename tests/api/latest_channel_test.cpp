#include <fcntl.h>
#include <gtest/gtest.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <mach/mach.h>
#include <mach/mach_vm.h>
#endif

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "salias/salias.hpp"
#include "ipc/shm_util.hpp"

namespace {
using salias::Error;
using salias::LatestChannel;
using salias::LatestTopology;
using salias::OpenMode;
using salias::RawPayloadSchema;
using Schema = salias::Schema<std::uint64_t, 21, 1>;
using Single = LatestChannel<LatestTopology::Spmc, Schema, 8>;
using Many = LatestChannel<LatestTopology::Mpmc, Schema, 8>;
using Raw = LatestChannel<LatestTopology::Spmc, RawPayloadSchema, 16384>;

std::string name() {
    static unsigned id = 0;
    return "latest-test-" + std::to_string(::getpid()) + "-" + std::to_string(++id);
}

bool read_only(const std::byte* ptr) {
#if defined(__APPLE__)
    mach_vm_address_t addr = reinterpret_cast<mach_vm_address_t>(ptr);
    mach_vm_size_t size = 0;
    vm_region_basic_info_data_64_t info{};
    mach_msg_type_number_t count = VM_REGION_BASIC_INFO_COUNT_64;
    mach_port_t object = MACH_PORT_NULL;
    const auto status = mach_vm_region(mach_task_self(), &addr, &size, VM_REGION_BASIC_INFO_64,
                                       reinterpret_cast<vm_region_info_t>(&info), &count, &object);
    if (object != MACH_PORT_NULL) mach_port_deallocate(mach_task_self(), object);
    return status == KERN_SUCCESS && addr <= reinterpret_cast<mach_vm_address_t>(ptr) &&
           info.protection == VM_PROT_READ;
#else
    std::ifstream maps("/proc/self/maps");
    const auto addr = reinterpret_cast<std::uintptr_t>(ptr);
    for (std::string line; std::getline(maps, line);) {
        unsigned long begin, end;
        char permissions[5]{};
        if (std::sscanf(line.c_str(), "%lx-%lx %4s", &begin, &end, permissions) == 3 && addr >= begin &&
            addr < end)
          return permissions[0] == 'r' && permissions[1] == '-';
    }
    return false;
#endif
}

TEST(LatestChannelTest, KernelEnforcesReadOnlyStorageIncludingBothAliases) {
    const auto key = name();
    auto owner = Raw::create(key).value();
    auto peer = Raw::connect(key).value();
    EXPECT_EQ(peer.publisher().error(), Error::BadConfig);
    const salias::detail::LatestLayout layout{salias::detail::kRawPayloadSchema, LatestTopology::Spmc,
        16384, 1, Raw::Ring::required_storage_size()};
    auto segment =
        salias::detail::LatestSharedSegment::open(key, layout, OpenMode::ReadOnly, {}).value();
    EXPECT_TRUE(segment->writable_storage().empty());
    EXPECT_TRUE(segment->writable_data().empty());
    EXPECT_TRUE(read_only(segment->storage().data()));
    EXPECT_TRUE(read_only(segment->data()[0].data()));
    EXPECT_TRUE(read_only(segment->data()[0].data() + 16384));
    const auto fixed_key = name();
    auto fixed = Single::create(fixed_key).value();
    auto fixed_segment = salias::detail::LatestSharedSegment::open(
                             fixed_key,
                             {salias::detail::schema_descriptor<Schema>(), LatestTopology::Spmc, 8, 1,
                              Single::Ring::required_storage_size()},
                             OpenMode::ReadOnly, {})
    .value();
    EXPECT_TRUE(read_only(fixed_segment->storage().data()));
}

template <LatestTopology Topology>
void check_topology() {
    using Channel = LatestChannel<Topology, Schema, 8>;
    const auto key = name();
    auto owner = Channel::create(key).value();
    auto peer = Channel::connect(key).value();
    const auto open = [](auto& channel) {
        if constexpr (Channel::producer_count() == 1)
          return channel.publisher();
        else
          return channel.publisher(0);
    };
    EXPECT_EQ(open(peer).error(), Error::BadConfig);
    std::vector<typename Channel::Subscriber> subs;
    for (int i = 0; i < 100; ++i) subs.push_back(peer.subscriber().value());
    auto writer = open(owner).value();
    auto remote = Channel::connect(key, OpenMode::ReadWrite).value();
    EXPECT_EQ(open(remote).error(), Error::NoPublisherSlots);
    for (std::uint64_t i = 0; i < 40; ++i) ASSERT_TRUE(writer.send(i));
    for (auto& sub : subs) {
        EXPECT_EQ(sub.try_recv_copy().error(), Error::Lagged);
        EXPECT_EQ(sub.lagged_messages(), 39u);
        EXPECT_EQ(sub.try_recv_copy().value().value(), 39u);
        EXPECT_FALSE(sub.try_recv_copy().value());
    }
    auto late = peer.subscriber().value();
    EXPECT_FALSE(late.try_recv_copy().value());
    ASSERT_TRUE(writer.send(std::uint64_t{40}));
    ASSERT_TRUE(writer.send(std::uint64_t{41}));
    ASSERT_EQ(late.skip_to_latest().value(), 1u);
    EXPECT_EQ(late.skipped_messages(), 1u);
    EXPECT_EQ(late.poll([](std::uint64_t value) noexcept { EXPECT_EQ(value, 41u); }), 1u);
}

TEST(LatestChannelTest, DynamicIndependentConsumersForEveryTopology) {
    check_topology<LatestTopology::Spsc>();
    check_topology<LatestTopology::Spmc>();
    check_topology<LatestTopology::Mpsc>();
    check_topology<LatestTopology::Mpmc>();
}

TEST(LatestChannelTest, ValidatesNameSchemaTopologyAndCapacity) {
    const auto key = name();
    EXPECT_EQ(Single::connect(key).error(), Error::NotFound);
    EXPECT_EQ(Single::create("bad/path").error(), Error::BadConfig);
    EXPECT_EQ(Single::create("").error(), Error::BadConfig);
    auto channel = Single::create(key).value();
    EXPECT_FALSE(Single::create(key));
    EXPECT_EQ(Single::connect(key, static_cast<OpenMode>(99)).error(), Error::BadConfig);
    EXPECT_EQ(Raw::connect(key).error(), Error::SchemaMismatch);
    using V2 = LatestChannel<LatestTopology::Spmc, salias::Schema<std::uint64_t, 21, 2>, 8>;
    using Other = LatestChannel<LatestTopology::Spmc, Schema, 16>;
    using Spsc = LatestChannel<LatestTopology::Spsc, Schema, 8>;
    EXPECT_EQ(V2::connect(key).error(), Error::SchemaMismatch);
    EXPECT_EQ(Other::connect(key).error(), Error::BadConfig);
    EXPECT_EQ(Spsc::connect(key).error(), Error::BadConfig);
    EXPECT_EQ(Many::connect(key).error(), Error::BadConfig);
    EXPECT_TRUE(Single::connect(key));
}

TEST(LatestChannelTest, ClaimsSurviveMoveAndPublisherHandoff) {
    const auto key = name();
    auto channel = Many::create(key).value();
    auto sub = channel.subscriber().value();
    auto other = channel.publisher(1).value();
    EXPECT_EQ(channel.publisher(2).error(), Error::BadConfig);
    EXPECT_EQ(sub.skip_to_latest(2).error(), Error::BadConfig);
    {
        auto pub = channel.publisher(0).value();
        auto claim = pub.try_claim().value();
        std::uint64_t value = 33;
        std::memcpy(claim.payload().data(), &value, sizeof(value));
        EXPECT_FALSE(pub.send(value));
        EXPECT_FALSE(sub.try_recv_copy().value());
        EXPECT_FALSE(other.commit(std::move(claim)));
        auto moved = std::move(pub);
        EXPECT_FALSE(pub.send(value));
        ASSERT_TRUE(moved.commit(std::move(claim)));
        EXPECT_TRUE(claim.payload().empty());
        EXPECT_FALSE(moved.commit(std::move(claim)));
        EXPECT_TRUE(moved.try_claim());
        EXPECT_TRUE(moved.send(++value));
    }
    auto remote = Many::connect(key, OpenMode::ReadWrite).value();
    auto writer = remote.publisher(0).value();
    EXPECT_TRUE(writer.try_publish([](std::span<std::byte> bytes) noexcept {
      const std::uint64_t value = 35;
      std::memcpy(bytes.data(), &value, sizeof(value));
    }));
    EXPECT_TRUE(other.send(std::uint64_t{55}));
    EXPECT_EQ(sub.skip_to_latest(0).value(), 2u);
    EXPECT_EQ(sub.skip_to_latest().value(), 0u);
    EXPECT_EQ(sub.try_recv_copy().value().value(), 35u);
    EXPECT_EQ(sub.try_recv_copy().value().value(), 55u);
}

TEST(LatestChannelTest, RemotePublisherAndIndependentForkedReader) {
    const auto key = name();
    auto owner = Many::create(key).value();
    auto first = owner.subscriber().value();
    auto local = owner.publisher(0).value();
    int ready[2], sent[2];
    ASSERT_EQ(pipe(ready), 0);
    ASSERT_EQ(pipe(sent), 0);
    const auto child = fork();
    ASSERT_GE(child, 0);
    if (!child) {
        close(ready[0]);
        close(sent[1]);
        auto read = Many::connect(key);
        auto write = Many::connect(key, OpenMode::ReadWrite);
        if (!read || !write || read->publisher(1)) _exit(1);
        auto sub = read->subscriber().value();
        {
            auto writer = write->publisher(1).value();
            if (!writer.send(std::uint64_t{72})) _exit(2);
        }
        char byte = 1;
        if (::write(ready[1], &byte, 1) != 1 || ::read(sent[0], &byte, 1) != 1) _exit(3);
        if (sub.try_recv_copy().value() != 71 || sub.try_recv_copy().value() != 72) _exit(4);
        _exit(0);
    }
    close(ready[1]);
    close(sent[0]);
    char byte;
    const auto received = read(ready[0], &byte, 1);
    if (received == 1) {
        EXPECT_TRUE(local.send(std::uint64_t{71}));
        EXPECT_EQ(write(sent[1], &byte, 1), 1);
    }
    close(ready[0]);
    close(sent[1]);
    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    EXPECT_EQ(first.try_recv_copy().value(), 71u);
    EXPECT_EQ(first.try_recv_copy().value(), 72u);
    EXPECT_TRUE(owner.publisher(1));
}

TEST(LatestChannelTest, EndpointKeepsMappingAliveAndLateCleanupAllowsRecreation) {
    auto key = name();
    auto writer = Single::create(key)->publisher().value();
    auto reader = Single::connect(key)->subscriber().value();
    ASSERT_TRUE(writer.send(std::uint64_t{42}));
    writer = Single::create(name())->publisher().value();
    EXPECT_EQ(Single::connect(key).error(), Error::NotFound);
    auto next = Single::create(key).value();
    EXPECT_EQ(reader.try_recv_copy().value(), 42u);
    EXPECT_FALSE(next.subscriber()->try_recv_copy().value());
}

struct LargeFrame300K {
    std::uint64_t seq;
    std::array<std::byte, 300 * 1024 - 16> body;
    std::uint64_t tail;
};
using LargeSchema = salias::Schema<LargeFrame300K, 9101, 1>;
using LargeMany = LatestChannel<LatestTopology::Mpmc, LargeSchema, 4, 2>;

struct WorkerArgs {
    std::string key;
    bool ok = false;
};

void* large_pod_worker(void* arg) {
    auto* ctx = static_cast<WorkerArgs*>(arg);
    auto ch = LargeMany::connect(ctx->key, OpenMode::ReadWrite);
    if (!ch) return nullptr;
    auto pub = ch->publisher(0);
    auto sub = ch->subscriber();
    if (!pub || !sub) return nullptr;
    auto claim = pub->try_claim();
    if (!claim || claim->payload().size() != sizeof(LargeFrame300K)) return nullptr;
    std::memset(claim->payload().data(), 0x5A, claim->payload().size());
    const std::uint64_t tag = 0x123456789ABCDEF0ull;
    std::memcpy(claim->payload().data(), &tag, sizeof(tag));
    std::memcpy(claim->payload().data() + offsetof(LargeFrame300K, tail), &tag, sizeof(tag));
    if (!pub->commit(std::move(*claim))) return nullptr;

    std::size_t got = sub->poll([&](const LargeFrame300K& frame) noexcept {
      if (frame.seq == tag && frame.tail == tag && frame.body[150000] == std::byte{0x5A}) {
        ctx->ok = true;
        }
    });
    if (got != 1) ctx->ok = false;
    return nullptr;
}

TEST(LatestChannelTest, LargePodWorksOn512KiBWorkerThreadStack) {
    const auto key = name();
    auto owner = LargeMany::create(key).value();
    EXPECT_LE(sizeof(LargeMany::Ring::Producer), 128u);

    WorkerArgs args{key, false};
    pthread_attr_t attr;
    ASSERT_EQ(pthread_attr_init(&attr), 0);
    ASSERT_EQ(pthread_attr_setstacksize(&attr, 512 * 1024), 0);
    pthread_t thread{};
    ASSERT_EQ(pthread_create(&thread, &attr, &large_pod_worker, &args), 0);
    pthread_attr_destroy(&attr);
    ASSERT_EQ(pthread_join(thread, nullptr), 0);
    EXPECT_TRUE(args.ok);
}

TEST(LatestChannelTest, ConnectSurvivesZeroLengthControlTruncateWindowAndBadCreateLeavesNoShm) {
    using TinyInvalidRaw = LatestChannel<LatestTopology::Spmc, RawPayloadSchema, 64>;
    const auto bad_key = name();
    EXPECT_EQ(TinyInvalidRaw::create(bad_key).error(), Error::BadConfig);
    const auto bad_ctrl =
        "/sl-" + salias::shm_detail::encode_hex16(salias::shm_detail::name_hash(bad_key)) + "-c";
    EXPECT_LT(::shm_open(bad_ctrl.c_str(), O_RDONLY, 0), 0);

    // 模拟创建端刚完成 shm_open 但尚未 ftruncate 的 0 字节窗口。
    const auto race_key = name();
    const auto race_ctrl =
        "/sl-" + salias::shm_detail::encode_hex16(salias::shm_detail::name_hash(race_key)) + "-c";
    int fd = ::shm_open(race_ctrl.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    ASSERT_GE(fd, 0);
    // 若创建端在 ftruncate 前死亡，连接端应返回 NotFound，而非误报 VersionMismatch。
    EXPECT_EQ(Single::connect(race_key).error(), Error::NotFound);
    ::close(fd);
    ::shm_unlink(race_ctrl.c_str());
}

TEST(LatestChannelTest, ReliableLowLatencySubscriberMoveClearsFastPollState) {
    salias::Config config;
    config.name = name();
    config.capacity = 16384;
    config.profile = salias::Profile::LowLatency;
    auto ch = salias::Channel<salias::Mode::FifoSpsc>::create(config).value();
    auto pub = ch.publisher().value();
    auto sub1 = ch.subscriber().value();
    auto sub2 = std::move(sub1);
    // 被移出的端点调用 poll 应安全返回 0，即使新端点随后析构解除映射也不悬垂。
    EXPECT_EQ(sub1.poll([](const salias::Message&) noexcept {}), 0u);
    const std::array<std::byte, 8> msg{std::byte{9}};
    ASSERT_TRUE(pub.send(msg));
    std::size_t count = 0;
    EXPECT_EQ(sub2.poll([&](const salias::Message& m) noexcept {
      if (!m.payload.empty() && m.payload.front() == std::byte{9}) ++count;
    }), 1u);
    EXPECT_EQ(count, 1u);
    { auto drop = std::move(sub2); }
    EXPECT_EQ(sub1.poll([](const salias::Message&) noexcept {}), 0u);
    EXPECT_EQ(sub2.poll([](const salias::Message&) noexcept {}), 0u);
}
}  // namespace
