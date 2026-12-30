// Latest 使用独立布局，直接校验具名共享控制段的防误连、清理和覆盖行为。
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <thread>

#include "salias/latest_channel.hpp"
#include "ipc/shm_lifecycle.hpp"
#include "ipc/shm_util.hpp"

namespace {
using Raw = salias::LatestChannel<salias::LatestTopology::Spmc, salias::RawPayloadSchema, 16384>;
using salias::Error;

TEST(SharedLatestChannel, FailedPartialCreationOnlyRemovesOwnedNames) {
    const auto key = "latest-partial-" + std::to_string(getpid());
    const std::uint64_t forced_instance = 0x53414c5041525431ull ^ static_cast<std::uint64_t>(getpid());
    const auto data =
        salias::shm_detail::data_shm_name_for(salias::shm_detail::Family::Latest, forced_instance, 1);
    const auto storage =
        salias::shm_detail::data_shm_name_for(salias::shm_detail::Family::Latest, forced_instance, 0);
    int fd = salias::shm_detail::create_sized_shm(data, 16384);
    ASSERT_GE(fd, 0);
    close(fd);
    salias::shm_detail::set_next_instance_for_testing(forced_instance);
    auto failed = Raw::create(key);
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), Error::AlreadyExists);
    EXPECT_EQ(Raw::connect(key).error(), Error::NotFound);
    // Storage segment 0 created before failing at segment 1 must be rolled back.
    EXPECT_EQ(shm_open(storage.c_str(), O_RDONLY, 0), -1);
    // Pre-existing unowned segment 1 must remain intact.
    EXPECT_EQ(shm_unlink(data.c_str()), 0);
    EXPECT_TRUE(Raw::create(key));
}

TEST(SharedLatestChannel, CorruptControlFailsBeforeMappingLanes) {
    const auto key = "latest-control-" + std::to_string(getpid());
    const auto hash = salias::shm_detail::encode_hex16(salias::shm_detail::name_hash(key));
    auto owner = Raw::create(key).value();
    const auto control = "/sl-" + hash + "-c";
    int fd = shm_open(control.c_str(), O_RDWR, 0);
    ASSERT_GE(fd, 0);
    auto* ptr =
        static_cast<std::byte*>(mmap(nullptr, 128, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
    close(fd);
    ASSERT_NE(ptr, MAP_FAILED);
    ptr[8] ^= std::byte{1};
    EXPECT_EQ(Raw::connect(key).error(), Error::VersionMismatch);
    ptr[8] ^= std::byte{1};
    EXPECT_TRUE(Raw::connect(key));
    munmap(ptr, 128);
}

TEST(SharedLatestChannel, ConcurrentSeekCountsEachFrameExactlyOnce) {
    const auto key = "latest-seek-" + std::to_string(getpid());
    auto channel = Raw::create(key).value();
    auto reader = Raw::connect(key)->subscriber().value();
    constexpr std::uint64_t count = 100000;
    using Bytes = std::array<std::byte, sizeof(std::uint64_t)>;
    std::atomic<bool> done{};
    std::thread writer([&] {
      auto pub = channel.publisher().value();
      for (std::uint64_t i = 0; i < count; ++i) pub.send(std::bit_cast<Bytes>(i)).value();
      done.store(true, std::memory_order_release);
    });
    std::uint64_t received = 0;
    Bytes payload{};
    for (;;) {
        const bool last = done.load(std::memory_order_acquire);
        EXPECT_TRUE(reader.skip_to_latest());
        auto read = reader.try_recv_copy(payload);
        if (!read) {
            EXPECT_EQ(read.error(), Error::Lagged);
            continue;
        }
        if (*read) {
            EXPECT_EQ(std::bit_cast<std::uint64_t>(payload),
                      received + reader.skipped_messages() + reader.lagged_messages());
            ++received;
        } else if (last) {
            break;
        }
    }
    writer.join();
    EXPECT_EQ(received + reader.skipped_messages() + reader.lagged_messages(), count);
}
}  // namespace
