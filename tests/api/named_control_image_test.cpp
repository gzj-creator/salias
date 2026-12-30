#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>

#include "ipc/shared_hybrid_mpsc.hpp"
#include "ipc/asymmetric_fence.hpp"
#include "ipc/shm_lifecycle.hpp"
#include "salias/channel.hpp"

namespace {

constexpr std::size_t kControlSize = 16 * 1024;
using ControlImage = std::array<std::byte, kControlSize>;

std::string control_name(std::string_view name) {
    std::uint64_t hash = 14695981039346656037ull;
    for (const unsigned char byte : name) {
        hash = (hash ^ byte) * 1099511628211ull;
    }
    std::array<char, 17> encoded{};
    std::snprintf(encoded.data(), encoded.size(), "%016" PRIx64, hash);
    return "/salias-" + std::string(encoded.data()) + "-c";
}

template <class T>
void write_field(ControlImage& image, std::size_t offset, T value) {
    std::memcpy(image.data() + offset, &value, sizeof(value));
}

template <salias::Mode Mode>
void expect_control_image(salias::Config config) {
    const auto owner = salias::Channel<Mode>::create(config);
    ASSERT_TRUE(owner);

    ControlImage expected{};
    // create writes these fields after value-initializing the control segment.
    write_field(expected, 0, std::uint32_t{0x53414C43});
    write_field(expected, 4, std::uint32_t{18});
    write_field(expected, 8, static_cast<std::uint32_t>(Mode));
    write_field(expected, 12, std::uint32_t{0});  // Ordinary POSIX shm backend.
    write_field(expected, 16, static_cast<std::uint64_t>(config.capacity));
    write_field(expected, 24, std::uint64_t{0});  // Variable-size raw payload.
    write_field(expected, 32, std::uint32_t{1});  // Published ready flag.
    const auto window = config.publication_window != 0 ? config.publication_window :
        config.profile == salias::Profile::LowLatency ? std::min<std::size_t>(256 * 1024, config.capacity - 8)
                                                      : config.capacity;
    write_field(expected, 48, static_cast<std::uint64_t>(window));
    write_field(expected, 56, config.num_consumers);
    write_field(expected, 64, static_cast<std::uint64_t>(config.publication_window_messages));
    write_field(expected, 88, std::uint64_t{0});  // Raw schema id.
    write_field(expected, 96, std::uint32_t{0});  // Raw schema version.
    write_field(expected, 100, std::uint32_t{0});  // No typed schema.
    write_field(expected, 104,
                static_cast<std::uint8_t>(salias::platform::fence::select_channel_protocol()));
    write_field(expected, 105, static_cast<std::uint8_t>(config.profile));
    write_field(expected, 512, config.num_producers);
    write_field(expected, 640, config.num_consumers);

    const auto name = control_name(config.name);
    const int descriptor = ::shm_open(name.c_str(), O_RDONLY, 0);
    ASSERT_GE(descriptor, 0) << name;
    void* mapping = ::mmap(nullptr, kControlSize, PROT_READ, MAP_SHARED, descriptor, 0);
    EXPECT_EQ(::close(descriptor), 0);
    ASSERT_NE(mapping, MAP_FAILED);
    ControlImage actual;
    std::memcpy(actual.data(), mapping, actual.size());
    EXPECT_EQ(::munmap(mapping, kControlSize), 0);

    salias::shm_detail::Identity actual_id{};
    std::memcpy(&actual_id, actual.data() + salias::shm_detail::kIdentityOffset, sizeof(actual_id));
    EXPECT_NE(actual_id.instance, 0u);
    EXPECT_EQ(actual_id.pid, static_cast<std::uint32_t>(::getpid()));
    EXPECT_EQ(actual_id.uid, static_cast<std::uint32_t>(::geteuid()));
    EXPECT_EQ(actual_id.start, salias::shm_detail::process_start_token(actual_id.pid));
    EXPECT_EQ(actual_id.pid_namespace, salias::shm_detail::current_pid_namespace());
    EXPECT_EQ(actual_id.name_hash, salias::shm_detail::name_hash(config.name));
    EXPECT_EQ(actual_id.directory_device, 0u);
    EXPECT_EQ(actual_id.directory_inode, 0u);
    EXPECT_EQ(actual_id.lanes, config.num_producers);
    EXPECT_EQ(actual_id.flags, 0u);
    EXPECT_EQ(actual_id.family, salias::shm_detail::Family::Reliable);
    EXPECT_EQ(actual_id.raw, 0u);
    write_field(expected, salias::shm_detail::kIdentityOffset, actual_id);

    for (std::size_t offset = 0; offset < actual.size(); ++offset) {
        ASSERT_EQ(std::to_integer<unsigned int>(actual[offset]),
                  std::to_integer<unsigned int>(expected[offset]))
            << "control segment " << name << ", offset " << offset;
    }
}

TEST(NamedControlImageTest, FifoMpscStartsWithV18Defaults) {
    expect_control_image<salias::Mode::FifoMpsc>(salias::Config{
        .name = "named-image-mpsc-" + std::to_string(::getpid()),
        .capacity = 16384,
        .publication_window = 4096,
        .publication_window_messages = 32,
    });
}

TEST(NamedControlImageTest, FifoMpmcStartsWithV18Defaults) {
    expect_control_image<salias::Mode::FifoMpmc>(salias::Config{
        .name = "named-image-mpmc-" + std::to_string(::getpid()),
        .capacity = 32768,
        .num_producers = 2,
        .num_consumers = 3,
    });
}

}  // namespace

TEST(NamedControlImageTest, LowLatencyStoresTheResolvedWindowAndProtocol) {
    expect_control_image<salias::Mode::OrderedMpsc>(salias::Config{
        .name = "named-image-low-" + std::to_string(::getpid()),
        .capacity = 16384,
        .profile = salias::Profile::LowLatency,
    });
}
