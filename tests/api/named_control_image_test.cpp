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

#include "core/channel/shared_hybrid_mpsc.hpp"
#include "core/platform/asymmetric_fence.hpp"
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
  write_field(expected, 4, std::uint32_t{16});
  write_field(expected, 8, static_cast<std::uint32_t>(Mode));
  write_field(expected, 12, std::uint32_t{0});  // Ordinary POSIX shm backend.
  write_field(expected, 16, static_cast<std::uint64_t>(config.capacity));
  write_field(expected, 24, std::uint64_t{0});  // Variable-size raw payload.
  write_field(expected, 32, std::uint32_t{1});  // Published ready flag.
  const auto window = config.publication_window != 0 ? config.publication_window :
      config.profile == salias::Profile::LowLatency ? std::min<std::size_t>(8192, config.capacity - 8)
                                                    : config.capacity;
  write_field(expected, 48, static_cast<std::uint64_t>(window));
  write_field(expected, 56, std::uint32_t{0});  // Watermark only applies to Latest.
  write_field(expected, 64, static_cast<std::uint64_t>(config.publication_window_messages));
  write_field(expected, 88, std::uint64_t{0});  // Raw schema id.
  write_field(expected, 96, std::uint32_t{0});  // Raw schema version.
  write_field(expected, 100, std::uint32_t{0});  // No typed schema.
  write_field(expected, 104,
              static_cast<std::uint8_t>(salias::platform::fence::select_channel_protocol()));
  write_field(expected, 105, static_cast<std::uint8_t>(config.profile));
  write_field(expected, 512, config.num_producers);
  write_field(expected, 768, config.num_consumers);

  constexpr std::uint64_t kUnbounded = std::numeric_limits<std::uint64_t>::max();
  for (std::size_t consumer = 0; consumer < 8; ++consumer) {
    write_field(expected, 896 + consumer * 64 + 12,
                salias::channel::consumer_registration::kReliablePolicy);
  }
  for (std::size_t producer = 0; producer < 16; ++producer) {
    const std::size_t slot = 1920 + producer * 768;
    write_field(expected, slot + 40, kUnbounded);
    for (std::size_t consumer = 0; consumer < 8; ++consumer) {
      write_field(expected, slot + 256 + consumer * 64 + 32, kUnbounded);
    }
  }

  const auto name = control_name(config.name);
  const int descriptor = ::shm_open(name.c_str(), O_RDONLY, 0);
  ASSERT_GE(descriptor, 0) << name;
  void* mapping = ::mmap(nullptr, kControlSize, PROT_READ, MAP_SHARED, descriptor, 0);
  EXPECT_EQ(::close(descriptor), 0);
  ASSERT_NE(mapping, MAP_FAILED);
  ControlImage actual;
  std::memcpy(actual.data(), mapping, actual.size());
  EXPECT_EQ(::munmap(mapping, kControlSize), 0);

  for (std::size_t offset = 0; offset < actual.size(); ++offset) {
    ASSERT_EQ(std::to_integer<unsigned int>(actual[offset]),
              std::to_integer<unsigned int>(expected[offset]))
        << "control segment " << name << ", offset " << offset;
  }
}

TEST(NamedControlImageTest, FifoMpscStartsWithV16Defaults) {
  expect_control_image<salias::Mode::FifoMpsc>(salias::Config{
      .name = "named-image-mpsc-" + std::to_string(::getpid()),
      .capacity = 4096,
      .publication_window = 4096,
      .publication_window_messages = 32,
  });
}

TEST(NamedControlImageTest, FifoMpmcStartsWithV16Defaults) {
  expect_control_image<salias::Mode::FifoMpmc>(salias::Config{
      .name = "named-image-mpmc-" + std::to_string(::getpid()),
      .capacity = 8192,
      .num_producers = 2,
      .num_consumers = 3,
  });
}

}  // namespace

TEST(NamedControlImageTest, LowLatencyStoresTheResolvedWindowAndProtocol) {
  expect_control_image<salias::Mode::OrderedMpsc>(salias::Config{
      .name = "named-image-low-" + std::to_string(::getpid()),
      .capacity = 4096,
      .profile = salias::Profile::LowLatency,
  });
}
