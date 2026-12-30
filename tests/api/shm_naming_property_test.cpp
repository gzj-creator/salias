#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <array>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>

#include "salias/channel.hpp"
#include "salias/fixed_channel.hpp"
#include "ipc/shm_lifecycle.hpp"
#include "ipc/shm_util.hpp"

namespace {

using salias::HugePage;
#if defined(__APPLE__)
constexpr auto kFixedPrefix = "/salias-f-";
#else
constexpr auto kFixedPrefix = "/salias-fixed-";
#endif
namespace shm = salias::shm_detail;

constexpr std::uint64_t kSeed = 0x53414c494153ull;
constexpr char kHugeDirVariable[] = "SALIAS_HUGETLBFS_DIR";
constexpr std::size_t kHugeSize = 2u * 1024 * 1024;

struct PayloadSchema {
    using message_type = std::uint64_t;
    static constexpr std::uint64_t schema_id = 0x53484d5445535401ull;
    static constexpr std::uint32_t version = 1;
};

using Channel = salias::Channel<salias::Mode::FifoMpsc>;
using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, PayloadSchema, 4096>;

class RestoreHugetlbfsDirectory {
public:
    RestoreHugetlbfsDirectory() {
        if (const char* directory = std::getenv(kHugeDirVariable)) {
            previous_ = directory;
        }
    }

    ~RestoreHugetlbfsDirectory() {
        if (previous_) {
            EXPECT_EQ(::setenv(kHugeDirVariable, previous_->c_str(), 1), 0);
        } else {
            EXPECT_EQ(::unsetenv(kHugeDirVariable), 0);
        }
    }

private:
    std::optional<std::string> previous_;
};

#if defined(__linux__)
class TempDirectory {
public:
    TempDirectory() : path_((std::filesystem::temp_directory_path() / "salias-w6-XXXXXX").string()) {
        if (::mkdtemp(path_.data()) == nullptr) {
            path_.clear();
        }
    }

    ~TempDirectory() {
        if (!path_.empty()) {
            std::error_code error;
            std::filesystem::remove_all(path_, error);
            EXPECT_FALSE(error) << path_;
        }
    }

    const std::string& path() const noexcept { return path_; }

private:
    std::string path_;
};
#endif

std::uint64_t reference_name_hash(std::string_view name) noexcept {
    std::uint64_t hash = 14695981039346656037ull;
    for (const unsigned char byte : name) {
        hash = (hash ^ byte) * 1099511628211ull;
    }
    return hash;
}

std::string reference_hex(std::uint64_t hash) {
    std::array<char, 17> text{};
    std::snprintf(text.data(), text.size(), "%016" PRIx64, hash);
    return text.data();
}

void expect_shm_object(const std::string& name) {
    const int fd = ::shm_open(name.c_str(), O_RDONLY, 0);
    ASSERT_GE(fd, 0) << name;
    EXPECT_EQ(::close(fd), 0);
}

std::uint64_t read_instance_id(const std::string& control_name) {
    const int fd = ::shm_open(control_name.c_str(), O_RDONLY, 0);
    EXPECT_GE(fd, 0) << control_name;
    if (fd < 0) return 0;
    auto* ptr = static_cast<std::byte*>(::mmap(nullptr, 256, PROT_READ, MAP_SHARED, fd, 0));
    EXPECT_EQ(::close(fd), 0);
    if (ptr == MAP_FAILED) return 0;
    shm::Identity id{};
    std::memcpy(&id, ptr + shm::kIdentityOffset, sizeof(id));
    EXPECT_EQ(::munmap(ptr, 256), 0);
    return id.instance;
}

// Reference flag decoders from v6.2.0.
enum class NamedRingBackend { PosixShm, Hugetlbfs };

struct NamedRingSpec {
    NamedRingBackend backend = NamedRingBackend::PosixShm;
    HugePage huge = HugePage::None;
};

constexpr std::uint32_t kNamedFlagHugetlbfs = 1u;
constexpr std::uint32_t kNamedHugeShift = 1u;
constexpr std::uint32_t kNamedHugeMask = 0x6u;

std::optional<NamedRingSpec> named_ring_spec_from_flags(std::uint32_t flags) noexcept {
    constexpr std::uint32_t known_mask = kNamedFlagHugetlbfs | kNamedHugeMask;
    if ((flags & ~known_mask) != 0) {
        return std::nullopt;
    }
    const bool hugetlbfs = (flags & kNamedFlagHugetlbfs) != 0;
    const std::uint32_t huge_code = (flags & kNamedHugeMask) >> kNamedHugeShift;
    if (!hugetlbfs) {
        return huge_code == 0 ? std::optional<NamedRingSpec>{NamedRingSpec{}} : std::nullopt;
    }
    if (huge_code == 1) {
        return NamedRingSpec{.backend = NamedRingBackend::Hugetlbfs, .huge = HugePage::Size2MB};
    }
    if (huge_code == 2) {
        return NamedRingSpec{.backend = NamedRingBackend::Hugetlbfs, .huge = HugePage::Size1GB};
    }
    return std::nullopt;
}

constexpr std::uint32_t kFlagHugetlbfs = 1u;
constexpr std::uint32_t kHugeShift = 1u;
constexpr std::uint32_t kHugeMask = 0x6u;

std::optional<HugePage> huge_from_flags(std::uint32_t flags) noexcept {
    constexpr std::uint32_t known_mask = kFlagHugetlbfs | kHugeMask;
    if ((flags & ~known_mask) != 0) {
        return std::nullopt;
    }
    const bool hugetlbfs = (flags & kFlagHugetlbfs) != 0;
    const std::uint32_t code = (flags & kHugeMask) >> kHugeShift;
    if (!hugetlbfs) {
        return code == 0 ? std::optional<HugePage>{HugePage::None} : std::nullopt;
    }
    if (code == 1) {
        return HugePage::Size2MB;
    }
    if (code == 2) {
        return HugePage::Size1GB;
    }
    return std::nullopt;
}

void expect_fixed_mapping_size(std::string_view name, HugePage huge, std::uint64_t page_size) {
    const auto fixed = Fixed::create(name, huge);
    ASSERT_TRUE(fixed);
    const std::string control = kFixedPrefix + reference_hex(reference_name_hash(name)) + "-c";
    const int fd = ::shm_open(control.c_str(), O_RDONLY, 0);
    ASSERT_GE(fd, 0) << control;

    std::uint64_t storage_size = 0;
    std::uint64_t mapping_size = 0;
    auto* base = static_cast<std::byte*>(::mmap(nullptr, 128, PROT_READ, MAP_SHARED, fd, 0));
    EXPECT_EQ(::close(fd), 0);
    ASSERT_NE(base, MAP_FAILED);
    std::memcpy(&storage_size, base + 32, sizeof(storage_size));
    std::memcpy(&mapping_size, base + 64, sizeof(mapping_size));
    EXPECT_EQ(::munmap(base, 128), 0);
    ASSERT_GT(storage_size, 0u);
    EXPECT_EQ(mapping_size, ((storage_size + page_size - 1) / page_size) * page_size);
}

// Feature: code-simplification, Property 1: shm 命名与 hugetlbfs 路径与参考实现一致
TEST(ShmUtilPropertyTest, NamesAndPathsMatchV620) {
    std::mt19937_64 random(kSeed);
    std::uniform_int_distribution<std::size_t> lengths(1, 128);
    constexpr std::string_view alphabet =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.";
    std::uniform_int_distribution<std::size_t> characters(0, alphabet.size() - 1);

    for (std::size_t iteration = 0; iteration < 128; ++iteration) {
        const std::size_t length = iteration < 2 ? 1 + iteration * 127 : lengths(random);
        std::string name(length, ' ');
        for (char& character : name) {
            character = alphabet[characters(random)];
        }
        SCOPED_TRACE(::testing::Message() << "seed=" << kSeed << " iteration=" << iteration
                                         << " name=" << name);
        const std::uint64_t hash = reference_name_hash(name);
        const std::string hex = reference_hex(hash);
        EXPECT_EQ(shm::name_hash(name), hash);
        EXPECT_EQ(shm::encode_hex16(hash), hex);

        const auto channel = Channel::create(salias::Config{.name = name, .capacity = 16384});
        ASSERT_TRUE(channel);
        const auto fixed = Fixed::create(name);
        ASSERT_TRUE(fixed);
        const std::string reliable_ctl = "/salias-" + hex + "-c";
        const std::string fixed_ctl = kFixedPrefix + hex + "-c";
        expect_shm_object(reliable_ctl);
        const auto reliable_inst = read_instance_id(reliable_ctl);
        ASSERT_NE(reliable_inst, 0u);
        expect_shm_object(shm::data_shm_name_for(shm::Family::Reliable, reliable_inst, 0));
        expect_shm_object(fixed_ctl);
        const auto fixed_inst = read_instance_id(fixed_ctl);
        ASSERT_NE(fixed_inst, 0u);
        expect_shm_object(shm::data_shm_name_for(shm::Family::Fixed, fixed_inst, 0));
    }

    const RestoreHugetlbfsDirectory restore_directory;
    ASSERT_EQ(::unsetenv(kHugeDirVariable), 0);
    EXPECT_EQ(shm::hugetlbfs_dir(), "/dev/hugepages");
    for (const char* directory : {"", "/hugepages", "/hugepages/", "/hugepages//"}) {
        SCOPED_TRACE(directory);
        ASSERT_EQ(::setenv(kHugeDirVariable, directory, 1), 0);
        std::string expected_dir = directory[0] == '\0' ? "/dev/hugepages" : directory;
        EXPECT_EQ(shm::hugetlbfs_dir(), expected_dir);
        if (expected_dir.back() == '/') {
            expected_dir.pop_back();
        }
        EXPECT_EQ(shm::join_dir(shm::hugetlbfs_dir(), "ring"), expected_dir + "/ring");
    }

#if defined(__linux__)
    const TempDirectory temp;
    ASSERT_FALSE(temp.path().empty());
    const std::string name = "w6-huge-name-" + std::to_string(::getpid());
    const std::string hex = reference_hex(reference_name_hash(name));
    for (const std::string& dir : {temp.path(), temp.path() + "/"}) {
        SCOPED_TRACE(dir);
        ASSERT_EQ(::setenv(kHugeDirVariable, dir.c_str(), 1), 0);
        std::filesystem::path general_path;
        std::filesystem::path fixed_path;
        {
            const auto channel = Channel::create(
                salias::Config{.name = name, .capacity = kHugeSize, .huge = HugePage::Size2MB});
            ASSERT_TRUE(channel);
            const auto fixed = Fixed::create(name, HugePage::Size2MB);
            ASSERT_TRUE(fixed);
            const auto reliable_inst = read_instance_id("/salias-" + hex + "-c");
            const auto fixed_inst = read_instance_id(kFixedPrefix + hex + "-c");
            ASSERT_NE(reliable_inst, 0u);
            ASSERT_NE(fixed_inst, 0u);
            general_path = std::filesystem::path(temp.path()) /
                           shm::data_huge_relname_for(shm::Family::Reliable, reliable_inst, 0);
            fixed_path = std::filesystem::path(temp.path()) /
                         shm::data_huge_relname_for(shm::Family::Fixed, fixed_inst, 0);
            EXPECT_TRUE(std::filesystem::is_regular_file(general_path));
            EXPECT_TRUE(std::filesystem::is_regular_file(fixed_path));
        }
        EXPECT_FALSE(std::filesystem::exists(general_path));
        EXPECT_FALSE(std::filesystem::exists(fixed_path));
    }
#endif
}

#if defined(__linux__)
TEST(ShmUtilPropertyTest, PersistentHugePageUnlinkChecksOriginalDirectoryBeforeRetiring) {
    const RestoreHugetlbfsDirectory restore_directory;
    const TempDirectory original;
    const TempDirectory other;
    ASSERT_FALSE(original.path().empty());
    ASSERT_FALSE(other.path().empty());
    const auto name = "fixed-persistent-huge-" + std::to_string(::getpid());
    constexpr salias::ShmOptions opts{.lifetime = salias::ShmLifetime::Persistent};
    ASSERT_EQ(::setenv(kHugeDirVariable, original.path().c_str(), 1), 0);
    ASSERT_TRUE(Fixed::create(name, HugePage::Size2MB, opts));
    auto reader = Fixed::connect(name).value().subscriber().value();
    ASSERT_EQ(::setenv(kHugeDirVariable, other.path().c_str(), 1), 0);
    EXPECT_EQ(Fixed::unlink(name).error(), salias::Error::RecoveryRequired);
    EXPECT_TRUE(reader.alive());
    ASSERT_EQ(::setenv(kHugeDirVariable, original.path().c_str(), 1), 0);
    auto writer = Fixed::open_or_create(name, HugePage::Size2MB, opts).value().publisher().value();
    ASSERT_TRUE(writer.send(std::uint64_t{47}));
    EXPECT_EQ(reader.try_recv_copy().value(), 47u);
    EXPECT_TRUE(Fixed::unlink(name));
    EXPECT_FALSE(reader.alive());
    EXPECT_TRUE(std::filesystem::is_empty(original.path()));
}
#endif

// Feature: code-simplification, Property 2: huge flags 往返、未知位拒绝与映射尺寸
TEST(ShmUtilPropertyTest, HugeFlagsAndMappingSizesMatchV620) {
    for (const auto& [huge, size] : std::array{
             std::pair{HugePage::None, std::size_t{0}},
             std::pair{HugePage::Size2MB, kHugeSize},
             std::pair{HugePage::Size1GB, std::size_t{1024} * 1024 * 1024},
    }) {
        EXPECT_EQ(shm::decode_huge_flags(shm::encode_huge_flags(huge)), huge);
        EXPECT_EQ(shm::huge_page_size(huge), size);
    }

    std::mt19937_64 random(kSeed);
    for (std::uint32_t iteration = 0; iteration < 128; ++iteration) {
        const std::uint32_t flags = iteration < 8 ? iteration : static_cast<std::uint32_t>(random());
        SCOPED_TRACE(::testing::Message() << "seed=" << kSeed << " iteration=" << iteration
                                         << " flags=" << flags);
        const auto named = named_ring_spec_from_flags(flags);
        const auto fixed = huge_from_flags(flags);
        EXPECT_EQ(named.transform([](NamedRingSpec spec) { return spec.huge; }), fixed);
        if (named) {
            EXPECT_EQ(named->backend == NamedRingBackend::Hugetlbfs, named->huge != HugePage::None);
        }
        EXPECT_EQ(shm::decode_huge_flags(flags), fixed);
    }

    const std::string name = "w6-mapping-size-" + std::to_string(::getpid());
    const long page_size = ::sysconf(_SC_PAGESIZE);
    ASSERT_GT(page_size, 0);
    expect_fixed_mapping_size(name, HugePage::None, static_cast<std::uint64_t>(page_size));
#if defined(__linux__)
    const RestoreHugetlbfsDirectory restore_directory;
    const TempDirectory temp;
    ASSERT_FALSE(temp.path().empty());
    ASSERT_EQ(::setenv(kHugeDirVariable, temp.path().c_str(), 1), 0);
    expect_fixed_mapping_size(name, HugePage::Size2MB, kHugeSize);
#endif
}

}  // namespace
