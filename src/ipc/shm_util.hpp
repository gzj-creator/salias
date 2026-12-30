#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>

#include "salias/config.hpp"

namespace salias::shm_detail {

inline std::optional<mode_t> shm_mode(ShmPermissions permissions) noexcept {
    switch (permissions) {
        case ShmPermissions::OwnerOnly:
            return mode_t{0600};
        case ShmPermissions::GroupReadOnly:
            return mode_t{0640};
        case ShmPermissions::GroupReadWrite:
            return mode_t{0660};
        case ShmPermissions::PublicReadOnly:
            return mode_t{0644};
        case ShmPermissions::PublicReadWrite:
            return mode_t{0666};
    }
    return std::nullopt;
}

inline bool valid_on_existing(OnExisting on_existing) noexcept {
    return on_existing == OnExisting::Exclusive || on_existing == OnExisting::RecreateIfStale;
}

inline bool valid_shm_options(ShmOptions options) noexcept {
    return shm_mode(options.permissions).has_value() && valid_on_existing(options.on_existing) &&
           (options.lifetime == ShmLifetime::Scoped || options.lifetime == ShmLifetime::Persistent);
}

// 所有具名通道采用同一套 ASCII 规则，不受进程 locale 影响。
inline bool valid_name(std::string_view name) noexcept {
    if (name.empty() || name.size() > 128) {
        return false;
    }
    for (const unsigned char character : name) {
        if ((character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') ||
            (character >= '0' && character <= '9') || character == '-' || character == '_' ||
            character == '.') {
            continue;
        }
        return false;
    }
    return true;
}

inline std::uint64_t name_hash(std::string_view name) noexcept {
    constexpr std::uint64_t offset_basis = 14695981039346656037ull;
    constexpr std::uint64_t prime = 1099511628211ull;
    std::uint64_t hash = offset_basis;
    for (const unsigned char character : name) {
        hash ^= character;
        hash *= prime;
    }
    return hash;
}

inline std::string encode_hex16(std::uint64_t hash) {
    constexpr char hex_digits[] = "0123456789abcdef";
    std::array<char, 16> encoded{};
    for (std::size_t index = encoded.size(); index != 0; --index) {
        encoded[index - 1] = hex_digits[hash & 0x0fu];
        hash >>= 4;
    }
    return std::string(encoded.data(), encoded.size());
}

inline std::string hugetlbfs_dir() {
    if (const char* directory = std::getenv("SALIAS_HUGETLBFS_DIR");
        directory != nullptr && directory[0] != '\0') {
        return directory;
    }
    return "/dev/hugepages";
}

inline std::string join_dir(std::string dir, std::string_view tail) {
    if (!dir.empty() && dir.back() == '/') {
        dir.pop_back();
    }
    dir.push_back('/');
    dir.append(tail);
    return dir;
}

inline std::size_t huge_page_size(HugePage huge) noexcept {
    switch (huge) {
        case HugePage::None:
            return 0;
        case HugePage::Size2MB:
            return std::size_t{2} * 1024 * 1024;
        case HugePage::Size1GB:
            return std::size_t{1024} * 1024 * 1024;
    }
    return 0;
}

inline constexpr std::uint32_t kHugetlbfsFlag = 1u;
inline constexpr std::uint32_t kHugeShift = 1u;
inline constexpr std::uint32_t kHugeMask = 0x6u;

inline std::uint32_t encode_huge_flags(HugePage huge) noexcept {
    switch (huge) {
        case HugePage::None:
            return 0;
        case HugePage::Size2MB:
            return kHugetlbfsFlag | (1u << kHugeShift);
        case HugePage::Size1GB:
            return kHugetlbfsFlag | (2u << kHugeShift);
    }
    return 0;
}

inline std::optional<HugePage> decode_huge_flags(std::uint32_t flags) noexcept {
    constexpr std::uint32_t known_mask = kHugetlbfsFlag | kHugeMask;
    if ((flags & ~known_mask) != 0) {
        return std::nullopt;
    }
    const bool hugetlbfs = (flags & kHugetlbfsFlag) != 0;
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

inline void close_if_open(int fd) noexcept {
    if (fd >= 0) {
        static_cast<void>(::close(fd));
    }
}

// Darwin 的 shm_open 已自动设置 FD_CLOEXEC，并拒绝显式 O_CLOEXEC。
#if defined(__APPLE__)
inline constexpr int kShmCloseOnExec = 0;
#else
inline constexpr int kShmCloseOnExec = O_CLOEXEC;
#endif

inline int create_sized_shm(const std::string& name, std::size_t size) noexcept {
    const int fd = ::shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR | kShmCloseOnExec, 0600);
    if (fd < 0) {
        return -1;
    }
    if (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
        close_if_open(fd);
        static_cast<void>(::shm_unlink(name.c_str()));
        return -1;
    }
    return fd;
}

inline int create_sized_file(const std::string& path, std::size_t size) noexcept {
    const int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
    if (fd < 0) {
        return -1;
    }
    if (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
        close_if_open(fd);
        static_cast<void>(::unlink(path.c_str()));
        return -1;
    }
    return fd;
}

inline constexpr int populate_mmap_flags() noexcept {
#if defined(MAP_POPULATE)
    return MAP_SHARED | MAP_POPULATE;
#else
    return MAP_SHARED;
#endif
}

inline void unlink_by_backend(const std::string& name, bool hugetlbfs) noexcept {
    if (name.empty()) {
        return;
    }
    if (hugetlbfs) {
        static_cast<void>(::unlink(name.c_str()));
    } else {
        static_cast<void>(::shm_unlink(name.c_str()));
    }
}

}  // namespace salias::shm_detail
