#include "ipc/shm_lifecycle.hpp"

#include <fcntl.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <sys/proc.h>
#include <sys/sysctl.h>
#else
#include <dirent.h>
#include <sys/random.h>
#endif

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <thread>
#include <utility>

#include "common/wait/futex_wait.hpp"

namespace salias::shm_detail {
namespace {

constexpr std::uint64_t kDeadProcessStartToken = std::numeric_limits<std::uint64_t>::max();
constexpr std::uint64_t kIntentMagic = 0x53414C494E544531ull;  // "SALINTE1"
constexpr std::uint32_t kIntentVersion = 1;
constexpr std::size_t kLockBuckets = 64;
constexpr int kOpenSpinAttempts = 100000;
constexpr std::size_t kLatestControlHeaderSize = 256;

// WriterSlot token bit layout:
//   bits  0..1 : phase (0=Free, 1=Claiming, 2=Active)
//   bit      2 : dirty / needs-takeover marker
//   bits  3..34: 32-bit PID
//   bits 35..63: 29-bit generation
constexpr std::uint64_t kPhaseMask = 0x3ull;
constexpr std::uint64_t kPhaseFree = 0ull;
constexpr std::uint64_t kPhaseClaiming = 1ull;
constexpr std::uint64_t kPhaseActive = 2ull;
constexpr std::uint64_t kDirtyBit = 0x4ull;
constexpr std::uint64_t kPidShift = 3ull;
constexpr std::uint64_t kGenerationShift = 35ull;
constexpr std::uint64_t kGenerationMask = (std::uint64_t{1} << 29) - 1ull;

constexpr std::uint64_t make_writer_token(std::uint64_t gen, std::uint32_t pid,
                                          std::uint64_t phase, bool dirty) noexcept {
    return ((gen & kGenerationMask) << kGenerationShift) |
           (static_cast<std::uint64_t>(pid) << kPidShift) | (dirty ? kDirtyBit : 0ull) |
           (phase & kPhaseMask);
}

constexpr std::uint64_t writer_phase(std::uint64_t token) noexcept { return token & kPhaseMask; }
constexpr bool writer_dirty(std::uint64_t token) noexcept { return (token & kDirtyBit) != 0; }
constexpr std::uint32_t writer_pid(std::uint64_t token) noexcept {
    return static_cast<std::uint32_t>((token >> kPidShift) & 0xffffffffull);
}
constexpr std::uint64_t writer_gen(std::uint64_t token) noexcept {
    return (token >> kGenerationShift) & kGenerationMask;
}

std::atomic<FaultHook> g_fault_hook{nullptr};
std::atomic<std::uint64_t> g_next_instance_for_testing{0};

void maybe_inject_fault(FaultPoint point) noexcept {
    if (const auto hook = g_fault_hook.load(std::memory_order_relaxed); hook != nullptr) [[unlikely]] {
        hook(point);
    }
}

char family_code(Family family) noexcept {
    switch (family) {
        case Family::Reliable:
            return 'r';
        case Family::Fixed:
            return 'f';
        case Family::Latest:
            return 'l';
    }
    return 'x';
}

std::string encode_hex_compact(std::size_t value) {
    char buf[32]{};
    const auto res = std::to_chars(buf, buf + sizeof(buf), value, 16);
    if (res.ec != std::errc{}) return "0";
    return std::string(buf, res.ptr);
}

[[maybe_unused]] std::size_t page_size_bytes() noexcept {
    const long page = ::sysconf(_SC_PAGESIZE);
    return page > 0 ? static_cast<std::size_t>(page) : std::size_t{4096};
}

std::size_t expected_backing_size(std::size_t length) noexcept {
#if defined(__APPLE__)
    const std::size_t page = page_size_bytes();
    return (length + page - 1) & ~(page - 1);
#else
    return length;
#endif
}

std::uint64_t random_instance_id() noexcept {
    if (const auto forced = g_next_instance_for_testing.exchange(0, std::memory_order_relaxed);
        forced != 0) [[unlikely]] {
        return forced;
    }
    for (;;) {
        std::uint64_t value = 0;
#if defined(__APPLE__)
        ::arc4random_buf(&value, sizeof(value));
#else
        std::size_t filled = 0;
        auto* out = reinterpret_cast<std::byte*>(&value);
        bool fallback = false;
        while (filled < sizeof(value)) {
            const ssize_t n = ::getrandom(out + filled, sizeof(value) - filled, 0);
            if (n > 0) {
                filled += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) continue;
            fallback = true;
            break;
        }
        if (fallback) {
            const int fd = ::open("/dev/urandom", O_RDONLY | O_CLOEXEC);
            if (fd >= 0) {
                filled = 0;
                while (filled < sizeof(value)) {
                    const ssize_t n = ::read(fd, out + filled, sizeof(value) - filled);
                    if (n > 0) {
                        filled += static_cast<std::size_t>(n);
                        continue;
                    }
                    if (n < 0 && errno == EINTR) continue;
                    break;
                }
                close_if_open(fd);
            }
            if (filled < sizeof(value)) {
                const auto pid = static_cast<std::uint64_t>(::getpid());
                const auto now = static_cast<std::uint64_t>(
                    std::chrono::steady_clock::now().time_since_epoch().count());
                value = (now ^ (pid << 32) ^ 0x9e3779b97f4a7c15ull) * 0xbf58476d1ce4e5b9ull;
            }
        }
#endif
        if (value != 0) return value;
    }
}

Error map_open_errno(int err) noexcept {
    if (err == EEXIST) return Error::AlreadyExists;
    if (err == ENOENT) return Error::NotFound;
    if (err == EACCES || err == EPERM || err == ELOOP) return Error::PermissionDenied;
    return Error::PlatformFail;
}

bool read_all_fd(int fd, void* dst, std::size_t len) noexcept {
    auto* ptr = static_cast<std::byte*>(dst);
    std::size_t done = 0;
    while (done < len) {
        const ssize_t n = ::read(fd, ptr + done, len - done);
        if (n > 0) {
            done += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        return false;
    }
    return true;
}

bool write_all_fd(int fd, const void* src, std::size_t len) noexcept {
    const auto* ptr = static_cast<const std::byte*>(src);
    std::size_t done = 0;
    while (done < len) {
        const ssize_t n = ::write(fd, ptr + done, len - done);
        if (n > 0) {
            done += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        return false;
    }
    return true;
}

struct IntentRecord {
    std::uint64_t magic = kIntentMagic;
    std::uint32_t version = kIntentVersion;
    std::uint32_t name_len = 0;
    Identity identity{};
    char name[128]{};
};

std::string runtime_dir_path() {
    std::string base;
    if (const char* override_dir = std::getenv("SALIAS_RUNTIME_DIR");
        override_dir != nullptr && override_dir[0] != '\0') {
        base = override_dir;
    } else {
#if defined(__APPLE__)
        base = "/private/tmp";
#else
        base = "/tmp";
#endif
    }
    return join_dir(std::move(base), "salias-run-" + std::to_string(::geteuid()));
}

Result<int> open_run_dir() {
    const std::string path = runtime_dir_path();
    if (::mkdir(path.c_str(), 0700) != 0 && errno != EEXIST) {
        return salias::detail::unexpected(map_open_errno(errno));
    }
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) {
        const int err = errno;
        if (err == ENOTDIR || err == ELOOP) {
            return salias::detail::unexpected(Error::PermissionDenied);
        }
        return salias::detail::unexpected(map_open_errno(err));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0) {
        const int err = errno;
        close_if_open(fd);
        return salias::detail::unexpected(map_open_errno(err));
    }
    if (!S_ISDIR(st.st_mode) || st.st_uid != ::geteuid() || (st.st_mode & 0077) != 0 ||
        (st.st_mode & 0700) != 0700) {
        close_if_open(fd);
        return salias::detail::unexpected(Error::PermissionDenied);
    }
    return fd;
}

std::string lock_filename(Family family, std::string_view name) {
    const std::size_t bucket = static_cast<std::size_t>(name_hash(name) % kLockBuckets);
    char buf[32]{};
    std::snprintf(buf, sizeof(buf), "lock-%c-%02zu", family_code(family), bucket);
    return std::string(buf);
}

std::string intent_filename(Family family, std::string_view name) {
    return std::string("intent-") + family_code(family) + "-" + encode_hex16(name_hash(name));
}

Result<int> acquire_name_lock(int run_dir_fd, Family family, std::string_view name) {
    const std::string file = lock_filename(family, name);
    const int fd = ::openat(run_dir_fd, file.c_str(),
                            O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) {
        return salias::detail::unexpected(map_open_errno(errno));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0) {
        const int err = errno;
        close_if_open(fd);
        return salias::detail::unexpected(map_open_errno(err));
    }
    if (!S_ISREG(st.st_mode) || st.st_uid != ::geteuid() || (st.st_mode & 0077) != 0 ||
        st.st_nlink < 1) {
        close_if_open(fd);
        return salias::detail::unexpected(Error::PermissionDenied);
    }
    for (int attempt = 0; attempt < 2000; ++attempt) {
        if (::flock(fd, LOCK_EX | LOCK_NB) == 0) {
            return fd;
        }
        const int err = errno;
        if (err == EINTR) continue;
        if (err == EWOULDBLOCK || err == EAGAIN) {
            if (attempt < 50) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds{1});
            }
            continue;
        }
        close_if_open(fd);
        return salias::detail::unexpected(Error::PlatformFail);
    }
    close_if_open(fd);
    return salias::detail::unexpected(Error::RecoveryRequired);
}

void release_name_lock(int& lock_fd, pid_t& owner_pid) noexcept {
    if (lock_fd >= 0) {
        // Only the creator process that acquired the flock unlocks the open file description;
        // unlocking explicitly ensures a concurrent fork() child that inherited the fd does not
        // keep the lock held after the parent exits the critical section.
        if (owner_pid != 0 && owner_pid == ::getpid()) {
            static_cast<void>(::flock(lock_fd, LOCK_UN));
        }
        close_if_open(lock_fd);
        lock_fd = -1;
        owner_pid = 0;
    }
}

Result<void> write_intent(int run_dir_fd, Family family, std::string_view name,
                          const Identity& id) {
    if (name.size() > sizeof(IntentRecord::name)) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    IntentRecord record{};
    record.name_len = static_cast<std::uint32_t>(name.size());
    record.identity = id;
    std::memcpy(record.name, name.data(), name.size());

    const std::string target = intent_filename(family, name);
    const std::string temp = target + "." + encode_hex16(id.instance);
    const int fd = ::openat(run_dir_fd, temp.c_str(),
                            O_CREAT | O_EXCL | O_WRONLY | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) {
        return salias::detail::unexpected(map_open_errno(errno));
    }
    const bool wrote = write_all_fd(fd, &record, sizeof(record));
    close_if_open(fd);
    if (!wrote) {
        static_cast<void>(::unlinkat(run_dir_fd, temp.c_str(), 0));
        return salias::detail::unexpected(Error::PlatformFail);
    }
    if (::renameat(run_dir_fd, temp.c_str(), run_dir_fd, target.c_str()) != 0) {
        const int err = errno;
        static_cast<void>(::unlinkat(run_dir_fd, temp.c_str(), 0));
        return salias::detail::unexpected(map_open_errno(err));
    }
    return {};
}

std::optional<IntentRecord> read_intent(int run_dir_fd, Family family, std::string_view name) {
    const std::string target = intent_filename(family, name);
    const int fd = ::openat(run_dir_fd, target.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return std::nullopt;
    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_uid != ::geteuid() ||
        (st.st_mode & 0077) != 0 || st.st_size != static_cast<off_t>(sizeof(IntentRecord))) {
        close_if_open(fd);
        return std::nullopt;
    }
    IntentRecord record{};
    const bool ok = read_all_fd(fd, &record, sizeof(record));
    close_if_open(fd);
    if (!ok) return std::nullopt;
    if (record.magic != kIntentMagic || record.version != kIntentVersion ||
        record.name_len != name.size() || record.name_len > sizeof(record.name) ||
        std::memcmp(record.name, name.data(), name.size()) != 0) {
        return std::nullopt;
    }
    if (record.identity.family != family || record.identity.name_hash != name_hash(name) ||
        record.identity.uid != static_cast<std::uint32_t>(::geteuid()) ||
        record.identity.instance == 0) {
        return std::nullopt;
    }
    return record;
}

void remove_intent_file(int run_dir_fd, Family family, std::string_view name) noexcept {
    if (run_dir_fd < 0) return;
    try {
        const std::string target = intent_filename(family, name);
        static_cast<void>(::unlinkat(run_dir_fd, target.c_str(), 0));
    } catch (...) {
    }
}

bool is_hugetlbfs_data(const Identity& id, std::size_t index) noexcept {
    const auto huge = id.huge();
    if (!huge || *huge == HugePage::None) return false;
    if (id.family == Family::Latest && id.raw != 0 && index == 0) return false;
    return true;
}

std::size_t total_data_segments(const Identity& id) noexcept {
    switch (id.family) {
        case Family::Reliable:
            return id.lanes;
        case Family::Fixed:
            return 1;
        case Family::Latest:
            return id.raw != 0 ? (std::size_t{1} + id.lanes) : std::size_t{1};
    }
    return 0;
}

bool valid_identity_bounds(const Identity& id, std::size_t control_size) noexcept {
    if (id.instance == 0 || !id.huge()) return false;
    switch (id.family) {
        case Family::Reliable:
            return id.lanes >= 1 && id.lanes <= 16 && id.raw == 0;
        case Family::Fixed:
            return id.lanes == 1 && id.raw == 0;
        case Family::Latest: {
                if (id.lanes == 0 || id.raw > 1) return false;
                if (control_size < kLatestControlHeaderSize) return false;
                const std::size_t max_lanes = (control_size - kLatestControlHeaderSize) / sizeof(WriterSlot);
                return id.lanes <= max_lanes;
            }
    }
    return false;
}

Result<int> create_shm_object(const std::string& name, std::size_t size, mode_t mode,
                              bool inject_control_faults) noexcept {
#if defined(__APPLE__)
    // XNU 在 shm_open 时记录请求的权限。直接校验结果，避免修改其他线程共用的 umask。
    const mode_t create_mode = mode;
#else
    constexpr mode_t create_mode = 0600;
#endif
    const int fd = ::shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR | kShmCloseOnExec, create_mode);
    if (fd < 0) {
        return salias::detail::unexpected(map_open_errno(errno));
    }
    if (inject_control_faults) maybe_inject_fault(FaultPoint::AfterControlOpen);
#if !defined(__APPLE__)
    if (::fchmod(fd, mode) != 0) {
        const int err = errno;
        close_if_open(fd);
        static_cast<void>(::shm_unlink(name.c_str()));
        return salias::detail::unexpected(map_open_errno(err));
    }
#endif
    struct stat st {};
    if (::fstat(fd, &st) != 0 || (st.st_mode & 0777) != mode) {
        close_if_open(fd);
        static_cast<void>(::shm_unlink(name.c_str()));
        return salias::detail::unexpected(Error::PlatformFail);
    }
    if (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
        const int err = errno;
        close_if_open(fd);
        static_cast<void>(::shm_unlink(name.c_str()));
        return salias::detail::unexpected(map_open_errno(err));
    }
    if (inject_control_faults) maybe_inject_fault(FaultPoint::AfterControlTruncate);
    return fd;
}

Result<int> create_huge_file_at(int dir_fd, const std::string& rel_name, std::size_t size,
                                mode_t mode) noexcept {
    const int fd = ::openat(dir_fd, rel_name.c_str(),
                            O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) {
        return salias::detail::unexpected(map_open_errno(errno));
    }
    if (::fchmod(fd, mode) != 0) {
        const int err = errno;
        close_if_open(fd);
        static_cast<void>(::unlinkat(dir_fd, rel_name.c_str(), 0));
        return salias::detail::unexpected(map_open_errno(err));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0 || (st.st_mode & 0777) != mode) {
        close_if_open(fd);
        static_cast<void>(::unlinkat(dir_fd, rel_name.c_str(), 0));
        return salias::detail::unexpected(Error::PlatformFail);
    }
    if (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
        const int err = errno;
        close_if_open(fd);
        static_cast<void>(::unlinkat(dir_fd, rel_name.c_str(), 0));
        return salias::detail::unexpected(map_open_errno(err));
    }
    return fd;
}

Result<int> open_huge_dir_checked(std::uint64_t expected_dev, std::uint64_t expected_ino,
                                  bool check_identity) {
    const std::string dir = hugetlbfs_dir();
    const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        return salias::detail::unexpected(map_open_errno(errno));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0) {
        const int err = errno;
        close_if_open(fd);
        return salias::detail::unexpected(map_open_errno(err));
    }
    if (check_identity && (static_cast<std::uint64_t>(st.st_dev) != expected_dev ||
                           static_cast<std::uint64_t>(st.st_ino) != expected_ino)) {
        close_if_open(fd);
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    return fd;
}

Result<int> open_shm_with_retry(const std::string& name, int flags) noexcept {
    Error last_err = Error::NotFound;
#if defined(__linux__)
    constexpr int kPermRetries = 50;
    for (int i = 0; i < kPermRetries; ++i) {
        const int fd = ::shm_open(name.c_str(), flags | kShmCloseOnExec, 0);
        if (fd >= 0) return fd;
        const int err = errno;
        last_err = map_open_errno(err);
        if (err == EACCES || err == EPERM) {
            std::this_thread::sleep_for(std::chrono::microseconds{100});
            continue;
        }
        return salias::detail::unexpected(last_err);
    }
    return salias::detail::unexpected(last_err);
#else
    const int fd = ::shm_open(name.c_str(), flags | kShmCloseOnExec, 0);
    if (fd >= 0) return fd;
    last_err = map_open_errno(errno);
    return salias::detail::unexpected(last_err);
#endif
}

Result<int> open_huge_with_retry(int dir_fd, const std::string& rel_name, int flags) noexcept {
    Error last_err = Error::NotFound;
#if defined(__linux__)
    constexpr int kPermRetries = 50;
    for (int i = 0; i < kPermRetries; ++i) {
        const int fd = ::openat(dir_fd, rel_name.c_str(), flags | O_NOFOLLOW | O_CLOEXEC);
        if (fd >= 0) return fd;
        const int err = errno;
        last_err = map_open_errno(err);
        if (err == EACCES || err == EPERM) {
            std::this_thread::sleep_for(std::chrono::microseconds{100});
            continue;
        }
        return salias::detail::unexpected(last_err);
    }
    return salias::detail::unexpected(last_err);
#else
    const int fd = ::openat(dir_fd, rel_name.c_str(), flags | O_NOFOLLOW | O_CLOEXEC);
    if (fd >= 0) return fd;
    last_err = map_open_errno(errno);
    return salias::detail::unexpected(last_err);
#endif
}

bool read_magic_matches(const std::byte* base, const Layout& layout) noexcept {
    if (layout.magic_size == 4) {
        std::uint32_t m = 0;
        std::memcpy(&m, base, sizeof(m));
        return m == static_cast<std::uint32_t>(layout.magic);
    }
    std::uint64_t m = 0;
    std::memcpy(&m, base, sizeof(m));
    return m == layout.magic;
}

std::uint32_t read_version_field(const std::byte* base, const Layout& layout) noexcept {
    std::uint32_t v = 0;
    std::memcpy(&v, base + layout.version_offset, sizeof(v));
    return v;
}

void write_magic_and_version(std::byte* base, const Layout& layout) noexcept {
    if (layout.magic_size == 4) {
        const auto m = static_cast<std::uint32_t>(layout.magic);
        std::memcpy(base, &m, sizeof(m));
    } else {
        std::memcpy(base, &layout.magic, sizeof(layout.magic));
    }
    std::memcpy(base + layout.version_offset, &layout.version, sizeof(layout.version));
}

void retire_control_base(std::byte* base, const Layout& layout) noexcept {
    if (base == nullptr) return;
    auto* ready_ptr = reinterpret_cast<std::uint32_t*>(base + layout.ready_offset);
    std::atomic_ref(*ready_ptr).store(kStageRetired, std::memory_order_release);
    if (layout.wait_word_offset != std::numeric_limits<std::size_t>::max()) {
        auto* wait_ptr = reinterpret_cast<std::uint32_t*>(base + layout.wait_word_offset);
        std::atomic_ref(*wait_ptr).fetch_add(1, std::memory_order_seq_cst);
#if defined(__linux__)
        wait::detail::futex_wake_all(wait_ptr);
#endif
    }
}

enum class Existing { Removed, Reuse };
enum class Action { Recreate, Open, Unlink };

Result<Existing> recover_uninitialized(int run_dir_fd, const std::string& control_name,
                                      Family family, std::string_view name, Action action) {
    // No published schema to authorize a typed unlink. A subsequent open/create
    // can roll this transaction back using the creator's private intent record.
    if (action == Action::Unlink) return salias::detail::unexpected(Error::RecoveryRequired);
    const auto intent = read_intent(run_dir_fd, family, name);
    if (!intent) {
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    const auto state =
        probe_process(intent->identity.pid, intent->identity.start, intent->identity.pid_namespace);
    if (state == ProcessState::Alive) {
        return salias::detail::unexpected(Error::AlreadyExists);
    }
    if (state != ProcessState::Dead) {
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    if (::shm_unlink(control_name.c_str()) != 0 && errno != ENOENT) {
        const int err = errno;
        return salias::detail::unexpected((err == EACCES || err == EPERM) ? Error::PermissionDenied
                                                                          : Error::RecoveryRequired);
    }
    remove_intent_file(run_dir_fd, family, name);
    return Existing::Removed;
}

// Called under the per-name lock. Only an explicit, schema-checked unlink may
// retire a published persistent instance, even after the creating process dies.
Result<Existing> resolve_existing_control(int run_dir_fd, int fd, const std::string& control_name,
                                         std::string_view name, const Layout& layout, Action action,
                                         ShmOptions options, const NamedSegment::Check& check = {}) {
    struct stat st {};
    if (::fstat(fd, &st) != 0) {
        const int err = errno;
        close_if_open(fd);
        return salias::detail::unexpected(map_open_errno(err));
    }
    if (st.st_uid != ::geteuid()) {
        close_if_open(fd);
        return salias::detail::unexpected(Error::PermissionDenied);
    }
    if (st.st_size == 0) {
        close_if_open(fd);
        return recover_uninitialized(run_dir_fd, control_name, layout.family, name, action);
    }
    const std::size_t min_backing = expected_backing_size(layout.min_length);
    if (st.st_size < static_cast<off_t>(min_backing)) {
        close_if_open(fd);
        return salias::detail::unexpected(Error::RecoveryRequired);
    }

    void* mapped = ::mmap(nullptr, layout.min_length, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close_if_open(fd);
    if (mapped == MAP_FAILED) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
    struct UnmapGuard {
        void* ptr;
        std::size_t len;
        ~UnmapGuard() noexcept {
            if (ptr != nullptr && ptr != MAP_FAILED) static_cast<void>(::munmap(ptr, len));
        }
    } guard{mapped, layout.min_length};

    auto* base = static_cast<std::byte*>(mapped);
    const auto stage = std::atomic_ref(*reinterpret_cast<std::uint32_t*>(base + layout.ready_offset))
                           .load(std::memory_order_acquire);
    if (stage == kStageUninit) {
        return recover_uninitialized(run_dir_fd, control_name, layout.family, name, action);
    }
    if (stage != kStageInitializing && stage != kStageReady && stage != kStageRetired) {
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    if (!read_magic_matches(base, layout)) {
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    if (read_version_field(base, layout) != layout.version) {
        return salias::detail::unexpected(Error::VersionMismatch);
    }

    Identity old_id{};
    std::memcpy(&old_id, base + kIdentityOffset, sizeof(old_id));
    if (old_id.uid != static_cast<std::uint32_t>(::geteuid())) {
        return salias::detail::unexpected(Error::PermissionDenied);
    }
    if (old_id.family != layout.family || old_id.name_hash != name_hash(name) ||
        !valid_identity_bounds(old_id, static_cast<std::size_t>(st.st_size))) {
        return salias::detail::unexpected(Error::RecoveryRequired);
    }

    if (stage == kStageReady) {
        std::uint32_t flags = 0;
        std::memcpy(&flags, base + layout.flags_offset, sizeof(flags));
        if (flags != old_id.flags) return salias::detail::unexpected(Error::VersionMismatch);
    }
    if (action == Action::Unlink) {
        if (!old_id.persistent()) return salias::detail::unexpected(Error::BadConfig);
        if (stage == kStageInitializing) return salias::detail::unexpected(Error::RecoveryRequired);
        const auto error = check(base);
        if (error != Error::Ok) return salias::detail::unexpected(error);
    } else if (stage != kStageRetired) {
        if (stage == kStageReady) {
            if (action == Action::Open) {
                if (old_id.persistent() != (options.lifetime == ShmLifetime::Persistent) ||
                    (st.st_mode & 0777) != *shm_mode(options.permissions)) {
                    return salias::detail::unexpected(Error::BadConfig);
                }
                if (old_id.persistent() || options.on_existing == OnExisting::Exclusive) {
                    return Existing::Reuse;
                }
            } else if (old_id.persistent()) {
                return salias::detail::unexpected(Error::AlreadyExists);
            }
        }
        const auto state = probe_process(old_id.pid, old_id.start, old_id.pid_namespace);
        if (state == ProcessState::Alive) {
            if (action == Action::Open && stage == kStageReady) return Existing::Reuse;
            return salias::detail::unexpected(Error::AlreadyExists);
        }
        if (state != ProcessState::Dead) {
            return salias::detail::unexpected(Error::RecoveryRequired);
        }
    }

    const auto old_huge = old_id.huge();
    int old_huge_dir = -1;
    struct CloseFdGuard {
        int fd = -1;
        ~CloseFdGuard() noexcept { close_if_open(fd); }
    } huge_guard;
    if (old_huge && *old_huge != HugePage::None) {
        auto opened = open_huge_dir_checked(old_id.directory_device, old_id.directory_inode, true);
        if (!opened) {
            return salias::detail::unexpected(opened.error());
        }
        old_huge_dir = *opened;
        huge_guard.fd = old_huge_dir;
    }

    // Verify the backing directory before changing the state. A failed check
    // must leave an active persistent channel completely usable.
    retire_control_base(base, layout);
    const std::size_t count = total_data_segments(old_id);
    for (std::size_t i = 0; i < count; ++i) {
        int rc = 0;
        if (is_hugetlbfs_data(old_id, i)) {
            const std::string rel = data_huge_relname_for(old_id.family, old_id.instance, i);
            rc = ::unlinkat(old_huge_dir, rel.c_str(), 0);
        } else {
            const std::string shm = data_shm_name_for(old_id.family, old_id.instance, i);
            rc = ::shm_unlink(shm.c_str());
        }
        if (rc != 0 && errno != ENOENT) {
            const int err = errno;
            return salias::detail::unexpected((err == EACCES || err == EPERM) ? Error::PermissionDenied
                                                                              : Error::RecoveryRequired);
        }
        if (i == 0) {
            maybe_inject_fault(FaultPoint::DuringRetireAfterFirstDataUnlink);
        }
    }

    if (::shm_unlink(control_name.c_str()) != 0 && errno != ENOENT) {
        const int err = errno;
        return salias::detail::unexpected((err == EACCES || err == EPERM) ? Error::PermissionDenied
                                                                          : Error::RecoveryRequired);
    }
    remove_intent_file(run_dir_fd, layout.family, name);
    return Existing::Removed;
}

}  // namespace

std::uint64_t current_pid_namespace() noexcept {
#if defined(__linux__)
    struct stat st {};
    if (::stat("/proc/self/ns/pid", &st) != 0) {
        return 0;
    }
    return static_cast<std::uint64_t>(st.st_ino);
#elif defined(__APPLE__)
    return 1u;
#else
    return 0;
#endif
}

#if defined(__linux__)
namespace {

ProcessState probe_thread_group(const char* pid_text, std::size_t pid_length,
                                std::int64_t expected_threads) noexcept {
    char task_dir_path[40] = "/proc/";
    std::memcpy(task_dir_path + 6, pid_text, pid_length);
    std::memcpy(task_dir_path + 6 + pid_length, "/task", 6);
    DIR* dir = ::opendir(task_dir_path);
    if (dir == nullptr) return ProcessState::Unknown;
    // 任何遗漏（包括线程退出、EMFILE 或目录读取失败）均不能证明整个进程已死。
    ProcessState result = ProcessState::Unknown;
    std::int64_t dead_threads = 0;
    for (;;) {
        errno = 0;
        const dirent* ent = ::readdir(dir);
        if (!ent) {
            if (errno == 0 && dead_threads == expected_threads) result = ProcessState::Dead;
            break;
        }
        if (ent->d_name[0] < '0' || ent->d_name[0] > '9') continue;
        char stat_path[80]{};
        const int n =
            std::snprintf(stat_path, sizeof(stat_path), "%s/%s/stat", task_dir_path, ent->d_name);
        if (n <= 0 || static_cast<std::size_t>(n) >= sizeof(stat_path)) break;
        const int tfd = ::open(stat_path, O_RDONLY | O_CLOEXEC);
        if (tfd < 0) break;
        char buf[512]{};
        const ssize_t r = ::read(tfd, buf, sizeof(buf) - 1);
        static_cast<void>(::close(tfd));
        if (r <= 0) break;
        const char* rparen = std::strrchr(buf, ')');
        if (rparen == nullptr) break;
        ++rparen;
        while (*rparen == ' ') ++rparen;
        if (*rparen == '\0') break;
        if (*rparen != 'Z' && *rparen != 'X' && *rparen != 'x') {
            result = ProcessState::Alive;
            break;
        }
        ++dead_threads;
    }
    static_cast<void>(::closedir(dir));
    return result;
}

}  // namespace
#endif

std::uint64_t process_start_token(std::uint32_t pid) noexcept {
#if defined(__linux__)
    char pid_text[16]{};
    const auto conversion = std::to_chars(pid_text, pid_text + sizeof(pid_text) - 1, pid);
    if (conversion.ec != std::errc{}) {
        return 0;
    }
    char path[32] = "/proc/";
    const std::size_t pid_length = static_cast<std::size_t>(conversion.ptr - pid_text);
    std::memcpy(path + 6, pid_text, pid_length);
    std::memcpy(path + 6 + pid_length, "/stat", 6);
    const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return 0;
    }
    char content[4096]{};
    const ssize_t length = ::read(fd, content, sizeof(content) - 1);
    static_cast<void>(::close(fd));
    if (length <= 0) {
        return 0;
    }

    char* field = std::strrchr(content, ')');
    if (field == nullptr) {
        return 0;
    }
    ++field;
    while (*field == ' ') {
        ++field;
    }
    const char leader_state = *field;
    if (leader_state == 'X' || leader_state == 'x') {
        return kDeadProcessStartToken;
    }
    const char* end = content + length;
    for (int index = 3; index < 20; ++index) {
        while (*field == ' ') {
            ++field;
        }
        while (*field != '\0' && *field != ' ') {
            ++field;
        }
    }
    while (*field == ' ') {
        ++field;
    }
    std::int64_t num_threads = 0;
    const auto parsed_threads = std::from_chars(field, end, num_threads);
    if (parsed_threads.ec != std::errc{}) return 0;
    if (leader_state == 'Z') {
        if (num_threads == 1) return kDeadProcessStartToken;
        const auto state = probe_thread_group(pid_text, pid_length, num_threads);
        if (state == ProcessState::Unknown) return 0;
        if (state == ProcessState::Dead) return kDeadProcessStartToken;
    }
    for (int index = 20; index < 22; ++index) {
        while (*field == ' ') {
            ++field;
        }
        while (*field != '\0' && *field != ' ') {
            ++field;
        }
    }
    while (*field == ' ') {
        ++field;
    }
    std::uint64_t token = 0;
    const auto parsed = std::from_chars(field, end, token);
    if (parsed.ec != std::errc{}) return 0;
    if (token == 0) return 1;
    if (token == kDeadProcessStartToken) return kDeadProcessStartToken - 1;
    return token;
#elif defined(__APPLE__)
    // PROC_PIDTBSDINFO 对其他 UID 可返回 EPERM，也可能漏掉尚未回收的僵尸。
    int mib[] = {CTL_KERN, KERN_PROC, KERN_PROC_PID, static_cast<int>(pid)};
    kinfo_proc info{};
    std::size_t size = sizeof(info);
    if (::sysctl(mib, 4, &info, &size, nullptr, 0) != 0 || size != sizeof(info)) {
        return 0;
    }
    if (info.kp_proc.p_stat == SZOMB) return kDeadProcessStartToken;
    const auto start = info.kp_proc.p_starttime;
    if (start.tv_sec == 0 && start.tv_usec == 0) return 0;
    const auto token = static_cast<std::uint64_t>(start.tv_sec) * 1'000'000u +
                       static_cast<std::uint64_t>(start.tv_usec) + 1u;
    return token == kDeadProcessStartToken ? kDeadProcessStartToken - 1 : token;
#else
    static_cast<void>(pid);
    return 0;
#endif
}

ProcessState probe_process(std::uint32_t pid, std::uint64_t start,
                           std::uint64_t pid_namespace) noexcept {
    if (pid == 0) return ProcessState::Dead;
    if (pid > static_cast<std::uint32_t>(std::numeric_limits<pid_t>::max())) {
        return ProcessState::Unknown;
    }
    const std::uint64_t self_ns = current_pid_namespace();
    if (self_ns == 0 || pid_namespace == 0 || pid_namespace != self_ns) {
        return ProcessState::Unknown;
    }
    const std::uint64_t current = process_start_token(pid);
    if (current == kDeadProcessStartToken) {
        return ProcessState::Dead;
    }
    if (start != 0 && current != 0) {
        return current == start ? ProcessState::Alive : ProcessState::Dead;
    }
    if (::kill(static_cast<pid_t>(pid), 0) == 0) {
        return start != 0 ? ProcessState::Unknown : ProcessState::Alive;
    }
    if (errno == ESRCH) {
        return ProcessState::Dead;
    }
    return ProcessState::Unknown;
}

bool is_registered_process_alive(std::uint32_t pid, std::uint64_t start_token,
                                 std::uint64_t pid_namespace) noexcept {
    return probe_process(pid, start_token, pid_namespace) != ProcessState::Dead;
}

Result<WriterSlot::Claim> WriterSlot::acquire(std::uint64_t instance_pid_namespace) noexcept {
    const std::uint64_t self_ns = current_pid_namespace();
    if (self_ns == 0 || instance_pid_namespace == 0 || self_ns != instance_pid_namespace) {
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    const auto self_pid = static_cast<std::uint32_t>(::getpid());
    const auto self_start = process_start_token(self_pid);
    auto atomic_token = std::atomic_ref(token);
    auto atomic_start = std::atomic_ref(start);

    for (int attempt = 0; attempt < 1024; ++attempt) {
        std::uint64_t cur = atomic_token.load(std::memory_order_acquire);
        const std::uint64_t ph = writer_phase(cur);
        if (ph == kPhaseFree) {
            const bool need_takeover = writer_dirty(cur);
            const std::uint64_t next =
                make_writer_token(writer_gen(cur) + 1, self_pid, kPhaseClaiming, need_takeover);
            if (atomic_token.compare_exchange_strong(cur, next, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
                atomic_start.store(self_start, std::memory_order_release);
                return Claim{.token = next, .takeover = need_takeover};
            }
            continue;
        }
        if (ph == kPhaseActive) {
            const std::uint64_t owner_start = atomic_start.load(std::memory_order_acquire);
            if (atomic_token.load(std::memory_order_acquire) != cur) {
                continue;
            }
            const auto state = probe_process(writer_pid(cur), owner_start, instance_pid_namespace);
            if (state != ProcessState::Dead) {
                return salias::detail::unexpected(Error::NoPublisherSlots);
            }
            const std::uint64_t next =
                make_writer_token(writer_gen(cur) + 1, self_pid, kPhaseClaiming, true);
            if (atomic_token.compare_exchange_strong(cur, next, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
                atomic_start.store(self_start, std::memory_order_release);
                return Claim{.token = next, .takeover = true};
            }
            continue;
        }
        if (ph == kPhaseClaiming) {
            // Ignore any stale start token from a previous generation while a writer is claiming.
            const auto state = probe_process(writer_pid(cur), 0, instance_pid_namespace);
            if (state != ProcessState::Dead) {
                return salias::detail::unexpected(Error::NoPublisherSlots);
            }
            const std::uint64_t next =
                make_writer_token(writer_gen(cur) + 1, self_pid, kPhaseClaiming, true);
            if (atomic_token.compare_exchange_strong(cur, next, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
                atomic_start.store(self_start, std::memory_order_release);
                return Claim{.token = next, .takeover = true};
            }
            continue;
        }
        return salias::detail::unexpected(Error::RecoveryRequired);
    }
    return salias::detail::unexpected(Error::NoPublisherSlots);
}

std::optional<std::uint64_t> WriterSlot::try_acquire_clean(
    std::uint64_t instance_pid_namespace) noexcept {
    const std::uint64_t self_ns = current_pid_namespace();
    if (self_ns == 0 || instance_pid_namespace == 0 || self_ns != instance_pid_namespace) {
        return std::nullopt;
    }
    const auto self_pid = static_cast<std::uint32_t>(::getpid());
    const auto self_start = process_start_token(self_pid);
    auto atomic_token = std::atomic_ref(token);
    auto atomic_start = std::atomic_ref(start);

    std::uint64_t cur = atomic_token.load(std::memory_order_acquire);
    if (writer_phase(cur) != kPhaseFree || writer_dirty(cur)) {
        return std::nullopt;
    }
    const std::uint64_t gen = writer_gen(cur) + 1;
    const std::uint64_t claiming = make_writer_token(gen, self_pid, kPhaseClaiming, false);
    if (!atomic_token.compare_exchange_strong(cur, claiming, std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
        return std::nullopt;
    }
    atomic_start.store(self_start, std::memory_order_relaxed);
    const std::uint64_t active = make_writer_token(gen, self_pid, kPhaseActive, false);
    atomic_token.store(active, std::memory_order_release);
    return active;
}

std::uint64_t WriterSlot::activate(std::uint64_t claiming_token) noexcept {
    const std::uint64_t active =
        make_writer_token(writer_gen(claiming_token), writer_pid(claiming_token), kPhaseActive, false);
    auto expected = claiming_token;
    static_cast<void>(std::atomic_ref(token).compare_exchange_strong(
        expected, active, std::memory_order_release, std::memory_order_relaxed));
    return active;
}

std::uint64_t WriterSlot::current_token() const noexcept {
    return std::atomic_ref(const_cast<std::uint64_t&>(token)).load(std::memory_order_acquire);
}

std::optional<std::uint64_t> WriterSlot::abandoned_token(
    std::uint64_t instance_pid_namespace) const noexcept {
    auto atomic_token = std::atomic_ref(const_cast<std::uint64_t&>(token));
    auto atomic_start = std::atomic_ref(const_cast<std::uint64_t&>(start));
    const std::uint64_t cur = atomic_token.load(std::memory_order_acquire);
    const std::uint64_t ph = writer_phase(cur);
    if (ph == kPhaseFree) return cur;
    if (ph == kPhaseClaiming) {
        if (probe_process(writer_pid(cur), 0, instance_pid_namespace) == ProcessState::Dead) {
            return cur;
        }
        return std::nullopt;
    }
    if (ph == kPhaseActive) {
        const std::uint64_t owner_start = atomic_start.load(std::memory_order_acquire);
        if (atomic_token.load(std::memory_order_acquire) != cur) return std::nullopt;
        if (probe_process(writer_pid(cur), owner_start, instance_pid_namespace) == ProcessState::Dead) {
            return cur;
        }
        return std::nullopt;
    }
    return std::nullopt;
}

bool WriterSlot::abandoned(std::uint64_t instance_pid_namespace) const noexcept {
    return abandoned_token(instance_pid_namespace).has_value();
}

bool WriterSlot::needs_recovery_scan(std::uint64_t instance_pid_namespace) const noexcept {
    auto atomic_token = std::atomic_ref(const_cast<std::uint64_t&>(token));
    auto atomic_start = std::atomic_ref(const_cast<std::uint64_t&>(start));
    const std::uint64_t cur = atomic_token.load(std::memory_order_acquire);
    const std::uint64_t ph = writer_phase(cur);
    // 接管者持注册门校验旧预留时，Claiming 中的 PID 已是活进程，原槽仍待验证。
    if (writer_dirty(cur)) return true;
    if (ph == kPhaseFree) return false;
    if (ph == kPhaseClaiming) {
        return probe_process(writer_pid(cur), 0, instance_pid_namespace) == ProcessState::Dead;
    }
    if (ph == kPhaseActive) {
        const std::uint64_t owner_start = atomic_start.load(std::memory_order_acquire);
        if (atomic_token.load(std::memory_order_acquire) != cur) return true;
        return probe_process(writer_pid(cur), owner_start, instance_pid_namespace) == ProcessState::Dead;
    }
    return true;
}

void WriterSlot::release(std::uint64_t held, bool retry) noexcept {
    if (writer_pid(held) != static_cast<std::uint32_t>(::getpid())) {
        return;
    }
    auto expected = held;
    const std::uint64_t next = make_writer_token(writer_gen(held), 0, kPhaseFree, retry);
    static_cast<void>(std::atomic_ref(token).compare_exchange_strong(
        expected, next, std::memory_order_acq_rel, std::memory_order_relaxed));
}

std::string control_shm_name_for(Family family, std::string_view name) {
    const std::string hex = encode_hex16(name_hash(name));
    switch (family) {
        case Family::Reliable:
            return "/salias-" + hex + "-c";
        case Family::Fixed:
#if defined(__APPLE__)
            return "/salias-f-" + hex + "-c";
#else
            return "/salias-fixed-" + hex + "-c";
#endif
        case Family::Latest:
            return "/sl-" + hex + "-c";
    }
    return {};
}

std::string data_shm_name_for(Family family, std::uint64_t instance, std::size_t index) {
    return std::string("/sd") + family_code(family) + "-" + encode_hex16(instance) + "-" +
           encode_hex_compact(index);
}

std::string data_huge_relname_for(Family family, std::uint64_t instance, std::size_t index) {
    return std::string("salias-") + family_code(family) + "-" + encode_hex16(instance) + "-" +
           encode_hex_compact(index);
}

void set_fault_hook_for_testing(FaultHook hook) noexcept {
    g_fault_hook.store(hook, std::memory_order_relaxed);
}

void before_recovered_tail_publish() noexcept {
    maybe_inject_fault(FaultPoint::BeforeRecoveredTailPublish);
}

void set_next_instance_for_testing(std::uint64_t instance) noexcept {
    g_next_instance_for_testing.store(instance, std::memory_order_relaxed);
}

NamedSegment::NamedSegment(std::string_view name, Layout layout, bool read_only)
    : layout_(layout),
      public_name_(name),
      control_(control_shm_name_for(layout.family, name)),
      read_only_(read_only) {}

NamedSegment::~NamedSegment() {
    if (owner_ && identity_.pid == static_cast<std::uint32_t>(::getpid())) {
        if (!published_) {
            // Creation failed before publish_ready(); we still hold the name lock.
            retire_control_word();
            try {
                for (std::size_t i = 0; i < created_; ++i) {
                    if (is_hugetlbfs_data(identity_, i)) {
                        if (huge_dir_ >= 0) {
                            const std::string rel =
                                data_huge_relname_for(identity_.family, identity_.instance, i);
                            static_cast<void>(::unlinkat(huge_dir_, rel.c_str(), 0));
                        }
                    } else {
                        const std::string shm = data_shm_name_for(identity_.family, identity_.instance, i);
                        static_cast<void>(::shm_unlink(shm.c_str()));
                    }
                }
            } catch (...) {
            }
            if (base_ != nullptr) {
                static_cast<void>(::shm_unlink(control_.c_str()));
            }
            release_creation_lock(true);
        } else if (!identity_.persistent()) {
            // Normal teardown: serialize with concurrent create/recreate, verify control instance
            // before unlinking the public control name.
            int teardown_run_dir = -1;
            int teardown_lock = -1;
            pid_t teardown_pid = 0;
            try {
                if (auto rdir = open_run_dir()) {
                    teardown_run_dir = *rdir;
                    if (auto lfd = acquire_name_lock(teardown_run_dir, layout_.family, public_name_)) {
                        teardown_lock = *lfd;
                        teardown_pid = ::getpid();
                    }
                }
                retire_control_word();
                for (std::size_t i = 0; i < created_; ++i) {
                    if (is_hugetlbfs_data(identity_, i)) {
                        if (huge_dir_ >= 0) {
                            const std::string rel =
                                data_huge_relname_for(identity_.family, identity_.instance, i);
                            static_cast<void>(::unlinkat(huge_dir_, rel.c_str(), 0));
                        }
                    } else {
                        const std::string shm = data_shm_name_for(identity_.family, identity_.instance, i);
                        static_cast<void>(::shm_unlink(shm.c_str()));
                    }
                }
                // Only unlink the public control name while holding the name lock to avoid TOCTOU
                // races with a concurrent replacement.
                if (teardown_lock >= 0) {
                    const int check_fd = ::shm_open(control_.c_str(), O_RDONLY | kShmCloseOnExec, 0);
                    if (check_fd >= 0) {
                        struct stat st {};
                        bool same_instance = false;
                        if (::fstat(check_fd, &st) == 0 && st.st_uid == ::geteuid() &&
                            st.st_size >= static_cast<off_t>(expected_backing_size(layout_.min_length))) {
                            void* ptr = ::mmap(nullptr, layout_.min_length, PROT_READ, MAP_SHARED, check_fd, 0);
                            if (ptr != MAP_FAILED) {
                                const auto* bytes = static_cast<const std::byte*>(ptr);
                                Identity current_id{};
                                std::memcpy(&current_id, bytes + kIdentityOffset, sizeof(current_id));
                                same_instance = read_magic_matches(bytes, layout_) &&
                                                read_version_field(bytes, layout_) == layout_.version &&
                                                current_id == identity_;
                                static_cast<void>(::munmap(ptr, layout_.min_length));
                            }
                        }
                        close_if_open(check_fd);
                        if (same_instance) {
                            static_cast<void>(::shm_unlink(control_.c_str()));
                        }
                    }
                }
            } catch (...) {
                retire_control_word();
            }
            release_name_lock(teardown_lock, teardown_pid);
            close_if_open(teardown_run_dir);
        }
    } else {
        // Non-owner or forked child: close any inherited fds without unlocking parent's flock.
        release_creation_lock(false);
    }

    if (base_ != nullptr) {
        static_cast<void>(::munmap(base_, mapped_));
        base_ = nullptr;
    }
    close_if_open(huge_dir_);
    huge_dir_ = -1;
}

void NamedSegment::release_creation_lock(bool remove_intent) noexcept {
    if (remove_intent && run_dir_ >= 0 && lock_owner_pid_ == ::getpid()) {
        remove_intent_file(run_dir_, layout_.family, public_name_);
    }
    release_name_lock(lock_fd_, lock_owner_pid_);
    close_if_open(run_dir_);
    run_dir_ = -1;
}

void NamedSegment::retire_control_word() noexcept {
    if (base_ != nullptr && !read_only_) {
        retire_control_base(base_, layout_);
    }
}

std::uint32_t& NamedSegment::ready_word() const noexcept {
    return *reinterpret_cast<std::uint32_t*>(base_ + layout_.ready_offset);
}

Result<std::unique_ptr<NamedSegment>> NamedSegment::create(std::string_view name, Layout layout,
                                                           ShmOptions options, HugePage huge,
                                                           std::uint32_t lanes, bool raw,
                                                           bool open_existing) {
    if (!valid_name(name) || !valid_shm_options(options) || lanes == 0 ||
        layout.min_length < kIdentityOffset + sizeof(Identity) || layout.length < layout.min_length) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    const auto mode = shm_mode(options.permissions);
    if (!mode) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    if (huge != HugePage::None && huge != HugePage::Size2MB && huge != HugePage::Size1GB) {
        return salias::detail::unexpected(Error::BadConfig);
    }
#if !defined(__linux__)
    if (huge != HugePage::None) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
#endif

    auto seg = std::unique_ptr<NamedSegment>(new NamedSegment(name, layout, false));
    seg->permissions_ = *mode;

    auto run_dir = open_run_dir();
    if (!run_dir) return salias::detail::unexpected(run_dir.error());
    seg->run_dir_ = *run_dir;

    auto lock_fd = acquire_name_lock(seg->run_dir_, layout.family, name);
    if (!lock_fd) return salias::detail::unexpected(lock_fd.error());
    seg->lock_fd_ = *lock_fd;
    seg->lock_owner_pid_ = ::getpid();

    std::uint64_t dir_dev = 0;
    std::uint64_t dir_ino = 0;
    if (huge != HugePage::None) {
        auto hdir = open_huge_dir_checked(0, 0, false);
        if (!hdir) return salias::detail::unexpected(hdir.error());
        seg->huge_dir_ = *hdir;
        struct stat hst {};
        if (::fstat(seg->huge_dir_, &hst) != 0) {
            return salias::detail::unexpected(Error::PlatformFail);
        }
        dir_dev = static_cast<std::uint64_t>(hst.st_dev);
        dir_ino = static_cast<std::uint64_t>(hst.st_ino);
    }

    Identity new_id{};
    new_id.name_hash = name_hash(name);
    new_id.directory_device = dir_dev;
    new_id.directory_inode = dir_ino;
    new_id.uid = static_cast<std::uint32_t>(::geteuid());
    new_id.lanes = lanes;
    new_id.flags = encode_huge_flags(huge);
    if (options.lifetime == ShmLifetime::Persistent) {
        new_id.flags |= kPersistentFlag;
        if (layout.family == Family::Reliable) new_id.flags |= kRecoverableFlag;
    }
    new_id.family = layout.family;
    new_id.raw = raw ? 1u : 0u;

    int control_fd = -1;
    for (int attempt = 0; attempt < 2; ++attempt) {
        const int existing_fd = ::shm_open(seg->control_.c_str(), O_RDWR | kShmCloseOnExec, 0);
        if (existing_fd >= 0) {
            if (!open_existing && options.on_existing == OnExisting::Exclusive) {
                close_if_open(existing_fd);
                return salias::detail::unexpected(Error::AlreadyExists);
            }
            auto recovered = resolve_existing_control(
                seg->run_dir_, existing_fd, seg->control_, name, layout,
                open_existing ? Action::Open : Action::Recreate, options);
            if (!recovered) {
                return salias::detail::unexpected(recovered.error());
            }
            if (*recovered == Existing::Reuse) {
                // Keep the name locked until we pin the existing control mapping. Never
                // reinitialize a ring through the creator path after a successful attach.
                auto attached = connect(name, layout);
                if (!attached) return salias::detail::unexpected(attached.error());
                if ((*attached)->identity_.flags != new_id.flags) {
                    return salias::detail::unexpected(Error::BadConfig);
                }
                return attached;
            }
            continue;
        }
        const int open_err = errno;
        if (open_err != ENOENT) {
            if (!open_existing && options.on_existing == OnExisting::Exclusive &&
                (open_err == EACCES || open_err == EPERM)) {
                return salias::detail::unexpected(Error::AlreadyExists);
            }
            return salias::detail::unexpected(map_open_errno(open_err));
        }

        // Control name is confirmed free under the lock; record creation intent before shm_open.
        new_id.instance = random_instance_id();
        new_id.pid = static_cast<std::uint32_t>(::getpid());
        new_id.start = process_start_token(new_id.pid);
        new_id.pid_namespace = current_pid_namespace();
        seg->identity_ = new_id;
        auto intent_res = write_intent(seg->run_dir_, layout.family, name, new_id);
        if (!intent_res) return salias::detail::unexpected(intent_res.error());
        maybe_inject_fault(FaultPoint::AfterIntentWrite);

        auto created_fd = create_shm_object(seg->control_, layout.length, *mode, true);
        if (created_fd) {
            control_fd = *created_fd;
            break;
        }
        remove_intent_file(seg->run_dir_, layout.family, name);
        if (created_fd.error() == Error::AlreadyExists &&
            options.on_existing == OnExisting::RecreateIfStale && attempt == 0) {
            continue;
        }
        return salias::detail::unexpected(created_fd.error());
    }

    if (control_fd < 0) {
        return salias::detail::unexpected(Error::AlreadyExists);
    }

    void* mapped = ::mmap(nullptr, layout.length, PROT_READ | PROT_WRITE, populate_mmap_flags(),
                          control_fd, 0);
    close_if_open(control_fd);
    if (mapped == MAP_FAILED) {
        if (::shm_unlink(seg->control_.c_str()) == 0 || errno == ENOENT) {
            remove_intent_file(seg->run_dir_, layout.family, name);
        }
        return salias::detail::unexpected(Error::PlatformFail);
    }

    seg->base_ = static_cast<std::byte*>(mapped);
    seg->mapped_ = layout.length;
    seg->backing_ = expected_backing_size(layout.length);
    seg->owner_ = true;

    write_magic_and_version(seg->base_, layout);
    std::memcpy(seg->base_ + kIdentityOffset, &new_id, sizeof(new_id));
    std::atomic_ref(seg->ready_word()).store(kStageInitializing, std::memory_order_release);
    maybe_inject_fault(FaultPoint::AfterInitPublish);
    return seg;
}

Result<void> NamedSegment::unlink(std::string_view name, Layout layout, const Check& check) {
    if (!valid_name(name) || !check) return salias::detail::unexpected(Error::BadConfig);
    NamedSegment guard(name, layout, false);
    auto dir = open_run_dir();
    if (!dir) return salias::detail::unexpected(dir.error());
    guard.run_dir_ = *dir;
    auto lock = acquire_name_lock(*dir, layout.family, name);
    if (!lock) return salias::detail::unexpected(lock.error());
    guard.lock_fd_ = *lock;
    guard.lock_owner_pid_ = ::getpid();
    const int fd = ::shm_open(guard.control_.c_str(), O_RDWR | kShmCloseOnExec, 0);
    if (fd < 0) return salias::detail::unexpected(map_open_errno(errno));
    auto result = resolve_existing_control(*dir, fd, guard.control_, name, layout, Action::Unlink,
                                           {}, check);
    if (!result) return salias::detail::unexpected(result.error());
    return {};
}

Result<int> NamedSegment::create_data_fd(std::size_t index, std::size_t size) {
    if (!owner_ || index != created_ || index >= total_data_segments(identity_) || size == 0) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    Result<int> fd = salias::detail::unexpected(Error::PlatformFail);
    if (is_hugetlbfs_data(identity_, index)) {
        if (huge_dir_ < 0) return salias::detail::unexpected(Error::PlatformFail);
        const std::string rel = data_huge_relname_for(identity_.family, identity_.instance, index);
        fd = create_huge_file_at(huge_dir_, rel, size, permissions_);
    } else {
        const std::string shm = data_shm_name_for(identity_.family, identity_.instance, index);
        fd = create_shm_object(shm, size, permissions_, false);
    }
    if (!fd) return fd;
    ++created_;
    if (index == 0) {
        maybe_inject_fault(FaultPoint::AfterFirstDataCreate);
    }
    return fd;
}

void NamedSegment::publish_ready() noexcept {
    if (owner_ && base_ != nullptr && !published_ &&
        identity_.pid == static_cast<std::uint32_t>(::getpid())) {
        std::atomic_ref(ready_word()).store(kStageReady, std::memory_order_release);
        published_ = true;
        release_creation_lock(true);
    }
}

Result<std::unique_ptr<NamedSegment>> NamedSegment::connect(std::string_view name, Layout layout,
                                                            bool read_only) {
    if (!valid_name(name) || layout.min_length < kIdentityOffset + sizeof(Identity) ||
        layout.length < layout.min_length) {
        return salias::detail::unexpected(Error::BadConfig);
    }

    auto seg = std::unique_ptr<NamedSegment>(new NamedSegment(name, layout, read_only));
    const int open_flags = read_only ? O_RDONLY : O_RDWR;
    const std::size_t min_backing = expected_backing_size(layout.min_length);
    const std::size_t exact_backing = expected_backing_size(layout.length);
    const int open_attempts = layout.family == Family::Latest ? 1 : kOpenSpinAttempts;

    int fd = -1;
    Error open_error = Error::NotFound;
    for (int attempt = 0; attempt < open_attempts; ++attempt) {
        auto opened = open_shm_with_retry(seg->control_, open_flags);
        if (opened) {
            fd = *opened;
            break;
        }
        open_error = opened.error();
        if (open_error != Error::NotFound) {
            return salias::detail::unexpected(open_error);
        }
        if (attempt + 1 < open_attempts) std::this_thread::yield();
    }
    if (fd < 0) {
        return salias::detail::unexpected(open_error);
    }

    struct stat st {};
    for (int attempt = 0; attempt < kOpenSpinAttempts; ++attempt) {
        if (::fstat(fd, &st) != 0) {
            close_if_open(fd);
            return salias::detail::unexpected(Error::PlatformFail);
        }
        if (st.st_size != 0) break;
        std::this_thread::yield();
    }
    if (st.st_size == 0) {
        close_if_open(fd);
        return salias::detail::unexpected(Error::NotFound);
    }
    if (layout.family == Family::Latest) {
        if (st.st_size < static_cast<off_t>(min_backing)) {
            close_if_open(fd);
            return salias::detail::unexpected(Error::VersionMismatch);
        }
    } else {
        if (st.st_size != static_cast<off_t>(exact_backing)) {
            close_if_open(fd);
            return salias::detail::unexpected(Error::VersionMismatch);
        }
    }

    const std::size_t backing_size = static_cast<std::size_t>(st.st_size);
    const std::size_t map_len =
        (layout.family == Family::Latest && backing_size != exact_backing) ? layout.min_length
                                                                           : layout.length;
    const int prot = read_only ? PROT_READ : (PROT_READ | PROT_WRITE);
    void* mapped = ::mmap(nullptr, map_len, prot, populate_mmap_flags(), fd, 0);
    close_if_open(fd);
    if (mapped == MAP_FAILED) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
    seg->base_ = static_cast<std::byte*>(mapped);
    seg->mapped_ = map_len;
    seg->backing_ = backing_size;

    std::uint32_t stage = kStageUninit;
    for (int attempt = 0; attempt < kOpenSpinAttempts; ++attempt) {
        stage = std::atomic_ref(seg->ready_word()).load(std::memory_order_acquire);
        if (stage == kStageReady || stage == kStageRetired) break;
        if (stage == kStageInitializing && (attempt & 255) == 255) {
            Identity probe_id{};
            std::memcpy(&probe_id, seg->base_ + kIdentityOffset, sizeof(probe_id));
            if (probe_process(probe_id.pid, probe_id.start, probe_id.pid_namespace) ==
                ProcessState::Dead) {
                return salias::detail::unexpected(Error::SessionLost);
            }
        }
        std::this_thread::yield();
    }
    if (stage != kStageReady) {
        return salias::detail::unexpected(Error::NotFound);
    }

    if (!read_magic_matches(seg->base_, layout) ||
        read_version_field(seg->base_, layout) != layout.version) {
        return salias::detail::unexpected(Error::VersionMismatch);
    }

    Identity id{};
    std::memcpy(&id, seg->base_ + kIdentityOffset, sizeof(id));
    if (id.family != layout.family || id.name_hash != name_hash(name) ||
        !valid_identity_bounds(id, backing_size)) {
        return salias::detail::unexpected(Error::VersionMismatch);
    }
    if (id.family == Family::Reliable && id.persistent() && !(id.flags & kRecoverableFlag)) {
        return salias::detail::unexpected(Error::VersionMismatch);
    }
    if (!id.persistent() && probe_process(id.pid, id.start, id.pid_namespace) == ProcessState::Dead) {
        return salias::detail::unexpected(Error::SessionLost);
    }
    seg->identity_ = id;

    const auto huge = id.huge();
    if (!huge) {
        return salias::detail::unexpected(Error::VersionMismatch);
    }
    if (*huge != HugePage::None) {
#if !defined(__linux__)
        return salias::detail::unexpected(Error::PlatformFail);
#else
        auto hdir = open_huge_dir_checked(id.directory_device, id.directory_inode, true);
        if (!hdir) return salias::detail::unexpected(hdir.error());
        seg->huge_dir_ = *hdir;
#endif
    }

    return seg;
}

Result<int> NamedSegment::open_data_fd(std::size_t index, std::size_t size) const {
    if (base_ == nullptr || index >= total_data_segments(identity_) || size == 0) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    const int open_flags = read_only_ ? O_RDONLY : O_RDWR;
    Result<int> fd = salias::detail::unexpected(Error::NotFound);
    if (is_hugetlbfs_data(identity_, index)) {
        if (huge_dir_ < 0) return salias::detail::unexpected(Error::PlatformFail);
        const std::string rel = data_huge_relname_for(identity_.family, identity_.instance, index);
        fd = open_huge_with_retry(huge_dir_, rel, open_flags);
    } else {
        const std::string shm = data_shm_name_for(identity_.family, identity_.instance, index);
        fd = open_shm_with_retry(shm, open_flags);
    }
    if (!fd) return fd;

    struct stat st {};
    const std::size_t expected =
        is_hugetlbfs_data(identity_, index) ? size : expected_backing_size(size);
    if (::fstat(*fd, &st) != 0 || st.st_size != static_cast<off_t>(expected)) {
        close_if_open(*fd);
        return salias::detail::unexpected(Error::VersionMismatch);
    }
    return fd;
}

bool NamedSegment::ready() const noexcept {
    if (base_ == nullptr) return false;
    const auto stage = std::atomic_ref(ready_word()).load(std::memory_order_acquire);
    // A Both creator binds its own endpoints before publishing the complete bridge.
    // External attachers still require kStageReady in connect().
    return stage == kStageReady || (owner_ && stage == kStageInitializing);
}

bool NamedSegment::creator_alive() const noexcept {
    if (base_ == nullptr) return false;
    if (identity_.persistent()) return true;
    if (owner_ && identity_.pid == static_cast<std::uint32_t>(::getpid())) {
        return true;
    }
    return probe_process(identity_.pid, identity_.start, identity_.pid_namespace) !=
           ProcessState::Dead;
}

bool NamedSegment::alive() const noexcept { return ready() && creator_alive(); }

}  // namespace salias::shm_detail
