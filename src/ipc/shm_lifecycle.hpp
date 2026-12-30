#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "ipc/shm_util.hpp"
#include "salias/error.hpp"

namespace salias::shm_detail {

enum class ProcessState : std::uint8_t { Alive, Dead, Unknown };

std::uint64_t current_pid_namespace() noexcept;
std::uint64_t process_start_token(std::uint32_t pid) noexcept;
ProcessState probe_process(std::uint32_t pid, std::uint64_t start,
                           std::uint64_t pid_namespace) noexcept;
bool is_registered_process_alive(std::uint32_t pid, std::uint64_t start,
                                 std::uint64_t pid_namespace) noexcept;

// Phase, dirty bit, PID and generation change in one atomic CAS.
// A claiming writer has not published its start time yet.
struct WriterSlot {
    std::uint64_t token = 0;
    std::uint64_t start = 0;

    struct Claim {
        std::uint64_t token = 0;
        bool takeover = false;
    };

    Result<Claim> acquire(std::uint64_t instance_pid_namespace) noexcept;
    std::optional<std::uint64_t> try_acquire_clean(std::uint64_t instance_pid_namespace) noexcept;
    std::uint64_t activate(std::uint64_t claiming_token) noexcept;
    std::uint64_t current_token() const noexcept;
    std::optional<std::uint64_t> abandoned_token(std::uint64_t instance_pid_namespace) const noexcept;
    bool abandoned(std::uint64_t instance_pid_namespace) const noexcept;
    bool needs_recovery_scan(std::uint64_t instance_pid_namespace) const noexcept;
    void release(std::uint64_t held, bool retry = false) noexcept;
};
static_assert(sizeof(WriterSlot) == 16);

enum class Family : std::uint32_t { Reliable = 0, Fixed = 1, Latest = 2 };

inline constexpr std::uint32_t kStageUninit = 0;
inline constexpr std::uint32_t kStageReady = 1;
inline constexpr std::uint32_t kStageRetired = 2;
inline constexpr std::uint32_t kStageInitializing = 3;

// Kept outside the huge-page encoding so older implementations reject persistent
// instances even during stale recovery. Scoped instances keep their wire image.
inline constexpr std::uint32_t kPersistentFlag = 1u << 3;
// Reliable rings with recoverable reservations are incompatible with earlier
// persistent rings. Old implementations reject this bit before mapping data.
inline constexpr std::uint32_t kRecoverableFlag = 1u << 4;

// Offset 128 is reserved in each control layout. The public name identifies the control
// object only. A fresh instance number keeps a late attach away from replacement data.
struct Identity {
    std::uint64_t instance = 0;
    std::uint64_t start = 0;
    std::uint64_t pid_namespace = 0;
    std::uint64_t name_hash = 0;
    std::uint64_t directory_device = 0;
    std::uint64_t directory_inode = 0;
    std::uint32_t pid = 0;
    std::uint32_t uid = 0;
    std::uint32_t lanes = 0;
    std::uint32_t flags = 0;
    Family family = Family::Reliable;
    std::uint32_t raw = 0;
    bool persistent() const noexcept { return (flags & kPersistentFlag) != 0; }
    std::optional<HugePage> huge() const noexcept {
        const auto allowed = persistent() && family == Family::Reliable ? kRecoverableFlag : 0u;
        return decode_huge_flags(flags & ~(kPersistentFlag | allowed));
    }
    bool operator==(const Identity&) const = default;
};
inline constexpr std::size_t kIdentityOffset = 128;
static_assert(sizeof(Identity) == 72);

struct Layout {
    Family family = Family::Reliable;
    std::uint64_t magic = 0;
    std::uint32_t version = 0;
    std::size_t magic_size = 8;
    std::size_t version_offset = 8;
    std::size_t flags_offset = 0;
    std::size_t ready_offset = 0;
    std::size_t wait_word_offset = std::numeric_limits<std::size_t>::max();
    std::size_t min_length = 0;
    std::size_t length = 0;
};

std::string control_shm_name_for(Family family, std::string_view name);
std::string data_shm_name_for(Family family, std::uint64_t instance, std::size_t index);
std::string data_huge_relname_for(Family family, std::uint64_t instance, std::size_t index);

// White-box fault injection hook used only by lifecycle crash tests (cold path only).
enum class FaultPoint : std::uint8_t {
    AfterIntentWrite,
    AfterControlOpen,
    AfterControlTruncate,
    AfterInitPublish,
    AfterFirstDataCreate,
    DuringRetireAfterFirstDataUnlink,
    BeforeRecoveredTailPublish,
};
using FaultHook = void (*)(FaultPoint) noexcept;
void set_fault_hook_for_testing(FaultHook hook) noexcept;
void before_recovered_tail_publish() noexcept;
void set_next_instance_for_testing(std::uint64_t instance) noexcept;

class NamedSegment {
public:
    static Result<std::unique_ptr<NamedSegment>> create(std::string_view name, Layout layout,
                                                        ShmOptions options, HugePage huge,
                                                        std::uint32_t lanes, bool raw,
                                                        bool open_existing);
    static Result<std::unique_ptr<NamedSegment>> connect(std::string_view name, Layout layout,
                                                         bool read_only = false);
    using Check = std::function<Error(const std::byte*)>;
    static Result<void> unlink(std::string_view name, Layout layout, const Check& check);
    ~NamedSegment();
    NamedSegment(const NamedSegment&) = delete;
    NamedSegment& operator=(const NamedSegment&) = delete;

    // Latest uses index 0 for the descriptor ring, followed by one byte arena per raw lane.
    Result<int> create_data_fd(std::size_t index, std::size_t size);
    Result<int> open_data_fd(std::size_t index, std::size_t size) const;
    void publish_ready() noexcept;
    bool newly_created() const noexcept { return owner_; }
    // Persistent channels stay live independently of the original creator.
    bool alive() const noexcept;
    // One atomic load. A local bridge may bind during initialization.
    bool ready() const noexcept;
    // Cold path: checks creator liveness for scoped segments only.
    bool creator_alive() const noexcept;
    std::byte* base() const noexcept { return base_; }
    std::size_t length() const noexcept { return mapped_; }
    std::size_t backing_length() const noexcept { return backing_; }
    const Identity& identity() const noexcept { return identity_; }

private:
    NamedSegment(std::string_view name, Layout layout, bool read_only);
    void release_creation_lock(bool remove_intent) noexcept;
    void retire_control_word() noexcept;
    std::uint32_t& ready_word() const noexcept;

    Layout layout_{};
    std::string public_name_;
    std::string control_;
    Identity identity_{};
    std::byte* base_ = nullptr;
    std::size_t mapped_ = 0;
    std::size_t backing_ = 0;
    std::size_t created_ = 0;
    int huge_dir_ = -1;
    int run_dir_ = -1;
    int lock_fd_ = -1;
    pid_t lock_owner_pid_ = 0;
    mode_t permissions_ = 0600;
    bool read_only_ = false;
    bool owner_ = false;
    bool published_ = false;
};

}  // namespace salias::shm_detail
