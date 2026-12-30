/**
 * @file src/ipc/fixed_channel.cpp
 * @brief FixedChannel 的具名共享内存控制段、ring 数据段与 schema 校验实现。
 */
#include "salias/fixed_channel.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <utility>

#include "ipc/shm_lifecycle.hpp"

namespace salias::detail {

namespace {

inline constexpr std::uint64_t kFixedMagic = 0x53414C4649584544ull;  // "SALFIXED"
inline constexpr std::uint32_t kFixedVersion = 3;  // 统一含创建者身份与独立桥槽字段。
inline constexpr std::size_t kControlSize = 4096;

struct alignas(64) Control {
    std::uint64_t magic = 0;
    std::uint32_t version = 0;
    std::uint32_t flags = 0;
    std::uint64_t schema_id = 0;
    std::uint32_t schema_version = 0;
    std::uint32_t payload_size = 0;
    std::uint64_t ring_storage_size = 0;
    std::uint64_t capacity_slots = 0;
    std::uint32_t producer_count = 0;
    std::uint32_t consumer_count = 0;
    std::uint32_t ready;  // 新建共享段由系统零填充，不能非原子覆盖连接者正在轮询的字。
    std::uint32_t reserved = 0;  // ShmBridgeSlot 类型。
    std::uint64_t ring_mapping_size = 0;
    FixedTopology topology{};  // 不同拓扑可能具有相同的环大小和参与者数量。
    std::byte header_pad[shm_detail::kIdentityOffset - 73]{};
    shm_detail::Identity identity{};
};

static_assert(offsetof(Control, ready) < 64);
static_assert(sizeof(Control) == 256);
static_assert(alignof(Control) == 64);
static_assert(offsetof(Control, magic) == 0);
static_assert(offsetof(Control, version) == 8);
static_assert(offsetof(Control, flags) == 12);
static_assert(offsetof(Control, schema_id) == 16);
static_assert(offsetof(Control, schema_version) == 24);
static_assert(offsetof(Control, payload_size) == 28);
static_assert(offsetof(Control, ring_storage_size) == 32);
static_assert(offsetof(Control, capacity_slots) == 40);
static_assert(offsetof(Control, producer_count) == 48);
static_assert(offsetof(Control, consumer_count) == 52);
static_assert(offsetof(Control, ready) == 56);
static_assert(offsetof(Control, reserved) == 60);
static_assert(offsetof(Control, ring_mapping_size) == 64);
static_assert(offsetof(Control, topology) == 72);
static_assert(offsetof(Control, identity) == shm_detail::kIdentityOffset);

static_assert(kFixedMagic == 0x53414C4649584544ull);
static_assert(kFixedVersion == 3);
static_assert(kControlSize == 4096);

constexpr shm_detail::Layout fixed_layout() noexcept {
    return {
        .family = shm_detail::Family::Fixed,
        .magic = kFixedMagic,
        .version = kFixedVersion,
        .magic_size = sizeof(std::uint64_t),
        .version_offset = offsetof(Control, version),
        .flags_offset = offsetof(Control, flags),
        .ready_offset = offsetof(Control, ready),
        .wait_word_offset = std::numeric_limits<std::size_t>::max(),
        .min_length = kControlSize,
        .length = kControlSize,
    };
}

std::size_t mapping_size_for(std::size_t storage_size, HugePage huge) noexcept {
    std::size_t alignment = shm_detail::huge_page_size(huge);
    if (alignment == 0) {
        if (huge != HugePage::None) return 0;
        const long page = ::sysconf(_SC_PAGESIZE);
        if (page <= 0) {
            return 0;
        }
        alignment = static_cast<std::size_t>(page);
    }
    if (storage_size == 0 || alignment == 0 ||
        storage_size > std::numeric_limits<std::size_t>::max() - (alignment - 1)) {
        return 0;
    }
    return (storage_size + alignment - 1) & ~(alignment - 1);
}

std::byte* map_region(int fd, std::size_t size) noexcept {
    void* mapped =
        ::mmap(nullptr, size, PROT_READ | PROT_WRITE, shm_detail::populate_mmap_flags(), fd, 0);
    return mapped == MAP_FAILED ? nullptr : static_cast<std::byte*>(mapped);
}

bool valid_layout(const FixedLayout& layout) noexcept {
    return layout.payload_size != 0 && layout.ring_storage_size != 0 && layout.capacity_slots >= 2 &&
           (layout.capacity_slots & (layout.capacity_slots - 1)) == 0 && layout.producer_count != 0 &&
           layout.consumer_count != 0;
}

bool valid_schema(const SchemaDescriptor& schema, const FixedLayout& layout) noexcept {
    return schema.typed && schema.schema_id != 0 && schema.version != 0 && schema.payload_size != 0 &&
           schema.payload_size == layout.payload_size;
}

bool valid_bridge_slot(ShmBridgeSlot slot) noexcept {
    return slot == ShmBridgeSlot::None || slot == ShmBridgeSlot::Egress ||
           slot == ShmBridgeSlot::Ingress;
}

// Persistent endpoints share an exclusive process lease per index. Keep these
// cold fields beyond the ring so its layout and all hot offsets stay unchanged.
std::size_t mapping_size(const FixedLayout& layout, HugePage huge, bool persistent) noexcept {
    auto size = layout.ring_storage_size;
    if (persistent) {
        const auto count = std::uint64_t{layout.producer_count} + layout.consumer_count;
        const auto extra = count * sizeof(shm_detail::WriterSlot);
        if (size % alignof(shm_detail::WriterSlot) != 0 ||
            size > std::numeric_limits<std::uint64_t>::max() - extra) return 0;
        size += extra;
    }
    if (size > std::numeric_limits<std::size_t>::max()) return 0;
    return mapping_size_for(static_cast<std::size_t>(size), huge);
}

Error check_layout(const Control& shared, SchemaDescriptor schema, const FixedLayout& layout) noexcept {
    if (!valid_bridge_slot(static_cast<ShmBridgeSlot>(shared.reserved))) return Error::VersionMismatch;
    if (shared.schema_id != schema.schema_id || shared.schema_version != schema.version ||
        shared.payload_size != schema.payload_size) return Error::SchemaMismatch;
    if (shared.ring_storage_size != layout.ring_storage_size ||
        shared.capacity_slots != layout.capacity_slots ||
        shared.producer_count != layout.producer_count || shared.consumer_count != layout.consumer_count ||
        shared.topology != layout.topology) return Error::BadConfig;
    return Error::Ok;
}

struct EndpointLease {
    std::shared_ptr<void> mapping;
    shm_detail::WriterSlot* slot = nullptr;
    std::uint64_t token = 0;

    ~EndpointLease() {
        if (slot) slot->release(token);
    }
};

}  // namespace

struct FixedSharedSegment::State {
    std::unique_ptr<shm_detail::NamedSegment> segment;
    std::byte* ring = nullptr;
    std::size_t ring_storage_size = 0;
    std::size_t ring_mapping_size = 0;
    std::uint32_t producers = 0;
    std::uint32_t consumers = 0;

    Control* control() const noexcept {
        return segment == nullptr ? nullptr : reinterpret_cast<Control*>(segment->base());
    }

    ~State() noexcept {
        if (ring != nullptr) {
            static_cast<void>(::munmap(ring, ring_mapping_size));
            ring = nullptr;
        }
    }
};

FixedSharedSegment::FixedSharedSegment() = default;
FixedSharedSegment::FixedSharedSegment(std::shared_ptr<State> state) noexcept
    : state_(std::move(state)) {}
FixedSharedSegment::FixedSharedSegment(FixedSharedSegment&&) noexcept = default;
FixedSharedSegment& FixedSharedSegment::operator=(FixedSharedSegment&&) noexcept = default;
FixedSharedSegment::~FixedSharedSegment() = default;

Result<FixedSharedSegment> FixedSharedSegment::open(
    std::string_view name, std::optional<HugePage> create, SchemaDescriptor schema,
    FixedLayout layout, ShmBridgeSlot slot, ShmOptions options, bool open_existing) noexcept {
    try {
        if (!shm_detail::valid_name(name) || !shm_detail::valid_shm_options(options) ||
            !valid_layout(layout) || !valid_schema(schema, layout) || !valid_bridge_slot(slot)) {
            return salias::detail::unexpected(Error::BadConfig);
        }

        auto segment = create ? shm_detail::NamedSegment::create(name, fixed_layout(), options, *create,
                                                                1, false, open_existing)
                              : shm_detail::NamedSegment::connect(name, fixed_layout());
        if (!segment) return salias::detail::unexpected(segment.error());

        auto state = std::make_shared<State>();
        state->segment = std::move(*segment);
        auto& control = *state->control();
        const auto& identity = state->segment->identity();
        const auto huge = identity.huge();
        if (!huge) return salias::detail::unexpected(Error::VersionMismatch);
        const auto size = mapping_size(layout, *huge, identity.persistent());
        if (!size || size > static_cast<std::size_t>(std::numeric_limits<off_t>::max())) {
            return salias::detail::unexpected(Error::BadConfig);
        }

        const bool initialize = state->segment->newly_created();
        if (initialize) {
            control.reserved = static_cast<std::uint32_t>(slot);
            control.flags = identity.flags;
            control.schema_id = schema.schema_id;
            control.schema_version = schema.version;
            control.payload_size = schema.payload_size;
            control.ring_storage_size = layout.ring_storage_size;
            control.capacity_slots = layout.capacity_slots;
            control.producer_count = layout.producer_count;
            control.consumer_count = layout.consumer_count;
            control.ring_mapping_size = size;
            control.topology = layout.topology;
        } else {
            const auto error = check_layout(control, schema, layout);
            if (error != Error::Ok) return salias::detail::unexpected(error);
            if (create && control.reserved != static_cast<std::uint32_t>(slot)) {
                return salias::detail::unexpected(Error::BadConfig);
            }
            if (control.flags != identity.flags || control.ring_mapping_size != size) {
                return salias::detail::unexpected(Error::VersionMismatch);
            }
        }

        auto fd = initialize ? state->segment->create_data_fd(0, size)
                             : state->segment->open_data_fd(0, size);
        if (!fd) return salias::detail::unexpected(fd.error());
        state->ring = map_region(*fd, size);
        shm_detail::close_if_open(*fd);
        if (!state->ring) return salias::detail::unexpected(Error::PlatformFail);
        state->ring_mapping_size = size;
        state->ring_storage_size = static_cast<std::size_t>(layout.ring_storage_size);
        state->producers = layout.producer_count;
        state->consumers = layout.consumer_count;
        if (!initialize) {
            if (!state->segment->ready()) return salias::detail::unexpected(Error::NotFound);
            if (!state->segment->creator_alive()) return salias::detail::unexpected(Error::SessionLost);
        }
        return FixedSharedSegment(std::move(state));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

Result<void> FixedSharedSegment::unlink(std::string_view name, SchemaDescriptor schema,
                                        FixedLayout layout) noexcept {
    try {
        return shm_detail::NamedSegment::unlink(name, fixed_layout(), [&](const std::byte* base) {
          return check_layout(*reinterpret_cast<const Control*>(base), schema, layout);
        });
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

bool FixedSharedSegment::newly_created() const noexcept {
    return state_ && state_->segment->newly_created();
}

Result<std::shared_ptr<void>> FixedSharedSegment::endpoint_owner(
    std::shared_ptr<void> owner, std::size_t index, bool publisher) const noexcept {
    if (!ready()) return salias::detail::unexpected(Error::SessionLost);
    const auto& id = state_->segment->identity();
    if (!id.persistent()) return owner;
    if (index >= (publisher ? state_->producers : state_->consumers)) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    auto* slots = reinterpret_cast<shm_detail::WriterSlot*>(state_->ring + state_->ring_storage_size);
    auto& slot = slots[publisher ? index : state_->producers + index];
    try {
        auto lease = std::make_shared<EndpointLease>();
        auto claim = slot.acquire(id.pid_namespace);
        if (!claim) {
            if (!publisher && claim.error() == Error::NoPublisherSlots) {
                return salias::detail::unexpected(Error::NoSubscriberSlots);
            }
            return salias::detail::unexpected(claim.error());
        }
        lease->mapping = std::move(owner);
        lease->slot = &slot;
        lease->token = slot.activate(claim->token);
        return std::shared_ptr<void>(std::move(lease));
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    }
}

ShmBridgeSlot FixedSharedSegment::bridge_slot() const noexcept {
    if (state_ == nullptr || state_->control() == nullptr) {
        return ShmBridgeSlot::None;
    }
    return static_cast<ShmBridgeSlot>(state_->control()->reserved);
}

std::span<std::byte> FixedSharedSegment::ring_storage() const noexcept {
    if (state_ == nullptr || state_->ring == nullptr) {
        return {};
    }
    return std::span<std::byte>(state_->ring, state_->ring_storage_size);
}

void FixedSharedSegment::publish_ready() noexcept {
    if (state_ != nullptr && state_->segment != nullptr) {
        state_->segment->publish_ready();
    }
}

bool FixedSharedSegment::alive() const noexcept {
    return state_ != nullptr && state_->segment != nullptr && state_->segment->alive();
}

bool FixedSharedSegment::ready() const noexcept {
    return state_ != nullptr && state_->segment != nullptr && state_->segment->ready();
}

Error map_fixed_ring_error(ring::FastRingError error) noexcept {
    switch (error) {
        case ring::FastRingError::Ok:
            return Error::Ok;
        case ring::FastRingError::BackPressured:
            return Error::BackPressured;
        case ring::FastRingError::Lagged:
            return Error::Lagged;
        case ring::FastRingError::MessageTooLarge:
            return Error::MessageTooLarge;
        case ring::FastRingError::PayloadSizeMismatch:
            return Error::PayloadSizeMismatch;
        case ring::FastRingError::RecoveryRequired:
            return Error::RecoveryRequired;
        case ring::FastRingError::BadMagic:
        case ring::FastRingError::IncompatibleLayout:
        case ring::FastRingError::AlreadyInitialized:
            return Error::VersionMismatch;
        case ring::FastRingError::InvalidArgument:
        case ring::FastRingError::UnalignedStorage:
        case ring::FastRingError::StorageTooSmall:
        case ring::FastRingError::Empty:
        case ring::FastRingError::ClaimOutstanding:
        case ring::FastRingError::ReadOutstanding:
        case ring::FastRingError::NoOutstandingClaim:
        case ring::FastRingError::NoOutstandingRead:
            return Error::BadConfig;
    }
    return Error::BadConfig;
}

}  // namespace salias::detail
