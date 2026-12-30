#include "salias/latest_channel.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <limits>
#include <new>
#include <string>
#include <vector>

#include "common/ring/magic_ring.hpp"
#include "ipc/shm_lifecycle.hpp"

namespace salias::detail {
namespace {

constexpr std::uint64_t kMagic = 0x53414C4C41544531ull;  // SALLATE1
constexpr std::uint32_t kVersion = 2;

struct alignas(128) Control {
    std::uint64_t magic;
    std::uint32_t version;
    std::uint32_t ready;
    std::uint64_t schema_id;
    std::uint32_t schema_version;
    std::uint32_t payload_size;
    std::uint64_t capacity;
    std::uint64_t storage_size;
    std::uint32_t producers;
    std::uint32_t flags;
    LatestTopology topology;
    std::byte header_pad[shm_detail::kIdentityOffset - 57]{};
    shm_detail::Identity identity;
};
static_assert(sizeof(Control) == 256);
static_assert(offsetof(Control, ready) == 12);
static_assert(offsetof(Control, identity) == shm_detail::kIdentityOffset);

std::size_t round_size(std::size_t bytes, std::size_t page) noexcept {
    if (!page || bytes > std::numeric_limits<off_t>::max() - (page - 1)) return 0;
    return ring::fast_ring_detail::align_up(bytes, page);
}

shm_detail::Layout control_layout(std::size_t min_control_size, std::size_t control_size) noexcept {
    return {
        .family = shm_detail::Family::Latest,
        .magic = kMagic,
        .version = kVersion,
        .magic_size = sizeof(std::uint64_t),
        .version_offset = offsetof(Control, version),
        .flags_offset = offsetof(Control, flags),
        .ready_offset = offsetof(Control, ready),
        .wait_word_offset = std::numeric_limits<std::size_t>::max(),
        .min_length = min_control_size,
        .length = control_size,
    };
}

Error check_layout(const Control& shared, const LatestLayout& layout) noexcept {
    if (shared.schema_id != layout.schema.schema_id ||
        shared.schema_version != layout.schema.version ||
        shared.payload_size != layout.schema.payload_size) {
        return Error::SchemaMismatch;
    }
    if (shared.capacity != layout.capacity || shared.producers != layout.producers ||
        shared.storage_size != layout.storage_size || shared.topology != layout.topology) {
        return Error::BadConfig;
    }
    if (shared.identity.lanes != layout.producers ||
        shared.identity.raw != (layout.schema.typed ? 0u : 1u)) {
        return Error::VersionMismatch;
    }
    return Error::Ok;
}

struct MappedRegion {
    std::byte* base = nullptr;
    std::size_t size = 0;
    ring::MagicRing mirror;

    ~MappedRegion() {
        if (base != nullptr) {
            static_cast<void>(::munmap(base, size));
            base = nullptr;
        }
    }
    MappedRegion() = default;
    MappedRegion(const MappedRegion&) = delete;
    MappedRegion& operator=(const MappedRegion&) = delete;

    Result<void> map_fd(int fd, std::size_t length, HugePage pages, bool read_only,
                        bool mirrored) noexcept {
        size = length;
        if (mirrored) {
            auto mapping = platform::Mapping::map_shared_fd(
                fd, {.size = size, .huge = static_cast<platform::HugePage>(pages)}, read_only);
            shm_detail::close_if_open(fd);
            if (!mapping) return salias::detail::unexpected(Error::PlatformFail);
            auto ring = ring::MagicRing::create(std::move(*mapping));
            if (!ring) return salias::detail::unexpected(Error::BadConfig);
            mirror = std::move(*ring);
        } else {
            const auto prot = read_only ? PROT_READ : (PROT_READ | PROT_WRITE);
            auto* ptr = ::mmap(nullptr, size, prot, shm_detail::populate_mmap_flags(), fd, 0);
            shm_detail::close_if_open(fd);
            if (ptr == MAP_FAILED) return salias::detail::unexpected(Error::PlatformFail);
            base = static_cast<std::byte*>(ptr);
        }
        return {};
    }
};

}  // namespace

struct LatestSharedSegment::State {
    std::unique_ptr<shm_detail::NamedSegment> control;
    MappedRegion storage;
    std::unique_ptr<MappedRegion[]> data;
    std::vector<std::span<const std::byte>> views;
    std::vector<std::span<std::byte>> writable_views;
    std::size_t storage_size = 0;
    std::size_t producers = 0;
    bool read_only = true;

    shm_detail::WriterSlot& writer(std::size_t lane) const noexcept {
        auto* slots = reinterpret_cast<shm_detail::WriterSlot*>(control->base() + sizeof(Control));
        return slots[lane];
    }
};

LatestSharedSegment::LatestSharedSegment() : state_(std::make_unique<State>()) {}
LatestSharedSegment::~LatestSharedSegment() = default;

Result<std::shared_ptr<LatestSharedSegment>> LatestSharedSegment::open(
    std::string_view name, LatestLayout layout, OpenMode mode, std::optional<HugePage> create,
    ShmOptions options, bool open_existing) noexcept {
    try {
        const long page = ::sysconf(_SC_PAGESIZE);
        if (page <= 0 || !shm_detail::valid_name(name) ||
            (mode != OpenMode::ReadOnly && mode != OpenMode::ReadWrite) ||
            (create && (mode != OpenMode::ReadWrite || !shm_detail::valid_shm_options(options)))) {
            return salias::detail::unexpected(Error::BadConfig);
        }

        const auto min_control_size = round_size(sizeof(Control), static_cast<std::size_t>(page));
        if (layout.producers > (std::numeric_limits<std::size_t>::max() - sizeof(Control)) /
                                   sizeof(shm_detail::WriterSlot)) {
            return salias::detail::unexpected(Error::BadConfig);
        }
        const auto control_size =
            round_size(sizeof(Control) + layout.producers * sizeof(shm_detail::WriterSlot),
                       static_cast<std::size_t>(page));
        if (!min_control_size || !control_size) return salias::detail::unexpected(Error::BadConfig);

        if (create) {
            const HugePage req_pages = *create;
            const auto req_align = req_pages == HugePage::None ? static_cast<std::size_t>(page)
                                                               : shm_detail::huge_page_size(req_pages);
            if (!req_align || (!layout.schema.typed && layout.capacity % req_align != 0)) {
                return salias::detail::unexpected(Error::BadConfig);
            }
            if (!round_size(layout.storage_size,
                            layout.schema.typed ? req_align : static_cast<std::size_t>(page))) {
                return salias::detail::unexpected(Error::BadConfig);
            }
#if !defined(__linux__)
            if (req_pages != HugePage::None) return salias::detail::unexpected(Error::PlatformFail);
#endif
        }

        const auto seg_layout = control_layout(min_control_size, control_size);
        auto segment = std::shared_ptr<LatestSharedSegment>(new LatestSharedSegment);
        auto& state = *segment->state_;
        state.producers = layout.producers;
        state.storage_size = layout.storage_size;
        state.read_only = mode == OpenMode::ReadOnly;

        const bool raw = !layout.schema.typed;
        if (create) {
            auto created = shm_detail::NamedSegment::create(
                name, seg_layout, options, *create, static_cast<std::uint32_t>(layout.producers), raw,
                open_existing);
            if (!created) return salias::detail::unexpected(created.error());
            state.control = std::move(*created);
            if (!state.control->newly_created()) create.reset();
        } else {
            auto connected = shm_detail::NamedSegment::connect(name, seg_layout, state.read_only);
            if (!connected) return salias::detail::unexpected(connected.error());
            state.control = std::move(*connected);
        }

        auto& shared = *reinterpret_cast<Control*>(state.control->base());
        HugePage pages;
        if (create) {
            pages = *create;
            shared.schema_id = layout.schema.schema_id;
            shared.schema_version = layout.schema.version;
            shared.payload_size = layout.schema.payload_size;
            shared.capacity = layout.capacity;
            shared.storage_size = layout.storage_size;
            shared.producers = static_cast<std::uint32_t>(layout.producers);
            shared.flags = state.control->identity().flags;
            shared.topology = layout.topology;
        } else {
            const auto error = check_layout(shared, layout);
            if (error != Error::Ok) return salias::detail::unexpected(error);
            const auto decoded = state.control->identity().huge();
            if (!decoded || shared.flags != state.control->identity().flags ||
                state.control->backing_length() != control_size ||
                state.control->length() != control_size) {
                return salias::detail::unexpected(Error::VersionMismatch);
            }
            pages = *decoded;
        }

        const auto alignment = pages == HugePage::None ? static_cast<std::size_t>(page)
                                                       : shm_detail::huge_page_size(pages);
        if (!alignment || (!layout.schema.typed && layout.capacity % alignment != 0)) {
            return salias::detail::unexpected(Error::BadConfig);
        }
#if !defined(__linux__)
        if (pages != HugePage::None) return salias::detail::unexpected(Error::PlatformFail);
#endif
        const auto storage_size = round_size(
            layout.storage_size, layout.schema.typed ? alignment : static_cast<std::size_t>(page));
        auto storage_fd = create ? state.control->create_data_fd(0, storage_size)
                                 : state.control->open_data_fd(0, storage_size);
        if (!storage_fd) return salias::detail::unexpected(storage_fd.error());
        auto mapped = state.storage.map_fd(*storage_fd, storage_size,
                                           layout.schema.typed ? pages : HugePage::None,
                                           state.read_only, false);
        if (!mapped) return salias::detail::unexpected(mapped.error());

        if (raw) {
            state.data = std::make_unique<MappedRegion[]>(layout.producers);
            state.views.reserve(layout.producers);
            if (!state.read_only) state.writable_views.reserve(layout.producers);
            for (std::size_t i = 0; i < layout.producers; ++i) {
                auto& region = state.data[i];
                auto fd = create ? state.control->create_data_fd(1 + i, layout.capacity)
                                 : state.control->open_data_fd(1 + i, layout.capacity);
                if (!fd) return salias::detail::unexpected(fd.error());
                mapped = region.map_fd(*fd, layout.capacity, pages, state.read_only, true);
                if (!mapped) return salias::detail::unexpected(mapped.error());
                const auto bytes = region.mirror.slice(0, layout.capacity);
                state.views.emplace_back(bytes.data(), 2 * layout.capacity);
                if (!state.read_only) {
                    state.writable_views.emplace_back(region.mirror.slice_mut(0, layout.capacity).data(),
                                                      2 * layout.capacity);
                }
            }
        }

        if (!create) {
            if (!state.control->ready()) return salias::detail::unexpected(Error::NotFound);
            if (!state.control->creator_alive()) return salias::detail::unexpected(Error::SessionLost);
        }
        return segment;
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

Result<void> LatestSharedSegment::unlink(std::string_view name, LatestLayout layout) noexcept {
    try {
        return shm_detail::NamedSegment::unlink(
            name, control_layout(sizeof(Control), sizeof(Control)), [&layout](const std::byte* base) {
              return check_layout(*reinterpret_cast<const Control*>(base), layout);
        });
    } catch (const std::bad_alloc&) {
        return salias::detail::unexpected(Error::OutOfMemory);
    } catch (...) {
        return salias::detail::unexpected(Error::PlatformFail);
    }
}

bool LatestSharedSegment::newly_created() const noexcept {
    return state_->control != nullptr && state_->control->newly_created();
}
bool LatestSharedSegment::ready() const noexcept {
    return state_->control != nullptr && state_->control->ready();
}

std::span<const std::byte> LatestSharedSegment::storage() const noexcept {
    return {state_->storage.base, state_->storage_size};
}
std::span<std::byte> LatestSharedSegment::writable_storage() const noexcept {
    if (state_->read_only) return {};
    return {state_->storage.base, state_->storage_size};
}
std::span<const std::span<const std::byte>> LatestSharedSegment::data() const noexcept {
    return state_->views;
}
std::span<const std::span<std::byte>> LatestSharedSegment::writable_data() const noexcept {
    return state_->writable_views;
}
void LatestSharedSegment::publish_ready() noexcept {
    if (state_->control != nullptr) state_->control->publish_ready();
}
bool LatestSharedSegment::alive() const noexcept {
    return state_->control != nullptr && state_->control->alive();
}

Result<LatestSharedSegment::WriterLease> LatestSharedSegment::acquire(std::size_t lane) noexcept {
    if (state_->read_only || state_->control == nullptr || lane >= state_->producers) {
        return salias::detail::unexpected(Error::BadConfig);
    }
    if (!ready()) return salias::detail::unexpected(Error::SessionLost);
    const std::uint64_t pid_ns = state_->control->identity().pid_namespace;
    auto claimed = state_->writer(lane).acquire(pid_ns);
    if (!claimed) return salias::detail::unexpected(claimed.error());
    return WriterLease{.token = claimed->token, .takeover = claimed->takeover};
}

std::uint64_t LatestSharedSegment::activate(std::size_t lane,
                                            std::uint64_t claiming_token) noexcept {
    if (state_->read_only || state_->control == nullptr || lane >= state_->producers) {
        return claiming_token;
    }
    return state_->writer(lane).activate(claiming_token);
}

void LatestSharedSegment::release(std::size_t lane, std::uint64_t token, bool retry) noexcept {
    if (!state_->read_only && state_->control != nullptr && lane < state_->producers) {
        state_->writer(lane).release(token, retry);
    }
}

}  // namespace salias::detail
