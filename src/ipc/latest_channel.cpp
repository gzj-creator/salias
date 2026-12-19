#include "salias/latest_channel.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <limits>
#include <string>
#include <thread>
#include <vector>

#include "common/ring/magic_ring.hpp"
#include "ipc/shm_util.hpp"

namespace salias::detail {
namespace {
constexpr std::uint64_t kMagic = 0x53414C4C41544531ull;  // SALLATE1
constexpr std::uint32_t kVersion = 1;
constexpr int kOpenSpinAttempts = 100000;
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
};
static_assert(sizeof(Control) == 128 && offsetof(Control, ready) == 12);

std::size_t round_size(std::size_t bytes, std::size_t page) noexcept {
  if (!page || bytes > std::numeric_limits<off_t>::max() - (page - 1)) return 0;
  return ring::fast_ring_detail::align_up(bytes, page);
}

// 每个段只在成功独占创建后才有权清理名称。fork 子进程不能解除父进程的名称。
struct Region {
  std::string path;
  pid_t owner = 0;
  bool huge = false;
  std::byte* base = nullptr;
  std::size_t size = 0;
  std::size_t backing_size = 0;
  ring::MagicRing mirror;

  ~Region() {
    if (base) ::munmap(base, size);
    if (owner == ::getpid()) shm_detail::unlink_by_backend(path, huge);
  }
  Region() = default;
  Region(const Region&) = delete;
  Region& operator=(const Region&) = delete;

  Result<void> map(std::string name, std::size_t length, HugePage pages, bool create,
                   bool read_only, bool mirrored = false, std::size_t min_control_length = 0) {
    if (!length) return salias::detail::unexpected(Error::BadConfig);
    huge = pages != HugePage::None;
    path =
        huge ? shm_detail::join_dir(shm_detail::hugetlbfs_dir(), name.substr(1)) : std::move(name);
    size = length;
    backing_size = length;
    int fd;
    if (create) {
      fd = huge ? shm_detail::create_sized_file(path, size)
                : shm_detail::create_sized_shm(path, size);
      if (fd < 0) return salias::detail::unexpected(Error::PlatformFail);
      owner = ::getpid();
    } else {
      const int access = read_only ? O_RDONLY : O_RDWR;
      fd = huge ? ::open(path.c_str(), access | O_CLOEXEC)
                : ::shm_open(path.c_str(), access | shm_detail::kShmCloseOnExec, 0);
      if (fd < 0) return salias::detail::unexpected(errno == ENOENT ? Error::NotFound : Error::PlatformFail);
      struct stat status{};
      if (min_control_length > 0) {
        // 创建端先 shm_open 再 ftruncate；等待控制段完成截断，避免将零长竞态误判为版本不匹配。
        for (int attempt = 0; attempt < kOpenSpinAttempts; ++attempt) {
          if (::fstat(fd, &status) != 0) {
            ::close(fd);
            return salias::detail::unexpected(Error::PlatformFail);
          }
          if (status.st_size != 0) break;
          std::this_thread::yield();
        }
        if (status.st_size == 0) {
          ::close(fd);
          return salias::detail::unexpected(Error::NotFound);
        }
        if (status.st_size < static_cast<off_t>(min_control_length)) {
          ::close(fd);
          return salias::detail::unexpected(Error::VersionMismatch);
        }
        backing_size = static_cast<std::size_t>(status.st_size);
        if (backing_size != length) size = min_control_length;
      } else {
        if (::fstat(fd, &status) != 0 || status.st_size != static_cast<off_t>(size)) {
          ::close(fd);
          return salias::detail::unexpected(Error::VersionMismatch);
        }
      }
    }
    if (mirrored) {
      auto mapping = platform::Mapping::map_shared_fd(
          fd, {.size = size, .huge = static_cast<platform::HugePage>(pages)}, read_only);
      ::close(fd);
      if (!mapping) return salias::detail::unexpected(Error::PlatformFail);
      auto ring = ring::MagicRing::create(std::move(*mapping));
      if (!ring) return salias::detail::unexpected(Error::BadConfig);
      mirror = std::move(*ring);
    } else {
      const auto prot = read_only ? PROT_READ : PROT_READ | PROT_WRITE;
      auto* ptr = ::mmap(nullptr, size, prot, shm_detail::populate_mmap_flags(), fd, 0);
      ::close(fd);
      if (ptr == MAP_FAILED) return salias::detail::unexpected(Error::PlatformFail);
      base = static_cast<std::byte*>(ptr);
    }
    return {};
  }
};
}  // namespace

struct LatestSharedSegment::State {
  Region control;
  Region storage;
  std::unique_ptr<Region[]> data;
  std::vector<std::span<const std::byte>> views;
  std::vector<std::span<std::byte>> writable_views;
  std::size_t storage_size = 0;
  std::size_t producers = 0;
  bool read_only = true;

  auto ready() const noexcept {
    return std::atomic_ref(reinterpret_cast<Control*>(control.base)->ready);
  }
  auto writer(std::size_t lane) const noexcept {
    auto* ids = reinterpret_cast<std::uint32_t*>(control.base + sizeof(Control));
    return std::atomic_ref(ids[lane]);
  }
  ~State() {
    if (control.base && control.owner == ::getpid()) ready().store(2, std::memory_order_release);
  }
};

LatestSharedSegment::LatestSharedSegment() : state_(std::make_unique<State>()) {}
LatestSharedSegment::~LatestSharedSegment() = default;

Result<std::shared_ptr<LatestSharedSegment>> LatestSharedSegment::open(
    std::string_view name, LatestLayout layout, OpenMode mode, std::optional<HugePage> create) {
  const long page = ::sysconf(_SC_PAGESIZE);
  if (page <= 0 || !shm_detail::valid_name(name) ||
      (mode != OpenMode::ReadOnly && mode != OpenMode::ReadWrite) ||
      (create && mode != OpenMode::ReadWrite))
    return salias::detail::unexpected(Error::BadConfig);

  const auto min_control_size = round_size(sizeof(Control), page);
  const auto control_size =
      round_size(sizeof(Control) + layout.producers * sizeof(std::uint32_t), page);
  if (!min_control_size || !control_size) return salias::detail::unexpected(Error::BadConfig);

  if (create) {
    const HugePage req_pages = *create;
    const auto req_align = req_pages == HugePage::None ? static_cast<std::size_t>(page)
                                                       : shm_detail::huge_page_size(req_pages);
    if (!req_align || (!layout.schema.typed && layout.capacity % req_align != 0)) {
      return salias::detail::unexpected(Error::BadConfig);
    }
    if (!round_size(layout.storage_size, layout.schema.typed ? req_align : page)) {
      return salias::detail::unexpected(Error::BadConfig);
    }
#if !defined(__linux__)
    if (req_pages != HugePage::None) return salias::detail::unexpected(Error::PlatformFail);
#endif
  }

  auto segment = std::shared_ptr<LatestSharedSegment>(new LatestSharedSegment);
  auto& state = *segment->state_;
  state.producers = layout.producers;
  state.storage_size = layout.storage_size;
  state.read_only = mode == OpenMode::ReadOnly;
  const auto prefix = "/sl-" + shm_detail::encode_hex16(shm_detail::name_hash(name));
  auto mapped = state.control.map(prefix + "-c", control_size, HugePage::None, create.has_value(),
                                  state.read_only, false, create ? 0 : min_control_size);
  if (!mapped) return salias::detail::unexpected(mapped.error());
  auto& shared = create ? *::new (state.control.base) Control
                        : *reinterpret_cast<Control*>(state.control.base);
  HugePage pages;
  if (create) {
    pages = *create;
    shared.magic = kMagic;
    shared.version = kVersion;
    shared.schema_id = layout.schema.schema_id;
    shared.schema_version = layout.schema.version;
    shared.payload_size = layout.schema.payload_size;
    shared.capacity = layout.capacity;
    shared.storage_size = layout.storage_size;
    shared.producers = layout.producers;
    shared.flags = shm_detail::encode_huge_flags(pages);
    shared.topology = layout.topology;
  } else {
    for (int i = 0; i < kOpenSpinAttempts && !state.ready().load(std::memory_order_acquire); ++i) {
      std::this_thread::yield();
    }
    if (state.ready().load(std::memory_order_acquire) != 1) return salias::detail::unexpected(Error::NotFound);
    const auto decoded = shm_detail::decode_huge_flags(shared.flags);
    if (shared.magic != kMagic || shared.version != kVersion || !decoded) {
      return salias::detail::unexpected(Error::VersionMismatch);
    }
    if (shared.schema_id != layout.schema.schema_id ||
        shared.schema_version != layout.schema.version ||
        shared.payload_size != layout.schema.payload_size)
      return salias::detail::unexpected(Error::SchemaMismatch);
    if (shared.capacity != layout.capacity || shared.producers != layout.producers ||
        shared.storage_size != layout.storage_size || shared.topology != layout.topology) {
      return salias::detail::unexpected(Error::BadConfig);
    }
    if (state.control.backing_size != control_size) {
      return salias::detail::unexpected(Error::VersionMismatch);
    }
    pages = *decoded;
  }
  const auto alignment =
      pages == HugePage::None ? static_cast<std::size_t>(page) : shm_detail::huge_page_size(pages);
  if (!alignment || (!layout.schema.typed && layout.capacity % alignment != 0)) {
    return salias::detail::unexpected(Error::BadConfig);
  }
#if !defined(__linux__)
  if (pages != HugePage::None) return salias::detail::unexpected(Error::PlatformFail);
#endif
  const auto storage_size = round_size(layout.storage_size, layout.schema.typed ? alignment : page);
  mapped =
      state.storage.map(prefix + "-r", storage_size, layout.schema.typed ? pages : HugePage::None,
                        create.has_value(), state.read_only);
  if (!mapped) return salias::detail::unexpected(mapped.error());
  if (!layout.schema.typed) {
    state.data = std::make_unique<Region[]>(layout.producers);
    state.views.reserve(layout.producers);
    if (!state.read_only) state.writable_views.reserve(layout.producers);
    for (std::size_t i = 0; i < layout.producers; ++i) {
      auto& region = state.data[i];
      mapped = region.map(prefix + "-" + std::to_string(i), layout.capacity, pages,
                          create.has_value(), state.read_only, true);
      if (!mapped) return salias::detail::unexpected(mapped.error());
      const auto bytes = region.mirror.slice(0, layout.capacity);
      state.views.emplace_back(bytes.data(), 2 * layout.capacity);
      if (!state.read_only) {
        state.writable_views.emplace_back(region.mirror.slice_mut(0, layout.capacity).data(),
                                          2 * layout.capacity);
      }
    }
  }
  if (!create && state.ready().load(std::memory_order_acquire) != 1) {
    return salias::detail::unexpected(Error::NotFound);
  }
  return segment;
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
  if (state_->control.owner == ::getpid()) state_->ready().store(1, std::memory_order_release);
}
Result<std::uint32_t> LatestSharedSegment::acquire(std::size_t lane) noexcept {
  if (state_->read_only || lane >= state_->producers) return salias::detail::unexpected(Error::BadConfig);
  const auto pid = static_cast<std::uint32_t>(::getpid());
  std::uint32_t expected = 0;
  if (!state_->writer(lane).compare_exchange_strong(expected, pid, std::memory_order_acquire,
                                                    std::memory_order_relaxed)) {
    return salias::detail::unexpected(Error::NoPublisherSlots);
  }
  return pid;
}
void LatestSharedSegment::release(std::size_t lane, std::uint32_t pid) noexcept {
  if (pid == static_cast<std::uint32_t>(::getpid()) && !state_->read_only &&
      lane < state_->producers) {
    state_->writer(lane).store(0, std::memory_order_release);
  }
}
}  // namespace salias::detail
