/**
 * @file src/salias/src/fixed_channel.cpp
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
#include <thread>
#include <utility>

#include "ipc/shm_util.hpp"

namespace salias::detail {

namespace {

inline constexpr std::uint64_t kFixedMagic = 0x53414C4649584544ull;  // "SALFIXED"
inline constexpr std::uint32_t kFixedVersion = 1;
// 旧版连接者不识别保留槽，必须拒绝挂载内置桥。纯 IPC 仍发布 v1。
inline constexpr std::uint32_t kBridgeVersion = 2;
#if defined(__APPLE__)
// Darwin 限制 shm 名称为 31 字节，fstat 返回按页取整的大小。
inline constexpr auto kFixedPrefix = "/salias-f-";
#else
inline constexpr auto kFixedPrefix = "/salias-fixed-";
#endif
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
  std::uint32_t ready;  // 新建共享段由系统零填充，不能覆盖连接者正在轮询的字。
  std::uint32_t reserved = 0;
  std::uint64_t ring_mapping_size = 0;
};

static_assert(offsetof(Control, ready) < 64);

static_assert(sizeof(Control) == 128);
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

static_assert(kFixedMagic == 0x53414C4649584544ull);
static_assert(kFixedVersion == 1);
static_assert(kControlSize == 4096);

std::string control_name(std::string_view name) {
  return kFixedPrefix + shm_detail::encode_hex16(shm_detail::name_hash(name)) + "-c";
}

std::string ring_shm_name(std::string_view name) {
  return kFixedPrefix + shm_detail::encode_hex16(shm_detail::name_hash(name)) + "-r";
}

std::string huge_ring_path(std::string_view name) {
  auto directory = shm_detail::hugetlbfs_dir();
  const std::string shm_name = ring_shm_name(name);
  return shm_detail::join_dir(std::move(directory), std::string_view(shm_name).substr(1));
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

void unlink_shm_name(const std::string& name) noexcept {
  if (!name.empty()) {
    static_cast<void>(::shm_unlink(name.c_str()));
  }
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

}  // namespace

struct FixedSharedSegment::State {
  std::byte* control = nullptr;
  std::byte* ring = nullptr;
  std::size_t ring_storage_size = 0;
  std::size_t ring_mapping_size = 0;
  std::string control_name;
  std::string ring_name;
  pid_t owner_pid = 0;
  bool hugetlbfs = false;

  ~State() noexcept {
    if (owner_pid != 0 && owner_pid == ::getpid()) {
      // 先退役，再移除数据段，最后允许同名创建，避免新旧映射混用。
      std::atomic_ref(reinterpret_cast<Control*>(control)->ready).store(2, std::memory_order_release);
      shm_detail::unlink_by_backend(ring_name, hugetlbfs);
      unlink_shm_name(control_name);
    }
    if (ring != nullptr) {
      static_cast<void>(::munmap(ring, ring_mapping_size));
    }
    if (control != nullptr) {
      static_cast<void>(::munmap(control, kControlSize));
    }
  }
};

FixedSharedSegment::FixedSharedSegment() = default;
FixedSharedSegment::FixedSharedSegment(std::shared_ptr<State> state) noexcept
    : state_(std::move(state)) {}
FixedSharedSegment::FixedSharedSegment(FixedSharedSegment&&) noexcept = default;
FixedSharedSegment& FixedSharedSegment::operator=(FixedSharedSegment&&) noexcept = default;
FixedSharedSegment::~FixedSharedSegment() = default;

Result<FixedSharedSegment> FixedSharedSegment::create(std::string_view name, HugePage huge,
                                                      SchemaDescriptor schema, FixedLayout layout,
                                                      FixedBridgeSlot slot) {
  if (!shm_detail::valid_name(name) || !valid_layout(layout) || !valid_schema(schema, layout)) {
    return salias::detail::unexpected(Error::BadConfig);
  }
  const std::size_t mapping_size = mapping_size_for(layout.ring_storage_size, huge);
  if (mapping_size == 0 ||
      layout.ring_storage_size >
          static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max()) ||
      mapping_size > static_cast<std::size_t>(std::numeric_limits<off_t>::max())) {
    return salias::detail::unexpected(Error::BadConfig);
  }

  const std::string control_path = control_name(name);
  const std::string data_path = huge == HugePage::None ? ring_shm_name(name) : huge_ring_path(name);
  int control_fd = shm_detail::create_sized_shm(control_path, kControlSize);
  if (control_fd < 0) {
    return salias::detail::unexpected(Error::PlatformFail);
  }
  std::byte* control = map_region(control_fd, kControlSize);
  shm_detail::close_if_open(control_fd);
  if (control == nullptr) {
    unlink_shm_name(control_path);
    return salias::detail::unexpected(Error::PlatformFail);
  }

  int ring_fd = huge == HugePage::None ? shm_detail::create_sized_shm(data_path, mapping_size)
                                       : shm_detail::create_sized_file(data_path, mapping_size);
  if (ring_fd < 0) {
    static_cast<void>(::munmap(control, kControlSize));
    unlink_shm_name(control_path);
    return salias::detail::unexpected(Error::PlatformFail);
  }
  std::byte* ring = map_region(ring_fd, mapping_size);
  shm_detail::close_if_open(ring_fd);
  if (ring == nullptr) {
    static_cast<void>(::munmap(control, kControlSize));
    shm_detail::unlink_by_backend(data_path, huge != HugePage::None);
    unlink_shm_name(control_path);
    return salias::detail::unexpected(Error::PlatformFail);
  }

  auto* shared = ::new (control) Control;
  shared->magic = kFixedMagic;
  shared->version = slot == FixedBridgeSlot::None ? kFixedVersion : kBridgeVersion;
  shared->reserved = static_cast<std::uint32_t>(slot);
  shared->flags = shm_detail::encode_huge_flags(huge);
  shared->schema_id = schema.schema_id;
  shared->schema_version = schema.version;
  shared->payload_size = schema.payload_size;
  shared->ring_storage_size = layout.ring_storage_size;
  shared->capacity_slots = layout.capacity_slots;
  shared->producer_count = layout.producer_count;
  shared->consumer_count = layout.consumer_count;
  shared->ring_mapping_size = mapping_size;

  try {
    auto state = std::make_shared<State>();
    state->control_name = control_path;
    state->ring_name = data_path;
    state->owner_pid = ::getpid();
    state->hugetlbfs = huge != HugePage::None;
    state->control = control;
    state->ring = ring;
    state->ring_storage_size = static_cast<std::size_t>(layout.ring_storage_size);
    state->ring_mapping_size = mapping_size;
    return FixedSharedSegment(std::move(state));
  } catch (const std::bad_alloc&) {
    static_cast<void>(::munmap(ring, mapping_size));
    static_cast<void>(::munmap(control, kControlSize));
    shm_detail::unlink_by_backend(data_path, huge != HugePage::None);
    unlink_shm_name(control_path);
    return salias::detail::unexpected(Error::OutOfMemory);
  }
}

Result<FixedSharedSegment> FixedSharedSegment::connect(std::string_view name,
                                                       SchemaDescriptor schema,
                                                       FixedLayout layout) {
  if (!shm_detail::valid_name(name) || !valid_layout(layout) || !valid_schema(schema, layout)) {
    return salias::detail::unexpected(Error::BadConfig);
  }
  const std::string control_path = control_name(name);
  // 在取得映射前准备好 RAII 所有者。后续路径字符串分配失败也会释放控制段。
  auto state = std::make_shared<State>();
  std::byte* control = nullptr;
  for (int open_attempt = 0; open_attempt < 100000 && control == nullptr; ++open_attempt) {
    const int fd = ::shm_open(control_path.c_str(), O_RDWR | shm_detail::kShmCloseOnExec, 0600);
    if (fd < 0) {
      std::this_thread::yield();
      continue;
    }
    struct stat status {};
#if defined(__APPLE__)
    const auto file_size = mapping_size_for(kControlSize, HugePage::None);
#else
    constexpr auto file_size = kControlSize;
#endif
    if (::fstat(fd, &status) != 0 || status.st_size != static_cast<off_t>(file_size)) {
      shm_detail::close_if_open(fd);
      std::this_thread::yield();
      continue;
    }
    control = map_region(fd, kControlSize);
    shm_detail::close_if_open(fd);
    if (control == nullptr) {
      return salias::detail::unexpected(Error::PlatformFail);
    }

    auto* shared = reinterpret_cast<Control*>(control);
    for (int ready_attempt = 0; ready_attempt < 100000; ++ready_attempt) {
      if (std::atomic_ref(shared->ready).load(std::memory_order_acquire) != 0) {
        break;
      }
      std::this_thread::yield();
    }
    if (std::atomic_ref<std::uint32_t>(shared->ready).load(std::memory_order_acquire) != 1) {
      static_cast<void>(::munmap(control, kControlSize));
      return salias::detail::unexpected(Error::NotFound);
    }
  }
  if (control == nullptr) {
    return salias::detail::unexpected(Error::NotFound);
  }

  auto* shared = reinterpret_cast<Control*>(control);
  state->control = control;
  const auto slot = static_cast<FixedBridgeSlot>(shared->reserved);
  const bool valid_version = (shared->version == kFixedVersion && slot == FixedBridgeSlot::None) ||
      (shared->version == kBridgeVersion &&
       (slot == FixedBridgeSlot::Egress || slot == FixedBridgeSlot::Ingress));
  if (shared->magic != kFixedMagic || !valid_version) {
    return salias::detail::unexpected(Error::VersionMismatch);
  }
  if (shared->schema_id != schema.schema_id || shared->schema_version != schema.version ||
      shared->payload_size != schema.payload_size) {
    return salias::detail::unexpected(Error::SchemaMismatch);
  }
  if (shared->ring_storage_size != layout.ring_storage_size ||
      shared->capacity_slots != layout.capacity_slots ||
      shared->producer_count != layout.producer_count ||
      shared->consumer_count != layout.consumer_count) {
    return salias::detail::unexpected(Error::BadConfig);
  }
  const auto huge = shm_detail::decode_huge_flags(shared->flags);
  if (!huge || shared->ring_mapping_size != mapping_size_for(layout.ring_storage_size, *huge)) {
    return salias::detail::unexpected(Error::VersionMismatch);
  }
  if (shared->ring_mapping_size > std::numeric_limits<std::size_t>::max()) {
    return salias::detail::unexpected(Error::BadConfig);
  }

  const std::string data_path =
      *huge == HugePage::None ? ring_shm_name(name) : huge_ring_path(name);
  const int ring_fd = *huge == HugePage::None
                          ? ::shm_open(data_path.c_str(), O_RDWR | shm_detail::kShmCloseOnExec, 0600)
                          : ::open(data_path.c_str(), O_RDWR | O_CLOEXEC);
  if (ring_fd < 0) {
    return salias::detail::unexpected(Error::NotFound);
  }
  struct stat ring_status {};
  const auto ring_mapping_size = static_cast<std::size_t>(shared->ring_mapping_size);
  if (::fstat(ring_fd, &ring_status) != 0 ||
      ring_status.st_size != static_cast<off_t>(ring_mapping_size)) {
    shm_detail::close_if_open(ring_fd);
    return salias::detail::unexpected(Error::VersionMismatch);
  }
  std::byte* ring = map_region(ring_fd, ring_mapping_size);
  shm_detail::close_if_open(ring_fd);
  if (ring == nullptr) {
    return salias::detail::unexpected(Error::PlatformFail);
  }

  state->ring = ring;
  state->ring_storage_size = static_cast<std::size_t>(layout.ring_storage_size);
  state->ring_mapping_size = ring_mapping_size;
  if (std::atomic_ref(shared->ready).load(std::memory_order_acquire) != 1) {
    return salias::detail::unexpected(Error::NotFound);
  }
  return FixedSharedSegment(std::move(state));
}

FixedBridgeSlot FixedSharedSegment::bridge_slot() const noexcept {
  return static_cast<FixedBridgeSlot>(reinterpret_cast<const Control*>(state_->control)->reserved);
}

std::span<std::byte> FixedSharedSegment::ring_storage() const noexcept {
  if (state_ == nullptr || state_->ring == nullptr) {
    return {};
  }
  return std::span<std::byte>(state_->ring, state_->ring_storage_size);
}

void FixedSharedSegment::publish_ready() noexcept {
  if (state_ != nullptr && state_->control != nullptr) {
    auto* shared = reinterpret_cast<Control*>(state_->control);
    std::atomic_ref<std::uint32_t>(shared->ready).store(1, std::memory_order_release);
  }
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
