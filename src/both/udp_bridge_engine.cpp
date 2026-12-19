#include "both/udp_bridge_engine.hpp"

namespace salias::both {

std::optional<std::uint64_t> translate_egress_ttl_ns(std::uint64_t abs_deadline_ns,
                                                     std::uint64_t local_now_ns) noexcept {
  if (abs_deadline_ns == 0) return std::uint64_t{0};
  if (local_now_ns >= abs_deadline_ns) return std::nullopt;
  return abs_deadline_ns - local_now_ns;
}

Result<void> validate_both_config(const BothConfig& cfg) noexcept {
  if (cfg.shm.name.empty()) return salias::unexpected(Error::BadConfig);
  if (cfg.drive_mode != BothDriveMode::ExternalBridge && cfg.udp.channel_id == 0) {
    return salias::unexpected(Error::BadConfig);
  }
  return {};
}

}  // namespace salias::both
