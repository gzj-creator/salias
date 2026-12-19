#include "salias/detail/udp/udp_channel.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unistd.h>
#include <vector>

#include "common/platform/mapping.hpp"
#include "common/ring/magic_ring.hpp"
#include "udp/udp_mpmc_engine.hpp"
#include "udp/udp_mpsc_engine.hpp"
#include "udp/udp_socket.hpp"
#include "udp/udp_spmc_engine.hpp"
#include "udp/udp_spsc_engine.hpp"

namespace salias::detail::udp {

namespace {

std::size_t system_page_bytes() noexcept {
  const long p = ::sysconf(_SC_PAGESIZE);
  return (p > 0) ? static_cast<std::size_t>(p) : 4096u;
}

Result<std::size_t> normalize_ring_bytes(std::size_t requested) noexcept {
  if (requested == 0 || !std::has_single_bit(requested)) {
    return salias::unexpected(Error::BadConfig);
  }
  const std::size_t page = system_page_bytes();
  return std::max(requested, std::bit_ceil(page));
}

Result<void> validate_common_udp_config(const UdpConfig& cfg, bool is_single_producer,
                                        bool is_single_consumer, bool is_ordered_mode) noexcept {
  if (cfg.channel_id == 0) return salias::unexpected(Error::BadConfig);
  if (cfg.mtu_bytes < 96u || cfg.mtu_bytes > salias::udp::kMaxSludDatagramBytes) {
    return salias::unexpected(Error::BadConfig);
  }
  if (cfg.num_producers == 0 || cfg.num_consumers == 0) {
    return salias::unexpected(Error::BadConfig);
  }
  if (is_single_producer && (cfg.num_producers != 1 || cfg.producer_id != 0)) {
    return salias::unexpected(Error::BadConfig);
  }
  if (is_single_consumer && cfg.num_consumers != 1) {
    return salias::unexpected(Error::BadConfig);
  }
  if (cfg.producer_id >= cfg.num_producers) {
    return salias::unexpected(Error::BadConfig);
  }
  // 跨机纯 UDP 多生产者不伪造无共享原子的跨主机全局全序（OrderedMpsc/OrderedMpmc 多写者通过 Both 干线或定序节点提供）
  if (is_ordered_mode && cfg.num_producers > 1) {
    return salias::unexpected(Error::BadConfig);
  }
  auto local_ep = salias::udp::parse_ipv4_endpoint(cfg.local, /*allow_zero_port=*/true);
  if (!local_ep) return salias::unexpected(local_ep.error());
  if (!cfg.peer.address.empty() || cfg.peer.port != 0) {
    auto peer_ep = salias::udp::parse_ipv4_endpoint(cfg.peer, /*allow_zero_port=*/true);
    if (!peer_ep) return salias::unexpected(peer_ep.error());
  }
  for (const auto& up : cfg.unicast_peers) {
    auto parsed = salias::udp::parse_ipv4_endpoint(up, /*allow_zero_port=*/false);
    if (!parsed) return salias::unexpected(parsed.error());
  }
  if (cfg.fanout == UdpFanout::Multicast) {
    auto group_ep = salias::udp::parse_ipv4_endpoint(cfg.peer, /*allow_zero_port=*/false);
    if (!group_ep || !salias::udp::is_multicast_ipv4(*group_ep)) {
      return salias::unexpected(Error::BadConfig);
    }
  }
  if (auto sh = salias::udp::validate_port_sharding_config(cfg); !sh) {
    return salias::unexpected(sh.error());
  }
  return {};
}

struct DoubleMappedBuffer {
  ring::MagicRing magic_ring;
  explicit DoubleMappedBuffer(ring::MagicRing r) noexcept : magic_ring(std::move(r)) {}
};

Result<std::pair<std::shared_ptr<void>, std::byte*>> allocate_double_mapped_ring(
    std::size_t ring_bytes) {
  auto mapped = platform::Mapping::create(platform::MapOptions{.size = ring_bytes});
  if (!mapped) return salias::unexpected(Error::PlatformFail);
  auto mring = ring::MagicRing::create(std::move(*mapped));
  if (!mring) return salias::unexpected(Error::BadConfig);
  std::byte* base = mring->slice_mut(0, ring_bytes).data();
  auto holder = std::make_shared<DoubleMappedBuffer>(std::move(*mring));
  return std::make_pair(std::shared_ptr<void>(std::move(holder)), base);
}

Result<std::pair<salias::udp::UdpSocket, salias::udp::Ipv4Endpoint>> open_endpoint_socket(
    const UdpConfig& cfg, bool is_tx, bool single_peer_connect) noexcept {
  salias::udp::Ipv4Endpoint peer_ep{};
  if (cfg.peer.port != 0) {
    auto parsed = salias::udp::parse_ipv4_endpoint(cfg.peer, /*allow_zero_port=*/false);
    if (!parsed) return salias::unexpected(parsed.error());
    peer_ep = *parsed;
  }

  if (cfg.fanout == UdpFanout::Multicast) {
    if (!peer_ep.valid_port() || !salias::udp::is_multicast_ipv4(peer_ep)) {
      return salias::unexpected(Error::BadConfig);
    }
    if (is_tx) {
      const EndpointAddress& bind_addr =
          (cfg.control_local.port != 0 || !cfg.control_local.address.empty()) ? cfg.control_local
                                                                              : cfg.local;
      auto sock = salias::udp::UdpSocket::open_multicast_tx(
          bind_addr, cfg.multicast_interface, cfg.multicast_ttl, cfg.multicast_loop, cfg.busy_poll);
      if (!sock) return salias::unexpected(sock.error());
      return std::make_pair(std::move(*sock), peer_ep);
    }
    auto sock = salias::udp::UdpSocket::open_multicast_rx(cfg.local, cfg.peer,
                                                          cfg.multicast_interface, cfg.busy_poll);
    if (!sock) return salias::unexpected(sock.error());
    return std::make_pair(std::move(*sock), peer_ep);
  }

  auto sock = salias::udp::UdpSocket::open_unicast(cfg.local, /*reuse_port=*/false, cfg.busy_poll);
  if (!sock) return salias::unexpected(sock.error());

  if (single_peer_connect && peer_ep.valid_port() && cfg.fanout == UdpFanout::Unicast) {
    if (auto c = sock->connect_peer(peer_ep); !c) {
      return salias::unexpected(c.error());
    }
  }
  return std::make_pair(std::move(*sock), peer_ep);
}

}  // namespace

struct TxCoreHolder {
  std::unique_ptr<salias::udp::UdpSingleStreamTxCore> spsc;
  std::unique_ptr<salias::udp::UdpSpmcTxCore> spmc;

  explicit TxCoreHolder(std::unique_ptr<salias::udp::UdpSingleStreamTxCore> p) noexcept
      : spsc(std::move(p)) {}
  explicit TxCoreHolder(std::unique_ptr<salias::udp::UdpSpmcTxCore> p) noexcept
      : spmc(std::move(p)) {}

  template <class Fn>
  decltype(auto) dispatch(Fn&& fn) noexcept {
    if (spsc) return fn(*spsc);
    return fn(*spmc);
  }
  template <class Fn>
  decltype(auto) dispatch(Fn&& fn) const noexcept {
    if (spsc) return fn(*spsc);
    return fn(*spmc);
  }
};

struct UdpVarTxImpl {
  UdpVarTxRing ring;
  TxCoreHolder engine;

  UdpVarTxImpl(UdpVarTxRing r, TxCoreHolder e) noexcept
      : ring(std::move(r)), engine(std::move(e)) {
    engine.dispatch([this](auto& core) noexcept { core.bind_var_ring(&ring); });
  }
};

struct UdpVarRxImpl {
  std::vector<UdpVarRxRing> lanes;
  std::vector<std::uint64_t> last_sm_pos;
  salias::udp::UdpStreamRxCore engine;

  UdpVarRxImpl(std::vector<UdpVarRxRing> l, salias::udp::UdpStreamRxCore e)
      : lanes(std::move(l)), last_sm_pos(lanes.size(), 0), engine(std::move(e)) {
    engine.bind_var_lanes(lanes);
  }
};

struct UdpVarChannelImpl {
  Mode mode = Mode::FifoSpsc;
  UdpConfig config{};
  SchemaDescriptor schema{};
  std::size_t ring_bytes = 0;
  bool is_connect = false;

  std::mutex mu;
  salias::udp::UdpSocket prebound_sock;
  EndpointAddress cached_local{};
  std::atomic<std::uint32_t> active_remote_consumers{0};
  std::vector<bool> pub_claimed;
  std::vector<bool> sub_claimed;
};

struct UdpFixedTxImpl {
  TxCoreHolder engine;
  explicit UdpFixedTxImpl(TxCoreHolder e) noexcept : engine(std::move(e)) {}
};

struct UdpFixedRxImpl {
  salias::udp::UdpStreamRxCore engine;
  explicit UdpFixedRxImpl(salias::udp::UdpStreamRxCore e) noexcept : engine(std::move(e)) {}
};

struct UdpFixedChannelImpl {
  std::uint8_t topology = 0;
  UdpConfig config{};
  SchemaDescriptor schema{};
  std::size_t capacity_slots = 0;
  std::size_t producer_count = 1;
  std::size_t consumer_count = 1;
  bool is_connect = false;

  std::mutex mu;
  salias::udp::UdpSocket prebound_sock;
  EndpointAddress cached_local{};
  std::atomic<std::uint32_t> active_remote_consumers{0};
  std::vector<bool> pub_claimed;
  std::vector<bool> sub_claimed;
};

std::uint64_t udp_monotonic_now_ns() noexcept { return salias::udp::now_monotonic_ns(); }

// ───────────────────── Variable-Length Channel UDP Hooks ─────────────────────

Result<std::shared_ptr<UdpVarChannelImpl>> open_var_udp_channel(Mode mode, const UdpConfig& config,
                                                                SchemaDescriptor schema,
                                                                bool is_connect) {
  const bool single_prod = (mode == Mode::FifoSpsc || mode == Mode::FifoSpmc);
  const bool single_cons =
      (mode == Mode::FifoSpsc || mode == Mode::FifoMpsc || mode == Mode::OrderedMpsc);
  const bool ordered = (mode == Mode::OrderedMpsc || mode == Mode::OrderedMpmc);

  if (auto v = validate_common_udp_config(config, single_prod, single_cons, ordered); !v) {
    return salias::unexpected(v.error());
  }
  auto rbytes = normalize_ring_bytes(config.ring_bytes);
  if (!rbytes) return salias::unexpected(rbytes.error());

  if (schema.typed) {
    const std::size_t frame_sz = var_frame_bytes(schema.payload_size, false);
    if (frame_sz > *rbytes) return salias::unexpected(Error::BadConfig);
  }

  try {
    auto impl = std::make_shared<UdpVarChannelImpl>();
    impl->mode = mode;
    impl->config = config;
    impl->schema = schema;
    impl->ring_bytes = *rbytes;
    impl->is_connect = is_connect;
    impl->pub_claimed.assign(config.num_producers, false);
    impl->sub_claimed.assign(config.num_consumers, false);

    // 预绑定主套接字以立即解析 local.port == 0 临时端口供 local_endpoint() 查询！
    if (config.fanout != UdpFanout::Multicast) {
      auto sock_pair = open_endpoint_socket(config, /*is_tx=*/is_connect,
                                            /*single_peer_connect=*/single_prod && single_cons);
      if (!sock_pair) return salias::unexpected(sock_pair.error());
      impl->cached_local = sock_pair->first.local_endpoint();
      impl->prebound_sock = std::move(sock_pair->first);
    } else {
      impl->cached_local = config.local;
      if (impl->cached_local.port == 0) impl->cached_local.port = config.peer.port;
    }
    return impl;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

EndpointAddress var_udp_local_endpoint(const UdpVarChannelImpl* ch) noexcept {
  return ch ? ch->cached_local : EndpointAddress{};
}
std::size_t var_udp_capacity(const UdpVarChannelImpl* ch) noexcept {
  return ch ? ch->ring_bytes : 0u;
}
Profile var_udp_profile(const UdpVarChannelImpl* ch) noexcept {
  return ch ? ch->config.profile : Profile::Throughput;
}
std::size_t var_udp_publication_window(const UdpVarChannelImpl* ch) noexcept {
  return ch ? ch->ring_bytes : 0u;
}
std::uint32_t var_udp_connected_consumers(const UdpVarChannelImpl* ch) noexcept {
  return ch ? ch->active_remote_consumers.load(std::memory_order_relaxed) : 0u;
}

Result<VarTxBinding> open_var_udp_publisher(const std::shared_ptr<UdpVarChannelImpl>& ch,
                                            std::size_t producer_index) noexcept {
  if (!ch) return salias::unexpected(Error::BadConfig);
  try {
    std::lock_guard<std::mutex> lock(ch->mu);
    std::size_t idx = producer_index;
    if (idx == ~std::size_t{0}) {
      if (ch->config.producer_id < ch->pub_claimed.size() &&
          !ch->pub_claimed[ch->config.producer_id]) {
        idx = ch->config.producer_id;
      } else {
        idx = ch->pub_claimed.size();
        for (std::size_t i = 0; i < ch->pub_claimed.size(); ++i) {
          if (!ch->pub_claimed[i]) {
            idx = i;
            break;
          }
        }
        if (idx >= ch->pub_claimed.size()) return salias::unexpected(Error::NoPublisherSlots);
      }
    } else if (idx == 0 && ch->config.producer_id > 0 && ch->config.producer_id < ch->pub_claimed.size() &&
               !ch->pub_claimed[ch->config.producer_id]) {
      idx = ch->config.producer_id;
    }
    if (idx >= ch->pub_claimed.size()) return salias::unexpected(Error::BadConfig);
    if (ch->pub_claimed[idx]) return salias::unexpected(Error::NoPublisherSlots);

    salias::udp::UdpSocket sock;
    salias::udp::Ipv4Endpoint peer_ep{};
    const bool single_cons =
        (ch->mode == Mode::FifoSpsc || ch->mode == Mode::FifoMpsc || ch->mode == Mode::OrderedMpsc);
    const bool use_spmc = (ch->config.fanout != UdpFanout::Unicast) ||
                          !ch->config.unicast_peers.empty() || (ch->config.num_consumers > 1);
    // SPSC 与 MPSC 单播发送端每写者独占独立 socket 并 connect 对端，消除路由查表与内核 sk_lock 争用！
    const bool tx_connect = single_cons && !use_spmc && (ch->config.fanout == UdpFanout::Unicast);
    const std::uint16_t shard_off = salias::udp::compute_shard_port_offset(ch->config, idx);

    if (idx == 0 && ch->prebound_sock.valid() && shard_off == 0) {
      sock = std::move(ch->prebound_sock);
      if (ch->config.peer.port != 0) {
        auto parsed = salias::udp::parse_ipv4_endpoint(ch->config.peer, false);
        if (!parsed) return salias::unexpected(parsed.error());
        peer_ep = *parsed;
        if (tx_connect && !sock.is_connected()) {
          if (auto c = sock.connect_peer(peer_ep); !c) return salias::unexpected(c.error());
        }
      }
    } else {
      UdpConfig lane_cfg = ch->config;
      if (idx > 0 && lane_cfg.local.port != 0) {
        lane_cfg.local.port = 0;  // 多生产者每 lane 独占独立源端口，消除内核 sk_lock 争用
      }
      if (shard_off != 0 && lane_cfg.peer.port != 0) {
        auto shifted = salias::udp::shift_endpoint_port(lane_cfg.peer, shard_off);
        if (!shifted) return salias::unexpected(shifted.error());
        lane_cfg.peer = *shifted;
      }
      auto opened = open_endpoint_socket(lane_cfg, /*is_tx=*/true, tx_connect);
      if (!opened) return salias::unexpected(opened.error());
      sock = std::move(opened->first);
      peer_ep = opened->second;
      if (ch->cached_local.port == 0) ch->cached_local = sock.local_endpoint();
    }

    auto dm = allocate_double_mapped_ring(ch->ring_bytes);
    if (!dm) return salias::unexpected(dm.error());

    UdpVarTxRing tx_ring(dm->first, dm->second, ch->ring_bytes, static_cast<std::uint16_t>(idx));
    const std::uint32_t wire_mode =
        salias::udp::encode_wire_family_mode(false, static_cast<std::uint8_t>(ch->mode));

    std::shared_ptr<UdpVarTxImpl> tx_impl;
    if (!use_spmc) {
      auto core = std::make_unique<salias::udp::UdpSingleStreamTxCore>(
          ch->config, ch->schema, wire_mode, /*is_fixed=*/false, /*unit_bytes=*/1u, ch->ring_bytes,
          std::move(sock), peer_ep, static_cast<std::uint16_t>(idx), &ch->active_remote_consumers);
      tx_impl = std::make_shared<UdpVarTxImpl>(std::move(tx_ring), TxCoreHolder(std::move(core)));
    } else {
      auto peers = salias::udp::resolve_sharded_unicast_peers(ch->config, idx);
      if (!peers) return salias::unexpected(peers.error());
      auto core = std::make_unique<salias::udp::UdpSpmcTxCore>(
          ch->config, ch->schema, wire_mode, /*is_fixed=*/false, /*unit_bytes=*/1u, ch->ring_bytes,
          std::move(sock), peer_ep, *peers, static_cast<std::uint16_t>(idx),
          &ch->active_remote_consumers);
      tx_impl = std::make_shared<UdpVarTxImpl>(std::move(tx_ring), TxCoreHolder(std::move(core)));
    }

    tx_impl->engine.dispatch([](auto& core) noexcept { core.send_initial_hello(); });
    ch->pub_claimed[idx] = true;

    VarTxBinding out{};
    out.handle = tx_impl;
    out.ring = &tx_impl->ring;
    out.max_payload_bytes =
        tx_impl->engine.dispatch([](const auto& core) noexcept { return core.max_payload_bytes(); });
    out.profile = ch->config.profile;
    return out;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

Result<void> step_var_udp_tx(UdpVarTxImpl* tx, bool flush_now) noexcept {
  if (!tx) return salias::unexpected(Error::BadConfig);
  return tx->engine.dispatch([flush_now](auto& core) noexcept { return core.step(flush_now); });
}
Error var_udp_tx_sticky_error(const UdpVarTxImpl* tx) noexcept {
  if (!tx) return Error::BadConfig;
  return tx->engine.dispatch([](const auto& core) noexcept { return core.sticky_error(); });
}
int var_udp_tx_native_handle(const UdpVarTxImpl* tx) noexcept {
  if (!tx) return -1;
  return tx->engine.dispatch([](const auto& core) noexcept { return core.native_handle(); });
}
std::chrono::nanoseconds var_udp_tx_next_timeout(const UdpVarTxImpl* tx) noexcept {
  if (!tx) return std::chrono::nanoseconds::zero();
  return tx->engine.dispatch([](const auto& core) noexcept { return core.next_timeout(); });
}
Result<void> var_udp_tx_wait_ready(UdpVarTxImpl* tx, std::chrono::milliseconds timeout) noexcept {
  if (!tx) return salias::unexpected(Error::BadConfig);
  return tx->engine.dispatch([timeout](auto& core) noexcept { return core.wait_ready(timeout); });
}

Result<VarRxBinding> open_var_udp_subscriber(const std::shared_ptr<UdpVarChannelImpl>& ch,
                                             std::size_t consumer_index) noexcept {
  if (!ch) return salias::unexpected(Error::BadConfig);
  try {
    std::lock_guard<std::mutex> lock(ch->mu);
    std::size_t idx = consumer_index;
    if (idx == ~std::size_t{0}) {
      idx = ch->sub_claimed.size();
      for (std::size_t i = 0; i < ch->sub_claimed.size(); ++i) {
        if (!ch->sub_claimed[i]) {
          idx = i;
          break;
        }
      }
      if (idx >= ch->sub_claimed.size()) return salias::unexpected(Error::NoSubscriberSlots);
    }
    if (idx >= ch->sub_claimed.size()) return salias::unexpected(Error::BadConfig);
    if (ch->sub_claimed[idx]) return salias::unexpected(Error::NoSubscriberSlots);

    salias::udp::UdpSocket sock;
    salias::udp::Ipv4Endpoint peer_ep{};
    const bool single_stream =
        (ch->mode == Mode::FifoSpsc) && (ch->config.fanout == UdpFanout::Unicast);

    if (ch->prebound_sock.valid()) {
      sock = std::move(ch->prebound_sock);
      if (ch->config.peer.port != 0) {
        auto parsed = salias::udp::parse_ipv4_endpoint(ch->config.peer, false);
        if (!parsed) return salias::unexpected(parsed.error());
        peer_ep = *parsed;
        if (single_stream && !sock.is_connected()) {
          if (auto c = sock.connect_peer(peer_ep); !c) return salias::unexpected(c.error());
        }
      }
    } else {
      UdpConfig sub_cfg = ch->config;
      if (idx > 0 && sub_cfg.fanout != UdpFanout::Multicast && sub_cfg.local.port != 0) {
        sub_cfg.local.port = 0;
      }
      auto opened = open_endpoint_socket(sub_cfg, /*is_tx=*/false, single_stream);
      if (!opened) return salias::unexpected(opened.error());
      sock = std::move(opened->first);
      peer_ep = opened->second;
      if (ch->cached_local.port == 0) ch->cached_local = sock.local_endpoint();
    }

    const std::uint16_t bound_base_port =
        (ch->config.fanout == UdpFanout::Multicast)
            ? (ch->config.local.port != 0 ? ch->config.local.port : ch->config.peer.port)
            : sock.local_endpoint().port;
    auto sharded_extras = salias::udp::open_sharded_rx_extras(ch->config, bound_base_port);
    if (!sharded_extras) return salias::unexpected(sharded_extras.error());

    const std::size_t num_lanes = ch->config.num_producers;
    std::vector<UdpVarRxRing> lanes;
    lanes.reserve(num_lanes);
    for (std::size_t p = 0; p < num_lanes; ++p) {
      auto dm = allocate_double_mapped_ring(ch->ring_bytes);
      if (!dm) return salias::unexpected(dm.error());
      lanes.emplace_back(dm->first, dm->second, ch->ring_bytes, static_cast<std::uint16_t>(p));
    }

    salias::udp::UdpStreamRxCore core(
        ch->config, ch->schema,
        salias::udp::encode_wire_family_mode(false, static_cast<std::uint8_t>(ch->mode)),
        /*is_fixed=*/false, ch->ring_bytes, num_lanes, std::move(sock), peer_ep,
        ch->config.fanout == UdpFanout::Multicast);
    if (!sharded_extras->sockets.empty()) {
      core.attach_sharded_sockets(std::move(sharded_extras->sockets),
                                  std::move(sharded_extras->mcast_peers));
    }

    auto rx_impl = std::make_shared<UdpVarRxImpl>(std::move(lanes), std::move(core));
    ch->sub_claimed[idx] = true;

    VarRxBinding out{};
    out.handle = rx_impl;
    out.lanes = rx_impl->lanes;
    out.last_sm_pos = rx_impl->last_sm_pos.data();
    out.sm_threshold_bytes = std::max<std::size_t>(1024u, ch->ring_bytes / 4u);
    out.profile = ch->config.profile;
    return out;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

Result<std::uint64_t> pump_var_udp_rx(UdpVarRxImpl* rx) noexcept {
  if (!rx) return salias::unexpected(Error::BadConfig);
  return rx->engine.pump();
}
Error var_udp_rx_sticky_error(const UdpVarRxImpl* rx) noexcept {
  return rx ? rx->engine.sticky_error() : Error::BadConfig;
}
void notify_var_udp_rx_consumed(UdpVarRxImpl* rx, std::size_t lane_index,
                                std::uint64_t consumed_pos) noexcept {
  if (rx) rx->engine.notify_consumed(lane_index, consumed_pos);
}
int var_udp_rx_native_handle(const UdpVarRxImpl* rx) noexcept {
  return rx ? rx->engine.native_handle() : -1;
}
std::chrono::nanoseconds var_udp_rx_next_timeout(const UdpVarRxImpl* rx) noexcept {
  return rx ? rx->engine.next_timeout() : std::chrono::nanoseconds::zero();
}
Result<void> var_udp_rx_wait_ready(UdpVarRxImpl* rx, std::chrono::milliseconds timeout) noexcept {
  if (!rx) return salias::unexpected(Error::BadConfig);
  return rx->engine.wait_ready(timeout);
}

// ───────────────────────── FixedChannel UDP Hooks ─────────────────────────

Result<std::shared_ptr<UdpFixedChannelImpl>> open_fixed_udp_channel(
    std::uint8_t topology, const UdpConfig& config, SchemaDescriptor schema,
    std::size_t capacity_slots, std::size_t producer_count, std::size_t consumer_count,
    bool is_connect) {
  UdpConfig norm = config;
  norm.num_producers = static_cast<std::uint16_t>(producer_count);
  norm.num_consumers = static_cast<std::uint16_t>(consumer_count);

  const auto topo = static_cast<FixedTopology>(topology);
  const bool single_prod = (topo == FixedTopology::Spsc || topo == FixedTopology::Spmc);
  const bool single_cons = (topo == FixedTopology::Spsc || topo == FixedTopology::Mpsc);

  if (auto v = validate_common_udp_config(norm, single_prod, single_cons, false); !v) {
    return salias::unexpected(v.error());
  }
  const std::size_t overhead =
      salias::udp::kSludHeaderBytes + (norm.enable_crc32c ? salias::udp::kSludCrcBytes : 0u);
  if (schema.payload_size == 0 || norm.mtu_bytes < overhead + schema.payload_size) {
    return salias::unexpected(Error::MessageTooLarge);
  }

  try {
    auto impl = std::make_shared<UdpFixedChannelImpl>();
    impl->topology = topology;
    impl->config = norm;
    impl->schema = schema;
    impl->capacity_slots = capacity_slots;
    impl->producer_count = producer_count;
    impl->consumer_count = consumer_count;
    impl->is_connect = is_connect;
    impl->pub_claimed.assign(producer_count, false);
    impl->sub_claimed.assign(consumer_count, false);

    if (norm.fanout != UdpFanout::Multicast) {
      auto sock_pair = open_endpoint_socket(norm, /*is_tx=*/is_connect,
                                            /*single_peer_connect=*/single_prod && single_cons);
      if (!sock_pair) return salias::unexpected(sock_pair.error());
      impl->cached_local = sock_pair->first.local_endpoint();
      impl->prebound_sock = std::move(sock_pair->first);
    } else {
      impl->cached_local = norm.local;
      if (impl->cached_local.port == 0) impl->cached_local.port = norm.peer.port;
    }
    return impl;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

EndpointAddress fixed_udp_local_endpoint(const UdpFixedChannelImpl* ch) noexcept {
  return ch ? ch->cached_local : EndpointAddress{};
}
std::uint32_t fixed_udp_connected_consumers(const UdpFixedChannelImpl* ch) noexcept {
  return ch ? ch->active_remote_consumers.load(std::memory_order_relaxed) : 0u;
}

Result<std::shared_ptr<UdpFixedTxImpl>> open_fixed_udp_publisher(
    const std::shared_ptr<UdpFixedChannelImpl>& ch, std::size_t producer_index,
    FixedTxRingOps ring_ops) noexcept {
  if (!ch || producer_index >= ch->producer_count) return salias::unexpected(Error::BadConfig);
  try {
    std::lock_guard<std::mutex> lock(ch->mu);
    if (ch->pub_claimed[producer_index]) return salias::unexpected(Error::NoPublisherSlots);

    salias::udp::UdpSocket sock;
    salias::udp::Ipv4Endpoint peer_ep{};
    const auto topo = static_cast<FixedTopology>(ch->topology);
    const bool single_cons = (topo == FixedTopology::Spsc || topo == FixedTopology::Mpsc);
    const bool use_spmc =
        (ch->config.fanout != UdpFanout::Unicast) || !ch->config.unicast_peers.empty();
    const bool tx_connect = single_cons && !use_spmc && (ch->config.fanout == UdpFanout::Unicast);
    const std::uint16_t shard_off = salias::udp::compute_shard_port_offset(ch->config, producer_index);

    if (producer_index == 0 && ch->prebound_sock.valid() && shard_off == 0) {
      sock = std::move(ch->prebound_sock);
      if (ch->config.peer.port != 0) {
        auto parsed = salias::udp::parse_ipv4_endpoint(ch->config.peer, false);
        if (!parsed) return salias::unexpected(parsed.error());
        peer_ep = *parsed;
        if (tx_connect && !sock.is_connected()) {
          if (auto c = sock.connect_peer(peer_ep); !c) return salias::unexpected(c.error());
        }
      }
    } else {
      UdpConfig lane_cfg = ch->config;
      if (producer_index > 0 && lane_cfg.local.port != 0) lane_cfg.local.port = 0;
      if (shard_off != 0 && lane_cfg.peer.port != 0) {
        auto shifted = salias::udp::shift_endpoint_port(lane_cfg.peer, shard_off);
        if (!shifted) return salias::unexpected(shifted.error());
        lane_cfg.peer = *shifted;
      }
      auto opened = open_endpoint_socket(lane_cfg, /*is_tx=*/true, tx_connect);
      if (!opened) return salias::unexpected(opened.error());
      sock = std::move(opened->first);
      peer_ep = opened->second;
      if (ch->cached_local.port == 0) ch->cached_local = sock.local_endpoint();
    }

    const std::uint32_t wire_mode = salias::udp::encode_wire_family_mode(true, ch->topology);

    std::shared_ptr<UdpFixedTxImpl> tx;
    if (!use_spmc) {
      auto core = std::make_unique<salias::udp::UdpSingleStreamTxCore>(
          ch->config, ch->schema, wire_mode, /*is_fixed=*/true, ring_ops.payload_size,
          ch->capacity_slots, std::move(sock), peer_ep,
          static_cast<std::uint16_t>(producer_index), &ch->active_remote_consumers);
      core->bind_fixed_ring(ring_ops);
      tx = std::make_shared<UdpFixedTxImpl>(TxCoreHolder(std::move(core)));
    } else {
      auto peers = salias::udp::resolve_sharded_unicast_peers(ch->config, producer_index);
      if (!peers) return salias::unexpected(peers.error());
      auto core = std::make_unique<salias::udp::UdpSpmcTxCore>(
          ch->config, ch->schema, wire_mode, /*is_fixed=*/true, ring_ops.payload_size,
          ch->capacity_slots, std::move(sock), peer_ep, *peers,
          static_cast<std::uint16_t>(producer_index), &ch->active_remote_consumers);
      core->bind_fixed_ring(ring_ops);
      tx = std::make_shared<UdpFixedTxImpl>(TxCoreHolder(std::move(core)));
    }

    tx->engine.dispatch([](auto& core) noexcept { core.send_initial_hello(); });
    ch->pub_claimed[producer_index] = true;
    return tx;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

void rebind_fixed_udp_tx_ring(UdpFixedTxImpl* tx, void* ring_ctx) noexcept {
  if (tx) {
    tx->engine.dispatch([ring_ctx](auto& core) noexcept { core.rebind_fixed_ctx(ring_ctx); });
  }
}
Result<void> step_fixed_udp_tx(UdpFixedTxImpl* tx, bool flush_now) noexcept {
  if (!tx) return salias::unexpected(Error::BadConfig);
  return tx->engine.dispatch([flush_now](auto& core) noexcept { return core.step(flush_now); });
}
Error fixed_udp_tx_sticky_error(const UdpFixedTxImpl* tx) noexcept {
  if (!tx) return Error::BadConfig;
  return tx->engine.dispatch([](const auto& core) noexcept { return core.sticky_error(); });
}
int fixed_udp_tx_native_handle(const UdpFixedTxImpl* tx) noexcept {
  if (!tx) return -1;
  return tx->engine.dispatch([](const auto& core) noexcept { return core.native_handle(); });
}
std::chrono::nanoseconds fixed_udp_tx_next_timeout(const UdpFixedTxImpl* tx) noexcept {
  if (!tx) return std::chrono::nanoseconds::zero();
  return tx->engine.dispatch([](const auto& core) noexcept { return core.next_timeout(); });
}
Result<void> fixed_udp_tx_wait_ready(UdpFixedTxImpl* tx, std::chrono::milliseconds timeout) noexcept {
  if (!tx) return salias::unexpected(Error::BadConfig);
  return tx->engine.dispatch([timeout](auto& core) noexcept { return core.wait_ready(timeout); });
}

Result<std::shared_ptr<UdpFixedRxImpl>> open_fixed_udp_subscriber(
    const std::shared_ptr<UdpFixedChannelImpl>& ch, std::size_t consumer_index,
    std::span<const FixedRxLaneOps> lane_ops) noexcept {
  if (!ch || consumer_index >= ch->consumer_count || lane_ops.size() != ch->producer_count) {
    return salias::unexpected(Error::BadConfig);
  }
  try {
    std::lock_guard<std::mutex> lock(ch->mu);
    if (ch->sub_claimed[consumer_index]) return salias::unexpected(Error::NoSubscriberSlots);

    salias::udp::UdpSocket sock;
    salias::udp::Ipv4Endpoint peer_ep{};
    const bool single_stream = (static_cast<FixedTopology>(ch->topology) == FixedTopology::Spsc) &&
                               (ch->config.fanout == UdpFanout::Unicast);

    if (ch->prebound_sock.valid()) {
      sock = std::move(ch->prebound_sock);
      if (ch->config.peer.port != 0) {
        auto parsed = salias::udp::parse_ipv4_endpoint(ch->config.peer, false);
        if (!parsed) return salias::unexpected(parsed.error());
        peer_ep = *parsed;
        if (single_stream && !sock.is_connected()) {
          if (auto c = sock.connect_peer(peer_ep); !c) return salias::unexpected(c.error());
        }
      }
    } else {
      UdpConfig sub_cfg = ch->config;
      if (consumer_index > 0 && sub_cfg.fanout != UdpFanout::Multicast && sub_cfg.local.port != 0) {
        sub_cfg.local.port = 0;
      }
      auto opened = open_endpoint_socket(sub_cfg, /*is_tx=*/false, single_stream);
      if (!opened) return salias::unexpected(opened.error());
      sock = std::move(opened->first);
      peer_ep = opened->second;
      if (ch->cached_local.port == 0) ch->cached_local = sock.local_endpoint();
    }

    const std::uint16_t bound_base_port =
        (ch->config.fanout == UdpFanout::Multicast)
            ? (ch->config.local.port != 0 ? ch->config.local.port : ch->config.peer.port)
            : sock.local_endpoint().port;
    auto sharded_extras = salias::udp::open_sharded_rx_extras(ch->config, bound_base_port);
    if (!sharded_extras) return salias::unexpected(sharded_extras.error());

    salias::udp::UdpStreamRxCore core(
        ch->config, ch->schema, salias::udp::encode_wire_family_mode(true, ch->topology),
        /*is_fixed=*/true, ch->capacity_slots, ch->producer_count,
        std::move(sock), peer_ep, ch->config.fanout == UdpFanout::Multicast);
    if (!sharded_extras->sockets.empty()) {
      core.attach_sharded_sockets(std::move(sharded_extras->sockets),
                                  std::move(sharded_extras->mcast_peers));
    }
    core.bind_fixed_lanes(lane_ops);

    auto rx = std::make_shared<UdpFixedRxImpl>(std::move(core));
    ch->sub_claimed[consumer_index] = true;
    return rx;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

Result<void> pump_fixed_udp_rx(UdpFixedRxImpl* rx) noexcept {
  if (!rx) return salias::unexpected(Error::BadConfig);
  auto r = rx->engine.pump();
  if (!r) return salias::unexpected(r.error());
  return {};
}
Error fixed_udp_rx_sticky_error(const UdpFixedRxImpl* rx) noexcept {
  return rx ? rx->engine.sticky_error() : Error::BadConfig;
}
void notify_fixed_udp_rx_consumed(UdpFixedRxImpl* rx, std::size_t lane_index,
                                  std::uint64_t consumed_slots) noexcept {
  if (rx) rx->engine.notify_consumed(lane_index, consumed_slots);
}
int fixed_udp_rx_native_handle(const UdpFixedRxImpl* rx) noexcept {
  return rx ? rx->engine.native_handle() : -1;
}
std::chrono::nanoseconds fixed_udp_rx_next_timeout(const UdpFixedRxImpl* rx) noexcept {
  return rx ? rx->engine.next_timeout() : std::chrono::nanoseconds::zero();
}
Result<void> fixed_udp_rx_wait_ready(UdpFixedRxImpl* rx, std::chrono::milliseconds timeout) noexcept {
  if (!rx) return salias::unexpected(Error::BadConfig);
  return rx->engine.wait_ready(timeout);
}

}  // namespace salias::detail::udp
