#include "salias/detail/udp/udp_channel.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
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

Result<std::size_t> normalize_ring_bytes(std::size_t requested) noexcept {
  if (!std::has_single_bit(requested)) {
    return salias::unexpected(Error::BadConfig);
  }
  const long p = ::sysconf(_SC_PAGESIZE);
  const std::size_t page = p > 0 ? static_cast<std::size_t>(p) : kMinVarRingBytes;
  return std::max({requested, kMinVarRingBytes, std::bit_ceil(page)});
}

namespace {

Result<void> validate_common_udp_config(const UdpConfig& cfg, bool is_single_producer,
                                        bool is_single_consumer, bool is_ordered_mode) noexcept {
  if (cfg.channel_id == 0) return salias::unexpected(Error::BadConfig);
  if ((cfg.mtu_bytes != 0 && cfg.mtu_bytes < salias::udp::kMinSludDatagramBytes) ||
      cfg.mtu_bytes > salias::udp::kMaxSludDatagramBytes) {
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
  constexpr auto max_peers = salias::udp::RemoteConsumerTable::kMaxRemoteConsumers;
  if (cfg.num_consumers > max_peers || cfg.unicast_peers.size() > cfg.num_consumers ||
      (!cfg.unicast_peers.empty() && cfg.fanout != UdpFanout::MultiUnicast) ||
      cfg.slow_consumer_timeout.count() < 0 || cfg.nak_delay.count() < 0) {
    return salias::unexpected(Error::BadConfig);
  }
  std::array<salias::udp::Ipv4Endpoint, max_peers> targets;
  std::size_t count = 0;
  for (const auto& up : cfg.unicast_peers) {
    auto parsed = salias::udp::parse_ipv4_endpoint(up, /*allow_zero_port=*/false);
    if (!parsed) return salias::unexpected(parsed.error());
    const auto end = targets.begin() + count;
    if (std::find(targets.begin(), end, *parsed) != end) return salias::unexpected(Error::BadConfig);
    targets[count++] = *parsed;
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

bool use_fanout_engine(const UdpConfig& cfg) noexcept {
  return cfg.fanout != UdpFanout::Unicast || cfg.num_consumers > 1;
}

Result<std::pair<std::shared_ptr<void>, std::byte*>> allocate_double_mapped_ring(
    std::size_t ring_bytes) {
  auto mapped = platform::Mapping::create(platform::MapOptions{.size = ring_bytes});
  if (!mapped) return salias::unexpected(Error::PlatformFail);
  auto mring = ring::MagicRing::create(std::move(*mapped));
  if (!mring) return salias::unexpected(Error::BadConfig);
  std::byte* base = mring->slice_mut(0, ring_bytes).data();
  auto holder = std::make_shared<ring::MagicRing>(std::move(*mring));
  return std::make_pair(std::shared_ptr<void>(std::move(holder)), base);
}

Result<std::pair<salias::udp::UdpSocket, salias::udp::Ipv4Endpoint>> open_endpoint_socket(
    const UdpConfig& cfg, bool is_tx, bool single_peer_connect) {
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
      auto source = bind_addr;
      if (cfg.multicast_interface.empty() && cfg.control_local.address.empty() &&
          source.address == "127.0.0.1") {
        source.address = "0.0.0.0";
      }
      auto sock = salias::udp::UdpSocket::open_multicast_tx(
          source, cfg.multicast_interface, cfg.multicast_ttl, cfg.multicast_loop, cfg.busy_poll);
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

struct EndpointSlot;

// 每个通道保留一个主端口。组播的发送控制口与加组接收口不能互换。
struct ChannelSockets {
  UdpConfig config{};
  std::mutex mu;
  salias::udp::UdpSocket prebound_sock;
  salias::udp::ShardedRxExtras prebound_rx_extras;
  bool prebound_for_tx = false;
  const EndpointSlot* primary_owner = nullptr;
  EndpointAddress cached_local{};
  std::vector<bool> pub_claimed;
  std::vector<bool> sub_claimed;

  Result<void> initialize(const UdpConfig& cfg, bool is_connect) {
    config = cfg;
    pub_claimed.resize(cfg.num_producers);
    sub_claimed.resize(cfg.num_consumers);
    // 组播数据只发往组端口。显式指定不同的本地端口时，将其留给发送控制面。
    const bool distinct_source = cfg.fanout == UdpFanout::Multicast && cfg.local.port &&
        cfg.local.port != cfg.peer.port && !cfg.control_local.port && cfg.control_local.address.empty();
    prebound_for_tx = is_connect || distinct_source;
    // 单流 connect 提前选路，使通配绑定也能公布实际源地址。分片写者在 prepare 时选路。
    const bool single_tx = is_connect && cfg.num_producers == 1 && !use_fanout_engine(cfg);
    if (!prebound_for_tx && cfg.fanout != UdpFanout::Multicast && cfg.port_sharding &&
        cfg.num_rx_queues > 1u) {
      const int max_attempts = (cfg.local.port == 0u) ? 32 : 1;
      std::vector<salias::udp::UdpSocket> rejected_primary;
      Error last_err = Error::PlatformFail;
      for (int attempt = 0; attempt < max_attempts; ++attempt) {
        auto opened = open_endpoint_socket(cfg, false, false);
        if (!opened) return unexpected(opened.error());
        const EndpointAddress local_ep = opened->first.local_endpoint();
        auto extras = salias::udp::open_sharded_rx_extras(cfg, local_ep.port);
        if (extras) {
          cached_local = local_ep;
          prebound_sock = std::move(opened->first);
          prebound_rx_extras = std::move(*extras);
          return {};
        }
        last_err = extras.error();
        rejected_primary.push_back(std::move(opened->first));
      }
      return unexpected(last_err);
    }
    auto opened = open_endpoint_socket(cfg, prebound_for_tx, single_tx);
    if (!opened) return unexpected(opened.error());
    cached_local = opened->first.local_endpoint();
    prebound_sock = std::move(opened->first);
    return {};
  }

  bool can_use_primary(bool tx, std::size_t index) const noexcept {
    if (primary_owner || (tx && index != config.producer_id)) return false;
    return config.fanout != UdpFanout::Multicast || prebound_for_tx == tx;
  }

  Result<salias::udp::Ipv4Endpoint> prepare(salias::udp::UdpSocket& fresh, bool tx,
                                           std::size_t index, bool connect_peer) {
    const bool multicast = config.fanout == UdpFanout::Multicast;
    const bool primary = can_use_primary(tx, index);
    const auto offset = tx ? salias::udp::compute_shard_port_offset(config, index) : 0;
    auto target = salias::udp::shift_endpoint_port(config.peer, offset);
    if (!target) return unexpected(target.error());
    if (primary && !tx && prebound_sock.is_connected()) {
      // connect 后先打开订阅者也需要接收来自新端口的重启 HELLO。
      prebound_sock.close();
    }
    if (primary && prebound_sock.valid()) {
      if (!target->port) return salias::udp::Ipv4Endpoint{};
      auto peer = salias::udp::parse_ipv4_endpoint(*target, false);
      if (!peer) return unexpected(peer.error());
      if (connect_peer && !prebound_sock.is_connected()) {
        // 连接后只能用于该发送目标。后续初始化失败时关闭，重试时重新绑定主端口。
        fresh = std::move(prebound_sock);
        auto connected = fresh.connect_peer(*peer);
        if (!connected) return unexpected(connected.error());
      }
      return *peer;
    }

    UdpConfig cfg = config;
    cfg.peer = std::move(*target);
    // 最后一个端点副本销毁后重新绑定已公布的临时端口。
    if (primary) {
      if (tx && multicast && (cfg.control_local.port || !cfg.control_local.address.empty())) {
        cfg.control_local.port = cached_local.port;
      } else {
        cfg.local.port = cached_local.port;
      }
    } else if (multicast && !tx) {
      if (prebound_for_tx) cfg.local.port = cfg.peer.port;
    } else {
      cfg.local.port = 0;
      if (index != config.producer_id) cfg.control_local.port = 0;
    }
    auto opened = open_endpoint_socket(cfg, tx, connect_peer);
    if (!opened) return salias::unexpected(opened.error());
    fresh = std::move(opened->first);
    return opened->second;
  }
};

// 放在引擎之前，确保套接字关闭、计数器归零后才允许同槽重开。
struct EndpointSlot {
  EndpointSlot() = default;
  EndpointSlot(const EndpointSlot&) = delete;
  EndpointSlot& operator=(const EndpointSlot&) = delete;

  std::shared_ptr<ChannelSockets> owner;
  std::vector<bool>* slots = nullptr;
  std::size_t index = 0;

  void claim(const std::shared_ptr<ChannelSockets>& channel, bool tx, std::size_t id) noexcept {
    owner = channel;
    slots = tx ? &owner->pub_claimed : &owner->sub_claimed;
    index = id;
    // prepare 和 claim 共用通道锁。只在端点构造成功后登记实际持有者。
    if (owner->can_use_primary(tx, id)) owner->primary_owner = this;
    // create 后先发布时，释放尚未认领的加组 socket。后续订阅按原端口重新加组。
    if (tx && owner->config.fanout == UdpFanout::Multicast && !owner->prebound_for_tx) {
      owner->prebound_sock.close();
      owner->prebound_rx_extras = {};
    }
    (*slots)[id] = true;
  }
  ~EndpointSlot() {
    if (!owner) return;
    std::lock_guard lock(owner->mu);
    if (owner->primary_owner == this) owner->primary_owner = nullptr;
    (*slots)[index] = false;
  }
};

using TxCore = std::unique_ptr<salias::udp::UdpTxDataPlane>;

// 定长与变长共用端口、分片、MTU 和远端计数器。引擎只在端点构造时选择一次。
Result<TxCore> open_tx(ChannelSockets& channel, std::size_t index, SchemaDescriptor schema,
                       std::uint32_t wire_mode, bool fixed, std::size_t capacity,
                       std::atomic<std::uint32_t>& counter, std::size_t required) {
  salias::udp::UdpSocket fresh;
  const bool fanout = use_fanout_engine(channel.config);
  auto peer = channel.prepare(fresh, true, index, !fanout);
  if (!peer) return unexpected(peer.error());
  auto& sock = fresh.valid() ? fresh : channel.prebound_sock;
  auto peers = salias::udp::resolve_sharded_unicast_peers(channel.config, index);
  if (!peers) return unexpected(peers.error());
  auto mtu = sock.startup_mtu(channel.config, true, *peer, *peers);
  if (!mtu) return unexpected(mtu.error());
  UdpConfig effective = channel.config;
  effective.mtu_bytes = *mtu;
  const auto unit = fixed ? schema.payload_size : 1u;
  if (!salias::udp::data_bytes(*mtu, effective.enable_crc32c, unit)) return unexpected(Error::BadConfig);
  const auto id = static_cast<std::uint16_t>(index);
  if (fanout) {
    return TxCore{std::make_unique<salias::udp::UdpSpmcTxCore>(
        effective, schema, wire_mode, fixed, unit, capacity, std::move(sock), *peer, *peers,
        id, &counter, required, channel.config.mtu_bytes == 0)};
  }
  return TxCore{std::make_unique<salias::udp::UdpSingleStreamTxCore>(
      effective, schema, wire_mode, fixed, unit, capacity, std::move(sock), *peer,
      id, &counter, required, channel.config.mtu_bytes == 0)};
}

Result<salias::udp::UdpStreamRxCore> open_rx(ChannelSockets& channel, std::size_t index,
                                            SchemaDescriptor schema, std::uint32_t wire_mode,
                                            bool fixed, std::size_t capacity) {
  salias::udp::UdpSocket fresh;
  // 接收端在协议层过滤固定对端，保留同 IP 新源端口的重启通知。
  auto peer = channel.prepare(fresh, false, index, false);
  if (!peer) return unexpected(peer.error());
  auto& sock = fresh.valid() ? fresh : channel.prebound_sock;
  auto mtu = sock.startup_mtu(channel.config, false, *peer);
  if (!mtu) return unexpected(mtu.error());
  UdpConfig effective = channel.config;
  effective.mtu_bytes = *mtu;
  if (fixed && !salias::udp::data_bytes(*mtu, effective.enable_crc32c, schema.payload_size)) {
    return unexpected(Error::BadConfig);
  }
  const bool use_prebound_extras =
      channel.can_use_primary(false, index) && !channel.prebound_rx_extras.sockets.empty();
  auto extras = use_prebound_extras
                    ? Result<salias::udp::ShardedRxExtras>(
                          std::exchange(channel.prebound_rx_extras, {}))
                    : salias::udp::open_sharded_rx_extras(effective, sock.local_endpoint().port);
  if (!extras) return unexpected(extras.error());
  salias::udp::UdpStreamRxCore core(effective, schema, wire_mode, fixed, capacity,
      effective.num_producers, std::move(sock), *peer, effective.fanout == UdpFanout::Multicast);
  if (!extras->sockets.empty()) {
    auto attached = core.attach_sharded_sockets(std::move(extras->sockets),
                                                std::move(extras->mcast_peers));
    if (!attached) return unexpected(attached.error());
  }
  return core;
}

}  // namespace

struct UdpTxImpl {
  EndpointSlot slot;
  TxCore engine;
  explicit UdpTxImpl(TxCore e) noexcept : engine(std::move(e)) {}
};

struct UdpRxImpl {
  EndpointSlot slot;
  salias::udp::UdpStreamRxCore engine;
  explicit UdpRxImpl(salias::udp::UdpStreamRxCore e) noexcept : engine(std::move(e)) {}
};

struct UdpVarTxImpl : UdpTxImpl {
  bool auto_flush = false;
  UdpVarTxRing ring;

  UdpVarTxImpl(UdpVarTxRing r, TxCore e) noexcept
      : UdpTxImpl(std::move(e)), ring(std::move(r)) {
    engine->bind_var_ring(&ring);
  }
};

struct UdpVarRxImpl : UdpRxImpl {
  std::size_t rr_cursor = 0;
  std::vector<UdpVarRxRing> lanes;
  std::vector<std::uint64_t> last_sm_pos;

  UdpVarRxImpl(std::vector<UdpVarRxRing> l, salias::udp::UdpStreamRxCore e)
      : UdpRxImpl(std::move(e)), lanes(std::move(l)), last_sm_pos(lanes.size(), 0) {
    engine.bind_var_lanes(lanes);
  }
};

// 同一订阅者可同时接收多个 producer 的流。按 lane 分开写，查询取最大值，避免重复计数。
struct ConsumerCounts {
  void resize(std::size_t n) { lanes = std::vector<std::atomic<std::uint32_t>>(n); }
  std::uint32_t count() const noexcept {
    std::uint32_t result = 0;
    for (const auto& lane : lanes) result = std::max(result, lane.load(std::memory_order_relaxed));
    return result;
  }
  std::vector<std::atomic<std::uint32_t>> lanes;
};

struct UdpVarChannelImpl : ChannelSockets {
  Mode mode = Mode::FifoSpsc;
  SchemaDescriptor schema{};
  std::size_t ring_bytes = 0;

  ConsumerCounts active_remote_consumers;
};

struct UdpFixedChannelImpl : ChannelSockets {
  std::uint8_t topology = 0;
  SchemaDescriptor schema{};
  std::size_t capacity_slots = 0;
  std::size_t producer_count = 1;
  std::size_t consumer_count = 1;

  ConsumerCounts active_remote_consumers;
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
    impl->schema = schema;
    impl->ring_bytes = *rbytes;
    impl->active_remote_consumers.resize(config.num_producers);
    auto initialized = impl->initialize(config, is_connect);
    if (!initialized) return unexpected(initialized.error());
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
  return ch ? ch->active_remote_consumers.count() : 0u;
}

Result<VarTxBinding> open_var_udp_publisher(const std::shared_ptr<UdpVarChannelImpl>& ch,
                                            std::size_t producer_index,
                                            std::size_t required_frame_bytes) noexcept {
  if (!ch || required_frame_bytes > ch->ring_bytes ||
      (required_frame_bytes && ch->config.handshake_timeout.count() < 0)) {
    return salias::unexpected(Error::BadConfig);
  }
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
    }
    if (idx >= ch->pub_claimed.size()) return salias::unexpected(Error::BadConfig);
    if (ch->pub_claimed[idx]) return salias::unexpected(Error::NoPublisherSlots);

    auto dm = allocate_double_mapped_ring(ch->ring_bytes);
    if (!dm) return salias::unexpected(dm.error());

    UdpVarTxRing tx_ring(dm->first, dm->second, ch->ring_bytes, static_cast<std::uint16_t>(idx));
    const std::uint32_t wire_mode =
        salias::udp::encode_wire_family_mode(false, static_cast<std::uint8_t>(ch->mode));

    auto engine = open_tx(*ch, idx, ch->schema, wire_mode, false, ch->ring_bytes,
                          ch->active_remote_consumers.lanes[idx], required_frame_bytes);
    if (!engine) return unexpected(engine.error());
    auto tx_impl = std::make_shared<UdpVarTxImpl>(std::move(tx_ring), std::move(*engine));
    tx_impl->engine->send_initial_hello();
    tx_impl->slot.claim(ch, /*tx=*/true, idx);

    VarTxBinding out{};
    out.handle = tx_impl;
    out.ring = &tx_impl->ring;
    out.max_payload_bytes = &tx_impl->engine->max_payload_bytes();
    tx_impl->auto_flush = ch->config.profile == Profile::LowLatency;
    out.auto_flush = &tx_impl->auto_flush;
    return out;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

EndpointAddress udp_local_endpoint(const UdpTxImpl* tx) noexcept {
  return tx ? tx->engine->local_endpoint() : EndpointAddress{};
}
Result<void> step_udp_tx(UdpTxImpl* tx, bool flush_now, ControlPoll poll) noexcept {
  if (!tx) return salias::unexpected(Error::BadConfig);
  return tx->engine->step(flush_now, poll);
}
bool udp_tx_ready(const UdpTxImpl* tx) noexcept {
  return tx && tx->engine->is_peer_ready();
}
std::uint16_t udp_tx_mtu(const UdpTxImpl* tx) noexcept {
  return tx ? tx->engine->mtu_bytes() : 0;
}
Error udp_tx_sticky_error(const UdpTxImpl* tx) noexcept {
  if (!tx) return Error::BadConfig;
  return tx->engine->sticky_error();
}
int udp_tx_native_handle(const UdpTxImpl* tx) noexcept {
  if (!tx) return -1;
  return tx->engine->native_handle();
}
std::chrono::nanoseconds udp_tx_next_timeout(const UdpTxImpl* tx) noexcept {
  if (!tx) return std::chrono::nanoseconds::zero();
  return tx->engine->next_timeout();
}
Result<void> udp_tx_wait_ready(UdpTxImpl* tx, std::chrono::milliseconds timeout) noexcept {
  if (!tx) return salias::unexpected(Error::BadConfig);
  return tx->engine->wait_ready(timeout);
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

    const std::size_t num_lanes = ch->config.num_producers;
    std::vector<UdpVarRxRing> lanes;
    lanes.reserve(num_lanes);
    for (std::size_t p = 0; p < num_lanes; ++p) {
      auto dm = allocate_double_mapped_ring(ch->ring_bytes);
      if (!dm) return salias::unexpected(dm.error());
      lanes.emplace_back(dm->first, dm->second, ch->ring_bytes, static_cast<std::uint16_t>(p));
    }

    const auto mode = salias::udp::encode_wire_family_mode(false, static_cast<std::uint8_t>(ch->mode));
    auto core = open_rx(*ch, idx, ch->schema, mode, false, ch->ring_bytes);
    if (!core) return unexpected(core.error());
    auto rx_impl = std::make_shared<UdpVarRxImpl>(std::move(lanes), std::move(*core));
    rx_impl->slot.claim(ch, /*tx=*/false, idx);

    VarRxBinding out{};
    out.handle = rx_impl;
    out.lanes = rx_impl->lanes;
    out.rr_cursor = &rx_impl->rr_cursor;
    out.last_sm_pos = rx_impl->last_sm_pos.data();
    out.sm_threshold_bytes = std::max<std::size_t>(1024u, ch->ring_bytes / 4u);
    out.profile = ch->config.profile;
    return out;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

EndpointAddress udp_local_endpoint(const UdpRxImpl* rx) noexcept {
  return rx ? rx->engine.local_endpoint() : EndpointAddress{};
}
Result<std::uint64_t> pump_udp_rx(UdpRxImpl* rx) noexcept {
  if (!rx) return salias::unexpected(Error::BadConfig);
  return rx->engine.pump();
}
bool udp_rx_ready(const UdpRxImpl* rx) noexcept {
  return rx && rx->engine.is_peer_ready();
}
std::uint16_t udp_rx_mtu(const UdpRxImpl* rx) noexcept {
  return rx ? rx->engine.mtu_bytes() : 0;
}
Error udp_rx_sticky_error(const UdpRxImpl* rx) noexcept {
  return rx ? rx->engine.sticky_error() : Error::BadConfig;
}
void notify_udp_rx_consumed(UdpRxImpl* rx, std::size_t lane_index,
                                std::uint64_t consumed_pos) noexcept {
  if (rx) rx->engine.notify_consumed(lane_index, consumed_pos);
}
int udp_rx_native_handle(const UdpRxImpl* rx) noexcept {
  return rx ? rx->engine.native_handle() : -1;
}
std::chrono::nanoseconds udp_rx_next_timeout(const UdpRxImpl* rx) noexcept {
  return rx ? rx->engine.next_timeout() : std::chrono::nanoseconds::zero();
}
Result<void> udp_rx_wait_ready(UdpRxImpl* rx, std::chrono::milliseconds timeout) noexcept {
  if (!rx) return salias::unexpected(Error::BadConfig);
  return rx->engine.wait_ready(timeout);
}

// ───────────────────────── FixedChannel UDP Hooks ─────────────────────────

Result<std::shared_ptr<UdpFixedChannelImpl>> open_fixed_udp_channel(
    std::uint8_t topology, const UdpConfig& config, SchemaDescriptor schema,
    std::size_t capacity_slots, std::size_t producer_count, std::size_t consumer_count,
    bool is_connect) {
  if (producer_count > std::numeric_limits<std::uint16_t>::max() ||
      consumer_count > salias::udp::RemoteConsumerTable::kMaxRemoteConsumers) {
    return unexpected(Error::BadConfig);
  }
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
  const auto limit = norm.mtu_bytes ? norm.mtu_bytes : salias::udp::kMaxSludDatagramBytes;
  if (schema.payload_size == 0 || limit < overhead + schema.payload_size) {
    return salias::unexpected(Error::BadConfig);
  }

  try {
    auto impl = std::make_shared<UdpFixedChannelImpl>();
    impl->topology = topology;
    impl->schema = schema;
    impl->capacity_slots = capacity_slots;
    impl->producer_count = producer_count;
    impl->consumer_count = consumer_count;
    impl->active_remote_consumers.resize(producer_count);
    auto initialized = impl->initialize(norm, is_connect);
    if (!initialized) return unexpected(initialized.error());
    return impl;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

EndpointAddress fixed_udp_local_endpoint(const UdpFixedChannelImpl* ch) noexcept {
  return ch ? ch->cached_local : EndpointAddress{};
}
std::uint32_t fixed_udp_connected_consumers(const UdpFixedChannelImpl* ch) noexcept {
  return ch ? ch->active_remote_consumers.count() : 0u;
}

Result<std::shared_ptr<UdpTxImpl>> open_fixed_udp_publisher(
    const std::shared_ptr<UdpFixedChannelImpl>& ch, std::size_t producer_index,
    FixedTxRingOps ring_ops, bool strict_bridge) noexcept {
  if (!ch || producer_index >= ch->producer_count ||
      (strict_bridge && ch->config.handshake_timeout.count() < 0)) {
    return salias::unexpected(Error::BadConfig);
  }
  try {
    std::lock_guard<std::mutex> lock(ch->mu);
    if (ch->pub_claimed[producer_index]) return salias::unexpected(Error::NoPublisherSlots);

    const auto mode = salias::udp::encode_wire_family_mode(true, ch->topology);
    auto engine = open_tx(*ch, producer_index, ch->schema, mode, true, ch->capacity_slots,
                          ch->active_remote_consumers.lanes[producer_index], strict_bridge ? 1u : 0u);
    if (!engine) return unexpected(engine.error());
    auto tx = std::make_shared<UdpTxImpl>(std::move(*engine));
    tx->engine->bind_fixed_ring(ring_ops);
    tx->engine->send_initial_hello();
    tx->slot.claim(ch, /*tx=*/true, producer_index);
    return tx;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

Profile fixed_udp_profile(const UdpFixedChannelImpl* ch) noexcept {
  return ch->config.profile;
}
const std::size_t* udp_tx_payload(const UdpTxImpl* tx) noexcept {
  return &tx->engine->max_payload_bytes();
}
Result<std::shared_ptr<UdpRxImpl>> open_fixed_udp_subscriber(
    const std::shared_ptr<UdpFixedChannelImpl>& ch, std::size_t consumer_index,
    std::span<const FixedRxLaneOps> lane_ops) noexcept {
  if (!ch || consumer_index >= ch->consumer_count || lane_ops.size() != ch->producer_count) {
    return salias::unexpected(Error::BadConfig);
  }
  try {
    std::lock_guard<std::mutex> lock(ch->mu);
    if (ch->sub_claimed[consumer_index]) return salias::unexpected(Error::NoSubscriberSlots);

    const auto mode = salias::udp::encode_wire_family_mode(true, ch->topology);
    auto core = open_rx(*ch, consumer_index, ch->schema, mode, true, ch->capacity_slots);
    if (!core) return unexpected(core.error());
    core->bind_fixed_lanes(lane_ops);
    auto rx = std::make_shared<UdpRxImpl>(std::move(*core));
    rx->slot.claim(ch, /*tx=*/false, consumer_index);
    return rx;
  } catch (const std::bad_alloc&) {
    return salias::unexpected(Error::OutOfMemory);
  }
}

}  // namespace salias::detail::udp
