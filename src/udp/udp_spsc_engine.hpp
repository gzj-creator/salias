/**
 * @file src/udp/udp_spsc_engine.hpp
 * @brief SPSC 单流零锁 SLUD v2 发送与接收状态机（同时支持变长 UdpVarRing 与定长 UdpFixedRing）。
 * @details 核心优化（设计文档 §4 & §5.1）：
 *          1. 纯单线程私有状态：0 mutex、0 atomic RMW、0 lane 轮询；
 *          2. Connected UDP 快路径 + 0-RTT HELLO/DATA 流水线建连（强校验 SchemaDescriptor）；
 *          3. Sub-MTU 多帧自动合并与跨包大帧自动切片统一为 stream_pos 区间传输；
 *          4. Selective Repeat NAK + SACK 精准缺口重传 + 1/4 窗口稀疏 SM + 24B 零载荷尾包 PTO 探测（同时解决尾包丢失与 SM 丢失死锁）。
 */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <thread>
#include <vector>

#include "common/platform/monotonic_clock.hpp"
#include "salias/config.hpp"
#include "salias/detail/udp/udp_publisher.hpp"
#include "salias/detail/udp/udp_subscriber.hpp"
#include "salias/detail/udp/udp_var_ring.hpp"
#include "salias/error.hpp"
#include "salias/message.hpp"
#include "udp/datagram_sink.hpp"
#include "udp/sack_tracker.hpp"
#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"

namespace salias::udp {

inline std::uint64_t now_monotonic_ns() noexcept {
  return platform::monotonic_now_ns().value_or(1'000'000ull);
}

inline constexpr std::uint64_t timeout_ns(std::chrono::milliseconds timeout) noexcept {
  if (timeout.count() <= 0) return 0;
  constexpr auto maximum = std::numeric_limits<std::uint64_t>::max();
  const auto ms = static_cast<std::uint64_t>(timeout.count());
  return ms > maximum / 1'000'000 ? maximum : ms * 1'000'000;
}

// 0 表示普通 UDP 或本地优先。严格桥按变长字节数或定长槽数校验整帧。
struct BridgeAdmission {
  std::uint64_t required_units;
  std::uint64_t start_ns;
  std::chrono::milliseconds timeout;
  Error timeout_error = Error::TimedOut;

  BridgeAdmission(std::uint64_t required, std::chrono::milliseconds limit) noexcept
      : required_units(required), start_ns(now_monotonic_ns()), timeout(limit) {}

  bool strict() const noexcept { return required_units != 0; }
  bool expired(std::uint64_t now, bool ready) const noexcept {
    if (!strict() || ready) return false;
    const auto elapsed = std::chrono::nanoseconds(now - start_ns);
    return std::chrono::duration_cast<std::chrono::milliseconds>(elapsed) >= timeout;
  }

  std::chrono::nanoseconds next_timeout(std::uint64_t last, std::uint64_t retry) const noexcept {
    using namespace std::chrono;
    const auto now = now_monotonic_ns();
    if (expired(now, false) || now - last >= retry) return nanoseconds::zero();
    const auto elapsed = nanoseconds(now - start_ns);
    const auto until_retry = nanoseconds(retry - (now - last));
    if (timeout > duration_cast<milliseconds>(nanoseconds::max())) return until_retry;
    return std::min(until_retry, duration_cast<nanoseconds>(timeout) - elapsed);
  }

  Error check_ready(const SludHeader& hdr, std::uint64_t window, bool fixed) const noexcept {
    if (!window || bool(hdr.flags & kFlagFixedSlots) != fixed ||
        (!fixed && window < detail::udp::kMinVarRingBytes)) {
      return Error::BadConfig;
    }
    if (!strict()) return Error::Ok;
    if (window < required_units || (fixed && (hdr.flags & kFlagFrameCapacity))) {
      return Error::BadConfig;
    }
    if (!fixed && !(hdr.flags & kFlagFrameCapacity)) return Error::VersionMismatch;
    return Error::Ok;
  }
};

inline std::uint32_t make_session_epoch(std::uint64_t salt) noexcept {
  static std::atomic<std::uint64_t> s_seq{1};
  const std::uint64_t seq = s_seq.fetch_add(1, std::memory_order_relaxed);
  std::uint64_t x = now_monotonic_ns() ^ ((salt ^ seq) * 0x9E37'79B9'7F4A'7C15ull);
  x ^= x >> 30u;
  x *= 0xBF58'476D'1CE4'E5B9ull;
  x ^= x >> 27u;
  const auto e = static_cast<std::uint32_t>(x);
  return e != 0 ? e : 1u;
}

inline constexpr std::uint32_t subscriber_token(std::uint32_t epoch) noexcept {
  const auto token = epoch & ~kNakFlagNeedHello;
  return token ? token : 1u;
}

inline constexpr std::uint32_t encode_wire_family_mode(bool is_fixed, std::uint8_t mode_val) noexcept {
  return (is_fixed ? (1u << 16u) : 0u) | static_cast<std::uint32_t>(mode_val);
}

inline Error validate_hello_schema(const HelloBody& hello, detail::SchemaDescriptor expected_schema,
                                   std::uint32_t expected_family_mode) noexcept {
  // 严格校验通道家族（Fixed vs Var，bit16），允许单播/扇出/Both 干线在同家族且同 Schema 下跨拓扑互通
  if ((hello.wire_family_mode >> 16u) != (expected_family_mode >> 16u)) {
    return Error::VersionMismatch;
  }
  const bool exp_has = expected_schema.typed;
  const bool got_has = hello.has_schema != 0;
  if (exp_has != got_has) {
    return Error::SchemaMismatch;
  }
  if (exp_has) {
    if (hello.schema_id != expected_schema.schema_id ||
        hello.schema_version != expected_schema.version ||
        hello.schema_payload_size != expected_schema.payload_size) {
      return Error::SchemaMismatch;
    }
  }
  return Error::Ok;
}

// 预分配零拷贝批量收包缓冲区（64 包 × 最大报文尺寸，稳态 0 堆分配）
struct RecvBatchArena {
  static constexpr std::size_t kBatchCap = 64;

  explicit RecvBatchArena(std::size_t max_pkt_bytes)
      : stride(std::clamp<std::size_t>((max_pkt_bytes + 63u) & ~std::size_t{63u}, 2048u,
                                       kMaxSludDatagramBytes)),
        slab(stride * kBatchCap) {
    for (std::size_t i = 0; i < kBatchCap; ++i) {
      grams[i].buffer = slab.data() + i * stride;
      grams[i].capacity = stride;
    }
  }

  std::span<IncomingDatagram> prepare(std::size_t limit = kBatchCap) noexcept {
    const std::size_t n = std::min(limit, kBatchCap);
    return std::span<IncomingDatagram>(grams.data(), n);
  }

  std::size_t stride = 2048;
  std::vector<std::byte> slab;
  std::array<IncomingDatagram, kBatchCap> grams{};
};

inline bool verify_incoming_crc(const SludHeader& hdr, const std::byte* raw,
                                std::size_t total_size, bool require_crc) noexcept {
  const bool has_crc = (hdr.flags & kFlagCrc32c) != 0;
  if (require_crc && !has_crc) return false;
  const std::size_t need =
      kSludHeaderBytes + hdr.payload_bytes + (has_crc ? kSludCrcBytes : 0u);
  if (total_size != need) return false;
  if (!has_crc) return true;

  std::uint32_t wire_crc = 0;
  std::memcpy(&wire_crc, raw + kSludHeaderBytes + hdr.payload_bytes, sizeof(wire_crc));
  const std::uint32_t calc = compute_packet_crc32c(
      hdr, std::span<const std::byte>(raw + kSludHeaderBytes, hdr.payload_bytes));
  return wire_crc == calc;
}

inline void finalize_packet_crc(PreparedPacket& pkt, bool enable_crc) noexcept {
  if (enable_crc) {
    pkt.header.flags = static_cast<std::uint8_t>(pkt.header.flags | kFlagCrc32c);
    pkt.crc32c = compute_packet_crc32c(pkt.header, pkt.slice1, pkt.slice2);
    pkt.has_crc32c = true;
  } else {
    pkt.has_crc32c = false;
  }
}

inline PreparedPacket build_hello_packet(CapacityHello& hello, const UdpConfig& cfg,
                                         detail::SchemaDescriptor schema, std::uint32_t wire_mode,
                                         std::uint64_t ring_capacity, std::uint16_t producer_id,
                                         std::uint32_t epoch, const BridgeAdmission& admission,
                                         std::uint64_t now_ns, std::uint64_t start_pos = 0,
                                         bool auto_mtu = false) noexcept {
  const bool fixed = (wire_mode & (1u << 16u)) != 0;
  auto& body = hello.base;
  body.schema_id = schema.schema_id;
  body.schema_version = schema.version;
  body.schema_payload_size = schema.payload_size;
  body.has_schema = schema.typed ? 1u : 0u;
  body.wire_family_mode = wire_mode;
  body.ring_capacity = ring_capacity;
  body.mtu_bytes = cfg.mtu_bytes;
  body.num_producers = cfg.num_producers;
  body.send_ts_us = static_cast<std::uint32_t>((now_ns / 1000ull) & 0xFFFF'FFFFull);

  PreparedPacket pkt{};
  pkt.header.magic = kSludMagic;
  pkt.header.ver_kind = make_ver_kind(PacketKind::Hello);
  pkt.header.flags = fixed ? kFlagFixedSlots : kFlagNone;
  pkt.header.producer_id = producer_id;
  pkt.header.payload_bytes = sizeof(HelloBody);
  if (auto_mtu) pkt.header.flags |= kFlagAutoMtu;
  if (!fixed && admission.strict()) {
    pkt.header.flags |= kFlagFrameCapacity;
    pkt.header.payload_bytes = sizeof(CapacityHello);
    hello.required_frame_bytes = admission.required_units;
  }
  pkt.header.channel_id = cfg.channel_id;
  pkt.header.session_epoch = epoch;
  pkt.header.stream_pos = start_pos;
  pkt.slice1 = std::as_bytes(std::span(&hello, 1)).first(pkt.header.payload_bytes);
  finalize_packet_crc(pkt, cfg.enable_crc32c);
  return pkt;
}

// ─────────────────────────────────────────────────────────────────────────────
// 统一单生产者流发送核心（同时服务于 VarTxRing 与 FixedTxRingOps）
// ─────────────────────────────────────────────────────────────────────────────
// 两类发送引擎共享游标、分片、PTO 探测和重传。只有所属生产者线程使用暂存区。
class UdpTxDataPlane {
 public:
  virtual ~UdpTxDataPlane() {
    if (active_consumer_counter_) active_consumer_counter_->store(0, std::memory_order_relaxed);
  }

  virtual void send_initial_hello() noexcept = 0;
  virtual bool is_peer_ready() const noexcept = 0;
  virtual std::chrono::nanoseconds next_timeout() const noexcept = 0;
  Result<void> step(bool flush_data,
                    detail::udp::ControlPoll poll = detail::udp::ControlPoll::Always) noexcept {
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);
    auto result = drive(flush_data, poll);
    // 批量发送可在完整前缀之后失败，先推进该前缀，再报告错误。重传也走同一个 socket。
    if (sock_.send_errno()) sticky_error_ = Error::PlatformFail;
    if (sticky_error_ != Error::Ok) {
      if (active_consumer_counter_) active_consumer_counter_->store(0, std::memory_order_relaxed);
      return unexpected(sticky_error_);
    }
    return result;
  }

  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    const std::uint64_t start = now_monotonic_ns();
    const auto limit_ns = timeout_ns(timeout);
    send_initial_hello();
    for (;;) {
      if (auto s = step(false); !s) return s;
      if (is_peer_ready()) return {};
      if (now_monotonic_ns() - start >= limit_ns) {
        return salias::unexpected(Error::TimedOut);
      }
      std::this_thread::sleep_for(std::chrono::microseconds{50});
    }
  }

  /// 绑定变长环或定长环操作表
  void bind_var_ring(detail::udp::UdpVarTxRing* ring) noexcept { var_ring_ = ring; }
  void bind_fixed_ring(detail::udp::FixedTxRingOps ops) noexcept { fixed_ops_ = ops; }

  [[nodiscard]] std::uint16_t mtu_bytes() const noexcept {
    return effective_mtu_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] Error sticky_error() const noexcept { return sticky_error_; }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return sock_.local_endpoint(); }
  [[nodiscard]] int native_handle() const noexcept { return sock_.native_handle(); }
  [[nodiscard]] const std::size_t& max_payload_bytes() const noexcept { return max_payload_bytes_; }

 protected:
  virtual Result<void> drive(bool flush_data, detail::udp::ControlPoll poll) noexcept = 0;

  UdpTxDataPlane(const UdpConfig& cfg, detail::SchemaDescriptor schema,
                 std::uint32_t wire_family_mode, bool is_fixed, std::size_t unit_bytes,
                 std::uint64_t ring_capacity_units, UdpSocket sock, std::uint16_t producer_id,
                 std::atomic<std::uint32_t>* active_consumer_counter, std::uint64_t required_units,
                 bool auto_mtu)
      : cfg_(cfg),
        auto_mtu_(auto_mtu),
        effective_mtu_(cfg.mtu_bytes),
        schema_(schema),
        wire_family_mode_(wire_family_mode),
        is_fixed_(is_fixed),
        unit_bytes_(unit_bytes),
        ring_capacity_units_(ring_capacity_units),
        admission_(required_units, cfg.handshake_timeout),
        producer_id_(producer_id),
        session_epoch_(make_session_epoch(
            (static_cast<std::uint64_t>(cfg.channel_id) << 16u) ^ producer_id)),
        sock_(std::move(sock)),
        rx_arena_(cfg.mtu_bytes + 64u),
        active_consumer_counter_(active_consumer_counter) {
    max_payload_bytes_ = data_bytes(cfg.mtu_bytes, cfg.enable_crc32c,
                                    is_fixed_ ? unit_bytes_ : detail::udp::kVarFrameAlign);
    max_units_per_pkt_ = max_payload_bytes_ / unit_bytes_;
  }

  // 只有自动探测的发送者允许对端降低预算。HELLO 始终声明本机原始上限。
  Error decode_ready(const SludHeader& hdr, const std::byte* payload, MtuReady& ready) const noexcept {
    if (bool(hdr.flags & kFlagCrc32c) != cfg_.enable_crc32c) return Error::BadConfig;
    const bool extended = (hdr.flags & kFlagAutoMtu) != 0;
    if (hdr.payload_bytes != (extended ? sizeof(MtuReady) : sizeof(ReadyBody))) return Error::BadConfig;
    if (extended) std::memcpy(&ready, payload, sizeof(ready));
    else std::memcpy(&ready.base, payload, sizeof(ready.base));
    if (extended && (!auto_mtu_ || ready.mtu_bytes < kMinSludDatagramBytes ||
                     ready.mtu_bytes > cfg_.mtu_bytes ||
                     !data_bytes(ready.mtu_bytes, cfg_.enable_crc32c, unit_bytes_))) {
      return Error::BadConfig;
    }
    if (!ready.base.subscriber_token || (ready.base.subscriber_token & kNakFlagNeedHello)) {
      return Error::BadConfig;
    }
    return admission_.check_ready(hdr, ready.base.window_capacity, is_fixed_);
  }

  void limit_mtu(std::uint16_t limit) noexcept {
    if (!limit || limit >= mtu_bytes()) return;
    max_payload_bytes_ = data_bytes(limit, cfg_.enable_crc32c,
                                    is_fixed_ ? unit_bytes_ : detail::udp::kVarFrameAlign);
    max_units_per_pkt_ = max_payload_bytes_ / unit_bytes_;
    effective_mtu_.store(limit, std::memory_order_relaxed);
  }

  void reset_subscriber(Ipv4Endpoint endpoint, std::uint32_t token, Error reason,
                        bool force_crc = false) noexcept {
    ResetBody body{.error_code = static_cast<std::uint32_t>(reason), .target_subscriber_token = token};
    PreparedPacket pkt{};
    pkt.header.ver_kind = make_ver_kind(PacketKind::Reset);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : kFlagNone;
    pkt.header.producer_id = producer_id_;
    pkt.header.payload_bytes = sizeof(body);
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = session_epoch_;
    pkt.slice1 = std::as_bytes(std::span(&body, 1));
    finalize_packet_crc(pkt, cfg_.enable_crc32c || force_crc);
    if (sink_.fanout() == UdpFanout::Multicast) {
      (void)sink_.send_packets(sock_, std::span(&pkt, 1));
    } else if (endpoint.valid_port()) {
      (void)sink_.send_targeted(sock_, endpoint, pkt);
    }
  }

  std::chrono::nanoseconds idle_timeout() const noexcept {
    constexpr auto idle = std::chrono::milliseconds{10};
    if (!admission_.strict()) return idle;
    const auto elapsed = now_monotonic_ns() - admission_.start_ns;
    const auto limit = timeout_ns(admission_.timeout);
    if (elapsed >= limit) return {};
    return std::chrono::nanoseconds(std::min(limit - elapsed, timeout_ns(idle)));
  }

  void observe_echo(std::uint64_t now_ns, std::uint32_t echo_us) noexcept {
    const auto now_us = static_cast<std::uint32_t>(now_ns / 1000);
    const std::uint32_t elapsed_us = now_us - echo_us;
    if (echo_us && elapsed_us < 60'000'000) rtt_.observe_sample_ns(elapsed_us * 1000ull);
  }

  // 自动冲刷只在稳定流量中摊薄控制包轮询。显式 progress、握手和背压始终完整步进。
  bool control_due(std::uint64_t now, bool automatic, bool ready) noexcept {
    if (automatic && ready && now - last_control_ns_ < 100'000 && ++auto_batches_ < 16) {
      return false;
    }
    auto_batches_ = 0;
    last_control_ns_ = now;
    return true;
  }

  void read_cursors(std::uint64_t& acked, std::uint64_t& sent,
                    std::uint64_t& committed) const noexcept {
    if (!is_fixed_) {
      acked = var_ring_->acked_head();
      sent = var_ring_->sent_cursor();
      committed = var_ring_->committed_tail();
    } else {
      fixed_ops_.read_cursors(fixed_ops_.ctx, &acked, &sent, &committed);
    }
  }

  void advance_sent(std::uint64_t pos) noexcept {
    if (!is_fixed_) {
      var_ring_->advance_sent(pos);
    } else {
      fixed_ops_.advance_sent(fixed_ops_.ctx, pos);
    }
  }

  void advance_acked(std::uint64_t pos) noexcept {
    if (!is_fixed_) {
      var_ring_->advance_acked(pos);
    } else {
      fixed_ops_.advance_acked(fixed_ops_.ctx, pos);
    }
  }

  void set_remote_window(std::size_t units) noexcept {
    if (!is_fixed_) {
      var_ring_->set_remote_window_bytes(units);
    } else {
      fixed_ops_.set_remote_window(fixed_ops_.ctx, units);
    }
  }

  Result<void> send_tail_probe(std::uint64_t sent_pos, std::uint64_t now_ns) noexcept {
    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Data);
    pkt.header.flags =
        static_cast<std::uint8_t>((is_fixed_ ? kFlagFixedSlots : kFlagNone) | kFlagEndOfBatch);
    pkt.header.producer_id = producer_id_;
    pkt.header.payload_bytes = 0;
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = session_epoch_;
    pkt.header.stream_pos = sent_pos;
    finalize_packet_crc(pkt, cfg_.enable_crc32c);

    last_tx_ns_ = now_ns;
    auto r = sink_.send_packets(sock_, std::span<const PreparedPacket>(&pkt, 1));
    if (!r) return salias::unexpected(r.error());
    return {};
  }

  Result<void> flush_unsent_range(std::uint64_t sent, std::uint64_t committed,
                                  std::uint64_t now_ns) noexcept {
    const std::size_t mmsg_cap =
        (cfg_.profile == Profile::LowLatency) ? 16u : DatagramSink::kMaxBatchPackets;
    auto& pkts = packets_;
    auto& next_cursors = cursors_;

    while (sent < committed) {
      const auto end = sent + std::min<std::uint64_t>(committed - sent, mmsg_cap * max_payload_bytes_);
      const bool has_expiry = !is_fixed_ && var_ring_->has_unsent_expiry();
      const auto expiry_now = has_expiry ? now_monotonic_ns() : 0;
      if (has_expiry) var_ring_->prepare_expiries(end, expiry_now);
      std::size_t batch_n = 0;
      std::uint64_t cursor = sent;
      while (cursor < committed && batch_n < mmsg_cap) {
        auto& pkt = pkts[batch_n];
        pkt.slice2 = {};
        pkt.header.magic = kSludMagic;
        pkt.header.ver_kind = make_ver_kind(PacketKind::Data);
        pkt.header.producer_id = producer_id_;
        pkt.header.channel_id = cfg_.channel_id;
        pkt.header.session_epoch = session_epoch_;
        pkt.header.stream_pos = cursor;

        if (!is_fixed_) {
          const std::size_t chunk =
              std::min<std::size_t>(static_cast<std::size_t>(committed - cursor), max_payload_bytes_);
          pkt.slice1 = var_ring_->slice(cursor, chunk);
          pkt.header.payload_bytes = static_cast<std::uint16_t>(chunk);
          pkt.header.flags = 0;
          cursor += chunk;
        } else {
          const auto slices = fixed_ops_.slice_slots(fixed_ops_.ctx, cursor, max_units_per_pkt_);
          if (slices.slot_count == 0) break;
          pkt.slice1 = slices.first;
          pkt.slice2 = slices.second;
          pkt.header.payload_bytes =
              static_cast<std::uint16_t>(slices.slot_count * unit_bytes_);
          pkt.header.flags = kFlagFixedSlots;
          cursor += slices.slot_count;
        }

        if (cursor == committed) {
          pkt.header.flags = static_cast<std::uint8_t>(pkt.header.flags | kFlagEndOfBatch);
        }
        finalize_packet_crc(pkt, cfg_.enable_crc32c);
        next_cursors[batch_n] = cursor;
        ++batch_n;
      }
      if (batch_n == 0) break;

      auto sent_count =
          sink_.send_packets(sock_, std::span<const PreparedPacket>(pkts.data(), batch_n));
      if (has_expiry) {
        const auto accepted = sent_count && *sent_count ? next_cursors[*sent_count - 1] : sent;
        var_ring_->finish_expiries(accepted, end, expiry_now);
      }
      if (!sent_count) return salias::unexpected(sent_count.error());
      if (*sent_count == 0) break;  // 内核套接字缓冲区满，保留剩余于环内待下次 step() 冲刷

      sent = next_cursors[*sent_count - 1];
      advance_sent(sent);
      last_tx_ns_ = now_ns;
      if (*sent_count < batch_n) break;
    }
    return {};
  }

  void retransmit(std::uint64_t start, std::uint64_t end, const Ipv4Endpoint& requester,
                  std::uint64_t now_ns) noexcept {
    auto& pkts = packets_;
    std::size_t batch_n = 0;
    std::uint64_t cursor = start;

    while (cursor < end && batch_n < DatagramSink::kMaxBatchPackets) {
      auto& pkt = pkts[batch_n];
      pkt.slice2 = {};
      pkt.header.magic = kSludMagic;
      pkt.header.ver_kind = make_ver_kind(PacketKind::Data);
      pkt.header.flags =
          static_cast<std::uint8_t>((is_fixed_ ? kFlagFixedSlots : kFlagNone) | kFlagRetransmit);
      pkt.header.producer_id = producer_id_;
      pkt.header.channel_id = cfg_.channel_id;
      pkt.header.session_epoch = session_epoch_;
      pkt.header.stream_pos = cursor;

      if (!is_fixed_) {
        const std::size_t chunk =
            std::min<std::size_t>(static_cast<std::size_t>(end - cursor), max_payload_bytes_);
        pkt.slice1 = var_ring_->slice(cursor, chunk);
        pkt.header.payload_bytes = static_cast<std::uint16_t>(chunk);
        cursor += chunk;
      } else {
        const std::size_t want_slots =
            std::min<std::size_t>(static_cast<std::size_t>(end - cursor), max_units_per_pkt_);
        const auto slices = fixed_ops_.slice_slots(fixed_ops_.ctx, cursor, want_slots);
        if (slices.slot_count == 0) break;
        pkt.slice1 = slices.first;
        pkt.slice2 = slices.second;
        pkt.header.payload_bytes =
            static_cast<std::uint16_t>(slices.slot_count * unit_bytes_);
        cursor += slices.slot_count;
      }
      finalize_packet_crc(pkt, cfg_.enable_crc32c);
      ++batch_n;
    }

    if (batch_n > 0) {
      last_tx_ns_ = now_ns;
      if (sink_.fanout() == UdpFanout::MultiUnicast && requester.valid_port()) {
        for (std::size_t i = 0; i < batch_n; ++i) {
          (void)sink_.send_targeted(sock_, requester, pkts[i]);
        }
      } else {
        (void)sink_.send_packets(sock_, std::span<const PreparedPacket>(pkts.data(), batch_n));
      }
    }
  }

  UdpConfig cfg_;
  bool auto_mtu_;
  std::atomic<std::uint16_t> effective_mtu_;
  detail::SchemaDescriptor schema_;
  std::uint32_t wire_family_mode_ = 0;
  bool is_fixed_ = false;
  std::size_t unit_bytes_ = 1;
  std::uint64_t ring_capacity_units_ = 0;
  BridgeAdmission admission_;
  std::uint16_t producer_id_ = 0;
  std::uint32_t session_epoch_ = 1;

  std::size_t max_payload_bytes_ = 1448;
  std::size_t max_units_per_pkt_ = 1448;

  UdpSocket sock_;
  DatagramSink sink_{};
  RecvBatchArena rx_arena_;
  RttEstimator rtt_{};
  std::atomic<std::uint32_t>* active_consumer_counter_ = nullptr;

  detail::udp::UdpVarTxRing* var_ring_ = nullptr;
  detail::udp::FixedTxRingOps fixed_ops_{};

  std::uint64_t last_hello_ns_ = 0;
  std::uint64_t last_tx_ns_ = 0;
  bool hello_pipelined_ = false;
  Error sticky_error_ = Error::Ok;
  std::uint64_t last_control_ns_ = 0;
  unsigned auto_batches_ = 0;
  std::array<PreparedPacket, DatagramSink::kMaxBatchPackets> packets_{};
  std::array<std::uint64_t, DatagramSink::kMaxBatchPackets> cursors_{};
};

class UdpSingleStreamTxCore : public UdpTxDataPlane {
 public:
  UdpSingleStreamTxCore(const UdpConfig& cfg, detail::SchemaDescriptor schema,
                        std::uint32_t wire_family_mode, bool is_fixed, std::size_t unit_bytes,
                        std::uint64_t ring_capacity_units, UdpSocket sock, Ipv4Endpoint peer_ep,
                        std::uint16_t producer_id,
                        std::atomic<std::uint32_t>* active_consumer_counter,
                        std::uint64_t required_units, bool auto_mtu = false)
      : UdpTxDataPlane(cfg, schema, wire_family_mode, is_fixed, unit_bytes, ring_capacity_units,
                       std::move(sock), producer_id, active_consumer_counter, required_units, auto_mtu) {
    sink_.configure_single(peer_ep, sock_.is_connected());
  }

  /// 发送首包 HELLO 建连请求（非阻塞，0-RTT）
  void send_initial_hello() noexcept override {
    if (sink_.has_targets()) {
      (void)send_hello_packet(now_monotonic_ns());
    }
  }

 private:
  Result<void> drive(bool flush_data, detail::udp::ControlPoll poll) noexcept override {
    const std::uint64_t now_ns = now_monotonic_ns();
    if (admission_.expired(now_ns, is_peer_ready())) {
      sticky_error_ = admission_.timeout_error;
      return salias::unexpected(sticky_error_);
    }
    if (poll != detail::udp::ControlPoll::AlreadyPolled &&
        control_due(now_ns, poll == detail::udp::ControlPoll::Automatic, is_peer_ready())) {
      if (auto dr = drain_control_packets(now_ns); !dr) return salias::unexpected(dr.error());
    }
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);

    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);

    if (!sink_.has_targets()) return {};

    // 1. 0-RTT 建连保护：尚未收到 READY 时，随首个数据包前导发送（或按退避重发）HELLO
    if (!peer_ready_) {
      if (last_hello_ns_ == 0 ||
          (now_ns - last_hello_ns_ >= rtt_.handshake_retry_ns()) ||
          (flush_data && sent == 0 && committed > 0 && !hello_pipelined_)) {
        (void)send_hello_packet(now_ns);
        hello_pipelined_ = true;
      }
    }

    // 2. 冲刷 [sent, committed) 新提交区间（自动合并多帧至满 MTU 并单次 sendmmsg 下发）
    if (admission_.strict() && !is_peer_ready()) return {};
    if (flush_data && committed > sent) {
      auto fl = flush_unsent_range(sent, committed, now_ns);
      if (!fl) return salias::unexpected(fl.error());
      read_cursors(acked, sent, committed);
    }

    // 3. Tail-Loss PTO 探测：存在在途未确认数据且超过 PTO 未发包时，发 24B 零净荷尾位置信标
    if (sent > acked && last_tx_ns_ != 0 && (now_ns - last_tx_ns_ >= rtt_.pto_ns())) {
      if (!peer_ready_) {
        (void)send_hello_packet(now_ns);
      }
      (void)send_tail_probe(sent, now_ns);
    }
    return {};
  }

 public:
  [[nodiscard]] bool is_peer_ready() const noexcept override { return peer_ready_ && sticky_error_ == Error::Ok; }
  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept override {
    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);
    if (sticky_error_ != Error::Ok) return {};
    if (!sink_.has_targets()) return idle_timeout();
    if (committed > sent) return {};
    if (admission_.strict() && !is_peer_ready()) {
      return admission_.next_timeout(last_hello_ns_, rtt_.handshake_retry_ns());
    }
    if (!peer_ready_ || sent > acked) {
      const std::uint64_t now_ns = now_monotonic_ns();
      const std::uint64_t target =
          last_tx_ns_ + (peer_ready_ ? rtt_.pto_ns() : rtt_.handshake_retry_ns());
      if (now_ns >= target) return std::chrono::nanoseconds::zero();
      return std::chrono::nanoseconds(target - now_ns);
    }
    return std::chrono::milliseconds{10};
  }

 private:
  Result<void> send_hello_packet(std::uint64_t now_ns) noexcept {
    CapacityHello hello{};
    auto pkt = build_hello_packet(hello, cfg_, schema_, wire_family_mode_, ring_capacity_units_,
                                  producer_id_, session_epoch_, admission_, now_ns, 0, auto_mtu_);
    last_hello_ns_ = now_ns;
    last_tx_ns_ = now_ns;
    auto sent = sink_.send_packets(sock_, std::span<const PreparedPacket>(&pkt, 1));
    if (!sent) return salias::unexpected(sent.error());
    return {};
  }

  void handle_retransmit_nak(const NakBody& nak, const Ipv4Endpoint& requester,
                             std::uint64_t now_ns) noexcept {
    const auto token = nak.token_and_flags & ~kNakFlagNeedHello;
    if (peer_ready_ && token != peer_token_) {
      if (token && (nak.token_and_flags & kNakFlagNeedHello)) lose_subscriber(requester, token);
      return;
    }
    if ((nak.token_and_flags & kNakFlagNeedHello) != 0) {
      (void)send_hello_packet(now_ns);
    }

    std::uint64_t acked = 0;
    std::uint64_t sent = 0;
    std::uint64_t committed = 0;
    read_cursors(acked, sent, committed);

    if (nak.missing_len == 0 || nak.missing_pos >= sent) return;
    std::uint64_t start = std::max(nak.missing_pos, acked);
    const std::uint64_t end = std::min<std::uint64_t>(nak.missing_pos + nak.missing_len, sent);
    if (start >= end) return;

    retransmit(start, end, requester, now_ns);
  }

  void lose_subscriber(Ipv4Endpoint peer, std::uint32_t token) noexcept {
    reset_subscriber(peer, token, Error::SessionLost);
    sticky_error_ = Error::SessionLost;
  }

  Result<void> drain_control_packets(std::uint64_t now_ns) noexcept {
    auto buf = rx_arena_.prepare(16);
    auto got = sock_.recv_batch(buf);
    if (!got) return salias::unexpected(got.error());
    if (!*got) return {};
    std::uint64_t acked, sent, committed;
    read_cursors(acked, sent, committed);

    for (std::size_t i = 0; i < *got; ++i) {
      const auto& d = buf[i];
      if (d.size < kSludHeaderBytes) continue;
      SludHeader hdr{};
      std::memcpy(&hdr, d.buffer, sizeof(hdr));
      if (hdr.magic != kSludMagic || unpack_version(hdr.ver_kind) != kSludVersion) continue;
      if (hdr.channel_id != cfg_.channel_id || hdr.producer_id != producer_id_) continue;
      if (admission_.strict() && hdr.session_epoch != session_epoch_) continue;
      if (sink_.primary_target().valid_port() &&
          d.sender != sink_.primary_target()) continue;
      const PacketKind kind = unpack_kind(hdr.ver_kind);
      const bool require_crc = cfg_.enable_crc32c && kind != PacketKind::Ready;
      if (!verify_incoming_crc(hdr, d.buffer, d.size, require_crc)) continue;

      if (kind == PacketKind::Reset && hdr.payload_bytes >= sizeof(ResetBody)) {
        if (hdr.session_epoch == 0 || hdr.session_epoch == session_epoch_) {
          ResetBody rb{};
          std::memcpy(&rb, d.buffer + kSludHeaderBytes, sizeof(rb));
          sticky_error_ = static_cast<Error>(rb.error_code);
          if (sticky_error_ == Error::Ok) sticky_error_ = Error::SessionLost;
          return salias::unexpected(sticky_error_);
        }
        continue;
      }

      if (hdr.session_epoch != session_epoch_) continue;
      if (!sink_.has_targets() && kind != PacketKind::Ready) continue;

      if (kind == PacketKind::Ready && hdr.payload_bytes >= sizeof(ReadyBody)) {
        MtuReady ready{};
        const auto error = decode_ready(hdr, d.buffer + kSludHeaderBytes, ready);
        const auto& rb = ready.base;
        if (rb.consumed_pos > sent || (error != Error::Ok && !sink_.has_targets())) continue;
        sticky_error_ = error;
        if (error != Error::Ok) {
          if (rb.subscriber_token) {
            reset_subscriber(d.sender, rb.subscriber_token, error,
                             (hdr.flags & kFlagCrc32c) != 0);
          }
          return unexpected(sticky_error_);
        }
        if (peer_ready_) {
          if (rb.subscriber_token != peer_token_) lose_subscriber(d.sender, rb.subscriber_token);
          else if (rb.window_capacity != peer_window_) sticky_error_ = Error::BadConfig;
        }
        if (sticky_error_ != Error::Ok) return unexpected(sticky_error_);
        limit_mtu(ready.mtu_bytes);
        sink_.add_or_update_peer(d.sender);
        peer_window_ = rb.window_capacity;
        peer_token_ = rb.subscriber_token;
        peer_ready_ = true;
        if (active_consumer_counter_ != nullptr) {
          active_consumer_counter_->store(1u, std::memory_order_relaxed);
        }
        if (rb.window_capacity > 0) {
          set_remote_window(static_cast<std::size_t>(rb.window_capacity));
        }
        advance_acked(rb.consumed_pos);
        observe_echo(now_ns, rb.echo_ts_us);
      } else if (kind == PacketKind::Sm && hdr.payload_bytes >= sizeof(SmBody)) {
        SmBody sm{};
        std::memcpy(&sm, d.buffer + kSludHeaderBytes, sizeof(sm));
        if (!peer_ready_ || peer_token_ != sm.subscriber_token || sm.consumed_pos > sent) continue;
        if (sm.window_capacity != peer_window_ || bool(hdr.flags & kFlagFixedSlots) != is_fixed_) {
          sticky_error_ = Error::BadConfig;
          return unexpected(sticky_error_);
        }
        advance_acked(sm.consumed_pos);
      } else if (kind == PacketKind::Nak && hdr.payload_bytes >= sizeof(NakBody)) {
        NakBody nak{};
        std::memcpy(&nak, d.buffer + kSludHeaderBytes, sizeof(nak));
        handle_retransmit_nak(nak, d.sender, now_ns);
        if (sticky_error_ != Error::Ok) return unexpected(sticky_error_);
      }
    }
    return {};
  }

  std::uint64_t peer_window_ = 0;
  std::uint32_t peer_token_ = 0;
  bool peer_ready_ = false;
};

// ─────────────────────────────────────────────────────────────────────────────
// 统一单流/多 Lane 接收核心（编译期/配置期 O(1) 扁平 Lane 分发，零哈希表）
// ─────────────────────────────────────────────────────────────────────────────
class UdpStreamRxCore {
 public:
  struct LaneState {
    std::uint32_t active_epoch = 0;
    Error error = Error::Ok;
    bool schema_validated = false;
    std::uint64_t required_frame_bytes = 0;
    std::uint16_t peer_mtu = 0;
    bool auto_mtu = false;
    Ipv4Endpoint sender_ep{};
    std::size_t rx_sock_idx = 0;
    std::uint64_t pto_probe_pos = 0;
    bool gap_dirty = false;
    bool saw_pto_probe = false;
    NakController nak;

    explicit LaneState(std::uint64_t seed = 1) noexcept : nak(seed) {}
  };

  UdpStreamRxCore(const UdpConfig& cfg, detail::SchemaDescriptor schema,
                  std::uint32_t wire_family_mode, bool is_fixed,
                  std::uint64_t window_capacity_units, std::size_t num_producers, UdpSocket sock,
                  Ipv4Endpoint default_peer, bool is_multicast)
      : cfg_(cfg),
        schema_(schema),
        wire_family_mode_(wire_family_mode),
        is_fixed_(is_fixed),
        window_capacity_units_(window_capacity_units),
        subscriber_token_(subscriber_token(make_session_epoch(now_monotonic_ns() ^ 0xA5A5'5A5Aull))),
        is_multicast_(is_multicast),
        sock_(std::move(sock)),
        default_peer_(default_peer),
        rx_arena_(cfg.mtu_bytes + 64u) {
    lanes_.reserve(num_producers);
    for (std::size_t p = 0; p < num_producers; ++p) {
      lanes_.emplace_back(subscriber_token_ ^ (p + 1u) * 0x9E37'79B9ull);
      lanes_.back().sender_ep = default_peer_;
    }
  }

  void bind_var_lanes(std::span<detail::udp::UdpVarRxRing> var_lanes) noexcept {
    var_lanes_ = var_lanes;
  }

  void bind_fixed_lanes(std::span<const detail::udp::FixedRxLaneOps> ops) {
    fixed_lanes_.assign(ops.begin(), ops.end());
  }

  /// 挂载 port_sharding 的额外接收分片套接字（编号 1..num_rx_queues-1）
  Result<void> attach_sharded_sockets(std::vector<UdpSocket> extra_socks,
                                      std::vector<Ipv4Endpoint> mcast_peers) noexcept {
    extra_socks_ = std::move(extra_socks);
    shard_mcast_peers_ = std::move(mcast_peers);
    return poll_group_.open(sock_, extra_socks_);
  }

  Result<std::uint64_t> pump() noexcept {
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);

    const std::size_t batch_limit = (cfg_.profile == Profile::LowLatency) ? 16u : 64u;
    std::uint64_t now_ns = 0;

    auto drain_one = [&](UdpSocket& s, std::size_t sock_idx) noexcept -> Result<void> {
      auto buf = rx_arena_.prepare(batch_limit);
      auto got = s.recv_batch(buf);
      if (!got) return salias::unexpected(got.error());
      if (*got == 0) return {};
      if (now_ns == 0) now_ns = now_monotonic_ns();
      for (std::size_t i = 0; i < *got; ++i) {
        process_datagram(buf[i], sock_idx, now_ns);
        if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);
      }
      return {};
    };

    std::uint64_t ready = 1;
    if (!extra_socks_.empty()) {
      auto mask = poll_group_.ready_mask();
      if (!mask) return unexpected(mask.error());
      ready = *mask;
    }
    const bool refresh = !extra_socks_.empty() && ready;
    while (ready) {
      const auto index = static_cast<std::size_t>(std::countr_zero(ready));
      auto& socket = index ? extra_socks_[index - 1] : sock_;
      if (auto result = drain_one(socket, index); !result) return unexpected(result.error());
      ready &= ready - 1;
    }
    // 清理水平触发队列中本轮已排空的事件，仍可读的分片会自动再次入队。
    if (refresh) (void)poll_group_.ready_mask();

    if (now_ns != 0) finalize_batch_gaps(now_ns);

    // 空轮询也可能读取上次收到的 TTL 帧，或重试因 SHM 背压而挂起的入站帧。
    const bool check_naks = has_active_nak();
    if (!now_ns && (check_naks || std::ranges::any_of(
            var_lanes_, &detail::udp::UdpVarRxRing::has_readable_frames))) {
      now_ns = now_monotonic_ns();
    }
    if (check_naks) check_nak_timers(now_ns);
    if (sticky_error_ != Error::Ok) return salias::unexpected(sticky_error_);
    return now_ns;
  }

  [[nodiscard]] bool is_peer_ready() const noexcept {
    return std::ranges::any_of(lanes_, &LaneState::schema_validated);
  }

  void notify_consumed(std::size_t lane_idx, std::uint64_t consumed_pos) noexcept {
    if (lane_idx >= lanes_.size()) return;
    auto& lane = lanes_[lane_idx];
    if (!lane.schema_validated) return;
    send_sm(lane_idx, consumed_pos);
  }

  Result<void> wait_ready(std::chrono::milliseconds timeout) noexcept {
    const std::uint64_t start = now_monotonic_ns();
    const auto limit_ns = timeout_ns(timeout);
    for (;;) {
      auto p = pump();
      if (!p) return salias::unexpected(p.error());
      if (is_peer_ready()) return {};
      if (now_monotonic_ns() - start >= limit_ns) {
        return salias::unexpected(Error::TimedOut);
      }
      std::this_thread::sleep_for(std::chrono::microseconds{50});
    }
  }

  [[nodiscard]] std::uint16_t mtu_bytes() const noexcept { return cfg_.mtu_bytes; }
  [[nodiscard]] Error sticky_error() const noexcept { return sticky_error_; }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return sock_.local_endpoint(); }
  [[nodiscard]] int native_handle() const noexcept {
    return extra_socks_.empty() ? sock_.native_handle() : poll_group_.native_handle();
  }

  [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept {
    if (std::ranges::any_of(var_lanes_, &detail::udp::UdpVarRxRing::has_readable_frames)) return {};
    for (const auto& lane : fixed_lanes_) {
      std::uint64_t consumed, contiguous;
      lane.read_cursors(lane.ctx, &consumed, &contiguous);
      if (consumed < contiguous) return {};
    }
    std::uint64_t earliest = ~std::uint64_t{0};
    for (const auto& l : lanes_) {
      if (l.nak.active()) earliest = std::min(earliest, l.nak.deadline_ns());
    }
    if (earliest == ~std::uint64_t{0}) return std::chrono::milliseconds{10};
    const std::uint64_t now_ns = now_monotonic_ns();
    if (now_ns >= earliest) return std::chrono::nanoseconds::zero();
    return std::chrono::nanoseconds(earliest - now_ns);
  }

 private:
  // 协议错误只终止对应生产者的会话。单生产者仍通过原有接口报告终止错误。
  void fail_lane(LaneState& lane, Error error) noexcept {
    lane.error = error;
    lane.schema_validated = false;
    lane.gap_dirty = false;
    lane.saw_pto_probe = false;
    lane.nak.reset();
    if (lanes_.size() == 1 || std::ranges::all_of(lanes_, [](const LaneState& l) {
          return l.active_epoch != 0 && l.error != Error::Ok;
        })) sticky_error_ = error;
  }

  [[nodiscard]] bool has_active_nak() const noexcept {
    for (const auto& l : lanes_) {
      if (l.nak.active()) return true;
    }
    return false;
  }

  void read_lane_cursors(std::size_t idx, std::uint64_t& consumed,
                         std::uint64_t& contiguous) const noexcept {
    if (!is_fixed_) {
      consumed = var_lanes_[idx].consumed_head();
      contiguous = var_lanes_[idx].contiguous_tail();
    } else {
      fixed_lanes_[idx].read_cursors(fixed_lanes_[idx].ctx, &consumed, &contiguous);
    }
  }

  std::uint32_t query_first_missing(std::size_t idx, std::uint64_t contiguous) const noexcept {
    if (!is_fixed_) return var_lanes_[idx].sack().first_missing_bytes(contiguous);
    return fixed_lanes_[idx].first_missing(fixed_lanes_[idx].ctx, contiguous);
  }

  void process_datagram(const IncomingDatagram& d, std::size_t rx_sock_idx,
                        std::uint64_t now_ns) noexcept {
    if (d.size < kSludHeaderBytes) return;
    SludHeader hdr{};
    std::memcpy(&hdr, d.buffer, sizeof(hdr));
    if (hdr.magic != kSludMagic || unpack_version(hdr.ver_kind) != kSludVersion) return;
    if (hdr.channel_id != cfg_.channel_id || hdr.producer_id >= lanes_.size()) return;

    if (cfg_.fanout == UdpFanout::Unicast && lanes_.size() == 1 && default_peer_.valid_port() &&
        !lanes_[0].schema_validated && d.sender != default_peer_) return;
    const PacketKind kind = unpack_kind(hdr.ver_kind);
    const bool require_crc = cfg_.enable_crc32c && kind != PacketKind::Hello;
    if (!verify_incoming_crc(hdr, d.buffer, d.size, require_crc)) {
      // CRC 失败时 producer_id 也不可信。共享 socket 丢弃坏包，缺口由 NAK/PTO 修复。
      if (cfg_.enable_crc32c && lanes_.size() == 1 &&
          (!lanes_[0].schema_validated || d.sender == lanes_[0].sender_ep)) {
        sticky_error_ = Error::ChecksumMismatch;
      }
      return;
    }

    const std::size_t lane_idx = hdr.producer_id;
    auto& lane = lanes_[lane_idx];
    if (lane.error != Error::Ok && kind != PacketKind::Hello) return;

    // 组播控制监听：若收到其他同组订阅者的 NAK，执行随机退避组播 NAK 抑制！
    if (kind == PacketKind::Nak && hdr.payload_bytes >= sizeof(NakBody)) {
      NakBody peer_nak{};
      std::memcpy(&peer_nak, d.buffer + kSludHeaderBytes, sizeof(peer_nak));
      const std::uint32_t peer_tok = peer_nak.token_and_flags & ~kNakFlagNeedHello;
      if (lane.schema_validated && hdr.session_epoch == lane.active_epoch &&
          peer_tok != subscriber_token_ && is_multicast_) {
        const std::uint64_t base_delay =
            std::max<std::uint64_t>(static_cast<std::uint64_t>(cfg_.nak_delay.count()) * 1000ull,
                                    100'000ull);
        lane.nak.suppress(peer_nak.missing_pos, peer_nak.missing_len, now_ns, base_delay, true);
      }
      return;
    }

    if (kind == PacketKind::Reset && hdr.payload_bytes >= sizeof(ResetBody)) {
      ResetBody rb{};
      std::memcpy(&rb, d.buffer + kSludHeaderBytes, sizeof(rb));
      if (lane.active_epoch == 0) {
        if (!rb.target_subscriber_token) return;
        if (cfg_.fanout == UdpFanout::Unicast && default_peer_.valid_port() && d.sender != default_peer_) return;
      } else if (hdr.session_epoch != lane.active_epoch || d.sender != lane.sender_ep ||
                 rx_sock_idx != lane.rx_sock_idx) {
        return;
      }
      const std::uint32_t my_token = subscriber_token_;
      if (rb.target_subscriber_token != 0 && rb.target_subscriber_token != my_token) {
        return;  // 组播下针对其他慢订阅者的定向驱逐 RESET，本健康节点直接忽略
      }
      fail_lane(lane, rb.error_code ? static_cast<Error>(rb.error_code) : Error::SessionLost);
      return;
    }

    // 只让验证通过的 HELLO 建立反向路径，旧会话和未知来源不能重定向控制报文。
    if (!d.sender.valid_port()) return;
    // 同一主机重启后临时源端口可能改变。仅让新会话的 HELLO 进入完整校验，
    // 不允许其他端口改变既有会话的回包地址或通过畸形握手终止它。
    const bool changed_port = lane.schema_validated && d.sender != lane.sender_ep;
    if (lane.schema_validated) {
      if (rx_sock_idx != lane.rx_sock_idx || d.sender.ip_net() != lane.sender_ep.ip_net()) return;
      if (kind == PacketKind::Hello) {
        if (changed_port && hdr.session_epoch == lane.active_epoch) return;
      } else if (changed_port || hdr.session_epoch != lane.active_epoch) {
        return;
      }
    }
    if (kind == PacketKind::Hello) {
      const bool peer_crc = (hdr.flags & kFlagCrc32c) != 0;
      // 握手被拒时尚未写入接收环，允许修正配置的生产者重新握手。
      if (lane.error != Error::Ok && lane.active_epoch != 0) {
        send_reset(lane_idx, hdr.session_epoch, lane.error, d.sender, rx_sock_idx, peer_crc);
        return;
      }
      const bool auto_mtu = (hdr.flags & kFlagAutoMtu) != 0;
      const bool extended = (hdr.flags & kFlagFrameCapacity) != 0;
      const auto expected_size = extended ? sizeof(CapacityHello) : sizeof(HelloBody);
      CapacityHello hello{};
      Error err = Error::Ok;
      if (hdr.payload_bytes == expected_size) {
        std::memcpy(&hello, d.buffer + kSludHeaderBytes, expected_size);
        err = validate_hello_schema(hello.base, schema_, wire_family_mode_);
      } else {
        err = Error::BadConfig;
      }
      const auto& hb = hello.base;
      const auto required = hello.required_frame_bytes;
      if (peer_crc != cfg_.enable_crc32c || hdr.session_epoch == 0 ||
          (!is_fixed_ && hdr.stream_pos % detail::udp::kVarFrameAlign != 0) ||
          (is_fixed_ && !data_bytes(hb.mtu_bytes, peer_crc, schema_.payload_size)) ||
          bool(hdr.flags & kFlagFixedSlots) != is_fixed_ || hb.ring_capacity == 0 ||
          hb.mtu_bytes < kMinSludDatagramBytes || hb.mtu_bytes > kMaxSludDatagramBytes ||
          (!auto_mtu && hb.mtu_bytes > cfg_.mtu_bytes) ||
          (extended && (is_fixed_ || required < detail::udp::kVarHeaderBytes ||
                        required % detail::udp::kVarFrameAlign != 0 ||
                        required > hb.ring_capacity || required > window_capacity_units_)) ||
          (lane.schema_validated && hdr.session_epoch == lane.active_epoch &&
           (lane.peer_mtu != hb.mtu_bytes || lane.auto_mtu != auto_mtu ||
            lane.required_frame_bytes != required))) {
        if (err == Error::Ok) err = Error::BadConfig;
      }
      if (err != Error::Ok) {
        if (changed_port) return;
        send_reset(lane_idx, hdr.session_epoch, err, d.sender, rx_sock_idx, peer_crc);
        fail_lane(lane, err);
        return;
      }
      if (lane.active_epoch != 0 && lane.active_epoch != hdr.session_epoch) {
        send_reset(lane_idx, hdr.session_epoch, Error::SessionLost, d.sender, rx_sock_idx);
        fail_lane(lane, Error::SessionLost);
        return;
      }
      // 新成员从组播 HELLO 指定的整帧边界开始。重复 HELLO 不得跳过现有成员的未读消息。
      if (is_multicast_ && !lane.schema_validated && hdr.stream_pos != 0) {
        if (is_fixed_) {
          fixed_lanes_[lane_idx].reset_session(fixed_lanes_[lane_idx].ctx, hdr.stream_pos);
        } else {
          var_lanes_[lane_idx].reset_session(hdr.stream_pos);
        }
      }
      lane.sender_ep = d.sender;
      lane.rx_sock_idx = rx_sock_idx;
      lane.active_epoch = hdr.session_epoch;
      lane.error = Error::Ok;
      lane.schema_validated = true;
      lane.required_frame_bytes = required;
      lane.peer_mtu = hb.mtu_bytes;
      lane.auto_mtu = auto_mtu;
      std::uint64_t cons = 0;
      std::uint64_t cont = 0;
      read_lane_cursors(lane_idx, cons, cont);
      send_ready(lane_idx, cons, hb.send_ts_us);
      return;
    }

    if (kind == PacketKind::Gap && hdr.payload_bytes >= sizeof(GapBody)) {
      if (!lane.schema_validated || hdr.session_epoch != lane.active_epoch) return;
      GapBody gb{};
      std::memcpy(&gb, d.buffer + kSludHeaderBytes, sizeof(gb));
      std::uint64_t consumed = 0, contiguous = 0;
      read_lane_cursors(lane_idx, consumed, contiguous);
      if (gb.new_stream_pos <= contiguous) return;
      bool gap_ok = false;
      if (!is_fixed_) {
        if (gb.new_stream_pos % detail::udp::kVarFrameAlign) return;
        gap_ok = var_lanes_[lane_idx].skip_to_gap(gb.new_stream_pos, now_ns);
      } else {
        gap_ok = fixed_lanes_[lane_idx].skip_to_gap(fixed_lanes_[lane_idx].ctx, gb.new_stream_pos);
      }
      if (!gap_ok) {
        const Error ring_err =
            (!is_fixed_ && var_lanes_[lane_idx].corruption_error() != Error::Ok)
                ? var_lanes_[lane_idx].corruption_error()
                : Error::SessionLost;
        send_reset(lane_idx, lane.active_epoch,
                   ring_err == Error::SessionLost ? Error::SessionLost : Error::BadConfig,
                   d.sender, rx_sock_idx);
        fail_lane(lane, ring_err);
        return;
      }
      lane.gap_dirty = true;
      return;
    }

    if (kind == PacketKind::Data) {
      // 0-RTT 数据可能先于降 MTU 的 READY。超出本机预算的片段由 NAK/PTO 补发。
      if (lane.auto_mtu && d.size > cfg_.mtu_bytes) return;
      if (lane.schema_validated && d.size > lane.peer_mtu) {
        send_reset(lane_idx, hdr.session_epoch, Error::BadConfig, d.sender, rx_sock_idx);
        fail_lane(lane, Error::BadConfig);
        return;
      }
      if (!lane.schema_validated) {
        // 0-RTT 首包 HELLO 丢失而 DATA 先到：绝不交付未校验 Schema 的载荷，立即带 NEED_HELLO 请求补发
        send_nak(lane_idx, hdr.session_epoch, 0, 0, true, &d.sender, rx_sock_idx);
        return;
      }
      const std::span<const std::byte> payload(d.buffer + kSludHeaderBytes, hdr.payload_bytes);

      // 处理 24B 零净荷 PTO 尾位置探测包（延迟至整批 recvmmsg 落环后统一判定，消除同批乱序假 NAK）
      if (payload.empty()) {
        lane.pto_probe_pos =
            lane.saw_pto_probe ? std::max(lane.pto_probe_pos, hdr.stream_pos) : hdr.stream_pos;
        lane.saw_pto_probe = true;
        return;
      }

      bool ok = false;
      if (!is_fixed_) {
        ok = var_lanes_[lane_idx].ingest_bytes(hdr.stream_pos, payload, now_ns);
        if (!ok && var_lanes_[lane_idx].corruption_error() != Error::Ok) {
          send_reset(lane_idx, lane.active_epoch, Error::BadConfig, d.sender, rx_sock_idx);
          fail_lane(lane, var_lanes_[lane_idx].corruption_error());
          return;
        }
      } else {
        ok = fixed_lanes_[lane_idx].ingest_slots(fixed_lanes_[lane_idx].ctx, hdr.stream_pos,
                                                 payload);
      }
      if (!ok) return;
      lane.gap_dirty = true;
    }
  }

  void finalize_batch_gaps(std::uint64_t now_ns) noexcept {
    const std::uint64_t base_delay =
        static_cast<std::uint64_t>(cfg_.nak_delay.count()) * 1000ull;
    const std::uint64_t fire_cooldown = std::max<std::uint64_t>(base_delay * 2u, 400'000ull);
    for (std::size_t idx = 0; idx < lanes_.size(); ++idx) {
      auto& lane = lanes_[idx];
      if (!lane.schema_validated || (!lane.gap_dirty && !lane.saw_pto_probe)) {
        lane.gap_dirty = false;
        lane.saw_pto_probe = false;
        continue;
      }
      std::uint64_t cons = 0;
      std::uint64_t cont = 0;
      read_lane_cursors(idx, cons, cont);
      if (lane.gap_dirty) {
        lane.gap_dirty = false;
        const std::uint32_t miss = query_first_missing(idx, cont);
        lane.nak.update_gap(cont, miss, now_ns, base_delay, is_multicast_);
        if (miss > 0 && lane.nak.should_fire(now_ns, fire_cooldown, is_multicast_)) {
          send_nak(idx, lane.active_epoch, cont, miss, false);
        }
      }
      if (lane.saw_pto_probe) {
        lane.saw_pto_probe = false;
        const std::uint64_t probe_pos = lane.pto_probe_pos;
        lane.pto_probe_pos = 0;
        if (probe_pos > cont) {
          const auto gap = static_cast<std::uint32_t>(
              std::min<std::uint64_t>(probe_pos - cont, 0xFFFF'FFFFull));
          lane.nak.update_gap(cont, gap, now_ns, is_multicast_ ? base_delay : 0ull, is_multicast_);
          if (lane.nak.should_fire(now_ns, std::max<std::uint64_t>(base_delay, 400'000ull),
                                   is_multicast_)) {
            send_nak(idx, lane.active_epoch, cont, gap, false);
          }
        } else if (probe_pos == cont) {
          // 所有数据均已收齐，说明此前反向 SM 可能丢失，立即补发 SM 解除发送端满窗等待
          send_sm(idx, cons);
        }
      }
    }
  }

  void check_nak_timers(std::uint64_t now_ns) noexcept {
    const std::uint64_t base_delay =
        static_cast<std::uint64_t>(cfg_.nak_delay.count()) * 1000ull;
    const std::uint64_t cooldown = std::max<std::uint64_t>(base_delay * 2u, 500'000ull);
    for (std::size_t idx = 0; idx < lanes_.size(); ++idx) {
      auto& lane = lanes_[idx];
      if (!lane.nak.active() || !lane.schema_validated) continue;
      std::uint64_t cons = 0;
      std::uint64_t cont = 0;
      read_lane_cursors(idx, cons, cont);
      const std::uint32_t miss = query_first_missing(idx, cont);
      if (miss == 0 && lane.nak.missing_pos() < cont) {
        lane.nak.reset();
        continue;
      }
      const std::uint32_t eff_miss = (miss > 0) ? miss : lane.nak.missing_len();
      if (eff_miss > 0 && lane.nak.should_fire(now_ns, cooldown, is_multicast_)) {
        send_nak(idx, lane.active_epoch, cont, eff_miss, false);
      }
    }
  }

  void send_control_to_producer(std::size_t lane_idx, PreparedPacket& pkt,
                                bool multicast_also = false, const Ipv4Endpoint* reply = nullptr,
                                std::size_t reply_sock = 0, bool force_crc = false) noexcept {
    finalize_packet_crc(pkt, cfg_.enable_crc32c || force_crc);
    const auto& lane = lanes_[lane_idx];
    const auto sock_idx = reply ? reply_sock : lane.rx_sock_idx;
    const auto& peer = reply ? *reply : lane.sender_ep;
    UdpSocket& active_sock =
        (sock_idx > 0 && sock_idx <= extra_socks_.size())
            ? extra_socks_[sock_idx - 1u]
            : sock_;
    const Ipv4Endpoint& active_mcast_peer =
        (sock_idx > 0 && sock_idx <= shard_mcast_peers_.size())
            ? shard_mcast_peers_[sock_idx - 1u]
            : default_peer_;

    if (active_sock.is_connected()) {
      OutgoingDatagram out{};
      fill_outgoing_iov(out, pkt);
      if (!active_sock.send_one(out)) sticky_error_ = Error::PlatformFail;
      return;
    }
    if (peer.valid_port()) {
      OutgoingDatagram out{};
      out.peer = &peer;
      fill_outgoing_iov(out, pkt);
      if (!active_sock.send_one(out)) sticky_error_ = Error::PlatformFail;
    }
    // 组播 NAK 抑制：若配置了组播组，同时向对应分片组播组广播 NAK 以便同组兄弟订阅者抑制自身 NAK！
    if (multicast_also && is_multicast_ && active_mcast_peer.valid_port() &&
        active_mcast_peer != peer) {
      OutgoingDatagram mcast_out{};
      mcast_out.peer = &active_mcast_peer;
      fill_outgoing_iov(mcast_out, pkt);
      if (!active_sock.send_one(mcast_out)) sticky_error_ = Error::PlatformFail;
    }
  }

  void send_ready(std::size_t lane_idx, std::uint64_t consumed, std::uint32_t echo_ts_us) noexcept {
    MtuReady ready{};
    auto& rb = ready.base;
    rb.consumed_pos = consumed;
    rb.window_capacity = window_capacity_units_;
    rb.subscriber_token = subscriber_token_;
    rb.echo_ts_us = echo_ts_us;

    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Ready);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : kFlagNone;
    pkt.header.producer_id = static_cast<std::uint16_t>(lane_idx);
    if (lanes_[lane_idx].required_frame_bytes != 0) pkt.header.flags |= kFlagFrameCapacity;
    pkt.header.payload_bytes = sizeof(ReadyBody);
    if (lanes_[lane_idx].auto_mtu && lanes_[lane_idx].peer_mtu > cfg_.mtu_bytes) {
      pkt.header.flags |= kFlagAutoMtu;
      pkt.header.payload_bytes = sizeof(MtuReady);
      ready.mtu_bytes = cfg_.mtu_bytes;
    }
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = lanes_[lane_idx].active_epoch;
    pkt.header.stream_pos = consumed;
    pkt.slice1 = std::as_bytes(std::span(&ready, 1)).first(pkt.header.payload_bytes);
    send_control_to_producer(lane_idx, pkt);
  }

  void send_sm(std::size_t lane_idx, std::uint64_t consumed) noexcept {
    SmBody sm{};
    sm.consumed_pos = consumed;
    sm.window_capacity = window_capacity_units_;
    sm.subscriber_token = subscriber_token_;

    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Sm);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : kFlagNone;
    pkt.header.producer_id = static_cast<std::uint16_t>(lane_idx);
    pkt.header.payload_bytes = sizeof(SmBody);
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = lanes_[lane_idx].active_epoch;
    pkt.header.stream_pos = consumed;
    pkt.slice1 = std::span<const std::byte>(reinterpret_cast<const std::byte*>(&sm), sizeof(sm));
    send_control_to_producer(lane_idx, pkt);
  }

  void send_nak(std::size_t lane_idx, std::uint32_t epoch, std::uint64_t missing_pos,
                std::uint32_t missing_len, bool need_hello,
                const Ipv4Endpoint* reply = nullptr, std::size_t rx_sock_idx = 0) noexcept {
    NakBody nb{};
    nb.missing_pos = missing_pos;
    nb.missing_len = missing_len;
    nb.token_and_flags =
        subscriber_token_ | (need_hello ? kNakFlagNeedHello : 0u);

    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Nak);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : kFlagNone;
    pkt.header.producer_id = static_cast<std::uint16_t>(lane_idx);
    pkt.header.payload_bytes = sizeof(NakBody);
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = epoch;
    pkt.header.stream_pos = missing_pos;
    pkt.slice1 = std::span<const std::byte>(reinterpret_cast<const std::byte*>(&nb), sizeof(nb));
    send_control_to_producer(lane_idx, pkt, !need_hello, reply, rx_sock_idx);
  }

  void send_reset(std::size_t lane_idx, std::uint32_t epoch, Error reason,
                  const Ipv4Endpoint& sender, std::size_t rx_sock_idx,
                  bool force_crc = false) noexcept {
    ResetBody rb{};
    rb.error_code = static_cast<std::uint32_t>(reason);
    rb.target_subscriber_token = subscriber_token_;

    PreparedPacket pkt{};
    pkt.header.magic = kSludMagic;
    pkt.header.ver_kind = make_ver_kind(PacketKind::Reset);
    pkt.header.flags = is_fixed_ ? kFlagFixedSlots : kFlagNone;
    pkt.header.producer_id = static_cast<std::uint16_t>(lane_idx);
    pkt.header.payload_bytes = sizeof(ResetBody);
    pkt.header.channel_id = cfg_.channel_id;
    pkt.header.session_epoch = epoch;
    pkt.header.stream_pos = 0;
    pkt.slice1 = std::span<const std::byte>(reinterpret_cast<const std::byte*>(&rb), sizeof(rb));
    send_control_to_producer(lane_idx, pkt, false, &sender, rx_sock_idx, force_crc);
  }

  UdpConfig cfg_;
  detail::SchemaDescriptor schema_;
  std::uint32_t wire_family_mode_ = 0;
  bool is_fixed_ = false;
  std::uint64_t window_capacity_units_ = 0;
  std::uint32_t subscriber_token_ = 1;
  bool is_multicast_ = false;

  UdpSocket sock_;
  std::vector<UdpSocket> extra_socks_{};
  RxPollGroup poll_group_;
  Ipv4Endpoint default_peer_{};
  std::vector<Ipv4Endpoint> shard_mcast_peers_{};
  RecvBatchArena rx_arena_;

  std::vector<LaneState> lanes_;
  std::span<detail::udp::UdpVarRxRing> var_lanes_{};
  std::vector<detail::udp::FixedRxLaneOps> fixed_lanes_{};

  Error sticky_error_ = Error::Ok;
};

}  // namespace salias::udp
