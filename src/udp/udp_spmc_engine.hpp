/**
 * @file src/udp/udp_spmc_engine.hpp
 * @brief SPMC / MPMC 多订阅者双模扇出发送引擎（L2/L3 硬件组播 + 共享 iovec MultiUnicast + 慢远端熔断驱逐）。
 * @details 严格遵循设计文档 §5.2：
 *          1. RemoteConsumerTable：64 字节对齐 SoA 紧凑数组（kMaxRemoteConsumers = 64），
 *             非活跃槽置 UINT64_MAX 使 min_consumed_pos() / min_window_capacity() 编译为无分支可 SIMD 向量化归约；
 *          2. Multicast 模式：O(1) 单次 sendmmsg 发往组播组（支持 8972B Jumbo Frame），组播 NAK 重传与定向 token RESET 驱逐；
 *          3. MultiUnicast 模式：共享物理内存 iovec 单次 sendmmsg 扇出，单点丢包时仅对 requester 单播精准补包（零健康节点浪费）；
 *          4. slow_consumer_timeout 慢远端熔断：仅在 sent > consumed_[i] 且停滞超阈值时驱逐慢节点（不误杀空闲健康节点），
 *             自动发送 RESET(Error::SessionLost, target_token)、移出 MultiUnicast 目标集并立即推进 acked_head 解除背压。
 */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <thread>
#include <vector>

#include "salias/config.hpp"
#include "salias/detail/udp/udp_publisher.hpp"
#include "salias/detail/udp/udp_var_ring.hpp"
#include "salias/error.hpp"
#include "udp/datagram_sink.hpp"
#include "udp/sack_tracker.hpp"
#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"
#include "udp/udp_spsc_engine.hpp"

namespace salias::udp {

class RemoteConsumerTable {
public:
    static constexpr std::size_t kMaxRemoteConsumers = 64;
    static constexpr std::uint64_t kInactiveCursor = std::numeric_limits<std::uint64_t>::max();

    enum class State : std::uint8_t {
        Free = 0,
        Active = 1,
    };

    enum class UpsertStatus : std::uint8_t {
        Ok = 0,
        Added = 1,
        AlreadyEvicted = 2,
        Full = 3,
        IdentityChanged,
        InvalidWindow,
        Unknown,
    };

    struct EvictedPeer {
        Ipv4Endpoint endpoint{};
        std::uint32_t token = 0;
    };

    explicit RemoteConsumerTable(std::uint16_t max_consumers = kMaxRemoteConsumers,
                                 bool shared_endpoint = true) noexcept
        : max_consumers_(static_cast<std::uint16_t>(
              std::clamp<std::size_t>(max_consumers, 1u, kMaxRemoteConsumers))),
          shared_endpoint_(shared_endpoint) {
        consumed_.fill(kInactiveCursor);
        window_cap_.fill(kInactiveCursor);
        stall_since_ns_.fill(0);
        tokens_.fill(0);
        state_.fill(State::Free);
        handshake_ready_.fill(false);
    }

    /// 静态 MultiUnicast 对端预注册：防止在某订阅者尚未回复 READY 前，其他快订阅者推进 min_consumed 覆写尚未发出的首段数据
    void pre_register_peer(const Ipv4Endpoint& ep) noexcept {
        if (!ep.valid_port() || active_count_ >= max_consumers_) return;
        for (std::size_t i = 0; i < max_consumers_; ++i) {
            if (state_[i] == State::Active && endpoints_[i] == ep) return;
        }
        const bool already_required = required_endpoint(ep);
        if (!already_required && pre_registered_count_ >= kMaxRemoteConsumers) return;
        for (std::size_t i = 0; i < max_consumers_; ++i) {
            if (state_[i] == State::Free) {
                state_[i] = State::Active;
                endpoints_[i] = ep;
                tokens_[i] = 0;
                consumed_[i] = 0;
                window_cap_[i] = kInactiveCursor;
                stall_since_ns_[i] = 0;
                handshake_ready_[i] = false;
                if (!already_required) {
                    required_endpoints_[pre_registered_count_++] = ep;
                }
                ++active_count_;
                return;
            }
        }
    }

    bool required_endpoint(const Ipv4Endpoint& ep) const noexcept {
        for (std::size_t i = 0; i < pre_registered_count_; ++i) {
            if (required_endpoints_[i] == ep) return true;
        }
        return false;
    }

    std::uint64_t admitted_window(std::uint32_t token, const Ipv4Endpoint& ep) const noexcept {
        for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
            if (handshake_ready_[i] && tokens_[i] == token && endpoints_[i] == ep) {
                return window_cap_[i];
            }
        }
        return 0;
    }

    UpsertStatus upsert(std::uint32_t token, const Ipv4Endpoint& ep, std::uint64_t consumed_pos,
                        std::uint64_t window_cap, std::uint64_t sent_pos,
                        std::uint64_t now_ns, bool ready = true) noexcept {
        if (!token || !ep.valid_port() || consumed_pos > sent_pos) return UpsertStatus::Unknown;
        if (is_evicted(token, ep)) return UpsertStatus::AlreadyEvicted;
        std::size_t free_slot = max_consumers_;
        for (std::size_t i = 0; i < max_consumers_; ++i) {
            if (state_[i] == State::Free) {
                if (free_slot == max_consumers_) free_slot = i;
                continue;
            }
            if (endpoints_[i] != ep) {
                if (tokens_[i] == token) return UpsertStatus::Unknown;
                continue;
            }
            if (tokens_[i] && tokens_[i] != token) {
                // 组播允许多个 token 共用一个端口。静态单播换 token 代表接收者重启。
                if (!shared_endpoint_ || required_endpoint(ep)) {
                    return ready ? UpsertStatus::IdentityChanged : UpsertStatus::Unknown;
                }
                continue;
            }
            if (!handshake_ready_[i]) {
                if (!ready) return UpsertStatus::Unknown;
                tokens_[i] = token;
                window_cap_[i] = window_cap;
                handshake_ready_[i] = true;
                ++ready_count_;
                if (consumed_pos > consumed_[i]) consumed_[i] = consumed_pos;
                stall_since_ns_[i] = sent_pos > consumed_[i] ? now_ns : 0;
                return UpsertStatus::Ok;
            } else if (window_cap_[i] != window_cap) {
                return UpsertStatus::InvalidWindow;
            }
            if (consumed_pos > consumed_[i]) {
                consumed_[i] = consumed_pos;
                stall_since_ns_[i] = sent_pos > consumed_pos ? now_ns : 0;
            }
            return UpsertStatus::Ok;
        }
        if (!ready) return UpsertStatus::Unknown;
        if (free_slot == max_consumers_) return UpsertStatus::Full;
        state_[free_slot] = State::Active;
        tokens_[free_slot] = token;
        endpoints_[free_slot] = ep;
        consumed_[free_slot] = consumed_pos;
        window_cap_[free_slot] = window_cap;
        stall_since_ns_[free_slot] = sent_pos > consumed_pos ? now_ns : 0;
        handshake_ready_[free_slot] = true;
        ++active_count_;
        ++ready_count_;
        return UpsertStatus::Added;
    }

    void record_eviction(std::uint32_t token, const Ipv4Endpoint& ep) noexcept {
        if (!is_evicted(token, ep)) {
            evicted_[next_eviction_++ % kMaxRemoteConsumers] = {ep, token};
        }
    }

    // 静态对端在 READY 前已占用槽位。即使表满了，也要允许它重试握手。
    [[nodiscard]] bool can_start_handshake(const Ipv4Endpoint& ep) const noexcept {
        if (!full()) return true;
        for (std::size_t i = 0; i < max_consumers_; ++i) {
            if (state_[i] == State::Active && !handshake_ready_[i] && endpoints_[i] == ep) return true;
        }
        return false;
    }

    [[nodiscard]] bool is_evicted(std::uint32_t token, const Ipv4Endpoint& ep) const noexcept {
        for (std::size_t i = 0; i < std::min(next_eviction_, kMaxRemoteConsumers); ++i) {
            const auto& old = evicted_[i];
            if (token != 0 && old.token == token) return true;
            if ((!old.token || !shared_endpoint_) && ep.valid_port() && old.endpoint == ep) return true;
        }
        return false;
    }

    /// 无分支可 SIMD 向量化归约：所有非活跃槽均存 UINT64_MAX
    [[nodiscard]] std::uint64_t min_consumed_pos() const noexcept {
        std::uint64_t m = kInactiveCursor;
        for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
            m = std::min(m, consumed_[i]);
        }
        return m;
    }

    [[nodiscard]] std::uint64_t min_window_capacity() const noexcept {
        std::uint64_t m = kInactiveCursor;
        for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
            m = std::min(m, window_cap_[i]);
        }
        return m;
    }

    /// 检查并驱逐超过 slow_consumer_timeout 仍停滞在 sent_pos 之后的慢远端消费者
    std::size_t evict_slow_consumers(std::uint64_t now_ns, std::uint64_t sent_pos,
                                     std::uint64_t timeout_ns,
                                     std::span<EvictedPeer> out_evicted) noexcept {
        if (timeout_ns == 0 || active_count_ == 0) return 0;
        std::size_t count = 0;
        for (std::size_t i = 0; i < kMaxRemoteConsumers; ++i) {
            if (state_[i] != State::Active) continue;
            if (sent_pos > consumed_[i]) {
                if (stall_since_ns_[i] == 0) {
                    stall_since_ns_[i] = now_ns;
                } else if (now_ns >= stall_since_ns_[i] && (now_ns - stall_since_ns_[i]) >= timeout_ns) {
                    if (count < out_evicted.size()) {
                        out_evicted[count] = EvictedPeer{endpoints_[i], tokens_[i]};
                    }
                    ++count;
                    // 延迟报文的拒绝记录与活动槽分开，循环保留最近 64 次驱逐。
                    evicted_[next_eviction_++ % kMaxRemoteConsumers] = {endpoints_[i], tokens_[i]};
                    state_[i] = State::Free;
                    tokens_[i] = 0;
                    endpoints_[i] = {};
                    consumed_[i] = kInactiveCursor;
                    window_cap_[i] = kInactiveCursor;
                    stall_since_ns_[i] = 0;
                    if (handshake_ready_[i]) {
                        handshake_ready_[i] = false;
                        --ready_count_;
                    }
                    --active_count_;
                }
            } else {
                stall_since_ns_[i] = 0;
            }
        }
        return count;
    }

    [[nodiscard]] std::uint32_t active_count() const noexcept {
        return static_cast<std::uint32_t>(active_count_);
    }
    [[nodiscard]] bool full() const noexcept { return active_count_ >= max_consumers_; }
    [[nodiscard]] std::uint32_t ready_count() const noexcept {
        return static_cast<std::uint32_t>(ready_count_);
    }
    [[nodiscard]] std::uint32_t pre_registered_count() const noexcept {
        return static_cast<std::uint32_t>(pre_registered_count_);
    }

private:
    alignas(64) std::array<std::uint64_t, kMaxRemoteConsumers> consumed_{};
    alignas(64) std::array<std::uint64_t, kMaxRemoteConsumers> window_cap_{};
    alignas(64) std::array<std::uint64_t, kMaxRemoteConsumers> stall_since_ns_{};
    std::array<std::uint32_t, kMaxRemoteConsumers> tokens_{};
    std::array<Ipv4Endpoint, kMaxRemoteConsumers> endpoints_{};
    std::array<Ipv4Endpoint, kMaxRemoteConsumers> required_endpoints_{};
    std::array<State, kMaxRemoteConsumers> state_{};
    std::array<EvictedPeer, kMaxRemoteConsumers> evicted_{};
    std::size_t next_eviction_ = 0;
    std::array<bool, kMaxRemoteConsumers> handshake_ready_{};
    std::uint16_t max_consumers_ = kMaxRemoteConsumers;
    bool shared_endpoint_;
    std::size_t active_count_ = 0;
    std::size_t ready_count_ = 0;
    std::size_t pre_registered_count_ = 0;
};

// ─────────────────────────────────────────────────────────────────────────────
// SPMC / MPMC 双模扇出发送核心（Multicast + MultiUnicast + 慢远端熔断）
// ─────────────────────────────────────────────────────────────────────────────
class UdpSpmcTxCore : public UdpTxDataPlane {
    static constexpr std::uint64_t kDefaultDiscoveryIntervalNs = 50'000'000;

public:
    UdpSpmcTxCore(const UdpConfig& cfg, detail::SchemaDescriptor schema,
                  std::uint32_t wire_family_mode, bool is_fixed, std::size_t unit_bytes,
                  std::uint64_t ring_capacity_units, UdpSocket sock, Ipv4Endpoint group_or_peer_ep,
                  std::span<const Ipv4Endpoint> unicast_peers, std::uint16_t producer_id,
                  std::atomic<std::uint32_t>* active_consumer_counter,
                  std::uint64_t required_units, bool auto_mtu = false)
        : UdpTxDataPlane(cfg, schema, wire_family_mode, is_fixed, unit_bytes, ring_capacity_units,
                         std::move(sock), producer_id, active_consumer_counter, required_units,
                         auto_mtu, /*default_ctrl_rx_cap=*/32),
          slow_timeout_ns_(timeout_ns(cfg.slow_consumer_timeout)),
          discovery_interval_ns_(cfg.tuning.multicast_discovery_interval.count() > 0
                                     ? timeout_ns(cfg.tuning.multicast_discovery_interval)
                                     : kDefaultDiscoveryIntervalNs),
          consumers_(cfg.num_consumers, cfg.fanout == UdpFanout::Multicast) {
        if (cfg.fanout == UdpFanout::Multicast) {
            sink_.configure_multicast(group_or_peer_ep);
        } else if (cfg.fanout == UdpFanout::MultiUnicast || !unicast_peers.empty()) {
            sink_.configure_multi_unicast(unicast_peers);
            for (const auto& ep : unicast_peers) {
                consumers_.pre_register_peer(ep);
            }
            if (unicast_peers.empty() && group_or_peer_ep.valid_port()) {
                sink_.add_or_update_peer(group_or_peer_ep);
                consumers_.pre_register_peer(group_or_peer_ep);
            }
        } else {
            sink_.configure_single(group_or_peer_ep, sock_.is_connected());
            if (group_or_peer_ep.valid_port()) {
                consumers_.pre_register_peer(group_or_peer_ep);
            }
        }
        sync_active_counter();
    }

    void send_initial_hello() noexcept override {
        if (sink_.has_targets()) {
            (void)send_hello_broadcast(now_monotonic_ns());
        }
    }

private:
    Result<void> drive(bool flush_data, detail::udp::ControlPoll poll) noexcept override {
        const std::uint64_t now_ns = now_monotonic_ns();
        if (admission_.expired(now_ns, is_peer_ready())) {
            set_sticky_error(admission_.timeout_error);
            return salias::unexpected(admission_.timeout_error);
        }
        if (poll != detail::udp::ControlPoll::AlreadyPolled &&
            control_due(now_ns, poll == detail::udp::ControlPoll::Automatic && !slow_timeout_ns_, is_peer_ready())) {
            if (auto dr = drain_control_socket_or_mux(now_ns); !dr) return salias::unexpected(dr.error());
        }
        if (sticky_error() != Error::Ok) return salias::unexpected(sticky_error());

        std::uint64_t acked = 0;
        std::uint64_t sent = 0;
        std::uint64_t committed = 0;
        read_cursors(acked, sent, committed);

        // 1. 慢远端熔断检查：任一活跃远端在 sent > consumed_[i] 下停滞超 slow_consumer_timeout 立即驱逐
        if (slow_timeout_ns_ > 0 && consumers_.active_count() > 0) {
            auto& evicted = evicted_peers_;
            const std::size_t n_evicted =
                consumers_.evict_slow_consumers(now_ns, sent, slow_timeout_ns_, evicted);
            if (n_evicted > 0) {
                const std::size_t report_n = std::min(n_evicted, evicted.size());
                bool evicted_required = false;
                for (std::size_t i = 0; i < report_n; ++i) {
                    if (consumers_.required_endpoint(evicted[i].endpoint)) {
                        evicted_required = true;
                    }
                    reset_subscriber(evicted[i].endpoint, evicted[i].token, Error::SessionLost);
                    if (sink_.fanout() != UdpFanout::Multicast && evicted[i].endpoint.valid_port()) {
                        sink_.remove_peer(evicted[i].endpoint);
                    }
                }
                sync_active_counter();
                if (admission_.strict() && (consumers_.active_count() == 0 || evicted_required)) {
                    set_sticky_error(Error::SessionLost);
                    return salias::unexpected(Error::SessionLost);
                }
                recompute_window_and_acked(committed);
                read_cursors(acked, sent, committed);
            }
        }

        if (!sink_.has_targets()) return {};

        // 握手期间快速重试，组播就绪后低频发现新成员。HELLO 使用独立于数据 PTO 的定时器。
        if (waiting_for_members()) {
            if (last_hello_ns_ == 0 || (now_ns - last_hello_ns_ >= rtt_.handshake_retry_ns()) ||
                (flush_data && sent == 0 && committed > 0 && !hello_pipelined_)) {
                (void)send_hello_broadcast(now_ns);
                hello_pipelined_ = true;
            }
        } else if (discovering_members() && now_ns - last_hello_ns_ >= discovery_interval_ns_) {
            (void)send_hello_broadcast(now_ns);
        }

        // 3. 冲刷 [sent, committed) 新提交区间（组播 O(1) 单发或 MultiUnicast 共享 iovec 扇出）
        if (admission_.strict() && !is_peer_ready()) return {};
        if (flush_data && committed > sent) {
            const bool allow_partial_tail =
                (poll != detail::udp::ControlPoll::Automatic) || auto_flush_active();
            auto fl = flush_unsent_range(sent, committed, now_ns, allow_partial_tail);
            if (!fl) return salias::unexpected(fl.error());
            read_cursors(acked, sent, committed);
        }

        // 4. Tail-Loss PTO 探测：存在在途未确认数据时周期发送 24B 零净荷尾位置信标。
        if (sent <= acked) {
            last_ack_probe_ns_ = 0;
        } else {
            if (last_ack_probe_ns_ == 0) last_ack_probe_ns_ = now_ns;
            const bool idle_pto_due = last_tx_ns_ != 0 && (now_ns - last_tx_ns_ >= rtt_.pto_ns());
            const bool ack_probe_due = slow_timeout_ns_ > 0 &&
                                       (now_ns - last_ack_probe_ns_ >= ack_probe_interval_ns());
            if (idle_pto_due || ack_probe_due) {
                (void)send_tail_probe(sent, now_ns);
                last_ack_probe_ns_ = now_ns;
            }
        }
        return {};
    }

public:
    [[nodiscard]] bool is_peer_ready() const noexcept override {
        return members_ready_.load(std::memory_order_acquire) && sticky_error() == Error::Ok;
    }
    [[nodiscard]] std::chrono::nanoseconds next_timeout() const noexcept override {
        std::uint64_t acked = 0;
        std::uint64_t sent = 0;
        std::uint64_t committed = 0;
        read_cursors(acked, sent, committed);
        if (sticky_error() != Error::Ok) return {};
        if (!sink_.has_targets()) return idle_timeout();
        if (committed > sent) return {};
        if (admission_.strict() && !is_peer_ready()) {
            return admission_.next_timeout(last_hello_ns_, rtt_.handshake_retry_ns());
        }
        std::uint64_t target = std::numeric_limits<std::uint64_t>::max();
        if (waiting_for_members()) {
            target = last_hello_ns_ + rtt_.handshake_retry_ns();
        } else if (discovering_members()) {
            target = last_hello_ns_ + discovery_interval_ns_;
        }
        if (sent > acked) {
            target = std::min(target, last_tx_ns_ + rtt_.pto_ns());
            if (slow_timeout_ns_ > 0 && last_ack_probe_ns_ != 0) {
                target = std::min(target, last_ack_probe_ns_ + ack_probe_interval_ns());
            }
        }
        if (target == std::numeric_limits<std::uint64_t>::max()) return std::chrono::milliseconds{10};
        const auto now = now_monotonic_ns();
        return std::chrono::nanoseconds(target > now ? target - now : 0);
    }

    void process_control_datagram(const SludHeader& hdr, const IncomingDatagram& d,
                                  std::uint64_t now_ns) noexcept override {
        if (admission_.strict() && hdr.session_epoch != session_epoch_) return;
        const PacketKind kind = unpack_kind(hdr.ver_kind);
        const bool require_crc = cfg_.enable_crc32c && kind != PacketKind::Ready;
        if (!verify_incoming_crc(hdr, d.buffer, d.size, require_crc)) return;

        const bool strict = admission_.strict();
        const bool open_group = consumers_.pre_registered_count() == 0;
        if (!open_group && strict && !consumers_.required_endpoint(d.sender)) {
            return;
        }
        if (kind == PacketKind::Reset && hdr.payload_bytes >= sizeof(ResetBody)) {
            if (hdr.session_epoch == 0 || hdr.session_epoch == session_epoch_) {
                ResetBody rb{};
                std::memcpy(&rb, d.buffer + kSludHeaderBytes, sizeof(rb));
                if (consumers_.is_evicted(rb.target_subscriber_token, d.sender)) return;
                const bool admitted =
                    consumers_.admitted_window(rb.target_subscriber_token, d.sender) != 0;
                const bool required = !open_group && consumers_.required_endpoint(d.sender);
                const Error reason = decode_reset_error(rb.error_code);
                if (!admitted && !required) {
                    admission_.timeout_error = rb.error_code ? reason : Error::BadConfig;
                    if (rb.target_subscriber_token != 0) {
                        consumers_.record_eviction(rb.target_subscriber_token, d.sender);
                    }
                    return;
                }
                set_sticky_error(reason);
            }
            return;
        }

        if (hdr.session_epoch != session_epoch_) return;

        if (kind == PacketKind::Nak && hdr.payload_bytes >= sizeof(NakBody)) {
            NakBody nak{};
            std::memcpy(&nak, d.buffer + kSludHeaderBytes, sizeof(nak));
            handle_retransmit_nak(nak, d.sender, now_ns);
            return;
        }

        std::uint64_t acked = 0;
        std::uint64_t sent = 0;
        std::uint64_t committed = 0;
        read_cursors(acked, sent, committed);

        MtuReady ready{};
        auto& member = ready.base;
        const bool handshake = kind == PacketKind::Ready;
        if (handshake && hdr.payload_bytes >= sizeof(ReadyBody)) {
            auto error = decode_ready(hdr, d.buffer + kSludHeaderBytes, ready);
            const bool peer_crc = (hdr.flags & kFlagCrc32c) != 0;
            const bool admitted = consumers_.admitted_window(member.subscriber_token, d.sender) != 0;
            if (error == Error::Ok && !admitted) {
                if (member.consumed_pos < acked) {
                    error = Error::SessionLost;
                } else if (has_oversized_inflight_frame(member.consumed_pos, committed,
                                                           member.window_capacity)) {
                    error = Error::BadConfig;
                }
            }
            if (error != Error::Ok) {
                if (consumers_.is_evicted(member.subscriber_token, d.sender)) return;
                if (consumers_.required_endpoint(d.sender) || admitted) {
                    if (member.subscriber_token) {
                        reset_subscriber(d.sender, member.subscriber_token, error, peer_crc);
                    }
                    set_sticky_error(error);
                    return;
                }
                admission_.timeout_error = error;
                if (member.subscriber_token) {
                    consumers_.record_eviction(member.subscriber_token, d.sender);
                    reset_subscriber(d.sender, member.subscriber_token, error, peer_crc);
                }
                return;
            }
        } else if (kind == PacketKind::Sm && hdr.payload_bytes == sizeof(SmBody)) {
            SmBody sm{};
            std::memcpy(&sm, d.buffer + kSludHeaderBytes, sizeof(sm));
            member.subscriber_token = sm.subscriber_token;
            member.consumed_pos = sm.consumed_pos;
            member.window_capacity =
                bool(hdr.flags & kFlagFixedSlots) == is_fixed_ ? sm.window_capacity : 0;
        } else {
            return;
        }

        using Status = RemoteConsumerTable::UpsertStatus;
        const auto status = consumers_.upsert(member.subscriber_token, d.sender, member.consumed_pos,
                                              member.window_capacity, sent, now_ns, handshake);
        if (status == Status::Full) {
            if (member.subscriber_token) {
                reset_subscriber(d.sender, member.subscriber_token, Error::NoSubscriberSlots);
            }
            return;
        }
        if (status == Status::Unknown) {
            if (!handshake && member.subscriber_token != 0 &&
                (open_group || consumers_.required_endpoint(d.sender))) {
                if (!consumers_.can_start_handshake(d.sender)) {
                    reset_subscriber(d.sender, member.subscriber_token, Error::NoSubscriberSlots);
                } else {
                    send_hello_targeted(d.sender, now_ns);
                }
            }
            return;
        }
        if (status == Status::AlreadyEvicted) {
            reset_subscriber(d.sender, member.subscriber_token, Error::SessionLost);
            return;
        }
        if (status == Status::IdentityChanged || status == Status::InvalidWindow) {
            const Error err = status == Status::IdentityChanged ? Error::SessionLost : Error::BadConfig;
            set_sticky_error(err);
            reset_subscriber(d.sender, member.subscriber_token, err);
            return;
        }
        if (status == Status::Added && sink_.fanout() == UdpFanout::MultiUnicast) {
            sink_.add_or_update_peer(d.sender);
        }
        if (handshake) {
            limit_mtu(ready.mtu_bytes);
            observe_echo(now_ns, member.echo_ts_us);
        }
        sync_active_counter();
        recompute_window_and_acked(committed);
    }

private:
    bool waiting_for_members() const noexcept {
        return consumers_.ready_count() == 0 || consumers_.ready_count() < consumers_.active_count();
    }

    bool discovering_members() const noexcept {
        return sink_.fanout() == UdpFanout::Multicast && !consumers_.full();
    }

    void sync_active_counter() noexcept {
        members_ready_.store(!waiting_for_members(), std::memory_order_release);
        if (active_consumer_counter_ != nullptr) {
            active_consumer_counter_->store(consumers_.active_count(), std::memory_order_relaxed);
        }
    }

    void recompute_window_and_acked(std::uint64_t committed) noexcept {
        if (consumers_.active_count() == 0) {
            // 最后一个成员退出后丢弃无人接收的尾批。短发送的 sent 可能位于变长帧内部。
            advance_acked(committed);
            if (!is_fixed_) var_ring_->set_remote_window_bytes(0);
            return;
        }
        const std::uint64_t min_win = consumers_.min_window_capacity();
        // 静态多单播仍有未应答的目标时，不能按先回复的大窗口放行变长帧。
        if ((is_fixed_ || !waiting_for_members()) &&
            min_win != RemoteConsumerTable::kInactiveCursor && min_win > 0) {
            set_remote_window(static_cast<std::size_t>(min_win));
        }
        const std::uint64_t min_cons = consumers_.min_consumed_pos();
        if (min_cons != RemoteConsumerTable::kInactiveCursor) {
            advance_acked(min_cons);
        }
    }

    Result<void> send_hello_broadcast(std::uint64_t now_ns) noexcept {
        std::uint64_t start_pos = 0;
        if (sink_.fanout() == UdpFanout::Multicast) {
            std::uint64_t acked = 0;
            std::uint64_t sent = 0;
            std::uint64_t committed = 0;
            read_cursors(acked, sent, committed);
            // 空闲时从发送尾加入。部分发送可能停在帧中间，此时从确认的整帧边界补收。
            start_pos = consumers_.ready_count() > 0 && sent == committed ? sent : acked;
        }
        CapacityHello hello{};
        auto pkt = build_hello_packet(hello, cfg_, schema_, wire_family_mode_, ring_capacity_units_,
                                      producer_id_, session_epoch_, admission_, now_ns, start_pos, auto_mtu_);
        last_hello_ns_ = now_ns;
        did_work_ = true;
        auto sent = sink_.send_packets(sock_, std::span<const PreparedPacket>(&pkt, 1));
        if (!sent) return salias::unexpected(sent.error());
        return {};
    }

    void send_hello_targeted(const Ipv4Endpoint& target, std::uint64_t now_ns) noexcept {
        if (sink_.fanout() != UdpFanout::MultiUnicast || !target.valid_port()) {
            (void)send_hello_broadcast(now_ns);
            return;
        }
        CapacityHello hello{};
        auto pkt = build_hello_packet(hello, cfg_, schema_, wire_family_mode_, ring_capacity_units_,
                                      producer_id_, session_epoch_, admission_, now_ns, 0, auto_mtu_);
        did_work_ = true;
        (void)sink_.send_targeted(sock_, target, pkt);
    }

    [[nodiscard]] bool has_oversized_inflight_frame(std::uint64_t from_pos, std::uint64_t committed,
                                                    std::uint64_t window_cap) const noexcept {
        if (is_fixed_ || var_ring_ == nullptr) return false;
        // progress() 可在 claim 与 commit 之间处理 READY，尚未提交的帧也必须放得下。
        if (var_ring_->claimed_frame_bytes() > window_cap) return true;
        std::uint64_t pos = from_pos;
        while (pos + detail::udp::kVarHeaderBytes <= committed) {
            const auto hdr_bytes = var_ring_->slice(pos, detail::udp::kVarHeaderBytes);
            if (hdr_bytes.size() < detail::udp::kVarHeaderBytes) break;
            detail::udp::VarHeader hdr{};
            std::memcpy(&hdr, hdr_bytes.data(), sizeof(hdr));
            const bool padding = (hdr.meta & detail::udp::kVarFlagPadding) != 0;
            const bool has_expiry = !padding && (hdr.meta & detail::udp::kVarFlagHasExpiry) != 0;
            const std::size_t total = detail::udp::var_frame_bytes(hdr.len, has_expiry);
            if (total == 0 || total > window_cap) return true;
            pos += total;
        }
        return false;
    }

    void handle_retransmit_nak(const NakBody& nak, const Ipv4Endpoint& requester,
                               std::uint64_t now_ns) noexcept {
        const std::uint32_t token = nak.token_and_flags & ~kNakFlagNeedHello;
        if (!token) return;
        if (consumers_.is_evicted(token, requester)) {
            reset_subscriber(requester, token, Error::SessionLost);
            return;
        }

        const bool need_hello = (nak.token_and_flags & kNakFlagNeedHello) != 0;
        const bool admitted = consumers_.admitted_window(token, requester) != 0;
        if (!admitted) {
            if (!consumers_.can_start_handshake(requester)) {
                reset_subscriber(requester, token, Error::NoSubscriberSlots);
                return;
            }
            send_hello_targeted(requester, now_ns);
        } else if (need_hello) {
            send_hello_targeted(requester, now_ns);
        }

        std::uint64_t acked = 0;
        std::uint64_t sent = 0;
        std::uint64_t committed = 0;
        read_cursors(acked, sent, committed);

        if (nak.missing_len == 0 || nak.missing_pos >= sent) return;
        if (nak.missing_pos < acked) {
            // 已接入成员的消费位置至少为 acked。其旧 NAK 可能晚于补包后的 SM 到达。
            if (!admitted) reset_subscriber(requester, token, Error::SessionLost);
            return;
        }

        std::uint64_t start = nak.missing_pos;
        const std::uint64_t end = std::min<std::uint64_t>(nak.missing_pos + nak.missing_len, sent);
        if (start >= end) return;

        retransmit(start, end, requester, now_ns);
    }

    [[nodiscard]] std::uint64_t ack_probe_interval_ns() const noexcept {
        if (slow_timeout_ns_ == 0) return rtt_.pto_ns();
        return std::min(rtt_.pto_ns(), std::max<std::uint64_t>(slow_timeout_ns_ / 4, 400'000ull));
    }

    std::uint64_t slow_timeout_ns_ = 0;
    std::uint64_t discovery_interval_ns_ = kDefaultDiscoveryIntervalNs;
    std::uint64_t last_ack_probe_ns_ = 0;
    std::atomic<bool> members_ready_{false};
    RemoteConsumerTable consumers_{};
    std::array<RemoteConsumerTable::EvictedPeer, RemoteConsumerTable::kMaxRemoteConsumers>
        evicted_peers_{};
};

}  // namespace salias::udp
