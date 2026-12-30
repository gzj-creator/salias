#include "udp/udp_shared_mux.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <mutex>
#include <new>
#include <utility>
#include <vector>

#include "udp/udp_spsc_engine.hpp"

namespace salias::udp {

namespace {

struct MuxRegistryEntry {
    std::uint32_t ip_net = 0;
    std::uint16_t port_net = 0;
    std::weak_ptr<SharedUdpMux> mux;
};

struct MuxRegistry {
    std::mutex mu;
    std::vector<MuxRegistryEntry> entries;
};

MuxRegistry& global_mux_registry() noexcept {
    static MuxRegistry reg;
    return reg;
}

inline constexpr std::size_t hash_u32(std::uint32_t x) noexcept {
    return static_cast<std::size_t>(x * 0x9E37'79B1u);
}

inline constexpr std::size_t hash_u64(std::uint64_t x) noexcept {
    x ^= x >> 33u;
    x *= 0xFF51'AFD7'ED55'8CCDull;
    return static_cast<std::size_t>(x ^ (x >> 33u));
}

}  // namespace

Result<std::shared_ptr<SharedUdpMux>> SharedUdpMux::acquire(const UdpConfig& cfg) noexcept {
    auto req_ep = parse_ipv4_endpoint(cfg.local, /*allow_zero_port=*/true);
    if (!req_ep) return unexpected(req_ep.error());

    const std::size_t recv_batch =
        cfg.tuning.recv_batch_packets != 0
            ? std::clamp<std::size_t>(cfg.tuning.recv_batch_packets, 1u, RecvBatchArena::kMaxBatchCap)
            : 64u;
    const std::size_t max_pkt =
        (cfg.mtu_bytes != 0 ? static_cast<std::size_t>(cfg.mtu_bytes) : kMaxSludDatagramBytes) + 64u;
    const std::size_t init_cap = std::clamp<std::size_t>(
        std::bit_ceil<std::size_t>(std::max<std::uint32_t>(16u, cfg.tuning.mux_capacity)), 16u,
        65536u);

    auto& reg = global_mux_registry();
    std::lock_guard<std::mutex> lock(reg.mu);

    // 清理已失效条目并查找匹配的本地 IP:Port
    for (std::size_t i = 0; i < reg.entries.size();) {
        auto existing = reg.entries[i].mux.lock();
        if (!existing) {
            reg.entries[i] = std::move(reg.entries.back());
            reg.entries.pop_back();
            continue;
        }
        if (req_ep->valid_port() && reg.entries[i].ip_net == req_ep->ip_net() &&
            reg.entries[i].port_net == req_ep->port_net()) {
            try {
                std::lock_guard<std::mutex> mlock(existing->mu_);
                existing->ensure_arena(max_pkt, recv_batch);
            } catch (const std::bad_alloc&) {
                return unexpected(Error::OutOfMemory);
            }
            return existing;
        }
        ++i;
    }

    SocketTuneOptions tune = make_socket_tune_options(cfg);
    tune.recv_mmsg_vlen = std::max<std::size_t>(tune.recv_mmsg_vlen, recv_batch);
    auto sock = UdpSocket::open_unicast_tuned(cfg.local, /*reuse_port=*/false, tune);
    if (!sock) return unexpected(sock.error());

    const EndpointAddress actual_ep = sock->local_endpoint();
    auto actual_parsed = parse_ipv4_endpoint(actual_ep, /*allow_zero_port=*/false);
    if (!actual_parsed) return unexpected(actual_parsed.error());

    // 保留用户请求的绑定 IP（例如 0.0.0.0 vs 127.0.0.1），并记录内核分配的实际端口（支持 port=0 后通过 local_endpoint() 复用）
    Ipv4Endpoint key = *req_ep;
    key.addr.sin_port = actual_parsed->addr.sin_port;

    try {
        auto mux = std::make_shared<SharedUdpMux>(std::move(*sock), key, max_pkt, recv_batch, init_cap);
        reg.entries.push_back(MuxRegistryEntry{
            .ip_net = key.ip_net(),
            .port_net = key.port_net(),
            .mux = mux,
        });
        if (actual_parsed->ip_net() != key.ip_net()) {
            reg.entries.push_back(MuxRegistryEntry{
                .ip_net = actual_parsed->ip_net(),
                .port_net = key.port_net(),
                .mux = mux,
            });
        }
        return mux;
    } catch (const std::bad_alloc&) {
        return unexpected(Error::OutOfMemory);
    }
}

SharedUdpMux::SharedUdpMux(UdpSocket sock, Ipv4Endpoint bound_key, std::size_t max_pkt_bytes,
                           std::size_t recv_batch, std::size_t initial_capacity)
    : sock_(std::move(sock)),
      bound_key_(bound_key),
      local_ep_(sock_.local_endpoint()) {
    const std::size_t cap = std::bit_ceil(std::max<std::size_t>(16u, initial_capacity));
    rx_table_.resize(cap);
    tx_table_.resize(cap);
    touched_rx_.reserve(cap);
    ensure_arena(max_pkt_bytes, recv_batch);
}

SharedUdpMux::~SharedUdpMux() noexcept = default;

void SharedUdpMux::ensure_arena(std::size_t max_pkt_bytes, std::size_t recv_batch) {
    const std::size_t want_stride = std::clamp<std::size_t>(
        (max_pkt_bytes + 63u) & ~std::size_t{63u}, 2048u, kMaxSludDatagramBytes);
    const std::size_t want_batch =
        std::clamp<std::size_t>(recv_batch, 1u, RecvBatchArena::kMaxBatchCap);
    if (grams_.size() >= want_batch && arena_stride_ >= want_stride) return;

    arena_stride_ = std::max(arena_stride_, want_stride);
    recv_batch_limit_ = std::max(recv_batch_limit_, want_batch);
    slab_.resize(arena_stride_ * recv_batch_limit_);
    grams_.resize(recv_batch_limit_);
    for (std::size_t i = 0; i < recv_batch_limit_; ++i) {
        grams_[i].buffer = slab_.data() + i * arena_stride_;
        grams_[i].capacity = arena_stride_;
    }
    sock_.configure_mmsg_limits(64u, recv_batch_limit_);
}

Result<UdpSocket> SharedUdpMux::duplicate_tx_socket(const SocketTuneOptions& tune) const noexcept {
    return UdpSocket::duplicate_from(sock_.native_handle(), tune);
}

void SharedUdpMux::grow_rx_table() {
    const std::size_t new_cap = rx_table_.size() * 2u;
    std::vector<RxSlot> next(new_cap);
    touched_rx_.reserve(new_cap);
    const std::size_t mask = new_cap - 1u;
    for (const auto& s : rx_table_) {
        if (s.core == nullptr || s.channel_id == 0) continue;
        std::size_t idx = hash_u32(s.channel_id) & mask;
        while (next[idx].core != nullptr) idx = (idx + 1u) & mask;
        next[idx] = s;
    }
    rx_table_ = std::move(next);
    rx_used_ = rx_count_;
}

void SharedUdpMux::grow_tx_table() {
    const std::size_t new_cap = tx_table_.size() * 2u;
    std::vector<TxSlot> next(new_cap);
    const std::size_t mask = new_cap - 1u;
    for (const auto& s : tx_table_) {
        if (s.core == nullptr || s.packed_key == 0) continue;
        std::size_t idx = hash_u64(s.packed_key) & mask;
        while (next[idx].core != nullptr) idx = (idx + 1u) & mask;
        next[idx] = s;
    }
    tx_table_ = std::move(next);
    tx_used_ = tx_count_;
}

UdpStreamRxCore* SharedUdpMux::find_rx(std::uint32_t channel_id) const noexcept {
    if (rx_count_ == 0 || channel_id == 0) return nullptr;
    // channel_id == 0xFFFF'FFFFu 走线性备份或独立校验，避免与墓碑值混淆
    if (channel_id == kRxTombstone) {
        for (const auto& s : rx_table_) {
            if (s.core != nullptr && s.channel_id == channel_id) return s.core;
        }
        return nullptr;
    }
    const std::size_t mask = rx_table_.size() - 1u;
    std::size_t idx = hash_u32(channel_id) & mask;
    for (std::size_t step = 0; step < rx_table_.size(); ++step) {
        const auto& s = rx_table_[idx];
        if (s.channel_id == 0 && s.core == nullptr) return nullptr;
        if (s.core != nullptr && s.channel_id == channel_id) return s.core;
        idx = (idx + 1u) & mask;
    }
    return nullptr;
}

SharedUdpMux::TxSlot* SharedUdpMux::find_tx_slot(std::uint32_t channel_id,
                                                 std::uint16_t producer_id) noexcept {
    if (tx_count_ == 0 || channel_id == 0) return nullptr;
    const std::uint64_t key = pack_tx_key(channel_id, producer_id);
    const std::size_t mask = tx_table_.size() - 1u;
    std::size_t idx = hash_u64(key) & mask;
    for (std::size_t step = 0; step < tx_table_.size(); ++step) {
        auto& s = tx_table_[idx];
        if (s.packed_key == 0 && s.core == nullptr) return nullptr;
        if (s.core != nullptr && s.packed_key == key) return &s;
        idx = (idx + 1u) & mask;
    }
    return nullptr;
}

Result<void> SharedUdpMux::register_rx(std::uint32_t channel_id, UdpStreamRxCore* rx,
                                       std::size_t max_pkt_bytes, std::size_t recv_batch) noexcept {
    if (channel_id == 0 || rx == nullptr) return unexpected(Error::BadConfig);
    std::lock_guard<std::mutex> lock(mu_);
    if (find_rx(channel_id) != nullptr) return unexpected(Error::BadConfig);

    try {
        ensure_arena(max_pkt_bytes, recv_batch);
        if ((rx_used_ + 1u) * 2u >= rx_table_.size()) grow_rx_table();
        rx_list_.reserve(rx_list_.size() + 1u);
        touched_rx_.reserve(rx_count_ + 1u);
    } catch (const std::bad_alloc&) {
        return unexpected(Error::OutOfMemory);
    }

    const std::size_t mask = rx_table_.size() - 1u;
    std::size_t idx = hash_u32(channel_id) & mask;
    std::size_t tombstone = rx_table_.size();
    for (;;) {
        auto& s = rx_table_[idx];
        if (s.core == nullptr) {
            if (s.channel_id == kRxTombstone) {
                if (tombstone == rx_table_.size()) tombstone = idx;
            } else {
                const std::size_t target = (tombstone != rx_table_.size()) ? tombstone : idx;
                if (target == idx) ++rx_used_;
                rx_table_[target] = RxSlot{.channel_id = channel_id, .core = rx};
                break;
            }
        }
        idx = (idx + 1u) & mask;
    }
    rx_list_.push_back(rx);
    ++rx_count_;
    active_rx_count_.fetch_add(1u, std::memory_order_release);
    return {};
}

void SharedUdpMux::unregister_rx(std::uint32_t channel_id, UdpStreamRxCore* rx) noexcept {
    if (channel_id == 0 || rx == nullptr) return;
    std::lock_guard<std::mutex> lock(mu_);
    for (auto& s : rx_table_) {
        if (s.core == rx && s.channel_id == channel_id) {
            s.core = nullptr;
            s.channel_id = kRxTombstone;
            if (rx_count_ > 0) --rx_count_;
            active_rx_count_.fetch_sub(1u, std::memory_order_release);
            break;
        }
    }
    std::erase(rx_list_, rx);
}

Result<void> SharedUdpMux::register_tx(std::uint32_t channel_id, std::uint16_t producer_id,
                                       UdpTxDataPlane* tx, std::size_t max_pkt_bytes) noexcept {
    if (channel_id == 0 || tx == nullptr) return unexpected(Error::BadConfig);
    std::lock_guard<std::mutex> lock(mu_);
    if (find_tx_slot(channel_id, producer_id) != nullptr) return unexpected(Error::BadConfig);

    try {
        ensure_arena(max_pkt_bytes, recv_batch_limit_);
        if ((tx_used_ + 1u) * 2u >= tx_table_.size()) grow_tx_table();
    } catch (const std::bad_alloc&) {
        return unexpected(Error::OutOfMemory);
    }

    const std::uint64_t key = pack_tx_key(channel_id, producer_id);
    const std::size_t mask = tx_table_.size() - 1u;
    std::size_t idx = hash_u64(key) & mask;
    std::size_t tombstone = tx_table_.size();
    for (;;) {
        auto& s = tx_table_[idx];
        if (s.core == nullptr) {
            if (s.packed_key == kTxTombstone) {
                if (tombstone == tx_table_.size()) tombstone = idx;
            } else {
                const std::size_t target = (tombstone != tx_table_.size()) ? tombstone : idx;
                if (target == idx) ++tx_used_;
                tx_table_[target] = TxSlot{.packed_key = key, .core = tx};
                break;
            }
        }
        idx = (idx + 1u) & mask;
    }
    ++tx_count_;
    return {};
}

void SharedUdpMux::unregister_tx(std::uint32_t channel_id, std::uint16_t producer_id,
                                 UdpTxDataPlane* tx) noexcept {
    if (channel_id == 0 || tx == nullptr) return;
    std::lock_guard<std::mutex> lock(mu_);
    const std::uint64_t key = pack_tx_key(channel_id, producer_id);
    for (auto& s : tx_table_) {
        if (s.core == tx && s.packed_key == key) {
            s.core = nullptr;
            s.packed_key = kTxTombstone;
            if (tx_count_ > 0) --tx_count_;
            break;
        }
    }
}

Result<std::uint64_t> SharedUdpMux::poll_once(std::thread::id caller_rx_tid,
                                              UdpTxDataPlane* caller_tx) noexcept {
    std::lock_guard<std::mutex> lock(mu_);

    std::uint64_t now_ns = 0;
    touched_rx_.clear();

    auto mark_touched = [&](UdpStreamRxCore* rx) noexcept {
        if (std::ranges::find(touched_rx_, rx) == touched_rx_.end()) {
            try {
                touched_rx_.push_back(rx);
            } catch (...) {
            }
        }
    };

    auto dispatch_to_rx = [&](UdpStreamRxCore* rx, const IncomingDatagram& d) noexcept {
        if (rx->can_direct_ingest_on(caller_rx_tid)) {
            rx->ingest_mux_datagram(d, now_ns);
            mark_touched(rx);
        } else {
            rx->enqueue_mux_rx(d);
        }
    };

    auto dispatch_one = [&](const IncomingDatagram& d) noexcept {
        if (d.size < kSludHeaderBytes) return;
        SludHeader hdr{};
        std::memcpy(&hdr, d.buffer, sizeof(hdr));
        if (hdr.magic != kSludMagic || unpack_version(hdr.ver_kind) != kSludVersion ||
            hdr.channel_id == 0) {
            return;
        }
        const PacketKind kind = unpack_kind(hdr.ver_kind);

        if (kind == PacketKind::Hello || kind == PacketKind::Data || kind == PacketKind::Gap) {
            if (auto* rx = find_rx(hdr.channel_id)) {
                dispatch_to_rx(rx, d);
            }
            return;
        }

        if (kind == PacketKind::Ready || kind == PacketKind::Sm || kind == PacketKind::Nak) {
            if (auto* slot = find_tx_slot(hdr.channel_id, hdr.producer_id)) {
                if (slot->core == caller_tx) {
                    slot->core->process_control_datagram(hdr, d, now_ns);
                } else {
                    slot->core->enqueue_mux_control(d);
                }
            }
            return;
        }

        if (kind == PacketKind::Reset) {
            if (auto* slot = find_tx_slot(hdr.channel_id, hdr.producer_id)) {
                if (slot->core == caller_tx) {
                    slot->core->process_control_datagram(hdr, d, now_ns);
                } else {
                    slot->core->enqueue_mux_control(d);
                }
            }
            if (auto* rx = find_rx(hdr.channel_id)) {
                dispatch_to_rx(rx, d);
            }
        }
    };

    auto span_grams = std::span<IncomingDatagram>(grams_.data(), recv_batch_limit_);
    auto got = sock_.recv_batch(span_grams);
    if (!got) return unexpected(got.error());

    if (*got > 0) {
        now_ns = now_monotonic_ns();
        for (std::size_t i = 0; i < *got; ++i) {
            dispatch_one(span_grams[i]);
        }
    }

    for (auto* rx : touched_rx_) {
        rx->finish_mux_batch(now_ns);
    }
    // 仅在内核本批收包未打满（已排空）时推进 poll_epoch_，防止大突发占满单批后饿死同轮其余订阅者。
    if (caller_rx_tid != std::thread::id{} && *got < recv_batch_limit_) {
        last_poll_tid_.store(caller_rx_tid, std::memory_order_relaxed);
        poll_epoch_.fetch_add(1u, std::memory_order_release);
    }
    return now_ns;
}

}  // namespace salias::udp
