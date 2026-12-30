/**
 * @file src/udp/udp_shared_mux.hpp
 * @brief 进程内单 UDP 端口多 channel_id 透明多路复用引擎（由 UdpConfig::share_socket = true 驱动）。
 * @details
 *  - 按本地绑定 IPv4:Port 自动复用同一非阻塞 UdpSocket，通过 weak_ptr 引用计数随最后一个挂载通道析构自动释放；
 *  - O(1) 2 的幂开放寻址扁平路由表：单次 recvmmsg 批量收包后按 SludHeader.channel_id / producer_id
 *    直接零二次拷贝分发至对应通道的 UdpStreamRxCore 或 UdpTxDataPlane；
 *  - 每个挂载端点持有 dup(shared_fd) 的独立发送 UdpSocket 描述符（共享同一本地源端口，但拥有独立 mmsghdr 缓冲，
 *    发送侧零锁争用且天然兼容 DedicatedThread 发送泵）；
 *  - Poll-Epoch 防重复空轮询：同一轮遍历 N 个 Subscriber::poll() 仅由首个端点触发 1 次 recvmmsg，其余 N-1 个
 *    端点直接零系统调用消费各自已分流入环的消息。
 */
#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <thread>
#include <vector>

#include "salias/config.hpp"
#include "salias/error.hpp"
#include "udp/slud_wire.hpp"
#include "udp/udp_socket.hpp"

namespace salias::udp {

class UdpTxDataPlane;
class UdpStreamRxCore;

class SharedUdpMux {
public:
    static Result<std::shared_ptr<SharedUdpMux>> acquire(const UdpConfig& cfg) noexcept;

    SharedUdpMux(UdpSocket sock, Ipv4Endpoint bound_key, std::size_t max_pkt_bytes,
                 std::size_t recv_batch, std::size_t initial_capacity);
    ~SharedUdpMux() noexcept;

    SharedUdpMux(const SharedUdpMux&) = delete;
    SharedUdpMux& operator=(const SharedUdpMux&) = delete;

    /// 复制一份共享同一本地源端口的独立发送 UdpSocket，使各端点发包零锁互不干扰
    Result<UdpSocket> duplicate_tx_socket(const SocketTuneOptions& tune) const noexcept;

    Result<void> register_rx(std::uint32_t channel_id, UdpStreamRxCore* rx,
                             std::size_t max_pkt_bytes, std::size_t recv_batch) noexcept;
    void unregister_rx(std::uint32_t channel_id, UdpStreamRxCore* rx) noexcept;

    Result<void> register_tx(std::uint32_t channel_id, std::uint16_t producer_id, UdpTxDataPlane* tx,
                             std::size_t max_pkt_bytes) noexcept;
    void unregister_tx(std::uint32_t channel_id, std::uint16_t producer_id,
                       UdpTxDataPlane* tx) noexcept;

    /// 执行一次共享 Socket recvmmsg 批量收包与 channel_id 分发；仅在内核本批排空时推进 poll_epoch。
    Result<std::uint64_t> poll_once(std::thread::id caller_rx_tid,
                                    UdpTxDataPlane* caller_tx = nullptr) noexcept;

    [[nodiscard]] std::uint64_t poll_epoch() const noexcept {
        return poll_epoch_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::thread::id last_poll_tid() const noexcept {
        return last_poll_tid_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept { return local_ep_; }
    [[nodiscard]] int native_handle() const noexcept { return sock_.native_handle(); }
    [[nodiscard]] const UdpSocket& socket() const noexcept { return sock_; }

private:
    struct RxSlot {
        std::uint32_t channel_id = 0;  // 0 表示空槽，0xFFFF'FFFFu 表示墓碑
        UdpStreamRxCore* core = nullptr;
    };

    struct TxKey {
        std::uint32_t channel_id = 0;
        std::uint16_t producer_id = 0;

        friend bool operator==(const TxKey&, const TxKey&) noexcept = default;
    };

    struct TxSlot {
        std::uint64_t packed_key = 0;  // 0 空槽，~0ull 墓碑，否则 (uint64_t(channel_id) << 16) | producer_id
        UdpTxDataPlane* core = nullptr;
    };

    static constexpr std::uint32_t kRxTombstone = 0xFFFF'FFFFu;
    static constexpr std::uint64_t kTxTombstone = ~std::uint64_t{0};

    static constexpr std::uint64_t pack_tx_key(std::uint32_t channel_id,
                                               std::uint16_t producer_id) noexcept {
        return (static_cast<std::uint64_t>(channel_id) << 16u) | static_cast<std::uint64_t>(producer_id);
    }

    void ensure_arena(std::size_t max_pkt_bytes, std::size_t recv_batch);
    void grow_rx_table();
    void grow_tx_table();
    [[nodiscard]] UdpStreamRxCore* find_rx(std::uint32_t channel_id) const noexcept;
    [[nodiscard]] TxSlot* find_tx_slot(std::uint32_t channel_id,
                                       std::uint16_t producer_id) noexcept;

    mutable std::mutex mu_;
    UdpSocket sock_;
    Ipv4Endpoint bound_key_{};
    EndpointAddress local_ep_{};

    std::size_t arena_stride_ = 2048;
    std::size_t recv_batch_limit_ = 64;
    std::vector<std::byte> slab_;
    std::vector<IncomingDatagram> grams_;

    std::vector<RxSlot> rx_table_;
    std::size_t rx_count_ = 0;
    std::size_t rx_used_ = 0;
    std::vector<UdpStreamRxCore*> rx_list_;
    std::vector<UdpStreamRxCore*> touched_rx_;

    std::vector<TxSlot> tx_table_;
    std::size_t tx_count_ = 0;
    std::size_t tx_used_ = 0;
    std::atomic<std::uint32_t> active_rx_count_{0};

    std::atomic<std::thread::id> last_poll_tid_{};
    std::atomic<std::uint64_t> poll_epoch_{0};
};

}  // namespace salias::udp
