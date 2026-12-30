/**
 * @file src/udp/udp_socket.hpp
 * @brief 零外部依赖的高性能非阻塞 POSIX/Linux UDP Socket 与批量 mmsg 封装。
 * @details 所有 OS 网络头文件（<sys/socket.h>, <netinet/in.h>, <arpa/inet.h>）严格收敛于 src/udp/ 内，
 *          绝不泄漏至 include/salias/。支持：
 *          - Connected UDP 快路径（SPSC/MPSC 消除内核每次 sendmsg 路由查找）；
 *          - L2/L3 IPv4 硬件组播（SO_REUSEADDR/SO_REUSEPORT, IP_ADD_MEMBERSHIP, IP_MULTICAST_IF/TTL/LOOP）；
 *          - Linux 原生 sendmmsg / recvmmsg 单系统调用批收发与共享 iovec 多目标扇出（macOS 自动回退紧循环）；
 *          - 运行时动态查询系统 IOV_MAX（不写死魔法数）与可配置套接字缓冲区 / SO_BUSY_POLL 微秒预算。
 */
#pragma once

#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "salias/config.hpp"
#include "salias/error.hpp"

namespace salias::udp {

struct Ipv4Endpoint {
    sockaddr_in addr{};

    [[nodiscard]] std::uint32_t ip_net() const noexcept { return addr.sin_addr.s_addr; }
    [[nodiscard]] std::uint16_t port_net() const noexcept { return addr.sin_port; }
    [[nodiscard]] std::uint16_t port_host() const noexcept { return ntohs(addr.sin_port); }
    [[nodiscard]] bool valid_port() const noexcept { return addr.sin_port != 0; }

    friend bool operator==(const Ipv4Endpoint& a, const Ipv4Endpoint& b) noexcept {
        return a.addr.sin_addr.s_addr == b.addr.sin_addr.s_addr && a.addr.sin_port == b.addr.sin_port;
    }
    friend bool operator!=(const Ipv4Endpoint& a, const Ipv4Endpoint& b) noexcept {
        return !(a == b);
    }
};

[[nodiscard]] Result<Ipv4Endpoint> parse_ipv4_endpoint(const EndpointAddress& ep,
                                                       bool allow_zero_port = true) noexcept;
[[nodiscard]] EndpointAddress to_endpoint_address(const Ipv4Endpoint& ep) noexcept;
[[nodiscard]] bool is_multicast_ipv4(const Ipv4Endpoint& ep) noexcept;

/// 运行时查询操作系统单次 mmsg / iov 系统调用允许的最大向量长度（如 Linux sysconf(_SC_IOV_MAX)）。
[[nodiscard]] std::size_t platform_max_mmsg_vlen() noexcept;

struct SocketTuneOptions {
    bool busy_poll = false;
    std::uint32_t busy_poll_us = 50;
    std::size_t sndbuf_bytes = 0;
    std::size_t rcvbuf_bytes = 0;
    std::size_t send_mmsg_vlen = 64;
    std::size_t recv_mmsg_vlen = 64;
};

[[nodiscard]] SocketTuneOptions make_socket_tune_options(const UdpConfig& cfg,
                                                         std::size_t fanout_peers = 1) noexcept;

struct OutgoingIov {
    std::array<iovec, 4> iov{};
    std::size_t iov_count = 0;
};

struct OutgoingDatagram {
    const Ipv4Endpoint* peer = nullptr;  ///< nullptr 表示已 connect 的默认对端
    std::array<iovec, 4> iov{};
    std::size_t iov_count = 0;
};

struct IncomingDatagram {
    std::byte* buffer = nullptr;
    std::size_t capacity = 0;
    std::size_t size = 0;
    Ipv4Endpoint sender{};
};

class UdpSocket {
public:
    UdpSocket() noexcept = default;
    ~UdpSocket() noexcept;

    UdpSocket(UdpSocket&& other) noexcept;
    UdpSocket& operator=(UdpSocket&& other) noexcept;
    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;

    static Result<UdpSocket> open_unicast(const EndpointAddress& local, bool reuse_port = false,
                                          bool busy_poll = false) noexcept;
    static Result<UdpSocket> open_unicast_tuned(const EndpointAddress& local, bool reuse_port,
                                                const SocketTuneOptions& tune) noexcept;

    static Result<UdpSocket> open_multicast_tx(const EndpointAddress& local,
                                               std::string_view multicast_if, std::uint8_t ttl,
                                               bool loop, bool busy_poll = false) noexcept;
    static Result<UdpSocket> open_multicast_tx_tuned(const EndpointAddress& local,
                                                     std::string_view multicast_if, std::uint8_t ttl,
                                                     bool loop,
                                                     const SocketTuneOptions& tune) noexcept;

    static Result<UdpSocket> open_multicast_rx(const EndpointAddress& local_bind,
                                               const EndpointAddress& multicast_group,
                                               std::string_view multicast_if,
                                               bool busy_poll = false) noexcept;
    static Result<UdpSocket> open_multicast_rx_tuned(const EndpointAddress& local_bind,
                                                     const EndpointAddress& multicast_group,
                                                     std::string_view multicast_if,
                                                     const SocketTuneOptions& tune) noexcept;

    static Result<UdpSocket> duplicate_from(int existing_fd, const SocketTuneOptions& tune) noexcept;

    void configure_mmsg_limits(std::size_t send_vlen, std::size_t recv_vlen);

    Result<void> connect_peer(const Ipv4Endpoint& peer) noexcept;

    /// 发送单个报文；内核缓冲区暂满（EAGAIN/EWOULDBLOCK）返回 false（不视为致命错误）。
    Result<bool> send_one(const OutgoingDatagram& dgram) noexcept;

    /// 批量发送最多 specs.size() 个报文，返回成功送入内核套接字缓冲区的报文个数。
    Result<std::size_t> send_batch(std::span<OutgoingDatagram> specs) noexcept;

    /// MultiUnicast 共享 iovec 跨目标批量扇出：每个逻辑包仅持有一份 iovec，所有目标对端的 mmsghdr
    /// 直接指向同一 msg_iov 内存并合并进单次 sendmmsg 系统调用。返回完整发往全部 peers 的逻辑包个数。
    Result<std::size_t> send_fanout_batch(std::span<const OutgoingIov> packets,
                                          std::span<const Ipv4Endpoint> peers) noexcept;

    /// 返回完整报文数，丢弃截断包。
    Result<std::size_t> recv_batch(std::span<IncomingDatagram> packets) noexcept;

    [[nodiscard]] int native_handle() const noexcept { return fd_; }
    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }
    [[nodiscard]] bool is_connected() const noexcept { return connected_; }
    [[nodiscard]] int send_errno() const noexcept { return send_errno_; }
    [[nodiscard]] EndpointAddress local_endpoint() const noexcept;
    Result<std::uint16_t> startup_mtu(const UdpConfig& cfg, bool sending,
                                      const Ipv4Endpoint& peer,
                                      std::span<const Ipv4Endpoint> peers = {}) const noexcept;

    void close() noexcept;

private:
    explicit UdpSocket(int fd, std::size_t send_vlen = 64, std::size_t recv_vlen = 64);

#if defined(__linux__)
    void ensure_send_capacity(std::size_t min_vlen);
    void ensure_recv_capacity(std::size_t min_vlen);

    std::vector<mmsghdr> send_messages_{};
    std::vector<mmsghdr> receive_messages_{};
    std::vector<iovec> receive_iov_{};
    std::size_t max_send_vlen_ = 64;
    std::size_t max_recv_vlen_ = 64;
#endif
    int fd_ = -1;
    bool connected_ = false;
    int send_errno_ = 0;
};

// 多分片接收时提供一个可读事件句柄，单套接字路径不创建事件队列。
class RxPollGroup {
public:
    RxPollGroup() noexcept = default;
    ~RxPollGroup() noexcept;
    RxPollGroup(RxPollGroup&& other) noexcept;
    RxPollGroup(const RxPollGroup&) = delete;
    RxPollGroup& operator=(const RxPollGroup&) = delete;
    Result<void> open(const UdpSocket& first, std::span<const UdpSocket> extra) noexcept;
    Result<std::uint64_t> ready_mask() const noexcept;
    [[nodiscard]] int native_handle() const noexcept { return fd_; }

private:
    int fd_ = -1;
};

}  // namespace salias::udp
