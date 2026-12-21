/**
 * @file src/udp/udp_socket.hpp
 * @brief 零外部依赖的高性能非阻塞 POSIX/Linux UDP Socket 与批量 mmsg 封装。
 * @details 所有 OS 网络头文件（<sys/socket.h>, <netinet/in.h>, <arpa/inet.h>）严格收敛于 src/udp/ 内，
 *          绝不泄漏至 include/salias/。支持：
 *          - Connected UDP 快路径（SPSC/MPSC 消除内核每次 sendmsg 路由查找）；
 *          - L2/L3 IPv4 硬件组播（SO_REUSEADDR/SO_REUSEPORT, IP_ADD_MEMBERSHIP, IP_MULTICAST_IF/TTL/LOOP）；
 *          - Linux 原生 sendmmsg / recvmmsg 单系统调用批收发（macOS 自动回退至紧循环非阻塞 sendmsg/recvmsg）；
 *          - Linux SO_BUSY_POLL 低延迟忙轮询与自适应大套接字缓冲区（4 MiB 回退至内核上限）。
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
[[nodiscard]] EndpointAddress to_endpoint_address(const Ipv4Endpoint& ep);
[[nodiscard]] bool is_multicast_ipv4(const Ipv4Endpoint& ep) noexcept;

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
  UdpSocket() noexcept;
  ~UdpSocket() noexcept;

  UdpSocket(UdpSocket&& other) noexcept;
  UdpSocket& operator=(UdpSocket&& other) noexcept;
  UdpSocket(const UdpSocket&) = delete;
  UdpSocket& operator=(const UdpSocket&) = delete;

  static Result<UdpSocket> open_unicast(const EndpointAddress& local, bool reuse_port = false,
                                        bool busy_poll = false) noexcept;

  static Result<UdpSocket> open_multicast_tx(const EndpointAddress& local,
                                             std::string_view multicast_if, std::uint8_t ttl,
                                             bool loop, bool busy_poll = false) noexcept;

  static Result<UdpSocket> open_multicast_rx(const EndpointAddress& local_bind,
                                             const EndpointAddress& multicast_group,
                                             std::string_view multicast_if,
                                             bool busy_poll = false) noexcept;

  Result<void> connect_peer(const Ipv4Endpoint& peer) noexcept;

  /// 发送单个报文；内核缓冲区暂满（EAGAIN/EWOULDBLOCK）返回 false（不视为致命错误）。
  Result<bool> send_one(const OutgoingDatagram& dgram) noexcept;

  /// 批量发送最多 specs.size() 个报文，返回成功送入内核套接字缓冲区的报文个数。
  Result<std::size_t> send_batch(std::span<OutgoingDatagram> specs) noexcept;

  /// 返回完整报文数。只要取走过报文（含截断包），就将跨分片累计标志 drained 置为 true。
  Result<std::size_t> recv_batch(std::span<IncomingDatagram> packets,
                                 bool* drained = nullptr) noexcept;

  [[nodiscard]] int native_handle() const noexcept { return fd_; }
  [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }
  [[nodiscard]] bool is_connected() const noexcept { return connected_; }
  [[nodiscard]] int send_errno() const noexcept { return send_errno_; }
  [[nodiscard]] EndpointAddress local_endpoint() const noexcept;
  Result<std::uint16_t> startup_mtu(const UdpConfig& cfg, bool sending,
                                    const Ipv4Endpoint& peer,
                                    std::span<const Ipv4Endpoint> peers = {}) const;

  void close() noexcept;

 private:
  explicit UdpSocket(int fd) noexcept : UdpSocket() { fd_ = fd; }

#if defined(__linux__)
  // sendmmsg 改写 iovec 指针，接收描述符独立绑定到本对象的 iovec。
  static constexpr std::size_t kMaxMmsgBatch = 64;
  std::array<mmsghdr, kMaxMmsgBatch> send_messages_{};
  std::array<mmsghdr, kMaxMmsgBatch> receive_messages_{};
  std::array<iovec, kMaxMmsgBatch> receive_iov_{};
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
  void refresh() const noexcept;
  [[nodiscard]] int native_handle() const noexcept { return fd_; }

 private:
  int fd_ = -1;
};

}  // namespace salias::udp
