#include "udp/udp_socket.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <sys/ioctl.h>
#if defined(__APPLE__)
#include <sys/sockio.h>
#include <sys/event.h>
#elif defined(__linux__)
#include <sys/epoll.h>
#endif
#include <unistd.h>
#include <utility>

#include "udp/slud_wire.hpp"

namespace salias::udp {

namespace {

Result<in_addr> parse_ipv4_addr(std::string_view ip) noexcept {
  in_addr out{};
  if (ip.empty() || ip == "0.0.0.0" || ip == "*") {
    out.s_addr = htonl(INADDR_ANY);
    return out;
  }
  if (ip.size() >= INET_ADDRSTRLEN) {
    return salias::unexpected(Error::BadConfig);
  }
  char buf[INET_ADDRSTRLEN]{};
  std::memcpy(buf, ip.data(), ip.size());
  if (::inet_pton(AF_INET, buf, &out) != 1) {
    return salias::unexpected(Error::BadConfig);
  }
  return out;
}

void tune_socket_buffers(int fd, bool busy_poll) noexcept {
  // 优先尝试 4 MiB 收发缓冲，若超出系统上限（如 macOS 默认 maxsockbuf）则逐级回退至 512 KiB
  for (int bytes : {4 * 1024 * 1024, 2 * 1024 * 1024, 1024 * 1024, 512 * 1024}) {
    if (::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)) == 0) break;
  }
  for (int bytes : {4 * 1024 * 1024, 2 * 1024 * 1024, 1024 * 1024, 512 * 1024}) {
    if (::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bytes, sizeof(bytes)) == 0) break;
  }
#if defined(__linux__) && defined(SO_BUSY_POLL)
  if (busy_poll) {
    int usec = 50;
    (void)::setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &usec, sizeof(usec));
  }
#else
  (void)busy_poll;
#endif
}

Result<int> create_nonblocking_udp_fd(bool reuse_addr, bool reuse_port, bool busy_poll,
                                       bool tune = true) noexcept {
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
  const int fd = ::socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) return salias::unexpected(Error::PlatformFail);
#else
  const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
  if (fd < 0) return salias::unexpected(Error::PlatformFail);
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0 ||
      ::fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
    ::close(fd);
    return salias::unexpected(Error::PlatformFail);
  }
#endif

  if (reuse_addr) {
    int one = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  }
#if defined(SO_REUSEPORT)
  if (reuse_port) {
    int one = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
  }
#else
  (void)reuse_port;
#endif
#if defined(__APPLE__) && defined(SO_NOSIGPIPE)
  {
    int one = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
  }
#endif

  if (tune) tune_socket_buffers(fd, busy_poll);
  return fd;
}

}  // namespace

Result<Ipv4Endpoint> parse_ipv4_endpoint(const EndpointAddress& ep,
                                         bool allow_zero_port) noexcept {
  if (!allow_zero_port && ep.port == 0) {
    return salias::unexpected(Error::BadConfig);
  }
  auto addr = parse_ipv4_addr(ep.address);
  if (!addr) return salias::unexpected(addr.error());

  Ipv4Endpoint out{};
  out.addr.sin_family = AF_INET;
  out.addr.sin_addr = *addr;
  out.addr.sin_port = htons(ep.port);
#if defined(__APPLE__)
  out.addr.sin_len = sizeof(sockaddr_in);
#endif
  return out;
}

EndpointAddress to_endpoint_address(const Ipv4Endpoint& ep) {
  char buf[INET_ADDRSTRLEN]{};
  const char* res = ::inet_ntop(AF_INET, &ep.addr.sin_addr, buf, sizeof(buf));
  EndpointAddress out{};
  out.address = (res != nullptr) ? res : "0.0.0.0";
  out.port = ntohs(ep.addr.sin_port);
  return out;
}

bool is_multicast_ipv4(const Ipv4Endpoint& ep) noexcept {
  const std::uint32_t host_ip = ntohl(ep.addr.sin_addr.s_addr);
  return (host_ip & 0xF000'0000u) == 0xE000'0000u;  // 224.0.0.0/4
}

RxPollGroup::RxPollGroup(RxPollGroup&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

RxPollGroup::~RxPollGroup() noexcept {
  if (fd_ >= 0) ::close(fd_);
}

Result<void> RxPollGroup::open(const UdpSocket& first, std::span<const UdpSocket> extra) noexcept {
  if (fd_ >= 0) ::close(std::exchange(fd_, -1));
  if (extra.size() >= 64) return unexpected(Error::BadConfig);
  RxPollGroup candidate;
#if defined(__linux__)
  candidate.fd_ = ::epoll_create1(EPOLL_CLOEXEC);
  auto watch = [&candidate](int fd, std::size_t index) {
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.u64 = index;
    return ::epoll_ctl(candidate.fd_, EPOLL_CTL_ADD, fd, &event);
  };
#else
  candidate.fd_ = ::kqueue();
  if (candidate.fd_ >= 0 && ::fcntl(candidate.fd_, F_SETFD, FD_CLOEXEC) < 0) {
    return salias::unexpected(Error::PlatformFail);
  }
  auto watch = [&candidate](int fd, std::size_t index) {
    kevent64_s event{};
    EV_SET64(&event, fd, EVFILT_READ, EV_ADD, 0, 0, index, 0, 0);
    return ::kevent64(candidate.fd_, &event, 1, nullptr, 0, 0, nullptr);
  };
#endif
  if (candidate.fd_ < 0 || watch(first.native_handle(), 0) < 0) {
    return salias::unexpected(Error::PlatformFail);
  }
  for (std::size_t i = 0; i < extra.size(); ++i) {
    if (watch(extra[i].native_handle(), i + 1) < 0) return salias::unexpected(Error::PlatformFail);
  }
  fd_ = std::exchange(candidate.fd_, -1);
  return {};
}

// 一次收集所有就绪分片，水平触发保证未读完的队列会再次出现。
Result<std::uint64_t> RxPollGroup::ready_mask() const noexcept {
  std::uint64_t mask = 0;
#if defined(__linux__)
  epoll_event events[64];
  const int count = ::epoll_wait(fd_, events, 64, 0);
  for (int i = 0; i < count; ++i) mask |= std::uint64_t{1} << events[i].data.u64;
#else
  // 显式立即返回，避免空轮询进入 Darwin 的定时等待路径。
  kevent64_s events[64];
  const int count = ::kevent64(fd_, nullptr, 0, events, 64, KEVENT_FLAG_IMMEDIATE, nullptr);
  for (int i = 0; i < count; ++i) {
    mask |= std::uint64_t{1} << events[i].udata;
  }
#endif
  if (count < 0 && errno != EINTR) return unexpected(Error::PlatformFail);
  return mask;
}

UdpSocket::UdpSocket() noexcept {
#if defined(__linux__)
  for (std::size_t i = 0; i < receive_messages_.size(); ++i) {
    auto& header = receive_messages_[i].msg_hdr;
    header.msg_iov = &receive_iov_[i];
    header.msg_iovlen = 1;
  }
#endif
}

UdpSocket::~UdpSocket() noexcept { close(); }

UdpSocket::UdpSocket(UdpSocket&& other) noexcept : UdpSocket() {
  *this = std::move(other);
}

UdpSocket& UdpSocket::operator=(UdpSocket&& other) noexcept {
  if (this != &other) {
    close();
    fd_ = std::exchange(other.fd_, -1);
    connected_ = std::exchange(other.connected_, false);
    send_errno_ = std::exchange(other.send_errno_, 0);
  }
  return *this;
}

void UdpSocket::close() noexcept {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
  connected_ = false;
  send_errno_ = 0;
}

Result<UdpSocket> UdpSocket::open_unicast(const EndpointAddress& local, bool reuse_port,
                                          bool busy_poll) noexcept {
  auto bind_ep = parse_ipv4_endpoint(local, /*allow_zero_port=*/true);
  if (!bind_ep) return salias::unexpected(bind_ep.error());

  auto fd = create_nonblocking_udp_fd(/*reuse_addr=*/reuse_port, reuse_port, busy_poll);
  if (!fd) return salias::unexpected(fd.error());

  if (::bind(*fd, reinterpret_cast<const sockaddr*>(&bind_ep->addr), sizeof(sockaddr_in)) < 0) {
    ::close(*fd);
    return salias::unexpected(Error::PlatformFail);
  }
  return UdpSocket(*fd);
}

Result<UdpSocket> UdpSocket::open_multicast_tx(const EndpointAddress& local,
                                               std::string_view multicast_if, std::uint8_t ttl,
                                               bool loop, bool busy_poll) noexcept {
  auto bind_ep = parse_ipv4_endpoint(local, /*allow_zero_port=*/true);
  if (!bind_ep) return salias::unexpected(bind_ep.error());

  auto fd = create_nonblocking_udp_fd(/*reuse_addr=*/true, /*reuse_port=*/false, busy_poll);
  if (!fd) return salias::unexpected(fd.error());

  if (::bind(*fd, reinterpret_cast<const sockaddr*>(&bind_ep->addr), sizeof(sockaddr_in)) < 0) {
    ::close(*fd);
    return salias::unexpected(Error::PlatformFail);
  }

  const unsigned char ttl_opt = ttl;
  const unsigned char loop_opt = loop ? 1u : 0u;
  (void)::setsockopt(*fd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl_opt, sizeof(ttl_opt));
  (void)::setsockopt(*fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop_opt, sizeof(loop_opt));

  auto if_addr = parse_ipv4_addr(multicast_if);
  if (!if_addr) {
    ::close(*fd);
    return salias::unexpected(Error::BadConfig);
  }
  if (if_addr->s_addr != htonl(INADDR_ANY)) {
    if (::setsockopt(*fd, IPPROTO_IP, IP_MULTICAST_IF, &(*if_addr), sizeof(*if_addr)) < 0) {
      ::close(*fd);
      return salias::unexpected(Error::PlatformFail);
    }
  }
  return UdpSocket(*fd);
}

Result<UdpSocket> UdpSocket::open_multicast_rx(const EndpointAddress& local_bind,
                                               const EndpointAddress& multicast_group,
                                               std::string_view multicast_if,
                                               bool busy_poll) noexcept {
  auto group_ep = parse_ipv4_endpoint(multicast_group, /*allow_zero_port=*/false);
  if (!group_ep || !is_multicast_ipv4(*group_ep)) {
    return salias::unexpected(Error::BadConfig);
  }

  EndpointAddress bind_cfg = local_bind;
  if (bind_cfg.port == 0) bind_cfg.port = multicast_group.port;
  // 组播接收需绑定 INADDR_ANY（或组播地址）才能在跨平台收到组播报文
  if (bind_cfg.address.empty() || bind_cfg.address == "127.0.0.1") {
    bind_cfg.address = "0.0.0.0";
  }
  auto bind_ep = parse_ipv4_endpoint(bind_cfg, /*allow_zero_port=*/false);
  if (!bind_ep) return salias::unexpected(bind_ep.error());

  auto fd = create_nonblocking_udp_fd(/*reuse_addr=*/true, /*reuse_port=*/true, busy_poll);
  if (!fd) return salias::unexpected(fd.error());

#if defined(__linux__) && defined(IP_MULTICAST_ALL)
  const int mc_all = 0;
  (void)::setsockopt(*fd, IPPROTO_IP, IP_MULTICAST_ALL, &mc_all, sizeof(mc_all));
#endif

  if (::bind(*fd, reinterpret_cast<const sockaddr*>(&bind_ep->addr), sizeof(sockaddr_in)) < 0) {
    ::close(*fd);
    return salias::unexpected(Error::PlatformFail);
  }

  ip_mreq mreq{};
  mreq.imr_multiaddr = group_ep->addr.sin_addr;
  if (!multicast_if.empty()) {
    auto if_addr = parse_ipv4_addr(multicast_if);
    if (!if_addr) {
      ::close(*fd);
      return salias::unexpected(Error::BadConfig);
    }
    mreq.imr_interface = *if_addr;
  }
  if (::setsockopt(*fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
    ::close(*fd);
    return salias::unexpected(Error::PlatformFail);
  }
  // 同步设置组播发送接口与环回，确保订阅者发出的组播 NAK 抑制包可触达同机/同网段兄弟订阅者
  const unsigned char loop_opt = 1u;
  (void)::setsockopt(*fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop_opt, sizeof(loop_opt));
  if (mreq.imr_interface.s_addr != htonl(INADDR_ANY)) {
    (void)::setsockopt(*fd, IPPROTO_IP, IP_MULTICAST_IF, &mreq.imr_interface,
                       sizeof(mreq.imr_interface));
  }
  return UdpSocket(*fd);
}

Result<void> UdpSocket::connect_peer(const Ipv4Endpoint& peer) noexcept {
  if (fd_ < 0 || !peer.valid_port()) return salias::unexpected(Error::BadConfig);
  if (::connect(fd_, reinterpret_cast<const sockaddr*>(&peer.addr), sizeof(sockaddr_in)) < 0) {
    return salias::unexpected(Error::PlatformFail);
  }
  connected_ = true;
  return {};
}

namespace {

int interface_mtu(int fd, in_addr address) noexcept {
  ifaddrs* list = nullptr;
  if (::getifaddrs(&list) != 0) return 0;
  int mtu = 0;
  for (auto* it = list; it != nullptr; it = it->ifa_next) {
    if (!it->ifa_addr || it->ifa_addr->sa_family != AF_INET) continue;
    auto* local = reinterpret_cast<const sockaddr_in*>(it->ifa_addr);
    if (local->sin_addr.s_addr != address.s_addr) continue;
    ifreq request{};
    const auto length = std::strlen(it->ifa_name);
    if (length >= sizeof(request.ifr_name)) continue;
    std::memcpy(request.ifr_name, it->ifa_name, length + 1);
    if (::ioctl(fd, SIOCGIFMTU, &request) == 0) {
      mtu = request.ifr_mtu;
      break;
    }
  }
  ::freeifaddrs(list);
  return mtu;
}

struct InterfaceMtu {
  in_addr address{};
  int mtu = 0;
};

int route_mtu(int fd, InterfaceMtu& cache) noexcept {
  sockaddr_in local{};
  socklen_t length = sizeof(local);
  int mtu = 0;
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&local), &length) == 0) {
    if (!cache.mtu || cache.address.s_addr != local.sin_addr.s_addr) {
      cache = {local.sin_addr, interface_mtu(fd, local.sin_addr)};
    }
    mtu = cache.mtu;
  }
#if defined(__linux__)
  int path_mtu = 0;
  length = sizeof(path_mtu);
  if (::getsockopt(fd, IPPROTO_IP, IP_MTU, &path_mtu, &length) == 0 && path_mtu > 0) {
    mtu = mtu > 0 ? std::min(mtu, path_mtu) : path_mtu;
  }
#endif
  return mtu;
}

bool is_peer_dest_send_error(int err) noexcept {
  switch (err) {
    case EACCES:
    case EPERM:
    case EHOSTUNREACH:
    case ENETUNREACH:
    case EHOSTDOWN:
    case ENETDOWN:
    case EADDRNOTAVAIL:
    case EINVAL:
      return true;
    default:
      return false;
  }
}

}  // namespace

Result<std::uint16_t> UdpSocket::startup_mtu(const UdpConfig& cfg, bool sending,
                                             const Ipv4Endpoint& peer,
                                             std::span<const Ipv4Endpoint> peers) const {
  constexpr int kIpv4UdpHeaders = 20 + 8;
  int budget = cfg.mtu_bytes == 0 ? static_cast<int>(kMaxSludDatagramBytes) : cfg.mtu_bytes;
  const auto limit = [&](int mtu) {
    if (mtu <= 0) return cfg.mtu_bytes != 0;
    budget = std::min(budget, mtu - kIpv4UdpHeaders);
    return true;
  };
  const bool multicast = cfg.fanout == UdpFanout::Multicast;
  const bool control = multicast && sending &&
                       (cfg.control_local.port != 0 || !cfg.control_local.address.empty());
  const auto& bound = control ? cfg.control_local.address : cfg.local.address;
  auto local = parse_ipv4_addr(multicast ? cfg.multicast_interface : bound);
  if (!local) return salias::unexpected(local.error());
  const bool wildcard = local->s_addr == htonl(INADDR_ANY);
  InterfaceMtu cache;
  if (!sending || (multicast && !wildcard) || (!peer.valid_port() && peers.empty())) {
    if (wildcard && sending && cfg.mtu_bytes == 0) return salias::unexpected(Error::BadConfig);
    if (!wildcard && !limit(interface_mtu(fd_, *local))) {
      return salias::unexpected(Error::PlatformFail);
    }
  } else if (connected_ && peers.empty()) {
    if (!limit(route_mtu(fd_, cache))) return salias::unexpected(Error::PlatformFail);
  } else {
    // 临时 UDP connect 只做路由选择，保留实际扇出 socket 的未连接状态。
    const auto targets = peers.empty() ? std::span(&peer, 1) : peers;
    auto source = parse_ipv4_endpoint({multicast ? "0.0.0.0" : bound, 0});
    if (!source) return unexpected(source.error());
    for (const auto& target : targets) {
      // 每个目标独立选路，探测套接字无需分配大缓冲或批收发描述符。
      auto probe = create_nonblocking_udp_fd(/*reuse_addr=*/false, /*reuse_port=*/false,
                                              /*busy_poll=*/false, /*tune=*/false);
      int mtu = 0;
      if (probe) {
        if (::bind(*probe, reinterpret_cast<const sockaddr*>(&source->addr), sizeof(sockaddr_in)) == 0 &&
            ::connect(*probe, reinterpret_cast<const sockaddr*>(&target.addr), sizeof(sockaddr_in)) == 0) {
          mtu = route_mtu(*probe, cache);
        }
        ::close(*probe);
      }
      if (!limit(mtu)) return salias::unexpected(Error::PlatformFail);
    }
  }
  if (budget < static_cast<int>(kMinSludDatagramBytes)) return salias::unexpected(Error::BadConfig);
  return static_cast<std::uint16_t>(budget);
}

Result<bool> UdpSocket::send_one(const OutgoingDatagram& dgram) noexcept {
  if (fd_ < 0) return salias::unexpected(Error::BadConfig);
  if (send_errno_) return salias::unexpected(Error::PlatformFail);
  msghdr msg{};
  if (dgram.peer != nullptr && !connected_) {
    msg.msg_name = const_cast<sockaddr_in*>(&dgram.peer->addr);
    msg.msg_namelen = sizeof(sockaddr_in);
  }
  msg.msg_iov = const_cast<iovec*>(dgram.iov.data());
  msg.msg_iovlen = static_cast<decltype(msg.msg_iovlen)>(dgram.iov_count);

  bool retried_refused = false;
  for (;;) {
#if defined(MSG_NOSIGNAL)
    const ssize_t n = ::sendmsg(fd_, &msg, MSG_DONTWAIT | MSG_NOSIGNAL);
#else
    const ssize_t n = ::sendmsg(fd_, &msg, MSG_DONTWAIT);
#endif
    if (n >= 0) return true;
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS) return false;
    if (!connected_ && dgram.peer != nullptr && is_peer_dest_send_error(errno)) {
      return false;
    }
    if (errno == ECONNREFUSED) {
      if (retried_refused) return false;
      retried_refused = true;
      continue;
    }
    send_errno_ = errno;
    return salias::unexpected(Error::PlatformFail);
  }
}

Result<std::size_t> UdpSocket::send_batch(std::span<OutgoingDatagram> specs) noexcept {
  if (fd_ < 0) return salias::unexpected(Error::BadConfig);
  if (send_errno_) return salias::unexpected(Error::PlatformFail);
  if (specs.empty()) return std::size_t{0};

#if defined(__linux__)
  std::size_t total_sent = 0;
  bool retried_refused = false;
  while (total_sent < specs.size()) {
    const std::size_t chunk = std::min<std::size_t>(kMaxMmsgBatch, specs.size() - total_sent);
    auto& msgs = send_messages_;
    for (std::size_t i = 0; i < chunk; ++i) {
      auto& d = specs[total_sent + i];
      auto& hdr = msgs[i].msg_hdr;
      hdr.msg_name = nullptr;
      hdr.msg_namelen = 0;
      hdr.msg_flags = 0;
      if (d.peer != nullptr && !connected_) {
        hdr.msg_name = const_cast<sockaddr_in*>(&d.peer->addr);
        hdr.msg_namelen = sizeof(sockaddr_in);
      }
      hdr.msg_iov = d.iov.data();
      hdr.msg_iovlen = d.iov_count;
    }
    const int rc = ::sendmmsg(fd_, msgs.data(), static_cast<unsigned int>(chunk),
                              MSG_DONTWAIT | MSG_NOSIGNAL);
    if (rc > 0) {
      retried_refused = false;
      total_sent += static_cast<std::size_t>(rc);
      if (static_cast<std::size_t>(rc) < chunk && connected_) break;
      continue;
    }
    if (rc < 0 && errno == EINTR) continue;
    if (rc < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS)) break;
    if (rc < 0 && !connected_ && specs[total_sent].peer != nullptr &&
        is_peer_dest_send_error(errno)) {
      retried_refused = false;
      ++total_sent;
      continue;
    }
    if (rc < 0 && errno == ECONNREFUSED) {
      // 只消耗一次延迟 ICMP，持续拒绝时保留未发送部分供下一轮重试。
      if (retried_refused) break;
      retried_refused = true;
      continue;
    }
    send_errno_ = errno;
    if (total_sent > 0) break;
    return salias::unexpected(Error::PlatformFail);
  }
  return total_sent;
#else
  std::size_t sent = 0;
  for (const auto& d : specs) {
    errno = 0;
    auto ok = send_one(d);
    if (!ok) {
      if (sent > 0) break;
      return salias::unexpected(ok.error());
    }
    if (!*ok) {
      if (!connected_ && d.peer != nullptr && is_peer_dest_send_error(errno)) {
        ++sent;
        continue;
      }
      break;
    }
    ++sent;
  }
  return sent;
#endif
}

Result<std::size_t> UdpSocket::recv_batch(std::span<IncomingDatagram> packets) noexcept {
  if (fd_ < 0) return salias::unexpected(Error::BadConfig);
  if (packets.empty()) return std::size_t{0};

#if defined(__linux__)
  const std::size_t chunk = std::min<std::size_t>(kMaxMmsgBatch, packets.size());
  auto& msgs = receive_messages_;
  auto& iovs = receive_iov_;
  for (std::size_t i = 0; i < chunk; ++i) {
    iovs[i].iov_base = packets[i].buffer;
    iovs[i].iov_len = packets[i].capacity;
    msgs[i].msg_hdr.msg_flags = 0;
    msgs[i].msg_hdr.msg_name = &packets[i].sender.addr;
    msgs[i].msg_hdr.msg_namelen = sizeof(sockaddr_in);
  }
  for (;;) {
    const int rc = ::recvmmsg(fd_, msgs.data(), static_cast<unsigned int>(chunk), MSG_DONTWAIT,
                              nullptr);
    if (rc >= 0) {
      std::size_t count = 0;
      for (std::size_t i = 0; i < static_cast<std::size_t>(rc); ++i) {
        if (msgs[i].msg_hdr.msg_flags & MSG_TRUNC) continue;
        packets[i].size = msgs[i].msg_len;
        if (count != i) std::swap(packets[count], packets[i]);
        ++count;
      }
      return count;
    }
    if (errno == EINTR) continue;
    if (errno == ECONNREFUSED || errno == EAGAIN || errno == EWOULDBLOCK) return std::size_t{0};
    return salias::unexpected(Error::PlatformFail);
  }
#else
  std::size_t count = 0;
  for (std::size_t attempts = 0; attempts < packets.size(); ++attempts) {
    auto& pkt = packets[count];
    iovec iov{};
    iov.iov_base = pkt.buffer;
    iov.iov_len = pkt.capacity;
    msghdr msg{};
    msg.msg_name = &pkt.sender.addr;
    msg.msg_namelen = sizeof(sockaddr_in);
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;

    const ssize_t n = ::recvmsg(fd_, &msg, MSG_DONTWAIT);
    if (n >= 0) {
      if (msg.msg_flags & MSG_TRUNC) continue;
      pkt.size = static_cast<std::size_t>(n);
      ++count;
      continue;
    }
    if (errno == EINTR) continue;
    if (errno == ECONNREFUSED || errno == EAGAIN || errno == EWOULDBLOCK) break;
    if (count > 0) break;
    return salias::unexpected(Error::PlatformFail);
  }
  return count;
#endif
}

EndpointAddress UdpSocket::local_endpoint() const noexcept {
  if (fd_ < 0) return {};
  Ipv4Endpoint ep{};
  socklen_t len = sizeof(sockaddr_in);
  if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&ep.addr), &len) < 0) {
    return {};
  }
  return to_endpoint_address(ep);
}

}  // namespace salias::udp
