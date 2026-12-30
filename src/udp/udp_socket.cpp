#include "udp/udp_socket.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <climits>
#include <cstring>
#include <fcntl.h>
#include <ifaddrs.h>
#include <limits>
#include <net/if.h>
#include <new>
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

std::size_t platform_max_mmsg_vlen() noexcept {
    static const std::size_t cached = []() noexcept -> std::size_t {
#if defined(_SC_IOV_MAX)
        const long v = ::sysconf(_SC_IOV_MAX);
        if (v > 0) return static_cast<std::size_t>(v);
#endif
#if defined(UIO_MAXIOV)
        if constexpr (UIO_MAXIOV > 0) return static_cast<std::size_t>(UIO_MAXIOV);
#endif
#if defined(IOV_MAX)
        if constexpr (IOV_MAX > 0) return static_cast<std::size_t>(IOV_MAX);
#endif
        return 64u;
    }();
    return cached;
}

SocketTuneOptions make_socket_tune_options(const UdpConfig& cfg,
                                           std::size_t fanout_peers) noexcept {
    const std::size_t os_max = platform_max_mmsg_vlen();
    const std::size_t def_logical = (cfg.profile == Profile::LowLatency) ? 16u : 64u;
    const std::size_t logical_tx =
        cfg.tuning.send_batch_packets != 0
            ? std::min<std::size_t>(cfg.tuning.send_batch_packets, 256u)
            : def_logical;
    const std::size_t logical_rx =
        cfg.tuning.recv_batch_packets != 0
            ? std::min<std::size_t>(cfg.tuning.recv_batch_packets, 256u)
            : def_logical;

    const std::size_t peers = std::max<std::size_t>(1u, fanout_peers);
    std::size_t send_vlen = logical_tx;
    if (cfg.tuning.max_mmsg_vlen != 0) {
        send_vlen = std::min<std::size_t>(cfg.tuning.max_mmsg_vlen, os_max);
    } else if (peers > 1u) {
        // 默认自适应：1->4 * 64 = 256 单次 sendmmsg 全发完，同时封顶 256 保护云虚拟网卡 TX Ring 深度
        send_vlen = std::min({os_max, std::max<std::size_t>(64u, logical_tx * peers), std::size_t{256}});
    } else {
        send_vlen = std::min(os_max, std::max<std::size_t>(64u, logical_tx));
    }
    const std::size_t recv_vlen = std::min(os_max, std::max<std::size_t>(64u, logical_rx));

    SocketTuneOptions out{};
    out.busy_poll = cfg.busy_poll;
    out.busy_poll_us = cfg.tuning.busy_poll_us;
    out.sndbuf_bytes = cfg.tuning.socket_sndbuf_bytes;
    out.rcvbuf_bytes = cfg.tuning.socket_rcvbuf_bytes;
    out.send_mmsg_vlen = std::max<std::size_t>(1u, send_vlen);
    out.recv_mmsg_vlen = std::max<std::size_t>(1u, recv_vlen);
    return out;
}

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

void tune_one_sockbuf(int fd, int optname, std::size_t requested) noexcept {
    if (requested > 0) {
        const int capped = requested > static_cast<std::size_t>(std::numeric_limits<int>::max())
                               ? std::numeric_limits<int>::max()
                               : static_cast<int>(requested);
        if (::setsockopt(fd, SOL_SOCKET, optname, &capped, sizeof(capped)) == 0) return;
    }
    // 优先尝试 4 MiB 收发缓冲，若超出系统上限（如 macOS 默认 maxsockbuf）则逐级回退至 512 KiB
    for (int bytes : {4 * 1024 * 1024, 2 * 1024 * 1024, 1024 * 1024, 512 * 1024}) {
        if (::setsockopt(fd, SOL_SOCKET, optname, &bytes, sizeof(bytes)) == 0) break;
    }
}

void tune_socket_buffers(int fd, const SocketTuneOptions& tune) noexcept {
    tune_one_sockbuf(fd, SO_SNDBUF, tune.sndbuf_bytes);
    tune_one_sockbuf(fd, SO_RCVBUF, tune.rcvbuf_bytes);
#if defined(__linux__) && defined(SO_BUSY_POLL)
    if (tune.busy_poll && tune.busy_poll_us > 0) {
        const int usec = tune.busy_poll_us > static_cast<std::uint32_t>(std::numeric_limits<int>::max())
                             ? std::numeric_limits<int>::max()
                             : static_cast<int>(tune.busy_poll_us);
        (void)::setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &usec, sizeof(usec));
    }
#else
    (void)tune;
#endif
}

Result<int> create_nonblocking_udp_fd(bool reuse_addr, bool reuse_port,
                                      const SocketTuneOptions* tune) noexcept {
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

    if (tune != nullptr) tune_socket_buffers(fd, *tune);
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

EndpointAddress to_endpoint_address(const Ipv4Endpoint& ep) noexcept {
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

UdpSocket::UdpSocket(int fd, std::size_t send_vlen, std::size_t recv_vlen) : fd_(fd) {
    configure_mmsg_limits(send_vlen, recv_vlen);
}

void UdpSocket::configure_mmsg_limits(std::size_t send_vlen, std::size_t recv_vlen) {
#if defined(__linux__)
    const std::size_t os_max = platform_max_mmsg_vlen();
    max_send_vlen_ = std::clamp<std::size_t>(send_vlen, 1u, os_max);
    max_recv_vlen_ = std::clamp<std::size_t>(recv_vlen, 1u, os_max);
    ensure_send_capacity(max_send_vlen_);
    ensure_recv_capacity(max_recv_vlen_);
#else
    (void)send_vlen;
    (void)recv_vlen;
#endif
}

#if defined(__linux__)
void UdpSocket::ensure_send_capacity(std::size_t min_vlen) {
    const std::size_t target = std::min(min_vlen, platform_max_mmsg_vlen());
    if (send_messages_.size() < target) {
        send_messages_.resize(target);
    }
}

void UdpSocket::ensure_recv_capacity(std::size_t min_vlen) {
    const std::size_t target = std::min(min_vlen, platform_max_mmsg_vlen());
    if (receive_messages_.size() < target) {
        receive_messages_.resize(target);
        receive_iov_.resize(target);
        for (std::size_t i = 0; i < target; ++i) {
            receive_messages_[i].msg_hdr.msg_iov = &receive_iov_[i];
            receive_messages_[i].msg_hdr.msg_iovlen = 1;
        }
    }
}
#endif

UdpSocket::~UdpSocket() noexcept { close(); }

UdpSocket::UdpSocket(UdpSocket&& other) noexcept {
    *this = std::move(other);
}

UdpSocket& UdpSocket::operator=(UdpSocket&& other) noexcept {
    if (this != &other) {
        close();
#if defined(__linux__)
        send_messages_ = std::move(other.send_messages_);
        receive_messages_ = std::move(other.receive_messages_);
        receive_iov_ = std::move(other.receive_iov_);
        max_send_vlen_ = other.max_send_vlen_;
        max_recv_vlen_ = other.max_recv_vlen_;
        // vector 移动保持原堆基址不变，receive_messages_[i].msg_hdr.msg_iov 指针依然有效
#endif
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
    SocketTuneOptions tune{};
    tune.busy_poll = busy_poll;
    return open_unicast_tuned(local, reuse_port, tune);
}

Result<UdpSocket> UdpSocket::open_unicast_tuned(const EndpointAddress& local, bool reuse_port,
                                                const SocketTuneOptions& tune) noexcept {
    auto bind_ep = parse_ipv4_endpoint(local, /*allow_zero_port=*/true);
    if (!bind_ep) return salias::unexpected(bind_ep.error());

    auto fd = create_nonblocking_udp_fd(/*reuse_addr=*/reuse_port, reuse_port, &tune);
    if (!fd) return salias::unexpected(fd.error());

    if (::bind(*fd, reinterpret_cast<const sockaddr*>(&bind_ep->addr), sizeof(sockaddr_in)) < 0) {
        ::close(*fd);
        return salias::unexpected(Error::PlatformFail);
    }
    try {
        return UdpSocket(*fd, tune.send_mmsg_vlen, tune.recv_mmsg_vlen);
    } catch (const std::bad_alloc&) {
        ::close(*fd);
        return salias::unexpected(Error::OutOfMemory);
    }
}

Result<UdpSocket> UdpSocket::duplicate_from(int existing_fd,
                                            const SocketTuneOptions& tune) noexcept {
    if (existing_fd < 0) return salias::unexpected(Error::BadConfig);
#if defined(F_DUPFD_CLOEXEC)
    const int dup_fd = ::fcntl(existing_fd, F_DUPFD_CLOEXEC, 0);
    if (dup_fd < 0) return salias::unexpected(Error::PlatformFail);
#else
    const int dup_fd = ::dup(existing_fd);
    if (dup_fd < 0) return salias::unexpected(Error::PlatformFail);
    if (::fcntl(dup_fd, F_SETFD, FD_CLOEXEC) < 0) {
        ::close(dup_fd);
        return salias::unexpected(Error::PlatformFail);
    }
#endif
    try {
        return UdpSocket(dup_fd, tune.send_mmsg_vlen, tune.recv_mmsg_vlen);
    } catch (const std::bad_alloc&) {
        ::close(dup_fd);
        return salias::unexpected(Error::OutOfMemory);
    }
}

Result<UdpSocket> UdpSocket::open_multicast_tx(const EndpointAddress& local,
                                               std::string_view multicast_if, std::uint8_t ttl,
                                               bool loop, bool busy_poll) noexcept {
    SocketTuneOptions tune{};
    tune.busy_poll = busy_poll;
    return open_multicast_tx_tuned(local, multicast_if, ttl, loop, tune);
}

Result<UdpSocket> UdpSocket::open_multicast_tx_tuned(const EndpointAddress& local,
                                                     std::string_view multicast_if,
                                                     std::uint8_t ttl, bool loop,
                                                     const SocketTuneOptions& tune) noexcept {
    auto bind_ep = parse_ipv4_endpoint(local, /*allow_zero_port=*/true);
    if (!bind_ep) return salias::unexpected(bind_ep.error());

    auto fd = create_nonblocking_udp_fd(/*reuse_addr=*/true, /*reuse_port=*/false, &tune);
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
    try {
        return UdpSocket(*fd, tune.send_mmsg_vlen, tune.recv_mmsg_vlen);
    } catch (const std::bad_alloc&) {
        ::close(*fd);
        return salias::unexpected(Error::OutOfMemory);
    }
}

Result<UdpSocket> UdpSocket::open_multicast_rx(const EndpointAddress& local_bind,
                                               const EndpointAddress& multicast_group,
                                               std::string_view multicast_if,
                                               bool busy_poll) noexcept {
    SocketTuneOptions tune{};
    tune.busy_poll = busy_poll;
    return open_multicast_rx_tuned(local_bind, multicast_group, multicast_if, tune);
}

Result<UdpSocket> UdpSocket::open_multicast_rx_tuned(const EndpointAddress& local_bind,
                                                     const EndpointAddress& multicast_group,
                                                     std::string_view multicast_if,
                                                     const SocketTuneOptions& tune) noexcept {
    auto group_ep = parse_ipv4_endpoint(multicast_group, /*allow_zero_port=*/false);
    if (!group_ep || !is_multicast_ipv4(*group_ep)) {
        return salias::unexpected(Error::BadConfig);
    }

    EndpointAddress bind_cfg = local_bind;
    if (bind_cfg.port == 0) bind_cfg.port = multicast_group.port;
    if (bind_cfg.address.empty()) {
        bind_cfg.address = "0.0.0.0";
    }
    auto bind_ep = parse_ipv4_endpoint(bind_cfg, /*allow_zero_port=*/false);
    if (!bind_ep) return salias::unexpected(bind_ep.error());
    // 组播接收需绑定 INADDR_ANY（或组播地址）才能在跨平台收到组播报文；
    // 若调用方在 local_bind 中指定了非回环单播网卡 IP 且未显式提供 multicast_if，保留该地址作为入组接口。
    in_addr fallback_if{};
    fallback_if.s_addr = htonl(INADDR_ANY);
    const std::uint32_t bind_host_ip = ntohl(bind_ep->addr.sin_addr.s_addr);
    const bool is_loopback_ip = (bind_host_ip & 0xFF000000u) == 0x7F000000u;
    if (bind_ep->addr.sin_addr.s_addr != htonl(INADDR_ANY) && !is_multicast_ipv4(*bind_ep)) {
        if (multicast_if.empty() && !is_loopback_ip) {
            fallback_if = bind_ep->addr.sin_addr;
        }
        bind_ep->addr.sin_addr.s_addr = htonl(INADDR_ANY);
    }

    auto fd = create_nonblocking_udp_fd(/*reuse_addr=*/true, /*reuse_port=*/true, &tune);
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
    } else {
        mreq.imr_interface = fallback_if;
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
    try {
        return UdpSocket(*fd, tune.send_mmsg_vlen, tune.recv_mmsg_vlen);
    } catch (const std::bad_alloc&) {
        ::close(*fd);
        return salias::unexpected(Error::OutOfMemory);
    }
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
                                             std::span<const Ipv4Endpoint> peers) const noexcept {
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
        if (!multicast && bound.size() > 15u) return salias::unexpected(Error::BadConfig);
        EndpointAddress src_ep{};
        src_ep.address.assign(multicast ? "0.0.0.0" : bound.data(),
                              multicast ? 7u : bound.size());
        src_ep.port = 0;
        auto source = parse_ipv4_endpoint(src_ep);
        if (!source) return unexpected(source.error());
        for (const auto& target : targets) {
            // 每个目标独立选路，探测套接字无需分配大缓冲或批收发描述符。
            auto probe = create_nonblocking_udp_fd(/*reuse_addr=*/false, /*reuse_port=*/false, nullptr);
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
    if (send_messages_.empty()) {
        try {
            ensure_send_capacity(max_send_vlen_);
        } catch (const std::bad_alloc&) {
            return salias::unexpected(Error::OutOfMemory);
        }
    }
    const std::size_t batch_cap = send_messages_.size();
    std::size_t total_sent = 0;
    bool retried_refused = false;
    while (total_sent < specs.size()) {
        const std::size_t chunk = std::min<std::size_t>(batch_cap, specs.size() - total_sent);
        auto* msgs = send_messages_.data();
        for (std::size_t i = 0; i < chunk; ++i) {
            auto& d = specs[total_sent + i];
            auto& hdr = msgs[i].msg_hdr;
            hdr.msg_name = nullptr;
            hdr.msg_namelen = 0;
            hdr.msg_control = nullptr;
            hdr.msg_controllen = 0;
            hdr.msg_flags = 0;
            if (d.peer != nullptr && !connected_) {
                hdr.msg_name = const_cast<sockaddr_in*>(&d.peer->addr);
                hdr.msg_namelen = sizeof(sockaddr_in);
            }
            hdr.msg_iov = d.iov.data();
            hdr.msg_iovlen = d.iov_count;
        }
        const int rc = ::sendmmsg(fd_, msgs, static_cast<unsigned int>(chunk),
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

Result<std::size_t> UdpSocket::send_fanout_batch(std::span<const OutgoingIov> packets,
                                                 std::span<const Ipv4Endpoint> peers) noexcept {
    if (fd_ < 0) return salias::unexpected(Error::BadConfig);
    if (send_errno_) return salias::unexpected(Error::PlatformFail);
    if (packets.empty() || peers.empty()) return std::size_t{0};

#if defined(__linux__)
    const std::size_t num_peers = peers.size();
    if (send_messages_.size() < std::max(max_send_vlen_, num_peers)) {
        try {
            ensure_send_capacity(std::max(max_send_vlen_, num_peers));
        } catch (const std::bad_alloc&) {
            return salias::unexpected(Error::OutOfMemory);
        }
    }
    const std::size_t vlen_cap = send_messages_.size();
    if (vlen_cap >= num_peers) {
        const std::size_t pkts_per_call = vlen_cap / num_peers;
        std::size_t logical_sent = 0;
        auto* msgs = send_messages_.data();

        while (logical_sent < packets.size()) {
            const std::size_t group = std::min(pkts_per_call, packets.size() - logical_sent);
            const std::size_t total_dgrams = group * num_peers;
            std::size_t m = 0;
            for (std::size_t i = 0; i < group; ++i) {
                auto* shared_iov = const_cast<iovec*>(packets[logical_sent + i].iov.data());
                const auto shared_iovlen =
                    static_cast<decltype(msgs[0].msg_hdr.msg_iovlen)>(packets[logical_sent + i].iov_count);
                for (std::size_t p = 0; p < num_peers; ++p) {
                    auto& hdr = msgs[m].msg_hdr;
                    hdr.msg_name = connected_ ? nullptr : const_cast<sockaddr_in*>(&peers[p].addr);
                    hdr.msg_namelen = connected_ ? 0 : sizeof(sockaddr_in);
                    hdr.msg_iov = shared_iov;
                    hdr.msg_iovlen = shared_iovlen;
                    hdr.msg_control = nullptr;
                    hdr.msg_controllen = 0;
                    hdr.msg_flags = 0;
                    ++m;
                }
            }

            std::size_t sent_in_chunk = 0;
            bool retried_refused = false;
            while (sent_in_chunk < total_dgrams) {
                const int rc = ::sendmmsg(
                    fd_, msgs + sent_in_chunk,
                    static_cast<unsigned int>(total_dgrams - sent_in_chunk),
                    MSG_DONTWAIT | MSG_NOSIGNAL);
                if (rc > 0) {
                    retried_refused = false;
                    sent_in_chunk += static_cast<std::size_t>(rc);
                    if (sent_in_chunk < total_dgrams && connected_) break;
                    continue;
                }
                if (rc < 0 && errno == EINTR) continue;
                if (rc < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS)) break;
                if (rc < 0 && !connected_ && is_peer_dest_send_error(errno)) {
                    retried_refused = false;
                    ++sent_in_chunk;
                    continue;
                }
                if (rc < 0 && errno == ECONNREFUSED) {
                    if (retried_refused) break;
                    retried_refused = true;
                    continue;
                }
                send_errno_ = errno;
                logical_sent += sent_in_chunk / num_peers;
                if (logical_sent > 0) return logical_sent;
                return salias::unexpected(Error::PlatformFail);
            }

            const std::size_t completed = sent_in_chunk / num_peers;
            logical_sent += completed;
            if (completed < group) break;
        }
        return logical_sent;
    }
#endif

    // 极端小 IOV_MAX 平台或非 Linux 回退路径
    std::size_t logical_sent = 0;
    for (const auto& pkt : packets) {
        OutgoingDatagram d{};
        d.iov = pkt.iov;
        d.iov_count = pkt.iov_count;
        bool all_ok = true;
        for (const auto& peer : peers) {
            d.peer = &peer;
            errno = 0;
            auto ok = send_one(d);
            if (!ok) {
                if (logical_sent > 0) return logical_sent;
                return salias::unexpected(ok.error());
            }
            if (!*ok && !(!connected_ && is_peer_dest_send_error(errno))) {
                all_ok = false;
                break;
            }
        }
        if (!all_ok) break;
        ++logical_sent;
    }
    return logical_sent;
}

Result<std::size_t> UdpSocket::recv_batch(std::span<IncomingDatagram> packets) noexcept {
    if (fd_ < 0) return salias::unexpected(Error::BadConfig);
    if (packets.empty()) return std::size_t{0};

#if defined(__linux__)
    if (receive_messages_.size() < std::min(packets.size(), max_recv_vlen_)) {
        try {
            ensure_recv_capacity(std::max(max_recv_vlen_, packets.size()));
        } catch (const std::bad_alloc&) {
            return salias::unexpected(Error::OutOfMemory);
        }
    }
    const std::size_t chunk = std::min<std::size_t>(receive_messages_.size(), packets.size());
    auto* msgs = receive_messages_.data();
    auto* iovs = receive_iov_.data();
    for (std::size_t i = 0; i < chunk; ++i) {
        iovs[i].iov_base = packets[i].buffer;
        iovs[i].iov_len = packets[i].capacity;
        msgs[i].msg_hdr.msg_iov = &iovs[i];
        msgs[i].msg_hdr.msg_iovlen = 1;
        msgs[i].msg_hdr.msg_flags = 0;
        msgs[i].msg_hdr.msg_name = &packets[i].sender.addr;
        msgs[i].msg_hdr.msg_namelen = sizeof(sockaddr_in);
    }
    for (;;) {
        const int rc = ::recvmmsg(fd_, msgs, static_cast<unsigned int>(chunk), MSG_DONTWAIT,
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
