#include "salias/salias.hpp"

#include <gtest/gtest.h>

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct Order24 {
  std::uint64_t seq = 0;
  std::uint64_t price = 0;
  std::uint32_t qty = 0;
  std::uint32_t side = 0;
};
using Order24Schema = salias::Schema<Order24, 0x424F54483234ULL, 1>;

std::string unique_shm_name(const char* prefix) {
  static std::atomic<std::uint64_t> counter{0};
  return std::string(prefix) + "-" + std::to_string(static_cast<unsigned long>(::getpid())) + "-" +
         std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
}

TEST(BothTransportTest, CrossProcessLocalIpcAndRemoteUdpReceiveSimultaneouslyForChannel) {
  using BothChan =
      salias::Channel<salias::Mode::FifoSpmc, Order24Schema, salias::Transport::Both>;
  using LocalIpcChan =
      salias::Channel<salias::Mode::FifoSpmc, Order24Schema, salias::Transport::Ipc>;
  using RemoteUdpChan =
      salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;

  // 1. 远端 UDP 订阅者先就绪
  salias::UdpConfig rx_cfg;
  rx_cfg.channel_id = 2001;
  rx_cfg.local = {"127.0.0.1", 0};
  auto remote_ch = RemoteUdpChan::create(rx_cfg).value();
  auto remote_sub = remote_ch.subscriber().value();

  // 2. 主机 A 创建 Both 通道（DedicatedThread 后台 I/O 泵线程 + 本机具名 SHM）
  const std::string shm_name = unique_shm_name("salias-both-ch");
  salias::BothConfig both_cfg;
  both_cfg.shm.name = shm_name;
  both_cfg.shm.capacity = 256u << 10;
  both_cfg.shm.num_consumers = 2;
  both_cfg.udp.channel_id = 2001;
  both_cfg.udp.local = {"127.0.0.1", 0};
  both_cfg.udp.peer = remote_ch.local_endpoint();
  both_cfg.drive_mode = salias::BothDriveMode::DedicatedThread;
  both_cfg.io_wait = salias::IoWaitPolicy::AdaptiveSpin;
  both_cfg.backpressure = salias::BothBackpressurePolicy::StrictReliable;

  auto both_ch = BothChan::create(both_cfg).value();
  auto pub = both_ch.publisher().value();

  constexpr std::uint64_t kCount = 1000;

  // 3. fork 独立子进程，使用纯 Transport::Ipc::connect(shm_name) 零感知挂载同一 SHM！
  int ready_pipe[2]{-1, -1};
  ASSERT_EQ(::pipe(ready_pipe), 0);
  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);

  if (pid == 0) {
    ::close(ready_pipe[0]);
    auto local_ch = LocalIpcChan::connect(shm_name);
    if (!local_ch) _exit(10);
    auto local_sub = local_ch->subscriber();
    if (!local_sub) _exit(11);
    const char ok = '1';
    (void)::write(ready_pipe[1], &ok, 1);
    ::close(ready_pipe[1]);

    std::uint64_t got = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (got < kCount && std::chrono::steady_clock::now() < deadline) {
      local_sub->poll<32>([&](const Order24& o) noexcept {
        if (o.seq != got || o.price != 1000 + got) _exit(12);
        ++got;
      });
      if (got < kCount) std::this_thread::sleep_for(50us);
    }
    _exit(got == kCount ? 0 : 13);
  }

  ::close(ready_pipe[1]);
  char ready_byte = 0;
  ASSERT_EQ(::read(ready_pipe[0], &ready_byte, 1), 1);
  ::close(ready_pipe[0]);

  // 4. 主进程以纯本机 SHM 零系统调用热路径发布 kCount 条消息，同时远端 UDP 订阅者实时收取
  std::uint64_t remote_got = 0;
  std::uint64_t sent = 0;
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while ((sent < kCount || remote_got < kCount) && std::chrono::steady_clock::now() < deadline) {
    if (sent < kCount) {
      if (pub.send(Order24{sent, 1000 + sent, 10, 1})) {
        ++sent;
      }
    }
    remote_sub.poll<32>([&](const Order24& o) noexcept {
      EXPECT_EQ(o.seq, remote_got);
      EXPECT_EQ(o.price, 1000 + remote_got);
      ++remote_got;
    });
    if (sent == kCount && remote_got < kCount) {
      std::this_thread::sleep_for(50us);
    }
  }

  int status = 0;
  ASSERT_EQ(::waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
  EXPECT_EQ(sent, kCount);
  EXPECT_EQ(remote_got, kCount);
  EXPECT_EQ(both_ch.forwarded_messages(), kCount);
}

TEST(BothTransportTest, CrossProcessLocalIpcAndRemoteUdpReceiveSimultaneouslyForFixedChannel) {
  using BothFixed = salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 1024, 1, 2,
                                         salias::Transport::Both>;
  using LocalFixedIpc = salias::FixedChannel<salias::FixedTopology::Spmc, Order24Schema, 1024, 1, 2,
                                             salias::Transport::Ipc>;
  using RemoteFixedUdp = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 1024, 1,
                                              1, salias::Transport::Udp>;

  salias::UdpConfig rx_cfg;
  rx_cfg.channel_id = 2002;
  rx_cfg.local = {"127.0.0.1", 0};
  auto remote_ch = RemoteFixedUdp::create(rx_cfg).value();
  auto remote_sub = remote_ch.subscriber().value();

  const std::string shm_name = unique_shm_name("salias-both-fx");
  salias::BothConfig both_cfg;
  both_cfg.shm.name = shm_name;
  both_cfg.udp.channel_id = 2002;
  both_cfg.udp.local = {"127.0.0.1", 0};
  both_cfg.udp.peer = remote_ch.local_endpoint();
  both_cfg.drive_mode = salias::BothDriveMode::DedicatedThread;
  both_cfg.io_wait = salias::IoWaitPolicy::BusySpin;

  auto both_ch = BothFixed::create(both_cfg).value();
  auto pub = both_ch.publisher().value();

  constexpr std::uint64_t kCount = 1500;
  int ready_pipe[2]{-1, -1};
  ASSERT_EQ(::pipe(ready_pipe), 0);
  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);

  if (pid == 0) {
    ::close(ready_pipe[0]);
    auto local_ch = LocalFixedIpc::connect(shm_name);
    if (!local_ch) _exit(20);
    auto local_sub = local_ch->subscriber(0);  // slot 0 归本机进程，slot 1 由 Egress Bridge 占用
    if (!local_sub) _exit(21);
    const char ok = '1';
    (void)::write(ready_pipe[1], &ok, 1);
    ::close(ready_pipe[1]);

    std::uint64_t got = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (got < kCount && std::chrono::steady_clock::now() < deadline) {
      local_sub->poll<64>([&](const Order24& o) noexcept {
        if (o.seq != got || o.price != 5000 + got) _exit(22);
        ++got;
      });
      if (got < kCount) std::this_thread::sleep_for(50us);
    }
    _exit(got == kCount ? 0 : 23);
  }

  ::close(ready_pipe[1]);
  char ready_byte = 0;
  ASSERT_EQ(::read(ready_pipe[0], &ready_byte, 1), 1);
  ::close(ready_pipe[0]);

  std::uint64_t sent = 0;
  std::uint64_t remote_got = 0;
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while ((sent < kCount || remote_got < kCount) && std::chrono::steady_clock::now() < deadline) {
    if (sent < kCount) {
      if (pub.send(Order24{sent, 5000 + sent, 20, 2})) {
        ++sent;
      }
    }
    remote_sub.poll<64>([&](const Order24& o) noexcept {
      EXPECT_EQ(o.seq, remote_got);
      EXPECT_EQ(o.price, 5000 + remote_got);
      ++remote_got;
    });
    if (sent == kCount && remote_got < kCount) {
      std::this_thread::sleep_for(50us);
    }
  }

  int status = 0;
  ASSERT_EQ(::waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
  EXPECT_EQ(sent, kCount);
  EXPECT_EQ(remote_got, kCount);
}

TEST(BothTransportTest, InlineAndExternalBridgeHostAToHostBIngressEndToEnd) {
  // 场景 A：Inline 协作式驱动（零后台线程，适合单核或外部协程事件循环挂接 native_handle()）
  {
    using BothChan =
        salias::Channel<salias::Mode::FifoSpmc, Order24Schema, salias::Transport::Both>;
    using BothIngress =
        salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Both>;
    using LocalIpcSub =
        salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Ipc>;

    const std::string host_b_shm = unique_shm_name("salias-inline-b");
    salias::BothConfig ingress_cfg;
    ingress_cfg.shm.name = host_b_shm;
    ingress_cfg.udp.channel_id = 2003;
    ingress_cfg.udp.local = {"127.0.0.1", 0};
    ingress_cfg.drive_mode = salias::BothDriveMode::Inline;
    ingress_cfg.ingress = true;
    auto host_b = BothIngress::create(ingress_cfg).value();
    EXPECT_GE(host_b.native_handle(), 0);

    // 本机 B 侧的纯 IPC 消费者直接 attach 主机 B 的 SHM
    auto host_b_local_ch = LocalIpcSub::connect(host_b_shm).value();
    auto host_b_local_sub = host_b_local_ch.subscriber().value();

    const std::string host_a_shm = unique_shm_name("salias-inline-a");
    salias::BothConfig egress_cfg;
    egress_cfg.shm.name = host_a_shm;
    egress_cfg.shm.num_consumers = 2;
    egress_cfg.udp.channel_id = 2003;
    egress_cfg.udp.local = {"127.0.0.1", 0};
    egress_cfg.udp.peer = host_b.local_endpoint();
    egress_cfg.drive_mode = salias::BothDriveMode::Inline;
    egress_cfg.ingress = false;
    auto host_a = BothChan::create(egress_cfg).value();
    auto pub_a = host_a.publisher().value();
    auto local_sub_a = host_a.subscriber().value();
    EXPECT_GE(pub_a.native_handle(), 0);

    for (std::uint64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(pub_a.send(Order24{i, 9000 + i, 5, 0}).has_value());
    }

    std::uint64_t a_local_got = 0;
    std::uint64_t b_local_got = 0;
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while ((a_local_got < 64 || b_local_got < 64) && std::chrono::steady_clock::now() < deadline) {
      (void)pub_a.progress();
      (void)host_b.progress();
      local_sub_a.poll<32>([&](const Order24& o) noexcept {
        EXPECT_EQ(o.seq, a_local_got++);
      });
      host_b_local_sub.poll<32>([&](const Order24& o) noexcept {
        EXPECT_EQ(o.seq, b_local_got++);
      });
      if (b_local_got < 64) std::this_thread::sleep_for(50us);
    }
    EXPECT_EQ(a_local_got, 64u);
    EXPECT_EQ(b_local_got, 64u);
  }

  // 场景 B：ExternalBridge（业务进程纯 SHM，独立 UdpEgressBridge / UdpIngressBridge 进程级旁路挂载）
  {
    using IpcFanout = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                      salias::Transport::Ipc>;

    const std::string shm_a = unique_shm_name("salias-ext-a");
    const std::string shm_b = unique_shm_name("salias-ext-b");

    auto ch_a = IpcFanout::create({.name = shm_a, .num_consumers = 2}).value();
    auto ch_b = IpcFanout::create({.name = shm_b, .num_consumers = 2}).value();
    auto pub_a = ch_a.publisher().value();
    auto sub_b1 = ch_b.subscriber().value();
    auto sub_b2 = ch_b.subscriber().value();

    salias::UdpConfig in_udp{.channel_id = 2004, .local = {"127.0.0.1", 0}};
    auto ingress_bridge =
        salias::UdpIngressBridge<salias::Mode::FifoSpmc>::attach(shm_b, in_udp).value();

    salias::UdpConfig out_udp{
        .channel_id = 2004, .local = {"127.0.0.1", 0}, .peer = ingress_bridge.local_endpoint()};
    auto egress_bridge =
        salias::UdpEgressBridge<salias::Mode::FifoSpmc>::attach(shm_a, out_udp).value();

    // 验证 TTL 跨时钟域过滤（0ns 立即过期不占网络带宽，5s 长期有效送达两端）
    ASSERT_TRUE(pub_a.send_for(std::uint64_t{999}, 0ns).has_value());
    for (std::uint64_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(pub_a.send_for(i, 5s).has_value());
    }

    std::uint64_t got1 = 0;
    std::uint64_t got2 = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while ((got1 < 100 || got2 < 100) && std::chrono::steady_clock::now() < deadline) {
      sub_b1.poll<32>([&](const salias::Message& m) noexcept {
        std::uint64_t v = 0;
        std::memcpy(&v, m.payload.data(), sizeof(v));
        EXPECT_EQ(v, got1++);
      });
      sub_b2.poll<32>([&](const salias::Message& m) noexcept {
        std::uint64_t v = 0;
        std::memcpy(&v, m.payload.data(), sizeof(v));
        EXPECT_EQ(v, got2++);
      });
      if (got1 < 100 || got2 < 100) std::this_thread::sleep_for(50us);
    }
    EXPECT_EQ(got1, 100u);
    EXPECT_EQ(got2, 100u);
    EXPECT_EQ(egress_bridge.forwarded_messages(), 100u);
    EXPECT_EQ(ingress_bridge.forwarded_messages(), 100u);
  }
}

TEST(BothTransportTest, LocalPriorityNeverStallsLocalShmWhenRemotePeerIsDead) {
  using BothChan = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                   salias::Transport::Both>;
  using LocalIpc = salias::Channel<salias::Mode::FifoSpmc, salias::RawPayloadSchema,
                                   salias::Transport::Ipc>;

  const std::string shm_name = unique_shm_name("salias-local-prio");
  salias::BothConfig cfg;
  cfg.shm.name = shm_name;
  cfg.shm.capacity = 64u << 10;  // 64 KiB 小环，快速打满验证零阻塞
  cfg.shm.num_consumers = 2;
  cfg.udp.channel_id = 2005;
  cfg.udp.local = {"127.0.0.1", 0};
  cfg.udp.peer = {"127.0.0.1", 19};  // 无响应丢弃端口（无 SM 回传）
  cfg.udp.ring_bytes = 64u << 10;
  cfg.drive_mode = salias::BothDriveMode::Inline;
  cfg.backpressure = salias::BothBackpressurePolicy::LocalPriority;

  auto ch = BothChan::create(cfg).value();
  auto pub = ch.publisher().value();
  auto local_ch = LocalIpc::connect(shm_name).value();
  auto local_sub = local_ch.subscriber().value();

  // 写入 512 * 512B = 256 KiB（4 倍于 64 KiB SHM 环与 64 KiB UDP 环），本机永不返回 BackPressured！
  std::array<std::byte, 512> payload{};
  std::uint64_t local_received = 0;
  for (std::uint64_t i = 0; i < 512; ++i) {
    std::memcpy(payload.data(), &i, sizeof(i));
    ASSERT_TRUE(pub.send(payload).has_value());
    (void)ch.progress();
    local_sub.poll<16>([&](const salias::Message& m) noexcept {
      std::uint64_t seq = 0;
      std::memcpy(&seq, m.payload.data(), sizeof(seq));
      EXPECT_EQ(seq, local_received++);
    });
  }
  EXPECT_EQ(local_received, 512u);
  EXPECT_GT(ch.dropped_remote_messages(), 0u);
}

}  // namespace
