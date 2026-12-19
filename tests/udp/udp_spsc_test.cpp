#include "salias/salias.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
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
static_assert(sizeof(Order24) == 24);

using Order24Schema = salias::Schema<Order24, 0x5544503234ULL, 1>;
using WrongOrderSchema = salias::Schema<Order24, 0x5544503234ULL, 2>;

// 用户态可编程丢包/乱序/篡改/重放 UDP 代理，用于确定性验证 SLUD v2 Selective Repeat 与 PTO 尾包恢复
class LossyUdpProxy {
 public:
  struct Rule {
    bool drop_first_hello = false;
    std::uint32_t drop_every_nth_data = 0;
    std::uint32_t reorder_every_nth_data = 0;
    bool drop_specific_data_idx = false;
    std::uint32_t target_drop_data_idx = 0;
    bool corrupt_first_data = false;
  };

  LossyUdpProxy(salias::EndpointAddress real_rx, Rule rule) : rule_(rule) {
    fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    const int flags = ::fcntl(fd_, F_GETFL, 0);
    (void)::fcntl(fd_, F_SETFL, flags | O_NONBLOCK);

    sockaddr_in bind_addr{};
    bind_addr.sin_family = AF_INET;
    (void)::inet_pton(AF_INET, "127.0.0.1", &bind_addr.sin_addr);
    bind_addr.sin_port = 0;
    (void)::bind(fd_, reinterpret_cast<const sockaddr*>(&bind_addr), sizeof(bind_addr));

    sockaddr_in actual{};
    socklen_t len = sizeof(actual);
    (void)::getsockname(fd_, reinterpret_cast<sockaddr*>(&actual), &len);
    proxy_ep_ = salias::EndpointAddress{"127.0.0.1", ntohs(actual.sin_port)};

    rx_addr_.sin_family = AF_INET;
    (void)::inet_pton(AF_INET, real_rx.address.c_str(), &rx_addr_.sin_addr);
    rx_addr_.sin_port = htons(real_rx.port);

    worker_ = std::jthread([this](std::stop_token st) { run(st); });
  }

  ~LossyUdpProxy() {
    worker_.request_stop();
    if (worker_.joinable()) worker_.join();
    if (fd_ >= 0) ::close(fd_);
  }

  [[nodiscard]] salias::EndpointAddress endpoint() const noexcept { return proxy_ep_; }
  [[nodiscard]] std::uint32_t dropped_packets() const noexcept {
    return dropped_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] std::uint32_t reordered_packets() const noexcept {
    return reordered_.load(std::memory_order_relaxed);
  }

 private:
  void run(std::stop_token st) {
    std::vector<std::uint8_t> delayed_pkt;
    std::array<std::uint8_t, 9216> buf{};
    std::uint32_t data_seen = 0;
    bool hello_dropped = false;
    bool corrupted_once = false;

    while (!st.stop_requested()) {
      sockaddr_in sender{};
      socklen_t slen = sizeof(sender);
      const ssize_t n = ::recvfrom(fd_, buf.data(), buf.size(), 0,
                                   reinterpret_cast<sockaddr*>(&sender), &slen);
      if (n < 0) {
        std::this_thread::sleep_for(50us);
        continue;
      }

      const bool from_rx = (sender.sin_port == rx_addr_.sin_port);
      if (from_rx) {
        // 控制包（READY / SM / NAK / RESET）原样回传给真实 TX
        if (tx_known_) {
          (void)::sendto(fd_, buf.data(), static_cast<std::size_t>(n), 0,
                         reinterpret_cast<const sockaddr*>(&tx_addr_), sizeof(tx_addr_));
        }
        continue;
      }

      tx_addr_ = sender;
      tx_known_ = true;

      if (n >= 24) {
        const std::uint8_t kind = buf[2] & 0x0Fu;
        const std::uint16_t payload_len =
            static_cast<std::uint16_t>(buf[6]) | (static_cast<std::uint16_t>(buf[7]) << 8u);
        if (kind == 1 && rule_.drop_first_hello && !hello_dropped) {
          hello_dropped = true;
          dropped_.fetch_add(1, std::memory_order_relaxed);
          continue;
        }
        if (kind == 3 && payload_len > 0) {
          ++data_seen;
          if (rule_.corrupt_first_data && !corrupted_once) {
            corrupted_once = true;
            buf[24] ^= 0xFFu;
          }
          if (rule_.drop_specific_data_idx && data_seen == rule_.target_drop_data_idx) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          if (rule_.drop_every_nth_data > 0 && (data_seen % rule_.drop_every_nth_data) == 0) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          if (rule_.reorder_every_nth_data > 0 && delayed_pkt.empty() &&
              (data_seen % rule_.reorder_every_nth_data) == 0) {
            delayed_pkt.assign(buf.begin(), buf.begin() + n);
            continue;
          }
        }
      }

      (void)::sendto(fd_, buf.data(), static_cast<std::size_t>(n), 0,
                     reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));

      if (!delayed_pkt.empty()) {
        // 先让后一个包到达（制造真实乱序），随即放出被暂存的前一个包，并额外重放一次验证幂等去重
        (void)::sendto(fd_, delayed_pkt.data(), delayed_pkt.size(), 0,
                       reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));
        (void)::sendto(fd_, delayed_pkt.data(), delayed_pkt.size(), 0,
                       reinterpret_cast<const sockaddr*>(&rx_addr_), sizeof(rx_addr_));
        delayed_pkt.clear();
        reordered_.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }

  int fd_ = -1;
  Rule rule_{};
  salias::EndpointAddress proxy_ep_{};
  sockaddr_in rx_addr_{};
  sockaddr_in tx_addr_{};
  bool tx_known_ = false;
  std::atomic<std::uint32_t> dropped_{0};
  std::atomic<std::uint32_t> reordered_{0};
  std::jthread worker_;
};

TEST(UdpRingsUnitTest, SackBitmapAndByteIntervalsCoalesceOutOfOrderSlices) {
  salias::detail::udp::SlotSackBitmap<128> bitmap;
  EXPECT_EQ(bitmap.mark_and_advance(0, 2, 3), 0u);  // [2, 5) 乱序先到
  EXPECT_EQ(bitmap.first_missing_count(0), 2u);     // 缺失 [0, 2)
  EXPECT_EQ(bitmap.sack_mask_after(1) & 0b111u, 0b111u);
  EXPECT_EQ(bitmap.mark_and_advance(0, 0, 2), 5u);  // 补齐 [0, 2) 后一次性跳到 5！
  EXPECT_FALSE(bitmap.has_out_of_order());

  salias::detail::udp::ByteSackIntervals intervals;
  EXPECT_EQ(intervals.mark_and_advance(0, 1440, 64), 0u);
  EXPECT_EQ(intervals.mark_and_advance(0, 1504, 128), 0u);
  EXPECT_EQ(intervals.first_missing_bytes(0), 1440u);
  EXPECT_EQ(intervals.mark_and_advance(0, 0, 1440), 1632u);
  EXPECT_FALSE(intervals.has_out_of_order());
}

TEST(UdpSpscChannelTest, VariableLengthCoalescingLargeFragmentsWrapAndSparseSm) {
  using UdpChan = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                  salias::Transport::Udp>;

  salias::UdpConfig rx_cfg;
  rx_cfg.channel_id = 1001;
  rx_cfg.local = {"127.0.0.1", 0};
  rx_cfg.ring_bytes = 256u << 10;  // 256 KiB 环，迫使传输 > 1 MiB 数据时多次跨环回绕与触发稀疏 SM
  auto rx_ch = UdpChan::create(rx_cfg);
  ASSERT_TRUE(rx_ch.has_value());
  auto sub = rx_ch->subscriber();
  ASSERT_TRUE(sub.has_value());
  EXPECT_GE(sub->native_handle(), 0);

  salias::UdpConfig tx_cfg = rx_cfg;
  tx_cfg.peer = rx_ch->local_endpoint();
  auto tx_ch = UdpChan::connect(tx_cfg);
  ASSERT_TRUE(tx_ch.has_value());
  auto pub = tx_ch->publisher();
  ASSERT_TRUE(pub.has_value());
  EXPECT_GE(pub->native_handle(), 0);

  // 1) 发送 4000 条 64B 小消息（共 > 256KiB 环容量，验证帧合并 + 1/4 窗口稀疏 SM 自动解锁滑窗）
  constexpr std::size_t kSmallCount = 4000;
  std::size_t sent = 0;
  std::size_t recvd = 0;
  const auto deadline = std::chrono::steady_clock::now() + 5s;

  while (recvd < kSmallCount && std::chrono::steady_clock::now() < deadline) {
    // 批量提交 32 条消息触发单包多帧合并
    pub->set_auto_flush(false);
    for (int b = 0; b < 32 && sent < kSmallCount; ++b) {
      auto res = pub->try_publish(64, [&](std::span<std::byte> dst) noexcept {
        std::memset(dst.data(), 0xAB, dst.size());
        std::memcpy(dst.data(), &sent, sizeof(sent));
      });
      if (!res) {
        ASSERT_EQ(res.error(), salias::Error::BackPressured);
        break;
      }
      ++sent;
    }
    ASSERT_TRUE(pub->progress().has_value());

    (void)sub->poll<64, 256>([&](const salias::Message& msg) noexcept {
      EXPECT_EQ(msg.payload.size(), 64u);
      std::size_t seq = 0;
      std::memcpy(&seq, msg.payload.data(), sizeof(seq));
      EXPECT_EQ(seq, recvd);
      ++recvd;
    });
  }
  ASSERT_EQ(sent, kSmallCount);
  ASSERT_EQ(recvd, kSmallCount);

  // 2) 发送 128 KiB 超大消息（自动切分为 ~90 个 MTU 切片并跨双映射环回绕重组）
  std::vector<std::byte> big(128u * 1024u);
  for (std::size_t i = 0; i < big.size(); ++i) {
    big[i] = static_cast<std::byte>((i * 131u) & 0xFFu);
  }
  pub->set_auto_flush(true);
  ASSERT_TRUE(pub->send(big).has_value());

  bool got_big = false;
  while (!got_big && std::chrono::steady_clock::now() < deadline) {
    (void)pub->progress();
    sub->poll([&](const salias::Message& msg) noexcept {
      ASSERT_EQ(msg.payload.size(), big.size());
      EXPECT_EQ(std::memcmp(msg.payload.data(), big.data(), big.size()), 0);
      got_big = true;
    });
  }
  EXPECT_TRUE(got_big);
}

TEST(UdpSpscChannelTest, SelectiveRepeatRecoversHelloDropOutOfOrderAndTailLoss) {
  using TypedChan = salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;

  salias::UdpConfig rx_cfg;
  rx_cfg.channel_id = 1002;
  rx_cfg.local = {"127.0.0.1", 0};
  rx_cfg.nak_delay = 0us;
  rx_cfg.enable_crc32c = true;
  auto rx_ch = TypedChan::create(rx_cfg).value();
  auto sub = rx_ch.subscriber().value();

  // 代理注入：丢弃首包 HELLO + 每 5 个数据包丢 1 个 + 每 3 个数据包乱序并重放 + 丢弃最后一个尾包！
  LossyUdpProxy::Rule rule{};
  rule.drop_first_hello = true;
  rule.drop_every_nth_data = 5;
  rule.reorder_every_nth_data = 3;
  LossyUdpProxy proxy(rx_ch.local_endpoint(), rule);

  salias::UdpConfig tx_cfg = rx_cfg;
  tx_cfg.peer = proxy.endpoint();
  auto tx_ch = TypedChan::connect(tx_cfg).value();
  auto pub = tx_ch.publisher().value();

  constexpr std::uint64_t kTotal = 300;
  std::uint64_t sent = 0;
  std::uint64_t expected_seq = 0;
  const auto deadline = std::chrono::steady_clock::now() + 5s;

  while (expected_seq < kTotal && std::chrono::steady_clock::now() < deadline) {
    if (sent < kTotal) {
      if (pub.send(Order24{sent, 10000 + sent, 10, 1})) {
        ++sent;
      }
    }
    (void)pub.progress();
    sub.poll<32>([&](const Order24& ord) noexcept {
      EXPECT_EQ(ord.seq, expected_seq);
      EXPECT_EQ(ord.price, 10000 + expected_seq);
      ++expected_seq;
    });
    if (expected_seq < kTotal) {
      std::this_thread::sleep_for(50us);
    }
  }

  EXPECT_EQ(expected_seq, kTotal);
  EXPECT_GT(proxy.dropped_packets(), 0u);
  EXPECT_GT(proxy.reordered_packets(), 0u);
}

TEST(UdpSpscChannelTest, FixedChannelDense24ByteSlotsAndInPlaceZeroCopyPoll) {
  using FixedUdp = salias::FixedChannel<salias::FixedTopology::Spsc, Order24Schema, 1024, 1, 1,
                                        salias::Transport::Udp>;

  salias::UdpConfig rx_cfg;
  rx_cfg.channel_id = 1003;
  rx_cfg.local = {"127.0.0.1", 0};
  rx_cfg.nak_delay = 0us;
  auto rx_ch = FixedUdp::create(rx_cfg).value();
  auto sub = rx_ch.subscriber().value();

  // 同时注入第 1 个包（尾包）丢失，专门测试单包突发尾包 PTO 探测与恢复！
  LossyUdpProxy::Rule rule{};
  rule.drop_specific_data_idx = true;
  rule.target_drop_data_idx = 1;
  rule.reorder_every_nth_data = 4;
  LossyUdpProxy proxy(rx_ch.local_endpoint(), rule);

  salias::UdpConfig tx_cfg = rx_cfg;
  tx_cfg.peer = proxy.endpoint();
  auto tx_ch = FixedUdp::connect(tx_cfg).value();
  auto pub = tx_ch.publisher().value();

  constexpr std::uint64_t kMessages = 2500;
  std::uint64_t sent = 0;
  std::uint64_t received = 0;
  const auto deadline = std::chrono::steady_clock::now() + 5s;

  while (received < kMessages && std::chrono::steady_clock::now() < deadline) {
    pub.set_auto_flush(false);
    for (int i = 0; i < 60 && sent < kMessages; ++i) {
      auto claim = pub.try_claim();
      if (!claim) break;
      const Order24 v{sent, 50000 + sent, 100, static_cast<std::uint32_t>(sent & 1u)};
      std::memcpy(claim->payload().data(), &v, sizeof(v));
      ASSERT_TRUE(pub.commit(std::move(*claim)).has_value());
      ++sent;
    }
    ASSERT_TRUE(pub.progress().has_value());

    sub.poll<64, 256>([&](const Order24& v) noexcept {
      // 验证原位对齐零拷贝交付引用本身按 alignof(Order24) 严格对齐
      EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&v) % alignof(Order24), 0u);
      EXPECT_EQ(v.seq, received);
      EXPECT_EQ(v.price, 50000 + received);
      ++received;
    });
    if (received < kMessages && sent == kMessages) {
      std::this_thread::sleep_for(50us);
    }
  }

  EXPECT_EQ(sent, kMessages);
  EXPECT_EQ(received, kMessages);
  EXPECT_GE(proxy.dropped_packets(), 1u);
}

TEST(UdpSpscChannelTest, TtlExpirationSchemaMismatchAndCrc32cCorruptionDetection) {
  // 1) 相对 TTL 跨端到期过滤
  {
    using RawUdp = salias::Channel<salias::Mode::FifoSpsc, salias::RawPayloadSchema,
                                   salias::Transport::Udp>;
    salias::UdpConfig rx_cfg{.channel_id = 1004, .local = {"127.0.0.1", 0}};
    auto rx_ch = RawUdp::create(rx_cfg).value();
    auto sub = rx_ch.subscriber().value();

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = rx_ch.local_endpoint();
    auto tx_ch = RawUdp::connect(tx_cfg).value();
    auto pub = tx_ch.publisher().value();

    ASSERT_TRUE(pub.send_for(std::uint64_t{111}, 0ns).has_value());   // 立即过期
    ASSERT_TRUE(pub.send_for(std::uint64_t{222}, 5s).has_value());    // 长期有效

    std::optional<std::uint64_t> got;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!got && std::chrono::steady_clock::now() < deadline) {
      (void)pub.progress();
      auto r = sub.try_recv_copy<std::uint64_t>();
      ASSERT_TRUE(r.has_value());
      got = *r;
      if (!got) std::this_thread::sleep_for(50us);
    }
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(*got, 222u);
    EXPECT_EQ(sub.expired_messages(), 1u);
  }

  // 2) SchemaMismatch 握手期快速拒绝并回传 RESET
  {
    using GoodChan =
        salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    using BadChan =
        salias::Channel<salias::Mode::FifoSpsc, WrongOrderSchema, salias::Transport::Udp>;

    salias::UdpConfig rx_cfg{.channel_id = 1005, .local = {"127.0.0.1", 0}};
    auto rx_ch = GoodChan::create(rx_cfg).value();
    auto sub = rx_ch.subscriber().value();

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = rx_ch.local_endpoint();
    auto tx_ch = BadChan::connect(tx_cfg).value();
    auto pub = tx_ch.publisher().value();

    salias::Error rx_err = salias::Error::Ok;
    salias::Error tx_err = salias::Error::Ok;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while ((rx_err == salias::Error::Ok || tx_err == salias::Error::Ok) &&
           std::chrono::steady_clock::now() < deadline) {
      if (auto p = pub.progress(); !p) tx_err = p.error();
      if (auto s = sub.try_recv_copy(); !s) rx_err = s.error();
      std::this_thread::sleep_for(50us);
    }
    EXPECT_EQ(rx_err, salias::Error::SchemaMismatch);
    EXPECT_EQ(tx_err, salias::Error::SchemaMismatch);
  }

  // 3) CRC32C 字节篡改检测
  {
    using TypedChan =
        salias::Channel<salias::Mode::FifoSpsc, Order24Schema, salias::Transport::Udp>;
    salias::UdpConfig rx_cfg{
        .channel_id = 1006, .local = {"127.0.0.1", 0}, .enable_crc32c = true};
    auto rx_ch = TypedChan::create(rx_cfg).value();
    auto sub = rx_ch.subscriber().value();

    LossyUdpProxy::Rule rule{};
    rule.corrupt_first_data = true;
    LossyUdpProxy proxy(rx_ch.local_endpoint(), rule);

    salias::UdpConfig tx_cfg = rx_cfg;
    tx_cfg.peer = proxy.endpoint();
    auto tx_ch = TypedChan::connect(tx_cfg).value();
    auto pub = tx_ch.publisher().value();

    ASSERT_TRUE(pub.send(Order24{1, 100, 1, 0}).has_value());
    salias::Error rx_err = salias::Error::Ok;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (rx_err == salias::Error::Ok && std::chrono::steady_clock::now() < deadline) {
      (void)pub.progress();
      auto r = sub.try_recv_copy();
      if (!r) rx_err = r.error();
      std::this_thread::sleep_for(50us);
    }
    EXPECT_EQ(rx_err, salias::Error::ChecksumMismatch);
  }
}

}  // namespace
