#include <gtest/gtest.h>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ipc/reservation.hpp"
#include "ipc/shm_lifecycle.hpp"
#include "salias/salias.hpp"

namespace {
using namespace std::chrono_literals;
using salias::Error;
using salias::Mode;
using salias::Profile;
namespace detail = salias::channel::hybrid_detail;

struct Tick {
    std::uint64_t id;
    std::uint64_t checksum;
    bool operator==(const Tick&) const = default;
};
using Quote = salias::Schema<Tick, 0x54534543, 1>;
Tick tick(std::uint64_t id) { return {id, ~id}; }

std::string name() {
    static std::atomic<unsigned> serial{0};
    return "recovery-" + std::to_string(::getpid()) + "-" + std::to_string(++serial);
}

template <class Ch>
struct Instance {
    salias::Config cfg;
    Instance(Profile profile, unsigned writers = 1, unsigned readers = 1)
        : cfg{.name = name(), .capacity = 16384, .num_producers = writers, .num_consumers = readers,
        .profile = profile, .shm_options = {.lifetime = salias::ShmLifetime::Persistent}} {}
    ~Instance() { (void)Ch::unlink(cfg.name); }
};

// Run real API calls in a different address space. The child stops at an
// explicit point inside the transaction. Always kill and reap on test failure.
class WriterProcess {
public:
    template <class F>
    explicit WriterProcess(F body) : pid_(::fork()) {
        if (pid_ == 0) {
            ::alarm(5);
            body();
            ::_exit(11);  // The expected checkpoint was never reached.
        }
    }
    WriterProcess(const WriterProcess&) = delete;
    WriterProcess& operator=(const WriterProcess&) = delete;
    ~WriterProcess() { if (pid_ > 0) kill_and_reap(); }

    static void checkpoint() noexcept { ::raise(SIGSTOP); }
    bool next_checkpoint() { return pid_ > 0 && ::kill(pid_, SIGCONT) == 0 && stopped(); }

    bool stopped() {
        if (pid_ <= 0) return false;
        const int status = wait(WUNTRACED);
        if (status < 0 || !WIFSTOPPED(status)) {
            pid_ = -1;
            ADD_FAILURE() << "child did not reach checkpoint, status " << status;
            return false;
        }
        return WSTOPSIG(status) == SIGSTOP;
    }

    bool kill_and_reap() {
        if (pid_ <= 0 || ::kill(pid_, SIGKILL) != 0) return false;
        const auto status = wait(0);
        pid_ = -1;
        return status >= 0 && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
    }

private:
    int wait(int options) const {
        int status = 0;
        while (::waitpid(pid_, &status, options) < 0) {
            if (errno != EINTR) return -1;
        }
        return status;
    }
    pid_t pid_;
};

class PersistentRecovery : public ::testing::TestWithParam<Profile> {};

TEST(PersistentLatest, OriginalReadOnlySubscriberSurvivesCreatorKilledWhileFillingRawMessage) {
    using Ch = salias::LatestChannel<salias::LatestTopology::Spmc, salias::RawPayloadSchema, 16384>;
    Instance<Ch> instance(Profile::Throughput);
    auto open = [&] {
        return Ch::open_or_create(instance.cfg.name, salias::HugePage::None, instance.cfg.shm_options);
    };
    WriterProcess first([&] {
      auto pub = open().value().publisher().value();
      WriterProcess::checkpoint();
      const auto before = tick(1);
      if (!pub.send(std::as_bytes(std::span{&before, 1}))) ::_exit(2);
      (void)pub.try_publish(8192, [](std::span<std::byte> payload) noexcept {
        std::memset(payload.data(), 0xff, payload.size() / 2);
        WriterProcess::checkpoint();
        });
    });
    ASSERT_TRUE(first.stopped());
    auto reader = Ch::connect(instance.cfg.name).value().subscriber().value();
    ASSERT_TRUE(first.next_checkpoint());
    ASSERT_TRUE(first.kill_and_reap());
    auto replacement = open().value().publisher().value();
    const auto after = tick(2);
    ASSERT_TRUE(replacement.send(std::as_bytes(std::span{&after, 1})));
    Tick value{};
    auto bytes = std::as_writable_bytes(std::span{&value, 1});
    for (auto id : {1, 2}) {
        ASSERT_EQ(reader.try_recv_copy(bytes).value(), sizeof(Tick));
        EXPECT_EQ(value, tick(id));
    }
    EXPECT_FALSE(reader.try_recv_copy(bytes).value());
    EXPECT_EQ(reader.lagged_messages(), 0u);
}

template <Mode M>
void restart_at_tail(Profile profile) {
    using Ch = salias::Channel<M>;
    Instance<Ch> instance(profile);
    auto& cfg = instance.cfg;
    cfg.publication_window_messages = 1;
    // The writer is also the creator. A full one-message window could never
    // advance if recovery left a hole or charged an invisible reservation.
    WriterProcess first([&] {
      auto ch = Ch::open_or_create(cfg).value();
      auto pub = ch.publisher().value();
      WriterProcess::checkpoint();
      auto pending = pub.try_claim(4096).value();
      pending.payload().front() = std::byte{0x7e};
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(first.stopped());
    auto reader = Ch::connect(cfg.name).value();
    auto sub = reader.subscriber().value();
    ASSERT_TRUE(first.next_checkpoint());
    ASSERT_TRUE(first.kill_and_reap());

    for (unsigned restart = 0; restart < 3; ++restart) {
        WriterProcess stopped([&] {
          auto ch = Ch::open_or_create(cfg).value();
          auto pub = ch.publisher().value();
          (void)pub.try_publish(1024, [](std::span<std::byte> body) noexcept {
            std::memset(body.data(), 0xff, body.size() / 2);
            WriterProcess::checkpoint();
            });
        });
        ASSERT_TRUE(stopped.stopped());
        EXPECT_EQ(reader.publisher().error(), Error::NoPublisherSlots);
        EXPECT_FALSE(sub.try_recv());
        ASSERT_TRUE(stopped.kill_and_reap());
        auto ch = Ch::open_or_create(cfg).value();
        ASSERT_EQ(ch.connected_consumer_count(), 1u);
        auto pub = ch.publisher().value();
        ASSERT_TRUE(pub.send(tick(restart)));
        auto msg = sub.try_recv();
        ASSERT_TRUE(msg);
        EXPECT_EQ(msg->sequence, restart);
        EXPECT_EQ(msg->position, restart * 24u);
        ASSERT_EQ(msg->payload.size(), sizeof(Tick));
        const auto expected = tick(restart);
        EXPECT_EQ(std::memcmp(msg->payload.data(), &expected, sizeof(Tick)), 0);
        sub.release(*msg);
        EXPECT_FALSE(sub.try_recv());
    }
}

TEST_P(PersistentRecovery, RepeatedKillInsideWriterCallbackReusesTailWithOneMessageWindow) {
    restart_at_tail<Mode::FifoSpsc>(GetParam());
    restart_at_tail<Mode::FifoSpmc>(GetParam());
    restart_at_tail<Mode::FifoMpsc>(GetParam());
    restart_at_tail<Mode::FifoMpmc>(GetParam());
    restart_at_tail<Mode::OrderedMpsc>(GetParam());
    restart_at_tail<Mode::OrderedMpmc>(GetParam());
}

TEST_P(PersistentRecovery, IndependentPublisherRestartWhileOriginalLocalAndUdpReadersStayAttached) {
    using Both = salias::Channel<Mode::FifoSpsc, Quote, salias::Transport::Both>;
    using Ipc = salias::Channel<Mode::FifoSpsc, Quote>;
    using Udp = salias::Channel<Mode::FifoSpsc, Quote, salias::Transport::Udp>;
    Instance<Both> instance(GetParam());
    salias::BothConfig cfg;
    cfg.shm = instance.cfg;
    cfg.drive_mode = salias::BothDriveMode::Inline;
    cfg.udp.channel_id = 6042;
    auto rx = Udp::create(cfg.udp).value();
    auto remote = rx.subscriber().value();
    cfg.udp.peer = rx.local_endpoint();
    auto bridge = Both::create(cfg).value();
    auto local = Ipc::connect(cfg.shm.name).value().subscriber().value();
    ASSERT_TRUE(remote.wait_ready(1s));
    WriterProcess interrupted([&] {
      auto pub = Ipc::connect(cfg.shm.name).value().publisher().value();
      if (!pub.send(tick(1))) ::_exit(2);
      auto pending = pub.try_claim().value();
      std::memset(pending.payload().data(), 0xff, pending.payload().size());
      if (!pub.send(tick(3))) ::_exit(3);
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(interrupted.stopped());
    ASSERT_TRUE(interrupted.kill_and_reap());
    WriterProcess restarted([&] {
      auto pub = Ipc::connect(cfg.shm.name).value().publisher().value();
      if (!pub.send(tick(4))) ::_exit(2);
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(restarted.stopped());
    for (unsigned id : {1, 3, 4}) {
        EXPECT_EQ(local.try_recv_copy().value(), tick(id));
        const auto limit = std::chrono::steady_clock::now() + 2s;
        std::optional<Tick> got;
        while (!got && std::chrono::steady_clock::now() < limit) {
            (void)bridge.progress();
            got = remote.try_recv_copy().value();
        }
        ASSERT_EQ(got, tick(id));
    }
    EXPECT_FALSE(local.try_recv_copy().value());
    EXPECT_EQ(bridge.forwarded_messages(), 3u);
    EXPECT_EQ(bridge.dropped_remote_messages(), 0u);
    ASSERT_TRUE(restarted.kill_and_reap());
}

TEST_P(PersistentRecovery, WrappedOutOfOrderCommitBatchAndUnfinishedTailKeepOriginalSubscriber) {
    using Ch = salias::Channel<Mode::FifoSpsc>;
    Instance<Ch> instance(GetParam());
    auto& cfg = instance.cfg;
    cfg.publication_window_messages = 6;
    auto ch = Ch::create(cfg).value();
    auto sub = ch.subscriber().value();
    {
        auto pub = ch.publisher().value();
        // Start the next frame eight bytes before the physical wrap.
        std::vector<std::byte> filler(cfg.capacity - 16, std::byte{0xff});
        ASSERT_TRUE(pub.send(filler));
        auto msg = sub.try_recv();
        ASSERT_TRUE(msg);
        sub.release(*msg);
    }
    WriterProcess interrupted([&] {
      auto pub = Ch::connect(cfg.name).value().publisher().value();
      auto hole = pub.try_claim_for(51, 1s).value();
      std::memset(hole.payload().data(), 0xff, hole.payload().size());
      auto next = pub.try_claim(0).value();
      auto later = pub.try_claim(sizeof(Tick)).value();
      const auto value = tick(7);
      std::memcpy(later.payload().data(), &value, sizeof(value));
      if (!pub.commit(std::move(later))) ::_exit(2);
      const auto body = std::as_bytes(std::span{&value, 1});
      const std::array batch{body, body};
      if (pub.send_batch(batch).value() != 2) ::_exit(3);
      auto tail = pub.try_claim(19).value();
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(interrupted.stopped());
    ASSERT_FALSE(sub.try_recv());
    ASSERT_TRUE(interrupted.kill_and_reap());
    auto pub = Ch::open_or_create(cfg).value().publisher().value();
    ASSERT_TRUE(pub.send(tick(8)));
    EXPECT_EQ(pub.send(tick(9)).error(), Error::BackPressured);
    std::vector<std::uint64_t> sequences;
    sequences.reserve(4);
    const auto received = sub.poll<2, 8>([&](const salias::Message& msg) noexcept {
      sequences.push_back(msg.sequence);
      const auto expected = tick(msg.sequence == 6 ? 8 : 7);
      EXPECT_EQ(msg.payload.size(), sizeof(expected));
      if (msg.payload.size() == sizeof(expected)) {
        EXPECT_EQ(std::memcmp(msg.payload.data(), &expected, sizeof(expected)), 0);
        }
    });
    EXPECT_EQ(received, 4u);
    EXPECT_EQ(sequences, (std::vector<std::uint64_t>{3, 4, 5, 6}));
    EXPECT_EQ(sub.expired_messages(), 0u);
    ASSERT_TRUE(pub.send(tick(9)));
    EXPECT_EQ(sub.try_recv_copy<Tick>().value(), tick(9));
    EXPECT_FALSE(sub.try_recv());
}

TEST_P(PersistentRecovery, LateReaderAtReservationTailAndSlowReaderBothResume) {
    using Ch = salias::Channel<Mode::FifoSpmc, Quote>;
    Instance<Ch> instance(GetParam(), 1, 2);
    const auto& cfg = instance.cfg;
    auto ch = Ch::create(cfg).value();
    auto slow = ch.subscriber().value();
    WriterProcess first([&] {
      auto pub = Ch::connect(cfg.name).value().publisher().value();
      if (!pub.send(tick(1))) ::_exit(2);
      auto pending = pub.try_claim_for(0ns).value();
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(first.stopped());
    auto late = Ch::connect(cfg.name).value().subscriber().value();
    EXPECT_FALSE(late.try_recv_copy().value());
    ASSERT_TRUE(first.kill_and_reap());
    auto pub = Ch::open_or_create(cfg).value().publisher().value();
    ASSERT_TRUE(pub.send(tick(3)));
    EXPECT_EQ(late.try_recv_copy().value(), tick(3));
    EXPECT_EQ(slow.try_recv_copy().value(), tick(1));
    EXPECT_EQ(slow.try_recv_copy().value(), tick(3));
    EXPECT_EQ(slow.expired_messages(), 0u);
    EXPECT_FALSE(slow.try_recv_copy().value());
}

TEST_P(PersistentRecovery, FifoRestartReusesOnlyItsOwnTailWhileAnotherWriterKeepsSending) {
    using Ch = salias::Channel<Mode::FifoMpmc>;
    Instance<Ch> instance(GetParam(), 2, 2);
    instance.cfg.publication_window_messages = 2;
    auto ch = Ch::create(instance.cfg).value();
    auto fast = ch.subscriber().value();
    auto slow = ch.subscriber().value();
    auto healthy = ch.publisher().value();
    WriterProcess other([&] {
      auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
      if (!pub.send(tick(10))) ::_exit(2);
      auto pending = pub.try_claim(512).value();
      std::memset(pending.payload().data(), 0xff, 256);
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(other.stopped());
    ASSERT_EQ(fast.try_recv_copy<Tick>().value(), tick(10));
    ASSERT_TRUE(healthy.send(tick(20)));
    ASSERT_EQ(fast.try_recv_copy<Tick>().value(), tick(20));
    ASSERT_TRUE(other.kill_and_reap());
    ASSERT_TRUE(healthy.send(tick(21)));
    ASSERT_EQ(fast.try_recv_copy<Tick>().value(), tick(21));

    // The slow reader has acknowledged nothing. Each lane has its own two-frame budget.
    auto restarted = Ch::open_or_create(instance.cfg).value().publisher().value();
    ASSERT_TRUE(restarted.send(tick(11)));
    EXPECT_EQ(healthy.send(tick(22)).error(), Error::BackPressured);
    EXPECT_EQ(restarted.send(tick(12)).error(), Error::BackPressured);
    auto replacement = fast.try_recv();
    ASSERT_TRUE(replacement);
    EXPECT_EQ(replacement->producer_id, 1u);
    EXPECT_EQ(replacement->position, 24u);
    EXPECT_EQ(replacement->sequence, 1u);
    fast.release(*replacement);
    std::array<unsigned, 2> next{20, 10};
    for (unsigned i = 0; i < 4; ++i) {
        auto msg = slow.try_recv();
        ASSERT_TRUE(msg);
        ASSERT_LT(msg->producer_id, next.size());
        const auto expected = tick(next[msg->producer_id]++);
        ASSERT_EQ(msg->payload.size(), sizeof(Tick));
        EXPECT_EQ(std::memcmp(msg->payload.data(), &expected, sizeof(Tick)), 0);
        slow.release(*msg);
    }
    EXPECT_EQ(next, (std::array<unsigned, 2>{22, 12}));
    EXPECT_FALSE(slow.try_recv());
    ASSERT_TRUE(restarted.send(tick(12)));
    EXPECT_EQ(fast.try_recv_copy<Tick>().value(), tick(12));
    EXPECT_EQ(slow.try_recv_copy<Tick>().value(), tick(12));
}

TEST_P(PersistentRecovery, OrderedKeepsOtherWriterAndBothReadersAcrossKilledWriter) {
    using Ch = salias::Channel<Mode::OrderedMpmc, Quote>;
    Instance<Ch> instance(GetParam(), 2, 2);
    const auto& cfg = instance.cfg;
    auto ch = Ch::create(cfg).value();
    auto reader = ch.subscriber().value();
    auto slow = ch.subscriber().value();
    auto healthy = ch.publisher().value();
    ASSERT_TRUE(healthy.send(tick(1)));
    WriterProcess other([&] {
      auto pub = Ch::connect(cfg.name).value().publisher().value();
      auto hole = pub.try_claim().value();
      if (!pub.send(tick(3))) ::_exit(2);
      auto tail = pub.try_claim_for(0ns).value();
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(other.stopped());
    ASSERT_TRUE(healthy.send(tick(5)));
    EXPECT_EQ(reader.try_recv_copy().value(), tick(1));
    EXPECT_FALSE(reader.try_recv_copy().value());
    EXPECT_EQ(ch.publisher().error(), Error::NoPublisherSlots);
    ASSERT_TRUE(other.kill_and_reap());
    auto restarted = Ch::open_or_create(cfg).value().publisher().value();
    ASSERT_TRUE(restarted.send(tick(6)));
    ASSERT_TRUE(healthy.send(tick(7)));
    for (auto i : {3, 5, 6, 7}) EXPECT_EQ(reader.try_recv_copy().value(), tick(i));
    std::array<Tick, 5> actual{};
    std::size_t count = 0;
    EXPECT_EQ((slow.poll<2, 8>([&](const Tick& value) noexcept {
      if (count < actual.size()) actual[count++] = value;
    })), 5u);
    EXPECT_EQ(actual, (std::array{tick(1), tick(3), tick(5), tick(6), tick(7)}));
    EXPECT_EQ(slow.expired_messages(), 0u);
    EXPECT_FALSE(reader.try_recv_copy().value());
}

TEST_P(PersistentRecovery, BlockedReaderWakesOnTakeoverWithoutAnotherSend) {
    using Ch = salias::Channel<Mode::FifoSpsc, Quote>;
    Instance<Ch> instance(GetParam());
    auto ch = Ch::create(instance.cfg).value();
    auto sub = ch.subscriber().value();
    WriterProcess child([&] {
      auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
      auto pending = pub.try_claim().value();
      if (!pub.send(tick(99))) ::_exit(2);
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(child.stopped());
    std::atomic<bool> done{};
    std::thread waiting([&] {
      auto result = sub.recv_copy();
      EXPECT_TRUE(result && *result == tick(99));
      done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(20ms);
    EXPECT_FALSE(done.load());
    EXPECT_TRUE(child.kill_and_reap());
    auto pub = ch.publisher();
    EXPECT_TRUE(pub);
    const auto until = std::chrono::steady_clock::now() + 1s;
    while (!done.load() && std::chrono::steady_clock::now() < until) std::this_thread::yield();
    EXPECT_TRUE(done.load());
    if (!done.load()) (void)Ch::unlink(instance.cfg.name);
    waiting.join();
}

TEST_P(PersistentRecovery, OrderedUnblocksWithoutRestartButNeverStealsFromStoppedProcess) {
    using Ch = salias::Channel<Mode::OrderedMpsc, Quote>;
    for (bool blocking : {false, true}) {
        Instance<Ch> instance(GetParam(), 2);
        auto ch = Ch::create(instance.cfg).value();
        auto sub = ch.subscriber().value();
        auto healthy = ch.publisher().value();
        WriterProcess stalled([&] {
          auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
          auto pending = pub.try_claim().value();
          WriterProcess::checkpoint();
        });
        ASSERT_TRUE(stalled.stopped());
        ASSERT_TRUE(healthy.send(tick(42)));
        std::atomic<bool> done{};
        std::thread reader([&] {
          if (blocking) {
            auto result = sub.recv_copy();
            EXPECT_TRUE(result && *result == tick(42));
            } else {
            std::optional<Tick> got;
            while (!got && sub.alive()) {
              sub.poll([&](const Tick& msg) noexcept { got = msg; });
                }
            EXPECT_EQ(got, tick(42));
            }
          done.store(true, std::memory_order_release);
        });
        std::this_thread::sleep_for(65ms);
        EXPECT_FALSE(done.load());
        EXPECT_TRUE(stalled.kill_and_reap());
        const auto until = std::chrono::steady_clock::now() + 2s;
        while (!done.load() && std::chrono::steady_clock::now() < until) std::this_thread::yield();
        EXPECT_TRUE(done.load());
        if (!done.load()) (void)Ch::unlink(instance.cfg.name);
        reader.join();
        EXPECT_TRUE(sub.alive());
        EXPECT_TRUE(ch.publisher());
    }
}

TEST_P(PersistentRecovery, OrderedConcurrentTakeoverRecoversTwoWritersAndRetainsCommittedMessages) {
    using Ch = salias::Channel<Mode::OrderedMpsc>;
    Instance<Ch> instance(GetParam(), 3);
    auto ch = Ch::create(instance.cfg).value();
    auto sub = ch.subscriber().value();
    auto healthy = ch.publisher().value();
    WriterProcess first([&] {
      auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
      auto hole = pub.try_claim(0).value();
      if (!pub.send(tick(1))) ::_exit(2);
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(first.stopped());
    WriterProcess second([&] {
      auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
      auto hole = pub.try_claim_for(12, 0ns).value();
      if (!pub.send(tick(3))) ::_exit(2);
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(second.stopped());
    ASSERT_TRUE(healthy.send(tick(4)));
    ASSERT_TRUE(first.kill_and_reap());
    ASSERT_TRUE(second.kill_and_reap());
    // Keep both winners alive until all contenders have finished.
    std::array<std::optional<salias::Publisher<Mode::OrderedMpsc>>, 6> held;
    std::array<std::thread, 6> contenders;
    for (unsigned i = 0; i < held.size(); ++i) {
        contenders[i] = std::thread([&, i] {
          auto opened = Ch::open_or_create(instance.cfg);
          ASSERT_TRUE(opened);
          auto pub = opened->publisher();
          if (pub) held[i].emplace(std::move(*pub));
          else EXPECT_EQ(pub.error(), Error::NoPublisherSlots);
        });
    }
    for (auto& worker : contenders) worker.join();
    unsigned next = 5;
    for (auto& pub : held) {
        if (pub) {
            ASSERT_TRUE(pub->send(tick(next++)));
        }
    }
    ASSERT_EQ(next, 7u);
    for (unsigned seq : {1, 3, 4, 5, 6}) {
        auto msg = sub.try_recv();
        ASSERT_TRUE(msg);
        EXPECT_EQ(msg->sequence, seq);
        const auto expected = tick(seq);
        ASSERT_EQ(msg->payload.size(), sizeof(Tick));
        EXPECT_EQ(std::memcmp(msg->payload.data(), &expected, sizeof(Tick)), 0);
        sub.release(*msg);
    }
    EXPECT_FALSE(sub.try_recv());
    EXPECT_EQ(sub.expired_messages(), 0u);
}

TEST_P(PersistentRecovery, KillingTheRecoveryProcessKeepsTheOriginalReaderAndGateUsable) {
    using Ch = salias::Channel<Mode::FifoSpsc>;
    Instance<Ch> instance(GetParam());
    auto ch = Ch::create(instance.cfg).value();
    auto sub = ch.subscriber().value();
    WriterProcess first([&] {
      auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
      auto hole = pub.try_claim(50).value();
      if (!pub.send(tick(2))) ::_exit(2);
      auto tail = pub.try_claim(100).value();
      WriterProcess::checkpoint();
    });
    ASSERT_TRUE(first.stopped());
    ASSERT_TRUE(first.kill_and_reap());
    WriterProcess takeover([&] {
      salias::shm_detail::set_fault_hook_for_testing([](salias::shm_detail::FaultPoint point) noexcept {
        if (point == salias::shm_detail::FaultPoint::BeforeRecoveredTailPublish) {
          WriterProcess::checkpoint();
            }
        });
      auto pub = Ch::open_or_create(instance.cfg).value().publisher();
      (void)pub;
    });
    ASSERT_TRUE(takeover.stopped());
    ASSERT_TRUE(takeover.kill_and_reap());
    auto pub = Ch::open_or_create(instance.cfg).value().publisher().value();
    ASSERT_TRUE(pub.send(tick(3)));
    for (unsigned seq : {1, 2}) {
        auto msg = sub.try_recv();
        ASSERT_TRUE(msg);
        EXPECT_EQ(msg->sequence, seq);
        auto value = tick(seq + 1);
        ASSERT_EQ(msg->payload.size(), sizeof(value));
        EXPECT_EQ(std::memcmp(msg->payload.data(), &value, sizeof(value)), 0);
        sub.release(*msg);
    }
    EXPECT_FALSE(sub.try_recv());
}

TEST_P(PersistentRecovery, SurvivingWriterCanResumeIfTakeoverDiesHoldingTheRegistrationGate) {
    using Ch = salias::Channel<Mode::FifoMpsc>;
    for (bool batch : {false, true}) {
        Instance<Ch> instance(GetParam(), 2);
        auto ch = Ch::create(instance.cfg).value();
        auto reader = ch.subscriber().value();
        auto healthy = ch.publisher().value();
        WriterProcess first([&] {
          auto pub = Ch::connect(instance.cfg.name).value().publisher().value();
          auto hole = pub.try_claim(10).value();
          if (!pub.send(tick(1))) ::_exit(2);
          WriterProcess::checkpoint();
        });
        ASSERT_TRUE(first.stopped());
        ASSERT_TRUE(first.kill_and_reap());
        WriterProcess takeover([&] {
          salias::shm_detail::set_fault_hook_for_testing([](salias::shm_detail::FaultPoint p) noexcept {
            if (p == salias::shm_detail::FaultPoint::BeforeRecoveredTailPublish) {
              WriterProcess::checkpoint();
                }
            });
          (void)Ch::connect(instance.cfg.name).value().publisher();
        });
        ASSERT_TRUE(takeover.stopped());
        const auto value = tick(2);
        const auto bytes = std::as_bytes(std::span{&value, 1});
        const std::array payloads{bytes, bytes};
        auto send = [&] {
            if (!batch) return bool(healthy.send(value));
            return healthy.send_batch(payloads).value_or(0) == 2;
        };
        // A live but descheduled gate owner must retain exclusive access.
        for (int i = 0; i < 3; ++i) {
            std::this_thread::sleep_for(5ms);
            ASSERT_FALSE(send());
        }
        ASSERT_TRUE(takeover.kill_and_reap());
        // No registration, reader activity or third restart to clear the stale gate.
        const auto deadline = std::chrono::steady_clock::now() + 500ms;
        while (!send()) {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline);
            std::this_thread::yield();
        }
        ASSERT_TRUE(ch.publisher());
        unsigned ones = 0, twos = 0;
        while (auto msg = reader.try_recv_copy<Tick>().value()) {
            if (*msg == tick(1)) ++ones;
            else if (*msg == value) ++twos;
            else FAIL() << "unexpected record";
        }
        EXPECT_EQ(ones, 1u);
        EXPECT_EQ(twos, batch ? 2u : 1u);
    }
}

TEST_P(PersistentRecovery, ConcurrentOrderedSendAndBatchSurviveUnscheduledKills) {
    using Ch = salias::Channel<Mode::OrderedMpsc>;
    Instance<Ch> instance(GetParam(), 2);
    auto ch = Ch::create(instance.cfg).value();
    auto sub = ch.subscriber().value();
    auto healthy = ch.publisher().value();
    std::optional<std::uint64_t> previous;
    std::uint64_t healthy_count = 0;
    for (unsigned round = 0; round < 6; ++round) {
        SCOPED_TRACE(round);
        WriterProcess other([&] {
          auto pub = Ch::open_or_create(instance.cfg).value().publisher().value();
          std::uint64_t seq = 0;
          for (;;) {
            const Tick values[]{tick(seq), tick(seq + 1), tick(seq + 2)};
            const std::array batch{std::as_bytes(std::span{&values[0], 1}),
                                   std::as_bytes(std::span{&values[1], 1}),
                                   std::as_bytes(std::span{&values[2], 1})};
            auto result = pub.send_batch(batch);
            if (result) seq += *result;
            else if (result.error() != Error::BackPressured) ::_exit(3);
            }
        });
        std::uint64_t from_child = 0;
        std::uint64_t sent = healthy_count;
        bool valid = true;
        auto consume = [&](const salias::Message& msg) noexcept {
            if (msg.payload.size() != sizeof(Tick)) {
                valid = false;
                return;
            }
            Tick value{};
            std::memcpy(&value, msg.payload.data(), sizeof(value));
            valid &= !previous || msg.sequence > *previous;
            previous = msg.sequence;
            const auto expected = msg.producer_id ? from_child++ : healthy_count++;
            valid &= value == tick(expected);
        };
        const auto end = std::chrono::steady_clock::now() + 2s;
        while (from_child < 2048 && valid && std::chrono::steady_clock::now() < end) {
            if (healthy.send(tick(sent))) ++sent;
            sub.poll(consume);
        }
        ASSERT_GE(from_child, 2048u);
        // No checkpoint here. The kernel chooses where to interrupt the batch.
        ASSERT_TRUE(other.kill_and_reap());
        auto replacement = ch.publisher();
        ASSERT_TRUE(replacement);
        while (sub.poll(consume)) {}
        ASSERT_TRUE(valid);
        ASSERT_EQ(healthy_count, sent);
        ASSERT_TRUE(healthy.send(tick(sent)));
        ASSERT_EQ(sub.poll(consume), 1u);
        ASSERT_EQ(healthy_count, sent + 1);
        ASSERT_TRUE(valid);
    }
}

// Exercise the exact allocator, publication and recovery boundaries without
// putting conditional test hooks in the production send loop.
TEST_P(PersistentRecovery, AbandonedOrderedBatchAndInterruptedRepairAreIdempotent) {
    auto mapping = salias::platform::Mapping::create({.size = 16384}).value();
    auto ring = salias::ring::MagicRing::create(std::move(mapping)).value();
    constexpr auto lane = 15u;
    constexpr auto offset = 16376u;
    constexpr auto mask = (std::uint64_t{1} << 48) - 1;
    std::uint64_t global = (mask << 16) | 3u;
    std::uint64_t published = offset;
    std::uint64_t hint = 0;
    detail::ReservationLog log{};
    log.prepare(0, {offset, 17});
    auto repair = [&] {
        return detail::repair_reservations(ring, log, lane, &global, published, offset, 8192,
                                           GetParam() == Profile::LowLatency, 0);
    };
    // Death while preparing the inactive bank has no effect on the selected one.
    log.prepare(1, {offset + 256, 19});
    ASSERT_TRUE(repair());
    EXPECT_EQ(log.read(&global, lane).messages, 17u);
    const auto flags = detail::ReservationLog::kPendingBatch | salias::frame::FLAG_HAS_EXPIRY;
    const auto seq = log.reserve(&global, lane, 1, {offset + 3 * 32, 20},
                                 detail::header_at(ring, offset), 16, 3, flags, hint);
    EXPECT_EQ(seq, mask);
    EXPECT_EQ(global >> 16, 2u);
    EXPECT_EQ(global & 0xffff, 0x8003u);
    // A torn batch may have a valid-looking second header and arbitrary payload.
    std::memset(ring.slice_mut(offset + 8, 88).data(), 0xff, 88);
    detail::store_header_plain(ring, offset + 32, 16, detail::meta_for_sequence(seq + 1, true));
    // A previous repair was interrupted before publishing the first header.
    detail::store_header_plain(ring, offset + 64, 16, detail::meta_for_sequence(seq + 2, true) |
                               salias::frame::FLAG_PADDING | salias::frame::FLAG_HAS_EXPIRY);
    ASSERT_TRUE(repair());
    EXPECT_EQ(published, offset + 96u);
    for (int i = 0; i < 3; ++i) {
        const auto word = detail::load_header_plain(ring, offset + i * 32);
        const auto expected = detail::meta_for_sequence(seq + i, true) |
                              salias::frame::FLAG_PADDING | salias::frame::FLAG_HAS_EXPIRY;
        EXPECT_EQ(word, detail::pack_header(16, expected));
    }
    published = offset;  // A second crash after all padding, before the tail store.
    ASSERT_TRUE(repair());
    EXPECT_EQ(published, offset + 96u);
    // A replacement writer needs the complete CAS operand, including other lanes' bits.
    const auto resumed = log.snapshot(&global, lane);
    EXPECT_EQ(resumed.selector, global);
    EXPECT_EQ(resumed.bank, 1u);
    EXPECT_EQ(resumed.cursor.position, published);
    EXPECT_EQ(resumed.cursor.messages, 20u);
}

TEST_P(PersistentRecovery, RecoversCommittedHeaderAheadOfTailAndRejectsBrokenMetadata) {
    auto mapping = salias::platform::Mapping::create({.size = 16384}).value();
    auto ring = salias::ring::MagicRing::create(std::move(mapping)).value();
    detail::ReservationLog log{};
    std::uint64_t published = 0;
    std::uint64_t hint = 0;
    auto repair = [&] {
        return detail::repair_reservations(ring, log, 0, nullptr, published, 0, 4096,
                                           GetParam() == Profile::LowLatency, sizeof(Tick));
    };
    log.reserve(nullptr, 0, 1, {24, 1}, detail::header_at(ring, 0), sizeof(Tick), 1, 0, hint);
    const auto value = tick(1234);
    std::memcpy(ring.slice_mut(8, sizeof(Tick)).data(), &value, sizeof(Tick));
    const auto header = detail::pack_header(sizeof(Tick), detail::meta_for_sequence(0, true));
    detail::AtomicHeader(*detail::header_at(ring, 0)).store(header, std::memory_order_release);
    ASSERT_TRUE(repair());
    EXPECT_EQ(published, 24u);
    EXPECT_EQ(detail::load_header_plain(ring, 0), header);
    EXPECT_EQ(std::memcmp(ring.slice(8, sizeof(Tick)).data(), &value, sizeof(Tick)), 0);
    log.reserve(nullptr, 0, 0, {48, 2}, detail::header_at(ring, 24), sizeof(Tick), 1, 0, hint);
    detail::store_header_plain(ring, 24, UINT32_MAX, detail::meta_for_sequence(1, false));
    EXPECT_FALSE(repair());
    EXPECT_EQ(published, 24u);
    EXPECT_EQ(log.read(nullptr, 0).position, 48u);
}

INSTANTIATE_TEST_SUITE_P(BothProfiles, PersistentRecovery,
                         ::testing::Values(Profile::Throughput, Profile::LowLatency));
}  // namespace
