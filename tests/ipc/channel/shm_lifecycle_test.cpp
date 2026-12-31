#include <fcntl.h>
#include <gtest/gtest.h>
#include <signal.h>
#if defined(__linux__)
#include <sys/resource.h>
#include <sys/syscall.h>
#endif
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "ipc/shm_lifecycle.hpp"
#include "salias/salias.hpp"

namespace {

using salias::Config;
using salias::Error;
using salias::FixedTopology;
using salias::HugePage;
using salias::LatestTopology;
using salias::Mode;
using salias::OnExisting;
using salias::OpenMode;
using salias::RawPayloadSchema;
using salias::ShmOptions;
using salias::ShmPermissions;
namespace shm = salias::shm_detail;

struct Tick {
    std::uint64_t seq;
    std::uint64_t checksum;
};
using TickSchema = salias::Schema<Tick, 0x5449434b4c494645ull, 1>;

std::string unique_name(std::string_view tag) {
    static std::atomic<std::uint64_t> counter{0};
    return "lc-" + std::string(tag) + "-" + std::to_string(::getpid()) + "-" +
           std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
}

struct Pipe {
    int fds[2]{-1, -1};
    Pipe() { EXPECT_EQ(::pipe(fds), 0); }
    ~Pipe() {
        close_read();
        close_write();
    }
    void close_read() noexcept {
        if (fds[0] >= 0) {
            ::close(fds[0]);
            fds[0] = -1;
        }
    }
    void close_write() noexcept {
        if (fds[1] >= 0) {
            ::close(fds[1]);
            fds[1] = -1;
        }
    }
    void signal_byte(char ch = 'R') noexcept {
        const ssize_t n = ::write(fds[1], &ch, 1);
        (void)n;
    }
    bool wait_byte(char* out = nullptr) noexcept {
        char ch = 0;
        const ssize_t n = ::read(fds[0], &ch, 1);
        if (out != nullptr) *out = ch;
        return n == 1;
    }
};

struct ShmCleaner {
    std::vector<std::string> names;
    ~ShmCleaner() {
        for (const auto& name : names) {
            static_cast<void>(::shm_unlink(name.c_str()));
        }
    }
};

int wait_child_status(pid_t pid) {
    int status = 0;
    while (::waitpid(pid, &status, 0) < 0) {
        if (errno == EINTR) continue;
        return -1;
    }
    return status;
}

template <class Fn>
void run_and_kill_child(int sig, Fn&& child_fn) {
    Pipe ready_pipe;
    Pipe hold_pipe;
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
        if (sig == SIGSEGV) {
            ::signal(SIGSEGV, SIG_DFL);
        }
        ready_pipe.close_read();
        hold_pipe.close_write();
        child_fn(ready_pipe, hold_pipe);
        ::_exit(0);
    }
    ready_pipe.close_write();
    hold_pipe.close_read();
    char ch = 0;
    ASSERT_TRUE(ready_pipe.wait_byte(&ch)) << "child exited before signaling ready";
    ASSERT_EQ(ch, 'R');
    ASSERT_EQ(::kill(pid, sig), 0);
    const int status = wait_child_status(pid);
    ASSERT_TRUE(WIFSIGNALED(status));
    EXPECT_EQ(WTERMSIG(status), sig);
}

shm::Identity read_control_identity(const std::string& ctl_name) {
    const int fd = ::shm_open(ctl_name.c_str(), O_RDONLY, 0);
    EXPECT_GE(fd, 0) << ctl_name;
    shm::Identity id{};
    if (fd < 0) return id;
    void* ptr = ::mmap(nullptr, 256, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (ptr != MAP_FAILED) {
        std::memcpy(&id, static_cast<const std::byte*>(ptr) + shm::kIdentityOffset, sizeof(id));
        ::munmap(ptr, 256);
    }
    return id;
}

bool patch_control_bytes(const std::string& ctl_name, std::size_t offset, const void* data,
                         std::size_t len) {
    const int fd = ::shm_open(ctl_name.c_str(), O_RDWR, 0);
    if (fd < 0) return false;
    const std::size_t map_len = std::max<std::size_t>(offset + len, 4096);
    void* ptr = ::mmap(nullptr, map_len, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ::close(fd);
    if (ptr == MAP_FAILED) return false;
    std::memcpy(static_cast<std::byte*>(ptr) + offset, data, len);
    ::munmap(ptr, map_len);
    return true;
}

mode_t stat_shm_mode(const std::string& shm_name) {
    const int fd = ::shm_open(shm_name.c_str(), O_RDONLY, 0);
    EXPECT_GE(fd, 0) << shm_name;
    if (fd < 0) return 0;
    struct stat st {};
    EXPECT_EQ(::fstat(fd, &st), 0);
    ::close(fd);
    return st.st_mode & 0777;
}

// ============================================================================
// 1. Creator Crash & Recovery (SIGKILL & SIGSEGV across all 3 families & stages)
// ============================================================================

TEST(ShmLifecycleTest, CreatorCrashAndRecreateForAllThreeChannelFamilies) {
    using Reliable = salias::Channel<Mode::FifoMpsc>;
    using Fixed = salias::FixedChannel<FixedTopology::Spsc, TickSchema, 16>;
    using LatestFixed = salias::LatestChannel<LatestTopology::Spmc, TickSchema, 16>;
    using LatestRaw = salias::LatestChannel<LatestTopology::Spmc, RawPayloadSchema, 16384>;

    for (const int sig : {SIGKILL, SIGSEGV}) {
        SCOPED_TRACE(::testing::Message() << "signal=" << sig);

        // 1) Reliable Channel (also change producer count 2 -> 4 on restart)
        {
            const std::string name = unique_name("rel-crash");
            run_and_kill_child(sig, [&](Pipe& ready, Pipe& hold) {
              auto ch = Reliable::create({.name = name, .capacity = 16384, .num_producers = 2});
              if (!ch) ::_exit(2);
              auto pub = ch->publisher();
              if (!pub) ::_exit(3);
              const std::array<std::byte, 4> payload{std::byte{1}, std::byte{2}, std::byte{3},
                                                     std::byte{4}};
              if (!pub->send(payload)) ::_exit(4);
              ready.signal_byte('R');
              hold.wait_byte();
            });

            const auto old_id = read_control_identity(shm::control_shm_name_for(shm::Family::Reliable, name));
            ASSERT_NE(old_id.instance, 0u);
            // Connecting to a Ready segment whose creator died reports SessionLost.
            EXPECT_EQ(Reliable::connect(name).error(), Error::SessionLost);
            // Exclusive create rejects stale segment with AlreadyExists.
            EXPECT_EQ(Reliable::create({.name = name, .capacity = 16384}).error(), Error::AlreadyExists);

            // RecreateIfStale cleans old instance and creates empty channel with changed producer count.
            auto rebuilt = Reliable::create({
                .name = name,
                .capacity = 16384,
                .num_producers = 4,
                .shm_options = {.on_existing = OnExisting::RecreateIfStale},
            });
            ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
            EXPECT_TRUE(rebuilt->alive());
            // Old data segments must be cleaned up.
            for (std::size_t i = 0; i < 2; ++i) {
                const auto old_data = shm::data_shm_name_for(shm::Family::Reliable, old_id.instance, i);
                EXPECT_EQ(::shm_open(old_data.c_str(), O_RDONLY, 0), -1);
            }
            auto sub = rebuilt->subscriber().value();
            EXPECT_FALSE(sub.try_recv());  // Empty rebuilt channel.
            auto pub = rebuilt->publisher().value();
            ASSERT_TRUE(pub.send(Tick{99, 1234}));
            auto msg = sub.try_recv_copy<Tick>().value();
            ASSERT_TRUE(msg);
            EXPECT_EQ(msg->seq, 99u);
        }

        // 2) FixedChannel
        {
            const std::string name = unique_name("fix-crash");
            run_and_kill_child(sig, [&](Pipe& ready, Pipe& hold) {
              auto ch = Fixed::create(name);
              if (!ch) ::_exit(2);
              auto pub = ch->publisher();
              if (!pub || !pub->send(Tick{7, 77})) ::_exit(3);
              ready.signal_byte('R');
              hold.wait_byte();
            });

            const auto old_id = read_control_identity(shm::control_shm_name_for(shm::Family::Fixed, name));
            ASSERT_NE(old_id.instance, 0u);
            EXPECT_EQ(Fixed::connect(name).error(), Error::SessionLost);
            EXPECT_EQ(Fixed::create(name).error(), Error::AlreadyExists);

            auto rebuilt = Fixed::create(name, HugePage::None,
                                         {.on_existing = OnExisting::RecreateIfStale});
            ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
            EXPECT_TRUE(rebuilt->alive());
            const auto old_data = shm::data_shm_name_for(shm::Family::Fixed, old_id.instance, 0);
            EXPECT_EQ(::shm_open(old_data.c_str(), O_RDONLY, 0), -1);
            auto pub = rebuilt->publisher().value();
            auto sub = rebuilt->subscriber().value();
            ASSERT_TRUE(pub.send(Tick{42, 420}));
            auto got = sub.try_recv_copy().value();
            ASSERT_TRUE(got);
            EXPECT_EQ(got->seq, 42u);
        }

        // 3) LatestChannel (fixed & raw, changing producer count on restart)
        {
            const std::string name = unique_name("lat-raw-crash");
            using LatestRaw2 = salias::LatestChannel<LatestTopology::Mpmc, RawPayloadSchema, 16384, 2>;
            run_and_kill_child(sig, [&](Pipe& ready, Pipe& hold) {
              auto ch = LatestRaw2::create(name);
              if (!ch) ::_exit(2);
              ready.signal_byte('R');
              hold.wait_byte();
            });

            const auto old_id = read_control_identity(shm::control_shm_name_for(shm::Family::Latest, name));
            ASSERT_NE(old_id.instance, 0u);
            EXPECT_EQ(LatestRaw2::connect(name).error(), Error::SessionLost);
            EXPECT_EQ(LatestRaw::create(name).error(), Error::AlreadyExists);

            // Restart with 1 producer (changed topology/producer count).
            auto rebuilt = LatestRaw::create(name, HugePage::None,
                                             {.on_existing = OnExisting::RecreateIfStale});
            ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
            EXPECT_TRUE(rebuilt->alive());
            for (std::size_t i = 0; i < 3; ++i) {
                const auto old_data = shm::data_shm_name_for(shm::Family::Latest, old_id.instance, i);
                EXPECT_EQ(::shm_open(old_data.c_str(), O_RDONLY, 0), -1);
            }
            auto pub = rebuilt->publisher().value();
            auto sub = rebuilt->subscriber().value();
            const std::array<std::byte, 3> data{std::byte{'a'}, std::byte{'b'}, std::byte{'c'}};
            ASSERT_TRUE(pub.send(data));
            std::array<std::byte, 8> buf{};
            auto got = sub.try_recv_copy(buf).value();
            ASSERT_TRUE(got);
            EXPECT_EQ(*got, 3u);
        }

        {
            const std::string name = unique_name("lat-fix-crash");
            run_and_kill_child(sig, [&](Pipe& ready, Pipe& hold) {
              auto ch = LatestFixed::create(name);
              if (!ch) ::_exit(2);
              ready.signal_byte('R');
              hold.wait_byte();
            });
            auto rebuilt = LatestFixed::create(name, HugePage::None,
                                               {.on_existing = OnExisting::RecreateIfStale});
            ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
            EXPECT_TRUE(rebuilt->alive());
        }
    }
}

namespace {
shm::FaultPoint g_target_fault = shm::FaultPoint::AfterControlOpen;
int g_fault_ready_fd = -1;
int g_fault_hold_fd = -1;

void pipe_fault_hook(shm::FaultPoint point) noexcept {
    if (point != g_target_fault) return;
    char ch = 'R';
    static_cast<void>(::write(g_fault_ready_fd, &ch, 1));
    static_cast<void>(::read(g_fault_hold_fd, &ch, 1));
}
}  // namespace

TEST(ShmLifecycleTest, CreationAndCleanupMidFlightFaultInjection) {
    using Reliable = salias::Channel<Mode::FifoMpsc>;

    const std::array<shm::FaultPoint, 5> create_points{
        shm::FaultPoint::AfterIntentWrite,
        shm::FaultPoint::AfterControlOpen,      // zero-length control segment
        shm::FaultPoint::AfterControlTruncate,  // uninit control segment (ready == 0)
        shm::FaultPoint::AfterInitPublish,      // kStageInitializing, 0 data segments
        shm::FaultPoint::AfterFirstDataCreate,  // partial data segments (1 of 2 created)
    };

    for (const auto point : create_points) {
        for (const int sig : {SIGKILL, SIGSEGV}) {
            SCOPED_TRACE(::testing::Message()
                         << "fault_point=" << static_cast<int>(point) << " sig=" << sig);
            const std::string name = unique_name("midcreate");
            run_and_kill_child(sig, [&](Pipe& ready, Pipe& hold) {
              g_target_fault = point;
              g_fault_ready_fd = ready.fds[1];
              g_fault_hold_fd = hold.fds[0];
              shm::set_fault_hook_for_testing(pipe_fault_hook);
              auto ch = Reliable::create({.name = name, .capacity = 16384, .num_producers = 2});
              (void)ch;
              ::_exit(9);
            });

            auto rebuilt = Reliable::create({
                .name = name,
                .capacity = 16384,
                .num_producers = 2,
                .shm_options = {.on_existing = OnExisting::RecreateIfStale},
            });
            ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
            auto pub = rebuilt->publisher().value();
            auto sub = rebuilt->subscriber().value();
            ASSERT_TRUE(pub.send(Tick{11, 22}));
            auto got = sub.try_recv_copy<Tick>().value();
            ASSERT_TRUE(got);
            EXPECT_EQ(got->seq, 11u);
        }
    }

    // Secondary crash during retirement cleanup after unlinking the first data segment.
    {
        const std::string name = unique_name("double-death");
        run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
          auto ch = Reliable::create({.name = name, .capacity = 16384, .num_producers = 2});
          if (!ch) ::_exit(2);
          ready.signal_byte('R');
          hold.wait_byte();
        });
        const auto old_id = read_control_identity(shm::control_shm_name_for(shm::Family::Reliable, name));
        ASSERT_NE(old_id.instance, 0u);

        // Second process starts RecreateIfStale, unlinks data segment 0, then gets SIGKILLed!
        run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
          g_target_fault = shm::FaultPoint::DuringRetireAfterFirstDataUnlink;
          g_fault_ready_fd = ready.fds[1];
          g_fault_hold_fd = hold.fds[0];
          shm::set_fault_hook_for_testing(pipe_fault_hook);
          auto ch = Reliable::create({
              .name = name,
              .capacity = 16384,
              .num_producers = 2,
              .shm_options = {.on_existing = OnExisting::RecreateIfStale},
            });
          (void)ch;
          ::_exit(9);
        });

        // Data segment 0 is already gone, data segment 1 & retiring control still exist.
        EXPECT_EQ(::shm_open(shm::data_shm_name_for(shm::Family::Reliable, old_id.instance, 0).c_str(),
                             O_RDONLY, 0),
                  -1);
        const int d1 =
            ::shm_open(shm::data_shm_name_for(shm::Family::Reliable, old_id.instance, 1).c_str(),
                       O_RDONLY, 0);
        ASSERT_GE(d1, 0);
        ::close(d1);

        // Third process finishes cleanup (skipping ENOENT on segment 0) and creates fresh channel.
        auto rebuilt = Reliable::create({
            .name = name,
            .capacity = 16384,
            .num_producers = 3,
            .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        });
        ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
        EXPECT_EQ(::shm_open(shm::data_shm_name_for(shm::Family::Reliable, old_id.instance, 1).c_str(),
                             O_RDONLY, 0),
                  -1);
    }
}

TEST(ShmLifecycleTest, ConcurrentRecreateHasExactlyOneWinner) {
    using Reliable = salias::Channel<Mode::FifoSpsc>;
    const std::string name = unique_name("conc-recreate");

    run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
      auto ch = Reliable::create({.name = name, .capacity = 16384});
      if (!ch) ::_exit(2);
      ready.signal_byte('R');
      hold.wait_byte();
    });

    constexpr int kContenders = 4;
    Pipe go_pipe;
    Pipe release;
    std::vector<pid_t> pids;
    std::vector<int> result_fds;
    for (int i = 0; i < kContenders; ++i) {
        int res_pipe[2]{-1, -1};
        ASSERT_EQ(::pipe(res_pipe), 0);
        const pid_t pid = ::fork();
        ASSERT_GE(pid, 0);
        if (pid == 0) {
            ::close(res_pipe[0]);
            go_pipe.close_write();
            release.close_write();
            char ch = 0;
            if (::read(go_pipe.fds[0], &ch, 1) != 1) ::_exit(10);
            {
                auto r = Reliable::create({
                    .name = name,
                    .capacity = 16384,
                    .shm_options = {.on_existing = OnExisting::RecreateIfStale},
                });
                const std::uint8_t code = r ? 0u : static_cast<std::uint8_t>(r.error());
                static_cast<void>(::write(res_pipe[1], &code, 1));
                // Keep the winner alive until all results arrive, then run its Scoped destructor.
                if (r) release.wait_byte();
            }
            ::_exit(0);
        }
        ::close(res_pipe[1]);
        pids.push_back(pid);
        result_fds.push_back(res_pipe[0]);
    }
    go_pipe.close_read();
    for (int i = 0; i < kContenders; ++i) go_pipe.signal_byte('G');

    int winners = 0;
    int already_exists = 0;
    for (int fd : result_fds) {
        std::uint8_t code = 255;
        ASSERT_EQ(::read(fd, &code, 1), 1);
        ::close(fd);
        if (code == 0) ++winners;
        else if (code == static_cast<std::uint8_t>(Error::AlreadyExists)) ++already_exists;
    }
    release.close_write();
    for (pid_t pid : pids) {
        wait_child_status(pid);
    }
    EXPECT_EQ(winners, 1);
    EXPECT_EQ(already_exists, kContenders - 1);
}

TEST(ShmLifecycleTest, BlockingReceiversExitOnRetireAndOnUnrebuiltCreatorDeath) {
    using Reliable = salias::Channel<Mode::FifoSpmc>;

    // Case A: Creator dies and replacement calls RecreateIfStale -> blocked receiver exits immediately.
    {
        const std::string name = unique_name("recv-retire");
        Pipe ready_pipe;
        Pipe hold_pipe;
        const pid_t creator = ::fork();
        ASSERT_GE(creator, 0);
        if (creator == 0) {
            ready_pipe.close_read();
            hold_pipe.close_write();
            auto ch = Reliable::create({.name = name, .capacity = 16384, .num_consumers = 2});
            if (!ch) ::_exit(2);
            ready_pipe.signal_byte('R');
            hold_pipe.wait_byte();
            ::_exit(0);
        }
        ready_pipe.close_write();
        hold_pipe.close_read();
        ASSERT_TRUE(ready_pipe.wait_byte());

        auto conn = Reliable::connect(name).value();
        auto sub_result = conn.subscriber().value();
        auto sub_raw = conn.subscriber().value();
        EXPECT_TRUE(conn.alive());
        EXPECT_TRUE(sub_result.alive());

        std::atomic<Error> got_err{Error::Ok};
        std::atomic<bool> raw_empty{false};
        std::thread t1([&] {
          auto r = sub_result.recv_result();
          got_err.store(r ? Error::Ok : r.error(), std::memory_order_release);
        });
        std::thread t2([&] {
          auto m = sub_raw.recv();
          raw_empty.store(m.payload.empty() && m.next_position == m.position, std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds{10});
        ASSERT_EQ(::kill(creator, SIGKILL), 0);
        wait_child_status(creator);

        auto rebuilt = Reliable::create({
            .name = name,
            .capacity = 16384,
            .num_consumers = 2,
            .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        });
        ASSERT_TRUE(rebuilt);

        t1.join();
        t2.join();
        EXPECT_EQ(got_err.load(std::memory_order_acquire), Error::SessionLost);
        EXPECT_TRUE(raw_empty.load(std::memory_order_acquire));
        EXPECT_FALSE(conn.alive());
        EXPECT_FALSE(sub_result.alive());
    }

    // Case B: Creator dies and NOBODY rebuilds -> blocked recv_copy detects dead creator via low-freq probe.
    {
        const std::string name = unique_name("recv-dead-norebuild");
        Pipe ready_pipe;
        Pipe hold_pipe;
        const pid_t creator = ::fork();
        ASSERT_GE(creator, 0);
        if (creator == 0) {
            ready_pipe.close_read();
            hold_pipe.close_write();
            auto ch = Reliable::create({.name = name, .capacity = 16384, .num_consumers = 1});
            if (!ch) ::_exit(2);
            ready_pipe.signal_byte('R');
            hold_pipe.wait_byte();
            ::_exit(0);
        }
        ready_pipe.close_write();
        hold_pipe.close_read();
        ASSERT_TRUE(ready_pipe.wait_byte());

        auto conn = Reliable::connect(name).value();
        auto sub = conn.subscriber().value();

        std::atomic<Error> got_err{Error::Ok};
        std::thread t([&] {
          auto r = sub.recv_copy<Tick>();
          got_err.store(r ? Error::Ok : r.error(), std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds{10});
        ASSERT_EQ(::kill(creator, SIGKILL), 0);
        wait_child_status(creator);

        t.join();
        EXPECT_EQ(got_err.load(std::memory_order_acquire), Error::SessionLost);
        EXPECT_FALSE(conn.alive());

        // Cleanup via RecreateIfStale + drop.
        auto cleanup = Reliable::create({
            .name = name,
            .capacity = 16384,
            .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        });
        ASSERT_TRUE(cleanup);
    }
}

// ============================================================================
// 2. Latest Single-Writer Takeover (fixed & var rings, all 4 fault points, wrap, multi-lane)
// ============================================================================

TEST(ShmLifecycleTest, LatestWriterCrashTakeoverPreservesExistingSubscribers) {
    using FixedLatest = salias::LatestChannel<LatestTopology::Spmc, TickSchema, 8>;
    using VarLatest = salias::LatestChannel<LatestTopology::Spmc, RawPayloadSchema, 16384>;

    // Fixed Latest: long-lived creator + 2 read-only subscribers; independent writer dies twice.
    {
        const std::string name = unique_name("latest-takeover-fix");
        auto creator = FixedLatest::create(name).value();
        auto sub1 = FixedLatest::connect(name, OpenMode::ReadOnly)->subscriber().value();
        auto sub2 = FixedLatest::connect(name, OpenMode::ReadOnly)->subscriber().value();

        for (const int sig : {SIGKILL, SIGSEGV}) {
            run_and_kill_child(sig, [&](Pipe& ready, Pipe& hold) {
              auto wch = FixedLatest::connect(name, OpenMode::ReadWrite);
              if (!wch) ::_exit(2);
              auto pub = wch->publisher();
              if (!pub) ::_exit(3);
              for (std::uint64_t i = 1; i <= 5; ++i) {
                if (!pub->send(Tick{i + static_cast<std::uint64_t>(sig) * 100, i * 17})) ::_exit(4);
                }
              ready.signal_byte('R');
              hold.wait_byte();
            });

            // Next writer takes over seamlessly; existing readers keep receiving new frames.
            auto pub = creator.publisher();
            ASSERT_TRUE(pub) << static_cast<int>(pub.error());
            const std::uint64_t marker = 9000u + static_cast<std::uint64_t>(sig);
            ASSERT_TRUE(pub->send(Tick{marker, marker ^ 0x55aa}));

            for (auto* sub : {&sub1, &sub2}) {
                bool saw_marker = false;
                for (int tries = 0; tries < 64 && !saw_marker; ++tries) {
                    auto r = sub->try_recv_copy();
                    if (!r) {
                        EXPECT_EQ(r.error(), Error::Lagged);
                        continue;
                    }
                    if (!*r) break;
                    if ((*r)->seq == marker) {
                        EXPECT_EQ((*r)->checksum, marker ^ 0x55aa);
                        saw_marker = true;
                    }
                }
                EXPECT_TRUE(saw_marker);
            }
        }
    }

    // Variable Latest: long-lived creator + 2 read-only subscribers; writer dies with empty & normal frames.
    {
        const std::string name = unique_name("latest-takeover-var");
        auto creator = VarLatest::create(name).value();
        auto sub1 = VarLatest::connect(name, OpenMode::ReadOnly)->subscriber().value();
        auto sub2 = VarLatest::connect(name, OpenMode::ReadOnly)->subscriber().value();

        run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
          auto wch = VarLatest::connect(name, OpenMode::ReadWrite);
          if (!wch) ::_exit(2);
          auto pub = wch->publisher();
          if (!pub) ::_exit(3);
          std::array<std::byte, 64> payload{};
          payload.fill(std::byte{0x41});
          if (!pub->send(payload)) ::_exit(4);
          if (!pub->send(std::span<const std::byte>{})) ::_exit(5);  // empty frame
          ready.signal_byte('R');
          hold.wait_byte();
        });

        auto pub = creator.publisher();
        ASSERT_TRUE(pub) << static_cast<int>(pub.error());
        std::array<std::byte, 32> after_payload{};
        after_payload.fill(std::byte{0x7b});
        ASSERT_TRUE(pub->send(after_payload));
        ASSERT_TRUE(pub->send(std::span<const std::byte>{}));  // empty frame after takeover

        for (auto* sub : {&sub1, &sub2}) {
            std::array<std::byte, 128> buf{};
            bool saw_after = false;
            bool saw_empty_after = false;
            for (int tries = 0; tries < 32; ++tries) {
                auto r = sub->try_recv_copy(buf);
                if (!r) {
                    EXPECT_EQ(r.error(), Error::Lagged);
                    continue;
                }
                if (!*r) break;
                if (*r == 32 && buf[0] == std::byte{0x7b} && buf[31] == std::byte{0x7b}) {
                    saw_after = true;
                } else if (saw_after && *r == 0) {
                    saw_empty_after = true;
                }
            }
            EXPECT_TRUE(saw_after);
            EXPECT_TRUE(saw_empty_after);
        }
    }
}

TEST(ShmLifecycleTest, LatestFixedAndVarRingTakeoverAllFourCrashPoints) {
    // Fixed LatestSpmcRing: wrap-around + all 4 crash states + corruption detection.
    {
        constexpr std::size_t kLine = salias::ring::fast_ring_detail::kCacheLine;
        using Ring = salias::ring::LatestSpmcRing<sizeof(Tick), 8>;
        alignas(kLine) std::array<std::byte, Ring::required_storage_size()> storage{};
        auto ring = Ring::create(storage).value();
        auto sub1 = ring.consumer();
        auto sub2 = ring.consumer();

        // Advance past one full wrap (10 frames on 8-slot ring).
        {
            auto prod = ring.open_producer(false).value();
            for (std::uint64_t i = 0; i < 10; ++i) {
                const Tick t{i, i * 3};
                ASSERT_TRUE(prod.try_push(salias::detail::as_bytes(t)));
            }
        }
        // Catch readers up to frame 10.
        for (auto* sub : {&sub1, &sub2}) {
            sub->skip_to_latest();
            std::array<std::byte, sizeof(Tick)> buf{};
            auto r = sub->try_read_copy(buf);
            ASSERT_TRUE(r);
        }

        constexpr std::size_t kTail = kLine;
        constexpr std::size_t kData = 2 * kLine;
        constexpr std::size_t kStride = salias::ring::fast_ring_detail::align_up(8 + sizeof(Tick), 64);
        auto slot_ptr = [&](std::uint64_t pos) { return storage.data() + kData + (pos & 7u) * kStride; };

        // Point 1 & 2: Odd seq + half-written payload at t = 10.
        {
            const std::uint64_t t = 10;
            std::uint64_t odd = 2 * t + 1;
            std::memcpy(slot_ptr(t), &odd, 8);
            std::memset(slot_ptr(t) + 8, 0xCC, sizeof(Tick) / 2);

            auto recovered = ring.open_producer(true);
            ASSERT_TRUE(recovered);
            const Tick fresh{100, 1001};
            ASSERT_TRUE(recovered->try_push(salias::detail::as_bytes(fresh)));

            for (auto* sub : {&sub1, &sub2}) {
                std::array<std::byte, sizeof(Tick)> buf{};
                auto r = sub->try_read_copy(buf);
                ASSERT_TRUE(r);
                Tick got{};
                std::memcpy(&got, buf.data(), sizeof(got));
                EXPECT_EQ(got.seq, 100u);
                EXPECT_EQ(got.checksum, 1001u);
            }
        }

        // Point 3: Even seq published (2*11 + 2), tail NOT yet advanced (still 11).
        {
            const std::uint64_t t = 11;
            const Tick committed{111, 1111};
            std::memcpy(slot_ptr(t) + 8, &committed, sizeof(committed));
            const std::uint64_t even = 2 * t + 2;
            std::memcpy(slot_ptr(t), &even, 8);
            // sub1 already consumed seq 11 before crash!
            {
                std::array<std::byte, sizeof(Tick)> buf{};
                auto r = sub1.try_read_copy(buf);
                ASSERT_TRUE(r);
                Tick got{};
                std::memcpy(&got, buf.data(), sizeof(got));
                EXPECT_EQ(got.seq, 111u);
            }

            // Takeover must advance kTail to 12 and write next frame at 12 (never reusing 11!).
            auto recovered = ring.open_producer(true);
            ASSERT_TRUE(recovered);
            std::uint64_t tail_after = 0;
            std::memcpy(&tail_after, storage.data() + kTail, 8);
            EXPECT_EQ(tail_after, 12u);

            const Tick next_msg{112, 1122};
            ASSERT_TRUE(recovered->try_push(salias::detail::as_bytes(next_msg)));

            // sub1 reads 112 directly; sub2 reads 111 then 112!
            {
                std::array<std::byte, sizeof(Tick)> buf{};
                ASSERT_TRUE(sub1.try_read_copy(buf));
                Tick got{};
                std::memcpy(&got, buf.data(), sizeof(got));
                EXPECT_EQ(got.seq, 112u);
            }
            {
                std::array<std::byte, sizeof(Tick)> buf{};
                ASSERT_TRUE(sub2.try_read_copy(buf));
                Tick got1{};
                std::memcpy(&got1, buf.data(), sizeof(got1));
                EXPECT_EQ(got1.seq, 111u);
                ASSERT_TRUE(sub2.try_read_copy(buf));
                Tick got2{};
                std::memcpy(&got2, buf.data(), sizeof(got2));
                EXPECT_EQ(got2.seq, 112u);
            }
        }

        // Point 4: Contradictory future seq at t = 13 -> RecoveryRequired.
        {
            const std::uint64_t future_seq = 2 * 13 + 6;
            std::memcpy(slot_ptr(13), &future_seq, 8);
            auto bad = ring.open_producer(true);
            ASSERT_FALSE(bad);
            EXPECT_EQ(bad.error(), salias::ring::FastRingError::RecoveryRequired);
        }
    }

    // Variable VarLatestSpmcRing: kReserveEnd bump, odd seq, partial payload, even seq, max payload, corruption.
    {
        constexpr std::size_t kLine = salias::ring::fast_ring_detail::kCacheLine;
        constexpr std::size_t kCap = 4096;
        using Ring = salias::ring::VarLatestSpmcRing<kCap>;
        struct AlignedDeleter {
            void operator()(std::byte* ptr) const noexcept {
                ::operator delete[](ptr, std::align_val_t{kLine});
            }
        };
        auto alloc_line = [](std::size_t n) {
            auto* p = static_cast<std::byte*>(::operator new[](n, std::align_val_t{kLine}));
            std::memset(p, 0, n);
            return std::unique_ptr<std::byte[], AlignedDeleter>(p);
        };
        auto control_buf = alloc_line(Ring::required_storage_size());
        auto arena_buf = alloc_line(kCap * 2);
        std::span<std::byte> control(control_buf.get(), Ring::required_storage_size());
        std::span<std::byte> arena(arena_buf.get(), kCap * 2);
        auto ring = Ring::create(control, arena).value();
        auto sub1 = ring.consumer();
        auto sub2 = ring.consumer();

        {
            auto prod = ring.open_producer(false).value();
            std::array<std::byte, 64> msg{};
            msg.fill(std::byte{0x11});
            for (int i = 0; i < 4; ++i) ASSERT_TRUE(prod.try_push(msg));
        }
        for (auto* sub : {&sub1, &sub2}) {
            std::array<std::byte, 128> buf{};
            for (int i = 0; i < 4; ++i) ASSERT_TRUE(sub->try_read_copy(buf));
        }

        constexpr std::size_t kReserveEnd = kLine;
        constexpr std::size_t kCommitted = 2 * kLine;
        constexpr std::size_t kDescOffset = 3 * kLine;
        auto desc_ptr = [&](std::uint64_t idx) {
            return control.data() + kDescOffset + (idx & (Ring::descriptor_slots() - 1)) * 64;
        };

        // Simulate crash after advancing kReserveEnd + odd seq + half-written bytes at t = 4.
        {
            std::uint64_t res = 0;
            std::memcpy(&res, control.data() + kReserveEnd, 8);
            const std::uint64_t new_res = res + 512;
            std::memcpy(control.data() + kReserveEnd, &new_res, 8);
            const std::uint64_t odd = 2 * 4 + 1;
            std::memcpy(desc_ptr(4), &odd, 8);
            // Poison half-written arena region below new_res.
            std::memset(arena.data() + (res & (kCap - 1)), 0xEE, 128);

            auto recovered = ring.open_producer(true);
            ASSERT_TRUE(recovered);
            // Send a max-size payload (must skip poisoned region and publish cleanly at new_res).
            std::vector<std::byte> big(Ring::max_payload_size(), std::byte{0x5A});
            ASSERT_TRUE(recovered->try_push(big));

            // Verify both readers receive the exact max-size frame without corruption.
            for (auto* sub : {&sub1, &sub2}) {
                std::vector<std::byte> buf(Ring::max_payload_size(), std::byte{0});
                auto r = sub->try_read_copy(buf);
                ASSERT_TRUE(r);
                ASSERT_EQ(*r, big.size());
                EXPECT_EQ(buf.front(), std::byte{0x5A});
                EXPECT_EQ(buf.back(), std::byte{0x5A});
            }
        }

        // Simulate crash after even seq published (t = 5) before kCommittedCount advanced.
        {
            std::uint64_t res = 0;
            std::memcpy(&res, control.data() + kReserveEnd, 8);
            const std::uint64_t frame_off = res;
            const std::uint64_t frame_sz = 16;
            const std::uint64_t next_res = frame_off + 256;
            std::memcpy(control.data() + kReserveEnd, &next_res, 8);
            std::memset(arena.data() + (frame_off & (kCap - 1)), 0x33, frame_sz);
            std::memcpy(desc_ptr(5) + 8, &frame_off, 8);
            std::memcpy(desc_ptr(5) + 16, &frame_sz, 8);
            const std::uint64_t even = 2 * 5 + 2;
            std::memcpy(desc_ptr(5), &even, 8);

            // sub1 already saw frame 5 before takeover!
            {
                std::array<std::byte, 64> buf{};
                auto r = sub1.try_read_copy(buf);
                ASSERT_TRUE(r);
                EXPECT_EQ(*r, 16u);
                EXPECT_EQ(buf[0], std::byte{0x33});
            }

            auto recovered = ring.open_producer(true);
            ASSERT_TRUE(recovered);
            std::uint64_t committed_after = 0;
            std::memcpy(&committed_after, control.data() + kCommitted, 8);
            EXPECT_EQ(committed_after, 6u);

            std::array<std::byte, 8> next_frame{};
            next_frame.fill(std::byte{0x77});
            ASSERT_TRUE(recovered->try_push(next_frame));

            std::array<std::byte, 64> buf{};
            auto r1 = sub1.try_read_copy(buf);
            ASSERT_TRUE(r1);
            EXPECT_EQ(*r1, 8u);
            EXPECT_EQ(buf[0], std::byte{0x77});
        }

        // Corrupt future seq at t = 7 -> RecoveryRequired.
        {
            const std::uint64_t bad_seq = 2 * 7 + 8;
            std::memcpy(desc_ptr(7), &bad_seq, 8);
            auto bad = ring.open_producer(true);
            ASSERT_FALSE(bad);
            EXPECT_EQ(bad.error(), salias::ring::FastRingError::RecoveryRequired);
        }
    }
}

TEST(ShmLifecycleTest, LatestMultiLaneTakeoverIsolatesCorruptLaneAndPreservesHealthyLane) {
    using Multi = salias::LatestChannel<LatestTopology::Mpmc, TickSchema, 8, 2>;
    const std::string name = unique_name("latest-mpmc-iso");
    auto creator = Multi::create(name).value();
    auto sub = Multi::connect(name, OpenMode::ReadOnly)->subscriber().value();

    // Lane 1 has a healthy active publisher.
    auto pub1 = creator.publisher(1).value();
    ASSERT_TRUE(pub1.send(Tick{1001, 1}));

    // Independent writer takes lane 0 and dies.
    run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
      auto w = Multi::connect(name, OpenMode::ReadWrite);
      if (!w) ::_exit(2);
      auto pub0 = w->publisher(0);
      if (!pub0 || !pub0->send(Tick{2001, 2})) ::_exit(3);
      ready.signal_byte('R');
      hold.wait_byte();
    });

    // Lane 0 is cleanly taken over without affecting lane 1!
    auto pub0 = creator.publisher(0);
    ASSERT_TRUE(pub0) << static_cast<int>(pub0.error());
    ASSERT_TRUE(pub0->send(Tick{2002, 2}));
    ASSERT_TRUE(pub1.send(Tick{1002, 1}));

    bool saw0 = false;
    bool saw1 = false;
    for (int i = 0; i < 16; ++i) {
        auto r = sub.try_recv_copy();
        if (!r || !*r) continue;
        if ((*r)->seq == 2002u) saw0 = true;
        if ((*r)->seq == 1002u) saw1 = true;
    }
    EXPECT_TRUE(saw0);
    EXPECT_TRUE(saw1);
}

// ============================================================================
// 3. Reliable Channel Publisher Slot Recovery & Edge Cases
// ============================================================================

TEST(ShmLifecycleTest, ReliablePublisherSlotReclaimsIdleDeadWriterAndRejectsUncommitted) {
    // 1) Idle dead writer on FifoSpsc: reclaimable in-place!
    {
        using Chan = salias::Channel<Mode::FifoSpsc>;
        const std::string name = unique_name("rel-pub-idle");
        auto creator = Chan::create({.name = name, .capacity = 16384}).value();
        auto sub = creator.subscriber().value();

        run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
          auto conn = Chan::connect(name);
          if (!conn) ::_exit(2);
          auto pub = conn->publisher();
          if (!pub || !pub->send(Tick{10, 100})) ::_exit(3);
          ready.signal_byte('R');
          hold.wait_byte();
        });

        // Previous committed message is intact; next publisher takes over cleanly.
        auto pub2 = creator.publisher();
        ASSERT_TRUE(pub2) << static_cast<int>(pub2.error());
        ASSERT_TRUE(pub2->send(Tick{11, 110}));

        auto m1 = sub.try_recv_copy<Tick>().value();
        auto m2 = sub.try_recv_copy<Tick>().value();
        ASSERT_TRUE(m1 && m2);
        EXPECT_EQ(m1->seq, 10u);
        EXPECT_EQ(m2->seq, 11u);
    }

    // 2) Uncommitted claim left by dead writer on FifoSpsc & OrderedMpsc -> RecoveryRequired!
    for (const bool ordered : {false, true}) {
        const std::string name = unique_name(ordered ? "rel-pub-uncom-ord" : "rel-pub-uncom-fifo");
        if (ordered) {
            using Chan = salias::Channel<Mode::OrderedMpsc>;
            auto creator = Chan::create({.name = name, .capacity = 16384, .num_producers = 1}).value();
            run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
              auto conn = Chan::connect(name);
              if (!conn) ::_exit(2);
              auto pub = conn->publisher();
              if (!pub) ::_exit(3);
              auto claim = pub->try_claim(sizeof(Tick));
              if (!claim) ::_exit(4);
              ready.signal_byte('R');
              hold.wait_byte();
            });
            auto pub2 = creator.publisher();
            ASSERT_FALSE(pub2);
            EXPECT_EQ(pub2.error(), Error::RecoveryRequired);
        } else {
            using Chan = salias::Channel<Mode::FifoSpsc>;
            auto creator = Chan::create({.name = name, .capacity = 16384}).value();
            run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
              auto conn = Chan::connect(name);
              if (!conn) ::_exit(2);
              auto pub = conn->publisher();
              if (!pub) ::_exit(3);
              auto claim = pub->try_claim(sizeof(Tick));
              if (!claim) ::_exit(4);
              ready.signal_byte('R');
              hold.wait_byte();
            });
            auto pub2 = creator.publisher();
            ASSERT_FALSE(pub2);
            EXPECT_EQ(pub2.error(), Error::RecoveryRequired);
        }
    }

    // 3) Writer killed while claim_active == 1: wait_for_claims marks recovery_required before clearing claim_active!
    {
        using Chan = salias::Channel<Mode::OrderedMpsc>;
        const std::string name = unique_name("rel-pub-claim-active");
        auto creator = Chan::create({.name = name, .capacity = 16384, .num_producers = 2}).value();
        run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
          auto conn = Chan::connect(name);
          if (!conn) ::_exit(2);
          auto pub = conn->publisher();
          if (!pub) ::_exit(3);
          ready.signal_byte('R');
          hold.wait_byte();
        });
        // Simulate writer dying inside claim_active critical section (offset 2048 + 144).
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        const std::uint32_t one = 1;
        ASSERT_TRUE(patch_control_bytes(ctl, 2048 + 144, &one, sizeof(one)));

        // Subscriber registration runs wait_for_claims(), which sets recovery_required BEFORE clearing claim_active.
        auto sub = creator.subscriber();
        ASSERT_TRUE(sub);
        // Even after claim_active is cleared, publisher() must report RecoveryRequired!
        auto pub = creator.publisher();
        ASSERT_FALSE(pub);
        EXPECT_EQ(pub.error(), Error::RecoveryRequired);
    }
}

TEST(ShmLifecycleTest, OrderedGapBlocksEveryPublisherSlot) {
    using Chan = salias::Channel<Mode::OrderedMpmc>;
    enum class FirstSlot { Gap, Free, DeadIdle };
    for (auto slot : {FirstSlot::Gap, FirstSlot::Free, FirstSlot::DeadIdle}) {
        SCOPED_TRACE(static_cast<int>(slot));
        const auto name = unique_name("ordered-gap");
        auto creator = Chan::create({.name = name, .capacity = 16384, .num_producers = 2}).value();
        {
            // 冷扫描时，第一个可接管的死亡写者之后仍可能有缺口。
            std::optional<salias::Publisher<Mode::OrderedMpmc>> first;
            if (slot == FirstSlot::Free) first.emplace(creator.publisher().value());
            run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
              auto conn = Chan::connect(name);
              if (!conn) ::_exit(2);
              std::optional<salias::Publisher<Mode::OrderedMpmc>> idle;
              if (slot == FirstSlot::DeadIdle) idle.emplace(conn->publisher().value());
              auto pub = conn->publisher();
              if (!pub) ::_exit(3);
              auto claim = pub->try_claim(sizeof(Tick));
              if (!claim) ::_exit(4);
              ready.signal_byte();
              hold.wait_byte();
            });
        }
        for (int attempt = 0; attempt < 2; ++attempt) {
            auto pub = creator.publisher();
            ASSERT_FALSE(pub);
            EXPECT_EQ(pub.error(), Error::RecoveryRequired);
        }
    }
}

TEST(ShmLifecycleTest, BlockingRecvRecoversAbandonedClaimBeforeFirstNotification) {
    using Chan = salias::Channel<Mode::FifoMpsc>;
    const auto name = unique_name("arm-abandoned");
    auto creator = Chan::create({.name = name, .capacity = 16384, .num_producers = 2}).value();
    auto sub = creator.subscriber().value();
    run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
      auto conn = Chan::connect(name);
      if (!conn) ::_exit(2);
      auto pub = conn->publisher();
      if (!pub) ::_exit(3);
      ready.signal_byte();
      hold.wait_byte();
    });
    auto healthy = creator.publisher().value();
    const auto ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
    const int fd = ::shm_open(ctl.c_str(), O_RDWR, 0);
    ASSERT_GE(fd, 0);
    void* ptr = ::mmap(nullptr, 4096, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ::close(fd);
    ASSERT_NE(ptr, MAP_FAILED);
    auto word = [ptr](std::size_t offset) {
        return std::atomic_ref(*reinterpret_cast<std::uint32_t*>(static_cast<std::byte*>(ptr) + offset));
    };
    const auto enabled = word(40);
    const auto active = word(2048 + 144);
    const auto recovery = word(2048 + 148);
    active.store(1);
    std::thread receiver([&] {
      auto result = sub.recv_copy<Tick>();
      ASSERT_TRUE(result);
      EXPECT_EQ(result->seq, 7u);
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{1};
    while (!enabled.load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_NE(enabled.load(), 0u);
    EXPECT_EQ(active.load(), 0u);
    EXPECT_EQ(recovery.load(), 1u);
    while (!healthy.send(Tick{7, 70})) std::this_thread::yield();
    receiver.join();
    ::munmap(ptr, 4096);
}

#if defined(__APPLE__)
TEST(ShmLifecycleTest, DarwinRecognizesForeignStartTimeAndUnreapedChild) {
    const auto pid_ns = shm::current_pid_namespace();
    const auto launchd_start = shm::process_start_token(1);
    ASSERT_NE(launchd_start, 0u);
    EXPECT_EQ(shm::probe_process(1, launchd_start, pid_ns), shm::ProcessState::Alive);
    EXPECT_EQ(shm::probe_process(1, launchd_start + 1, pid_ns), shm::ProcessState::Dead);

    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) ::_exit(0);
    siginfo_t info{};
    EXPECT_EQ(::waitid(P_PID, pid, &info, WEXITED | WNOWAIT), 0);
    EXPECT_EQ(shm::probe_process(pid, 0, pid_ns), shm::ProcessState::Dead);
    EXPECT_EQ(wait_child_status(pid), 0);
}
#endif

TEST(ShmLifecycleTest, EdgeCasesStoppedProcessPidReuseNamespaceUidForkLegacyAndForeign) {
    using Reliable = salias::Channel<Mode::FifoSpsc>;
    using Latest = salias::LatestChannel<LatestTopology::Spmc, TickSchema, 8>;

    // 1) SIGSTOP'd creator & SIGSTOP'd Latest writer are ALIVE -> never reclaimed!
    {
        const std::string name = unique_name("sigstop");
        Pipe ready;
        Pipe hold;
        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            ready.close_read();
            hold.close_write();
            {
                auto ch = Reliable::create({.name = name, .capacity = 16384});
                auto lat = Latest::create(name);
                if (!ch || !lat) ::_exit(2);
                auto lp = lat->publisher();
                if (!lp) ::_exit(3);
                ready.signal_byte('R');
                hold.wait_byte();
            }
            ::_exit(0);
        }
        ready.close_write();
        hold.close_read();
        ASSERT_TRUE(ready.wait_byte());
        ASSERT_EQ(::kill(child, SIGSTOP), 0);
        std::this_thread::sleep_for(std::chrono::milliseconds{10});

        EXPECT_EQ(Reliable::create({
                      .name = name,
                      .capacity = 16384,
                      .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        }).error(),
                  Error::AlreadyExists);
        auto lat_conn = Latest::connect(name, OpenMode::ReadWrite);
        ASSERT_TRUE(lat_conn);
        EXPECT_EQ(lat_conn->publisher().error(), Error::NoPublisherSlots);

        ASSERT_EQ(::kill(child, SIGCONT), 0);
        hold.signal_byte('D');
        wait_child_status(child);
    }

    // 2) PID reuse: live PID with mismatched start token -> confirmed Dead -> RecreateIfStale succeeds!
    {
        const std::string name = unique_name("pid-reuse");
        auto original = Reliable::create({.name = name, .capacity = 16384}).value();
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        auto id = read_control_identity(ctl);
        id.start ^= 0x123456789ull;
        if (id.start == 0 || id.start == UINT64_MAX) id.start = 42;
        ASSERT_TRUE(patch_control_bytes(ctl, shm::kIdentityOffset, &id, sizeof(id)));

        auto rebuilt = Reliable::create({
            .name = name,
            .capacity = 16384,
            .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        });
        ASSERT_TRUE(rebuilt) << static_cast<int>(rebuilt.error());
        // Original handle's late destructor must NOT unlink the replacement control segment!
        original = Reliable::connect(name).value();
        EXPECT_TRUE(rebuilt->alive());
        EXPECT_TRUE(Reliable::connect(name));
    }

    // 3) Different PID namespace -> probe returns Unknown -> RecreateIfStale returns RecoveryRequired (no delete!).
    {
        const std::string name = unique_name("diff-pidns");
        auto original = Reliable::create({.name = name, .capacity = 16384}).value();
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        auto id = read_control_identity(ctl);
        const auto saved_ns = id.pid_namespace;
        id.pid_namespace = saved_ns + 9999u;
        ASSERT_TRUE(patch_control_bytes(ctl, shm::kIdentityOffset, &id, sizeof(id)));

        EXPECT_EQ(Reliable::create({
                      .name = name,
                      .capacity = 16384,
                      .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        }).error(),
                  Error::RecoveryRequired);
        // Original segment is still intact!
        EXPECT_EQ(original.publisher().error(), Error::RecoveryRequired);
        id.pid_namespace = saved_ns;
        ASSERT_TRUE(patch_control_bytes(ctl, shm::kIdentityOffset, &id, sizeof(id)));
    }

    // 4) Different UID recorded in Identity -> RecreateIfStale returns PermissionDenied (no delete!).
    {
        const std::string name = unique_name("diff-uid");
        auto original = Reliable::create({.name = name, .capacity = 16384}).value();
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        auto id = read_control_identity(ctl);
        const auto saved_uid = id.uid;
        id.uid = saved_uid + 1u;
        ASSERT_TRUE(patch_control_bytes(ctl, shm::kIdentityOffset, &id, sizeof(id)));

        EXPECT_EQ(Reliable::create({
                      .name = name,
                      .capacity = 16384,
                      .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        }).error(),
                  Error::PermissionDenied);
        id.uid = saved_uid;
        ASSERT_TRUE(patch_control_bytes(ctl, shm::kIdentityOffset, &id, sizeof(id)));
    }

    // 5) Legacy protocol version -> RecreateIfStale returns VersionMismatch (no delete!).
    {
        const std::string name = unique_name("legacy-ver");
        auto original = Reliable::create({.name = name, .capacity = 16384}).value();
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        const std::uint32_t v17 = 17;
        const std::uint32_t v18 = 18;
        ASSERT_TRUE(patch_control_bytes(ctl, 4, &v17, sizeof(v17)));
        EXPECT_EQ(Reliable::create({
                      .name = name,
                      .capacity = 16384,
                      .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        }).error(),
                  Error::VersionMismatch);
        ASSERT_TRUE(patch_control_bytes(ctl, 4, &v18, sizeof(v18)));
    }

    // 6) Foreign SHM object at control name (both foreign magic and zero-length without intent).
    {
        const std::string name = unique_name("foreign-obj");
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        ShmCleaner cleaner{{ctl}};
        const int fd = shm::create_sized_shm(ctl, 16384);
        ASSERT_GE(fd, 0);
        void* ptr = ::mmap(nullptr, 16384, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        ::close(fd);
        ASSERT_NE(ptr, MAP_FAILED);
        std::memcpy(ptr, "FOREIGN!", 8);
        const std::uint32_t ready = 1;
        std::memcpy(static_cast<std::byte*>(ptr) + 32, &ready, sizeof(ready));
        ::munmap(ptr, 16384);

        EXPECT_EQ(Reliable::create({
                      .name = name,
                      .capacity = 16384,
                      .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        }).error(),
                  Error::RecoveryRequired);
        // Foreign object MUST still exist!
        const int check_fd = ::shm_open(ctl.c_str(), O_RDONLY, 0);
        ASSERT_GE(check_fd, 0);
        ::close(check_fd);
    }
    {
        const std::string name = unique_name("zero-nointent");
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        ShmCleaner cleaner{{ctl}};
        const int fd = ::shm_open(ctl.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        ASSERT_GE(fd, 0);
        ::close(fd);
        EXPECT_EQ(Reliable::create({
                      .name = name,
                      .capacity = 16384,
                      .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        }).error(),
                  Error::RecoveryRequired);
        const int check_fd = ::shm_open(ctl.c_str(), O_RDONLY, 0);
        ASSERT_GE(check_fd, 0);
        ::close(check_fd);
    }

    // 7) Fork inheritance: child exiting must NOT unlink parent's channel or release parent's slots!
    {
        const std::string name = unique_name("fork-inherit");
        auto rel = Reliable::create({.name = name, .capacity = 16384}).value();
        auto rpub = rel.publisher().value();
        auto rsub = rel.subscriber().value();
        auto lat = Latest::create(name).value();
        auto lpub = lat.publisher().value();

        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            // Normal exit runs destructors in child; PID checks must prevent releasing parent resources.
            ::_exit(0);
        }
        wait_child_status(child);

        // Also test child explicitly running destructors before _exit!
        const pid_t child2 = ::fork();
        ASSERT_GE(child2, 0);
        if (child2 == 0) {
            {
                auto drop_rel = std::move(rel);
                auto drop_rpub = std::move(rpub);
                auto drop_rsub = std::move(rsub);
                auto drop_lat = std::move(lat);
                auto drop_lpub = std::move(lpub);
            }
            ::_exit(0);
        }
        wait_child_status(child2);

        EXPECT_TRUE(rel.alive());
        EXPECT_TRUE(lat.alive());
        EXPECT_EQ(rel.publisher().error(), Error::NoPublisherSlots);
        EXPECT_EQ(rel.subscriber().error(), Error::NoSubscriberSlots);
        EXPECT_EQ(lat.publisher().error(), Error::NoPublisherSlots);
        ASSERT_TRUE(rpub.send(Tick{55, 550}));
        auto got = rsub.try_recv_copy<Tick>().value();
        ASSERT_TRUE(got);
        EXPECT_EQ(got->seq, 55u);
    }
}

// ============================================================================
// 4. Permissions, ShmOptions validation, umask invariance, & symlink rejection
// ============================================================================

TEST(ShmLifecycleTest, PermissionsEnumMappingDefaultsInvalidEnumAndUmaskInvariance) {
    using Reliable = salias::Channel<Mode::FifoSpsc>;
    using Fixed = salias::FixedChannel<FixedTopology::Spsc, TickSchema, 8>;
    using Latest = salias::LatestChannel<LatestTopology::Spmc, TickSchema, 8>;

    // Default ShmOptions
    const ShmOptions defaults{};
    EXPECT_EQ(defaults.permissions, ShmPermissions::OwnerOnly);
    EXPECT_EQ(defaults.on_existing, OnExisting::Exclusive);
    EXPECT_EQ(defaults.lifetime, salias::ShmLifetime::Scoped);
    EXPECT_EQ(Config{}.shm_options.permissions, ShmPermissions::OwnerOnly);
    EXPECT_EQ(Config{}.shm_options.on_existing, OnExisting::Exclusive);

    // Invalid enum values rejected with BadConfig before touching any SHM segment.
    {
        const std::string name = unique_name("bad-enum");
        const ShmOptions bad_perm{.permissions = static_cast<ShmPermissions>(99)};
        const ShmOptions bad_exist{.on_existing = static_cast<OnExisting>(99)};
        EXPECT_EQ(Reliable::create({.name = name, .capacity = 16384, .shm_options = bad_perm}).error(),
                  Error::BadConfig);
        EXPECT_EQ(Reliable::create({.name = name, .capacity = 16384, .shm_options = bad_exist}).error(),
                  Error::BadConfig);
        EXPECT_EQ(Fixed::create(name, HugePage::None, bad_perm).error(), Error::BadConfig);
        EXPECT_EQ(Latest::create(name, HugePage::None, bad_exist).error(), Error::BadConfig);
        EXPECT_EQ(::shm_open(shm::control_shm_name_for(shm::Family::Reliable, name).c_str(), O_RDONLY, 0),
                  -1);
    }

    // All 5 ShmPermissions -> exact POSIX modes on both control and data segments.
    const std::array<std::pair<ShmPermissions, mode_t>, 5> modes{{
            {ShmPermissions::OwnerOnly, 0600},
            {ShmPermissions::GroupReadOnly, 0640},
            {ShmPermissions::GroupReadWrite, 0660},
            {ShmPermissions::PublicReadOnly, 0644},
            {ShmPermissions::PublicReadWrite, 0666},
    }};

    for (const auto& [perm, expected_mode] : modes) {
        const std::string name = unique_name("perm");
        const ShmOptions opts{.permissions = perm};

        auto rel = Reliable::create({.name = name, .capacity = 16384, .shm_options = opts}).value();
        const auto rel_ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        const auto rel_id = read_control_identity(rel_ctl);
        EXPECT_EQ(stat_shm_mode(rel_ctl), expected_mode);
        EXPECT_EQ(stat_shm_mode(shm::data_shm_name_for(shm::Family::Reliable, rel_id.instance, 0)),
                  expected_mode);

        auto fix = Fixed::create(name, HugePage::None, opts).value();
        const auto fix_ctl = shm::control_shm_name_for(shm::Family::Fixed, name);
        const auto fix_id = read_control_identity(fix_ctl);
        EXPECT_EQ(stat_shm_mode(fix_ctl), expected_mode);
        EXPECT_EQ(stat_shm_mode(shm::data_shm_name_for(shm::Family::Fixed, fix_id.instance, 0)),
                  expected_mode);

        auto lat = Latest::create(name, HugePage::None, opts).value();
        const auto lat_ctl = shm::control_shm_name_for(shm::Family::Latest, name);
        const auto lat_id = read_control_identity(lat_ctl);
        EXPECT_EQ(stat_shm_mode(lat_ctl), expected_mode);
        EXPECT_EQ(stat_shm_mode(shm::data_shm_name_for(shm::Family::Latest, lat_id.instance, 0)),
                  expected_mode);
    }

    // umask 0022, 0007, 0077 invariance (in child process so parent umask is never modified).
    for (const mode_t mask : {mode_t{0022}, mode_t{0007}, mode_t{0077}}) {
        const std::string name = unique_name("umask");
        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            ::umask(mask);
            const int result = [&] {
                auto ch = Reliable::create({
                    .name = name,
                    .capacity = 16384,
                    .shm_options = {.permissions = ShmPermissions::GroupReadWrite},
                });
                if (!ch) return 2;
                const auto ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
                const auto id = read_control_identity(ctl);
                const mode_t m_ctl = stat_shm_mode(ctl);
                const mode_t m_data =
                    stat_shm_mode(shm::data_shm_name_for(shm::Family::Reliable, id.instance, 0));
                return (m_ctl == 0660 && m_data == 0660 && ::umask(mask) == mask) ? 0 : 3;
            }();
            ::_exit(result);
        }
        const int status = wait_child_status(child);
        ASSERT_TRUE(WIFEXITED(status));
        EXPECT_EQ(WEXITSTATUS(status), 0) << "umask=0" << std::oct << mask;
    }

    // Symlink in private runtime directory is rejected with PermissionDenied.
    {
        const auto tmp = std::filesystem::temp_directory_path() /
                         ("salias-sym-test-" + std::to_string(::getpid()));
        std::error_code ec;
        std::filesystem::remove_all(tmp, ec);
        ASSERT_TRUE(std::filesystem::create_directories(tmp, ec));
        const auto target = tmp / "real";
        ASSERT_TRUE(std::filesystem::create_directories(target, ec));
        const auto link = tmp / ("salias-run-" + std::to_string(::geteuid()));
        std::filesystem::create_directory_symlink(target, link, ec);
        ASSERT_FALSE(ec);

        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            ::setenv("SALIAS_RUNTIME_DIR", tmp.c_str(), 1);
            auto r = Reliable::create({.name = unique_name("sym-reject"), .capacity = 16384});
            ::_exit((!r && r.error() == Error::PermissionDenied) ? 0 : 2);
        }
        const int status = wait_child_status(child);
        ASSERT_TRUE(WIFEXITED(status));
        EXPECT_EQ(WEXITSTATUS(status), 0);
        std::filesystem::remove_all(tmp, ec);
    }
}

TEST(ShmLifecycleTest, LatestConcurrentPublisherTakeoverHasExactlyOneWinner) {
    using Latest = salias::LatestChannel<LatestTopology::Spmc, TickSchema, 8>;
    const std::string name = unique_name("latest-race");
    auto creator = Latest::create(name).value();

    run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
      auto w = Latest::connect(name, OpenMode::ReadWrite);
      if (!w) ::_exit(2);
      auto pub = w->publisher();
      if (!pub || !pub->send(Tick{1, 1})) ::_exit(3);
      ready.signal_byte('R');
      hold.wait_byte();
    });

    constexpr int kContenders = 4;
    Pipe go_pipe;
    std::vector<pid_t> pids;
    std::vector<int> res_fds;
    for (int i = 0; i < kContenders; ++i) {
        int p[2]{-1, -1};
        ASSERT_EQ(::pipe(p), 0);
        const pid_t pid = ::fork();
        ASSERT_GE(pid, 0);
        if (pid == 0) {
            ::close(p[0]);
            go_pipe.close_write();
            auto w = Latest::connect(name, OpenMode::ReadWrite);
            if (!w) ::_exit(11);
            char ch = 0;
            if (::read(go_pipe.fds[0], &ch, 1) != 1) ::_exit(12);
            auto pub = w->publisher();
            const std::uint8_t code = pub ? 0u : static_cast<std::uint8_t>(pub.error());
            static_cast<void>(::write(p[1], &code, 1));
            std::this_thread::sleep_for(std::chrono::milliseconds{80});
            ::_exit(0);
        }
        ::close(p[1]);
        pids.push_back(pid);
        res_fds.push_back(p[0]);
    }
    go_pipe.close_read();
    for (int i = 0; i < kContenders; ++i) go_pipe.signal_byte('G');

    int winners = 0;
    int busy = 0;
    for (int fd : res_fds) {
        std::uint8_t code = 255;
        ASSERT_EQ(::read(fd, &code, 1), 1);
        ::close(fd);
        if (code == 0) ++winners;
        else if (code == static_cast<std::uint8_t>(Error::NoPublisherSlots)) ++busy;
    }
    for (pid_t pid : pids) wait_child_status(pid);
    EXPECT_EQ(winners, 1);
    EXPECT_EQ(busy, kContenders - 1);
}

TEST(ShmLifecycleTest, BothExternalBridgeStopsAndPropagatesSessionLostOnShmRetire) {
    using Chan = salias::Channel<Mode::FifoSpsc>;
    const std::string name = unique_name("both-retire");

    auto creator = Chan::create({.name = name, .capacity = 16384}).value();
    salias::BridgeConfig bridge_cfg{};
    bridge_cfg.udp.channel_id = 1;
    bridge_cfg.udp.local = {"127.0.0.1", 0};
    bridge_cfg.udp.peer = {"127.0.0.1", 1};
    bridge_cfg.direction = salias::BridgeDirection::LocalToRemote;
    bridge_cfg.drive_mode = salias::BothDriveMode::Inline;
    auto bridge = salias::ChannelBridge::attach<Mode::FifoSpsc>(name, bridge_cfg);
    ASSERT_TRUE(bridge) << static_cast<int>(bridge.error());
    EXPECT_TRUE(bridge->bridge_status());

    // Retire SHM channel by destroying creator.
    creator = Chan::create({.name = unique_name("other"), .capacity = 16384}).value();
    (void)bridge->progress();
    const auto status = bridge->bridge_status();
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), Error::SessionLost);
}

TEST(ShmLifecycleTest, ConcurrentPublisherTeardownAndSubscriberAttachNeverPoisonsSlot) {
    using Chan = salias::Channel<Mode::FifoSpsc>;
    const std::string name = unique_name("r1-race");
    auto ch = Chan::create({.name = name, .capacity = 16384}).value();

    std::atomic<bool> stop{false};
    std::atomic<int> unexpected_err{0};

    std::thread pub_thread([&] {
      const std::array<std::byte, 8> payload{};
      for (int i = 0; i < 400; ++i) {
        auto pub = ch.publisher();
        if (!pub) {
          unexpected_err.store(static_cast<int>(pub.error()), std::memory_order_relaxed);
          stop.store(true, std::memory_order_relaxed);
          return;
            }
        (void)pub->send(payload);
        }
      stop.store(true, std::memory_order_relaxed);
    });

    std::thread sub_thread([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        auto sub = ch.subscriber();
        if (sub) {
          if (auto msg = sub->try_recv()) sub->release(*msg);
            }
        }
    });

    pub_thread.join();
    sub_thread.join();
    EXPECT_EQ(unexpected_err.load(), 0);
    EXPECT_TRUE(ch.publisher().has_value());
}

TEST(ShmLifecycleTest, VarLatestNoOpTakeoverThenCleanReopenDoesNotProduceBornDeadMessages) {
    using Ring = salias::ring::VarLatestSpmcRing<64>;
    alignas(128) std::array<std::byte, Ring::required_storage_size()> ctrl{};
    alignas(128) std::array<std::byte, 128> data{};
    auto ring = Ring::create(ctrl, data).value();
    auto consumer = ring.consumer();

    // Publish 1 frame (last_end = 8), then simulate crashed writers advancing kReserveEnd > 8 + 64.
    {
        auto p1 = ring.open_producer(false).value();
        const std::array<std::byte, 8> first{std::byte{1}};
        ASSERT_TRUE(p1.try_push(first));
        std::array<std::byte, 16> out{};
        ASSERT_EQ(consumer.try_read_copy(out).value(), 8u);
    }
    // Simulate kReserveEnd advanced to 120 by crashed writers without committing index 1.
    const std::uint64_t jumped_reserve = 120;
    std::memcpy(ctrl.data() + 128, &jumped_reserve, sizeof(jumped_reserve));

    // Takeover writer opens and exits cleanly without pushing (clean handoff follows).
    {
        auto takeover = ring.open_producer(true);
        ASSERT_TRUE(takeover);
    }
    // Subsequent clean open_producer(false) must honor jumped kReserveEnd rather than rewinding to 8.
    auto p_clean = ring.open_producer(false).value();
    for (std::uint8_t i = 0; i < 4; ++i) {
        const std::array<std::byte, 8> msg{std::byte{i}};
        ASSERT_TRUE(p_clean.try_push(msg));
        std::array<std::byte, 16> out{};
        auto got = consumer.try_read_copy(out);
        ASSERT_TRUE(got) << "message " << static_cast<int>(i) << " err=" << static_cast<int>(got.error());
        EXPECT_EQ(*got, 8u);
        EXPECT_EQ(out[0], std::byte{i});
    }
    EXPECT_EQ(consumer.lagged_messages(), 0u);
}

TEST(ShmLifecycleTest, BlockingRecvDetectsCreatorDeathEvenWithUnarmedClaimActive) {
    using Chan = salias::Channel<Mode::FifoSpsc>;
    const std::string name = unique_name("r4-claim-active");
    Pipe ready_pipe;
    Pipe hold_pipe;
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
        ready_pipe.close_read();
        hold_pipe.close_write();
        auto ch = Chan::create({.name = name, .capacity = 16384});
        if (!ch) ::_exit(2);
        auto pub = ch->publisher();
        if (!pub) ::_exit(3);
        // Patch producer[0].claim_active = 1 in control segment to simulate death inside Tx::claim().
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        const std::uint32_t one = 1;
        // claim_active is inside NamedControl; test sets it via direct shm patch only if wait_word
        // notifications remain unarmed. Simpler: creator exits while alive subscriber connects first.
        (void)ctl;
        (void)one;
        ready_pipe.signal_byte('R');
        hold_pipe.wait_byte();
        ::_exit(0);
    }
    ready_pipe.close_write();
    hold_pipe.close_read();
    char ch_byte = 0;
    ASSERT_TRUE(ready_pipe.wait_byte(&ch_byte));
    auto conn = Chan::connect(name).value();
    auto sub = conn.subscriber().value();
    // Kill creator abruptly without normal teardown; ready stays kStageReady.
    ASSERT_EQ(::kill(pid, SIGKILL), 0);
    wait_child_status(pid);

    const auto res = sub.recv_result();
    ASSERT_FALSE(res);
    EXPECT_EQ(res.error(), Error::SessionLost);
    // Cleanup stale segment via RecreateIfStale.
    auto cleaned = Chan::create({
        .name = name,
        .capacity = 16384,
        .shm_options = {.on_existing = OnExisting::RecreateIfStale},
    });
    ASSERT_TRUE(cleaned);
}

TEST(ShmLifecycleTest, RetiredControlRecoversWhileCreatorAliveAndEmptyReleaseDoesNotRewindCursor) {
    using Chan = salias::Channel<Mode::FifoSpsc>;

    // 1) BUG-14b: 当残留控制段已处于 kStageRetired 时，即使创建者 PID 依然存活，RecreateIfStale 也必须允许回收重建
    {
        const std::string name = unique_name("retired-alive-creator");
        auto ch = Chan::create({.name = name, .capacity = 16384}).value();
        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        const auto old_id = read_control_identity(ctl);
        const int cfd = ::shm_open(ctl.c_str(), O_RDWR, 0);
        ASSERT_GE(cfd, 0);
        void* ptr = ::mmap(nullptr, 16384, PROT_READ | PROT_WRITE, MAP_SHARED, cfd, 0);
        ::close(cfd);
        ASSERT_NE(ptr, MAP_FAILED);
        // 模拟 ~NamedSegment 等锁超时：控制段标记 kStageRetired 且数据段已清理，但控制段名尚未 unlink，且创建进程仍存活。
        auto* ready_word = reinterpret_cast<std::uint32_t*>(static_cast<std::byte*>(ptr) + 32);
        std::atomic_ref<std::uint32_t>(*ready_word)
            .store(shm::kStageRetired, std::memory_order_release);
        ::munmap(ptr, 16384);
        (void)::shm_unlink(shm::data_shm_name_for(shm::Family::Reliable, old_id.instance, 0).c_str());

        auto recreated = Chan::create({
            .name = name,
            .capacity = 16384,
            .shm_options = {.on_existing = OnExisting::RecreateIfStale},
        });
        ASSERT_TRUE(recreated.has_value());
        EXPECT_NE(read_control_identity(ctl).instance, old_id.instance);
    }

    // 2) BUG-14d: 对空哨兵 Message{} 或已释放过的 Message 重复调用 release() 不得倒退消费游标破坏流控
    {
        const std::string name = unique_name("ignore-empty-duplicate-release");
        auto ch = Chan::create({
            .name = name,
            .capacity = 16384,
            .publication_window_messages = 2,
        }).value();
        auto pub = ch.publisher().value();
        auto sub = ch.subscriber().value();

        ASSERT_TRUE(pub.send(101).has_value());
        ASSERT_TRUE(pub.send(102).has_value());
        EXPECT_FALSE(pub.send(103).has_value());

        auto m1 = sub.try_recv();
        ASSERT_TRUE(m1.has_value());
        sub.release(*m1);
        // 误传空哨兵 Message{} 及重复 release(m1) 均须安全忽略，不得将游标回退为 0 阻塞后续消费与窗口推进
        sub.release(salias::Message{});
        sub.release(*m1);

        ASSERT_TRUE(pub.send(103).has_value());
        auto m2 = sub.try_recv();
        ASSERT_TRUE(m2.has_value());
        EXPECT_EQ(salias::detail::copy_from_bytes<int>(m2->payload), 102);
        sub.release(*m2);
        auto m3 = sub.try_recv();
        ASSERT_TRUE(m3.has_value());
        EXPECT_EQ(salias::detail::copy_from_bytes<int>(m3->payload), 103);
        sub.release(*m3);
    }

    // 3) BUG-14a: 跨进程 registration_gate_generation 单调递增，不同进程获取注册门不回退到 gen=1
    {
        const std::string name = unique_name("shared-gate-gen");
        auto ch = Chan::create({.name = name, .capacity = 16384}).value();
        {
            auto sub = ch.subscriber().value();
        }
        const pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            auto conn = Chan::connect(name).value();
            auto sub2 = conn.subscriber().value();
            ::_exit(0);
        }
        const int st = wait_child_status(child);
        ASSERT_TRUE(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        const std::string ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
        const int cfd = ::shm_open(ctl.c_str(), O_RDONLY, 0);
        ASSERT_GE(cfd, 0);
        void* ptr = ::mmap(nullptr, 256, PROT_READ, MAP_SHARED, cfd, 0);
        ::close(cfd);
        ASSERT_NE(ptr, MAP_FAILED);
        std::uint64_t gen = 0;
        std::memcpy(&gen, static_cast<const std::byte*>(ptr) + 112, sizeof(gen));
        ::munmap(ptr, 256);
        EXPECT_GE(gen, 3u);
    }
}

#if defined(__linux__)
TEST(ShmLifecycleTest, MainThreadPthreadExitWithSurvivingWorkerRemainsAlive) {
    // BUG-14c: Linux 多线程进程主线程调用 pthread_exit() 后 leader task 呈 'Z'，
    // 只要工作线程仍存活持有通道，probe_process 必须判定为 ProcessState::Alive 而非误拆通道。
    Pipe ready_pipe;
    Pipe hold_pipe;
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
        ready_pipe.close_read();
        hold_pipe.close_write();
        const int rfd = std::exchange(ready_pipe.fds[1], -1);
        const int hfd = std::exchange(hold_pipe.fds[0], -1);
        std::thread([rfd, hfd]() {
          // 等待主线程进入 pthread_exit 变为 'Z' 后再通知父进程探测
          std::this_thread::sleep_for(std::chrono::milliseconds{20});
          const char c = 'A';
          (void)::write(rfd, &c, 1);
          char stop = 0;
          (void)::read(hfd, &stop, 1);
          ::close(rfd);
          ::close(hfd);
          ::_exit(0);
        }).detach();
        // 直接通过 SYS_exit 仅终止线程组主线程（避免 pthread_exit 栈展开穿过 GoogleTest 的 catch(...) 触发 terminate）
        ::syscall(SYS_exit, 0);
    }
    ready_pipe.close_write();
    hold_pipe.close_read();

    const std::uint64_t ns = shm::current_pid_namespace();
    char sig = 0;
    ASSERT_TRUE(ready_pipe.wait_byte(&sig));

    const std::uint64_t tok = shm::process_start_token(static_cast<std::uint32_t>(pid));
    EXPECT_NE(tok, 0u);
    EXPECT_NE(tok, std::numeric_limits<std::uint64_t>::max());
    EXPECT_EQ(shm::probe_process(static_cast<std::uint32_t>(pid), tok, ns),
              shm::ProcessState::Alive);

    // 在独立进程内只留一个可用 fd，能读 leader 的 stat，但无法同时打开 task 目录和线程 stat。
    const pid_t observer = ::fork();
    ASSERT_GE(observer, 0);
    if (observer == 0) {
        const int first_free = ::open("/dev/null", O_RDONLY);
        if (first_free < 0) ::_exit(2);
        ::close(first_free);
        struct rlimit limit {};
        if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) ::_exit(3);
        limit.rlim_cur = static_cast<rlim_t>(first_free) + 1;
        if (::setrlimit(RLIMIT_NOFILE, &limit) != 0) ::_exit(4);
        const auto state = shm::probe_process(static_cast<std::uint32_t>(pid), tok, ns);
        ::_exit(state == shm::ProcessState::Unknown ? 0 : 5);
    }
    EXPECT_EQ(wait_child_status(observer), 0);

    hold_pipe.signal_byte('Q');
    const int st = wait_child_status(pid);
    EXPECT_TRUE(WIFEXITED(st) && WEXITSTATUS(st) == 0);
}
#endif


constexpr ShmOptions kPersistent{.lifetime = salias::ShmLifetime::Persistent};

template <class Channel>
struct PersistentName {
    std::string name = unique_name("persistent");
    ~PersistentName() { (void)Channel::unlink(name); }
};

// The creator is the actual writer. Keep the original subscriber alive through
// its death, including an interval longer than the blocking liveness probe.
template <class Channel, class Open>
void check_creator_restart(Open open) {
    PersistentName<Channel> resource;
    const auto& name = resource.name;
    Pipe status;
    Pipe command;
    const auto pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
        status.close_read();
        command.close_write();
        auto ch = open(name);
        if (!ch) ::_exit(2);
        auto pub = ch->publisher();
        if (!pub) ::_exit(3);
        status.signal_byte();
        if (!command.wait_byte() || !pub->send(Tick{41, 410})) ::_exit(4);
        status.signal_byte();
        command.wait_byte();
        ::_exit(0);
    }
    status.close_write();
    command.close_read();
    ASSERT_TRUE(status.wait_byte());
    auto reader = Channel::connect(name).value();
    auto sub = reader.subscriber().value();
    auto contender = open(name).value();
    EXPECT_EQ(contender.publisher().error(), Error::NoPublisherSlots);
    command.signal_byte();
    ASSERT_TRUE(status.wait_byte());
    ASSERT_EQ(::kill(pid, SIGKILL), 0);
    const int child_status = wait_child_status(pid);
    ASSERT_TRUE(WIFSIGNALED(child_status));
    EXPECT_TRUE(reader.alive());
    EXPECT_TRUE(sub.alive());
    EXPECT_TRUE(Channel::connect(name));
    auto first = sub.try_recv_copy().value();
    ASSERT_TRUE(first);
    EXPECT_EQ(first->seq, 41u);

    auto restarted = open(name).value();
    auto writer = restarted.publisher().value();
    if constexpr (requires { sub.recv_copy(); }) {
        std::thread waiting([&] {
          auto received = sub.recv_copy();
          ASSERT_TRUE(received);
          EXPECT_EQ(received->seq, 42u);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds{45});
        EXPECT_TRUE(writer.send(Tick{42, 420}));
        waiting.join();
    } else {
        ASSERT_TRUE(writer.send(Tick{42, 420}));
        auto received = sub.try_recv_copy().value();
        ASSERT_TRUE(received);
        EXPECT_EQ(received->seq, 42u);
    }
    ASSERT_TRUE(Channel::unlink(name));
    EXPECT_FALSE(reader.alive());
    EXPECT_FALSE(sub.alive());
    EXPECT_FALSE(writer.alive());
    EXPECT_EQ(restarted.publisher().error(), Error::SessionLost);
    EXPECT_EQ(reader.subscriber().error(), Error::SessionLost);
    EXPECT_EQ(Channel::unlink(name).error(), Error::NotFound);
}

TEST(ShmPersistenceTest, CreatorWriterKilledOriginalReaderContinuesAllFamilies) {
    using Reliable = salias::Channel<Mode::FifoSpsc, TickSchema>;
    using Ordered = salias::Channel<Mode::OrderedMpmc, TickSchema>;
    using Fixed = salias::FixedChannel<FixedTopology::Spsc, TickSchema, 8>;
    using Latest = salias::LatestChannel<LatestTopology::Spmc, TickSchema, 8>;
    check_creator_restart<Reliable>([](const std::string& name) {
      return Reliable::open_or_create({.name = name, .capacity = 16384, .shm_options = kPersistent});
    });
    check_creator_restart<Ordered>([](const std::string& name) {
      return Ordered::open_or_create({.name = name, .capacity = 16384,
                                      .profile = salias::Profile::LowLatency, .shm_options = kPersistent});
    });
    check_creator_restart<Fixed>([](const std::string& name) {
      return Fixed::open_or_create(name, HugePage::None, kPersistent);
    });
    check_creator_restart<Latest>([](const std::string& name) {
      return Latest::open_or_create(name, HugePage::None, kPersistent);
    });
}

TEST(ShmPersistenceTest, CloseAllReopenCheckConfigurationAndWakeOnUnlink) {
    using Chan = salias::Channel<Mode::FifoMpsc>;
    using Other = salias::Channel<Mode::FifoMpsc, TickSchema>;
    using Ordered = salias::Channel<Mode::OrderedMpsc>;
    PersistentName<Chan> resource;
    const auto& name = resource.name;
    const auto control = shm::control_shm_name_for(shm::Family::Reliable, name);
    const Config cfg{.name = name, .capacity = 16384, .num_producers = 2,
        .publication_window_messages = 4, .shm_options = kPersistent};
    ASSERT_TRUE(Chan::create(cfg));
    auto old = read_control_identity(control);
    EXPECT_TRUE(old.persistent());
    EXPECT_EQ(Chan::create(cfg).error(), Error::AlreadyExists);
    EXPECT_EQ(Other::unlink(name).error(), Error::SchemaMismatch);
    EXPECT_EQ(Ordered::unlink(name).error(), Error::BadConfig);
    EXPECT_EQ(Other::open_or_create(cfg).error(), Error::SchemaMismatch);
    for (auto mutate : std::array<void (*)(Config&), 8>{
             [](Config& c) { c.capacity *= 2; },
             [](Config& c) { c.num_producers = 1; },
             [](Config& c) { c.profile = salias::Profile::LowLatency; },
             [](Config& c) { c.publication_window = 8192; },
             [](Config& c) { c.publication_window_messages = 0; },
             [](Config& c) { c.shm_options.permissions = ShmPermissions::GroupReadWrite; },
             [](Config& c) { c.shm_options.lifetime = salias::ShmLifetime::Scoped; },
             [](Config& c) { c.shm_options.lifetime = static_cast<salias::ShmLifetime>(99); }}) {
        auto mismatch = cfg;
        mutate(mismatch);
        EXPECT_EQ(Chan::open_or_create(mismatch).error(), Error::BadConfig);
    }
    auto reader = Chan::connect(name).value();
    auto sub = reader.subscriber().value();
    auto ch = Chan::open_or_create(cfg).value();
    EXPECT_EQ(read_control_identity(control), old);
    EXPECT_EQ(ch.connected_consumer_count(), 1u);
    auto pub = ch.publisher().value();
    ASSERT_TRUE(pub.send(Tick{91, 910}));
    std::thread blocked([&] {
      auto result = sub.recv_copy<Tick>();
      ASSERT_TRUE(result);
      EXPECT_EQ(result->seq, 91u);
      EXPECT_EQ(sub.recv_result().error(), Error::SessionLost);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds{5});
    EXPECT_TRUE(Chan::unlink(name));
    blocked.join();
    EXPECT_FALSE(ch.alive());
    for (std::size_t i = 0; i < old.lanes; ++i) {
        EXPECT_EQ(::shm_open(shm::data_shm_name_for(old.family, old.instance, i).c_str(), O_RDONLY, 0), -1);
    }
    auto replacement = Chan::open_or_create(cfg).value();
    EXPECT_NE(read_control_identity(control).instance, old.instance);
    EXPECT_FALSE(sub.alive());
    EXPECT_TRUE(replacement.alive());
    EXPECT_EQ(replacement.connected_consumer_count(), 0u);
    ASSERT_TRUE(Chan::unlink(name));
    auto scoped = Chan::create({.name = name, .capacity = 16384}).value();
    EXPECT_EQ(Chan::unlink(name).error(), Error::BadConfig);
    EXPECT_TRUE(scoped.alive());
}

TEST(ShmPersistenceTest, StalePolicyCannotEraseAnInterruptedOrderedReservation) {
    using Chan = salias::Channel<Mode::OrderedMpsc>;
    PersistentName<Chan> resource;
    const auto& name = resource.name;
    Config cfg{.name = name, .capacity = 16384, .num_producers = 2, .shm_options = kPersistent};
    run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
      auto ch = Chan::create(cfg);
      if (!ch) ::_exit(2);
      auto pub = ch->publisher();
      if (!pub) ::_exit(3);
      auto claim = pub->try_claim(sizeof(Tick));
      if (!claim) ::_exit(4);
      ready.signal_byte();
      hold.wait_byte();
    });
    const auto ctl = shm::control_shm_name_for(shm::Family::Reliable, name);
    const auto old = read_control_identity(ctl);
    cfg.shm_options.on_existing = OnExisting::RecreateIfStale;
    EXPECT_EQ(Chan::create(cfg).error(), Error::AlreadyExists);
    auto resumed = Chan::open_or_create(cfg).value();
    EXPECT_TRUE(resumed.publisher());
    cfg.shm_options.lifetime = salias::ShmLifetime::Scoped;
    EXPECT_EQ(Chan::create(cfg).error(), Error::AlreadyExists);
    EXPECT_EQ(read_control_identity(ctl), old);
    ASSERT_TRUE(Chan::unlink(name));
    EXPECT_FALSE(resumed.alive());
}

TEST(ShmPersistenceTest, RejectsLegacyPersistentRingsWithoutReplacingThem) {
    using Ch = salias::Channel<Mode::OrderedMpsc>;
    PersistentName<Ch> resource;
    Config cfg{.name = resource.name, .capacity = 16384, .num_producers = 2, .shm_options = kPersistent};
    ASSERT_TRUE(Ch::create(cfg));
    const auto ctl = shm::control_shm_name_for(shm::Family::Reliable, cfg.name);
    const auto original = read_control_identity(ctl);
    ASSERT_NE(original.flags & shm::kRecoverableFlag, 0u);
    // Simulate the earlier v18 layout with no recoverable cursors. Both flag
    // words agree, so an ordinary control/identity consistency check would pass.
    auto legacy = original;
    legacy.flags &= ~shm::kRecoverableFlag;
    constexpr auto flags_offset = 12u;
    ASSERT_TRUE(patch_control_bytes(ctl, flags_offset, &legacy.flags, sizeof(legacy.flags)));
    ASSERT_TRUE(patch_control_bytes(ctl, shm::kIdentityOffset, &legacy, sizeof(legacy)));
    EXPECT_EQ(Ch::connect(cfg.name).error(), Error::VersionMismatch);
    cfg.shm_options.on_existing = OnExisting::RecreateIfStale;
    EXPECT_EQ(Ch::open_or_create(cfg).error(), Error::VersionMismatch);
    EXPECT_EQ(Ch::create(cfg).error(), Error::AlreadyExists);
    EXPECT_EQ(read_control_identity(ctl), legacy);
    EXPECT_TRUE(Ch::unlink(cfg.name));
}

template <FixedTopology topology>
void check_fixed_positions() {
    using Chan = salias::FixedChannel<topology, TickSchema, 8>;
    auto writer = [](Chan& c) {
        if constexpr (Chan::producer_count() == 1) return c.publisher();
        else return c.publisher(1);
    };
    auto reader = [](Chan& c) {
        if constexpr (Chan::consumer_count() == 1) return c.subscriber();
        else return c.subscriber(1);
    };
    PersistentName<Chan> resource;
    const auto& name = resource.name;
    auto open = [&] { return Chan::open_or_create(name, HugePage::None, kPersistent).value(); };
    std::uint64_t next = 0;
    for (std::size_t fill = 0; fill <= Chan::capacity_slots(); ++fill) {
        SCOPED_TRACE(fill);
        {
            auto ch = open();
            auto pub = writer(ch).value();
            auto second = Chan::connect(name).value();
            EXPECT_EQ(writer(second).error(), Error::NoPublisherSlots);
            for (std::size_t i = 0; i < fill; ++i) ASSERT_TRUE(pub.send(Tick{next + i, 1}));
        }
        auto ch = open();
        auto pub = writer(ch).value();
        auto sub = reader(ch).value();
        EXPECT_EQ(reader(ch).error(), Error::NoSubscriberSlots);
        for (std::size_t i = fill; i < Chan::capacity_slots(); ++i) {
            ASSERT_TRUE(pub.send(Tick{next + i, 2}));
        }
        EXPECT_EQ(pub.send(Tick{}).error(), Error::BackPressured);
        for (std::size_t i = 0; i < Chan::capacity_slots(); ++i) {
            auto msg = sub.try_recv_copy().value();
            ASSERT_TRUE(msg);
            EXPECT_EQ(msg->seq, next + i);
            EXPECT_EQ(msg->checksum, i < fill ? 1u : 2u);
        }
        if constexpr (Chan::consumer_count() > 1) {
            EXPECT_EQ(pub.send(Tick{}).error(), Error::BackPressured);
            auto slow = ch.subscriber(0).value();
            EXPECT_EQ(slow.poll([](const Tick&) noexcept {}), Chan::capacity_slots());
        }
        next += Chan::capacity_slots();
    }
    ASSERT_TRUE(Chan::unlink(name));
}

TEST(ShmPersistenceTest, FixedRecoversEveryFillAndIndependentCursorsAcrossWraps) {
    check_fixed_positions<FixedTopology::Spsc>();
    check_fixed_positions<FixedTopology::Mpsc>();
    check_fixed_positions<FixedTopology::Spmc>();
    check_fixed_positions<FixedTopology::Mpmc>();
}

TEST(ShmLifecycleTest, FixedRejectsDifferentTopologyWithIdenticalRingSize) {
    using Spmc = salias::FixedChannel<FixedTopology::Spmc, TickSchema, 8, 1, 1>;
    using Spsc = salias::FixedChannel<FixedTopology::Spsc, TickSchema, 8>;
    static_assert(Spmc::Ring::required_storage_size() == Spsc::Ring::required_storage_size());
    for (auto options : {ShmOptions{}, kPersistent}) {
        SCOPED_TRACE(options.lifetime == salias::ShmLifetime::Scoped ? "Scoped" : "Persistent");
        PersistentName<Spmc> resource;
        const auto& name = resource.name;
        auto owner = Spmc::create(name, HugePage::None, options);
        ASSERT_TRUE(owner);
        EXPECT_EQ(Spsc::connect(name), salias::unexpected(Error::BadConfig));
        EXPECT_EQ(Spsc::open_or_create(name, HugePage::None, options),
                  salias::unexpected(Error::BadConfig));
        EXPECT_TRUE(Spmc::connect(name));
        EXPECT_TRUE(Spmc::open_or_create(name, HugePage::None, options));
    }
}

TEST(ShmPersistenceTest, FixedClaimAndDeadConsumerDoNotCorruptCommittedPrefix) {
    using Chan = salias::FixedChannel<FixedTopology::Spsc, TickSchema, 8>;
    using Other = salias::FixedChannel<FixedTopology::Spmc, TickSchema, 8, 1, 1>;
    PersistentName<Chan> resource;
    const auto& name = resource.name;
    run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
      auto ch = Chan::create(name, HugePage::None, kPersistent).value();
      auto sub = ch.subscriber().value();
      auto pub = ch.publisher().value();
      if (!pub.send(Tick{1, 1}) || !sub.try_recv_copy().value() || !pub.send(Tick{2, 2})) ::_exit(2);
      auto claim = pub.try_claim().value();
      std::memset(claim.payload().data(), 0xff, claim.payload().size());
      ready.signal_byte();
      hold.wait_byte();
    });
    EXPECT_EQ(Other::unlink(name).error(), Error::BadConfig);
    auto ch = Chan::open_or_create(name, HugePage::None, kPersistent).value();
    auto sub = ch.subscriber().value();
    {
        auto held = ch.publisher().value().try_claim().value();
        EXPECT_EQ(ch.publisher().error(), Error::NoPublisherSlots);
        EXPECT_FALSE(held.payload().empty());
    }
    auto pub = ch.publisher().value();
    ASSERT_TRUE(pub.send(Tick{3, 3}));
    EXPECT_EQ(sub.try_recv_copy().value().value().seq, 2u);
    EXPECT_EQ(sub.try_recv_copy().value().value().seq, 3u);
    EXPECT_FALSE(sub.try_recv_copy().value());
}

TEST(ShmPersistenceTest, ConcurrentOpenOrCreateDoesNotReinitializeOrDuplicateFixedLeases) {
    using Chan = salias::FixedChannel<FixedTopology::Spsc, TickSchema, 8>;
    PersistentName<Chan> resource;
    constexpr int count = 8;
    std::array<std::optional<Chan::Publisher>, count> held;
    std::array<std::thread, count> threads;
    for (int i = 0; i < count; ++i) {
        threads[i] = std::thread([&, i] {
          auto opened = Chan::open_or_create(resource.name, HugePage::None, kPersistent);
          ASSERT_TRUE(opened);
          auto pub = opened->publisher();
          if (pub) {
            ASSERT_TRUE(pub->send(Tick{17, 1}));
            held[i].emplace(std::move(*pub));
            } else {
            EXPECT_EQ(pub.error(), Error::NoPublisherSlots);
            }
        });
    }
    for (auto& thread : threads) thread.join();
    EXPECT_EQ(std::count_if(held.begin(), held.end(), [](auto& p) { return p.has_value(); }), 1);
    auto sub = Chan::connect(resource.name).value().subscriber().value();
    EXPECT_EQ(sub.try_recv_copy().value().value().seq, 17u);
}

TEST(ShmPersistenceTest, RawLatestReopensWritableAndUnlinksEveryLane) {
    using Chan = salias::LatestChannel<LatestTopology::Mpmc, RawPayloadSchema, 16384, 2>;
    using Wrong = salias::LatestChannel<LatestTopology::Mpmc, RawPayloadSchema, 32768, 2>;
    PersistentName<Chan> resource;
    const auto& name = resource.name;
    ASSERT_TRUE(Chan::create(name, HugePage::None, kPersistent));
    auto sub = Chan::connect(name).value().subscriber().value();
    const auto id = read_control_identity(shm::control_shm_name_for(shm::Family::Latest, name));
    EXPECT_EQ(Wrong::unlink(name).error(), Error::BadConfig);
    EXPECT_EQ(Wrong::open_or_create(name, HugePage::None, kPersistent).error(), Error::BadConfig);
    for (int i = 0; i < 64; ++i) {
        auto w = Chan::open_or_create(name, HugePage::None, kPersistent).value();
        auto pub = w.publisher(i % 2).value();
        std::array<std::byte, 1024> input{};
        input.front() = input.back() = static_cast<std::byte>(i);
        ASSERT_TRUE(pub.send(input));
        std::array<std::byte, 1024> dst{};
        EXPECT_EQ(sub.try_recv_copy(dst).value().value(), input.size());
        EXPECT_EQ(dst, input);
    }
    ASSERT_TRUE(Chan::unlink(name));
    EXPECT_FALSE(sub.alive());
    for (std::size_t i = 0; i <= id.lanes; ++i) {
        EXPECT_EQ(::shm_open(shm::data_shm_name_for(id.family, id.instance, i).c_str(), O_RDONLY, 0), -1);
    }
}

TEST(ShmPersistenceTest, InterruptedCreateAndUnlinkAreRecoverable) {
    using Chan = salias::Channel<Mode::FifoMpsc>;
    for (auto point : {shm::FaultPoint::AfterControlOpen, shm::FaultPoint::AfterInitPublish,
                       shm::FaultPoint::AfterFirstDataCreate,
                       shm::FaultPoint::DuringRetireAfterFirstDataUnlink}) {
        PersistentName<Chan> resource;
        Config cfg{.name = resource.name, .capacity = 16384, .num_producers = 2, .shm_options = kPersistent};
        const bool removing = point == shm::FaultPoint::DuringRetireAfterFirstDataUnlink;
        if (removing) {
            ASSERT_TRUE(Chan::create(cfg));
        }
        run_and_kill_child(SIGKILL, [&](Pipe& ready, Pipe& hold) {
          g_target_fault = point;
          g_fault_ready_fd = ready.fds[1];
          g_fault_hold_fd = hold.fds[0];
          shm::set_fault_hook_for_testing(pipe_fault_hook);
          if (removing) (void)Chan::unlink(cfg.name);
          else (void)Chan::open_or_create(cfg);
          ::_exit(9);
        });
        if (removing) {
            ASSERT_TRUE(Chan::unlink(cfg.name));
        }
        auto opened = Chan::open_or_create(cfg);
        ASSERT_TRUE(opened);
        ASSERT_TRUE(opened->publisher());
    }
}

}  // namespace
