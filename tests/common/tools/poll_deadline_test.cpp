#include "tools/aeron_compare/poll_deadline.hpp"

#include <gtest/gtest.h>

#include <chrono>

namespace {
struct ManualClock {
    using time_point = std::chrono::steady_clock::time_point;
    static inline time_point current{};
    static inline unsigned calls = 0;
    static time_point now() noexcept {
        ++calls;
        return current;
    }
};

TEST(PollDeadlineTest, SamplesOnlyAtBoundedIntervalsIncludingExactDeadline) {
    using namespace std::chrono_literals;
    ManualClock::current = {};
    ManualClock::calls = 0;
    salias::tools::PollDeadline<ManualClock> deadline(60s);
    EXPECT_EQ(ManualClock::calls, 1u);
    ManualClock::current += 59s;
    for (int i = 0; i < 4096; ++i) EXPECT_FALSE(deadline.expired());
    EXPECT_EQ(ManualClock::calls, 2u);
    ManualClock::current += 1s;
    for (int i = 0; i < 4095; ++i) EXPECT_FALSE(deadline.expired());
    EXPECT_TRUE(deadline.expired());
    EXPECT_EQ(ManualClock::calls, 3u);
}
}  // namespace
