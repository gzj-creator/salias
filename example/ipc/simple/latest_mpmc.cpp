// 定长行情使用独立发布 lane。慢读者在收到 Lagged 后从最新完整值恢复。
#include <cstdint>
#include <iostream>

#include "example/common.hpp"
#include "example/quote.hpp"

int main() {
    using Latest =
        salias::LatestChannel<salias::LatestTopology::Mpmc, salias_demo::QuoteSchema, 1024>;
    using Quote = salias_demo::Quote;
    const auto name = salias_demo::unique_name("salias-example-simple-latest-mpmc");
    auto channel = salias_demo::unwrap(Latest::create(name), "create");
    auto publisher = salias_demo::unwrap(channel.publisher(0), "publisher");
    auto reader = salias_demo::unwrap(Latest::connect(name), "connect");
    auto subscriber = salias_demo::unwrap(reader.subscriber(), "subscriber");

    constexpr std::uint32_t kSent = 3000;
    for (std::uint32_t i = 0; i < kSent; ++i) {
        salias_demo::check(publisher.send(Quote{
                               .symbol = 600000, .price = 10'000 + i, .quantity = 100, .sequence = i}),
                           "send");
    }

    std::uint32_t received = 0;
    std::uint32_t last_sequence = 0;
    std::uint64_t lag_events = 0;
    for (;;) {
        auto next = subscriber.try_recv_copy();
        if (!next) {
            // Lagged 表示旧游标已落到保留窗口之外；重试即可读最新一条。
            if (next.error() == salias::Error::Lagged) {
                ++lag_events;
                continue;
            }
            salias_demo::print_error("try_recv_copy", next.error());
            return 1;
        }
        if (!*next) {
            break;
        }
        ++received;
        last_sequence = (*next)->sequence;
    }

    std::cout << "latest sent=" << kSent << " kept=" << received << " last_seq=" << last_sequence
              << " lag_events=" << lag_events << " lagged_messages=" << subscriber.lagged_messages()
              << " skipped_messages=" << subscriber.skipped_messages() << '\n';
    return last_sequence == kSent - 1 && received == 1 && subscriber.lagged_messages() == kSent - 1
               ? 0
               : 2;
}
